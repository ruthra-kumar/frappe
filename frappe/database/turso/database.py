import os
from functools import wraps

import frappe
from frappe.database.sqlite.database import SQLiteDatabase
from frappe.database.turso.client import TursoDaemonClient, TursoDaemonError
from frappe.database.turso.compatibility import adapt_params, result_converters, single_table_select_columns
from frappe.utils import get_bench_path


def get_turso_socket_path() -> str:
	return os.path.join(get_bench_path(), "config", "turso.sock")


def adapting(execute):
	"""Applies `adapt_params` to every statement's parameters, the same way
	sqlite3's own adapters (stdlib defaults plus Frappe's explicit
	`register_adapter` calls) apply automatically to every bind call - see
	`frappe.database.turso.compatibility` for why Turso needs this done
	explicitly instead."""

	@wraps(execute)
	def wrapper(self, sql, parameters=()):
		return execute(self, sql, adapt_params(parameters))

	return wrapper


def evict_current_site_from_daemon() -> None:
	"""Tell the daemon to forget the current site's resident Database. Call
	this before replacing or deleting the site's database file (drop-site,
	or new-site's bootstrap copying a fresh template into place), so a later
	connection reopens the new file instead of reusing a handle to the old
	one - see pilot.core.database.turso_daemon.registry.DatabaseRegistry.drop.
	"""
	TursoDaemonClient(get_turso_socket_path()).drop_site(frappe.local.site)


class _TursoCursor:
	"""A DB-API-shaped view onto the last statement run on a session: Pilot's
	daemon returns a whole statement's result in one call, so this just holds
	it, rather than streaming rows the way a real driver cursor would."""

	def __init__(self, client: TursoDaemonClient, session_id: str, database: "TursoDatabase"):
		self._client = client
		self._session_id = session_id
		self._database = database
		self._result = None
		self._converters: tuple = ()

	@adapting
	def execute(self, sql, parameters=()):
		# Resolved before the real call below, never after: get_table_decltypes()
		# runs its own query on this same session/cursor on a cache miss, which
		# would otherwise overwrite self._result out from under this call.
		shape = None if self._database.is_resolving_decltypes else single_table_select_columns(sql)
		decltypes = self._database.get_table_decltypes(shape[0]) if shape else None

		self._result = self._client.execute(self._session_id, sql, parameters)
		self._converters = result_converters(sql, decltypes, len(self._result["columns"])) if shape else ()
		return self

	@property
	def description(self):
		if not self._result or not self._result["columns"]:
			return None
		return tuple((name, None, None, None, None, None, None) for name in self._result["columns"])

	@property
	def rowcount(self):
		return self._result["affected_rows"] if self._result else -1

	def fetchall(self):
		if not self._result:
			return []
		rows = self._result["rows"]
		if not any(self._converters):
			return [tuple(row) for row in rows]
		return [
			tuple(
				value if fn is None or value is None else fn(value)
				for value, fn in zip(row, self._converters, strict=True)
			)
			for row in rows
		]

	def close(self):
		pass


class _TursoConnection:
	"""One daemon session. `commit`/`rollback` send the same literal SQL
	Frappe's own `Database.commit`/`rollback` already do for MariaDB/Postgres;
	SQLiteDatabase overrides those to call a real sqlite3.Connection's
	methods instead, which is why TursoDatabase does not inherit them."""

	def __init__(self, client: TursoDaemonClient, session_id: str, database: "TursoDatabase"):
		self._client = client
		self._session_id = session_id
		self._cursor = _TursoCursor(client, session_id, database)

	def cursor(self):
		return self._cursor

	def commit(self):
		self._client.execute(self._session_id, "COMMIT")

	def rollback(self):
		self._client.execute(self._session_id, "ROLLBACK")

	def close(self):
		self._client.close_session(self._session_id)


class TursoDatabase(SQLiteDatabase):
	"""Same SQL dialect and transpilation as SQLiteDatabase, but every
	connection is a session on the bench's Turso daemon instead of a direct
	`sqlite3.connect()`, so BEGIN CONCURRENT transactions from every process
	on the bench can conflict-check against each other.

	Known gaps against SQLiteDatabase, since the daemon's engine has no
	mechanism to register Python-callback SQL functions the way sqlite3
	does: ``REGEXP`` itself works natively, but ``regexp_replace``,
	``regexp_like`` and ``FRAPPE_JSON_CONTAINS`` (JSONContains) do not,
	and DATE_FORMAT falls back to ``FRAPPE_DATE_FORMAT`` for tokens
	STRFTIME cannot reproduce (month/day names, AM/PM, 2-digit year, and
	others) - see `frappe/query_builder/functions.py`.

	``__global_search`` is also not created: FTS5 virtual tables cannot
	be created on a database in MVCC journal mode, so the legacy desk
	search bar has nothing indexed - see `frappe/utils/global_search.py`.
	The newer `frappe/search/sqlite_search.py` full-text index is
	unaffected, since it keeps its own dedicated SQLite file outside
	the site's configured db_type.
	"""

	def setup_type_map(self):
		super().setup_type_map()
		self.db_type = "turso"
		self._table_decltypes: dict[str, dict[str, str]] = {}
		self.is_resolving_decltypes = False

	def create_connection(self, read_only: bool = False) -> _TursoConnection:
		client = TursoDaemonClient(get_turso_socket_path())
		session_id = client.open_session(frappe.local.site)
		return _TursoConnection(client, session_id, self)

	def get_connection(self, read_only: bool = False) -> _TursoConnection:
		return self.create_connection(read_only)

	def _get_max_query_parameters(self) -> int:
		# SQLite's own default SQLITE_LIMIT_VARIABLE_NUMBER; there is no
		# per-connection call to read this through the daemon's session API.
		return 32766

	def get_table_decltypes(self, table: str) -> dict[str, str]:
		"""Declared type per column, straight from the schema - see
		`frappe.database.turso.compatibility` for why this exists. Cached for
		this connection's life, invalidated the same way `get_db_table_columns`
		already is."""
		cached = self._table_decltypes.get(table)
		if cached is None:
			self.is_resolving_decltypes = True
			try:
				rows = self.sql(
					"SELECT name, type FROM pragma_table_info(%s)",
					(table,),
					as_dict=True,
					_skip_sqlite_transpilation=True,
				)
			finally:
				self.is_resolving_decltypes = False
			cached = self._table_decltypes[table] = {row["name"]: row["type"] for row in rows}
		return cached

	def _invalidate_transactional_schema_cache(self) -> None:
		if getattr(self, "_transaction_has_schema_changes", False):
			self._table_decltypes.clear()
		super()._invalidate_transactional_schema_cache()

	@property
	def is_write_request(self) -> bool:
		"""Unlike SQLiteDatabase, default to write whenever there is no HTTP
		request at all (bench console, migrate, scheduler, queue workers)
		rather than only for a non-GET method. BEGIN CONCURRENT costs nothing
		extra for a caller that turns out to be read-only, unlike SQLite's
		BEGIN IMMEDIATE, which would hold a real lock for nothing."""
		request = getattr(frappe.local, "request", None)
		if request is None:
			return True
		return (
			request.method not in ("GET", "HEAD", "OPTIONS", "QUERY")
			and not frappe.local.flags.request_handled
		)

	def begin(self, *, read_only=False):
		try:
			self.sql("BEGIN CONCURRENT" if self.is_write_request else "BEGIN")
		except TursoDaemonError as e:
			if not self.is_nested_transaction_error(e):
				raise

	def start_next_transaction(self, callbacks):
		"""Unlike SQLiteDatabase, this reopens exactly like `begin()` always
		does: BEGIN CONCURRENT takes no lock up front, so there is nothing to
		defer by starting the next transaction with a plain BEGIN instead -
		doing that silently lost MVCC protection for every transaction after
		a session's first commit, which is cheap to get wrong since it only
		shows up on a second write in the same long-lived session (console,
		a queue worker), not the first."""
		self.begin()
		self.value_cache.clear()
		self.run_after_transaction_callbacks(callbacks)

	def set_execution_timeout(self, seconds: float):
		pass

	def get_execution_timeout(self) -> float:
		return 0

	@staticmethod
	def is_deadlocked(e) -> bool:
		if isinstance(e, frappe.QueryDeadlockError):
			return True
		return isinstance(e, TursoDaemonError) and e.retryable

	@classmethod
	def is_timedout(cls, e) -> bool:
		return isinstance(e, frappe.QueryTimeoutError)
