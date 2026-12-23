"""Converts Turso query parameters and results to and from the Python types
SQLiteDatabase gets for free via ``sqlite3.register_adapter()``/
``register_converter()`` (plus the stdlib's own default date/datetime
adapters - see ``sqlite3/dbapi2.py``'s ``register_adapters_and_converters``).
pyturso has no equivalent at any layer: a raw ``date``/``time``/``Decimal``/
``UUID`` parameter fails to even JSON-serialize before it reaches the
daemon, and the daemon's own engine rejects binding one directly regardless.
``PARAM_ADAPTERS``/``adapt_params`` cover the write side; ``DECLTYPE_CONVERTERS``/
``result_converters`` cover the read side, resolving the declared type itself
from the table's schema since pyturso's cursor never carries one - but only
for the one shape that mechanism also needs: a plain
``SELECT col[, col...] FROM table`` with no join or computed expression.
Any other shape (aggregate, join, expression, ``SELECT *``) is left
unconverted, same blind spot SQLite's own mechanism already has for those -
never worse, just not better.
"""

from datetime import date, datetime, time, timedelta
from decimal import Decimal
from functools import lru_cache
from uuid import UUID

import sqlglot
from sqlglot import expressions as exp
from sqlglot.errors import SqlglotError

from frappe.database.sqlite.compatibility import adapt_sqlite_time, convert_sqlite_date, convert_sqlite_time
from frappe.utils import format_timedelta

DECLTYPE_CONVERTERS = {
	"timestamp": datetime.fromisoformat,
	"date": lambda value: convert_sqlite_date(value.encode()),
	"time": convert_sqlite_time,
}

PARAM_ADAPTERS = {
	date: lambda value: value.isoformat(),
	datetime: lambda value: value.isoformat(" "),
	time: adapt_sqlite_time,
	timedelta: format_timedelta,
	Decimal: str,
	UUID: str,
}


def adapt_params(params):
	"""Bind values as sqlite3's C layer would, for the types it adapts
	implicitly (`date`/`datetime`, via its own deprecated-but-still-active
	defaults) or explicitly (`time`/`timedelta`/`Decimal`/`UUID`, via
	Frappe's own `register_adapter` calls) - neither exists for Turso."""
	return [
		PARAM_ADAPTERS[type(value)](value) if type(value) in PARAM_ADAPTERS else value for value in params
	]


@lru_cache(maxsize=1024)
def single_table_select_columns(query: str) -> tuple[str, tuple[str | None, ...]] | None:
	"""For a plain ``SELECT col[, col...] FROM table``, the table name and the
	source column name behind each result position (``None`` where a result
	column isn't a plain column reference). ``None`` if the query isn't that
	shape at all."""
	try:
		parsed = sqlglot.parse_one(query, read="sqlite")
	except SqlglotError:
		return None
	if not isinstance(parsed, exp.Select) or parsed.args.get("joins"):
		return None

	from_ = parsed.args.get("from_")
	if from_ is None or not isinstance(from_.this, exp.Table) or from_.this.args.get("db"):
		return None
	table = from_.this.name

	columns: list[str | None] = []
	for projection in parsed.expressions:
		if isinstance(projection, exp.Star):
			return None
		target = projection.this if isinstance(projection, exp.Alias) else projection
		columns.append(target.name if isinstance(target, exp.Column) else None)
	return table, tuple(columns)


def result_converters(sql: str, decltypes: dict[str, str] | None, result_column_count: int) -> tuple:
	"""Per-column converters for a statement's result, given the source
	column names `single_table_select_columns` found and the declared types
	`TursoDatabase.get_table_decltypes` resolved for them."""
	shape = single_table_select_columns(sql)
	if shape is None or decltypes is None:
		return ()
	_, source_columns = shape
	if len(source_columns) != result_column_count:
		return ()
	return tuple(
		DECLTYPE_CONVERTERS.get(decltypes[source].split(" ")[0].lower())
		if source and source in decltypes
		else None
		for source in source_columns
	)
