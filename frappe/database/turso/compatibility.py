"""Converts Turso query results back to the Python types SQLiteDatabase's
``sqlite3.register_converter()``/``PARSE_DECLTYPES`` already gives for free.
pyturso exposes no equivalent, and its cursor never carries a column's
declared type, so this resolves the declared type itself from the table's
schema - but only for the one shape that mechanism also needs: a plain
``SELECT col[, col...] FROM table`` with no join or computed expression.
Any other shape (aggregate, join, expression, ``SELECT *``) is left
unconverted, same blind spot SQLite's own mechanism already has for those -
never worse, just not better.
"""

from datetime import datetime
from functools import lru_cache

import sqlglot
from sqlglot import expressions as exp
from sqlglot.errors import SqlglotError

from frappe.database.sqlite.compatibility import convert_sqlite_date, convert_sqlite_time

DECLTYPE_CONVERTERS = {
	"timestamp": datetime.fromisoformat,
	"date": lambda value: convert_sqlite_date(value.encode()),
	"time": convert_sqlite_time,
}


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
