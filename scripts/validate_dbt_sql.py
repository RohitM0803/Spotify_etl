"""Parse dbt-compiled SQL with PostgreSQL's parser without a database connection."""

from __future__ import annotations

from pathlib import Path

from pglast import parse_sql


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    compiled = root / "dbt" / "target" / "compiled" / "spotify_gold"
    sql_files = sorted(compiled.rglob("*.sql"))
    if not sql_files:
        raise SystemExit("No compiled dbt SQL found; run dbt compile first")
    for path in sql_files:
        parse_sql(path.read_text(encoding="utf-8"))
    print(f"PostgreSQL parser accepted {len(sql_files)} compiled dbt SQL files")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
