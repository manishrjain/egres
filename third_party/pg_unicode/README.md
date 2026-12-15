# pg_unicode

Unicode case mapping lifted from the PostgreSQL source tree, tag
`REL_17_4`, the same release the vendored libpg_query is built from:

- `unicode_case.c` from `src/common/`
- `common/unicode_case.h`, `common/unicode_case_table.h` and
  `common/unicode_category.h` from `src/include/common/`

Unchanged from upstream. They compile against libpg_query's copy of
the Postgres headers (`postgres.h`, `mb/pg_wchar.h`), which is why
they live beside it rather than inside it: libpg_query's own tree is
refreshed from its releases, these from Postgres's. Refresh both to
the same Postgres release, since the table's Unicode version must
match what the parser's headers assume.

`lower()`, `upper()` and `ILIKE` use the simple one-to-one mappings
here, which is what Postgres's built-in collation provider
(`PG_C_UTF8`) gives in 17. License: PostgreSQL License, see
`../libpg_query/LICENSE` for the Postgres portion.
