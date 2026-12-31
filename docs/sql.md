# SQL and clients

## Dialect

Igloo speaks the PostgreSQL wire protocol, but queries run on DuckDB, so the
SQL dialect is [DuckDB's](https://duckdb.org/docs/stable/sql/introduction),
which is close to PostgreSQL's. Everyday SQL (joins, window functions, CTEs,
aggregates, `GROUP BY ALL`, `QUALIFY`) works as written; DuckDB's function
library applies.

A session can choose [Snowflake's dialect](snowflake-sql.md) instead, with
`SET sql_dialect = 'snowflake'`, a connection option or a role setting:
Igloo then translates Snowflake SQL (`IFF`, `DATEADD`, `v:path::type`,
`FLATTEN` and the rest) to DuckDB's before it checks and runs it.

Sketches for deduplicated reach, geometry and H3 functions, and DuckDB's
approximate and statistical functions are described in
[media analytics](media-analytics.md).

`approx_count_distinct(x)` counts as `APPROX_COUNT_DISTINCT` does in
[Snowflake's dialect](snowflake-sql.md), with DataSketches' HyperLogLog of
4,096 registers: within about 1.6%, as Snowflake, and exactly up to about
300 values. DuckDB's own has 64 registers and errs by about 13%. It counted
a column of 6 categories as 5 and one of 1,000 values as 1,249, where Igloo
counts 6 and 1,020, and was off by 15% on average over 40 columns of 100,000
values, where Igloo is off by 1.8%. In a `SELECT` with `GROUP BY` and as a
window function it counts exactly, as `count(DISTINCT x)`. A call keeps
DuckDB's estimate in a select item without an alias that is more than the
call of a column, since DuckDB names the column after the item, and with an
`ORDER BY`, a parameter or a volatile function inside it.

`COUNT(*) OVER ()`, the number of rows of the result beside each row (as in
a table preview), makes DuckDB hold every row before it returns the first.
Where it is the number of rows the `FROM` and `WHERE` produce, Igloo counts
those once instead, as `(SELECT count(*) FROM ... WHERE ...)`, in either
dialect: in a `SELECT` without `GROUP BY`, aggregates, `DISTINCT`,
`QUALIFY` or another window function, whose other items are columns,
constants and operators, and whose `FROM`, `WHERE` and common table
expressions read the same rows each time (no sample, `LIMIT`, window
function, `random()` or parameter). Previewing 50 rows of a table of 37
million rows with its row count takes 1 s instead of 8.

A statement that repeats a subquery in `FROM`, as generated reports do when
they take a top 10 and a bottom 5 of the same report, has DuckDB compute the
subquery once per copy. Igloo computes it once, in either dialect, as a
common table expression marked `MATERIALIZED` (named `_igloo_shared_1`, ...,
as `EXPLAIN` shows) that the copies read. Copies compare ignoring case
outside literals and quoted names, white space and comments. A subquery
stays as written when computing it once could change what a copy reads or
shows: when it calls a volatile function (`random()`, `uuid()`,
`nextval()`, or a macro that calls one) or samples, names a common table
expression defined outside it, refers to the columns of the query around it,
or is read by a `SELECT` that neither sorts nor groups its rows again or has
a window function (a materialized subquery does not keep its rows' order),
and in statements with `?` parameters. Checks, policies and grants apply to
the statement as it runs; query history shows it as sent. A report that
selected twice from one subquery of 17 common table expressions took 597 s
on an 8-core machine and takes 128 s.

Three or more common table expressions of one `WITH` that each group the
same rows the same way, as reports write to count one join several ways (a
`SELECT DISTINCT id, x`, a `count(DISTINCT day)` by `id, x` and a `count(*)`
by `id, x`, all over the same `FROM` and `WHERE`), have DuckDB scan, join and
group those rows once for each. Igloo groups them once, in either dialect, in
a common table expression marked `MATERIALIZED` (named `_igloo_siblings_1`,
...) with every aggregate they ask for, and each reads its columns from it.
It does so where each is `SELECT [DISTINCT] ... FROM ... [WHERE ...] [GROUP
BY ...]` and nothing else, with the same `FROM` and `WHERE` (compared as
shared subqueries are) and the same groups, selects only its groups and
`count`, `sum`, `min`, `max` and `avg` calls (no `FILTER` or `OVER`), names
every column, and calls no volatile function. Keeping the groups costs about
one grouping, so two stay as written. A report of two sets of three over 40
million rows took 110 CPU-seconds rather than 224, and 11 s rather than 40 on
16 cores.

A `UNION ALL` whose branches select from the same rows, as reports write to
compare several measures of one audience (`SELECT v.id, 'email' AS
channel, ... FROM v JOIN g ON g.id = v.id UNION ALL SELECT v.id, 'video',
... FROM v JOIN g ON g.id = v.id ...`), has DuckDB scan and join once per
branch. When such a union is a subquery in the `FROM` of a `SELECT` that
groups or aggregates its rows, Igloo computes the shared `FROM` and `WHERE`
once instead, in either dialect, and makes each of their rows once per
branch (`CROSS JOIN range(n) AS _igloo_branches(_igloo_branch)`), each
column that differs between branches a `CASE` on the branch. The union stays
as written unless its branches have the same `FROM` and `WHERE` and select
only columns, constants and operators (no functions, subqueries,
`DISTINCT`, `GROUP BY` or `LIMIT`); every column that differs has a name in
the first branch; the `FROM` and `WHERE` read the same rows each time (no
sample, `LIMIT`, window function, volatile function or parameter); the
`SELECT` that reads the union has no window function or aggregate that
depends on the order of its rows (`list`, `string_agg`, `first`, ...); and
DuckDB describes the factored rows with the union's column names and types.
A report of 16 such branches over 40 million rows took 45 to 99 s on one
machine and takes 2.3 to 2.6 s; over 100 million, 177 s and 4.7 s.

Tables live in the Iceberg catalog, named `lake` in SQL (`IGLOO_CATALOG_NAME`),
and the default schema is `public`. Unqualified names resolve to
`lake.public`, so `events` and `lake.public.events` are the same table.
[Connections](#connections-to-other-databases) to PostgreSQL, MySQL,
Snowflake and external Iceberg REST catalogs (`TYPE iceberg`) each have
their own catalog name in SQL, as in `crm.public.customers`.

## Tables

| Statement | Supported |
|---|---|
| `CREATE TABLE`, `CREATE TABLE AS SELECT` | Yes |
| `INSERT`, `INSERT ... SELECT`, `INSERT ... RETURNING`, `MERGE INTO` | Yes |
| `UPDATE`, `DELETE` | Yes |
| `DROP TABLE`, `CREATE SCHEMA`, `DROP SCHEMA` | Yes; `DROP TABLE ... CASCADE` drops only the table, `DROP SCHEMA ... CASCADE` what is in the schema, see below |
| `ALTER TABLE ... RENAME TO`, `ADD COLUMN`, `DROP COLUMN` | Yes |
| `CREATE OR REPLACE TABLE` | Yes; see below |
| `CREATE [OR REPLACE] VIEW`, `DROP VIEW`, `ALTER VIEW ... RENAME TO` | Yes; see [views](#views) |
| `COMMENT ON SCHEMA`, `TABLE`, `VIEW`, `COLUMN` | Yes; see [comments](#comments) |
| `ALTER TABLE`, `VIEW`, `SCHEMA ... OWNER TO` | Yes; see [the catalog](catalog.md#owners) |
| `CREATE TEMP TABLE`, `CREATE TEMP VIEW` | Yes; held in memory for the session only |
| `COPY INTO table FROM 'location'` | Yes, outside transactions; see [loading](loading.md#copy-into) |
| `COPY table [(columns)] FROM STDIN` | Yes, in text, CSV and binary; see [loading](loading.md#copy-from-stdin) |
| `CREATE [OR REPLACE] MATERIALIZED VIEW`, `REFRESH MATERIALIZED VIEW` | Yes, outside transactions; see [materialized views](loading.md#materialized-views) |
| `CREATE [OR REPLACE] DYNAMIC TABLE`, `ALTER DYNAMIC TABLE ... REFRESH` | Yes, outside transactions; see [dynamic tables](loading.md#dynamic-tables) |
| `CREATE [OR REPLACE] TABLE ... CLONE`, `CREATE [OR REPLACE] SCHEMA ... CLONE` | Yes, outside transactions; see [clones](#clones) |
| `ALTER TABLE ... CREATE BRANCH`, `CREATE TAG`, `DROP BRANCH`, `DROP TAG`, `FAST FORWARD` | Yes, outside transactions; see [branches and tags](#branches-and-tags) |
| `ALTER TABLE ... SET SORTED BY (...)`, `RESET SORTED BY` | Yes, outside transactions; see [sort orders](#sort-orders-and-clustering) |
| `CREATE TABLE ... PARTITIONED BY (...)`, `ALTER TABLE ... SET PARTITIONED BY (...)`, `RESET PARTITIONED BY` | Yes; see [bucketed tables](#bucketed-tables) |
| `CREATE TASK`, `CREATE PIPE` | Yes; see [tasks](loading.md#tasks) and [pipes](loading.md#pipes) |
| `PRIMARY KEY`, `UNIQUE` | Accepted but not enforced |
| `NOT NULL` | Enforced |

`CREATE OR REPLACE TABLE` writes the new table under a temporary name, then
drops the old table and renames the new one into place. A failure while
writing leaves the old table as it was. The swap is quick but not atomic: a
query that starts in the instant between drop and rename finds no table.
When the catalog fails during the swap, Igloo asks it what the drop or
rename did before going on, and once the old table may be gone it never
drops the new one. If the catalog cannot say (SQLSTATE 40003, for one), the
statement fails with an error that names the temporary table holding the
new data, `name__igloo_new_...`, and the `ALTER TABLE ... RENAME TO` that
puts it in place.

The catalog records nothing that depends on a table, so `DROP TABLE ...
CASCADE` drops just the table, like `DROP TABLE`: views that read it fail
when they are next queried. A dropped table's files are deleted with it,
as are those of a table `CREATE OR REPLACE TABLE` replaces, `... CLONE`
included, unless [clones](#clones) read them. What a drop leaves,
erasure requests delete ([privacy](privacy.md#what-is-left-of-dropped-tables)).
A dropped table cannot be restored.

`DROP SCHEMA ... CASCADE` drops what the schema holds, one object at a time,
each as its own `DROP` would: its materialized views and dynamic tables with
their tables and state, its views, and its tables, whose files go as `DROP
TABLE`'s do; then the schema. Before it drops anything it checks that the
user may drop all of it (a materialized view only its owner or an admin
may drop). Something refused after that, as a table an erasure request is
erasing from, stops it there, and the error names it; what came before it
is dropped. Without `CASCADE`, a schema that holds anything is kept.

### Sort orders and clustering

A table's sort order, its clustering key, says how its rows should be
ordered in its files. Table maintenance [clusters](operations.md#clustering)
a table that has one: it rewrites the files whose ranges of the key's first
column overlap, sorted, so a filter on that column, such as a customer's id,
reads a few files instead of all of them. Writes stay as fast as before;
their files are clustered on the next maintenance pass.

```sql
ALTER TABLE lake.public.visits SET SORTED BY (customer_id, day DESC);
ALTER TABLE lake.public.visits RESET SORTED BY;      -- no key again
SELECT table_name, clustering_key FROM igloo.tables;  -- LINEAR(customer_id, day DESC)
```

- Igloo keeps the key in the table property `igloo.clustering-key` (the
  fields of an Iceberg sort order, as JSON), not as the table's default
  Iceberg sort order: DuckDB, which writes Igloo's tables, cannot insert
  into, update or merge into a table with an Iceberg sort order. `igloo.tables`,
  `information_schema.tables` (`clustering_key`) and `SHOW OBJECTS`
  (`cluster_by`) show the key as Snowflake shows one.
- A table another engine gave an Iceberg sort order is clustered by it, but
  Igloo cannot write to it: `INSERT`, `UPDATE` and `MERGE` fail and say so.
  `SET SORTED BY` (with the same columns, to keep the order) or `RESET
  SORTED BY` moves the order out of the table's Iceberg metadata, after
  which Igloo writes to it.
- Each column takes `ASC` (the default) or `DESC`, and `NULLS FIRST` or
  `NULLS LAST` (by default first when ascending, last when descending).
  Columns must be top-level columns of a primitive type: not lists, maps or
  structs. Setting the order a table already has changes nothing.
- It needs what `ALTER TABLE` needs: the writer role or `CREATE` on the
  table's schema. It runs outside transaction blocks, on its own in a
  query of several statements, and only on tables of the Iceberg catalog
  (not views or temporary tables).
- In Snowflake's dialect, `CLUSTER BY (a, b)` on `CREATE TABLE` or `ALTER
  TABLE`, and `ALTER TABLE ... DROP CLUSTERING KEY`, set and reset it; see
  [Snowflake SQL](snowflake-sql.md#statements).
- `SELECT SYSTEM$CLUSTERING_DEPTH('lake.public.visits')`, in either
  dialect, returns how deep the table's files stack by its key's first
  column, from its manifests: 1 when no two files overlap (see
  [clustering](operations.md#clustering)). `SYSTEM$CLUSTERING_DEPTH('t',
  '(column)')` measures by a column instead, as for a table without a key.
  It needs `SELECT` on the table and runs on its own.

### Bucketed tables

A table partitioned by the bucket transform of a column, `bucket(n,
column)`, keeps the rows of each bucket of the column's hash in files of
their own, as Iceberg's spec has every engine write them. Workers then join
two such tables on their bucketed columns, group by the column or count its
distinct values bucket by bucket, each reading the same buckets of every
table, without exchanging rows first, and write what they join such a table
to on that column into its buckets, leaving the table in place (see [bucketed
tables](distributed-execution.md#bucketed-tables)):

```sql
CREATE TABLE lake.public.orders (order_id BIGINT, customer_id BIGINT, total DECIMAL(12,2))
  PARTITIONED BY (bucket(32, customer_id));
CREATE TABLE lake.public.visits PARTITIONED BY (bucket(64, customer_id)) AS SELECT * FROM staging.visits;
ALTER TABLE lake.public.customers SET PARTITIONED BY (bucket(32, customer_id));
ALTER TABLE lake.public.customers RESET PARTITIONED BY;  -- unpartitioned again
```

- `ALTER TABLE ... SET PARTITIONED BY` changes how files are written from
  then on: files written before keep every bucket, so workers exchange the
  table's rows until they are written again (a table created with the
  partitioning, or filled after it is set, is bucketed throughout).
- Tables meet bucket by bucket where one count divides the other (16 and
  64, 32 and 32), and their columns hash alike: integers of any width, or
  the same type. Choose counts of a few times the workers' cores at least:
  a statement over the table runs in as many tasks.
- A write into the table writes a file a bucket, with every bucket's file
  open at once and a row group of each in memory, for up to 1,024 buckets;
  more than that make small files. Writes of many buckets take more memory
  and CPU than writes of an unpartitioned table.
- Table maintenance compacts each bucket's small files into larger files of
  that bucket. A table partitioned so is compacted, not clustered by its
  [sort order](#sort-orders-and-clustering).
- In Snowflake's dialect, `CLUSTER BY (BUCKET(32, customer_id))` does the
  same (see [Snowflake SQL](snowflake-sql.md#statements)).

### Writing rows in order

`CREATE TABLE ... AS ... ORDER BY` and `INSERT INTO ... SELECT ... ORDER
BY` into a table of the catalog write the rows in that order, so a filter
on the order's first column reads few files, as with a clustering key.
DuckDB sorts a query's whole result at once and spills what does
not fit in memory to the spill directory, uncompressed. A write that its
plan estimates would spill more than `IGLOO_SORT_SPILL_BUDGET` (half the
spill disk's free space by default) is sorted a range of the order at a
time instead:

1. A sample of the rows gives ranges of the order with about as many rows
   each.
2. One run of the query writes its rows, compressed, into the spill
   directory, apart by range.
3. Ranges next to each other are sorted and written together, as many as
   the budget allows, one batch after another in the order.

The table gets the same rows in the same order, in files that each hold
rows in order and follow one another in it. Sorting needs at most the
budget at a time, besides the compressed rows. On an m7g.2xlarge with 78 GB
of disk free, 515 million rows of a lookup table sorted by two columns took
1,344 s and at most 71 GB more disk in one sort, and 888 s and 30 GB a range
at a time. The query runs once to write
the rows (and once more for the sample), so they are what that run read.
`CREATE TABLE ... AS` fills the table under a temporary name, as always; an
`INSERT` writes its batches in one transaction, which the catalog commits
at once, with a snapshot for each batch. `igloo_sorted_writes_total`
counts these writes.

- Only an `ORDER BY` of the result's columns is sorted in ranges: by name,
  alias or position (`ORDER BY audience_id, ver`, `ORDER BY 2 DESC NULLS
  FIRST`), in any direction. One of other expressions (`ORDER BY
  lower(name)`) sorts at once, as before, as does one with `LIMIT` or
  `DISTINCT`, an `INSERT` with parameters or into a member table of an
  [ID domain](#id-domains), and a result with `HUGEINT`, `BIT`, `BIGNUM`
  or `UNION` columns, which Parquet files do not keep as they are.
- `IGLOO_SORT_SPILL_BUDGET=off` sorts every write at once.


### Aggregates too large for memory

DuckDB keeps a group's values in memory, for each list or string
aggregate (`list`, `string_agg`, Snowflake's `ARRAY_AGG`, `ARRAY_UNIQUE_AGG`
and `LISTAGG`) and each `DISTINCT` aggregate, until the aggregate is done,
and does not spill them well. A `CREATE TABLE ... AS` that reads such an
aggregate, of more groups than a quarter of DuckDB's memory holds their
states for as its plan estimates, fills the table in passes instead, each
over the groups whose keys hash to its number. A dbt model that grouped tens
of millions of rows into millions of groups, with several such aggregates,
ran out of memory in one run after spilling 307 GiB.

The passes give the rows one run would, since each group falls in one
pass, so Igloo runs in passes only a statement each of whose rows comes from
one group: it reads the aggregate once, through layers that only add
columns and filter rows, groups by one set of keys, and calls no function
whose value can change from one run to the next (`random()`, `now()`;
`error()` can be called). A statement that ran out of memory in one run, or
that the replica's memory watch stopped as the process neared its memory
limit, is filled again in passes, if it is such a statement, under what is
left of its statement timeout, and a pass that runs out of memory or is
stopped, its groups more than the plan estimated, runs again split in two,
as do the passes after it, up to 64 passes. Each pass reads the
aggregate's input again; `igloo_aggregate_passes_total` counts these
tables.

### Distinct counts

`ANALYZE table` counts the distinct values of a table's columns and keeps
the counts in the table, for DuckDB's planner. DuckDB estimates the rows
that a filter such as `audience_id = 'a1'` leaves of a table from the
column's distinct count, and from those estimates which side of a join it
builds its hash table on. Without a count it takes a fifth of the table for
any such filter: one audience of a few thousand rows in a lookup table of
billions came out at hundreds of millions, and its join with tens of
millions of rows of facts hashed the facts rather than the audience.

```sql
ANALYZE lake.public.audience_members;                -- every column
ANALYZE lake.public.audience_members (audience_id);  -- one, keeping the others' counts
```

- The counts are approximate (`approx_count_distinct`) and as of the
  `ANALYZE`; run it again when loads change a column's values much. A
  stale count changes plans, never results.
- Igloo keeps the counts in the table property `igloo.distinct-counts` (a
  JSON object of columns' counts). Each replica takes them from the catalog
  when it next loads the table, and hands them to DuckDB before it plans a
  statement.
- Columns of lists, structs, maps and unions have no count. `ANALYZE` needs
  the admin role, runs outside transaction blocks, and only on tables of
  the Iceberg catalog (not views or temporary tables). `ANALYZE` without a
  table is DuckDB's own, which counts nothing in the catalog.

### Column types

Tables take DuckDB's types that Iceberg has: numbers, text, dates and
times, `BLOB`, `UUID`, and lists (`VARCHAR[]`), maps (`MAP(VARCHAR,
BIGINT)`) and structs (`STRUCT(city VARCHAR, zip VARCHAR)`) of them, nested
as deep as you like, which Iceberg holds as its own `list`, `map` and
`struct`, so that Spark, Trino and PyIceberg read them as such.

Iceberg tables of format versions 1 and 2, the ones Igloo's catalog allows,
have no type for JSON, and Iceberg's `variant` needs version 3, which
[erasure requests](privacy.md) cannot rewrite yet. A `JSON` or `VARIANT`
column is therefore a `VARCHAR` column holding each value's JSON text, in
`CREATE TABLE`, `ALTER TABLE ... ADD COLUMN` and `CREATE TABLE ... AS`
alike; JSON inside a list, map or struct is a string holding the value's
JSON text (`JSON[]` becomes `VARCHAR[]`). Cast to `JSON` to query them as
JSON; Snowflake's dialect reads JSON text as JSON by itself, and keeps
[its `ARRAY` and `OBJECT`](snowflake-sql.md#semi-structured-columns) as
lists and maps of strings.

```sql
CREATE TABLE events (id BIGINT, payload JSON, tags VARCHAR[], attrs MAP(VARCHAR, VARCHAR));
INSERT INTO events VALUES (1, '{"page": "/home"}', ['new', 'mobile'], MAP {'plan': 'pro'});
SELECT payload::JSON ->> '$.page', tags[1], attrs['plan'] FROM events;
```

### Transactions

Writes are transactional. `BEGIN ... COMMIT` groups statements, and as in
PostgreSQL:

- once a statement in a block fails, every statement until `COMMIT` or
  `ROLLBACK` fails with SQLSTATE `25P02`, and `COMMIT` rolls the block back;
- `BEGIN` inside a block, and `COMMIT` or `ROLLBACK` outside one, only warn;
- a query string with several statements (see
  [differences](#differences-from-postgresql)) runs them in one transaction,
  unless they hold transaction statements of their own.

As in Snowflake, a statement that creates, alters, renames, drops or
comments on a schema, table or view in the Iceberg catalog commits the
block first and then runs on its own; the block carries on in a new
transaction. A later `ROLLBACK` does not undo it, nor what came before it in
the block. Temporary tables and views stay in the block. dbt builds models
this way: `CREATE TABLE ... AS`, then `ALTER TABLE ... RENAME TO` to swap the
new table in, all in one block.

`SAVEPOINT` and `RELEASE SAVEPOINT` are accepted. `ROLLBACK TO SAVEPOINT`
cannot undo changes: it works when nothing changed since the savepoint,
which lets psycopg's and SQLAlchemy's nested blocks recover from a failed
query, and otherwise fails with SQLSTATE `0A000`.

## Views

Views are stored in the Iceberg catalog as Iceberg views with DuckDB SQL, so
every replica and restart sees them:

```sql
CREATE VIEW recent_orders AS
  SELECT * FROM orders WHERE o_orderdate > current_date - INTERVAL 30 DAY;
CREATE OR REPLACE VIEW order_totals (customer, total) AS
  SELECT o_custkey, sum(o_totalprice) FROM lake.public.orders GROUP BY 1;
ALTER VIEW order_totals RENAME TO customer_totals;  -- ALTER TABLE works too
DROP VIEW IF EXISTS recent_orders;
```

- Query a view by any name: `recent_orders`, `public.recent_orders` or
  `lake.public.recent_orders`. In listings (`information_schema`, `\dv`)
  views appear under the database `memory`, where each replica keeps its
  copy. An unqualified name finds views on the search path as it finds
  tables: after `SET search_path = sales`, `v` is `sales.v`. Only admins
  may change `memory`, and so only they may put it first on the search
  path.
- An unqualified name in a view is the view's own schema's table or view
  of that name, if it has one, as in Snowflake and as the view's Iceberg
  default namespace (its schema) says: a view in `sales` that reads
  `orders` reads `sales.orders`, whatever the search path of the session
  that created it or reads it. Igloo stores such names qualified
  (`lake.sales.orders`). Other unqualified names resolve when the view is
  queried, against the querying session's search path, as in DuckDB; a
  CTE keeps its name. Schema-qualified table names are stored with the
  catalog's name: `sales.orders` becomes `lake.sales.orders`.
- A view that a replica cannot load, because a table it reads is missing,
  say, is listed with its columns but fails a statement that reads it,
  directly, through other views or in a new view's body, with the reason
  (`view sales.v could not be loaded: ...`). Such a statement syncs the
  replica's views first, so the view loads as soon as the cause is fixed.
- Creating, replacing, renaming or dropping a view takes effect at once for
  every session on the replica that does it. A view created on one replica
  reaches the others within 30 seconds, or at once when a query there names
  it.
- Writers create, rename and drop views, as do users with `CREATE` on the
  view's schema. Other engines see the views in the catalog but cannot run
  their DuckDB SQL. `ALTER VIEW` supports only `RENAME TO`; a renamed view
  keeps its grants and comments, and views that read it by its old name
  fail until they are replaced. `DROP VIEW ... CASCADE` drops only the view.
- `CREATE VIEW` and `ALTER VIEW ... RENAME TO` reject schema or view names
  containing `+` or an ASCII control character.
- A view runs with the privileges of whoever queries it: reading one needs
  `SELECT` on the tables it reads (see [grants](#roles-and-grants)).

## Comments

```sql
COMMENT ON SCHEMA public IS 'Shared tables';
COMMENT ON TABLE orders IS 'One row per order';
COMMENT ON COLUMN orders.o_totalprice IS 'In dollars';
COMMENT ON VIEW order_totals IS 'Updated live';
COMMENT ON COLUMN order_totals.total IS 'Lifetime revenue';
COMMENT ON TABLE orders IS NULL;  -- remove
```

Comments are stored as Iceberg metadata: a `comment` property of the table,
view or namespace and the columns' doc strings (a view's in a new version of
the view), which Spark and Trino also read. Clients see them as in
PostgreSQL, through `obj_description`, `col_description` and
`pg_description` (psql's `\dt+` and `\d+` show them), in
`information_schema`, in the [catalog's views](catalog.md) such as
`igloo.tables`, and in one listing:

```sql
SELECT table_schema, table_name, column_name, comment FROM igloo_comments();
```

Each user sees the comments of the objects they may see (see
[the catalog](catalog.md#who-sees-what)). Owners of an object may comment on
it too. A replica rereads every table's comments in the background every 30
seconds while queries read them, so comments set on another replica can take
that long to appear.

## Roles and grants

Every user has one built-in role that applies to the whole warehouse, set
with `CREATE USER ... ROLE` and `ALTER USER ... ROLE` (see
[operations](operations.md#users-and-roles)): `admin`, `writer`, `reader`,
or `none`, which allows nothing on its own. Grants add privileges on
schemas and tables of the Iceberg catalog, to a user directly or to a custom
role that users are given. Only admins create roles and grant; the syntax is
PostgreSQL's:

```sql
CREATE USER nora WITH PASSWORD 'a-long-password' ROLE none;
CREATE ROLE analysts;
GRANT analysts TO nora;
GRANT SELECT ON TABLE sales.orders TO analysts;   -- TABLE is optional; views too
GRANT SELECT, INSERT ON SCHEMA staging TO analysts;  -- every table in it, now and later
GRANT SELECT ON ALL TABLES IN SCHEMA finance TO analysts;  -- the tables there now
GRANT CREATE ON SCHEMA sandbox TO nora;
GRANT ALL PRIVILEGES ON SCHEMA sandbox TO nora;  -- SELECT, INSERT, UPDATE, DELETE, CREATE
GRANT SELECT ON CONNECTION crm TO analysts;      -- a connection to another database
GRANT SELECT ON SCHEMA crm.public TO nora;       -- or one of its schemas, or crm.public.customers
REVOKE INSERT ON SCHEMA staging FROM analysts;
REVOKE analysts FROM nora;
DROP ROLE [IF EXISTS] analysts;
SHOW ROLES;
SHOW GRANTS;                       -- or TO name, ON TABLE name, ON SCHEMA name, ON CONNECTION name
```

| Privilege | On | Allows |
|---|---|---|
| `SELECT` | table, view or schema | Reading the table |
| `SELECT` | connection, or its schema or table | Reading the connection's tables, which the built-in roles do not cover (see [connections](#connections-to-other-databases)) |
| `INSERT` | table or schema | `INSERT`, `COPY ... FROM`, `COPY INTO` and `MERGE ... INSERT` into it |
| `UPDATE` | table or schema | `UPDATE` and `MERGE ... UPDATE` |
| `DELETE` | table or schema | `DELETE`, `TRUNCATE` and `MERGE ... DELETE` |
| `CREATE` | schema | Creating, replacing, altering, renaming, commenting on and dropping its tables and views, including `CREATE TABLE AS` |
| `ERASE` | `ACCOUNT` | [Erasure requests](privacy.md) and data retentions, which otherwise need admin |

A statement runs if the user's built-in role allows it, or if every access
it makes to the catalog is granted, to them or to one of their roles. So a
`reader` with `INSERT` on a table may insert into it, and a user with role
`none` may run only queries whose tables are all granted to them. How it
works and what it means:

- A grant on a schema covers every table and view in it, including ones
  created later. `ALL TABLES IN SCHEMA` covers the tables and views there
  at the time of the grant, as in PostgreSQL.
- Users with role `none` need `SELECT` on everything a statement reads,
  including the target of `UPDATE`, `DELETE` and `MERGE`, the query of
  `CREATE TABLE AS`, and the tables behind every view (see below). They can
  read the filtered system catalogs and their own [history](#query-history).
  Igloo refuses `read_parquet`, `read_csv`, `iceberg_scan`, `iceberg_metadata`,
  `glob`, `COPY ... FROM` and similar file reads because they could bypass
  table grants. Statements Igloo cannot analyze, such as `PRAGMA`, are
  refused for them with SQLSTATE `42501`.
- Grants are checked for the table a name means as DuckDB binds it. A name
  with no schema, or with a schema such as `sales.orders`, is looked for
  along the session's search path; `sales.orders` only in the databases
  whose `sales` is on the path, or in the current database if none's is,
  never in a [connection](#connections-to-other-databases) whose schema of
  that name is not on the path. Where a name is found in several places on
  the path, users with role `none` need grants on each, as the statement
  would read the next if the first were dropped.
- Views run with the querying user's privileges: reading a view needs
  `SELECT` on the tables it reads. Owner's-rights views are not available.
  To show users only some rows or masked columns of a table, use
  [policies](#policies-and-tags).
- `CREATE` on a schema does not include reading or writing the tables made
  there; grant those as well.
- Grants never allow what needs `admin` (users, secrets, `ATTACH`, global
  settings), writing files with `COPY ... TO`, temporary tables, creating or
  dropping schemas, or changing table properties.
- Grants follow tables by name. Dropping a table or view through Igloo
  removes its grants, and renaming one moves them; `CREATE OR REPLACE`
  keeps them.
- Grant and role changes apply at once on the replica that made them and
  within 30 seconds on the others, also to statements prepared before.

The `information_schema` and `pg_catalog` compatibility views filter
schemas, tables, views, columns, functions and attached connections for
each session. Their `igloo_metadata_visible` filter checks the caller's
grants, ownership and clean-room visibility. The [catalog's views](catalog.md)
also show only objects visible to the caller.

Users with role `none` get `permission denied` (SQLSTATE `42501`) for
unrestricted `SHOW` listings and direct calls to these metadata functions.
The same rule applies to readers and writers when a connection is attached
or a clean-room confinement exists.

- `duckdb_tables`, `duckdb_views`, `duckdb_columns`, `duckdb_schemas`,
  `duckdb_constraints`, `duckdb_dependencies`, `duckdb_indexes`,
  `duckdb_databases`, `duckdb_sequences`, `duckdb_functions`, `duckdb_types`
- `duckdb_approx_database_count`, `duckdb_table_sample`, `sql_auto_complete`,
  `pragma_database_size`, `pragma_metadata_info`, `pragma_storage_info`

`SHOW TABLES` uses the filtered catalog. `DESCRIBE`, `SUMMARIZE`,
`pragma_table_info` and `pragma_show` check
whether the caller may see the target. A missing grant also gets SQLSTATE
`42501`, with a message such as `permission denied for nora: SELECT on
table public.orders needs the reader role or a SELECT grant`.

## Policies and tags

Masking policies replace a column's values and row access policies hide
rows, for every user and statement, as in Snowflake; tags classify columns
and can mask every column that has them. Admins create and attach them:

```sql
CREATE MASKING POLICY mask_email AS (val VARCHAR) RETURNS VARCHAR ->
  CASE WHEN is_role_in_session('pii_reader') THEN val ELSE '***' END;
ALTER TABLE crm.contacts ALTER COLUMN email SET MASKING POLICY mask_email;

CREATE ROW ACCESS POLICY client_rows AS (cid VARCHAR) RETURNS BOOLEAN ->
  is_role_in_session('admin')
  OR EXISTS (SELECT 1 FROM governance.client_access a
             WHERE a.client_id = cid AND is_role_in_session(a.role_name));
ALTER TABLE crm.contacts ADD ROW ACCESS POLICY client_rows ON (client_id);

CREATE TAG pii ALLOWED_VALUES 'email', 'device_id';
ALTER TAG pii SET MASKING POLICY mask_email;
ALTER TABLE crm.leads ALTER COLUMN email SET TAG pii = 'email';

SHOW POLICIES;
SELECT * FROM igloo.policy_references;
```

[Masking, row access policies and tags](security-policies.md) describes every
statement, how policies apply and what they refuse.

## ID domains

An ID domain gives the values of identifier columns, in every table that
holds them, dense integer ids from 0: one id per person, say, across the
tables of attributes, segments and events. Counting distinct people over
these ids, and keeping sets of them as bitmaps, costs far less than over
text identifiers. Admins create a domain with the type of its values and the
tags its identifiers carry, and make columns its members:

```sql
CREATE TAG pii;
CREATE ID DOMAIN people (VARCHAR) TAG pii = 'person_id' COMMENT = 'one id a person';
ALTER TABLE crm.contacts ALTER COLUMN person_id SET TAG pii = 'person_id';
ALTER TABLE crm.contacts ALTER COLUMN person_id SET ID DOMAIN people;
SHOW ID DOMAINS;

ALTER TABLE crm.contacts ALTER COLUMN person_id UNSET ID DOMAIN;
DROP ID DOMAIN people;
```

- A domain's values are `VARCHAR`, `UUID`, `BIGINT` or `INTEGER`. Its
  dictionary, the values and their ids, is the table
  `igloo_domains.<domain>` of the catalog, whose `value` column carries the
  domain's tags, so that an [erasure request](privacy.md) finds the
  dictionary as it finds the tables.
- The dictionaries are Igloo's own. The row access policy
  `igloo_id_domain_dictionary`, which is false, guards each, so no user's
  statement, an admin's included, reads their rows, and they count as
  protected tables wherever Igloo serves tables or files ([Delta
  Sharing](sharing.md), [clean rooms](clean-rooms.md), its Iceberg REST
  endpoint, reads of the warehouse's files). No one may write to, create,
  drop or alter anything in the schema `igloo_domains`, or change that
  policy; their names still show in listings. Nor may anyone put it on the
  search path or make it the current schema (`SET search_path`, `SET
  schema`, `USE`), which `igloo_bitmaps` and `igloo_refresh` share.
- A member column must have the domain's type and carry its tags. `SET ID
  DOMAIN` adds the column `_igloo_id_<column>` (`BIGINT`) beside it and
  records the membership in the table property
  `igloo.id-domain.<column>`; other Iceberg engines see that column as a
  nullable `BIGINT` that Igloo fills and they should not write. `UNSET ID
  DOMAIN` drops it again. Like policies, memberships stay with a table's
  name when it is dropped or replaced.
- The columns that hold ids are Igloo's own. Statements read member
  tables as if they did not have them, `SELECT *` included, views too, for
  every user; `information_schema.columns`, `pg_attribute` and
  `igloo.columns` leave them out. `DESCRIBE` shows their names on a visible
  table, as does `duckdb_columns()` for callers allowed to use it. No
  statement may name a column, or anything else, beginning with
  `_igloo_id_`. Delta Sharing refuses a member table, whose
  files hold the ids: share a copy made with `CREATE TABLE ... AS SELECT *`,
  which leaves them out. Igloo's Iceberg REST endpoint gives member tables
  to admins only, and a clean room's dataset of one has the columns
  without the ids.
- Igloo fills the ids. A write to a member table (`INSERT`, `COPY INTO`,
  `CREATE [OR REPLACE] TABLE ... AS` of a member table's name) writes the
  ids of the values the dictionary has as it writes the rows, and before
  the statement returns gives the values it lacks new ids and fills them
  in; with `IGLOO_ID_SYNC_MIN_ROWS` set, a smaller write leaves that to a
  pass about 30 seconds later, which the writes to a table meanwhile share. Giving new ids takes the domain's lease for as long as one append to
  the dictionary takes, so writers of tables in one domain wait for each
  other only for that, and those of different domains never. A writer that
  does not get the lease within 5 seconds, writes inside a transaction
  block, other engines' writes and rows whose member column an `UPDATE`
  changed keep `NULL` ids until maintenance fills them, at the start of its
  next pass. Counts through ids treat a table with such rows as not
  mapped, and an id is never wrong: each value has the one id its
  dictionary entry gives it. A fill of a million rows or more, such as a
  table's first, writes the data files that hold them again, one after
  another, each with its rows in their order and the ids added, as
  compaction writes files, within `IGLOO_MAINTENANCE_MEMORY`: a table laid
  out by a column, say by audience, keeps its layout, and filters on that
  column keep skipping the files and row groups they skipped. Fewer rows,
  and tables whose files Igloo cannot write again (with deletion vectors,
  or more values without ids than a quarter of that memory holds), are
  filled by an `UPDATE`.
- With `IGLOO_ID_DOMAINS=true`, a query's `count(DISTINCT t.c)` of a
  member column `c` counts the ids beside it instead, as 32-bit integers,
  which is faster and lets large counts use bitmaps; the result is the
  same. It does so only when the table's current snapshot has every row's
  id, and reads the table at that snapshot; a prepared statement is
  prepared again when the table changes. Snowflake's `COUNT(DISTINCT c, d)`
  counts the ids too. `t` may also be a common table expression, a
  subquery or a view that selects the member column unchanged, by name or
  through a star, from another such step or from the member table, past
  joins, filters, windows and unnests of other columns: the ids come up
  the same steps in a column of their own. A view on the way is expanded
  in the statement, as policies expand it, for users whose role reads the
  whole warehouse and where no policy applies to the view. The count
  counts the values as written when a step on the way transforms the
  column, groups, combines queries (`UNION`), or is a common table
  expression that renames its columns by position, when a `*` or a
  whole-row reference to a common table
  expression on the way could show the ids, when `t` is another
  database's table, when a row access policy, clean room or masking policy
  (on `c`) applies to the table for anyone, when the statement has `*` or
  `COLUMNS(...)` over the table where the count reads it or uses its alias
  as a value, when the table reads a version or sample of its own, and in
  statements other than queries. A session counts the values itself with
  `SET igloo_id_counts = off` (`RESET`, `SHOW igloo_id_counts`).
- Writes to a member table keep its ids right. An `INSERT` that names no
  columns (`INSERT INTO t VALUES ...`, `INSERT INTO t SELECT ...`) names the
  table's columns other than the ids', as does a `MERGE`'s `INSERT VALUES`;
  the ids of new rows start out `NULL`. An `UPDATE`, or a `MERGE`'s `UPDATE
  SET`, that sets a member column sets its ids to `NULL` too, so no row keeps
  the id of a value it no longer holds. A `MERGE`'s `UPDATE BY NAME` (or `BY
  POSITION`) into a member table is refused: name the columns instead.
  Other engines' writes should do the same: name their columns, and set
  `_igloo_id_<column>` to `NULL` where they change `<column>`.
- `UPDATE`, `DELETE` and `MERGE` of member tables take the forms tables
  with policies take: no `WITH` clause before them.
- Ids are never handed out twice and stay below 2^32, the range of a 32-bit
  bitmap. A domain that has handed out all of them hands out no more, the
  ids of values it has not seen stay `NULL`, and the log says so as an
  error; ids never wrap. `igloo_id_domain_ids_assigned_total`,
  `igloo_id_domain_rows_filled_total` and
  `igloo_id_domain_assignments_skipped_total` count assignments.
- Columns join domains only with `IGLOO_ID_DOMAINS=true`, which is off by
  default. Only admins change domains; anyone may list them.
- A statement that counts a domain's ids, `count(DISTINCT CAST(t._igloo_id_c
  AS UINTEGER))`, and reads at least `IGLOO_BITMAP_MIN_ROWS` rows of the
  catalog's tables (10 million by default, as their metadata counts them)
  counts them in roaring bitmaps, a few bytes an id, where DuckDB's hash
  holds every pair of group and id and spills to disk once those outgrow
  memory. Its results are the same. A statement whose bitmaps do not fit
  in the memory DuckDB has for them runs once more counting with the hash.

## Bitmap indexes

A bitmap index keeps, for a member column of an [ID domain](#id-domains), a
roaring bitmap of its values' ids for each combination of the values of a
few other columns of the table: the people in each segment, say, or in each
audience's version. Igloo builds it and keeps it up to date in the
background. Bitmap indexes exist only with `IGLOO_BITMAP_INDEXES=true`,
which is off by default and needs `IGLOO_ID_DOMAINS=true`. A session that
should count from the tables turns their reads off for itself with `SET
igloo_bitmap_indexes = off` (`RESET`, `SHOW igloo_bitmap_indexes`).

```sql
ALTER TABLE crm.segments ADD BITMAP INDEX people_by_segment ON (segment_name) FOR person_id;
ALTER TABLE crm.contacts ADD BITMAP INDEX everyone ON () FOR person_id;
ALTER TABLE web.browsing ADD BITMAP INDEX by_keyword ON (ELEMENTS(keywords)) FOR person_id;
SHOW BITMAP INDEXES;
ALTER TABLE crm.segments DROP BITMAP INDEX people_by_segment;
```

- `FOR` names a member column, whose ids the bitmaps hold; `ON` names up to
  four other columns of plain types, one bitmap for each combination of their
  values (`ON ()`, one bitmap for the whole table). `ON (ELEMENTS(c))` keeps
  a bitmap for each element of the list column `c`'s lists instead, of the
  people whose rows hold it, for the [report API](media-analytics.md#report-api);
  counts in SQL do not read it. Only admins add and drop indexes; anyone may
  list them. A column keeps its domain while an index holds its ids.
- An index's bitmaps are the table `igloo_bitmaps.<name>` of the catalog,
  in CRoaring's portable format, one row for each combination, for one
  snapshot of the table, with the combination's rows that have ids
  (`row_count`) and its distinct members (`members`). Tables of indexes
  added before Igloo recorded these leave them out; drop and add such an
  index for the [report API](media-analytics.md#report-api) to read it. Like the dictionaries, the tables are Igloo's own:
  the row access policy `igloo_bitmap_index` keeps every user's statement
  from their rows, no one may write to, create, drop or alter anything in
  the schema `igloo_bitmaps`, and they count as protected wherever Igloo
  serves tables or files.
- After a statement writes the table, and at each maintenance pass once ids
  are mapped, Igloo brings the bitmaps to the table's current snapshot: an
  append adds the appended files' bitmaps, a compaction or clustering keeps
  them as they are, and anything else builds them again from the snapshot.
  A snapshot whose member values do not all have ids yet gets no bitmaps
  until mapping fills them in. An [erasure request](privacy.md) empties each
  index of its people's domain whose bitmaps, in any snapshot of the index's
  table, hold one of their ids, expiring the table's other snapshots and
  deleting their files, once no table's snapshot holds the people's values;
  the index is then built again, without them, and verification counts the
  index rows still holding the ids (`id_sets`). A build that fails, as when object storage
  turns requests away under load, is tried again after 30 seconds, 2
  minutes and 8 minutes, then at the next maintenance pass. Each build
  sizes its table's row groups (`write.parquet.row-group-size`) to hold
  about 32 MiB of bitmaps, a bitmap of a large domain taking tens of
  megabytes, so that neither the build nor a statement reading them holds
  more than that at once a thread. `SHOW BITMAP INDEXES` says which
  snapshot an index's bitmaps are of, and whether that is the table's
  current one.
- A count of distinct members that indexes hold reads their bitmaps
  instead of the table: `SELECT g, count(DISTINCT t.c) AS n FROM tbl AS t
  [WHERE ...] [GROUP BY g]`, where the keys and the filter use only the
  columns of an index of `tbl` for `c`, and the same count of the members
  that are also in another table's set, `... JOIN a ON a.x = t.c`, with `a`
  a table, or a CTE or subquery `SELECT [DISTINCT] x FROM tbl2 [WHERE ...]`
  filtered by the columns of an index of `tbl2` for `x`, a member of the
  same domain. Tables may be read through views that select their columns
  under the same names (a column list may name them again), from the table
  alone or from it `LEFT JOIN`ed to other tables of the catalog, with no
  `WHERE`, grouping, `DISTINCT` or limit: such a view has the table's
  members (one that joins a clean room's table is read as it is). Each
  select item with such a count needs a name (`AS n`).
- Igloo reads bitmaps only when they are of the table's current snapshot,
  when no row access policy, clean room or masking policy (direct or through
  a tag) applies to the table or view, the member column or the columns the
  count groups and filters by, for whoever runs the statement, and when the
  user's role reads the whole warehouse (users with the role `none` read the
  tables). Other references to those tables in the statement read the same
  snapshot, and a prepared statement whose tables changed reads the tables
  until the bitmaps catch up. A statement whose bitmaps do not fit in the
  memory DuckDB has for them (`rb_memory_budget`) runs once more from the
  tables. No statement may name `igloo_bitmaps`, nor reach its tables
  through the search path; only the reads Igloo writes skip the
  `igloo_bitmap_index` policy, and any other read of an index's table gets
  it, and no rows.



[Erasure requests](privacy.md) delete a person's data from every table
whose columns are tagged with their identifiers, physically and with a
record that shows it, for GDPR and CCPA requests. Admins and holders of
`ERASE ON ACCOUNT` make them:

```sql
GRANT ERASE ON ACCOUNT TO privacy_officer;
ERASE SUBJECT WHERE pii.email = 'ann@example.com' DRY RUN;   -- what it would erase, and nothing more
ERASE SUBJECT WHERE pii.email = 'ann@example.com' OR pii.device_id IN ('6F9619FF-...', '0C8C2A9E-...');
SHOW ERASURE REQUESTS;                       -- or SELECT * FROM igloo.erasure_requests
CONFIRM ERASURE REQUEST '01a14588-...';      -- one held because it would delete much of a table; not by its requester
CANCEL ERASURE REQUEST '01a14588-...';       -- one that has not begun deleting
CLOSE ERASURE REQUEST '01a14588-...';        -- admins only: the last resort for a blocked one
ALTER TABLE marts.impressions SET (data_retention_days = 30);
ALTER TABLE marts.impressions RESET (data_retention_days);
SELECT * FROM igloo.data_retention;
```

## Query history

Every statement and login is recorded: `igloo.query_history` and
`igloo.login_history` list them, newest first. Admins see everyone's;
other users see their own. The [catalog](catalog.md) works out lineage and
table usage from it.

```sql
SELECT start_time, user_name, outcome, duration_ms, query_text
FROM igloo.query_history
WHERE outcome <> 'ok'
ORDER BY start_time DESC LIMIT 20;

SELECT event_time, user_name, result, reason, client_address
FROM igloo.login_history WHERE result = 'failure';
```

| `igloo.query_history` column | Meaning |
|---|---|
| `query_id`, `session_id` | Identify the statement and the session that ran it |
| `user_name`, `role` | Who ran it, and their built-in role then |
| `start_time`, `end_time`, `duration_ms` | When it ran, and for how long, including sending results |
| `outcome`, `sqlstate` | `ok`, `error`, `denied` or `canceled`, and the error's SQLSTATE |
| `row_count` | Rows returned or changed, or written by `CREATE TABLE ... AS`, when known |
| `statement_type` | Such as `SELECT`, `CREATE TABLE` or `GRANT` |
| `query_text` | The statement as sent, with passwords and secrets replaced by `'***'` |
| `tables_read`, `tables_written` | Catalog tables the statement read and wrote, as `catalog.schema.table`, and in `tables_read` the [connections'](federation.md) tables it read, as `connection.schema.table`: for users with the role none, those their grants were checked for; for others, those its text names, views expanded, as worked out after it ran (see [lineage](catalog.md#lineage)); `NULL` when Igloo could not tell |
| `client_address`, `application_name` | Where the session came from |
| `policies` | The masking and row access policies that applied to the statement; `NULL` when none did |
| `query_tag`, `pool` | The session's [query tag](workload-management.md#query-tags), and the compute pool of the replica that ran it |
| `queued_ms` | Time it waited for its [role limits](workload-management.md#role-limits) and [the replica's](workload-management.md#the-replicas-limit) |
| `cpu_time_ms`, `bytes_read`, `memory_allocated_bytes` | What DuckDB measured while it ran; `NULL` for statements DuckDB did not run and ones that failed, 0 for those the [result cache](operations.md#result-cache) answered (see [resources](workload-management.md#resources-in-the-history)) |
| `locations_read` | Locations outside the catalog that it read files from: `COPY INTO`'s, and the files a function such as `read_parquet` names; never external tables' files, which are read through the tables |
| `job` | The task, pipe or materialized view it ran for, such as `task nightly`; `NULL` for a session's own statements |
| `workers`, `stages`, `exchanges` | How many workers ran parts of the statement ([distributed execution](distributed-execution.md)), in how many stages of tasks, and how many exchanges of rows from one stage to later ones the stages wrote; 0 when it ran on one replica |
| `plan_key` | For a statement that could run on workers, what identifies it across runs: its text without literals other than integers, and its tables' sizes to a factor of two; `auto` mode runs it where it was faster before ([distributed execution](distributed-execution.md#when)); `NULL` for others |
| `ai_calls`, `ai_cache_hits` | Requests to AI providers and distinct inputs answered from the AI cache |
| `ai_input_tokens`, `ai_output_tokens` | Input and output tokens for the statement's AI calls |
| `ai_cost_usd` | Estimated cost of those calls in US dollars at the integrations' prices |
| `ai_models` | List of models called, as `integration/model` |
| `placement` | For such a statement, where it ran and why: `this replica`, how many workers, or `the large worker`, and `auto` mode's reason, such as `4 workers: one machine should take 97 s and workers 33 s; 4 workers, 33 s, within a fifth of the fastest, 16 workers at 28 s, for 30% of its cost` (see [when](distributed-execution.md#when)); `NULL` for others |
| `catalog_wait_ms` | Time it waited for the replica's catalog lock, which DDL holds alone and preparing, binding and listings of the catalog (`information_schema`, `SHOW`, `DESCRIBE`) hold shared (see [concurrency on a replica](operations.md#concurrency-on-a-replica)) |

`igloo.login_history` has `event_time`, `user_name`, `result` (`success` or
`failure`), `reason`, `client_address`, `application_name`, `session_id`,
`auth_method` (`password`, `token`, `sso` or `access_token`, when known) and
`token_name`, the [access token](sso.md#access-tokens) a login used.
The runs of tasks, pipes, materialized views and alerts are in
`igloo.task_history`, the files `COPY INTO` loaded in
`igloo.load_history`, and what alerts found and sent in
`igloo.alert_history`, with the same rule: admins see everything, other
users their own (see [loading](loading.md#tasks) and
[alerts](alerts.md#alert-history)).

History is kept for `IGLOO_AUDIT_RETENTION` (90 days by default). Rows arrive
in the background, usually within a second or two of the statement ending.
Reading the views fetches history page by page, so `LIMIT` without `ORDER BY`
reads only the newest pages; filters and sorts read everything visible.

`igloo.usage` sums the history by day, compute pool, user, role and query
tag, with each group's share of the day's compute cost; see
[usage and cost](workload-management.md#usage-and-cost).

## Query tags and role settings

```sql
SET query_tag = 'client:acme;campaign:q4';         -- recorded with every statement
ALTER ROLE analysts SET max_concurrent_statements = 4;
ALTER ROLE analysts SET statement_timeout = '15min';
ALTER ROLE analysts SET memory_limit = '8GB';
ALTER USER ana SET query_tag = 'client:acme';      -- a default for her sessions
ALTER ROLE analysts RESET ALL;
SHOW ROLE SETTINGS;
```

Only admins can change role and user defaults. `ALTER ROLE` accepts a
custom role, a built-in role (`reader` applies to every reader) or a user.
`ALTER USER` sets defaults for a user. The settings are `query_tag`,
`statement_timeout`, `statement_queued_timeout`, `max_concurrent_statements`, `memory_limit`,
`ai_max_calls`, `ai_max_cost_usd` and `sql_dialect` (the starting
[SQL dialect](snowflake-sql.md)). See [workload management](workload-management.md)
for how the limits combine and how Igloo enforces them.

## Delta Sharing

Admins share tables with outside recipients and read partners' shares as
external tables, with statements Igloo carries out itself:

```sql
CREATE SHARE acme_reporting;
ALTER SHARE acme_reporting ADD TABLE marts.campaign_daily;
CREATE RECIPIENT acme;                        -- returns a one-time activation link
GRANT SELECT ON SHARE acme_reporting TO RECIPIENT acme;

CREATE PROVIDER tvco_ads FROM '<the partner''s profile file>';
CREATE EXTERNAL TABLE partners.viewership FROM SHARE tvco_ads.tv.viewing.daily;
SELECT count(*) FROM partners.viewership;
```

External tables are read-only and take grants like any table. See
[Delta Sharing](sharing.md) for every statement, what recipients receive,
and the security model.

## Connections to other databases

Admins can connect PostgreSQL, MySQL and Snowflake databases and external
Iceberg REST catalogs (`TYPE iceberg`). Igloo queries them in place,
read-only, alongside its own Iceberg tables. See [connections](federation.md).

```sql
CREATE CONNECTION crm TYPE postgres
  WITH (host 'crm.db.example.com', database 'crm', user 'igloo_ro', password 'a-long-password');
-- each replica attaches it when it next starts
GRANT SELECT ON SCHEMA crm.public TO analysts;
SELECT count(*) FROM lake.public.audiences a JOIN crm.public.customers c ON c.email = a.email;
ALTER CONNECTION crm SET (password 'a-new-password');  -- applies without a restart
SHOW CONNECTIONS;
DROP CONNECTION crm;
```

A connection's tables need a `SELECT` grant on them, their schema or the
connection for everyone but admins, readers and writers included, and
masking and row access policies apply to them as to Iceberg tables. The
functions that run SQL on the remote database (`postgres_query`,
`mysql_query` and the like) are refused for everyone.

## Clean rooms

An agency and its partners measure overlap, reach and conversions on their
joined people-level data without seeing each other's rows, through
templates every party approves:

```sql
CREATE CLEAN ROOM tv;
ALTER CLEAN ROOM tv ADD COLLABORATOR agency ROLE agency_analysts;
ALTER CLEAN ROOM tv ADD COLLABORATOR tvco RECIPIENT tvco_ads PROVIDER tvco;
ALTER CLEAN ROOM tv ADD DATASET crm OF agency FROM marts.crm JOIN ON (email_sha256) GROUP BY (segment);
ALTER CLEAN ROOM tv ADD TEMPLATE overlap
  FROM BUILTIN audience_overlap (left => crm.email_sha256, right => exposures.email_sha256, by => crm.segment) RUN BY (agency);
ALTER CLEAN ROOM tv APPROVE TEMPLATE overlap VERSION 1;
RUN CLEAN ROOM tv TEMPLATE overlap;
SHOW RUNS IN CLEAN ROOM tv;
```

[Clean rooms](clean-rooms.md) describes every statement, what templates may
do, how runs protect the data, and what they cannot protect.

## Time travel

Every write creates an Iceberg snapshot, and you can query earlier ones:

```sql
SELECT * FROM iceberg_snapshots('lake.public.events');
SELECT * FROM events AT (VERSION => 7983066988386993768);
SELECT * FROM events AT (TIMESTAMP => TIMESTAMP '2026-10-01 00:00:00');
```

Time travel reaches back as far as the snapshot retention: 7 days by default
(`IGLOO_SNAPSHOT_RETENTION`), or a table's own
`history.expire.max-snapshot-age-ms`. Older snapshots are expired by
[table maintenance](operations.md#table-maintenance). A
[tag](#branches-and-tags) keeps a snapshot for as long as you need it.

## Clones

A clone is a full copy of a table, or of a schema's tables and views, that
costs nothing to make. It is a new Iceberg table whose metadata points at
its source's data and delete files, so no data is copied and no storage is
added, however large the table: making one takes moments. From then on the
two are separate tables. Writes to either go to new files of that table's
own, which the other never sees, and only those new files cost storage.

```sql
CREATE TABLE dev.orders CLONE prod.orders;
CREATE OR REPLACE TABLE dev.orders CLONE prod.orders AT (TIMESTAMP => now() - INTERVAL 1 DAY);
CREATE TABLE dev.orders_v7 CLONE prod.orders AT (SNAPSHOT => 7983066988386993768);
CREATE TABLE dev.orders_q3 CLONE prod.orders AT (TAG => 'q3_close');
CREATE SCHEMA dev CLONE prod;                  -- every table and view
CREATE OR REPLACE SCHEMA dev CLONE prod;       -- make dev a fresh copy of prod
```

- **Which snapshot.** Without `AT`, the source as it is now. `AT
  (TIMESTAMP => expression)` takes the source as of a time, as far back as
  [time travel](#time-travel) reaches; `AT (SNAPSHOT => id)`, or `VERSION =>`
  as in time travel, one snapshot; `AT (BRANCH => 'name')` or `AT (TAG =>
  'name')` the snapshot a [branch or tag](#branches-and-tags) names. A
  schema is cloned as it is now or as of a time.
- **What it has.** The source's columns, as of the snapshot cloned, its
  table and column comments and its table properties, snapshot retention
  included. Its history starts at the snapshot cloned: time travel on the
  clone reaches no further back, and the source's branches and tags are not
  cloned.
- **Schemas.** `CREATE SCHEMA ... CLONE` clones every table of the source
  schema and copies every view's SQL. As in Snowflake, a view's SQL is kept
  as it is, so a view that reads `lake.prod.orders` reads the source's table
  still; views that leave out the schema read whatever the reader's search
  path finds. A materialized view is cloned as a table, which nothing
  refreshes. `OR REPLACE` clones each table over the one of the same name,
  and drops the tables and views of the schema that the source does not
  have. A schema clone is not atomic: if a table cannot be cloned, the
  error names it, the tables cloned so far stay, and running the statement
  again finishes the job.
- **Who may clone.** Cloning a table needs `SELECT` on it, or the reader
  role, and `CREATE` on the clone's schema, or the writer role: what
  `CREATE TABLE ... AS SELECT * FROM` it needs. Cloning a schema needs the
  writer role, as creating a schema does.
- **Grants.** A clone starts with no grants of its own, as any new table
  does; grants follow names, so a clone made again under a name keeps the
  grants on that name. A schema's clone gets the source schema's own grants,
  which cover every table in it, now and later; grants on the source's
  tables are not copied.
- **Policies.** A clone gets every masking policy, row access policy and
  tag of its source, so no user sees more of the clone than of the source:
  cloning is no way around [policies](#policies-and-tags). They are in place
  before the clone exists. Other replicas take up to 30 seconds to learn of
  a policy change, so the first clone of a table with policies under a new
  name waits that long before it is created; making it again under that
  name, as a development copy is every day, does not wait. A table of the
  clone's name that has a different policy or tag value of its own is not
  replaced: an admin decides which applies first.
- **Clean rooms.** A table a [clean room](clean-rooms.md) keeps to a party,
  or a schema holding one, is cloned by that party alone, and only that
  party reads its branches, tags and snapshots or changes them.
- **Readers.** Like a table made with `CREATE TABLE AS`, a clone may be read
  by whoever may read its schema. Unlike one, it holds every row of the
  source behind the source's policies, so a user whose roles a row access
  policy admits sees those rows in the clone, even without `SELECT` on the
  source. Clone tables with policies into schemas that only their intended
  readers can read.
- **History.** `CLONE` statements are recorded in
  [`igloo.query_history`](#query-history) with the source in `tables_read`
  and the clone in `tables_written`.
- **Storage.** Table maintenance never deletes a file a clone still reads,
  whichever table is compacted, expires snapshots, loses orphan files or is
  dropped; a source's old files are deleted once no clone reads them either.
  A clone made again under a name, with `OR REPLACE`, deletes the files of
  the one it replaces, unless clones read them, and none of its source's.
  See [files that clones share](operations.md#files-that-clones-share).
- **Other engines.** Through the [Iceberg REST
  catalog](external-engines.md#clones), engines get no storage credentials
  for a clone, and cannot purge a table whose files clones read nor delete
  its files with the credentials they get for it.
- **When the catalog fails.** A clone the catalog made though its answer
  was lost, or reading the clone back failed, is kept and reported made.
  When Igloo cannot learn whether the catalog made it, the statement fails
  and says so; a clone it made is complete, and its source's files are
  kept for it.
- Tables of format version 1 and encrypted tables cannot be cloned, nor can
  a view on its own. `CLONE` runs outside transactions.

## Branches and tags

Iceberg tables can have named references to their snapshots. A tag names
one snapshot and keeps it, however old it gets, until it is dropped: a
quarter-end close, the table before a backfill. A branch is a line of
snapshots of its own. (These are snapshot tags, not the
[tags](#policies-and-tags) that classify columns.)

```sql
ALTER TABLE events CREATE TAG q3_close;                         -- the current snapshot
ALTER TABLE events CREATE TAG before_fix AT (TIMESTAMP => TIMESTAMP '2026-10-01 00:00:00');
ALTER TABLE events CREATE BRANCH audit AT (TAG => 'q3_close');
ALTER TABLE events CREATE OR REPLACE BRANCH audit;               -- move it to the current snapshot
SELECT count(*) FROM events AT (TAG => 'q3_close');
SELECT * FROM events e AT (BRANCH => 'audit') WHERE e.kind = 'click';
SHOW BRANCHES ON events;                                        -- branches and tags, main first
ALTER TABLE events FAST FORWARD main TO audit;
ALTER TABLE events DROP TAG IF EXISTS q3_close;
ALTER TABLE events DROP BRANCH audit;
```

- `AT` takes what time travel and clones take: `TIMESTAMP`, `SNAPSHOT`,
  `BRANCH` and `TAG`. `CREATE ... IF NOT EXISTS` leaves an existing branch
  or tag alone; `OR REPLACE` moves it.
- **Branches are read-only in Igloo.** DuckDB 1.5's Iceberg writer commits
  every `INSERT`, `UPDATE`, `DELETE` and `MERGE` to `main`, the table
  itself. Other engines can write to a branch, as in Spark's
  write-audit-publish; `FAST FORWARD main TO audit` then publishes what they
  wrote, and is refused if `main` has commits the branch does not have. For
  changes made in Igloo, use a [clone](#clones).
- Reading a branch or tag reads the snapshot it names when the statement is
  prepared, through the table's grants and policies. `AT (BRANCH => ...)`
  and `AT (TAG => ...)` follow a table's name, or its alias, in `FROM` or
  `JOIN`.
- Branches and tags are kept until they are dropped, however old, unless
  a ref's own `max-ref-age-ms` or the table's
  `history.expire.max-ref-age-ms` says otherwise. Table maintenance keeps
  the snapshot each names, with the files it reads, a clone's included, and
  a branch's history within the snapshot retention.
- Making, moving and dropping them needs the writer role or `CREATE` on the
  table's schema; `SHOW BRANCHES` needs `SELECT` on the table. `main` cannot
  be dropped.

## A dbt development environment

Each analytics engineer can build models against a full copy of
production, made in seconds and costing no storage until their models
change it, with the same masking and row access policies as production.

As an admin, once: give Ana a schema of her own and read access to
production.

```sql
CREATE SCHEMA dbt_ana;
GRANT SELECT ON SCHEMA analytics TO ana;
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE ON SCHEMA dbt_ana TO ana;
CREATE TASK refresh_dbt_ana SCHEDULE '0 6 * * 1-5' TIMEZONE 'America/New_York' AS
  CREATE OR REPLACE SCHEMA dbt_ana CLONE analytics;
ALTER TASK refresh_dbt_ana RESUME;
```

Every weekday morning `dbt_ana` becomes a fresh copy of `analytics`, and
the tables she built there that production does not have are dropped. It
keeps the grants on `analytics` as well, so whoever may read production
may read her copy. Ana can also refresh one table herself whenever she
wants:

```sql
CREATE OR REPLACE TABLE dbt_ana.orders CLONE analytics.orders;
```

Point dbt's development target at her schema, with an
[access token](sso.md#access-tokens) as the password:

```yaml
# ~/.dbt/profiles.yml
agency:
  target: dev
  outputs:
    dev:
      type: postgres
      host: igloo.example.com
      port: 5432
      user: ana
      password: "{{ env_var('IGLOO_TOKEN') }}"
      dbname: igloo
      schema: dbt_ana
      threads: 4
```

`dbt build --select orders_daily+` then rebuilds just the models she
changed, and the ones downstream of them, in `dbt_ana`, reading every other
model from the clone; no `--defer` to production is needed. dbt's own
`dbt clone` command creates views with the PostgreSQL adapter; run `CREATE
... CLONE` instead.

## Loading and exporting data

Allow the locations to load from or export to with `IGLOO_ALLOWED_LOCATIONS`,
for example `s3://landing-bucket/`. Igloo's storage credentials are used to
read them. Writers can then:

```sql
CREATE TABLE orders AS SELECT * FROM read_parquet('s3://landing-bucket/orders/*.parquet');
INSERT INTO orders SELECT * FROM read_csv('s3://landing-bucket/new_orders.csv');
COPY orders FROM 's3://landing-bucket/more_orders.parquet' (FORMAT parquet);
COPY (SELECT * FROM orders WHERE o_orderdate >= DATE '2026-01-01')
  TO 's3://landing-bucket/export/orders_2026.parquet' (FORMAT parquet);
```

Every other file or URL is blocked, including the server's local disk.

To load drops from a landing bucket, `COPY INTO` loads every new file under
a prefix, in CSV, TSV, Parquet or JSON, compressed or not, and remembers
what it loaded so that running it again loads only new files. Pipes run it
every minute, tasks run any statement on a schedule, and materialized views
keep a query's result as a table; [Loading and scheduling](loading.md)
describes them all.

```sql
COPY INTO orders FROM 's3://landing-bucket/orders/' (PATTERN '.*[.]csv[.]gz');
CREATE PIPE orders_drops AS COPY INTO orders FROM 's3://landing-bucket/orders/';
CREATE TASK nightly SCHEDULE '0 6 * * *' TIMEZONE 'America/New_York' AS
  CREATE OR REPLACE TABLE order_summary AS SELECT o_orderdate, sum(o_totalprice) FROM orders GROUP BY 1;
```

## Types

Values go to clients as these PostgreSQL types:

| DuckDB | PostgreSQL |
|---|---|
| `BOOLEAN` | `boolean` |
| `TINYINT`, `SMALLINT`, `UTINYINT` | `smallint` |
| `INTEGER`, `USMALLINT` | `integer` |
| `BIGINT`, `UINTEGER` | `bigint` |
| `UBIGINT`, `HUGEINT`, `UHUGEINT`, `BIGNUM`, `DECIMAL(p,s)` | `numeric` |
| `FLOAT`, `DOUBLE` | `real`, `double precision` |
| `VARCHAR`, `ENUM` | `text` |
| `BLOB` | `bytea` |
| `UUID` | `uuid` |
| `DATE`, `TIME` | `date`, `time` |
| `TIMESTAMP` (any precision), `TIMESTAMPTZ` | `timestamp`, `timestamptz` |
| `INTERVAL` | `interval` |
| `JSON`, `LIST`, `ARRAY`, `STRUCT`, `MAP`, `UNION`, `VARIANT` | `json` |
| `GEOMETRY` | `text`, as WKT such as `POINT (-73.98 40.75)` |
| others (`TIMETZ`, `BIT`, ...) | `text` |

Nested values arrive as JSON, which every PostgreSQL client can read. Over
[Arrow Flight SQL](flight-sql.md), values keep DuckDB's own Arrow types
instead, nested ones included. Sketches (`sketch_hll`, `sketch_theta` and
the others) are `BLOB`s, sent as `bytea`.

## Clients

Tested with every release, by the test suite and `scripts/e2e.sh`, and
weekly by `scripts/bi-e2e.sh` (marked BI):

| Client | Version | Notes |
|---|---|---|
| psql (libpq) | 17 | Including `\dt`, `\d`, `\d+`, `\dn`, `\l`, `\du`, `\password`, `\copy ... to` |
| pgx (Go) | 5.11 | Simple protocol, and the extended protocol with named and unnamed statements |
| psycopg (Python) | 3.3 | Including server-side prepared statements, server-side cursors, transactions and `copy()` out |
| PostgreSQL JDBC | 42.7 | `DatabaseMetaData` as Tableau, Looker and DBeaver call it, result metadata of prepared and `LIMIT 0` queries, fetch-size paging |
| Ibis (Python) | 10.8 | Through its PostgreSQL backend: `sql()`, `table()`, expressions, `to_pyarrow_batches()` |
| ADBC Flight SQL driver (Python) | 1.12 | Over [Arrow Flight SQL](flight-sql.md): Arrow tables, pandas and polars, parameters, `adbc_get_objects` |
| pyarrow.flight | 26.0 | Over Flight SQL: handshake, `get_flight_info`, `do_get` |
| Arrow Flight SQL JDBC | 19.0 | Over Flight SQL: `getTables`, `getColumns`, prepared statements, `executeUpdate`, large results |
| dbt Core with dbt-postgres | 1.12, 1.11 | Seeds, views, tables, incremental `append`, `merge` and `delete+insert`, snapshots, tests, `persist_docs`, `docs generate`, `source freshness`; see [integrations](integrations.md#dbt) |
| SQLAlchemy with psycopg | 2.1 | The inspector and `MetaData.reflect`; pandas 3 `read_sql` and `to_sql` |
| polars | 2.0 | `read_database` and `write_database` through SQLAlchemy, `read_database_uri` through connectorx 0.4 and ADBC 1.12 |
| Npgsql (.NET, Power BI) | 4.0, 10.0 | BI: type loading, Power BI's navigator queries, `GetSchema`, `GetSchemaTable`, parameters |
| Metabase | 0.64 | BI: sync, native and editor-built questions |
| Apache Superset (psycopg2) | 6.1 | BI: datasets, time-series charts, SQL Lab |

[Tools and integrations](integrations.md) says how to connect dbt, BI tools
and notebooks. Schema browsers read the `pg_catalog` and
`information_schema` views, which Igloo fills in from the catalog.

Connect with any PostgreSQL connection string, for example
`postgres://ana@igloo.example.com:5432/igloo?sslmode=require`. The database
name is ignored; dbt needs it to be the catalog's name (see
[integrations](integrations.md#dbt)). The password may be an
[access token](sso.md#access-tokens) (`CREATE TOKEN`), which is how people
who sign in with single sign-on, and service accounts, connect BI tools, dbt
and scripts.

Engines that read Iceberg tables themselves, such as Spark, Trino and
PyIceberg, use Igloo's tables through its Iceberg REST catalog instead, under
the same users and grants; see [other engines](external-engines.md).

## Differences from PostgreSQL

- The SQL dialect is DuckDB's (above). PostgreSQL-only features such as
  stored procedures, triggers, sequences on Iceberg tables and
  `LISTEN/NOTIFY` are not available. Row-level security is Snowflake's
  kind: [row access policies](#policies-and-tags), not `CREATE POLICY`.
- Users, roles and passwords are managed with `CREATE USER`, `ALTER USER`,
  `DROP USER` and `SHOW USERS` (see [operations](operations.md#users-and-roles)),
  with Igloo's own options: `TYPE SERVICE`, `OWNER`, `EMAIL`, `LOGIN` and
  `NOLOGIN`, `PASSWORD NULL`. Access tokens are managed with `CREATE TOKEN`,
  `SHOW TOKENS` and `DROP TOKEN`, and single sign-on's group mappings with
  `GRANT role TO SSO GROUP 'name'` (see [single sign-on](sso.md)).
  `GRANT` and `REVOKE` cover tables and schemas of the Iceberg catalog (see
  [roles and grants](#roles-and-grants)); there are no column privileges,
  `GRANT OPTION`, `USAGE` or roles granted to roles.
- A query string with several statements, as `psql -c` and psycopg2 (and
  so dbt) send them, runs them one at a time, each checked and run as if
  sent alone, in one transaction unless they hold transaction statements of
  their own. The first that fails ends the query. A prepared statement
  (the extended protocol) holds one statement. Statements Igloo carries out
  outside transactions must be sent on their own (statements on users,
  connections, notification integrations, policies, tags, owners, tasks,
  pipes and materialized views, `COPY INTO`, `CLONE`, branches and tags);
  several user statements may come together.
- A `PIVOT` that takes its columns from the data (no `IN (...)` after
  `ON`) is one statement to the client, but DuckDB runs it as two: first a query that
  finds the columns, kept as a temporary enum type in the session. Readers
  and writers may run such a `PIVOT` in a query (a statement that starts
  with `SELECT`, `FROM`, `PIVOT`, `UNPIVOT` or a parenthesis), and the query
  that finds the columns is checked like the `PIVOT` before it runs. In
  other statements (`CREATE TABLE AS`, `INSERT`, `EXPLAIN`, or after
  `WITH`), DuckDB would run the whole statement while preparing it, before
  Igloo can check it, so only admins may; others, and users with role
  `none` everywhere, list the columns, as in
  `PIVOT sales ON quarter IN ('q1', 'q2') USING sum(amount)`.
- Igloo refuses PostgreSQL Unicode-escaped identifiers (`U&"..."`) for
  every user, including admins (SQLSTATE `42501`). Write the identifier
  directly.
- `query()` and `json_execute_serialized_sql()`, which run SQL given as a
  string, are refused for everyone, admins included: Igloo checks a
  statement's text, and cannot check SQL that a statement builds. Write the
  query itself instead. `query_table()` is limited to admins, and needs its
  table name written out as text, not built at run time. The functions
  that run SQL on other databases (`postgres_query`, `postgres_execute`,
  `postgres_scan`, `mysql_query`, `mysql_execute` and the like) are refused
  for everyone too, for the same reason; see
  [connections](federation.md#what-no-one-can-do).
- The spatial extension's GDAL readers and writers (`ST_Read`,
  `ST_Read_Meta`, `FROM 'x.gpkg'`, `FROM 'x.fgb'`, `COPY ... (FORMAT GDAL)`)
  are refused for everyone too: GDAL opens files that a dataset names
  outside the sandbox. `ST_ReadSHP`, `ST_ReadOSM` and GeoParquet work; see
  [media analytics](media-analytics.md#loading-boundaries).
- Temporary tables have DuckDB's `rowid` (Iceberg tables do not), but some
  filters on it, such as `rowid % 3 = 0` or `hash(rowid) % 3 = 0`, fail with
  SQLSTATE `0A000`, in views too: with the spatial extension loaded, DuckDB
  1.5.6 cannot plan a filter that reads only `rowid` unless it compares it
  with constants. `rowid < 1000`, `rowid BETWEEN 10 AND 20` and
  `rowid IN (1, 2)` work. To split a table into parts, filter on its own
  columns, as in `hash(id) % 3 = 0`.
- `ALTER ROLE ... SET` and `ALTER USER ... SET` take Igloo's
  [workload settings](#query-tags-and-role-settings) only, not other
  PostgreSQL parameters. `SET query_tag` and Snowflake's `ALTER SESSION SET
  QUERY_TAG` set the session's query tag.
- Session settings that PostgreSQL drivers send on connect
  (`application_name`, `extra_float_digits`, `DateStyle` and similar) are
  accepted and ignored. `statement_timeout` is honored.
  `distributed_execution` (`auto`, `on` or `off`) is Igloo's own: whether
  the session's statements may run in parts on workers
  ([distributed execution](distributed-execution.md#when)). `SHOW` and
  `current_setting()` answer the PostgreSQL settings drivers read, such as
  `transaction_isolation` (`repeatable read`: DuckDB transactions see a
  snapshot), `server_version` and `standard_conforming_strings`. Any other
  `SHOW name` describes the table `name`, as in DuckDB; with no such table,
  it fails as PostgreSQL's does for a setting it does not have (SQLSTATE
  `42704`, `unrecognized configuration parameter "name"`). `SET` and
  `RESET` of a parameter neither DuckDB nor Igloo has fail the same way,
  for every user, before any check of the user's role.
- Errors carry PostgreSQL's SQLSTATE for what is missing: `42P01` for a
  table, view or sequence, `42883` for a function (`no_such_function(1)`),
  `42704` for a type (`1::NUMBER`), `3F000` for a schema in which a table
  is created, `42703` for a column. For users with role `none`, and for
  non-admins when a connection is attached or a clean-room confinement
  exists, a failed bind on a relation the caller cannot read or Igloo
  cannot verify returns `permission denied` (`42501`) in place of
  `42P01` or `42703`. The error omits
  `Did you mean` and `Candidate bindings:` hints that could reveal hidden
  names. A verified, readable relation can still return `42703` for a
  missing column.
- `current_user`, `session_user` and `current_role` (also written with
  parentheses) are the signed-in user's name. As a select list's item of
  its own they name their column as in PostgreSQL (`current_user`), and in
  the [Snowflake dialect](snowflake-sql.md) as in Snowflake
  (`CURRENT_USER()`).
- Transaction blocks behave as in PostgreSQL, except that changes to the
  catalog commit the block first, and `ROLLBACK TO SAVEPOINT` cannot undo
  changes (see [transactions](#transactions)).
- `COPY (query) TO STDOUT` and `COPY table TO STDOUT` work, in text, CSV and
  binary format, with `HEADER`, `DELIMITER` and `NULL`; they need `SELECT`
  on what they read, like the query. `COPY table FROM STDIN` loads what the
  client sends ([loading](loading.md#copy-from-stdin)).
- `TO_CHAR` formats dates and timestamps; number formats are not supported.
- `SET` of DuckDB settings that affect every session (memory, threads,
  secrets) is limited to admins, as are the read cache's functions and
  settings (`cache_httpfs_*`, see [operations](operations.md#read-cache)).
- `pg_catalog` views are compatible enough for the clients above but are not
  a complete copy of PostgreSQL's. Storage-level details (sizes, indexes,
  tablespaces) are empty, and so are keys: Iceberg does not keep primary
  or foreign keys. Temporary objects are in the schema `pg_temp`.
  `lake.information_schema` and `lake.pg_catalog` mean the same as
  `information_schema` and `pg_catalog`.
- SQL cursors support `DECLARE ... CURSOR [WITH HOLD] FOR`, `FETCH [FORWARD
  | NEXT] [n | ALL]` and `CLOSE`; they read forward only, and `MOVE` and
  scrollable cursors are not supported. A cursor's whole result is computed
  when it is declared.
- Array parameters (`= ANY($1)` with a list) take their type from the client,
  from a cast (`= ANY($1::BIGINT[])`) or from where they are used, such as a
  list column they are inserted into. One that is only the operand of `ANY` or
  `ALL` is a list of text. A list of lists, structs or JSON is sent as JSON.

