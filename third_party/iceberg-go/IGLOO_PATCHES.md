# Igloo's copy of iceberg-go

This is [iceberg-go](https://github.com/apache/iceberg-go) v0.6.0 (Apache
License 2.0, see LICENSE and NOTICE), used through a `replace` directive in
Igloo's `go.mod`. Tests, test data, the `iceberg` command and documentation
were removed; the code is otherwise unchanged except for these patches:

- `manifest.go`, `ReadManifestList`: when a manifest list has no
  `format-version` metadata key, infer the version from its Avro schema
  (`sequence_number` means 2, `first_row_id` means 3) instead of assuming 1.
  DuckDB writes version 2 manifest lists without the key, and iceberg-go then
  refuses to read their manifests.
- `manifest.go`, `dataFile.FileFormat`: return the file format in upper case.
  The spec's format names are case-insensitive, DuckDB writes `parquet`, and
  iceberg-go compares against `PARQUET`, so it refused to read DuckDB's data
  files.
- `table/internal/parquet_files.go`: the default
  `write.parquet.row-group-limit` is 122,880 rows, DuckDB's row group size,
  instead of 1,048,576. DuckDB scans one row group per thread, so compacted
  files with larger groups were read by fewer cores. This is Igloo tuning,
  not a bug fix.
- `table/internal/parquet_files.go`, `GetWriteProperties`: dictionary
  encoding is on by default, as in DuckDB and Java Iceberg. iceberg-go turns
  it off, which made compacted files with repetitive string columns slower
  for DuckDB to scan. Also Igloo tuning.
- `catalog/rest/rest.go`, `RenameView` (new): renames a view through the
  REST catalog's `views/rename` endpoint, as `RenameTable` does for tables.
  Igloo renames views for `ALTER VIEW ... RENAME TO`, which dbt runs.
- `io/gocloud/s3.go`, `SetDefaultCredentials` (new) and `ParseAWSConfig`:
  an S3 file system whose properties give no credentials uses the provider
  set, rather than a provider of the SDK's default chain of its own. Every
  table iceberg-go loads gets a file system, and each such provider started
  with an empty cache, so the first request of every scan planning fetched
  credentials from the EC2 instance metadata service, under the statement's
  deadline, which under load timed out. Igloo sets one process-wide
  provider, refreshed ahead of expiry in the background (`internal/awscreds`).
- `io/gocloud/s3.go`, `createS3Bucket`: the S3 client makes 10 attempts of
  a request rather than the SDK's 3, unless `AWS_MAX_ATTEMPTS` or the AWS
  config sets a number. S3 answers 503 SlowDown to a prefix that gets more
  requests than it serves at once, and 3 attempts gave up on removals of a
  distributed statement's exchanges.
- `data_file_codec.go`: the manifest-entry schema cache is a small built-in
  LRU instead of `github.com/hashicorp/golang-lru`, which is MPL-2.0. Igloo
  links only permissively licensed code.

The next three patches make files written by compaction match the Parquet
DuckDB writes. Without them, TPC-H queries at scale factor 10 ran 10-40%
slower after compaction than on the files DuckDB had written; with them they
run about 13% faster in total. `internal/maintenance/parquet_test.go` checks
the layout.

- `table/internal/parquet_files.go`, `GetWriteProperties`: decimals with
  precision up to 18 are stored as INT32 or INT64, as Java Iceberg and DuckDB
  store them, instead of FIXED_LEN_BYTE_ARRAY, which DuckDB decodes much more
  slowly.
- `table/internal/parquet_files.go`: the default
  `write.parquet.compression-codec` is `snappy`, DuckDB's codec, instead of
  `zstd`. DuckDB decompresses Snappy faster. Tables that set the property
  keep their codec.
- `table/internal/parquet_files.go`, `ParquetFileWriter`: the Parquet writer
  is created once a row group's worth of rows has arrived, and dictionary
  encoding is turned off for each top-level column in which more than a fifth
  of those values are distinct. This is the rule DuckDB's writer applies per
  row group. The Arrow writer otherwise dictionary-encodes every column until
  the dictionary reaches `write.parquet.dict-size-bytes` (2 MB), so keys,
  prices and free text got dictionaries nearly as large as the data, which
  made DuckDB's scans slower without saving space.

- `table/table.go`, `table/transaction.go` and
  `table/igloo_commit_retries.go` (new): a `commit.retry.num-retries` greater
  than 0 makes a conflicting commit rebuild its manifest list from the fresh
  parent, by adding the fresh parent's whole manifest set to the producer's
  own manifests, and move its requirement on the branch head to the fresh
  head. That is right for a plain append. For a rewrite (compaction's
  `RewriteDataFiles`), a delete or an overwrite, the fresh parent's manifests
  still list the files the commit replaced, so a replaced file came back live
  beside its replacement and its rows duplicated. A commit that adds no
  snapshot (expiry, moving or dropping a ref, a rollback) would be applied to
  refs it never saw, and an append to a table with
  `commit.manifest-merge.enabled` can carry the parent's entries in its own
  merged manifests, which the rebuild adds again. `doCommit` now retries only
  commits that add snapshots, all of them appends, to tables that do not
  merge manifests, and `Transaction` gains a `CommitWithoutRetry` that forces
  retries off for any commit (a new unexported `noRetry` commit option).
  Igloo's maintenance (compaction, snapshot expiry and the rewrite of deleted
  rows) uses it, and retries at its own level on `ErrCommitFailed`, so a
  table that sets `commit.retry.num-retries` (for another engine) cannot make
  it duplicate rows.

One more keeps table maintenance (`internal/maintenance`) from dropping
branches and tags:

- `table/transaction.go`, `ExpireSnapshots`: a `WithMaxRefAge` option
  sets the age at which refs other than main are removed, for refs that do
  not set their own. iceberg-go otherwise removes every ref whose snapshot
  is older than `WithOlderThan`'s age, so expiring snapshots older than
  seven days dropped all tags and branches older than that; Java's Iceberg
  removes refs only by `history.expire.max-ref-age-ms`, forever by default.
  Maintenance passes that property, which iceberg-go itself reads under
  another name.

- `table/scanner.go`, `isDeletionVector`: only a Puffin file is a deletion
  vector. iceberg-go took any position delete file with a referenced data
  file for one, and refused to read it, but Java's Iceberg (1.7 and later)
  writes Parquet position delete files scoped to one data file with it set,
  as for Spark's deletes, and those are read as any position delete file.

- `table/scanner.go`, `collectManifestEntries`: a scan's files are listed in
  the manifest list's order, then each manifest's. iceberg-go opens the
  manifests concurrently and listed each one's files as it finished, in a
  different order on every call. Igloo's prefetcher reads files ahead of
  DuckDB in this order, which is the order DuckDB's own Iceberg scan reads
  them in.

- `table/snapshot_producers.go` and `table/igloo_partition_schema.go`
  (new): the manifests a commit writes, for the files it adds, removes or
  keeps, take their partition type from a schema that has every column
  their spec partitions by: the current one, or else the newest of the
  table's schemas that does. iceberg-go used the current schema, which
  lacks a column an older spec partitions by once it is dropped (as Spark
  allows when a newer spec no longer uses it), and left that field out, so
  every file of that spec in a manifest a compaction or a rewrite wrote
  again lost its partition value. `HasSourceColumns` (new, exported)
  tells whether a schema has a spec's columns.

One addition serves the erasure of a person's data (`internal/erasure`):

- `table/igloo_forget_files.go` (new): `Transaction.ForgetFiles` commits a
  snapshot of the same data whose manifests no longer mention given files.
  A removed file stays in its manifest as a DELETED entry, with column
  bounds that can hold the very values erased, and iceberg-go carries such
  manifests into every later snapshot. Java Iceberg has no such operation
  either; `RewriteManifests` comes closest.

One serves materialized views' full refreshes (`internal/pgwire`, see
`overwrite.go`):

- `table/igloo_data_files.go` (new): `Transaction.DataFiles` returns the
  data files of Parquet files another writer wrote, as `AddFiles` would add
  them (schema checked, metrics from the footers), without committing
  them. A full refresh writes the view's new rows with DuckDB's `COPY`, with
  the table's field ids, and commits them with `ReplaceFiles` in one
  snapshot that also removes every old data and delete file; `AddFiles`
  and `ReplaceDataFiles` would take two snapshots or leave the delete
  files. `Transaction.DataFilesFrom` reads the footers through a store the
  caller gives it, as Igloo does for files workers wrote, whose footers it
  checks before anything parses them (`internal/pgwire/distfooter.go`).
  `Copy` on the blob and local stores copies a file server-side, which a commit of
  files workers wrote does first, to where they cannot write. Files by way of
  `DataFilesFrom` may have columns optional that the table requires, whose null
  counts Igloo checks. Each file workers write holds the rows of one partition,
  so `DataFilesFrom` gives a file's partition under a transform that does not
  keep order, bucket's, from its lowest value, which its highest must agree
  with (`DataFileStatistics.PartitionValueOfOne` in `table/internal/utils.go`);
  `AddFiles` and `DataFiles` still refuse such a field.

Two bound the memory that writing Arrow records to Parquet takes, which
table maintenance (`internal/maintenance`, see `budget.go`) relies on to
compact large tables within `IGLOO_MAINTENANCE_MEMORY`:

- `table/rolling_data_writer.go`, `newRollingDataWriter`: the queue of
  record batches waiting for a data file writer holds 2 batches instead of
  64. Reading is faster than writing Parquet, so the queue was always full,
  and 64 batches of a wide table's rows took gigabytes: with iceberg-go's
  reader running ahead too, compacting 255 MiB of DuckDB-written Parquet
  peaked at 6 GiB of Go heap.
- `table/internal/parquet_files.go`, `NewFileWriter`: the Parquet writer's
  own buffers (each column's pages, and a whole row group's encoded pages
  until the row group is flushed) come from the context's allocator, as the
  Arrow side's already did, instead of Arrow's default allocator, so a
  caller that counts memory through the context sees them.

- `io/gocloud/blob.go`, `WalkDir`: goes by a flat listing, not fs.WalkDir. On an
  Azure account with a hierarchical namespace a directory opens as a blob of no
  length, and the walk listed one file; and a key with a `..` segment, which S3
  and GCS allow, had the walk come back to where it was until the stack ran out.
  `Remove` and `DeleteFiles` delete such a key by the store's own client, as
  gocloud escapes what it asks for.

- `io/gocloud/azure.go`, `SetDefaultAzureCredential` (new): Azure file systems whose
  properties give no credentials take them from one provider for the process, as
  `SetDefaultCredentials` does for S3.

- `internal/avro_schemas.go` and `manifest.go`, `getFieldIDMap`: built
  against twmb/avro 1.8, as upstream did in apache/iceberg-go c2105090.
  `Schema.Root()` returns a pointer, and a field's `field-id` property
  decodes as `int64` where 1.7 gave `float64`. Without the `int64` case
  every partition field was skipped, and manifests were written and read
  without their partition values, with no error.

- In `table/transaction.go`, each retained branch controls how far back
  to keep its ancestors. A snapshot survives if any branch keeps it or a
  retained tag points to it. Only snapshots outside all retained branches,
  such as staged writes and snapshots detached by rollback, get the table
  age limit as a fallback. `table/igloo_expiration_test.go` checks a branch
  with a shorter limit than the table. Explicit snapshot removal for
  erasure remains independent of retention.
  `table/snapshot_producers.go` has a formatting-only change to the
  indentation of the snapshot updates and requirements.

- `table/equality_delete_reader.go` and `table/arrow_scanner.go` read equality
  keys by field ID even after a rename or when the query omits the key.
  Both readers check validity before reading a value and use the same width
  for integers and floating-point values across schema promotions. The Arrow
  mask releases its data reference. `table/delete_reader_test.go` covers
  null slots and integer widening.

- `table/scanner.go` resolves position deletes against literal paths in
  the entire live snapshot, including files excluded by partition or
  column filters. A task keeps any colliding keys when read on its own. For
  example, S3 can store both `A.parquet` and `%41.parquet`. An exact path
  selects only its own file. An alternate spelling that matches multiple
  live files fails the read. Incremental refresh uses the same
  `PositionDeletePaths` index. Workers receive colliding paths with their
  tasks so splitting a scan cannot turn an ambiguous alias into a match.
  `codec/file_scan_task.go` carries these keys in an optional Avro array
  after the task, preserving the original encoding for unique paths.
  `PositionDeleteMayMatch` keeps uncertain path ranges for both scan
  planning and Igloo's bounded rewrite reader.
  `table/arrow_scanner.go` streams position deletes by dictionary index
  and retains positions only for planned targets, grouped by delete file.
  Scans and delete generation in `table/transaction.go` apply only the
  files assigned to each task.
  `table/snapshots.go` excludes deleted entries from live file checks so
  a reintroduced path can be added and compacted. Igloo's maintenance
  and file rewrite tests cover sequence numbers, aliases and peak memory.

- `table/arrow_scanner.go`, `combinePositionalDeletes`: the rows of a batch
  that position deletes leave are taken by their places in the batch, not in
  the file, as upstream does since apache/iceberg-go#1183. Reading a file with
  position deletes failed at its second batch with "index error: N out of
  bounds", so files of more rows than a batch could not be compacted,
  clustered or erased from. `createIterator` releases the batches it skips,
  those left with no rows, as upstream does too, so that a rewrite's budget
  does not count them. `internal/filerewrite/batches_test.go` checks both.
- `table/arrow_scanner.go`, `createIterator`: a read whose context is done ends
  with the context's error, as upstream's does. Its readers stop between files
  without one, and the iterator, if busy then, could end as at the last row, so
  a rewrite stopped partway returned the files written until then as if they held
  every row. `internal/filerewrite/batches_test.go` checks it.

- `io/gocloud/blob.go`, `CreateContext` (new): `Create` under a context of the
  file's own, as upstream's `Create` now takes one. Closing a file saves it, and
  ending its context first is the only way not to, which Delta Sharing's copies of
  data files need when they fail partway (`internal/sharing/materialize.go`).
- `io/gocloud/s3.go`, `abortPastCancel`: the request that aborts a multipart
  upload is sent though the upload's context is done. The SDK sends it by that
  context unless `FailTimeout` is set, which gocloud does not do, so the parts of
  every write given up stayed in the bucket.

- `internal/avro_schemas.go`, `manifest.go`, `data_file_codec.go` and
  `literals.go` use the declared precision and scale for every decimal
  partition. Both Avro writers reject overflow and sign-extend the unscaled
  integer to the schema's fixed width. `decimal_partition_test.go` checks
  the bytes and both round trips. For filtered reads, `table/evaluators.go`
  converts integer-backed Parquet decimal bounds to big-endian bytes and
  `table/substrait/substrait.go` encodes constants as signed 128-bit
  little-endian values with the column's precision.

- `table/internal/parquet_files.go` closes the open file or Parquet reader
  if either reader constructor fails. `table/internal/parquet_files_test.go`
  counts closes for malformed footers and invalid Arrow schemas.

- `table/internal/parquet_files.go` and `utils.go` record the NaN counts that
  let a scan skip a file for a filter NaN passes, such as `d > 50`; without
  one, Igloo's scans take the file to hold NaN. `ParquetFileWriter` counts
  them for float and double columns and fields of structs. For a file DuckDB
  wrote, `DataFileStatsFromMeta` gives 0 where every row group has a min and
  max, which DuckDB leaves out of a row group with a NaN. A column with values
  in a row group without a min and max gets no bounds: they came from the
  other row groups alone. `table/internal/parquet_files_test.go` checks both.

Drop this copy and the `replace` directive once an iceberg-go release reads
DuckDB-written tables, lets callers choose these Parquet writer defaults,
no longer needs an MPL-licensed dependency and can rewrite manifests.
