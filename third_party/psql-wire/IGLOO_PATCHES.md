# Igloo's copy of psql-wire

This is [psql-wire](https://github.com/jeroenrinzema/psql-wire) v0.20.0
(Apache License 2.0, see LICENSE), used through a `replace` directive in
Igloo's `go.mod`. Tests, examples and CI files were removed; the code is
otherwise unchanged except for these patches:

- `pkg/buffer/reader.go`, `GetBytes`: reject negative lengths other than -1
  (NULL). A client could send one in a Bind message's parameter lengths and
  make the server panic.
- `command.go`, `handleBind`: a Bind naming a prepared statement that does
  not exist gets error 26000 and the connection discards messages until
  Sync, as in PostgreSQL. It used to end the connection, for instance when a
  client reused statements after `DEALLOCATE ALL`.
- `igloo_embedded.go` (new): `PreparedStatement.Columns` and
  `PreparedStatement.Run`, so Igloo's in-process sessions (the web console)
  can run what its parse function prepared without a client connection.
- `igloo_tls.go` (new) and `wire.go`, `serve`: `IsTLS` reports whether a
  connection negotiated TLS, so authentication can ask for a clear-text
  password (an identity provider's access token) only inside TLS.
- `wire.go`, `serve`: an error from the `Session` handler, which opens the
  session once the client has signed in, reaches the client as a FATAL
  error, as an authentication failure does. The connection used to close
  without one.
- `igloo_notice.go` (new): the `Noticer` interface, which a statement's
  `DataWriter` implements, sends the client a warning as a NoticeResponse,
  as PostgreSQL does, for statements that succeed but leave something open
  (a connection to another database that does not verify its server), or
  do nothing (`BEGIN` inside a transaction block).
- `row.go`, `Column.Define`: a RowDescription carries the column's
  `TypeModifier` when it is set, instead of always -1, so clients learn a
  numeric's precision and scale.
- `igloo_wrap.go` (new): `PreparedStatement.WrapFn` wraps a prepared
  statement's function in place, so Igloo can have every run of a statement
  it translated from Snowflake's dialect send the translation's notices.
- `igloo_writer.go` (new): `DefineColumns`, so a statement of a simple query
  can describe its rows when it runs rather than when the query is parsed
  (Igloo prepares each statement of a multi-statement query only once the
  one before has run), and `CopyOut`, `CopyData` and `CopyDone`, the
  messages of `COPY ... TO STDOUT`.
- `pkg/buffer/reader.go`, `NewReader`, and `options.go`,
  `MessageBufferSize`: a connection's buffered reader is `ReadBufferSize`,
  8 KiB, instead of as large as the largest message allowed (16 MiB by
  default), which every connection allocated before it sent anything.
  Messages are still read into a buffer that grows to fit each one, up to
  that size.
- `igloo_conn.go` (new) and `wire.go`, `serve`: `AcceptedConn` returns the
  connection the listener accepted for a client, so that Igloo's listener,
  which gives each connection a deadline to sign in, can lift it once the
  client has.
- `igloo_writer.go`: `Drainer`, whose `Drains` says whether the client
  reads every row of a statement in one Execute, so that Igloo can have
  DuckDB stream the statement's result. A limited portal needs materialized
  rows because the client can run other statements between fetches.
- `igloo_writer.go`: `CopyInColumns`, which starts `COPY ... FROM STDIN` with
  a CopyInResponse for as many columns as the table it fills, as a
  statement that returns no rows describes none.
- `igloo_writer.go`: `EncodedRowWriter`, a `DataWriter` that takes rows
  already encoded as DataRow messages (`RowFormats`, `EncodedRows`), and
  `CopyFramer`, a `CopyOuter` that takes CopyData messages whole
  (`CopyFrames`), with `FlushBatch` in `pkg/buffer/writer.go` to send what
  a batch holds first. `Row` and `Rows` take each value as a Go value and
  look up how its type is encoded, which was most of the time a large
  result took; Igloo writes a result's rows from where DuckDB holds them
  and sends each chunk's messages in one write. For a portal with a row
  limit, `Portal.execute` (`cache.go`) counts the rows a handler says it
  sent, one for `Row` and as many as `EncodedRows` was given (the
  iterator's value, which was empty), and `RowLimit` is how many the
  client's Execute still takes.
- `handshake.go`, `sslUnsupported`: a CancelRequest that follows a declined
  SSLRequest cancels the statement. It used to end the connection with an
  error, so on a server without TLS a client on libpq 17 or later with the
  default `sslmode=prefer` (psql's Ctrl-C, psycopg's `cancel_safe`) could
  not cancel anything.
- `wire.go` and `command.go` recover panics per connection. Shutdown stops
  accept, closes idle sockets, drains active commands until the deadline,
  then cancels and joins remaining connections through session teardown.
  `shutdown_test.go` covers active commands, cleanup and late listeners.
- `command.go` checks Bind value and format counts, rejects duplicate named
  statements and portals, and removes unnamed objects on a simple Query.
  Statement removal stops dependent portals before releasing the plan.
  The same Bind checks apply to both execution modes.
- `error.go`, `options.go` and `wire.go` expose `CommandError` so an error
  before execution also fails a transaction before the next ReadyForQuery.
- `cache.go`, `writer.go` and `igloo_writer.go` let a limited portal own a
  materialized result. The handler finishes before delivery can suspend.
  `OnDelivery` reports the delivered row count and final error once, after
  the rows are released, even when the client closes a suspended portal.
- `cache.go` checks the transaction status before resuming a suspended
  iterator. A failed transaction returns 25P02 without advancing the
  iterator. Fresh executions still reach the handler so it can run
  `COMMIT` or `ROLLBACK`. Igloo closes the portal cache at each transaction
  boundary, including between statements of a single simple query.

Drop this copy and the `replace` directive once a psql-wire release includes
equivalent fixes.
