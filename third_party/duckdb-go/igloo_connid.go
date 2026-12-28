package duckdb

// Igloo patch: a connection's number, for a server that holds connections
// directly rather than through database/sql.

// ID returns the number DuckDB gave the connection, as ConnId does for a
// *sql.Conn. No other connection of the same database has it, before or after.
func (conn *Conn) ID() uint64 { return conn.id }
