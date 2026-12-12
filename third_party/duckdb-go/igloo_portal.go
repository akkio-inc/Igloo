package duckdb

import (
	"context"
	"database/sql/driver"
)

// QueryDetachedContext transfers a fully materialized result to the caller.
// DuckDB's result owns its chunks independently of the prepared handle. The
// caller may run or close the statement again, but must close the rows before
// disconnecting. A streaming result cannot be detached this way.
func (s *Stmt) QueryDetachedContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	result, err := s.QueryContext(ctx, args)
	if err != nil {
		return nil, err
	}
	result.(*rows).stmt = nil
	s.rows = false
	return result, nil
}
