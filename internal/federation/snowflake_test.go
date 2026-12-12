package federation

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"
)

// failingQuery is both the connector and the session returned to database/sql.
type failingQuery struct {
	driver.Conn
	query func(context.Context) error
}

func (q *failingQuery) Driver() driver.Driver                        { return nil }
func (q *failingQuery) Connect(context.Context) (driver.Conn, error) { return q, nil }
func (q *failingQuery) Close() error                                 { return nil }
func (q *failingQuery) QueryContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	return nil, q.query(ctx)
}

func TestSnowflakeQueryError(t *testing.T) {
	provider := errors.New("warehouse not found")
	for _, tc := range []struct {
		name    string
		timeout time.Duration
		want    error
	}{
		{"no timeout", 0, provider},
		{"before timeout", time.Minute, provider},
		{"elapsed timeout", 10 * time.Millisecond, nil},
		{"parent canceled", time.Minute, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			db := sql.OpenDB(&failingQuery{query: func(qctx context.Context) error {
				if tc.want == provider {
					return provider
				}
				if tc.want == context.Canceled {
					cancel()
				}
				<-qctx.Done()
				return qctx.Err()
			}})
			cl := sfClient{c: New("sf", Snowflake), db: db}
			defer cl.close()
			_, err := cl.query(ctx, "SELECT 1", tc.timeout)
			if tc.want != nil {
				if !errors.Is(err, tc.want) {
					t.Fatalf("got %v, want %v", err, tc.want)
				}
			} else if err == nil || !strings.Contains(err.Error(), "query_timeout ("+tc.timeout.String()+")") {
				t.Fatalf("got %v, want query timeout", err)
			}
		})
	}
}
