package pgwire

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// TestEmptyCacheUnderStatements empties the engine's caches over and over, as
// erasure requests do, while clients read a table of several files that the
// caches hold, and others delete from and update tables of their own, which
// reads their files and delete files: every read gets its rows, and every
// write its. DuckDB took a file to be empty when its cache was turned off and
// on under a statement, which failed with "Prefetch registered for bytes
// outside file", "too small to be a Parquet file" or the like.
func TestEmptyCacheUnderStatements(t *testing.T) {
	t.Parallel()
	r := newViewCatalog(t).replica(t)
	admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, admin, "CREATE TABLE lake.public.ledger AS SELECT i AS id, i % 1000 AS amount FROM range(20000) r(i)")
	const inserts = 5
	for range inserts {
		mustExec(t, admin, "INSERT INTO lake.public.ledger SELECT i, i % 1000 FROM range(20000) r(i)")
	}
	const rows, sum = 20000 * (1 + inserts), 20000 * 999 / 2 * (1 + inserts)
	writes := make([]int, 2)
	for i := range writes {
		mustExec(t, admin, fmt.Sprintf("CREATE TABLE lake.public.entries%d AS SELECT i AS id, 0 AS amount FROM range(40000) r(i)", i))
		mustExec(t, admin, fmt.Sprintf("INSERT INTO lake.public.entries%d SELECT i, 0 FROM range(40000, 80000) r(i)", i))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	reads, failed := make([]int, 6), make([]int, 6)
	for i := range reads {
		conn := r.admin(t, pgx.QueryExecModeSimpleProtocol)
		wg.Go(func() {
			for ctx.Err() == nil {
				reads[i]++
				var gotRows, gotSum, ids int64
				err := conn.QueryRow(context.Background(), "SELECT count(*), sum(amount)::BIGINT, count(DISTINCT id) FROM lake.public.ledger").
					Scan(&gotRows, &gotSum, &ids)
				if err == nil && gotRows == rows && gotSum == sum && ids == 20000 {
					continue
				}
				if failed[i]++; failed[i] == 1 {
					t.Errorf("connection %d: %d rows, sum %d, %d ids, %v", i, gotRows, gotSum, ids, err)
				}
			}
		})
	}
	failedWrites := make([]int, len(writes))
	for i := range writes {
		conn := r.admin(t, pgx.QueryExecModeSimpleProtocol)
		wg.Go(func() {
			// Each pair of statements takes 100 rows of its own.
			for n := 0; ctx.Err() == nil && n < 800; n += 2 {
				for _, q := range []string{
					fmt.Sprintf("DELETE FROM lake.public.entries%d WHERE id %% 800 = %d", i, n),
					fmt.Sprintf("UPDATE lake.public.entries%d SET amount = 1 WHERE id %% 800 = %d", i, n+1),
				} {
					writes[i]++
					tag, err := conn.Exec(context.Background(), q)
					if err == nil && tag.RowsAffected() == 100 {
						continue
					}
					if failedWrites[i]++; failedWrites[i] == 1 {
						t.Errorf("%s: %d rows, want 100, %v", q, tag.RowsAffected(), err)
					}
				}
			}
		})
	}
	emptied := 0
	for ; ctx.Err() == nil; emptied++ {
		// Long enough for statements to fill the cache again: only a file
		// they find in it was taken to be empty.
		time.Sleep(20 * time.Millisecond)
		if err := r.eng.EmptyCache(context.Background()); err != nil {
			t.Errorf("empty the cache: %v", err)
		}
	}
	wg.Wait()
	t.Logf("reads %v, failed %v, writes %v, failed %v, emptied %d times", reads, failed, writes, failedWrites, emptied)
}
