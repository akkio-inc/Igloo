package pgwire

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// TestEmptyCacheUnderReads empties the engine's caches over and over, as
// erasure requests do, while clients read a table of several files that the
// caches hold: every read gets its rows. DuckDB took a file to be empty when
// its cache was turned off and on under a read, and the read failed with
// "Prefetch registered for bytes outside file", "too small to be a Parquet
// file" or the like.
func TestEmptyCacheUnderReads(t *testing.T) {
	t.Parallel()
	r := newViewCatalog(t).replica(t)
	admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, admin, "CREATE TABLE lake.public.ledger AS SELECT i AS id, i % 1000 AS amount FROM range(20000) r(i)")
	const inserts = 5
	for range inserts {
		mustExec(t, admin, "INSERT INTO lake.public.ledger SELECT i, i % 1000 FROM range(20000) r(i)")
	}
	const rows, sum = 20000 * (1 + inserts), 20000 * 999 / 2 * (1 + inserts)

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
	emptied := 0
	for ; ctx.Err() == nil; emptied++ {
		// Long enough for reads to fill the cache again: only a file they
		// find in it was taken to be empty.
		time.Sleep(20 * time.Millisecond)
		if err := r.eng.EmptyCache(context.Background()); err != nil {
			t.Errorf("empty the cache: %v", err)
		}
	}
	wg.Wait()
	t.Logf("reads %v, failed %v, emptied %d times", reads, failed, emptied)
}
