package duckdb

import (
	"context"
	"time"

	"github.com/duckdb/duckdb-go/v2/mapping"
)

// How long a statement's thread sleeps while DuckDB has no task for it, at
// first and at most.
const (
	pendingWaitMin = 20 * time.Microsecond
	pendingWaitMax = time.Millisecond
)

// runPending carries out pending's tasks on the calling thread until its
// result is ready, for mapping.ExecutePending to return, or it fails, when it
// returns DuckDB's message.
//
// mapping.ExecutePending does the same itself, but while DuckDB's worker
// threads hold all of the statement's tasks it asks for one again and again
// without a pause, and takes a lock each time: a core for every statement
// waiting on its workers, to do nothing. A statement whose one worker
// finalized a large aggregate used two cores for the work of one. Here the
// thread sleeps while there is no task for it, a little longer each time, up
// to a millisecond, which is also the longest a finished statement's result
// waits to be seen.
func runPending(pending mapping.PendingResult) (failed bool, message string) {
	wait := pendingWaitMin
	for {
		switch mapping.PendingExecuteTask(pending) {
		case mapping.PendingStateResultReady:
			return false, ""
		case mapping.PendingStateError:
			return true, mapping.PendingError(pending)
		case mapping.PendingStateNoTasksAvailable:
			time.Sleep(wait)
			wait = min(wait*2, pendingWaitMax)
		default:
			wait = pendingWaitMin
		}
	}
}

// endCanceled interrupts a statement whose context was canceled before its
// pending result was made, for runPending to end it at once. DuckDB clears an
// interrupt as it starts a statement, and the next one from the context comes
// interruptInterval later. The statement must still go through runPending:
// making the pending result handed it to DuckDB's threads, destroying that
// does not take it back, and a statement left there runs on with nothing to
// interrupt it, while whatever comes next on the connection, its close
// included, waits for it.
func endCanceled(ctx context.Context, conn *Conn) {
	if ctx.Err() != nil {
		conn.Interrupt()
	}
}
