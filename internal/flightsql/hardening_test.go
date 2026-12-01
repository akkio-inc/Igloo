package flightsql

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	fsql "github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	pb "github.com/apache/arrow-go/v18/arrow/flight/gen/flight"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/akkio-inc/igloo/internal/auth"
)

func TestCancelUnfetchedWhileSessionBusy(t *testing.T) {
	ts := startServer(t, Options{})
	user, err := ts.users.Get(context.Background(), "igloo")
	if err != nil {
		t.Fatal(err)
	}
	es, err := ts.sql.OpenEmbedded(context.Background(), user, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer es.Close() //nolint:errcheck
	sess := &session{es: es, busy: make(chan struct{}, 1), done: make(chan struct{}), stmts: make(map[string]*statement)}
	if err := sess.acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	st, handle, err := sess.prepare(context.Background(), "SELECT $1::INTEGER", true)
	if err != nil {
		t.Fatal(err)
	}
	if _, canceled := sess.cancel(string(handle)); !canceled {
		t.Fatal("cancel did not remove the unfetched statement")
	}
	if _, _, ok := sess.lookup(handle); ok || len(sess.pendingClose) != 1 {
		t.Fatal("canceled statement was not queued for close")
	}
	sess.release()
	if len(sess.pendingClose) != 0 {
		t.Fatal("release did not drain canceled statements")
	}
	params, err := st.ps.ParamArrowSchema()
	if err != nil || params.NumFields() != 0 {
		t.Fatalf("canceled statement remains open: schema %v, error %v", params, err)
	}
}

// Racing GetFlightInfoPreparedStatement (which executes no-row DML statements
// immediately) against ClosePreparedStatement on the server must never panic
// or use a closed prepared statement, because lookup runs inside sess.acquire(ctx).
func TestGetFlightInfoPreparedStatementCloseRace(t *testing.T) {
	ts := startServer(t, Options{})
	cl, ctx := ts.signIn(t, "igloo")
	update(t, ctx, cl, "CREATE TABLE race_tbl (v INTEGER)")

	for range 40 {
		ps, err := cl.Prepare(ctx, "INSERT INTO race_tbl VALUES (1)")
		if err != nil {
			t.Fatal(err)
		}
		cmd, err := anypb.New(&pb.CommandPreparedStatementQuery{PreparedStatementHandle: ps.Handle()})
		if err != nil {
			t.Fatal(err)
		}
		cmdBytes, err := proto.Marshal(cmd)
		if err != nil {
			t.Fatal(err)
		}
		desc := &flight.FlightDescriptor{Type: flight.DescriptorCMD, Cmd: cmdBytes}

		var wg sync.WaitGroup
		wg.Add(2)
		var execErr, closeErr error
		go func() {
			defer wg.Done()
			_, execErr = cl.Client.GetFlightInfo(ctx, desc)
		}()
		go func() {
			defer wg.Done()
			closeErr = ps.Close(ctx)
		}()
		wg.Wait()
		if closeErr != nil {
			t.Fatalf("close failed: %v", closeErr)
		}
		if execErr != nil {
			wantCode(t, "racing execute after close", execErr, codes.NotFound, "no such statement")
		}
	}
}

// DoPutPreparedStatementQuery caps both bound parameter rows and total retained
// bytes so a client cannot exhaust memory by streaming unbounded bindings.
func TestBoundParameterCaps(t *testing.T) {
	ts := startServer(t, Options{})
	cl, ctx := ts.signIn(t, "igloo")

	ps, err := cl.Prepare(ctx, "SELECT $1::VARCHAR")
	if err != nil {
		t.Fatal(err)
	}
	defer ps.Close(ctx) //nolint:errcheck

	origRows, origBytes := maxBoundParamRows, maxBoundParamBytes
	t.Cleanup(func() {
		maxBoundParamRows, maxBoundParamBytes = origRows, origBytes
	})

	makeStringBatch := func(vals []string) arrow.RecordBatch {
		b := array.NewStringBuilder(memory.DefaultAllocator)
		defer b.Release()
		for _, v := range vals {
			b.Append(v)
		}
		arr := b.NewArray()
		defer arr.Release()
		return array.NewRecordBatch(
			arrow.NewSchema([]arrow.Field{{Name: "s", Type: arrow.BinaryTypes.String}}, nil),
			[]arrow.Array{arr}, int64(len(vals)),
		)
	}

	// Row cap.
	maxBoundParamRows = 5
	maxBoundParamBytes = 16 << 20
	tooManyRows := makeStringBatch([]string{"a", "b", "c", "d", "e", "f"})
	defer tooManyRows.Release()
	ps.SetParameters(tooManyRows)
	_, err = ps.Execute(ctx)
	wantCode(t, "too many parameter rows", err, codes.ResourceExhausted, "too many bound parameter rows")

	// Byte cap.
	maxBoundParamRows = 10_000
	maxBoundParamBytes = 1024
	bigVal := makeStringBatch([]string{strings.Repeat("x", 2048)})
	defer bigVal.Release()
	ps.SetParameters(bigVal)
	_, err = ps.Execute(ctx)
	wantCode(t, "bound parameter bytes cap", err, codes.ResourceExhausted, "bound parameters exceed")

	// A binding within both caps succeeds.
	okBatch := makeStringBatch([]string{"hello"})
	defer okBatch.Release()
	ps.SetParameters(okBatch)
	info, err := ps.Execute(ctx)
	if err != nil {
		t.Fatalf("valid bound param: %v", err)
	}
	_, rows, err := fetch(ctx, cl, info)
	if err != nil || len(rows) != 1 || rows[0][0] != "hello" {
		t.Fatalf("fetch valid bound param: %v %v", rows, err)
	}
}

// CreatePreparedStatement caps open prepared statements per session (256), and
// closing one frees a slot for another.
func TestPreparedStatementCapPerSession(t *testing.T) {
	ts := startServer(t, Options{})
	cl, ctx := ts.signIn(t, "igloo")

	open := make([]*fsql.PreparedStatement, 0, maxPreparedStmts)
	for i := range maxPreparedStmts {
		ps, err := cl.Prepare(ctx, "SELECT 1")
		if err != nil {
			t.Fatalf("prepare #%d failed: %v", i, err)
		}
		open = append(open, ps)
	}
	defer func() {
		for _, ps := range open {
			_ = ps.Close(ctx)
		}
	}()

	_, err := cl.Prepare(ctx, "SELECT 1")
	wantCode(t, "prepared statement over cap", err, codes.ResourceExhausted, "too many open prepared statements")

	// Closing one prepared statement frees a slot.
	if err := open[0].Close(ctx); err != nil {
		t.Fatalf("close prepared statement: %v", err)
	}
	open = open[1:]
	ps, err := cl.Prepare(ctx, "SELECT 2")
	if err != nil {
		t.Fatalf("prepare after closing one: %v", err)
	}
	open = append(open, ps)
}

// Concurrent metadata calls while the session is busy streaming a result must
// still enforce access-token revocation and expiry (via OpenEmbeddedToken, not
// OpenEmbedded).
func TestConcurrentMetadataEnforcesTokenRevocationAndExpiry(t *testing.T) {
	// Default RoleRefresh (not shortened) proves revocation takes effect
	// immediately even on the freshly opened metadata session.
	ts := startServer(t, Options{})
	adminCl, adminCtx := ts.signIn(t, "rita")
	_, rows := query(t, adminCtx, adminCl, "CREATE TOKEN meta_tok")
	token := rows[0][2]

	tc, tctx := ts.client(t), bearer(token)

	// Open a large streaming query and read only one batch so the session's
	// main EmbeddedSession stays busy, forcing metadata RPCs onto the
	// fallback OpenEmbeddedToken path.
	info, err := tc.Execute(tctx, "SELECT range FROM range(1000000)")
	if err != nil {
		t.Fatalf("start busy query: %v", err)
	}
	streamCtx, cancelStream := context.WithCancel(tctx)
	rdr, err := tc.DoGet(streamCtx, info.Endpoint[0].Ticket)
	if err != nil {
		cancelStream()
		t.Fatalf("open busy stream: %v", err)
	}
	if !rdr.Next() {
		cancelStream()
		rdr.Release()
		t.Fatalf("expected first batch from busy stream: %v", rdr.Err())
	}
	defer func() {
		cancelStream()
		rdr.Release()
	}()

	// While valid, concurrent metadata works over the fallback session.
	catInfo, err := tc.GetCatalogs(tctx)
	if err != nil {
		t.Fatalf("GetCatalogs while valid: %v", err)
	}
	if _, _, err := fetch(tctx, tc, catInfo); err != nil {
		t.Fatalf("DoGetCatalogs while valid: %v", err)
	}

	// Revoke the token while the stream still holds the main session busy.
	update(t, adminCtx, adminCl, "DROP TOKEN meta_tok")
	catInfo, err = tc.GetCatalogs(tctx)
	if err != nil {
		t.Fatalf("GetCatalogs info: %v", err)
	}
	_, _, err = fetch(tctx, tc, catInfo)
	wantCode(t, "concurrent metadata after DROP TOKEN", err, codes.Unauthenticated, "revoked")

	// Expiry: create a short-lived token, hold the main session busy, wait
	// past expiry, and verify concurrent metadata fails as expired.
	ritaUser, err := ts.users.Get(context.Background(), "rita")
	if err != nil {
		t.Fatal(err)
	}
	factors, ok := auth.TokenFactors(ritaUser)
	if !ok {
		t.Fatal("rita missing token factors")
	}
	expSecret, expTok, hashes, err := auth.NewToken("rita", "expiring", "rita", time.Now().Add(350*time.Millisecond), factors)
	if err != nil {
		t.Fatal(err)
	}
	if err := ts.users.CreateToken(context.Background(), expTok, hashes); err != nil {
		t.Fatal(err)
	}
	ec, ectx := ts.client(t), bearer(expSecret)
	einfo, err := ec.Execute(ectx, "SELECT range FROM range(1000000)")
	if err != nil {
		t.Fatalf("start busy query for expiring token: %v", err)
	}
	eStreamCtx, eCancel := context.WithCancel(ectx)
	erdr, err := ec.DoGet(eStreamCtx, einfo.Endpoint[0].Ticket)
	if err != nil {
		eCancel()
		t.Fatalf("open busy stream for expiring token: %v", err)
	}
	if !erdr.Next() {
		eCancel()
		erdr.Release()
		t.Fatalf("expected first batch: %v", erdr.Err())
	}
	defer func() {
		eCancel()
		erdr.Release()
	}()

	time.Sleep(450 * time.Millisecond)
	eCatInfo, err := ec.GetCatalogs(ectx)
	if err != nil {
		t.Fatalf("GetCatalogs info (expiring): %v", err)
	}
	_, _, err = fetch(ectx, ec, eCatInfo)
	wantCode(t, "concurrent metadata after token expiry", err, codes.Unauthenticated, "expired")
}
