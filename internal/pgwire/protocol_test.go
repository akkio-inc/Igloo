package pgwire

import (
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
)

// protocolClient sends exactly the messages under test, without a driver's
// automatic Sync, implicit replacement or prepared-statement cache.
type protocolClient struct {
	t  *testing.T
	fe *pgproto3.Frontend
}

func rawProtocol(t *testing.T, conn *pgx.Conn) protocolClient {
	t.Helper()
	h, err := conn.PgConn().Hijack()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Conn.Close() })
	if err := h.Conn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return protocolClient{t, h.Frontend}
}

type protocolReply struct {
	rows, tags               []string
	code                     string
	status                   byte
	closed, bound, suspended int
}

func (c protocolClient) exchange(msgs ...pgproto3.FrontendMessage) protocolReply {
	c.t.Helper()
	for _, m := range msgs {
		c.fe.Send(m)
	}
	if err := c.fe.Flush(); err != nil {
		c.t.Fatal(err)
	}
	var r protocolReply
	for {
		m, err := c.fe.Receive()
		if err != nil {
			c.t.Fatalf("incomplete reply %+v: %v", r, err)
		}
		switch m := m.(type) {
		case *pgproto3.DataRow:
			r.rows = append(r.rows, string(m.Values[0]))
		case *pgproto3.CommandComplete:
			r.tags = append(r.tags, string(m.CommandTag))
		case *pgproto3.BindComplete:
			r.bound++
		case *pgproto3.CloseComplete:
			r.closed++
		case *pgproto3.PortalSuspended:
			r.suspended++
			if _, flush := msgs[len(msgs)-1].(*pgproto3.Flush); flush {
				return r
			}
		case *pgproto3.ErrorResponse:
			r.code = m.Code
			if _, flush := msgs[len(msgs)-1].(*pgproto3.Flush); flush {
				c.t.Fatalf("unexpected error before suspension: %s %s", m.Code, m.Message)
			}
		case *pgproto3.ReadyForQuery:
			r.status = m.TxStatus
			return r
		}
	}
}

func (c protocolClient) expect(status byte, code string, msgs ...pgproto3.FrontendMessage) protocolReply {
	c.t.Helper()
	r := c.exchange(msgs...)
	if r.status != status || r.code != code {
		c.t.Fatalf("got %+v, want status %c and error %q", r, status, code)
	}
	return r
}

func TestParseNeverExecutesPrefix(t *testing.T) {
	ts := startServer(t)
	admin := ts.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, admin, "CREATE TABLE ledger (i INTEGER)")
	c := rawProtocol(t, ts.admin(t, pgx.QueryExecModeExec))
	for _, last := range []string{"SELECT 42", "SELECT * FROM missing"} {
		c.expect('I', "42601", &pgproto3.Parse{Name: "bad", Query: "INSERT INTO ledger VALUES (88); " + last},
			&pgproto3.Close{ObjectType: 'S', Name: "bad"}, &pgproto3.Sync{})
	}
	if n := count(t, admin, "SELECT count(*) FROM ledger"); n != 0 {
		t.Fatalf("Parse inserted %d rows", n)
	}
	c.expect('I', "", &pgproto3.Parse{Query: "SELECT ';' /* ; */; -- trailing comment"}, &pgproto3.Sync{})
}

func TestBindCardinality(t *testing.T) {
	c := rawProtocol(t, startServer(t).admin(t, pgx.QueryExecModeExec))
	c.expect('I', "", &pgproto3.Parse{Name: "s", Query: "SELECT $1::INTEGER"}, &pgproto3.Sync{})
	one := [][]byte{[]byte("42")}
	for _, bad := range []*pgproto3.Bind{
		{},
		{Parameters: [][]byte{[]byte("1"), []byte("2")}},
		{Parameters: one, ParameterFormatCodes: []int16{0, 0}},
		{Parameters: one, ResultFormatCodes: []int16{0, 0}},
	} {
		bad.PreparedStatement = "s"
		r := c.expect('I', "08P01", bad, &pgproto3.Execute{}, &pgproto3.Sync{})
		if r.bound != 0 || len(r.rows) != 0 {
			t.Fatalf("invalid Bind succeeded: %+v", r)
		}
	}
	r := c.expect('I', "", &pgproto3.Bind{PreparedStatement: "s", Parameters: one, ParameterFormatCodes: []int16{0}, ResultFormatCodes: []int16{0}}, &pgproto3.Execute{}, &pgproto3.Sync{})
	if !slices.Equal(r.rows, []string{"42"}) {
		t.Fatalf("valid Bind after Sync: %+v", r)
	}
}

func TestWireObjectLifetimes(t *testing.T) {
	c := rawProtocol(t, startServer(t).admin(t, pgx.QueryExecModeExec))
	c.expect('I', "", &pgproto3.Parse{Name: "s", Query: "SELECT 1"}, &pgproto3.Sync{})
	c.expect('I', "42P05", &pgproto3.Parse{Name: "s", Query: "SELECT 2"}, &pgproto3.Sync{})
	b := &pgproto3.Bind{PreparedStatement: "s", DestinationPortal: "p"}
	r := c.expect('I', "42P03", b, b, &pgproto3.Sync{})
	if r.bound != 1 {
		t.Fatalf("duplicate portal: %+v", r)
	}
	r = c.expect('I', "", b, &pgproto3.Execute{Portal: "p"}, &pgproto3.Close{ObjectType: 'P', Name: "p"}, b,
		&pgproto3.Close{ObjectType: 'S', Name: "s"}, &pgproto3.Parse{Name: "s", Query: "SELECT 3"}, &pgproto3.Sync{})
	if !slices.Equal(r.rows, []string{"1"}) || r.closed != 2 {
		t.Fatalf("named objects: %+v", r)
	}

	c.expect('T', "", &pgproto3.Query{String: "BEGIN"})
	r = c.expect('T', "", &pgproto3.Parse{Query: "SELECT 4"}, &pgproto3.Parse{Query: "SELECT 5"},
		&pgproto3.Bind{PreparedStatement: "s"}, &pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})
	if !slices.Equal(r.rows, []string{"5"}) {
		t.Fatalf("unnamed replacement: %+v", r)
	}
	c.expect('T', "", &pgproto3.Query{String: "SELECT 6"})
	c.expect('E', "34000", &pgproto3.Execute{}, &pgproto3.Sync{})
	c.expect('I', "", &pgproto3.Query{String: "ROLLBACK"})
	c.expect('I', "", &pgproto3.Parse{Query: "SELECT 7"}, &pgproto3.Sync{})
	c.expect('I', "", &pgproto3.Query{String: "SELECT 8"})
	c.expect('I', "26000", &pgproto3.Bind{}, &pgproto3.Sync{})
}
