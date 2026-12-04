package models

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/duckdb/duckdb-go/v2"

	"github.com/akkio-inc/igloo/internal/ml"
)

// testTable makes a table of leads: region, spend, converted.
func testTable(n int) *Table {
	t := &Table{N: n}
	region := &TableCol{Name: "region", Type: TypeString, TypeName: "VARCHAR"}
	spend := &TableCol{Name: "spend", Type: TypeNumber, TypeName: "DOUBLE"}
	conv := &TableCol{Name: "converted", Type: TypeBool, TypeName: "BOOLEAN"}
	for i := range n {
		r := []string{"north", "south", "east", "west"}[i%4]
		s := float64((i*7919)%1000) / 10
		region.Str, region.Null = append(region.Str, r), append(region.Null, false)
		spend.Num, spend.Null = append(spend.Num, s), append(spend.Null, false)
		c := "false"
		if s > 60 || r == "south" {
			c = "true"
		}
		conv.Str, conv.Null = append(conv.Str, c), append(conv.Null, false)
	}
	t.Cols = []*TableCol{region, spend, conv}
	return t
}

// scoringDB opens DuckDB with the scoring functions of a runtime that holds
// a classifier of testTable, and returns the classifier's SHA-256.
func scoringDB(t *testing.T) (*sql.DB, string, *Classifier) {
	t.Helper()
	c, err := TrainClassifier(testTable(800), "converted", ClassifierConfig{Evaluate: true})
	if err != nil {
		t.Fatal(err)
	}
	blob, sha, err := (&Artifact{Class: ClassClassification, Classifier: c}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	r := NewRuntime()
	mem := NewMemory()
	r.SetBlobs(mem)
	if err := mem.Put(context.Background(), sha, blob); err != nil {
		t.Fatal(err)
	}
	connector, err := duckdb.NewConnector("", nil)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	t.Cleanup(func() { db.Close() })
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := r.RegisterServer(conn); err != nil {
		t.Fatal(err)
	}
	return db, sha, c
}

func TestPredictFunction(t *testing.T) {
	db, sha, c := scoringDB(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE leads AS SELECT ['north', 'south', 'east', 'west'][1 + i % 4] AS region,
		((i * 7919) % 1000) / 10.0 AS spend FROM range(0, 5000) t(i)`); err != nil {
		t.Fatal(err)
	}
	var n int
	q := fmt.Sprintf(`SELECT count(*) FROM leads WHERE CAST(igloo_ml_predict('%s', region, CAST(spend AS DOUBLE)) AS JSON)->>'class' =
		CASE WHEN spend > 60 OR region = 'south' THEN 'True' ELSE 'False' END`, sha)
	if err := db.QueryRowContext(ctx, q).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n < 4950 {
		t.Errorf("%d of 5000 rows predicted right", n)
	}
	// NULLs are missing values; a category training never saw is "other".
	var j string
	if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT igloo_ml_predict('%s', 'mars', NULL)`, sha)).Scan(&j); err != nil {
		t.Fatal(err)
	}
	if len(j) < 40 || j[:10] != `{"class":"` {
		t.Errorf("prediction %s", j)
	}
	// Constant arguments are folded as DuckDB plans the statement, and
	// EXPLAIN shows plans before and after.
	if _, err := db.ExecContext(ctx, "SET explain_output = 'all'"); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`EXPLAIN (FORMAT JSON) SELECT igloo_ml_predict('%s', 'south', 1.0::DOUBLE)`,
		`EXPLAIN (FORMAT JSON) SELECT CAST(igloo_ml_predict('%s', CAST('south' AS VARCHAR), TRY_CAST(NULL AS DOUBLE)) AS JSON)`,
		`EXPLAIN (FORMAT JSON) SELECT json_extract_string(CAST(igloo_ml_predict('%s', CAST('south' AS VARCHAR), TRY_CAST(NULL AS DOUBLE)) AS JSON), '$.class')`,
	} {
		rows, err := db.QueryContext(ctx, fmt.Sprintf(q, sha))
		if err != nil {
			t.Fatal(err)
		}
		rows.Close()
	}
	for _, bad := range []string{
		"SELECT igloo_ml_predict('nope', 'south', 1.0)",
		fmt.Sprintf("SELECT igloo_ml_predict('%s', 'south')", sha),
		"SELECT igloo_ml_predict(region, 'south', 1.0) FROM leads",
	} {
		if _, err := db.ExecContext(ctx, bad); err == nil {
			t.Errorf("%s: no error", bad)
		}
	}
	_ = c
	_ = ml.MissingBin
}

// TestResultFunctionReaders: igloo_ml_result gives a method's result to
// the statements of the reader it was kept for, and to no others, whoever
// names its token.
func TestResultFunctionReaders(t *testing.T) {
	r := NewRuntime()
	connector, err := duckdb.NewConnector("", nil)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	t.Cleanup(func() { db.Close() })
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := r.RegisterServer(conn); err != nil {
		t.Fatal(err)
	}
	conn.Close()

	// A statement's reader is whoever its context says.
	type readerKey struct{}
	as := func(reader any) context.Context { return context.WithValue(context.Background(), readerKey{}, reader) }
	ana, bob := new(int), new(int)
	token := r.AddResult(ana, &Result{Columns: columns("FEATURE", KindText, "SCORE", KindDouble), Rows: [][]any{{"spend", 0.75}}})
	read := func(ctx context.Context) (string, error) {
		var feature string
		var score float64
		err := db.QueryRowContext(ctx, "SELECT feature, score FROM igloo_ml_result('"+token+"')").Scan(&feature, &score)
		return fmt.Sprint(feature, " ", score), err
	}
	gone := func(who string, ctx context.Context) {
		t.Helper()
		if got, err := read(ctx); err == nil || !strings.Contains(err.Error(), "results are gone") {
			t.Errorf("%s read %q, %v", who, got, err)
		}
	}

	// Until the runtime can tell readers apart, no one reads.
	gone("a reader, before readers are told apart,", as(ana))
	r.SetReaderOf(func(ctx context.Context) any { return ctx.Value(readerKey{}) })
	if got, err := read(as(ana)); err != nil || got != "spend 0.75" {
		t.Errorf("its reader read %q, %v", got, err)
	}
	gone("another reader", as(bob))
	gone("a statement with no reader", context.Background())
	// A result kept for no one is no one's, a statement with no reader's
	// included.
	token = r.AddResult(nil, &Result{Columns: columns("FEATURE", KindText, "SCORE", KindDouble), Rows: [][]any{{"spend", 0.75}}})
	gone("a statement with no reader, of a result kept for no one,", context.Background())
	gone("a reader, of a result kept for no one,", as(ana))

	// Dropped, it is gone for its reader too.
	token = r.AddResult(ana, &Result{Columns: columns("FEATURE", KindText, "SCORE", KindDouble), Rows: [][]any{{"spend", 0.75}}})
	if _, err := read(as(ana)); err != nil {
		t.Errorf("its reader, of a second result: %v", err)
	}
	r.DropResult(token)
	gone("its reader, once dropped,", as(ana))
}
