package snowflake

import (
	"strings"
	"testing"
)

// BenchmarkSearch compares the original token lists with a single regex
// for four phrases over the same materialized VARCHAR[] column.
func BenchmarkSearch(b *testing.B) {
	conn := session(b)
	ctx := b.Context()
	if _, err := conn.ExecContext(ctx, `SET threads = 1;
		CREATE TABLE search_rows AS SELECT ['item ' || i, 'a few extra words',
			CASE i % 8 WHEN 0 THEN 'Red_Fox' WHEN 1 THEN 'BLUE/JAY' WHEN 2 THEN 'snow--goose'
				WHEN 3 THEN 'sand pip er' ELSE 'red goose' END] AS words FROM range(100000) r(i)`); err != nil {
		b.Fatal(err)
	}
	var predicates, references []string
	for _, term := range []string{"red fox", "blue jay", "snow goose", "sand pip er"} {
		predicates = append(predicates, "SEARCH(words, "+quoteString(term)+", SEARCH_MODE => 'PHRASE')")
		references = append(references, tokenSearch("CAST(words AS VARCHAR)", quoteString(term), "PHRASE"))
	}
	const query = "SELECT count(*) FROM search_rows WHERE "
	res, err := Translate(query+strings.Join(predicates, " OR "), Options{})
	if err != nil {
		b.Fatal(err)
	}
	for _, c := range []struct{ name, sql string }{{"TokenLists", query + strings.Join(references, " OR ")}, {"Regex", res.SQL}} {
		b.Run(c.name, func(b *testing.B) {
			for b.Loop() {
				var matched int
				if err := conn.QueryRowContext(ctx, c.sql).Scan(&matched); err != nil {
					b.Fatal(err)
				}
				if matched != 50000 {
					b.Fatalf("matched %d rows, want 50000", matched)
				}
			}
		})
	}
}
