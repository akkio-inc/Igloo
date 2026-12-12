package snowflake

import (
	"database/sql"
	"strings"
	"testing"
)

// The four short phrases match half the rows. The other half contains
// words from several phrases in the wrong order or combination.
func BenchmarkSearch(b *testing.B) {
	const rows = 100000
	benchSearch(b, []string{"red fox", "blue jay", "snow goose", "sand pip er"}, "id % 8 < 4", rows, rows/2, benchSearchShortRows)
}

func benchSearchShortRows(b *testing.B, conn *sql.Conn, rows int, mixed bool) {
	b.Helper()
	_, err := conn.ExecContext(b.Context(), `SET threads = 1;
		CREATE TABLE search_notes AS SELECT i AS id, [(CASE WHEN intl THEN 'relevé ' ELSE 'item ' END) || i,
			'a few extra words', CASE i % 8
				WHEN 0 THEN CASE WHEN intl THEN 'RED/FOX' ELSE 'Red_Fox' END
				WHEN 1 THEN 'BLUE/JAY' WHEN 2 THEN 'snow--goose' WHEN 3 THEN 'sand pip er' ELSE 'red goose' END] AS words
		FROM (SELECT i, ? AND (i // 8) % 4 = 0 AS intl FROM range(?) r(i)) notes`, mixed, rows)
	if err != nil {
		b.Fatal(err)
	}
}

// Each phrase has five internal separators. With two outer token boundaries
// the combined rc.19 regex contains 17 copies of the Unicode delimiter class.
var benchSearchPhrases = []string{
	"trail switchbacks beyond the slate footbridge",
	"stone footbridge beside the switchgrass trail",
	"east trail descends past a footbridge",
}

// Materialize native VARCHAR[] field notes before timing. Each block of 64
// has three hits, including one across list elements. Near misses exercise
// word order, missing words and alphanumeric neighbors at both boundaries.
// In the mixed fixture every fourth block also has non-ASCII text.
func benchSearchNotes(b *testing.B, conn *sql.Conn, rows int, mixed bool) {
	b.Helper()
	_, err := conn.ExecContext(b.Context(), `SET threads = 1;
		CREATE TABLE search_notes AS
		SELECT i AS id, [
			(CASE WHEN intl THEN 'relevé ' ELSE 'field note ' END) || i,
			(CASE WHEN i % 5 = 0 THEN 'site ' ELSE 'trail ' END) ||
				['inspection', 'survey', 'condition report', 'morning walk', 'access check'][1 + (i // 3) % 5],
			['dry gravel', 'fallen branches', 'shallow pools', 'loose stones', 'packed soil'][1 + (i // 7) % 5],
			CASE i % 64
				WHEN 0 THEN CASE WHEN intl THEN 'TRAIL/SWITCHBACKS' ELSE 'TRAIL_SWITCHBACKS' END || ' beyond the slate footbridge'
				WHEN 1 THEN 'stone / FOOTBRIDGE beside'
				WHEN 2 THEN 'east trail descends past a footbridge'
				WHEN 3 THEN 'trail switchbacks beyond the footbridge slate'
				WHEN 4 THEN 'stone footbridge beside the trail'
				WHEN 5 THEN (CASE WHEN intl THEN '界' ELSE 'x' END) || 'east trail descends past a footbridge'
				WHEN 6 THEN 'trail switchbacks beyond the slate footbridge' || (CASE WHEN intl THEN '٣' ELSE '2' END)
				ELSE ['path narrows here', 'check again after rain', 'water below the ridge',
				      'gate swings freely', 'fresh tracks near the bank', 'no change since last visit'][1 + (i // 5) % 6] END,
			CASE WHEN i % 64 = 1 THEN 'the switchgrass trail'
				WHEN intl THEN ['près du ruisseau', 'côté nord', '小径のそば'][1 + i % 3]
				ELSE ['near a creek', 'above the bank', 'along the ridge'][1 + i % 3] END
		] AS words
		FROM (SELECT i, ? AND (i // 64) % 4 = 0 AS intl FROM range(?) r(i)) notes`, mixed, rows)
	if err != nil {
		b.Fatal(err)
	}
}

func BenchmarkSearchLongPhrases(b *testing.B) {
	const rows = 16384
	benchSearch(b, benchSearchPhrases, "id % 64 < 3", rows, rows/64*3, benchSearchNotes)
}

func benchSearch(b *testing.B, phrases []string, expectedIDs string, rows, want int, setup func(*testing.B, *sql.Conn, int, bool)) {
	b.Helper()
	const query = "SELECT id FROM search_notes WHERE "
	var searches, tokens []string
	for _, phrase := range phrases {
		literal := quoteString(phrase)
		searches = append(searches, "SEARCH(words, "+literal+", SEARCH_MODE => 'PHRASE')")
		tokens = append(tokens, tokenSearch("CAST(words AS VARCHAR)", literal, "PHRASE"))
	}
	translated, err := Translate(query+strings.Join(searches, " OR "), Options{})
	if err != nil {
		b.Fatal(err)
	}
	// Freeze the rc.19 pattern independently of the current translator.
	const delimiter = `[^\p{L}\p{N}]`
	alternatives := strings.ReplaceAll(strings.Join(phrases, "|"), " ", delimiter+"+")
	pattern := "(^|" + delimiter + ")(" + alternatives + ")($|" + delimiter + ")"
	for _, data := range []struct {
		name  string
		mixed bool
	}{{"ASCII", false}, {"MixedUnicode", true}} {
		b.Run(data.name, func(b *testing.B) {
			conn := session(b)
			setup(b, conn, rows, data.mixed)
			for _, arm := range []struct{ name, sql string }{
				{"TokenLists", query + strings.Join(tokens, " OR ")},
				{"RC19UnicodeRegex", query + "regexp_matches(lower(CAST(words AS VARCHAR)), " + quoteString(pattern) + ")"},
				{"Translate", translated.SQL},
			} {
				b.Run(arm.name, func(b *testing.B) {
					ctx := b.Context()
					from := " FROM (" + arm.sql + ")"
					// IDs are unique. Counting the intersection once verifies the
					// exact matched set before timing the same scan.
					var matched, correct int
					if err := conn.QueryRowContext(ctx, "SELECT count(*), count_if("+expectedIDs+")"+from).Scan(&matched, &correct); err != nil {
						b.Fatal(err)
					}
					if matched != want || correct != want {
						b.Fatalf("matched %d rows including %d expected IDs, want %d", matched, correct, want)
					}
					for b.Loop() {
						if err := conn.QueryRowContext(ctx, "SELECT count(*)"+from).Scan(&matched); err != nil || matched != want {
							b.Fatalf("matched %d rows, want %d: %v", matched, want, err)
						}
					}
				})
			}
		})
	}
}
