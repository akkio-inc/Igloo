package erasure

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/akkio-inc/igloo/internal/policy"
)

// TestErasureFromFilesOfSeveralBatches erases a device from a table of
// DuckDB-written files that the rewrite reads in several batches each, some
// of whose rows, the device's among them, position deletes had deleted. The
// reader failed at each file's second batch ("index error: N out of
// bounds"), so such a request never completed.
func TestErasureFromFilesOfSeveralBatches(t *testing.T) {
	const files, rows = 3, 10_000
	f := newFixture(t)
	tbl := f.cat.create(t, f.dir, "ads.impressions", iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp},
		iceberg.NestedField{ID: 2, Name: "campaign_id", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 3, Name: "device_id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 4, Name: "cost", Type: iceberg.DecimalTypeOf(10, 4)},
		iceberg.NestedField{ID: 5, Name: "clicked", Type: iceberg.PrimitiveTypes.Bool},
	))
	f.eng.exec(t, fmt.Sprintf(`CREATE TABLE rows AS SELECT i // %[1]d AS file, i %% %[1]d AS pos,
		TIMESTAMP '2026-01-01' + to_seconds(i) AS ts, CASE WHEN i %% 11 = 0 THEN NULL ELSE CAST(i %% 2000 AS INTEGER) END AS campaign_id,
		CAST(i %% 97 AS BIGINT) AS device_id, CAST(i / 1000.0 AS DECIMAL(10, 4)) AS cost, i %% 100 = 0 AS clicked
		FROM range(%[2]d) t(i)`, rows, files*rows))
	if err := os.MkdirAll(tbl.Location()+"/data", 0o755); err != nil {
		t.Fatal(err)
	}
	var paths []string
	for i := range files {
		p := fmt.Sprintf("%s/data/duckdb-%d.parquet", tbl.Location(), i)
		f.eng.exec(t, fmt.Sprintf(`COPY (SELECT ts, campaign_id, device_id, cost, clicked FROM rows WHERE file = %d ORDER BY pos)
			TO '%s' (FORMAT parquet, FIELD_IDS {ts: 1, campaign_id: 2, device_id: 3, cost: 4, clicked: 5})`, i, p))
		paths = append(paths, p)
	}
	// Row groups of 4,000 rows, which a rewrite reads in batches of 1,000.
	tx := tbl.NewTransaction()
	if err := tx.SetProperties(iceberg.Properties{table.ParquetRowGroupLimitKey: "4000"}); err != nil {
		t.Fatal(err)
	}
	added, err := tx.DataFiles(f.ctx, paths)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.AddDataFiles(f.ctx, added, nil); err != nil {
		t.Fatal(err)
	}
	if tbl, err = tx.Commit(f.ctx); err != nil {
		t.Fatal(err)
	}

	// Deleted before: rows of every batch, some of them device 17's.
	const deleted = "(pos % 1000 IN (0, 500, 999) OR (device_id = 17 AND pos % 2 = 0))"
	deletes := tbl.Location() + "/data/deletes.parquet"
	f.eng.exec(t, fmt.Sprintf(`COPY (SELECT ['%s'][file + 1] AS file_path, pos FROM rows WHERE %s ORDER BY file, pos)
		TO '%s' (FORMAT parquet, FIELD_IDS {file_path: 2147483546, pos: 2147483545})`, strings.Join(paths, "', '"), deleted, deletes))
	var n int64
	if _, err := fmt.Sscan(f.eng.values(t, "SELECT count(*) FROM rows WHERE "+deleted)[0], &n); err != nil {
		t.Fatal(err)
	}
	b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes, deletes, iceberg.ParquetFile, nil, nil, nil, n, 600)
	if err != nil {
		t.Fatal(err)
	}
	tx = tbl.NewTransaction()
	if err := tx.NewRowDelta(nil).AddDeletes(b.Build()).Commit(f.ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Commit(f.ctx); err != nil {
		t.Fatal(err)
	}

	f.tag(policy.ColumnTag{Schema: "ads", Table: "impressions", Column: "device_id", Value: "device"})
	f.completed(f.erase(Wanted{Tag: "pii", Value: "device", Identifiers: []string{"17"}}))

	tasks, err := f.load("ads.impressions").Scan().PlanFiles(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	var after []string
	for _, task := range tasks {
		if slices.Contains(paths, task.File.FilePath()) || len(task.DeleteFiles) > 0 {
			t.Errorf("%s was not rewritten, or still has %d delete files", task.File.FilePath(), len(task.DeleteFiles))
		}
		after = append(after, task.File.FilePath())
	}
	const cols = "ts, campaign_id, device_id, cost, clicked"
	got := fmt.Sprintf("SELECT %s FROM read_parquet(['%s'])", cols, strings.Join(after, "', '"))
	want := fmt.Sprintf("SELECT %s FROM rows WHERE NOT %s AND device_id <> 17", cols, deleted)
	if c := f.eng.values(t, fmt.Sprintf(`SELECT (SELECT count(*) FROM (%[1]s)) || ' rows, ' || (SELECT count(*) FROM (%[2]s)) || ' wanted, '
		|| (SELECT count(*) FROM (%[2]s EXCEPT ALL %[1]s)) || ' missing, ' || (SELECT count(*) FROM (%[1]s EXCEPT ALL %[2]s)) || ' extra'`, got, want))[0]; !strings.HasSuffix(c, " 0 missing, 0 extra") {
		t.Errorf("the rewritten files hold %s", c)
	} else {
		t.Log(c)
	}
}
