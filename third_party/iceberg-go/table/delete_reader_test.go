// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package table

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
)

func TestNullableNumericEqualityKeys(t *testing.T) {
	for _, typ := range []arrow.DataType{arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float64, arrow.FixedWidthTypes.Date32, arrow.FixedWidthTypes.Date64, arrow.FixedWidthTypes.Timestamp_us, arrow.FixedWidthTypes.Time32ms, arrow.FixedWidthTypes.Time64us} {
		b := array.NewBuilder(memory.DefaultAllocator, typ)
		b.AppendNull()
		b.AppendEmptyValue()
		b.AppendNull()
		a := b.NewArray()
		b.Release()
		enc := makeColEncoder(a)
		for row := range 3 {
			var buf bytes.Buffer
			enc(&buf, row)
			if row == 1 && buf.Bytes()[0] != 1 || row != 1 && !bytes.Equal(buf.Bytes(), []byte{0}) {
				t.Fatalf("%s row %d: %x", typ, row, buf.Bytes())
			}
		}
		a.Release()
	}
	b := array.NewInt32Builder(memory.DefaultAllocator)
	b.AppendValues([]int32{42, 0, -42}, []bool{false, true, true})
	a := b.NewArray()
	defer a.Release()
	b.Release()
	big := array.NewInt64Builder(memory.DefaultAllocator)
	big.AppendValues([]int64{99, 0, -42}, []bool{false, true, true})
	c := big.NewArray()
	defer c.Release()
	big.Release()
	for i := range 3 {
		var x, y bytes.Buffer
		makeColEncoder(a)(&x, i)
		makeColEncoder(c)(&y, i)
		if !bytes.Equal(x.Bytes(), y.Bytes()) {
			t.Fatal(x.Bytes(), y.Bytes())
		}
	}
}

// The first partition's manifest is pruned, but it still owns the exact
// referenced_data_file key. A third spelling must remain ambiguous.
func TestPositionDeletePrunedManifest(t *testing.T) {
	ctx := t.Context()
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Name: "id", Transform: iceberg.IdentityTransform{},
	})
	meta, err := NewMetadata(schema, &spec, UnsortedSortOrder, t.TempDir(), iceberg.Properties{PropertyFormatVersion: "3"})
	if err != nil {
		t.Fatal(err)
	}
	fs := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
	tx := New(nil, meta, "", fs, nil).NewTransaction()
	file := func(partition int64, path string, content iceberg.ManifestEntryContent) *iceberg.DataFileBuilder {
		t.Helper()
		b, err := iceberg.NewDataFileBuilder(spec, content, path, iceberg.ParquetFile, map[int]any{1000: partition}, nil, nil, 1, 100)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	const plain, encoded = "s3://bucket/A", "s3://bucket/%41"
	for i, path := range []string{plain, encoded} {
		if err := tx.NewRowDelta(nil).AddRows(file(int64(i), path, iceberg.EntryContentData).Build()).Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	plan := func(path, ref string) ([]FileScanTask, error) {
		t.Helper()
		d := file(1, path, iceberg.EntryContentPosDeletes).ReferencedDataFile(ref).Build()
		if err := tx.NewRowDelta(nil).AddDeletes(d).Commit(ctx); err != nil {
			t.Fatal(err)
		}
		current, err := tx.meta.Build()
		if err != nil {
			t.Fatal(err)
		}
		return New(nil, current, "", fs, nil).Scan(WithRowFilter(iceberg.EqualTo(iceberg.Reference("id"), int64(1)))).PlanFiles(ctx)
	}
	tasks, err := plan("s3://bucket/pos1", plain)
	if err != nil || len(tasks) != 1 || tasks[0].File.FilePath() != encoded || len(tasks[0].DeleteFiles) != 0 {
		t.Fatalf("expected only %%41 without any deletes, got %v, %v", tasks, err)
	}
	if peers := tasks[0].PositionPeers; len(peers) != 2 {
		t.Fatalf("remote task lost the pruned key: %v", peers)
	}
	if _, err := plan("s3://bucket/pos2", "s3://bucket//A"); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("expected ambiguous reference, got %v", err)
	}
}
