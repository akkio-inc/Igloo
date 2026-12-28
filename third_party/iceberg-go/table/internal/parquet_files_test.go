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

package internal

import (
	"bytes"
	"maps"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
)

type countedFS struct {
	iceio.LocalFS
	opens, closes int
}
type countedFile struct {
	iceio.File
	fs *countedFS
}

func (f *countedFile) Close() error { f.fs.closes++; return f.File.Close() }
func (fs *countedFS) Open(path string) (iceio.File, error) {
	f, err := fs.LocalFS.Open(path)
	if err != nil {
		return nil, err
	}
	fs.opens++
	return &countedFile{f, fs}, nil
}

func TestFailedParquetReaderClosesOnce(t *testing.T) {
	var buf bytes.Buffer
	w, err := pqarrow.NewFileWriter(arrow.NewSchema([]arrow.Field{{Name: "x", Type: arrow.PrimitiveTypes.Int32}}, nil), &buf, nil, pqarrow.DefaultWriterProps())
	if err != nil {
		t.Fatal(err)
	}
	if err = w.AppendKeyValueMetadata("ARROW:schema", "!!!!"); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{"footer": []byte("truncated"), "arrow": buf.Bytes()} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "test.parquet")
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, path, iceberg.ParquetFile, nil, nil, nil, 1, int64(len(data)))
			if err != nil {
				t.Fatal(err)
			}
			fs := &countedFS{}
			src := &ParquetFileSource{mem: memory.DefaultAllocator, fs: fs, file: b.Build()}
			for i, open := range []func() (FileReader, error){func() (FileReader, error) { return parquetFormat{}.Open(t.Context(), fs, path) }, func() (FileReader, error) { return src.GetReader(t.Context()) }} {
				if _, err := open(); err == nil || fs.opens != i+1 || fs.closes != fs.opens {
					t.Fatalf("reader %d: %v, %d opens, %d closes", i, err, fs.opens, fs.closes)
				}
			}
		})
	}
}

// TestNaNCounts writes a column with a NaN, one without, one of nulls and one
// with a row group of nothing but NaN, which gets no min and max, as DuckDB
// gives none to a row group with any.
func TestNaNCounts(t *testing.T) {
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "some", Type: iceberg.PrimitiveTypes.Float64},
		iceberg.NestedField{ID: 2, Name: "none", Type: iceberg.PrimitiveTypes.Float32},
		iceberg.NestedField{ID: 3, Name: "null", Type: iceberg.PrimitiveTypes.Float64},
		iceberg.NestedField{ID: 4, Name: "group", Type: iceberg.PrimitiveTypes.Float64},
		iceberg.NestedField{ID: 5, Name: "n", Type: iceberg.PrimitiveTypes.Int64},
	)
	asc := arrow.NewSchema([]arrow.Field{
		{Name: "some", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "none", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
		{Name: "null", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "group", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "n", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, asc)
	defer b.Release()
	nan := math.NaN()
	b.Field(0).(*array.Float64Builder).AppendValues([]float64{1, nan, 2, nan}, []bool{true, true, true, false})
	b.Field(1).(*array.Float32Builder).AppendValues([]float32{1, 2, 3, 4}, nil)
	b.Field(2).AppendNulls(4)
	b.Field(3).(*array.Float64Builder).AppendValues([]float64{1, 2, nan, nan}, nil)
	b.Field(4).(*array.Int64Builder).AppendValues([]int64{1, 2, 3, 4}, nil)
	batch := b.NewRecordBatch()
	defer batch.Release()

	stats := map[int]StatisticsCollector{}
	for _, f := range sc.Fields() {
		stats[f.ID] = StatisticsCollector{FieldID: f.ID, Mode: MetricsMode{Typ: MetricModeFull}, ColName: f.Name, IcebergTyp: f.Type.(iceberg.PrimitiveType)}
	}
	w, err := parquetFormat{}.NewFileWriter(t.Context(), iceio.LocalFS{}, nil, WriteFileInfo{
		FileSchema: sc, Spec: *iceberg.UnpartitionedSpec, FileName: filepath.Join(t.TempDir(), "test.parquet"),
		StatsCols: stats, Content: iceberg.EntryContentData, WriteProps: []parquet.WriterProperty{parquet.WithMaxRowGroupLength(2)},
	}, asc)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(batch); err != nil {
		t.Fatal(err)
	}
	df, err := w.Close()
	if err != nil {
		t.Fatal(err)
	}
	if got, want := df.NaNValueCounts(), map[int]int64{1: 1, 2: 0, 3: 0, 4: 2}; !maps.Equal(got, want) {
		t.Errorf("NaN counts %v, want %v", got, want)
	}
	if _, ok := df.UpperBoundValues()[4]; ok {
		t.Error("a column with a row group without a max has the other's as the file's")
	}
	if _, ok := df.UpperBoundValues()[2]; !ok {
		t.Error("a column with a max in each row group has none")
	}

	// A footer says a file has none only when DuckDB wrote it, and gave each
	// row group with values a min and max.
	for by, want := range map[string]map[int]int64{"DuckDB version v1.5.6 (build 0)": {2: 0, 3: 0}, "parquet-go": {}} {
		var buf bytes.Buffer
		w, err := pqarrow.NewFileWriter(asc, &buf, parquet.NewWriterProperties(parquet.WithCreatedBy(by), parquet.WithMaxRowGroupLength(2)), pqarrow.DefaultWriterProps())
		if err != nil {
			t.Fatal(err)
		}
		// DuckDB would leave the min and max of "some" out as well.
		only := array.NewRecordBatch(asc, []arrow.Array{batch.Column(3), batch.Column(1), batch.Column(2), batch.Column(3), batch.Column(4)}, 4)
		defer only.Release()
		if err := w.WriteBuffered(only); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		meta, err := w.FileMetadata()
		if err != nil {
			t.Fatal(err)
		}
		ids, err := parquetFormat{}.PathToIDMapping(sc)
		if err != nil {
			t.Fatal(err)
		}
		if got := (parquetFormat{}).DataFileStatsFromMeta(meta, stats, ids, nil).NanValueCounts; !maps.Equal(got, want) {
			t.Errorf("NaN counts %v of a file by %s, want %v", got, by, want)
		}
	}
}
