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
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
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
