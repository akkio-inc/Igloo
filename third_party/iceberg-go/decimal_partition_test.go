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

package iceberg

import (
	"bytes"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
)

func TestDecimalPartitionRoundTrip(t *testing.T) {
	typ := DecimalTypeOf(5, 2)
	schema := NewSchema(0, NestedField{ID: 1, Name: "price", Type: typ})
	spec := NewPartitionSpec(PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "price", Transform: IdentityTransform{}})
	for _, v := range []int64{-99999, -32769, -128, -100, 0, 100, 128, 32768, 99999} {
		d := Decimal{Val: decimal128.FromI64(v), Scale: 2}
		raw, err := DecimalLiteral(d).marshalFixed(typ)
		if err != nil || len(raw) != 3 || (v == -100 && !bytes.Equal(raw, []byte{255, 255, 156})) {
			t.Fatalf("%v encoded %x, %v", d, raw, err)
		}
		b, err := NewDataFileBuilder(spec, EntryContentData, "data.parquet", ParquetFile, map[int]any{1000: d}, nil, nil, 1, 1)
		if err != nil {
			t.Fatal(err)
		}
		payload, err := b.Build().(*dataFile).MarshalAvroEntry(spec, schema, 2)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := unmarshalAvroDataFileEntry(payload, spec, schema, 2)
		if err != nil {
			t.Fatal(err)
		}
		if got := decoded.Partition()[1000]; got != DecimalLiteral(d) && got != d {
			t.Fatalf("codec: %v became %v", d, got)
		}
		var buf bytes.Buffer
		w, err := NewManifestWriter(2, &buf, spec, schema, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err = w.Add(NewManifestEntry(EntryStatusADDED, nil, nil, nil, b.Build())); err != nil {
			t.Fatal(err)
		}
		file, err := w.ToManifestFile("m", 0)
		if err != nil {
			t.Fatal(err)
		}
		r, err := NewManifestReader(file, &buf)
		if err != nil {
			t.Fatal(err)
		}
		entry, err := r.ReadEntry()
		if err != nil {
			t.Fatal(err)
		}
		got := entry.DataFile().Partition()[1000]
		if got != DecimalLiteral(d) && got != d {
			t.Fatalf("%s decoded as %T %v", d, got, got)
		}
		if err = r.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for _, d := range []DecimalLiteral{{Val: decimal128.FromI64(-100000), Scale: 2}, {Val: decimal128.FromI64(100000), Scale: 2}, {Val: decimal128.FromI64(1), Scale: 3}} {
		if _, err := d.marshalFixed(typ); err == nil {
			t.Errorf("accepted %v", d)
		}
	}
}
