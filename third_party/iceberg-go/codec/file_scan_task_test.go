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

package codec

import (
	"slices"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

func TestPositionDeletePeersRoundTrip(t *testing.T) {
	const plain, encoded = "s3://bucket/A", "s3://bucket/%41"
	spec := *iceberg.UnpartitionedSpec
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})
	file, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, encoded, iceberg.ParquetFile, nil, nil, nil, 1, 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, peers := range [][]string{nil, {plain, encoded}} {
		task := table.FileScanTask{File: file.Build(), PositionPeers: peers, Length: 100}
		data, err := EncodeFileScanTask(task, spec, schema, 2)
		if err != nil {
			t.Fatal(err)
		}
		got, err := DecodeFileScanTask(data, spec, schema, 2)
		if err != nil || !slices.Equal(got.PositionPeers, peers) {
			t.Fatalf("peers %v: %v, %v", peers, got.PositionPeers, err)
		}
		resolve := table.NewPositionDeleteResolver([]table.FileScanTask{got})
		if _, err := resolve("s3://bucket//A"); (err != nil) != (len(peers) > 0) {
			t.Fatalf("peers %v: ambiguous lookup returned %v", peers, err)
		}
	}
}
