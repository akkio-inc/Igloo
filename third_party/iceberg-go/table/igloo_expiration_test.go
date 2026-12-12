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
	"slices"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
)

func TestExpireSnapshotsShorterBranchRetention(t *testing.T) {
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})
	meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	tx := New(nil, meta, "", nil, nil).NewTransaction()
	const day = 24 * time.Hour
	now := time.Now()
	// Main and audit share 1. Only audit reaches 2 and 3. The staged writes
	// 6 and 7 have no branch and should get the table's seven days.
	add := func(id, parent int64, age time.Duration) {
		snap := Snapshot{SnapshotID: id, SequenceNumber: id, TimestampMs: now.Add(-age).UnixMilli()}
		if parent != 0 {
			snap.ParentSnapshotID = &parent
		}
		tx.meta.snapshotList = append(tx.meta.snapshotList, snap)
	}
	add(1, 0, 4*day)
	add(2, 1, 3*day)
	add(3, 2, 2*day)
	add(4, 3, time.Hour)
	add(5, 1, time.Hour)
	add(6, 1, 2*day)
	add(7, 0, 8*day)
	if err := tx.meta.SetSnapshotRef(MainBranch, 5, BranchRef); err != nil {
		t.Fatal(err)
	}
	if err := tx.meta.SetSnapshotRef("audit", 4, BranchRef, WithMinSnapshotsToKeep(1), WithMaxSnapshotAgeMs(day.Milliseconds())); err != nil {
		t.Fatal(err)
	}
	if err := tx.ExpireSnapshots(WithOlderThan(7*day), WithRetainLast(3), WithPostCommit(false)); err != nil {
		t.Fatal(err)
	}
	var got []int64
	for _, snap := range tx.meta.snapshotList {
		got = append(got, snap.SnapshotID)
	}
	if want := []int64{1, 4, 5, 6}; !slices.Equal(got, want) {
		t.Fatalf("retained snapshots %v, want %v", got, want)
	}
}
