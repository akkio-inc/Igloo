package erasure

import (
	"context"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// TestFilterBatchOrsNullMasksAndUsesContextAllocator verifies that multiple
// null-action rules targeting the same column bitwise-OR their null masks
// instead of overwriting earlier matches, and that all allocations flow through
// compute.GetAllocator(ctx) with zero leaks.
func TestFilterBatchOrsNullMasksAndUsesContextAllocator(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), alloc)

	sc := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "email", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	b := array.NewRecordBuilder(alloc, sc)
	b.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3, 4}, nil)
	b.Field(1).(*array.StringBuilder).AppendValues([]string{"alice@a.com", "bob@b.com", "carl@c.com", "drop@d.com"}, nil)
	rec := b.NewRecordBatch()
	b.Release()
	defer rec.Release()

	salt := "test-salt"
	var fold *folding
	// 1) Null-only pass proves withNulls allocates on compute.GetAllocator(ctx)
	// and bitwise-ORs multiple null rules targeting the same column.
	nullOnly := &rowFilter{
		salt: salt,
		fold: fold,
		cols: []filterColumn{
			{name: "email", null: true, hashes: map[string]bool{salted(salt, fold.normal("alice@a.com")): true}},
			{name: "email", null: true, hashes: map[string]bool{salted(salt, fold.normal("carl@c.com")): true}},
		},
	}
	beforeNullOnly := alloc.CurrentAlloc()
	var nullStats filterStats
	nullOut, err := nullOnly.apply(ctx, rec, &nullStats)
	if err != nil {
		t.Fatalf("null-only apply: %v", err)
	}
	if alloc.CurrentAlloc() <= beforeNullOnly {
		t.Errorf("withNulls did not allocate on context allocator (before=%d, after=%d)", beforeNullOnly, alloc.CurrentAlloc())
	}
	nullEmails := nullOut.Column(1).(*array.String)
	if !nullEmails.IsNull(0) || nullEmails.IsNull(1) || !nullEmails.IsNull(2) || nullEmails.IsNull(3) {
		t.Errorf("null-only masks wrong: isNull=[%v %v %v %v], want [true false true false]",
			nullEmails.IsNull(0), nullEmails.IsNull(1), nullEmails.IsNull(2), nullEmails.IsNull(3))
	}
	nullOut.Release()

	// 2) Combined null + drop pass exercises withNulls + keep BooleanBuilder + FilterRecordBatch.
	f := &rowFilter{
		salt: salt,
		fold: fold,
		cols: []filterColumn{
			{name: "email", null: true, hashes: map[string]bool{salted(salt, fold.normal("alice@a.com")): true}},
			{name: "email", null: true, hashes: map[string]bool{salted(salt, fold.normal("carl@c.com")): true}},
			{name: "email", null: false, hashes: map[string]bool{salted(salt, fold.normal("drop@d.com")): true}},
		},
	}

	beforeAlloc := alloc.CurrentAlloc()
	var stats filterStats
	out, err := f.apply(ctx, rec, &stats)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if alloc.CurrentAlloc() <= beforeAlloc {
		t.Errorf("expected output allocations on context allocator (before=%d, after=%d)", beforeAlloc, alloc.CurrentAlloc())
	}
	defer out.Release()

	if out.NumRows() != 3 {
		t.Fatalf("got %d rows, want 3", out.NumRows())
	}
	if stats.dropped != 1 || stats.nulled != 2 {
		t.Fatalf("stats = %+v, want dropped=1 nulled=2", stats)
	}
	emails := out.Column(1).(*array.String)
	if !emails.IsNull(0) {
		t.Errorf("row 0 (alice@a.com) was NOT nulled — earlier null mask was overwritten")
	}
	if emails.IsNull(1) || emails.Value(1) != "bob@b.com" {
		t.Errorf("row 1 = (null=%v, %q), want bob@b.com", emails.IsNull(1), emails.Value(1))
	}
	if !emails.IsNull(2) {
		t.Errorf("row 2 (carl@c.com) was NOT nulled")
	}
}
