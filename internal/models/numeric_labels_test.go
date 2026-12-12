package models

import (
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// Each batch has one observation per series and a NULL identifier.
func numericSeriesTable(t *testing.T, typ arrow.DataType, labels []string) *Table {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: typ, Nullable: true},
		{Name: "day", Type: arrow.FixedWidthTypes.Date32},
		{Name: "value", Type: arrow.PrimitiveTypes.Float64},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	var batches []arrow.RecordBatch
	for day := range 3 {
		b.Field(0).AppendNull()
		for _, label := range labels {
			if err := b.Field(0).AppendValueFromString(label); err != nil {
				t.Fatal(err)
			}
		}
		for i := range len(labels) + 1 {
			b.Field(1).(*array.Date32Builder).Append(arrow.Date32(day))
			b.Field(2).(*array.Float64Builder).Append(float64(i * 10))
		}
		rec := b.NewRecordBatch()
		defer rec.Release()
		batches = append(batches, rec)
	}
	reader, err := array.NewRecordReader(schema, batches)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Release()
	tbl, err := ReadArrow(reader)
	if err != nil {
		t.Fatal(err)
	}
	return tbl
}

func TestExactNumericLabels(t *testing.T) {
	for _, tc := range []struct {
		typ    arrow.DataType
		lo, hi string
	}{
		{arrow.PrimitiveTypes.Int64, "9007199254740992", "9007199254740993"},
		{arrow.PrimitiveTypes.Int64, "-9007199254740993", "-9007199254740992"},
		{arrow.PrimitiveTypes.Uint64, "18446744073709551614", "18446744073709551615"},
		{&arrow.Decimal32Type{Precision: 9, Scale: 3}, "9.1", "10.2"},
		{&arrow.Decimal64Type{Precision: 18, Scale: 16}, "1.0000000000000001", "1.0000000000000002"},
		{&arrow.Decimal128Type{Precision: 38, Scale: 20}, "1.000000000000000001", "1.000000000000000002"},
		{&arrow.Decimal256Type{Precision: 60, Scale: 40}, "-0.100000000000000000000000000000000000002", "-0.100000000000000000000000000000000000001"},
	} {
		t.Run(tc.typ.String()+"/"+tc.lo, func(t *testing.T) {
			labels := []string{tc.lo, tc.hi}
			tbl := numericSeriesTable(t, tc.typ, labels)
			f, err := TrainForecaster(tbl, "day", "value", "id", "", ForecastConfig{})
			if err != nil {
				t.Fatal(err)
			}
			res, err := f.Forecast(ForecastQuery{Periods: 1, Interval: 0.95})
			if err != nil {
				t.Fatal(err)
			}
			got := map[string]float64{}
			for _, row := range res.Rows {
				got[row[0].(string)] = row[2].(float64)
			}
			if len(res.Rows) != 2 || got[tc.lo] != 10 || got[tc.hi] != 20 {
				t.Errorf("forecasts %v, want %s = 10 and %s = 20", got, tc.lo, tc.hi)
			}

			// Reverse the first pair and keep a NULL to exercise row selection.
			sub := tbl.Take([]int{2, 0, 1, 5, 4})
			_, y, classes, err := classLabels(sub, "id")
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(classes, labels) || !slices.Equal(y, []float64{1, 0, 1, 0}) {
				t.Errorf("classes %v, labels %v, want %v and [1 0 1 0]", classes, y, labels)
			}
		})
	}
}
