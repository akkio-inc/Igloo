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
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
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
