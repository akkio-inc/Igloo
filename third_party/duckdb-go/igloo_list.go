package duckdb

import (
	"errors"
	"reflect"
)

// errListElement (Igloo) is createSliceValue's error for a list with an
// element DuckDB cannot cast to the list's type.
var errListElement = errors.New("a list element is not of the list's type")

// ofOtherType (Igloo) says whether v, a list's element, is a string, number
// or boolean that is not of the Go type createPrimitiveValue needs, and
// panics without, for a value of type t. createSliceValue gives DuckDB such
// an element as it is, and DuckDB casts it to the list's type.
func ofOtherType(t Type, v any) bool {
	if v == nil {
		return false
	}
	if _, ok := v.([]byte); ok {
		return t != TYPE_BLOB
	}
	switch kind := reflect.TypeOf(v).Kind(); {
	case kind >= reflect.Bool && kind <= reflect.Float64, kind == reflect.String:
		of, as := inferPrimitiveType(v)
		return of != t || reflect.TypeOf(as) != reflect.TypeOf(v)
	}
	return false
}
