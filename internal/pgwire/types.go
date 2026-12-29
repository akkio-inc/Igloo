package pgwire

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/duckdb/duckdb-go/v2"
	"github.com/jackc/pgx/v5/pgtype"
	wire "github.com/jeroenrinzema/psql-wire"

	"github.com/akkio-inc/igloo/internal/sqllex"
)

// encoder turns a value scanned from DuckDB into one pgx can encode as the
// column's Postgres type, in text or binary format. Encoders never see nil.
type encoder func(any) (any, error)

// wireType picks the Postgres type a DuckDB column is sent as. Types Postgres
// has no equivalent for go out as text, and nested types (lists, structs,
// maps) go out as JSON, which every Postgres client can read.
// alias is DuckDB's logical type alias, such as "JSON".
func wireType(t duckdb.Type, alias string) (uint32, encoder) {
	if alias == "JSON" {
		return pgtype.JSONOID, fromJSON
	}

	switch t {
	case duckdb.TYPE_BOOLEAN:
		return pgtype.BoolOID, same
	case duckdb.TYPE_TINYINT, duckdb.TYPE_SMALLINT, duckdb.TYPE_UTINYINT:
		return pgtype.Int2OID, toInt16
	case duckdb.TYPE_INTEGER, duckdb.TYPE_USMALLINT:
		return pgtype.Int4OID, toInt32
	case duckdb.TYPE_BIGINT, duckdb.TYPE_UINTEGER:
		return pgtype.Int8OID, toInt64
	case duckdb.TYPE_UBIGINT, duckdb.TYPE_HUGEINT, duckdb.TYPE_UHUGEINT, duckdb.TYPE_BIGNUM, duckdb.TYPE_DECIMAL:
		return pgtype.NumericOID, toNumeric
	case duckdb.TYPE_FLOAT:
		return pgtype.Float4OID, same
	case duckdb.TYPE_DOUBLE:
		return pgtype.Float8OID, same
	case duckdb.TYPE_VARCHAR, duckdb.TYPE_ENUM:
		return pgtype.TextOID, same
	case duckdb.TYPE_BLOB:
		return pgtype.ByteaOID, same
	case duckdb.TYPE_UUID:
		return pgtype.UUIDOID, toUUID
	case duckdb.TYPE_DATE:
		return pgtype.DateOID, same
	case duckdb.TYPE_TIME:
		return pgtype.TimeOID, toTime
	case duckdb.TYPE_TIMESTAMP, duckdb.TYPE_TIMESTAMP_S, duckdb.TYPE_TIMESTAMP_MS, duckdb.TYPE_TIMESTAMP_NS:
		return pgtype.TimestampOID, same
	case duckdb.TYPE_TIMESTAMP_TZ:
		return pgtype.TimestamptzOID, same
	case duckdb.TYPE_INTERVAL:
		return pgtype.IntervalOID, toInterval
	case duckdb.TYPE_LIST, duckdb.TYPE_ARRAY, duckdb.TYPE_STRUCT, duckdb.TYPE_MAP, duckdb.TYPE_UNION, duckdb.TYPE_VARIANT:
		return pgtype.JSONOID, toJSON
	case duckdb.TYPE_GEOMETRY:
		return pgtype.TextOID, toWKT
	default:
		return pgtype.TextOID, toText
	}
}

// snowflakeEncoder is how a statement translated from Snowflake's dialect
// sends a column of t, when that differs from wireType's, and nil
// otherwise: a list or a map of strings, Igloo's ARRAY and OBJECT columns,
// whose elements and values hold an object or an array as its JSON text
// (see docs/snowflake-sql.md). wireType sends them as JSON of the strings,
// so that a client reads such an element as a string of JSON text
// (["{\"zip\":\"55603\"}"]); Snowflake sends the ARRAY or OBJECT itself, as
// TO_JSON and ::VARIANT read the column (sf_elem): [{"zip":"55603"}]. The
// statement's other ARRAYs and OBJECTs are JSON already, and DuckDB's own
// lists, structs and maps hold their values as typed.
func snowflakeEncoder(t duckdb.TypeInfo) encoder {
	if t == nil || t.Alias() != "" {
		return nil
	}
	switch d := t.Details().(type) {
	case *duckdb.ListDetails:
		if isText(d.Child) {
			return toSemiJSON
		}
	case *duckdb.MapDetails:
		if isText(d.Key) && isText(d.Value) {
			return toSemiJSON
		}
	}
	return nil
}

// isText reports whether t is VARCHAR, not JSON.
func isText(t duckdb.TypeInfo) bool {
	return t.InternalType() == duckdb.TYPE_VARCHAR && t.Alias() == ""
}

// toSemiJSON writes a list or a map of strings as the ARRAY or OBJECT they
// hold (see snowflakeEncoder).
func toSemiJSON(v any) (any, error) {
	switch t := v.(type) {
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = semiElement(e)
		}
		return toJSON(out)
	case duckdb.OrderedMap:
		out := make(map[string]any, t.Len())
		keys, values := t.Keys(), t.Values()
		for i := range keys {
			out[fmt.Sprint(keys[i])] = semiElement(values[i])
		}
		return toJSON(out)
	}
	return toJSON(v)
}

// semiElement is an element or value of a list or map of strings as JSON,
// as sf_elem reads it: the JSON text of an object or an array as that
// object or array, anything else as a string, and NULL as JSON null.
func semiElement(e any) any {
	if s, ok := e.(string); ok && (strings.HasPrefix(s, "{") || strings.HasPrefix(s, "[")) && json.Valid([]byte(s)) {
		return json.RawMessage(s)
	}
	return e
}

// newTypeMap returns the types values are encoded with: pgx's, but with
// timestamptz in text written as PostgreSQL writes it.
func newTypeMap() *pgtype.Map {
	m := pgtype.NewMap()
	extendTypes(m)
	return m
}

// extendTypes registers Igloo's changes to pgx's types in m.
func extendTypes(m *pgtype.Map) {
	m.RegisterType(&pgtype.Type{Name: "timestamptz", OID: pgtype.TimestamptzOID, Codec: &timestamptzCodec{}})
	// pgx reads a number in JSON as a float64, which rounds an integer past
	// 2^53: an ID in a JSON parameter became another's.
	for _, t := range []struct {
		name       string
		oid, array uint32
		codec      pgtype.Codec
	}{
		{"json", pgtype.JSONOID, pgtype.JSONArrayOID, &pgtype.JSONCodec{Marshal: json.Marshal, Unmarshal: unmarshalExact}},
		{"jsonb", pgtype.JSONBOID, pgtype.JSONBArrayOID, &pgtype.JSONBCodec{Marshal: json.Marshal, Unmarshal: unmarshalExact}},
	} {
		elem := &pgtype.Type{Name: t.name, OID: t.oid, Codec: t.codec}
		m.RegisterType(elem)
		m.RegisterType(&pgtype.Type{Name: "_" + t.name, OID: t.array, Codec: &pgtype.ArrayCodec{ElementType: elem}})
	}
}

// unmarshalExact is json.Unmarshal, but keeps a number read into an any as
// its text (json.Number).
func unmarshalExact(b []byte, v any) error {
	if !json.Valid(b) {
		return json.Unmarshal(b, v) // for its error; a Decoder takes text after the value
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	return d.Decode(v)
}

// timestamptzCodec is pgx's timestamptz codec, except that in text it ends
// a value with the offset "+00", as PostgreSQL does in the time zone UTC,
// rather than with "Z", which psycopg2 (and so dbt, Superset and pandas)
// cannot parse.
type timestamptzCodec struct{ pgtype.TimestamptzCodec }

func (c *timestamptzCodec) PlanEncode(m *pgtype.Map, oid uint32, format int16, value any) pgtype.EncodePlan {
	plan := c.TimestamptzCodec.PlanEncode(m, oid, format, value)
	if format != pgtype.TextFormatCode || plan == nil {
		return plan
	}
	return utcOffsetPlan{plan}
}

type utcOffsetPlan struct{ pgtype.EncodePlan }

func (p utcOffsetPlan) Encode(value any, buf []byte) ([]byte, error) {
	start := len(buf)
	buf, err := p.EncodePlan.Encode(value, buf)
	if err == nil && len(buf) > start && buf[len(buf)-1] == 'Z' {
		buf = append(buf[:len(buf)-1], "+00"...)
	}
	return buf, err
}

// paramOID is the type Igloo asks clients to send stmt's parameter n as.
// When DuckDB cannot infer one, text lets DuckDB cast the value itself. A
// list is an array, as in PostgreSQL, if its elements have a PostgreSQL
// type of their own, and JSON otherwise.
func paramOID(stmt *duckdb.Stmt, n int) (uint32, error) {
	t, err := stmt.ParamType(n)
	if err != nil {
		return 0, err
	}
	switch t {
	case duckdb.TYPE_INVALID, duckdb.TYPE_ANY, duckdb.TYPE_SQLNULL:
		return pgtype.TextOID, nil
	case duckdb.TYPE_LIST, duckdb.TYPE_ARRAY:
		info, err := stmt.ParamTypeInfo(n)
		if err != nil {
			break // a list of a type yet unknown
		}
		var elem duckdb.TypeInfo
		switch d := info.Details().(type) {
		case *duckdb.ListDetails:
			elem = d.Child
		case *duckdb.ArrayDetails:
			elem = d.Child
		default:
			return pgtype.JSONOID, nil
		}
		oid, _ := wireType(elem.InternalType(), elem.Alias())
		if array, ok := arrayOf[oid]; ok {
			return array, nil
		}
	}
	oid, _ := wireType(t, "")
	return oid, nil
}

func same(v any) (any, error) { return v, nil }

func toInt16(v any) (any, error) {
	switch n := v.(type) {
	case int8:
		return int16(n), nil
	case uint8:
		return int16(n), nil
	}
	return v, nil
}

func toInt32(v any) (any, error) {
	if n, ok := v.(uint16); ok {
		return int32(n), nil
	}
	return v, nil
}

func toInt64(v any) (any, error) {
	if n, ok := v.(uint32); ok {
		return int64(n), nil
	}
	return v, nil
}

func toNumeric(v any) (any, error) {
	switch n := v.(type) {
	case duckdb.Decimal:
		return pgtype.Numeric{Int: n.Value, Exp: -int32(n.Scale), Valid: true}, nil
	case *big.Int:
		return pgtype.Numeric{Int: n, Valid: true}, nil
	case uint64:
		return pgtype.Numeric{Int: new(big.Int).SetUint64(n), Valid: true}, nil
	}
	return nil, fmt.Errorf("cannot send %T as numeric", v)
}

func toUUID(v any) (any, error) {
	b, ok := v.([]byte)
	if !ok || len(b) != 16 {
		return nil, fmt.Errorf("cannot send %T as uuid", v)
	}
	return pgtype.UUID{Bytes: [16]byte(b), Valid: true}, nil
}

func toTime(v any) (any, error) {
	t, ok := v.(time.Time)
	if !ok {
		return nil, fmt.Errorf("cannot send %T as time", v)
	}
	midnight := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, t.Location())
	return pgtype.Time{Microseconds: t.Sub(midnight).Microseconds(), Valid: true}, nil
}

func toInterval(v any) (any, error) {
	i, ok := v.(duckdb.Interval)
	if !ok {
		return nil, fmt.Errorf("cannot send %T as interval", v)
	}
	return pgtype.Interval{Months: i.Months, Days: i.Days, Microseconds: i.Micros, Valid: true}, nil
}

func toText(v any) (any, error) {
	switch t := v.(type) {
	case string:
		return t, nil
	case time.Time:
		// TIME WITH TIME ZONE, the only time type that reaches here.
		return t.Format("15:04:05.999999-07:00"), nil
	case fmt.Stringer:
		return t.String(), nil
	}
	return fmt.Sprint(v), nil
}

// toJSON renders nested values as JSON. pgx sends a string as-is for a
// json column, so marshalling here is the whole encoding.
func toJSON(v any) (any, error) {
	if s, ok := v.(string); ok {
		return s, nil
	}
	b, err := json.Marshal(jsonValue(v))
	if err != nil {
		return nil, err
	}
	return string(b), nil
}

// fromJSON renders a value of a JSON column as JSON. duckdb-go decodes
// JSON values (a JSON string becomes a Go string), so every value, a
// string included, is marshalled back.
func fromJSON(v any) (any, error) {
	b, err := json.Marshal(jsonValue(v))
	if err != nil {
		return nil, err
	}
	return string(b), nil
}

// jsonValue rewrites DuckDB values that encoding/json would mangle, such as
// decimals (which would lose precision) and maps with non-string keys.
func jsonValue(v any) any {
	switch t := v.(type) {
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = jsonValue(e)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, e := range t {
			out[k] = jsonValue(e)
		}
		return out
	case duckdb.OrderedMap:
		out := make(map[string]any, t.Len())
		keys, values := t.Keys(), t.Values()
		for i := range keys {
			out[fmt.Sprint(keys[i])] = jsonValue(values[i])
		}
		return out
	case duckdb.Union:
		return jsonValue(t.Value)
	case duckdb.Decimal:
		return json.Number(t.String())
	case *big.Int:
		return json.Number(t.String())
	case uint64:
		return json.Number(fmt.Sprint(t))
	}
	return v
}

// decodeParams converts bind parameters to values DuckDB can bind. oids are
// the parameter types Igloo described to the client, and conn the session's
// connection, which reads the text pgx cannot (see readParam).
func decodeParams(ctx context.Context, conn *duckdb.Conn, params []wire.Parameter, oids []uint32) ([]driver.NamedValue, error) {
	args := make([]driver.NamedValue, len(params))
	for i, p := range params {
		args[i].Ordinal = i + 1
		if p.Value() == nil {
			continue // NULL
		}

		oid := uint32(pgtype.TextOID)
		if i < len(oids) {
			oid = oids[i]
		}

		v, err := p.Scan(oid)
		if errors.Is(err, wire.ErrUnknownOid) && p.Format() == wire.TextFormat {
			v, err = string(p.Value()), nil
		}
		if err != nil && p.Format() == wire.TextFormat {
			if read, ok := readParam(ctx, conn, p, oid); ok {
				v, err = read, nil
			}
		}
		if err != nil {
			return nil, fmt.Errorf("parameter $%d: %w", i+1, err)
		}

		if arrayOIDs[oid] != "" {
			// DuckDB binds Go slices as lists, as = ANY($1) needs.
			args[i].Value, err = listValue(v)
		} else {
			args[i].Value, err = duckdbValue(v)
		}
		if err != nil {
			return nil, fmt.Errorf("parameter $%d: %w", i+1, err)
		}
	}
	return args, nil
}

// paramCasts are the types whose text DuckDB reads when pgx cannot, and
// what reads x, a value or an array's element: NULL if DuckDB cannot
// either. A date is read as a timestamp, since DuckDB takes whatever follows
// a date for part of it ('2026-12-28 x'). Times, intervals and numbers are
// only checked: they are bound as text when pgx reads them, too.
var paramCasts = map[uint32]string{
	pgtype.DateOID:             "TRY_CAST(x AS TIMESTAMP)::DATE",
	pgtype.DateArrayOID:        "TRY_CAST(x AS TIMESTAMP)::DATE",
	pgtype.TimestampOID:        "TRY_CAST(x AS TIMESTAMP)",
	pgtype.TimestampArrayOID:   "TRY_CAST(x AS TIMESTAMP)",
	pgtype.TimestamptzOID:      "TRY_CAST(x AS TIMESTAMPTZ)",
	pgtype.TimestamptzArrayOID: "TRY_CAST(x AS TIMESTAMPTZ)",
	pgtype.TimeOID:             "CASE WHEN TRY_CAST(x AS TIME) IS NOT NULL THEN x END",
	pgtype.IntervalOID:         "CASE WHEN TRY_CAST(x AS INTERVAL) IS NOT NULL THEN x END",
	pgtype.NumericOID:          "CASE WHEN TRY_CAST(x AS DOUBLE) IS NOT NULL THEN x END",
	pgtype.TimeArrayOID:        "CASE WHEN TRY_CAST(x AS TIME) IS NOT NULL THEN x END",
	pgtype.IntervalArrayOID:    "CASE WHEN TRY_CAST(x AS INTERVAL) IS NOT NULL THEN x END",
	pgtype.NumericArrayOID:     "CASE WHEN TRY_CAST(x AS DOUBLE) IS NOT NULL THEN x END",
}

// readParam reads a text parameter that pgx refused. pgx is a client's
// library: of a date, time, interval or number it reads only the form a
// server prints, where PostgreSQL takes many from a client, such as
// 2026-12-28T21:15:33Z, a date alone for a timestamp or '5 minutes'. DuckDB
// reads them as it reads the same text in a literal, a timestamptz without
// an offset in the session's time zone. What it cannot read raises no error
// in DuckDB, which would end a transaction the client can still take back
// to a savepoint.
func readParam(ctx context.Context, conn *duckdb.Conn, p wire.Parameter, oid uint32) (any, bool) {
	array, isJSON := arrayOIDs[oid] != "", false
	items := []any{strings.TrimSpace(string(p.Value()))}
	if array {
		v, err := p.Scan(pgtype.TextArrayOID)
		if isJSON = err != nil; isJSON {
			v = jsonList(p)
		}
		var ok bool
		if items, ok = v.([]any); !ok {
			return nil, false
		}
	}
	cast, ok := paramCasts[oid]
	if !ok {
		return items, isJSON // the driver has DuckDB cast a list's elements
	}
	rows, err := conn.QueryContext(ctx, "SELECT ["+cast+" FOR x IN $1::VARCHAR[]]", []driver.NamedValue{{Ordinal: 1, Value: items}})
	if err != nil {
		return nil, false
	}
	defer rows.Close() //nolint:errcheck
	dest := make([]driver.Value, 1)
	if err := rows.Next(dest); err != nil {
		return nil, false
	}
	read, ok := dest[0].([]any)
	if !ok || len(read) != len(items) {
		return nil, false
	}
	for i := range read {
		if read[i] == nil && items[i] != nil {
			return nil, false
		}
	}
	if array {
		return read, true
	}
	return read[0], true
}

// jsonList reads a list sent as JSON, ["a","b"], rather than in PostgreSQL's
// form, {a,b}. Until 1.0.0-rc.28 Igloo described a parameter such as
// $1::TEXT[] as JSON, so there are clients that send it. The elements are
// text, for DuckDB to cast to the list's type. It returns nil if p is no list.
func jsonList(p wire.Parameter) any {
	v, err := p.Scan(pgtype.JSONOID)
	items, ok := v.([]any)
	if err != nil || !ok {
		return nil
	}
	for i, item := range items {
		switch item := item.(type) {
		case nil, string:
		case json.Number:
			items[i] = string(item)
		case bool:
			items[i] = strconv.FormatBool(item)
		default:
			if items[i], err = duckdbJSON(item); err != nil {
				return nil
			}
		}
	}
	return items
}

// duckdbJSON is v as JSON, with the characters json.Marshal escapes for HTML
// as they are: DuckDB reads a struct or a nested list from this text, and
// took the escape \u003c for the letters u003c.
func duckdbJSON(v any) (string, error) {
	var b strings.Builder
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	err := e.Encode(v)
	return strings.TrimSuffix(b.String(), "\n"), err
}

// arrayOIDs maps the PostgreSQL array types Igloo binds as DuckDB lists to
// those lists' DuckDB types.
var arrayOIDs = map[uint32]string{
	pgtype.BoolArrayOID: "BOOLEAN[]", pgtype.Int2ArrayOID: "SMALLINT[]", pgtype.Int4ArrayOID: "INTEGER[]",
	pgtype.Int8ArrayOID: "BIGINT[]", pgtype.Float4ArrayOID: "FLOAT[]", pgtype.Float8ArrayOID: "DOUBLE[]",
	pgtype.TextArrayOID: "VARCHAR[]", pgtype.VarcharArrayOID: "VARCHAR[]", pgtype.BPCharArrayOID: "VARCHAR[]",
	pgtype.NumericArrayOID: "DOUBLE[]", pgtype.DateArrayOID: "DATE[]", pgtype.TimestampArrayOID: "TIMESTAMP[]",
	pgtype.TimestamptzArrayOID: "TIMESTAMPTZ[]", pgtype.UUIDArrayOID: "UUID[]", pgtype.TimeArrayOID: "TIME[]",
	pgtype.IntervalArrayOID: "INTERVAL[]", pgtype.ByteaArrayOID: "BLOB[]",
}

// arrayOf maps the PostgreSQL types with an array type in arrayOIDs to it.
var arrayOf = func() map[uint32]uint32 {
	types, of := pgtype.NewMap(), map[uint32]uint32{}
	for array := range arrayOIDs {
		t, _ := types.TypeForOID(array)
		of[t.Codec.(*pgtype.ArrayCodec).ElementType.OID] = array
	}
	return of
}()

// placeholder matches a $n parameter in SQL code.
var placeholder = regexp.MustCompile(`\$(\d+)\b`)

// anyPlaceholder matches a parameter that is the whole operand of ANY or ALL.
var anyPlaceholder = regexp.MustCompile(`(?i)\b(?:ANY|ALL)\s*\(\s*\$(\d+)\s*\)`)

// castPlaceholder matches a parameter the query casts, up to the type.
var castPlaceholder = regexp.MustCompile(`(?i)\$\d+\s*::|CAST\s*\(\s*\$\d+\s+AS\b`)

// typeArrayParams casts list parameters to DuckDB list types, because
// DuckDB cannot infer them, as in = ANY($1), and then cannot describe the
// statement's result. A parameter is a list if the client declared an array
// type, or, like PostgreSQL infers, if it is the operand of ANY or ALL;
// those get text[]. It returns the query and the parameter types, the
// client's plus the inferred ones. A numeric[] the query itself casts keeps
// that cast alone: DOUBLE[] on the way to BIGINT[] rounds an integer past
// 2^53.
func typeArrayParams(query string, clientOIDs []uint32) (string, []uint32) {
	oids := append([]uint32(nil), clientOIDs...)
	declared := func(n int) uint32 {
		if n <= len(oids) {
			return oids[n-1]
		}
		return 0
	}
	for _, m := range anyPlaceholder.FindAllStringSubmatch(sqllex.CodeOnly(query), -1) {
		n, err := strconv.Atoi(m[1])
		if err != nil || n < 1 || declared(n) != 0 {
			continue
		}
		for len(oids) < n {
			oids = append(oids, 0)
		}
		oids[n-1] = pgtype.TextArrayOID
	}

	typed := false
	for _, oid := range oids {
		typed = typed || arrayOIDs[oid] != ""
	}
	if !typed {
		return query, clientOIDs
	}
	cast := func(code string) string {
		return placeholder.ReplaceAllStringFunc(code, func(m string) string {
			n, err := strconv.Atoi(m[1:])
			if err != nil || n < 1 || arrayOIDs[declared(n)] == "" {
				return m
			}
			return "(" + m + "::" + arrayOIDs[declared(n)] + ")"
		})
	}
	return sqllex.MapCode(query, func(code string) string {
		var out strings.Builder
		done := 0
		for _, at := range castPlaceholder.FindAllStringIndex(code, -1) {
			m := placeholder.FindString(code[at[0]:at[1]])
			if n, err := strconv.Atoi(m[1:]); err == nil && declared(n) == pgtype.NumericArrayOID {
				out.WriteString(cast(code[done:at[0]]) + code[at[0]:at[1]])
				done = at[1]
			}
		}
		return out.String() + cast(code[done:])
	}), oids
}

// listValue converts a decoded array into a slice of values DuckDB can bind.
func listValue(v any) (any, error) {
	items, ok := v.([]any)
	if !ok {
		return duckdbValue(v)
	}
	out := make([]any, len(items))
	for i, item := range items {
		if item == nil {
			continue
		}
		var err error
		if out[i], err = duckdbValue(item); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// duckdbValue converts a decoded pgx value into one DuckDB can bind. Most
// pgtype values implement driver.Valuer and reduce to text DuckDB casts.
func duckdbValue(v any) (any, error) {
	switch t := v.(type) {
	case [16]byte:
		return duckdb.UUID(t), nil
	case pgtype.InfinityModifier:
		return t.String(), nil // no time.Time is infinite
	case json.Number:
		return t.Float64()
	case map[string]any, []any:
		return duckdbJSON(t)
	case driver.Valuer:
		return t.Value()
	}
	return v, nil
}
