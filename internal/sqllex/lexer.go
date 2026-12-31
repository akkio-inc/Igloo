// Package sqllex splits SQL text the way DuckDB's (PostgreSQL's) lexer
// does: into code, string literals, quoted identifiers and comments.
// Authorization, catalog query rewrites and view name rewrites use it to look
// only at SQL code.
package sqllex

import (
	"strings"
	"unicode"
	"unicode/utf16"
)

// Kind says how DuckDB reads a stretch of query text.
type Kind int

const (
	Code    Kind = iota // SQL code
	String              // '...', E'...', U&'...', $tag$...$tag$
	Ident               // "quoted identifier", U&"..."
	Comment             // -- ... and /* ... */ (nested)
)

// Segment is a stretch of query text of one kind.
type Segment struct {
	Text string
	Kind Kind
}

// Segments splits query into SQL code and the parts DuckDB does not read as
// code: string literals, quoted identifiers and comments. Authorization
// looks only at code, so this follows DuckDB's (PostgreSQL's) lexical rules
// closely; where the two could disagree it errs toward treating text as
// code, which makes checks stricter rather than looser.
func Segments(query string) []Segment {
	var out []Segment
	code := 0
	emit := func(end int, kind Kind, next int) {
		if end > code {
			out = append(out, Segment{query[code:end], Code})
		}
		out = append(out, Segment{query[end:next], kind})
		code = next
	}

	continuation := -1
	for i := 0; i < len(query); {
		c := query[i]
		switch {
		case (c == 'U' || c == 'u') && i+2 < len(query) && query[i+1] == '&' && (query[i+2] == '"' || query[i+2] == '\'') && (i == 0 || !IdentByte(query[i-1])):
			q := query[i+2]
			end := CloseQuote(query, i+2, q, false)
			if uend, _, ok := scanUEscape(query, end); ok {
				end = uend
			}
			kind := Ident
			if q == '\'' {
				kind = String
			}
			emit(i, kind, end)
			i = end
		case c == '\'':
			// E'..' allows backslash escapes, but only when the E is a token
			// of its own: in name'..' the quote starts an ordinary string.
			escapes := i == continuation || HasEscapePrefix(query, i)
			end := CloseQuote(query, i, '\'', escapes)
			if escapes {
				continuation = escapeContinuation(query, end)
			}
			emit(i, String, end)
			i = end
		case c == '"':
			end := CloseQuote(query, i, '"', false)
			emit(i, Ident, end)
			i = end
		case c == '-' && strings.HasPrefix(query[i:], "--"):
			end := lineCommentEnd(query, i)
			emit(i, Comment, end)
			i = end
		case c == '/' && strings.HasPrefix(query[i:], "/*"):
			end := CloseComment(query, i)
			emit(i, Comment, end)
			i = end
		case c == '$' && (i == 0 || !IdentByte(query[i-1])):
			tag := dollarTag(query[i:])
			if tag == "" {
				i++
				continue
			}
			end := len(query)
			if n := strings.Index(query[i+len(tag):], tag); n >= 0 {
				end = i + len(tag) + n + len(tag)
			}
			emit(i, String, end)
			i = end
		default:
			i++
		}
	}
	if code < len(query) {
		out = append(out, Segment{query[code:], Code})
	}
	return out
}

// HasEscapePrefix reports whether the quote at pos is preceded by an E
// token. Segments leaves that prefix in the preceding code segment.
func HasEscapePrefix(query string, pos int) bool {
	return pos > 0 && (query[pos-1] == 'E' || query[pos-1] == 'e') && (pos < 2 || !IdentByte(query[pos-2]))
}

func lineCommentEnd(query string, pos int) int {
	if n := strings.IndexAny(query[pos:], "\r\n"); n >= 0 {
		return pos + n
	}
	return len(query)
}

// escapeContinuation returns the opening quote of the next part of an
// escape string, or -1. DuckDB requires a newline between parts and allows
// line comments, but not block comments. Keep each comment its own segment.
func escapeContinuation(query string, pos int) int {
	newline := false
	for pos < len(query) {
		switch c := query[pos]; {
		case c == ' ' || c == '\t' || c == '\f':
			pos++
		case c == '\r' || c == '\n':
			newline = true
			pos++
		case strings.HasPrefix(query[pos:], "--"):
			pos = lineCommentEnd(query, pos)
		case c == '\'' && newline:
			return pos
		default:
			return -1
		}
	}
	return -1
}

// dollarTag returns the opening $tag$ at the start of s, or "". A tag is
// empty or an identifier that does not start with a digit, so $1 is a
// parameter, not a quote.
func dollarTag(s string) string {
	for i := 1; i < len(s); i++ {
		switch c := s[i]; {
		case c == '$':
			return s[:i+1]
		case c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= 0x80:
		case c >= '0' && c <= '9' && i > 1:
		default:
			return ""
		}
	}
	return ""
}

// CloseQuote returns the index just past the quote that closes the literal
// opened at query[start]. A doubled quote stands for itself.
func CloseQuote(query string, start int, q byte, escapes bool) int {
	for i := start + 1; i < len(query); i++ {
		switch {
		case escapes && query[i] == '\\':
			i++
		case query[i] == q:
			if i+1 < len(query) && query[i+1] == q {
				i++
				continue
			}
			return i + 1
		}
	}
	return len(query)
}

// CloseComment returns the index just past the block comment opened at
// query[start], honouring nesting as PostgreSQL's lexer does.
func CloseComment(query string, start int) int {
	depth := 0
	for i := start; i+1 < len(query); i++ {
		switch query[i : i+2] {
		case "/*":
			depth++
			i++
		case "*/":
			depth--
			i++
			if depth == 0 {
				return i + 1
			}
		}
	}
	return len(query)
}

// IdentByte reports whether c can be part of an unquoted identifier.
func IdentByte(c byte) bool {
	return c == '_' || c == '$' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c >= 0x80
}

// MapCode applies fn to the stretches of query that are SQL code, leaving
// string literals, quoted identifiers and comments untouched.
func MapCode(query string, fn func(string) string) string {
	var out strings.Builder
	for _, s := range Segments(query) {
		if s.Kind == Code {
			out.WriteString(fn(s.Text))
		} else {
			out.WriteString(s.Text)
		}
	}
	return out.String()
}

// CodeOnly returns query with every literal, quoted identifier and comment
// replaced by a space.
func CodeOnly(query string) string {
	var out strings.Builder
	for _, s := range Segments(query) {
		if s.Kind == Code {
			out.WriteString(s.Text)
		} else {
			out.WriteByte(' ')
		}
	}
	return out.String()
}

// CodeWords returns the words in query's SQL code, upper-cased, in order.
// Words inside literals, quoted identifiers and comments are not included.
func CodeWords(query string) []string {
	words := strings.FieldsFunc(CodeOnly(query), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_'
	})
	for i := range words {
		words[i] = strings.ToUpper(words[i])
	}
	return words
}

// IsUnicodeQuoted reports whether text is a PostgreSQL Unicode-escaped
// identifier (U&"...") or string (U&'...').
func IsUnicodeQuoted(text string) bool {
	return len(text) >= 3 && (text[0] == 'U' || text[0] == 'u') && text[1] == '&' && (text[2] == '"' || text[2] == '\'')
}

// UnquoteIdent decodes a quoted identifier segment ("..." or U&"..." with
// optional UESCAPE 'c') to its unquoted name, preserving case.
func UnquoteIdent(text string) string {
	if IsUnicodeQuoted(text) && text[2] == '"' {
		return UnquoteUnicode(text)
	}
	if len(text) >= 2 && text[0] == '"' {
		body := text[1:]
		if text[len(text)-1] == '"' {
			body = text[1 : len(text)-1]
		}
		return strings.ReplaceAll(body, `""`, `"`)
	}
	return text
}

// UnquoteUnicode decodes a U&"..." or U&'...' segment (with optional
// UESCAPE 'c') as PostgreSQL does.
func UnquoteUnicode(text string) string {
	if !IsUnicodeQuoted(text) {
		return text
	}
	q := text[2]
	end := CloseQuote(text, 2, q, false)
	body := text[3:]
	if end >= 4 && end <= len(text) && text[end-1] == q {
		body = text[3 : end-1]
	}
	esc := byte('\\')
	if _, e, ok := scanUEscape(text, end); ok {
		esc = e
	}
	qs := string(q)
	body = strings.ReplaceAll(body, qs+qs, qs)
	return decodeUnicode(body, esc)
}

// scanUEscape reads an optional trailing UESCAPE 'c' clause starting at pos,
// skipping SQL whitespace and comments.
func scanUEscape(query string, pos int) (int, byte, bool) {
	skip := func(p int) int {
		for p < len(query) {
			switch {
			case query[p] == ' ' || query[p] == '\t' || query[p] == '\r' || query[p] == '\n' || query[p] == '\f' || query[p] == '\v':
				p++
			case strings.HasPrefix(query[p:], "--"):
				p = lineCommentEnd(query, p)
			case strings.HasPrefix(query[p:], "/*"):
				p = CloseComment(query, p)
			default:
				return p
			}
		}
		return p
	}
	p := skip(pos)
	const kw = "UESCAPE"
	if len(query)-p < len(kw) || !strings.EqualFold(query[p:p+len(kw)], kw) {
		return pos, '\\', false
	}
	if p+len(kw) < len(query) && IdentByte(query[p+len(kw)]) {
		return pos, '\\', false
	}
	p = skip(p + len(kw))
	if p >= len(query) || query[p] != '\'' {
		return pos, '\\', false
	}
	end := CloseQuote(query, p, '\'', false)
	if end <= p+1 || query[end-1] != '\'' {
		return pos, '\\', false
	}
	lit := strings.ReplaceAll(query[p+1:end-1], "''", "'")
	if len(lit) != 1 {
		return pos, '\\', false
	}
	return end, lit[0], true
}

func decodeUnicode(body string, esc byte) string {
	var b strings.Builder
	b.Grow(len(body))
	for i := 0; i < len(body); {
		if body[i] != esc {
			b.WriteByte(body[i])
			i++
			continue
		}
		if i+1 < len(body) && body[i+1] == esc {
			b.WriteByte(esc)
			i += 2
			continue
		}
		if i+8 <= len(body) && body[i+1] == '+' {
			if r, ok := parseHex(body[i+2 : i+8]); ok && r <= unicode.MaxRune && !utf16.IsSurrogate(rune(r)) {
				b.WriteRune(rune(r))
				i += 8
				continue
			}
		}
		if i+5 <= len(body) {
			if r1, ok := parseHex(body[i+1 : i+5]); ok {
				if r1 >= 0xD800 && r1 <= 0xDBFF && i+10 <= len(body) && body[i+5] == esc {
					if r2, ok2 := parseHex(body[i+6 : i+10]); ok2 && r2 >= 0xDC00 && r2 <= 0xDFFF {
						b.WriteRune(utf16.DecodeRune(rune(r1), rune(r2)))
						i += 10
						continue
					}
				}
				b.WriteRune(rune(r1))
				i += 5
				continue
			}
		}
		b.WriteByte(body[i])
		i++
	}
	return b.String()
}

func parseHex(s string) (uint32, bool) {
	var v uint32
	for i := 0; i < len(s); i++ {
		c := s[i]
		var d uint32
		switch {
		case c >= '0' && c <= '9':
			d = uint32(c - '0')
		case c >= 'a' && c <= 'f':
			d = uint32(c-'a') + 10
		case c >= 'A' && c <= 'F':
			d = uint32(c-'A') + 10
		default:
			return 0, false
		}
		v = v<<4 | d
	}
	return v, true
}

// QuotedIdentifiers returns the contents of query's "quoted identifiers"
// (including PostgreSQL Unicode-escaped U&"..." identifiers), lower-cased:
// DuckDB matches names case-insensitively even when quoted.
func QuotedIdentifiers(query string) []string {
	var out []string
	for _, s := range Segments(query) {
		if s.Kind == Ident && len(s.Text) >= 2 {
			out = append(out, strings.ToLower(UnquoteIdent(s.Text)))
		}
	}
	return out
}

// A comment, to show what CI runs for a Go change.
