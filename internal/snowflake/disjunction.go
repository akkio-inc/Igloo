package snowflake

import (
	"slices"
	"strings"
)

// disjunction describes literal alternatives that one predicate can test in
// a single pass over a column or tuple of columns. Its kind includes any
// difference in how the predicate treats NULL.
type disjunction struct {
	kind, target string
	values       []string
	build        func([]string) *node
}

func markDisjunction(n *node, target []*node, kind string, values []string, build func([]string) *node) *node {
	// Combining calls evaluates the target only once. Arbitrary expressions
	// can contain volatile functions or subqueries.
	var key strings.Builder
	columns := [][]*node{target}
	if len(target) == 1 && target[0].isGroup('(') {
		// SEARCH((a), ...) coalesces NULL to empty text; SEARCH(a, ...) does not.
		key.WriteByte('(')
		columns = splitArgs(target[0].kids)
	}
	for i, col := range columns {
		if !isColumnRef(col) {
			return n
		}
		if i > 0 {
			key.WriteByte(',')
		}
		for _, part := range col {
			if part.kind == kWord {
				// DuckDB folds ASCII letters in identifiers.
				for _, b := range []byte(part.tok.text) {
					if b >= 'a' && b <= 'z' {
						b -= 'a' - 'A'
					}
					key.WriteByte(b)
				}
			} else if part.significant() {
				part.write(&key)
			}
		}
	}
	n.disjunction = &disjunction{kind: kind, target: key.String(), values: values, build: build}
	return n
}

func disjunct(n *node) *disjunction {
	for n.isGroup('(') {
		kids := trim(n.kids)
		if len(kids) != 1 {
			return nil
		}
		n = kids[0]
	}
	return n.disjunction
}

// combineDisjunction replaces adjacent, complete OR operands. An AND,
// comparison, cast or prefix NOT on either side belongs to that operand.
// Groups are already translated, so parentheses around a whole disjunction
// can participate in another one.
func combineDisjunction(nodes []*node, or int) ([]*node, int) {
	start := prevSig(nodes, or)
	if start < 0 {
		return nodes, or
	}
	left := disjunct(nodes[start])
	if left == nil || !startsDisjunct(nodes, prevSig(nodes, start)) {
		return nodes, or
	}
	end := start
	values := slices.Clip(left.values)
	for op := or; op >= 0 && nodes[op].isWord("OR"); {
		i := nextSig(nodes, op)
		if i < 0 {
			break
		}
		right := disjunct(nodes[i])
		op = nextSig(nodes, i)
		if right == nil || right.kind != left.kind || right.target != left.target || !endsDisjunct(nodes, op) {
			break
		}
		values = append(values, right.values...)
		end = i
	}
	if end == start {
		return nodes, or
	}
	out := left.build(values)
	out.pos, out.end = nodes[start].pos, nodes[end].end
	out.disjunction = &disjunction{kind: left.kind, target: left.target, values: values, build: left.build}
	return replace(nodes, start, end+1, out), start
}

func startsDisjunct(nodes []*node, before int) bool {
	if before < 0 || nodes[before].isOp(",") {
		return true
	}
	switch nodes[before].word() {
	case "SELECT", "WHERE", "HAVING", "QUALIFY", "ON", "CASE", "WHEN", "THEN", "ELSE", "BY", "OR":
		return true
	case "DISTINCT", "ALL":
		p := prevSig(nodes, before)
		return p >= 0 && nodes[p].isWord("SELECT")
	}
	// A WHERE moved into a lateral join starts after a generated " ON (".
	return nodes[before].kind == kRaw && strings.HasSuffix(strings.TrimSpace(nodes[before].text), "(")
}

func endsDisjunct(nodes []*node, after int) bool {
	if after < 0 || nodes[after].isOp(",") || nodes[after].isOp(";") {
		return true
	}
	w := nodes[after].word()
	switch w {
	case "OR", "AS", "WHEN", "THEN", "ELSE", "END", "ASC", "DESC", "NULLS":
		return true
	}
	return selectEnd[w] || nodes[after].kind == kRaw && strings.HasPrefix(strings.TrimSpace(nodes[after].text), ")")
}
