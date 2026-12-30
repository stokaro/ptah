package mysqlpartition

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/precedence"
)

var partitionLexing = dialectlexer.Options(platform.MySQL)

// Clause writes p as the text after PARTITION BY: the method, what it
// partitions by, the count of HASH and KEY partitions, and the partition
// definitions. Names are quoted with backticks; an expression and a bound are
// written as they are held. [Parse] reads the result back to p.
func Clause(p mysqlschema.Partitioning) string {
	var b strings.Builder
	if p.Linear {
		b.WriteString("LINEAR ")
	}
	b.WriteString(p.Method)
	switch {
	case p.Expr != "":
		fmt.Fprintf(&b, " (%s)", p.Expr)
	case p.Method == mysqlschema.PartitionKey:
		fmt.Fprintf(&b, " (%s)", quoteList(p.Columns))
	default:
		fmt.Fprintf(&b, " COLUMNS (%s)", quoteList(p.Columns))
	}
	if p.Count > 0 {
		b.WriteString(" PARTITIONS " + strconv.FormatUint(p.Count, 10))
	}
	if len(p.Partitions) > 0 {
		b.WriteString(" (" + Definitions(p, p.Partitions) + ")")
	}
	return b.String()
}

// Definitions writes partitions, which are partitions of p, as a list of
// partition definitions, `PARTITION name VALUES ...` each, separated by
// commas, as ADD PARTITION and REORGANIZE PARTITION ... INTO write them
// inside their parentheses.
func Definitions(p mysqlschema.Partitioning, partitions []mysqlschema.PartitionDefinition) string {
	written := make([]string, 0, len(partitions))
	for _, partition := range partitions {
		definition := "PARTITION " + QuoteName(partition.Name)
		switch {
		case p.Method == mysqlschema.PartitionList:
			definition += " VALUES IN (" + partition.Values + ")"
		case p.Method != mysqlschema.PartitionRange:
		case len(p.Columns) == 0 && strings.EqualFold(strings.TrimSpace(partition.Values), "MAXVALUE"):
			definition += " VALUES LESS THAN MAXVALUE"
		default:
			definition += " VALUES LESS THAN (" + partition.Values + ")"
		}
		if partition.Comment != "" {
			definition += " COMMENT = '" + strings.NewReplacer("\\", "\\\\", "'", "''").Replace(partition.Comment) + "'"
		}
		written = append(written, definition)
	}
	return strings.Join(written, ", ")
}

// QuoteName quotes a name with backticks, doubling a backtick inside it.
func QuoteName(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

func quoteList(names []string) string {
	quoted := make([]string, 0, len(names))
	for _, name := range names {
		quoted = append(quoted, QuoteName(name))
	}
	return strings.Join(quoted, ", ")
}

// Comparable returns p in the form a comparison reads, so a declaration and
// the read of the table created from it compare equal:
//
//   - an expression and a bound lose letter case, backticks and white space
//     outside quoted literals, since the server stores them in its own
//     spelling: `YEAR(created)` reads back as year(`created`);
//   - a bound is compared as [ComparableBound] reads it: a whole number as
//     the server stores it, and a LIST partition's values as a set;
//   - column and partition names lose letter case, as the server matches
//     them;
//   - HASH and KEY partitions named p0 to pn-1 become a count of n, the names
//     the server gives PARTITIONS n, and HASH or KEY with neither a count nor
//     definitions holds the one partition the server creates;
//   - LIST partitions are ordered by name, since a LIST partition's place
//     decides nothing and ADD PARTITION appends one at the end.
//
// The result is for comparison only; Clause does not write it.
func Comparable(p mysqlschema.Partitioning) mysqlschema.Partitioning {
	p = p.Copy()
	if grouped, ok := precedence.Canonical(p.Expr, precedence.MySQLOperators, partitionLexing); ok {
		p.Expr = grouped
	} else {
		p.Expr = ComparableText(p.Expr)
	}
	for i, column := range p.Columns {
		p.Columns[i] = strings.ToLower(column)
	}
	for i := range p.Partitions {
		p.Partitions[i].Name = strings.ToLower(p.Partitions[i].Name)
		p.Partitions[i].Values = ComparableBound(p, p.Partitions[i].Values)
	}
	switch p.Method {
	case mysqlschema.PartitionHash, mysqlschema.PartitionKey:
		if defaultNames(p.Partitions) {
			p.Count, p.Partitions = uint64(len(p.Partitions)), nil
		}
		if p.Count == 0 && len(p.Partitions) == 0 {
			p.Count = 1
		}
	case mysqlschema.PartitionList:
		slices.SortFunc(p.Partitions, func(a, b mysqlschema.PartitionDefinition) int { return strings.Compare(a.Name, b.Name) })
	}
	return p
}

// Equivalent reports whether a and b compare equal in their [Comparable]
// forms.
func Equivalent(a, b mysqlschema.Partitioning) bool {
	ca, cb := Comparable(a), Comparable(b)
	return ca.Method == cb.Method && ca.Linear == cb.Linear && ca.Expr == cb.Expr && ca.Count == cb.Count &&
		slices.Equal(ca.Columns, cb.Columns) && slices.Equal(ca.Partitions, cb.Partitions)
}

// SameKey reports whether a and b partition by the same method and key, so
// only their partitions can differ.
func SameKey(a, b mysqlschema.Partitioning) bool {
	ca, cb := Comparable(a), Comparable(b)
	return ca.Method == cb.Method && ca.Linear == cb.Linear && ca.Expr == cb.Expr && slices.Equal(ca.Columns, cb.Columns)
}

// defaultNames reports names p0 to pn-1, in order, for at least one
// partition.
func defaultNames(partitions []mysqlschema.PartitionDefinition) bool {
	for i, partition := range partitions {
		if partition.Comment != "" || partition.Name != "p"+strconv.Itoa(i) {
			return false
		}
	}
	return len(partitions) > 0
}

// ComparableBound returns values, the bound of a partition of p, in the form
// a comparison reads, as [ComparableText] writes each value:
//
//   - an unquoted whole number in the bound of a RANGE or LIST partition, in
//     a COLUMNS form and in each value of a LIST COLUMNS tuple too, loses its
//     leading zeros and a plus sign, and -0 is 0, since the server stores the
//     number it evaluates: VALUES LESS THAN (010) reads back as 10. A quoted
//     literal keeps its bytes;
//   - the values of a LIST partition, a COLUMNS form included, are sorted,
//     since a row matches the partition whatever their order, while the
//     server stores them in the order written.
//
// Clause writes a bound as it is held, never in this form.
func ComparableBound(p mysqlschema.Partitioning, values string) string {
	items := comparableValues(p, values)
	if p.Method == mysqlschema.PartitionList {
		slices.Sort(items)
	}
	return strings.Join(items, ",")
}

// ComparableListValues returns the comparable values of a LIST partition.
// Each tuple in a LIST COLUMNS bound is one value.
func ComparableListValues(p mysqlschema.Partitioning, values string) []string {
	return comparableValues(p, values)
}

func comparableValues(p mysqlschema.Partitioning, values string) []string {
	bounded := p.Method == mysqlschema.PartitionRange || p.Method == mysqlschema.PartitionList
	items := splitTopLevel(values)
	for i, item := range items {
		items[i] = ComparableText(item)
		if bounded {
			items[i] = wholeNumbers(items[i])
		}
	}
	return items
}

// wholeNumbers writes item, one value of a bound in comparable text, with
// each whole number in it as [wholeNumber] writes it. A LIST COLUMNS value is
// a parenthesized tuple, and each value in it is written so.
func wholeNumbers(item string) string {
	inner, open := strings.CutPrefix(item, "(")
	inner, closed := strings.CutSuffix(inner, ")")
	if !open || !closed {
		return wholeNumber(item)
	}
	parts := splitTopLevel(inner)
	for i, part := range parts {
		parts[i] = wholeNumber(part)
	}
	return "(" + strings.Join(parts, ",") + ")"
}

// wholeNumber writes text, a value without white space, as the server stores
// a whole number: without leading zeros or a plus sign, and 0 without a sign.
// Any other value is returned as it is.
func wholeNumber(text string) string {
	sign, digits := "", text
	if rest, found := strings.CutPrefix(digits, "-"); found {
		sign, digits = "-", rest
	} else if rest, found := strings.CutPrefix(digits, "+"); found {
		digits = rest
	}
	if digits == "" || strings.Trim(digits, "0123456789") != "" {
		return text
	}
	digits = strings.TrimLeft(digits, "0")
	if digits == "" {
		return "0"
	}
	return sign + digits
}

// ComparableText folds letter case, backticks and whitespace outside quoted
// literals. It gives each quoted string one spelling without changing its value.
func ComparableText(text string) string {
	var b strings.Builder
	for i := 0; i < len(text); {
		switch c := text[i]; c {
		case '\'', '"':
			end := quotedEnd(text, i)
			literal := text[i:end]
			if decoded, ok := lexer.StringValue(literal, partitionLexing); ok {
				literal = "'" + strings.NewReplacer(`\`, `\\`, "'", "''").Replace(decoded) + "'"
			}
			b.WriteString(literal)
			i = end
		case '`', ' ', '\t', '\n', '\r':
			i++
		default:
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			b.WriteByte(c)
			i++
		}
	}
	return b.String()
}
