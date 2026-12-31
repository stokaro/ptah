package mysqllint

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/lintext"
	"ptah.run/internal/lintkit"
	"ptah.run/internal/lintkit/mytype"
)

// The MySQL cost rules fire where a copy is established, and stay quiet where
// the server applies the change in place. Quiet is correct, but from the
// report it reads the same as "the rule did not look", and data-dependent/alter-column-type and locking/blocking-alter-table
// still describe the statement as one that may truncate values or rebuild the
// table. rewrite/in-place-column-change in this file is the other half of the measurement for the
// MySQL family: an info-severity finding that says the clause was judged and
// applied in place, and how, for a statement whose every clause the
// comparison could judge (stokaro/ptah#2956). The PostgreSQL owner reports
// the same for PostgreSQL as rewrite/in-place-column-change.
//
// The type half is the measurement in mysqlcost.go. The attribute half was
// measured on MySQL 8.4.11 and MariaDB 11.8.9 by asking for ALGORITHM=INSTANT
// and then INPLACE with LOCK=NONE, on a latin1 VARCHAR(10) column of a table
// with a row:
//
//	MODIFY / CHANGE clause                    MySQL              MariaDB
//	VARCHAR(10) -> VARCHAR(20)                INPLACE, LOCK=NONE  INSTANT
//	utf8mb3 -> utf8mb4, collation change,
//	  no key on the column                    INPLACE, LOCK=NONE  INSTANT
//	  under a key, and in a CONVERT TO        as mysqlcost.go states
//	NOT NULL added, NOT NULL dropped          INPLACE, LOCK=NONE  INPLACE, LOCK=NONE
//	FIRST or AFTER that moves a column        INPLACE, LOCK=NONE  unmeasured
//	DEFAULT, COMMENT, INVISIBLE,
//	  CHANGE that renames                     INSTANT             INSTANT
//	AUTO_INCREMENT added                      copy                copy
//	CONVERT TO with no character column       INPLACE, LOCK=NONE  INSTANT
//
// The attributes were measured again on MySQL 8.4 and 26.10 and on MariaDB 10.11
// and 12.3 for each column type of the two engines, and over the tables that
// mysqlcost.go lists. NOT NULL and a moved column rebuild the table, so they are
// claimed for a table that rebuilds online. The exceptions, which are not judged:
//
//	NOT NULL added to a TIMESTAMP             INPLACE, LOCK=NONE  copy
//	NOT NULL dropped from a column of the
//	  only UNIQUE key of a table without a
//	  primary key                             copy                copy
//
// MySQL renames a column that a foreign key references INPLACE with LOCK=NONE, not
// INSTANT. Such a column has a key, so the finding names both for a column with one.
//
// An INPLACE change of nullability rebuilds the table in place, online, and
// the finding says so rather than folding it into "in place"; a NOT NULL
// added on a nullable column still fails on a NULL row, which data-dependent/set-not-null reports
// beside this. A clause that carries anything outside the measured set --
// AUTO_INCREMENT, a generated expression, ON UPDATE, a key -- or a statement
// with a clause of another kind is not judged and gets no finding, so the
// finding never says "in place" of a statement the measurement did not
// cover. The rule reads the schema state the version starts from and stays
// silent without it, named as unmet. That state is the table a statement meets
// only where no earlier statement of the file changed it.

// mysqlInPlaceStatements lists the statements rewrite/in-place-column-change judges: every MODIFY
// or CHANGE with a type, and every CONVERT TO CHARACTER SET.
func mysqlInPlaceStatements(file *lintkit.File) []int {
	indexes := append(columnChangeStatements(file), charsetConversionStatements(file)...)
	slices.Sort(indexes)
	return slices.Compact(indexes)
}

func mysqlInPlaceRule() lintkit.Rule {
	return lintkit.Rule{
		Rule: lintext.Rule{
			Name:     "rewrite/in-place-column-change",
			Title:    "column change applied in place",
			Severity: lintext.Info,
			Targets:  family(),
			Subsumes: []string{"data-dependent/alter-column-type", "locking/blocking-alter-table"},
			Input:    lintext.InputBaselineSchema,
		},
		BaselineSubjects: mysqlInPlaceStatements,
		File: func(file *lintkit.File) []lintext.Violation {
			if !file.IsUp {
				return nil
			}
			indexes := mysqlInPlaceStatements(file)
			if len(indexes) == 0 {
				return nil
			}
			changes := make(map[int][]resolvedColumnChange)
			for _, change := range resolveColumnChanges(file) {
				index := change.site.Statement
				changes[index] = append(changes[index], change)
			}
			conversions := make(map[int]resolvedCharsetConversion)
			for _, conversion := range resolveCharsetConversions(file) {
				conversions[conversion.site.statement] = conversion
			}
			var findings []lintext.Violation
			for _, index := range indexes {
				message, ok := mysqlInPlaceMessage(file, index, changes[index], conversions)
				if !ok {
					continue
				}
				findings = append(findings, lintext.Violation{Statement: index, Message: message})
			}
			return findings
		},
	}
}

// alteredBefore reports a statement of the file before index that can leave the
// table other than the baseline has it: any that names the table, but for one that
// changes rows and for an ALTER TABLE that only restates other columns than those
// given. With no columns given, no ALTER TABLE is exempt.
func alteredBefore(file *lintkit.File, index int, table lintkit.TableReference, columns []string) bool {
	name := table.Normalized[strings.LastIndex(table.Normalized, ".")+1:]
	restated := make(map[int]int)
	for _, site := range mytype.ChangeSites(file.Statements[:index]) {
		if len(columns) > 0 && !slices.Contains(columns, lintkit.NormalizeIdent(site.OldName)) &&
			!slices.Contains(columns, lintkit.NormalizeIdent(site.NewName)) {
			restated[site.Statement]++
		}
	}
	for i := range file.Statements[:index] {
		w := file.Statements[i].Words
		if len(w) == 0 || slices.Contains([]string{"SELECT", "INSERT", "UPDATE", "DELETE", "REPLACE"}, w[0]) {
			continue
		}
		if clauses := lintkit.ClauseStarts(w); len(clauses) > 0 && restated[i] == len(clauses) {
			continue
		}
		if slices.ContainsFunc(w, func(word string) bool { return lintkit.IdentLike(word) && lintkit.NormalizeIdent(word) == name }) {
			return true
		}
	}
	return false
}

// mysqlInPlaceMessage judges one ALTER TABLE statement as a whole. Every
// clause must be a MODIFY or CHANGE whose type change is in place or absent
// and whose attributes are all in the measured set, or the statement must
// be one CONVERT TO CHARACTER SET whose every column converts in place.
func mysqlInPlaceMessage(file *lintkit.File, index int, changes []resolvedColumnChange, conversions map[int]resolvedCharsetConversion) (string, bool) {
	stmt := &file.Statements[index]
	w := stmt.Words
	clauses := lintkit.ClauseStarts(w)
	var columns []string
	for _, change := range changes {
		columns = append(columns, lintkit.NormalizeIdent(change.site.OldName))
	}
	if alteredBefore(file, index, lintkit.AlterTableReference(w, stmt.SourceWords), columns) {
		return "", false
	}
	if conversion, ok := conversions[index]; ok && len(clauses) == 1 {
		return mysqlInPlaceConversion(conversion)
	}
	var sentences []string
	for _, change := range changes {
		sentence, ok := mysqlInPlaceClause(file, change)
		if !ok {
			return "", false
		}
		sentences = append(sentences, sentence)
	}
	if len(sentences) == 0 || len(sentences) != len(clauses) {
		return "", false
	}
	return strings.Join(sentences, ". ") + ". Nothing in the statement copies the table or blocks writes", true
}

// mysqlInPlaceConversion judges a CONVERT TO CHARACTER SET: every character
// column must convert in place with writes allowed, or the table must hold none.
func mysqlInPlaceConversion(conversion resolvedCharsetConversion) (string, bool) {
	var reasons []string
	algorithm := onlineUsual
	for _, column := range conversion.columns {
		if column.transition.outcome != typeInPlace {
			return "", false
		}
		reasons = append(reasons, column.name+" ("+column.transition.why+")")
		algorithm = max(algorithm, column.transition.algorithm)
	}
	head := conversion.site.spelled() + " on " + conversion.site.table.Name + " "
	if len(reasons) == 0 {
		// A key over an expression can hold text where no column does.
		if !conversion.table.innodb || conversion.table.computed {
			return "", false
		}
		return head + "re-encodes no column, so nothing is copied and writes are allowed (" + onlineUsual.String() + ")", true
	}
	return head + fmt.Sprintf("converts %d column%s in place, with writes allowed (%s): %s",
		len(reasons), lintkit.Plural(len(reasons)), algorithm, strings.Join(reasons, "; ")), true
}

// mysqlAttributes is what a MODIFY or CHANGE clause says after the type,
// limited to the attributes the measurement covers.
type mysqlAttributes struct {
	notNull  bool
	position bool
	// instant names the attributes InnoDB changes as metadata: DEFAULT,
	// COMMENT and visibility.
	instant []string
	unknown bool
}

// parseMySQLAttributes reads the words after the type up to the clause end.
// A DEFAULT value is one word or one parenthesized expression.
func parseMySQLAttributes(w []string, from, end int) mysqlAttributes {
	var attrs mysqlAttributes
	for k := from; k < end; k++ {
		switch w[k] {
		case "NOT":
			if k+1 < end && w[k+1] == "NULL" {
				attrs.notNull = true
				k++
				continue
			}
			attrs.unknown = true
		case "NULL":
		case "DEFAULT":
			attrs.instant = append(attrs.instant, "DEFAULT")
			k = skipDefaultValue(w, k+1, end) - 1
		case "COMMENT":
			attrs.instant = append(attrs.instant, "COMMENT")
			k++
		case "AFTER":
			attrs.position = true
			k++
		case "FIRST":
			attrs.position = true
		case "INVISIBLE", "VISIBLE":
			attrs.instant = append(attrs.instant, "visibility")
		default:
			attrs.unknown = true
		}
	}
	return attrs
}

// measured reports a clause whose attributes the server changes as the finding says,
// for the column and the table it changes.
func (a mysqlAttributes) measured(change resolvedColumnChange, column lintext.BaselineColumn) bool {
	keys, table := change.change.keys, change.change.table
	added, dropped := a.notNull && !column.NotNull, !a.notNull && column.NotNull
	switch {
	case !table.innodb,
		(dropped || a.position) && !table.rebuildsOnline(),
		added && !takesNotNullOnline(change.updated, table),
		dropped && (keys.clustered || keys.clusteredPrefix || keys.unsure):
		return false
	default:
		return true
	}
}

// takesNotNullOnline reports a column both servers make NOT NULL in place with
// writes allowed. MariaDB copies the table for a TIMESTAMP.
func takesNotNullOnline(updated mytype.Type, table tableShape) bool {
	return table.rebuildsOnline() && updated.Base != "timestamp"
}

// notNullOnline is [takesNotNullOnline] for a MODIFY or CHANGE, and false where an
// earlier statement of the file can have changed the table.
func notNullOnline(file *lintkit.File, site mytype.ChangeSite) bool {
	column := lintkit.NormalizeIdent(site.OldName)
	updated, _, ok := mytype.ParseAt(file.Statements[site.Statement].Words, site.TypeStart, "")
	return ok && !alteredBefore(file, site.Statement, site.Table, []string{column}) &&
		takesNotNullOnline(updated, tableShapeOf(file.Baseline, site.Table.Normalized))
}

// typeStaysInPlace reports a MODIFY or CHANGE that keeps the type of the column
// or changes it in place. A type the baseline or the clause does not settle is
// none of the two.
func typeStaysInPlace(file *lintkit.File, site mytype.ChangeSite) bool {
	return slices.ContainsFunc(resolveColumnChanges(file), func(change resolvedColumnChange) bool {
		return change.site.Statement == site.Statement && change.site.TypeStart == site.TypeStart &&
			(change.transition.outcome == typeInPlace || change.transition.outcome == typeUnchanged)
	})
}

// skipDefaultValue returns the index after a DEFAULT value: a parenthesized
// expression, or one word.
func skipDefaultValue(w []string, k, end int) int {
	if k >= end {
		return end
	}
	if w[k] != "(" {
		return k + 1
	}
	depth := 0
	for ; k < end; k++ {
		switch w[k] {
		case "(":
			depth++
		case ")":
			depth--
			if depth == 0 {
				return k + 1
			}
		}
	}
	return end
}

// mysqlInPlaceClause judges one MODIFY or CHANGE clause: the type change,
// the nullability, and the instant attributes, each with the measured
// algorithm, or nothing when any part is outside the measurement.
func mysqlInPlaceClause(file *lintkit.File, change resolvedColumnChange) (string, bool) {
	if change.transition.outcome != typeInPlace && change.transition.outcome != typeUnchanged {
		return "", false
	}
	stmt := &file.Statements[change.site.Statement]
	w := stmt.Words
	_, after, ok := mytype.ParseAt(w, change.site.TypeStart, "")
	if !ok {
		return "", false
	}
	attrs := parseMySQLAttributes(w, after, lintkit.ClauseEndFrom(w, change.site.TypeStart))
	if attrs.unknown {
		return "", false
	}
	column, ok := file.Baseline.Column(change.site.Table.Normalized, lintkit.NormalizeIdent(change.site.OldName))
	// MODIFY and CHANGE restate the whole column. An omitted attribute
	// can require a copy even if the type and nullability stay the same.
	if !ok || column.AutoIncrement || column.Generated || !attrs.measured(change, column) {
		return "", false
	}
	var parts []string
	if attrs.position {
		parts = append(parts, "sets the column position, which can rebuild the table in place with writes allowed (INPLACE, LOCK=NONE)")
	}
	if change.transition.outcome == typeInPlace {
		parts = append(parts, fmt.Sprintf("%s, in place with writes allowed (%s)", change.transition.why, change.transition.algorithm))
	}
	switch {
	case attrs.notNull && !column.NotNull:
		parts = append(parts, "sets NOT NULL, which rebuilds the table in place with writes allowed (INPLACE, LOCK=NONE) and fails on a NULL row")
	case !attrs.notNull && column.NotNull:
		parts = append(parts, "drops NOT NULL, which rebuilds the table in place with writes allowed (INPLACE, LOCK=NONE)")
	}
	algorithm := "ALGORITHM=INSTANT"
	if change.site.OldName != change.site.NewName {
		attrs.instant = append([]string{"name"}, attrs.instant...)
		if change.change.keys.covered {
			algorithm += ", or INPLACE with LOCK=NONE on MySQL where a foreign key references the column"
		}
	}
	if len(attrs.instant) > 0 {
		parts = append(parts, "changes the "+strings.Join(slices.Compact(attrs.instant), ", ")+" as metadata ("+algorithm+")")
	}
	if len(parts) == 0 {
		return "", false
	}
	return fmt.Sprintf("%s %s.%s %s", change.clause(), change.site.Table.Name, change.site.NewName, strings.Join(parts, "; ")), true
}
