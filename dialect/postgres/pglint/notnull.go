package pglint

import (
	"cmp"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/lintext"
	"ptah.run/internal/lintkit"
	"ptah.run/internal/lintscan"
)

// pgWireFamily is the set of engines the SET NOT NULL spelling was measured
// on: PostgreSQL and the two built-in engines that speak its wire protocol.
// locking/set-not-null names each of them deliberately, one measurement per engine, where
// every other PG rule names postgres alone.
var pgWireFamily = []string{"postgres", "cockroachdb", "yugabytedb"}

// setNotNullConsequence says what each engine does with SET NOT NULL, as
// measured; the PostgreSQL sentence also answers a run with no dialect. The
// measurements are recorded beside data-dependent/set-not-null in migration lint, the rule that
// reports the same hazard where the spelling restates the whole column.
func setNotNullConsequence(dialect string) string {
	switch dialect {
	case "cockroachdb":
		return "SET NOT NULL validates every existing row in a schema-change job, and a row holding NULL fails it " +
			"(validation of column NOT NULL failed on row, SQLSTATE 23502); backfill first so the validation meets no NULL"
	case "yugabytedb":
		return "SET NOT NULL checks every existing row, and a row holding NULL aborts it (column contains null values); " +
			"backfill first so the check meets no NULL"
	default:
		return "SET NOT NULL scans the whole table under an ACCESS EXCLUSIVE lock to check existing rows, and a row holding NULL aborts it " +
			"(column contains null values); backfill first, then add CHECK (col IS NOT NULL) NOT VALID, validate it under a weaker lock, " +
			"and SET NOT NULL afterwards, which then scans nothing"
	}
}

// setNotNullRule reports the columns the server still needs to check.
// Catalog order keeps one warning per column in Atlas output.
func setNotNullRule() lintkit.Rule {
	return lintkit.Rule{
		Rule: lintext.Rule{
			Name:     "locking/set-not-null",
			Title:    "not-null validation scans existing rows",
			Severity: lintext.Warning,
			Targets:  pgWireFamily,
			Input:    lintext.InputBaselineRefinement,
		},
		BaselineSubjects: func(file *lintkit.File) []int {
			if file.Target.Name != "postgres" && file.Compatibility != atlasCompatibility {
				return nil
			}
			var statements []int
			for index := range file.Statements {
				stmt := &file.Statements[index]
				if lintkit.IsAlterTable(stmt.Words) && lintkit.ScanSetNotNull(stmt.Words) {
					statements = append(statements, index)
				}
			}
			return statements
		},
		File: func(file *lintkit.File) []lintext.Violation {
			var findings []lintext.Violation
			for index := range file.Statements {
				stmt := &file.Statements[index]
				if !lintkit.IsAlterTable(stmt.Words) || !lintkit.ScanSetNotNull(stmt.Words) {
					continue
				}
				table := lintkit.AlterTableReference(stmt.Words, stmt.SourceWords)
				var subjects []lintext.Subject
				columns := lintkit.SetNotNullColumns(stmt.Words, stmt.SourceWords)
				for _, column := range catalogOrder(file, table.Normalized, columns) {
					if !file.StrictAtlas && provenNotNull(file, index, table.Normalized, column) {
						continue
					}
					subjects = append(subjects, lintext.Subject{Kind: lintext.SubjectColumn, Name: column, Parent: table.Name})
				}
				if len(columns) > 0 && len(subjects) == 0 {
					continue
				}
				findings = append(findings, lintext.Violation{
					Statement: index, Message: setNotNullConsequence(file.Target.Name), Subjects: subjects,
				})
			}
			return findings
		},
	}
}

// catalogOrder is columns, names of table's columns as a statement writes
// them, in the order the table holds them in the state the file's version
// starts from. A column that state does not hold, such as one an earlier
// statement of the version adds, follows the ones it holds, in the order the
// statement writes them, and a state that does not hold the table leaves the
// order as written.
//
// The order is the one the community Atlas binary reports the columns in,
// one warning each. Measured on v1.4.1 against PostgreSQL 17: on `t (id, c,
// d)`, `ALTER TABLE t ALTER COLUMN d SET NOT NULL, ALTER id SET NOT NULL,
// ALTER c SET NOT NULL` warns for id, c and d in that order, and on `t (mid,
// zeta, alpha)` the same statement shape warns for mid, zeta and alpha.
func catalogOrder(file *lintkit.File, table string, columns []string) []string {
	held := file.Baseline.TableColumns(table)
	if len(held) == 0 || len(columns) < 2 {
		return columns
	}
	position := make(map[string]int, len(held))
	for i, column := range held {
		position[lintkit.NormalizeIdent(column.Name)] = i
	}
	ordered := slices.Clone(columns)
	slices.SortStableFunc(ordered, func(a, b string) int {
		left, leftHeld := position[lintkit.NormalizeIdent(a)]
		right, rightHeld := position[lintkit.NormalizeIdent(b)]
		switch {
		case leftHeld && rightHeld:
			return cmp.Compare(left, right)
		case leftHeld != rightHeld:
			return map[bool]int{true: -1, false: 1}[leftHeld]
		default:
			return 0
		}
	})
	return ordered
}

// provenNotNull follows constraints up to the start of this statement. Only
// a simple IS NOT NULL proves the column safe. A disjunction may admit NULL.
func provenNotNull(file *lintkit.File, index int, table, column string) bool {
	if file.Target.Name != "postgres" {
		return false
	}
	major, _, _ := strings.Cut(file.Target.Version, ".")
	version, err := strconv.Atoi(major)
	canSkip := file.Target.Version == "" || err == nil && version >= 12
	checks := make(map[string]bool)
	for _, check := range file.Baseline.TableConstraints(table) {
		if check.Kind == lintext.BaselineCheck && provesColumn(lintscan.Words(check.Check, lintscan.ForDialect("postgres")), column) {
			checks[check.Name] = !check.NotValid
		}
	}
	set := false
	for i := range file.Statements[:index] {
		stmt := &file.Statements[i]
		w := stmt.Words
		if !lintkit.IsAlterTable(w) || lintkit.AlterTableReference(w, stmt.SourceWords).Normalized != table {
			continue
		}
		for _, at := range lintkit.ClauseStarts(w) {
			clause := w[at:lintkit.ClauseEnd(w, at)]
			set = updateNotNullProof(checks, set, clause, column)
		}
	}
	for _, valid := range checks {
		if valid && canSkip {
			return true
		}
	}
	return set
}

func updateNotNullProof(checks map[string]bool, set bool, clause []string, column string) bool {
	switch {
	case lintkit.HasWordPrefix(clause, "ADD", "CONSTRAINT") && len(clause) > 4 && clause[3] == "CHECK":
		body := clause[4:]
		valid := len(body) < 2 || !lintkit.HasWordPrefix(body[len(body)-2:], "NOT", "VALID")
		if !valid {
			body = body[:len(body)-2]
		}
		if provesColumn(body, column) {
			checks[pgIdentifier(clause[2])] = valid
		}
	case lintkit.HasWordPrefix(clause, "VALIDATE", "CONSTRAINT") && len(clause) > 2:
		name := pgIdentifier(clause[2])
		if _, exists := checks[name]; exists {
			checks[name] = true
		}
	case lintkit.HasWordPrefix(clause, "DROP", "CONSTRAINT"):
		if at := lintkit.SkipIfExists(clause, 2); at < len(clause) {
			delete(checks, pgIdentifier(clause[at]))
		}
	case lintkit.HasWordPrefix(clause, "ALTER"):
		at := 1
		if lintkit.HasWordPrefix(clause[1:], "COLUMN") {
			at++
		}
		if at < len(clause) && pgIdentifier(clause[at]) == pgIdentifier(column) {
			if lintkit.HasWordPrefix(clause[at+1:], "SET", "NOT", "NULL") {
				return true
			}
			if lintkit.HasWordPrefix(clause[at+1:], "DROP", "NOT", "NULL") {
				return false
			}
		}
	}
	return set
}

func pgIdentifier(name string) string {
	if strings.HasPrefix(name, "\"") {
		return strings.ReplaceAll(strings.Trim(name, "\""), "\"\"", "\"")
	}
	return strings.ToLower(name)
}

func provesColumn(w []string, column string) bool {
	if lintkit.HasWordPrefix(w, "CHECK") {
		w = w[1:]
	}
	for len(w) >= 2 && w[0] == "(" && w[len(w)-1] == ")" {
		w = w[1 : len(w)-1]
	}
	return len(w) == 4 && pgIdentifier(w[0]) == pgIdentifier(column) && lintkit.HasWordPrefix(w[1:], "IS", "NOT", "NULL")
}
