package lint

import (
	"fmt"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/lintkit"
	"ptah.run/internal/lintkit/mytype"
)

// Making a nullable column NOT NULL is a change whose outcome the rows
// decide: a row holding NULL either aborts the statement or is rewritten to
// something the author never wrote. The SET NOT NULL spelling is reported by
// the PostgreSQL owner's locking/set-not-null from the statement text, on PostgreSQL and on
// the three engines that speak its wire protocol, and SQLite's staged rebuild
// by rewrite/set-not-null. data-dependent/set-not-null
// covers the engines whose spelling restates the whole column -- MySQL and
// MariaDB's MODIFY and CHANGE, SQL Server's ALTER COLUMN, and ClickHouse's
// MODIFY COLUMN, where the nullability is in the type itself -- where the
// text cannot tell a column made NOT NULL from one that was NOT NULL
// already, so the rule reads the column's current nullability from the
// schema state the version starts from. Together the three rules are what
// Atlas MF104 reports, on every dialect the linter analyzes.
//
// Measured on MySQL 8.4.11, MariaDB 11.8.9 and SQL Server 2022 (16.0.4265)
// (stokaro/ptah#2942), and on CockroachDB v25.2.23, YugabyteDB 2025.1
// (PostgreSQL 15.12), the Cloud Spanner emulator's PostgreSQL interface
// through PGAdapter 0.55.2, and ClickHouse 25.8.33 (stokaro/ptah#2958):
//
//	MODIFY a INT NOT NULL, a NULL present
//	  MySQL, strict SQL mode (the default)    ERROR 1138: Invalid use of NULL value
//	  MariaDB, strict SQL mode (the default)  ERROR 1265: Data truncated for column 'a'
//	  either engine, strict mode off          succeeds; the NULL reads back as 0
//	  with DEFAULT 0 in the same clause       the same two errors: the default is
//	                                          for new rows, not existing ones
//	MODIFY a INT NOT NULL, no NULL present    INSTANT refused, INPLACE with LOCK=NONE
//	ALTER COLUMN a int NOT NULL, SQL Server   one scan of the table (STATISTICS IO:
//	  a NULL present                          Scan count 1); Msg 515, Cannot insert
//	                                          the value NULL into column 'a'
//	  with a DEFAULT constraint               the same error
//	ALTER COLUMN a SET NOT NULL, a NULL present
//	  CockroachDB                             ERROR: validation of column "a" NOT NULL
//	                                          failed on row: ..., SQLSTATE 23502
//	  YugabyteDB                              ERROR: column "a" of relation "t" contains
//	                                          null values (PostgreSQL's own message)
//	  Spanner, PostgreSQL interface           the schema change fails with
//	                                          FAILED_PRECONDITION: Cannot specify a null
//	                                          value for column: a; the column stays nullable
//	  any of the three, no NULL present       succeeds
//	MODIFY COLUMN a Int32, from Nullable(Int32), ClickHouse
//	  a NULL present                          the mutation fails (CANNOT_INSERT_NULL_IN_
//	                                          ORDINARY_COLUMN) and stays unfinished; the
//	                                          column is already declared Int32, and every
//	                                          read of the table fails with the same error
//	                                          until KILL MUTATION and a MODIFY back to
//	                                          Nullable(Int32); a DEFAULT in the clause
//	                                          does not rescue the NULL
//	  no NULL present                         succeeds
//
// The implicit default a non-strict MySQL writes is the type's: 0 for a
// number, '' for a string, the zero date for a temporal. That is the case
// worth a rule of its own beside the abort: nothing fails, and the data is
// different afterwards.

// notNullSite is one clause that restates a column as NOT NULL.
type notNullSite struct {
	statement int
	table     lintkit.TableReference
	column    string
	clause    string
}

// notNullSites finds every MODIFY, CHANGE, or SQL Server ALTER COLUMN clause
// that spells NOT NULL after the type, and on ClickHouse every MODIFY COLUMN
// whose new type is not Nullable, since that engine spells nullability in
// the type and nowhere else.
func notNullSites(file *File) []notNullSite {
	if lintOf(file.dialect).ModifyAttributes {
		return modifyAttributeSites(file)
	}
	if lintOf(file.dialect).NotNullByType {
		return notNullTypeSites(file)
	}
	var sites []notNullSite
	for _, site := range mytype.ChangeSites(file.contract) {
		stmt := &file.Statements[site.Statement]
		w := stmt.Words
		_, after, ok := mytype.ParseAt(w, site.TypeStart, "")
		if !ok {
			continue
		}
		clause := "MODIFY COLUMN"
		if site.OldName != site.NewName {
			clause = "CHANGE COLUMN"
		}
		if lintkit.HasWordSeq(w[after:lintkit.ClauseEndFrom(w, site.TypeStart)], "NOT", "NULL") {
			sites = append(sites, notNullSite{statement: site.Statement, table: site.Table, column: site.OldName, clause: clause})
		}
	}
	for index := range file.Statements {
		stmt := &file.Statements[index]
		w := stmt.Words
		if !lintkit.IsAlterTable(w) {
			continue
		}
		table := lintkit.AlterTableReference(w, stmt.sourceWords)
		for _, i := range lintkit.ClauseStarts(w) {
			column, ok := sqlServerNotNullClause(w, stmt.sourceWords, i)
			if !ok {
				continue
			}
			sites = append(sites, notNullSite{statement: index, table: table, column: column, clause: "ALTER COLUMN"})
		}
	}
	return sites
}

// sqlServerNotNullClause reads ALTER COLUMN name type ... NOT NULL, the SQL
// Server spelling, which names the type again and never says SET.
func sqlServerNotNullClause(w, sourceWords []string, i int) (string, bool) {
	column, typeStart, ok := lintkit.RestatedColumnClause(w, sourceWords, i)
	if !ok || !lintkit.HasWordSeq(w[typeStart:lintkit.ClauseEnd(w, i)], "NOT", "NULL") {
		return "", false
	}
	return column.Name, true
}

func notNullStatements(file *File) []int {
	var indexes []int
	seen := -1
	for _, site := range notNullSites(file) {
		if site.statement == seen {
			continue
		}
		seen = site.statement
		indexes = append(indexes, site.statement)
	}
	return indexes
}

// notNullConsequence says what the engine does with a NULL row, as the
// dialect's descriptor states it from a measurement, and neutral where the
// run named no dialect.
func notNullConsequence(dialect string) string {
	if consequence := lintOf(dialect).NotNullConsequence; consequence != "" {
		return consequence
	}
	return "a row holding NULL either fails the statement or is rewritten to the type's implicit default, depending on the engine and its SQL mode"
}

// notNullRules is the part of the family this package checks: the
// restating-spelling rule. The SET NOT NULL rule for the PostgreSQL wire
// family, locking/set-not-null, is the PostgreSQL owner's.
func notNullRules() []Rule {
	return []Rule{nullableMadeNotNullRule()}
}

func nullableMadeNotNullRule() Rule {
	return Rule{
		Name:     "data-dependent/set-not-null",
		Title:    "nullable column made NOT NULL",
		Severity: SeverityWarning,
		Dialects: lintDialects(func(described descriptor.Lint) bool {
			return described.NotNullConsequence != ""
		}),
		Input:            InputBaselineSchema,
		BaselineSubjects: notNullStatements,
		CheckFile: func(file *File) []Finding {
			if !file.IsUp {
				return nil
			}
			var findings []Finding
			for _, site := range notNullSites(file) {
				column, ok := file.baseline.Column(site.table.Normalized, lintkit.NormalizeIdent(site.column))
				if !ok || column.NotNull {
					continue
				}
				message := fmt.Sprintf("%s %s.%s makes a nullable column NOT NULL: %s. Backfill first (UPDATE %s SET %s = ... WHERE %s IS NULL) "+
					"so the change meets no NULL, and only then restate the column",
					site.clause, site.table.Name, site.column, notNullConsequence(file.dialect),
					site.table.Name, site.column, site.column)
				findings = append(findings, costFinding(file, site.statement, "data-dependent/set-not-null", "nullable column made NOT NULL", message,
					Subject{Kind: SubjectColumn, Name: site.column, Parent: site.table.Name, DataType: strings.ToLower(column.ColumnType)}))
			}
			return findings
		},
	}
}

// costFinding is a finding of a cost rule on one statement and subject.
func costFinding(file *File, statement int, code, title, message string, subject Subject) Finding {
	stmt := &file.Statements[statement]
	return Finding{
		Rule:     code,
		Title:    title,
		Severity: SeverityWarning,
		File:     file.Path,
		Line:     stmt.Line,
		Message:  message,
		Context:  statementFindingContext(statement, subject),
	}
}

func notNullTypeSites(file *File) []notNullSite {
	var sites []notNullSite
	for index := range file.Statements {
		stmt := &file.Statements[index]
		if !lintkit.IsAlterTable(stmt.Words) {
			continue
		}
		table := lintkit.AlterTableReference(stmt.Words, stmt.sourceWords)
		for _, change := range typedModifications(stmt) {
			if !change.nullable {
				sites = append(sites, notNullSite{statement: index, table: table, column: change.column, clause: "MODIFY COLUMN"})
			}
		}
	}
	return sites
}

// modifyAttributeSites reads only column constraints at the outer level.
// A CHECK expression or a default can contain IS NOT NULL without changing
// whether the column accepts NULL.
func modifyAttributeSites(file *File) []notNullSite {
	var sites []notNullSite
	for index := range file.Statements {
		stmt := &file.Statements[index]
		w := stmt.Words
		if !lintkit.IsAlterTable(w) {
			continue
		}
		table := lintkit.AlterTableReference(w, stmt.sourceWords)
		for _, start := range lintkit.ClauseStarts(w) {
			if start >= len(w) || w[start] != "MODIFY" {
				continue
			}
			j := start + 1
			list := j < len(w) && w[j] == "("
			if list {
				j++
			}
			for j < len(w) {
				end := lintkit.ClauseEnd(w, j)
				if lintkit.IdentLike(w[j]) && j < end && requiresValue(w[j+1:end]) {
					sites = append(sites, notNullSite{statement: index, table: table, column: lintkit.SourceWordAt(w, stmt.sourceWords, j), clause: "MODIFY"})
				}
				if !list || end >= len(w) || w[end] != "," {
					break
				}
				j = end + 1
			}
		}
	}
	return sites
}

func requiresValue(words []string) bool {
	depth := 0
	for i, word := range words {
		switch word {
		case "(":
			depth++
		case ")":
			depth--
		case "NOT":
			if depth == 0 && (i == 0 || words[i-1] != "IS") && i+1 < len(words) && words[i+1] == "NULL" {
				return true
			}
		}
	}
	return false
}
