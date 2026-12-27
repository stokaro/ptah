package pglint

import (
	"slices"

	"ptah.run/core/lintext"
	"ptah.run/internal/lintkit"
)

func postgresOnlineRule() lintkit.Rule {
	rule := lintkit.Rule{
		Rule: lintext.Rule{
			Name:     "online/unproven",
			Title:    "statement not provably online on PostgreSQL",
			Severity: lintext.Error,
			Targets:  []string{"postgres"},
		},
		Statement: func(_ *lintkit.File, stmt *lintext.Statement) (bool, string) {
			if postgresStatementIsOnline(stmt.Words) {
				return false, ""
			}
			return true, "this statement is not in the set measured to take no lock conflicting with reads " +
				"and writes on PostgreSQL; rewrite it into one that is, or apply it in a window where " +
				"blocking is acceptable"
		},
	}
	// A rollback takes the same locks the forward statement did, so the
	// guarantee has to cover both halves or it covers the half nobody runs at
	// three in the morning.
	rule.AppliesToDown = true
	return rule
}

// postgresOnlineTransactionRule reports a transactional file whose statements
// are individually online and together are not.
//
// PostgreSQL holds a lock until the transaction commits, not until the
// statement ends. So an ADD COLUMN that takes ACCESS EXCLUSIVE for an instant
// holds it for the rest of the file, and a VALIDATE CONSTRAINT after it scans
// the whole table with every reader and writer waiting -- each statement
// proven, the migration blocking for the length of the scan. Classifying
// statements one at a time cannot see it, which is why this reads the file.
//
// The remedy is in the message because it is the shape the planner already
// generates: the constraint pair belongs in a migration of its own, marked
// no_transaction, where each statement commits and the validation takes the
// weaker lock it was written for.
func postgresOnlineTransactionRule() lintkit.Rule {
	return lintkit.Rule{
		Rule: lintext.Rule{
			Name:     "online/lock-held-across-scan",
			Title:    "an online statement's lock is held across a scan",
			Severity: lintext.Error,
			Targets:  []string{"postgres"},
		},
		File: func(file *lintkit.File) []lintext.Violation {
			if (!file.IsUp && !file.IsDown) || file.NoTransaction {
				return nil
			}
			return postgresHeldLockFindings(file)
		},
	}
}

// postgresHeldLockFindings reports each validation that runs behind a lock the
// same transaction already took.
func postgresHeldLockFindings(file *lintkit.File) []lintext.Violation {
	var findings []lintext.Violation
	locked := false
	for index, stmt := range file.Statements {
		if lintkit.IsAlterTable(stmt.Words) {
			scans, blocks := postgresAlterLocks(stmt.Words)
			if locked && scans {
				findings = append(findings, lintext.Violation{
					Statement: index,
					Message: "an earlier statement in this migration took a lock that blocks writes. " +
						"PostgreSQL holds it until commit, including during this validation scan. " +
						"Run the validation in a separate transaction or use no_transaction",
				})
			}
			locked = locked || blocks
		}
		// A foreign key takes SHARE ROW EXCLUSIVE on the referenced table.
		if lintkit.CreatedTableRef(stmt.Words) != "" && slices.Contains(stmt.Words, "REFERENCES") {
			locked = true
		}
	}
	return findings
}

// postgresAlterLocks classifies the entire statement. PostgreSQL takes the
// strongest lock any clause needs before it runs a validation scan.
func postgresAlterLocks(words []string) (scans, blocks bool) {
	for _, i := range lintkit.ClauseStarts(words) {
		if lintkit.HasWordPrefix(words[i:], "VALIDATE", "CONSTRAINT") {
			scans = true
		} else {
			blocks = true
		}
	}
	return scans, blocks
}

// postgresStatementIsOnline reports whether the statement belongs to the set
// measured to take no conflicting lock on PostgreSQL.
//
// The list is short on purpose. Everything it does not name is reported,
// including a statement this function does not recognize at all.
func postgresStatementIsOnline(words []string) bool {
	if len(words) == 0 {
		return true
	}
	switch {
	case lintkit.IsCreateIndex(words), lintkit.HasWordPrefix(words, "DROP", "INDEX"):
		// A build or a drop holds a lock for its whole duration unless it is
		// concurrent, and a concurrent one holds SHARE UPDATE EXCLUSIVE, which
		// conflicts with neither reads nor writes.
		return slices.Contains(words, "CONCURRENTLY")
	case lintkit.IsAlterTable(words):
		return postgresAlterIsOnline(words)
	case lintkit.HasWordPrefix(words, "CREATE", "TABLE"):
		// Attaching a partition can scan the default partition under
		// ACCESS EXCLUSIVE. A plain foreign key only locks briefly.
		return !lintkit.HasWordSeq(words, "PARTITION", "OF")
	case lintkit.HasWordPrefix(words, "CREATE", "SCHEMA"),
		lintkit.HasWordPrefix(words, "CREATE", "TYPE"),
		lintkit.HasWordPrefix(words, "COMMENT", "ON"):
		// Nothing that exists is locked: the object is new, or the change is a
		// catalog row about it.
		return true
	default:
		return false
	}
}

func postgresAlterIsOnline(words []string) bool {
	if scans, blocks := postgresAlterLocks(words); scans {
		return !blocks
	}
	for _, i := range lintkit.ClauseStarts(words) {
		if !postgresCatalogClause(words[i:lintkit.ClauseEnd(words, i)]) {
			return false
		}
	}
	return true
}

// postgresCatalogClause accepts only known catalog edits. Anchor each test
// at the clause head so a keyword in a default cannot prove another clause.
func postgresCatalogClause(clause []string) bool {
	if len(clause) < 2 {
		return false
	}
	switch clause[0] {
	case "ADD":
		if lintkit.AddsCheckConstraint(clause) || lintkit.AddsForeignKey(clause) {
			return postgresConstraintDeclinesItsScan(clause)
		}
		start, end, ok := lintkit.AddColumnClause(clause, 0)
		return ok && start < end && clause[1] != "EXCLUDE" && postgresAddColumnIsCatalogOnly(clause[start:end])
	case "DROP":
		return clause[1] == "COLUMN" || clause[1] == "CONSTRAINT"
	case "RENAME":
		return true
	case "ALTER":
		rest := clause[1:]
		if rest[0] == "COLUMN" {
			rest = rest[1:]
		}
		if len(rest) == 0 || !lintkit.IdentLike(rest[0]) {
			return false
		}
		return lintkit.HasWordPrefix(rest[1:], "SET", "DEFAULT") ||
			lintkit.HasWordPrefix(rest[1:], "DROP", "DEFAULT") ||
			lintkit.HasWordPrefix(rest[1:], "DROP", "NOT", "NULL")
	default:
		return false
	}
}

// postgresConstraintDeclinesItsScan reports whether one ADD CONSTRAINT clause
// names a constraint that can arrive unvalidated and does.
//
// It is the one answer to "added NOT VALID": this mode reads it to call the
// clause online, and locking/add-check and locking/add-foreign-key read it to stay silent about the form
// they recommend (stokaro/ptah#3502). A second predicate would agree with this
// one only until either learned a new spelling. It takes one clause, because a
// NOT VALID later in the statement belongs to another constraint, and it reads
// NOT VALID only outside parentheses, where PostgreSQL's grammar puts the
// attribute; inside them the words are the expression's, as in
// CHECK (NOT valid).
func postgresConstraintDeclinesItsScan(clause []string) bool {
	if !hasTopLevelWordSeq(clause, "NOT", "VALID") {
		return false
	}
	return slices.Contains(clause, "CHECK") || lintkit.HasWordSeq(clause, "FOREIGN", "KEY")
}

// postgresAddColumnIsCatalogOnly reports whether an ADD COLUMN clause edits
// the catalog and leaves the rows alone.
//
// PostgreSQL 11 and newer store a column's default in the catalog and read it
// for the rows that predate it, so a plain addition with a constant default is
// free. The following additions can scan or rewrite every row under ACCESS
// EXCLUSIVE:
//
//   - a constraint, which is the constraint's cost rather than the column's;
//   - GENERATED, whether an identity column or a stored generated one, which
//     computes a value per row;
//   - a default that is not a constant, because a volatile expression has to
//     be evaluated per row. A call is the recognizable shape, so a default
//     carrying one is refused rather than judged: `now()` would be safe and
//     `random()` would not, and this reads the text.
func postgresAddColumnIsCatalogOnly(words []string) bool {
	// Serial types imply a nextval default that runs for each row.
	switch words[0] {
	case "SMALLSERIAL", "SERIAL", "BIGSERIAL", "SERIAL2", "SERIAL4", "SERIAL8":
		return false
	}
	if lintkit.HasWordSeq(words, "NOT", "NULL") || lintkit.HasWordSeq(words, "PRIMARY", "KEY") ||
		slices.Contains(words, "UNIQUE") || slices.Contains(words, "REFERENCES") ||
		slices.Contains(words, "CHECK") || slices.Contains(words, "GENERATED") {
		return false
	}
	return postgresDefaultIsConstant(words)
}

// postgresDefaultIsConstant reports whether the DEFAULT this clause carries,
// if any, is a value rather than something the server has to call.
func postgresDefaultIsConstant(words []string) bool {
	index := slices.Index(words, "DEFAULT")
	if index < 0 {
		return true
	}
	// A call is a name followed by an opening parenthesis, which is what
	// separates `DEFAULT 0` and `DEFAULT 'free'` from `DEFAULT random()`.
	return !slices.Contains(words[index:], "(")
}
