package lintkit

// DropsNotNull reports a statement that lets a column hold NULL: ALTER TABLE
// ... ALTER [COLUMN] name DROP NOT NULL, and ALTER DOMAIN name DROP NOT NULL,
// which does it to every column of the domain.
func DropsNotNull(w []string) bool {
	if rest, ok := alteredDomain(w); ok {
		return HasWordPrefix(rest, "DROP", "NOT", "NULL")
	}
	if !IsAlterTable(w) {
		return false
	}
	for _, i := range ClauseStarts(w) {
		if after, ok := alteredColumn(w, i); ok && HasWordPrefix(after, "DROP", "NOT", "NULL") {
			return true
		}
	}
	return false
}

// alteredColumn returns the words after the column's name in the clause of an
// ALTER TABLE at i that alters a column, and false for any other clause.
func alteredColumn(w []string, i int) ([]string, bool) {
	if i >= len(w) || w[i] != "ALTER" {
		return nil, false
	}
	j := i + 1
	if j < len(w) && w[j] == "COLUMN" {
		j++
	}
	_, next, named := IdentifierAt(w, w, SkipIfExists(w, j))
	if !named {
		return nil, false
	}
	return w[next:], true
}

// DropsDomainConstraint reports ALTER DOMAIN name DROP CONSTRAINT, which takes
// a check off every column of the domain.
func DropsDomainConstraint(w []string) bool {
	rest, ok := alteredDomain(w)
	return ok && HasWordPrefix(rest, "DROP", "CONSTRAINT")
}

// alteredDomain returns the words after the name of the domain an ALTER DOMAIN
// changes, and false for any other statement.
func alteredDomain(w []string) ([]string, bool) {
	if !HasWordPrefix(w, "ALTER", "DOMAIN") {
		return nil, false
	}
	_, next := TableRefAt(w, w, 2)
	return w[next:], next > 2
}

// RemovesEnumValue reports a statement that removes a value of an enum: ALTER
// TYPE ... DROP VALUE, and a DELETE from PostgreSQL's pg_enum.
//
// Both forms are anchored on the statement they belong to, because a routine
// body is words too: a `BEGIN ATOMIC` body that holds a DELETE FROM pg_enum
// runs when somebody calls the routine, and the statement that creates it
// removes no value.
func RemovesEnumValue(w []string) bool {
	return HasWordPrefix(w, "DELETE", "FROM", "PG_ENUM") ||
		HasWordPrefix(w, "ALTER", "TYPE") && HasWordSeq(w, "DROP", "VALUE")
}

// DropsIdentity reports ALTER TABLE ... ALTER [COLUMN] name DROP IDENTITY, which
// drops the sequence the column draws from. A clause that drops a column named
// identity is another statement.
func DropsIdentity(w []string) bool {
	if !IsAlterTable(w) {
		return false
	}
	for _, i := range ClauseStarts(w) {
		if after, ok := alteredColumn(w, i); ok && HasWordPrefix(after, "DROP", "IDENTITY") {
			return true
		}
	}
	return false
}

// RemovesStorage reports ALTER DATABASE ... REMOVE FILE and REMOVE FILEGROUP,
// which give a database's storage back: SQL Server spells a file and a
// filegroup as clauses of the database rather than as objects a DROP names.
func RemovesStorage(w []string) bool {
	return len(w) > 4 && w[0] == "ALTER" && w[1] == "DATABASE" && w[3] == "REMOVE" && (w[4] == "FILE" || w[4] == "FILEGROUP")
}

// DisablesRowSecurity reports an ALTER TABLE that turns row-level security off.
func DisablesRowSecurity(w []string) bool {
	return IsAlterTable(w) && HasWordSeq(w, "DISABLE", "ROW", "LEVEL", "SECURITY")
}

// UnforcesRowSecurity reports an ALTER TABLE that exempts the table's owner
// from its row-level security.
func UnforcesRowSecurity(w []string) bool {
	return IsAlterTable(w) && HasWordSeq(w, "NO", "FORCE", "ROW", "LEVEL", "SECURITY")
}
