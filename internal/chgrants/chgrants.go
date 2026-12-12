// Package chgrants names the privileges a cleanup of a ClickHouse dev
// database needs on that database. The realm cleanup checks them before it
// drops anything, and the replay's session check proves them before the run
// creates anything. The two read one statement: a session check that proved
// fewer privileges would let a run create what its cleanup cannot drop.
package chgrants

// Cleanup lists, as CHECK GRANT spells them, the privileges that dropping
// every table, view and dictionary of a database needs: seeing the database
// and its tables, and dropping each kind of object.
const Cleanup = "SHOW DATABASES, SHOW TABLES, DROP TABLE, DROP VIEW, DROP DICTIONARY"

// CheckCleanup is the CHECK GRANT of [Cleanup] on every object of the
// database that quotedDatabase names, already quoted as an identifier. The
// server answers 1 where the session holds each privilege and 0 otherwise.
// ClickHouse 24.11 is the first release with the statement.
func CheckCleanup(quotedDatabase string) string {
	return "CHECK GRANT " + Cleanup + " ON " + quotedDatabase + ".*"
}
