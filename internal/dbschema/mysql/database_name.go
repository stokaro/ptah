package mysql

import "ptah.run/internal/mysqlname"

// scopedDatabase is the database a cleanup or a scope read names: the bound
// schema, or the session's DATABASE() when the bound value is empty.
const scopedDatabase = "COALESCE(NULLIF(?, ''), DATABASE())"

// nameBinds is the bind list of a query whose every bind is name, for the
// given number of [mysqlname.SameDatabase] or [mysqlname.ContainsName]
// predicates over one bind each.
func nameBinds(name string, predicates int) []any {
	binds := make([]any, 0, mysqlname.Binds*predicates)
	for range mysqlname.Binds * predicates {
		binds = append(binds, name)
	}
	return binds
}
