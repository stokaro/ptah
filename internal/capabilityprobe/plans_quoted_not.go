package capabilityprobe

import (
	"context"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

// quotedNotTable is a ClickHouse table whose sorting key names a column
// called not, and quotedNotReadBack counts the stored definitions of it that
// keep the name quoted.
const (
	quotedNotTable    = "CREATE TABLE qn (`not` Int64, id Int64) ENGINE=MergeTree ORDER BY (`not`, id)"
	quotedNotReadBack = "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'qn' " +
		"AND position(create_table_query, '`not`') > 0"
)

// withStoredQuotedNot adds the question whether a stored definition keeps a
// quoted not quoted.
//
// ClickHouse is asked by reading back the definition of a table whose sorting
// key names the column. Every other dialect is asked for a table whose CHECK
// names it, in its own quoting: a server that parses the quoted name as a
// name keeps it as written, which is the answer the key is true for.
func withStoredQuotedNot(p plan, dialect string) plan {
	var create string
	switch dialect {
	case platform.ClickHouse:
		p.experiments = append(p.experiments, storedQuotedNot())
		return p
	case platform.MySQL, platform.MariaDB:
		create = "CREATE TABLE qn (`not` int, CONSTRAINT qn_ck CHECK (`not` > 0))"
	case platform.SQLServer:
		create = "CREATE TABLE qn ([not] int, CONSTRAINT qn_ck CHECK ([not] > 0))"
	case platform.Oracle:
		create = `CREATE TABLE qn ("not" NUMBER(10), CONSTRAINT qn_ck CHECK ("not" > 0))`
	case platform.SQLite:
		create = `CREATE TABLE qn ("not" INTEGER, CHECK ("not" > 0))`
	default:
		create = `CREATE TABLE qn ("not" int, CONSTRAINT qn_ck CHECK ("not" > 0))`
	}
	p.experiments = append(p.experiments, acceptanceNote(capability.StoredQuotedNot, nil, create,
		"a server that parses the quoted name as a name keeps it as written; ClickHouse before 26.11 is the "+
			"engine that does not, and it is asked by reading its stored definition back"))
	return p
}

// storedQuotedNot decides capability.StoredQuotedNot.
//
// Accepting the CREATE decides nothing: ClickHouse before 26.11 accepts the
// table and stores its sorting key as `ORDER BY (not, id)`, which it then
// cannot read back. So the stored definition is read: one that keeps `not`
// quoted holds the key, and one that dropped the quotes does not.
func storedQuotedNot() experiment {
	return experiment{
		decides: []capability.Capability{capability.StoredQuotedNot},
		decide: func(ctx context.Context, s *session) (verdicts, []Attempt) {
			created := s.exec(ctx, quotedNotTable)
			if !created.Accepted {
				return verdicts{capability.StoredQuotedNot: cannotDecide(
					"the table %q was refused (%s), so there is no stored definition to read",
					collapse(quotedNotTable), collapse(created.ServerErr),
				)}, []Attempt{created}
			}
			kept, read := s.query(ctx, quotedNotReadBack)
			attempts := []Attempt{created, read}
			if !read.Accepted {
				return verdicts{capability.StoredQuotedNot: cannotDecide(
					"the read-back %q was refused (%s)", collapse(quotedNotReadBack), collapse(read.ServerErr),
				)}, attempts
			}
			if kept != 1 {
				return verdicts{capability.StoredQuotedNot: annotated(false,
					"the server stored the sorting key with the bare word not, the NOT operator",
				)}, attempts
			}
			return verdicts{capability.StoredQuotedNot: decided(true)}, attempts
		},
	}
}
