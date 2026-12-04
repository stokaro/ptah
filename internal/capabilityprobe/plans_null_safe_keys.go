package capabilityprobe

import (
	"context"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

// nullSafeStatements are the statements [storedNullSafeComparison] runs on one
// dialect: a table that stores the null-safe comparison, a row for it, and the
// same table with the comparison replaced by one every engine evaluates.
type nullSafeStatements struct {
	create, insert, control string
}

// withStoredNullSafeComparison adds the question whether a table that stores
// the null-safe comparison takes rows.
//
// Each dialect is asked in its own spelling: <=> on the MySQL family and on
// ClickHouse, IS NOT DISTINCT FROM elsewhere. ClickHouse is asked in the
// sorting key, the clause the documentation recommends the comparison for,
// and every other engine in a CHECK.
func withStoredNullSafeComparison(p plan, dialect string) plan {
	var statements nullSafeStatements
	switch dialect {
	case platform.ClickHouse:
		t := clickHouseSpelling
		statements = nullSafeStatements{
			create:  t.table("nsc", "id Int64, n Nullable(Int64)", "(id, n <=> 0)"),
			insert:  "INSERT INTO nsc (id, n) VALUES (1, NULL)",
			control: t.table("nsc_control", "id Int64, n Nullable(Int64)", "(id, isNull(n))"),
		}
	case platform.MySQL, platform.MariaDB:
		statements = nullSafeStatements{
			create:  "CREATE TABLE nsc (n int, CONSTRAINT nsc_ck CHECK (n <=> n))",
			insert:  "INSERT INTO nsc (n) VALUES (1)",
			control: "CREATE TABLE nsc_control (n int, CONSTRAINT nsc_control_ck CHECK (n = n OR n IS NULL))",
		}
	case platform.Oracle:
		statements = nullSafeStatements{
			create:  "CREATE TABLE nsc (n NUMBER(10), CONSTRAINT nsc_ck CHECK (n IS NOT DISTINCT FROM n))",
			insert:  "INSERT INTO nsc (n) VALUES (1)",
			control: "CREATE TABLE nsc_control (n NUMBER(10), CONSTRAINT nsc_control_ck CHECK (n = n OR n IS NULL))",
		}
	case platform.SQLite:
		statements = nullSafeStatements{
			create:  "CREATE TABLE nsc (n INTEGER, CHECK (n IS NOT DISTINCT FROM n))",
			insert:  "INSERT INTO nsc (n) VALUES (1)",
			control: "CREATE TABLE nsc_control (n INTEGER, CHECK (n = n OR n IS NULL))",
		}
	default:
		statements = nullSafeStatements{
			create:  "CREATE TABLE nsc (n int, CONSTRAINT nsc_ck CHECK (n IS NOT DISTINCT FROM n))",
			insert:  "INSERT INTO nsc (n) VALUES (1)",
			control: "CREATE TABLE nsc_control (n int, CONSTRAINT nsc_control_ck CHECK (n = n OR n IS NULL))",
		}
	}
	p.experiments = append(p.experiments, storedNullSafeComparison(statements))
	return p
}

// storedNullSafeComparison decides capability.StoredNullSafeComparison.
//
// Accepting the CREATE decides nothing: ClickHouse before 25.10 accepts the
// table and refuses its first row, which is the case the key exists for. So a
// created table must take the row. A server that refuses the CREATE has no
// such comparison, and that refusal is loud, so the key holds -- but only when
// the control table, the same shape without the comparison, is accepted;
// otherwise the refusal may be about something else and the run cannot say.
func storedNullSafeComparison(statements nullSafeStatements) experiment {
	return experiment{
		decides: []capability.Capability{capability.StoredNullSafeComparison},
		decide: func(ctx context.Context, s *session) (verdicts, []Attempt) {
			created := s.exec(ctx, statements.create)
			if created.Accepted {
				inserted := s.exec(ctx, statements.insert)
				return verdicts{capability.StoredNullSafeComparison: decided(inserted.Accepted)}, []Attempt{created, inserted}
			}
			control := s.exec(ctx, statements.control)
			attempts := []Attempt{created, control}
			if !control.Accepted {
				return verdicts{capability.StoredNullSafeComparison: cannotDecide(
					"the control table %q was refused too (%s), so the refusal of the comparison may be about something else",
					collapse(statements.control), collapse(control.ServerErr),
				)}, attempts
			}
			return verdicts{capability.StoredNullSafeComparison: annotated(true,
				"the server refuses the comparison when the table is created, which needs no refusal of Ptah's",
			)}, attempts
		},
	}
}
