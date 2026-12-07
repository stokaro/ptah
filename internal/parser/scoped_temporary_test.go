package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/parser"
)

// The reason every refusal of a temporary object gives after the statement.
const scopedTemporaryReason = `belongs to the session that creates it, and the server keeps it apart ` +
	`from the schema a file declares; leave it out of the schema file`

// TestParseCreate_ScopedTemporary_FailurePath reads the spellings that make an
// object temporary beyond CREATE TEMP: GLOBAL or LOCAL before TEMP, PRIVATE
// before TEMPORARY, and a temporary sequence. Measured on PostgreSQL 18.7:
// GLOBAL TEMP TABLE warns that GLOBAL is deprecated and creates a temporary
// table in pg_temp_N, as LOCAL TEMPORARY TABLE does, and TEMP SEQUENCE creates
// a temporary sequence there. Oracle 23.26.4 creates a PRIVATE TEMPORARY
// TABLE that belongs to the session. Each is refused with the temporary
// refusal, as CREATE TEMP TABLE is, and not as a target the grammar lacks.
func TestParseCreate_ScopedTemporary_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name: "PostgreSQL, GLOBAL TEMP TABLE", dialect: "postgres",
			sql:     "CREATE GLOBAL TEMP TABLE t (a int);",
			wantErr: `line 1, column 20: CREATE GLOBAL TEMP TABLE: a temporary table ` + scopedTemporaryReason,
		},
		{
			name: "PostgreSQL, LOCAL TEMPORARY TABLE", dialect: "postgres",
			sql:     "CREATE LOCAL TEMPORARY TABLE t (a int);",
			wantErr: `line 1, column 24: CREATE LOCAL TEMPORARY TABLE: a temporary table ` + scopedTemporaryReason,
		},
		{
			name: "PostgreSQL, lower-case local temp view", dialect: "postgres",
			sql:     "create local temp view v as select 1 as x;",
			wantErr: `line 1, column 19: CREATE LOCAL TEMP VIEW: a temporary view ` + scopedTemporaryReason,
		},
		{
			name: "PostgreSQL, TEMP SEQUENCE", dialect: "postgres",
			sql:     "CREATE TEMP SEQUENCE s;",
			wantErr: `line 1, column 13: CREATE TEMP SEQUENCE: a temporary sequence ` + scopedTemporaryReason,
		},
		{
			name: "CockroachDB, GLOBAL TEMPORARY TABLE", dialect: "cockroachdb",
			sql:     "CREATE GLOBAL TEMPORARY TABLE t (a int);",
			wantErr: `line 1, column 25: CREATE GLOBAL TEMPORARY TABLE: a temporary table ` + scopedTemporaryReason,
		},
		{
			name: "Oracle, PRIVATE TEMPORARY TABLE", dialect: "oracle",
			sql:     "CREATE PRIVATE TEMPORARY TABLE ora$ptt_t (a NUMBER) ON COMMIT PRESERVE DEFINITION;",
			wantErr: `line 1, column 26: CREATE PRIVATE TEMPORARY TABLE: a temporary table ` + scopedTemporaryReason,
		},
		{
			name: "MariaDB, TEMPORARY SEQUENCE", dialect: "mariadb",
			sql:     "CREATE TEMPORARY SEQUENCE s;",
			wantErr: `line 1, column 18: CREATE TEMPORARY SEQUENCE: a temporary sequence ` + scopedTemporaryReason,
		},
		{
			name: "PostgreSQL, GLOBAL TEMP TRIGGER", dialect: "postgres",
			sql:     "CREATE GLOBAL TEMP TRIGGER g BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f();",
			wantErr: `line 1, column 20: unsupported CREATE GLOBAL TEMP target: TRIGGER`,
		},
		{
			name: "PostgreSQL, GLOBAL without TEMP", dialect: "postgres",
			sql:     "CREATE GLOBAL TABLE t (a int);",
			wantErr: `line 1, column 8: unsupported CREATE target: GLOBAL`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(test.sql, parser.WithDialect(test.dialect)).Parse()

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// TestParseCreate_OracleGlobalTemporaryTable_FailurePath reads Oracle's
// global temporary table. Measured on Oracle 23.26.4, user_tables lists it
// with TEMPORARY 'Y' and DURATION SYS$SESSION: the definition is a schema
// object, and only the rows belong to a session. Ptah renders no such table,
// so the statement is refused by name as one Ptah does not model, rather than
// as a session's temporary table or as a target the grammar lacks.
func TestParseCreate_OracleGlobalTemporaryTable_FailurePath(t *testing.T) {
	c := qt.New(t)

	statements, err := parser.NewParser(
		"CREATE GLOBAL TEMPORARY TABLE gtt (a NUMBER) ON COMMIT PRESERVE ROWS;", parser.WithDialect("oracle"),
	).Parse()

	c.Assert(err, qt.ErrorMatches, `line 1, column 25: CREATE GLOBAL TEMPORARY TABLE is unsupported: oracle keeps the `+
		`definition of a global temporary table in the schema and its rows in each session, and Ptah does not model such a table`)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(statements, qt.IsNil)
}
