package sqliteforeignkeys_test

import (
	"database/sql"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	_ "modernc.org/sqlite" // registers the "sqlite" driver the spellings are measured on

	"ptah.run/internal/sqliteforeignkeys"
)

func TestBracketsRecognizesAWrappedPlan(t *testing.T) {
	tests := []struct {
		name       string
		statements []string
		want       bool
	}{
		{
			name:       "the spelling this repository emits",
			statements: []string{sqliteforeignkeys.DisableStatement, `DROP TABLE "t"`, sqliteforeignkeys.EnableStatement},
			want:       true,
		},
		{
			name:       "the spelling the pinned community binary emits",
			statements: []string{"PRAGMA foreign_keys = off;", `DROP TABLE "t"`, "PRAGMA foreign_keys = on;"},
			want:       true,
		},
		{
			name:       "numeric values",
			statements: []string{"PRAGMA foreign_keys = 0", `DROP TABLE "t"`, "PRAGMA foreign_keys = 1"},
			want:       true,
		},
		{
			name:       "case and spacing are SQLite's, not ours",
			statements: []string{"  pragma   FOREIGN_KEYS=OFF ;", `DROP TABLE "t"`, "PRAGMA foreign_keys=ON"},
			want:       true,
		},
		{
			name: "the comment the planner writes above each pragma",
			statements: []string{
				"-- Disable foreign-key enforcement for the table rebuild below\n" + sqliteforeignkeys.DisableStatement,
				`DROP TABLE "t"`,
				"-- Restore foreign-key enforcement after the table rebuild\n" + sqliteforeignkeys.EnableStatement,
			},
			want: true,
		},
		{
			name:       "a commented-out pragma is not a pragma",
			statements: []string{"-- " + sqliteforeignkeys.DisableStatement, `DROP TABLE "t"`, sqliteforeignkeys.EnableStatement},
			want:       false,
		},
		{
			name:       "an empty plan",
			statements: nil,
			want:       false,
		},
		{
			name:       "a plan that only disables never restores",
			statements: []string{sqliteforeignkeys.DisableStatement, `DROP TABLE "t"`},
			want:       false,
		},
		{
			name:       "a plan that opens by enabling is not a rebuild",
			statements: []string{sqliteforeignkeys.EnableStatement, `DROP TABLE "t"`, sqliteforeignkeys.EnableStatement},
			want:       false,
		},
		{
			name:       "a pragma in the middle keeps its place",
			statements: []string{`DROP TABLE "t"`, sqliteforeignkeys.DisableStatement, `DROP TABLE "u"`},
			want:       false,
		},
		{
			name:       "a different pragma",
			statements: []string{"PRAGMA journal_mode = off", `DROP TABLE "t"`, "PRAGMA journal_mode = on"},
			want:       false,
		},
		{
			name:       "a pragma with no value is a query, not a setting",
			statements: []string{"PRAGMA foreign_keys", `DROP TABLE "t"`, "PRAGMA foreign_keys = on"},
			want:       false,
		},
		{
			name:       "a value SQLite does not know turns the setting off",
			statements: []string{"PRAGMA foreign_keys = maybe", `DROP TABLE "t"`, "PRAGMA foreign_keys = on"},
			want:       true,
		},
		{
			name:       "an identifier that merely starts with the word",
			statements: []string{"PRAGMA foreign_keys_extra = off", `DROP TABLE "t"`, "PRAGMA foreign_keys = on"},
			want:       false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(sqliteforeignkeys.Brackets(tt.statements), qt.Equals, tt.want)
		})
	}
}

func TestAppendIndexPointsInsideTheBracket(t *testing.T) {
	tests := []struct {
		name       string
		statements []string
		want       int
	}{
		{
			name:       "a bracketed plan takes additions ahead of the enabling pragma",
			statements: []string{sqliteforeignkeys.DisableStatement, `DROP TABLE "t"`, sqliteforeignkeys.EnableStatement},
			want:       2,
		},
		{
			name: "a bracketed plan whose pragmas carry the planner's comments",
			statements: []string{
				"-- Disable foreign-key enforcement for the table rebuild below\n" + sqliteforeignkeys.DisableStatement,
				`DROP TABLE "t"`,
				"-- Restore foreign-key enforcement after the table rebuild\n" + sqliteforeignkeys.EnableStatement,
			},
			want: 2,
		},
		{
			name:       "an unbracketed plan takes additions at its end",
			statements: []string{`CREATE TABLE "t" ("id" INTEGER)`, `CREATE INDEX "i" ON "t" ("id")`},
			want:       2,
		},
		{
			name:       "a plan that only disables is not bracketed",
			statements: []string{sqliteforeignkeys.DisableStatement, `DROP TABLE "t"`},
			want:       2,
		},
		{
			name:       "an empty plan",
			statements: nil,
			want:       0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(sqliteforeignkeys.AppendIndex(tt.statements), qt.Equals, tt.want)
		})
	}
}

// TestAppendIndexKeepsAPlanBracketed is the property the index exists for: a
// statement added where it points leaves Brackets answering true.
func TestAppendIndexKeepsAPlanBracketed(t *testing.T) {
	c := qt.New(t)
	plan := []string{sqliteforeignkeys.DisableStatement, `DROP TABLE "t"`, sqliteforeignkeys.EnableStatement}

	extended := slices.Insert(slices.Clone(plan), sqliteforeignkeys.AppendIndex(plan), `INSERT INTO "c" ("id") VALUES (1)`)

	c.Assert(sqliteforeignkeys.Brackets(extended), qt.IsTrue)
	c.Assert(extended[1:3], qt.DeepEquals, []string{`DROP TABLE "t"`, `INSERT INTO "c" ("id") VALUES (1)`})
}

func TestSuspendsSQLReadsAMigrationFile(t *testing.T) {
	tests := []struct {
		name    string
		sqlText string
		want    bool
	}{
		{
			name: "a generated file, header and all",
			sqlText: "-- Migration generated from schema differences\n" +
				"-- Direction: DOWN\n\n" +
				"PRAGMA foreign_keys = off;\n" +
				"-- SQLite table rebuild\n" +
				"DROP TABLE \"users\";\n" +
				"PRAGMA foreign_keys = on;\n",
			want: true,
		},
		{
			name:    "an ordinary migration",
			sqlText: "-- Direction: UP\n\nALTER TABLE \"users\" ADD COLUMN \"name\" TEXT;\n",
			want:    false,
		},
		{
			name:    "nothing but comments",
			sqlText: "-- Direction: UP\n",
			want:    false,
		},
		{
			name: "a backfill ahead of the rebuild",
			sqlText: "UPDATE \"users\" SET \"name\" = '';\n" +
				"PRAGMA foreign_keys = off;\nDROP TABLE \"users\";\nPRAGMA foreign_keys = on;\n",
			want: true,
		},
		{
			name: "a statement behind the rebuild",
			sqlText: "PRAGMA foreign_keys = off;\nDROP TABLE \"users\";\nPRAGMA foreign_keys = on;\n" +
				"UPDATE \"teams\" SET \"size\" = 0;\n",
			want: true,
		},
		{
			name:    "a pair that is never closed",
			sqlText: "PRAGMA foreign_keys = off;\nDROP TABLE \"users\";\n",
			want:    true,
		},
		{
			name:    "a declared delimiter",
			sqlText: "-- atlas:delimiter \\n--\nDELETE FROM t\n--\nPRAGMA foreign_keys = off\n--\nDROP TABLE t\n",
			want:    true,
		},
		{
			name:    "the pragma in a comment and in a string",
			sqlText: "-- PRAGMA foreign_keys = off;\nINSERT INTO notes VALUES ('PRAGMA foreign_keys = off;');\n",
			want:    false,
		},
		{
			name:    "only the enabling pragma",
			sqlText: "PRAGMA foreign_keys = on;\nDELETE FROM users;\n",
			want:    false,
		},
		{
			name:    "another pragma",
			sqlText: "PRAGMA legacy_alter_table = off;\n",
			want:    false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(sqliteforeignkeys.SuspendsSQL(tt.sqlText), qt.Equals, tt.want)
		})
	}
}

// TestSuspendsSQLReadsEverySpelling pins what the compiled-in SQLite does with
// each spelling: want is whether the setting reads 0 after the statement ran
// on a connection that had it on.
func TestSuspendsSQLReadsEverySpelling(t *testing.T) {
	tests := []struct {
		statement string
		want      bool
	}{
		{statement: `PRAGMA foreign_keys = off`, want: true},
		{statement: `PRAGMA foreign_keys=OFF`, want: true},
		{statement: "PRAGMA\tforeign_keys\n=\r\n0", want: true},
		{statement: `pragma/**/foreign_keys/* c */=/**/no`, want: true},
		{statement: `PRAGMA foreign_keys(false)`, want: true},
		{statement: `PRAGMA foreign_keys (0)`, want: true},
		{statement: `PRAGMA main.foreign_keys = off`, want: true},
		{statement: `PRAGMA "main" . "foreign_keys" = 'off'`, want: true},
		{statement: "PRAGMA `foreign_keys` = `off`", want: true},
		{statement: `PRAGMA [foreign_keys] = [off]`, want: true},
		{statement: `PRAGMA foreign_keys = "off"`, want: true},
		{statement: `PRAGMA foreign_keys = 00`, want: true},
		{statement: `PRAGMA foreign_keys = 0.5`, want: true},
		{statement: `PRAGMA foreign_keys = 0x0`, want: true},
		{statement: `PRAGMA foreign_keys = -1`, want: true},
		{statement: `PRAGMA foreign_keys = maybe`, want: true},
		{statement: `PRAGMA foreign_keys = 99999999999`, want: true},
		{statement: `PRAGMA foreign_keys = on`},
		{statement: `PRAGMA foreign_keys = TRUE`},
		{statement: `PRAGMA foreign_keys(yes)`},
		{statement: `PRAGMA foreign_keys = 1`},
		{statement: `PRAGMA foreign_keys = +1`},
		{statement: `PRAGMA foreign_keys = 01`},
		{statement: `PRAGMA foreign_keys = 256`},
		{statement: `PRAGMA foreign_keys = 1.5`},
		{statement: `PRAGMA foreign_keys = 1e3`},
		{statement: `PRAGMA foreign_keys = 0x1`},
		{statement: `PRAGMA foreign_keys = 'on'`},
		{statement: `PRAGMA foreign_keys`},
		{statement: `PRAGMA main.foreign_keys`},
	}
	for _, test := range tests {
		t.Run(test.statement, func(t *testing.T) {
			c := qt.New(t)
			db, err := sql.Open("sqlite", ":memory:")
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
			db.SetMaxOpenConns(1)
			_, err = db.ExecContext(c.Context(), "PRAGMA foreign_keys = 1")
			c.Assert(err, qt.IsNil)
			_, err = db.ExecContext(c.Context(), test.statement)
			c.Assert(err, qt.IsNil)
			var enforced bool
			c.Assert(db.QueryRowContext(c.Context(), "PRAGMA foreign_keys").Scan(&enforced), qt.IsNil)

			c.Assert(enforced, qt.Equals, !test.want)
			c.Assert(sqliteforeignkeys.SuspendsSQL(test.statement), qt.Equals, test.want)
		})
	}
}
