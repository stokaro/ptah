package planner_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/renderer"
	"ptah.run/migration/planner"
)

// A rendered plan is split one fragment at a time, so each statement keeps the
// node that rendered it. A fragment's statements never run into the next
// fragment's, even when the fragment leaves its last one unterminated or ends a
// SQL Server routine whose body would otherwise reach the end of the batch.
func TestRenderedPlanPlannedStatements(t *testing.T) {
	tests := []struct {
		name      string
		dialect   string
		fragments []string
		want      []planner.PlannedStatement
	}{
		{
			name:      "each statement keeps its node",
			dialect:   "postgres",
			fragments: []string{"CREATE TABLE a (id int);\nCREATE INDEX i ON a (id);\n", "DROP TABLE b;\n"},
			want: []planner.PlannedStatement{
				{SQL: "CREATE TABLE a (id int)", Node: 0}, {SQL: "CREATE INDEX i ON a (id)", Node: 0}, {SQL: "DROP TABLE b", Node: 1},
			},
		},
		{
			name: "recovery notes stay on the next statement", dialect: "postgres",
			fragments: []string{"-- first;\n", "-- second\n", "-- third\n", "SELECT 1; SELECT 2;"},
			want:      []planner.PlannedStatement{{SQL: "-- first;\n-- second\n-- third\nSELECT 1", Node: 3}, {SQL: "SELECT 2", Node: 3}},
		},
		{
			name:      "a comment-only piece joins the next statement and takes its node",
			dialect:   "postgres",
			fragments: []string{"-- note\n", "CREATE TABLE a (id int);\n"},
			want:      []planner.PlannedStatement{{SQL: "-- note\nCREATE TABLE a (id int)", Node: 1}},
		},
		{
			name:      "a comment keeps its trailing spaces",
			dialect:   "postgres",
			fragments: []string{"-- default: false -> \n", "ALTER TABLE t ALTER COLUMN c DROP DEFAULT;\n"},
			want:      []planner.PlannedStatement{{SQL: "-- default: false -> \nALTER TABLE t ALTER COLUMN c DROP DEFAULT", Node: 1}},
		},
		{
			name:      "a comment after a fragment's last statement joins the next fragment",
			dialect:   "postgres",
			fragments: []string{"CREATE TABLE a (id int);\n-- note \n", "DROP TABLE b;\n"},
			want:      []planner.PlannedStatement{{SQL: "CREATE TABLE a (id int)", Node: 0}, {SQL: "-- note \nDROP TABLE b", Node: 1}},
		},
		{
			name:      "a comment no statement follows belongs to no node",
			dialect:   "postgres",
			fragments: []string{"CREATE TABLE a (id int);\n", "-- tail\n"},
			want:      []planner.PlannedStatement{{SQL: "CREATE TABLE a (id int)", Node: 0}, {SQL: "-- tail", Node: -1}},
		},
		{
			name:      "an unterminated fragment stays apart",
			dialect:   "postgres",
			fragments: []string{"CREATE TABLE a (id int)", "DROP TABLE b"},
			want:      []planner.PlannedStatement{{SQL: "CREATE TABLE a (id int)", Node: 0}, {SQL: "DROP TABLE b", Node: 1}},
		},
		{
			name:      "an empty fragment renders nothing",
			dialect:   "postgres",
			fragments: []string{"", "DROP TABLE b;"},
			want:      []planner.PlannedStatement{{SQL: "DROP TABLE b", Node: 1}},
		},
		{
			name:      "a SQL Server procedure ends with its fragment",
			dialect:   "sqlserver",
			fragments: []string{"CREATE OR ALTER PROCEDURE [do_it] AS SELECT 1;;\n", "CREATE TABLE [t] ([id] INT);\n"},
			want: []planner.PlannedStatement{
				{SQL: "CREATE OR ALTER PROCEDURE [do_it] AS SELECT 1;;", Node: 0}, {SQL: "CREATE TABLE [t] ([id] INT)", Node: 1},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			plan := planner.RenderedPlan{Result: renderer.Result{Complete: true, Fragments: renderer.SQLFragments(tc.fragments)}, Dialect: tc.dialect}

			c.Assert(must.Must(plan.PlannedStatements()), qt.DeepEquals, tc.want)
			want := make([]string, 0, len(tc.want))
			for _, statement := range tc.want {
				want = append(want, statement.SQL)
			}
			c.Assert(must.Must(plan.Statements()), qt.DeepEquals, want)
		})
	}
}

// A plan is cut where the session it is rendered for ends a string. A
// literal written for a session whose sql_mode names NO_BACKSLASH_ESCAPES keeps
// a backslash before its closing quote, so the statement holding it is not cut
// at the semicolon after that quote; the default sql_mode reads the same
// backslash as an escape.
func TestRenderedPlanPlannedStatements_ForTheSession(t *testing.T) {
	fragment := "CREATE TABLE t (q varchar(9) DEFAULT 'it\\''s;x', b varchar(9) DEFAULT 'x\\');\nDROP TABLE u;\n"
	tests := []struct {
		name string
		caps capability.Capabilities
		want []string
	}{
		{
			name: "NO_BACKSLASH_ESCAPES",
			caps: capability.ForDialect(platform.MySQL).With(capability.NoBackslashEscapes, true),
			want: []string{"CREATE TABLE t (q varchar(9) DEFAULT 'it\\''s;x', b varchar(9) DEFAULT 'x\\')", "DROP TABLE u"},
		},
		{
			name: "the default sql_mode",
			caps: capability.ForDialect(platform.MySQL),
			want: []string{"CREATE TABLE t (q varchar(9) DEFAULT 'it\\''s", "x', b varchar(9) DEFAULT 'x\\');\nDROP TABLE u;"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			plan := planner.RenderedPlan{
				Request: renderer.Request{Capabilities: test.caps},
				Result:  renderer.Result{Complete: true, Fragments: renderer.SQLFragments([]string{fragment})},
				Dialect: platform.MySQL,
			}

			c.Assert(must.Must(plan.Statements()), qt.DeepEquals, test.want)
		})
	}
}

func TestRenderedPlanPreservesOwnerExecutionUnits(t *testing.T) {
	c := qt.New(t)
	first := "OWNER BEGIN; step one; step two; END;\n"
	last := "DROP TABLE other;\n"
	plan := planner.RenderedPlan{Result: renderer.Result{Complete: true, ExecutableUnits: true, Fragments: renderer.SQLFragments([]string{first, "", last})}, Dialect: "external"}
	c.Assert(must.Must(plan.PlannedStatements()), qt.DeepEquals, []planner.PlannedStatement{{SQL: first, Node: 0}, {SQL: last, Node: 2}})
	c.Assert(must.Must(plan.Statements()), qt.DeepEquals, []string{first, last})
	c.Assert(must.Must(plan.SQL()), qt.Equals, first+last)
}
