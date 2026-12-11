package chworkloaddrop_test

import (
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chworkload"
	"ptah.run/internal/chworkloaddrop"
)

// server is a server holding a root, a team below it with a member and the
// member's own child, a leaf below the root, and a resource the team's
// settings name.
var server = []chworkloaddrop.Entity{
	{Name: "io", Noun: "RESOURCE"},
	{Name: "root", Noun: "WORKLOAD"},
	{Name: "team", Noun: "WORKLOAD", References: []string{"io", "root"}},
	{Name: "member", Noun: "WORKLOAD", References: []string{"team"}},
	{Name: "member_child", Noun: "WORKLOAD", References: []string{"member"}},
	{Name: "leaf", Noun: "WORKLOAD", References: []string{"root"}},
}

func TestCheck_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		sources []chworkloaddrop.Source
	}{
		{name: "a leaf", sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{"DROP WORKLOAD leaf"}}}},
		{
			name: "a parent after its descendants in one migration",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{
				"DROP WORKLOAD member_child", "DROP WORKLOAD IF EXISTS member", "DROP WORKLOAD team",
			}}},
		},
		{
			name: "a parent after its descendants in an earlier migration",
			sources: []chworkloaddrop.Source{
				{Name: "1.sql", Statements: []string{"DROP WORKLOAD member_child", "DROP WORKLOAD member"}},
				{Name: "2.sql", Statements: []string{"DROP WORKLOAD team"}},
			},
		},
		{
			name: "a parent whose child moved away",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{
				"CREATE OR REPLACE WORKLOAD member IN leaf", "DROP WORKLOAD team",
			}}},
		},
		{
			name: "a resource the workload naming it stopped naming",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{
				"CREATE OR REPLACE WORKLOAD team IN root SETTINGS weight = 2", "DROP RESOURCE io",
			}}},
		},
		{
			name: "a conditional creation leaves the held entity as it is",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{
				"CREATE WORKLOAD IF NOT EXISTS leaf IN team", "DROP WORKLOAD member_child", "DROP WORKLOAD member", "DROP WORKLOAD team",
			}}},
		},
		{
			name:    "an entity the server does not hold",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{"DROP WORKLOAD IF EXISTS gone"}}},
		},
		{
			name: "statements that change no entity",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{
				"CREATE TABLE t (id UInt64) ENGINE = Memory", "SELECT 1", "DROP WORKLOAD leaf",
			}}},
		},
		{
			name: "a child moved away under a resource named by a keyword",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{
				"CREATE RESOURCE disk (READ ANY DISK)",
				"CREATE OR REPLACE WORKLOAD member IN leaf SETTINGS max_io_requests = 10 FOR disk",
				"DROP WORKLOAD member_child", "DROP WORKLOAD team",
			}}},
		},
		{
			name: "a parent after its descendants in PARALLEL WITH groups that run one after another",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{
				"DROP WORKLOAD member_child PARALLEL WITH DROP WORKLOAD leaf", "DROP WORKLOAD member", "DROP WORKLOAD team",
			}}},
		},
		{
			name: "a child moved away in one group and its parent dropped in the next",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{
				"CREATE OR REPLACE WORKLOAD member_child IN leaf PARALLEL WITH CREATE TABLE t (id UInt64) ENGINE = Memory",
				"DROP WORKLOAD member",
			}}},
		},
		{
			name: "PARALLEL WITH inside a comment and a quoted name",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{
				"CREATE TABLE `parallel with` (id UInt64) ENGINE = Memory /* PARALLEL WITH DROP WORKLOAD team */", "DROP WORKLOAD leaf",
			}}},
		},
		{
			name:    "an unreadable change in a run that drops nothing",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{"CREATE WORKLOAD w SETTINGS weight = now()"}}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := chworkloaddrop.Check(server, test.sources)

			c.Assert(err, qt.IsNil)
		})
	}
}

func TestCheck_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		sources []chworkloaddrop.Source
		want    chworkloaddrop.OrphanError
	}{
		{
			name:    "a parent with an unmanaged child",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{"DROP WORKLOAD team"}}},
			want:    chworkloaddrop.OrphanError{Source: "1.sql", Noun: "WORKLOAD", Name: "team", Dependents: []string{"member", "member_child"}},
		},
		{
			name:    "a parent with a descendant the migration leaves",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{"DROP WORKLOAD member", "DROP WORKLOAD member_child"}}},
			want:    chworkloaddrop.OrphanError{Source: "1.sql", Noun: "WORKLOAD", Name: "member", Dependents: []string{"member_child"}},
		},
		{
			name: "a root after part of its hierarchy",
			sources: []chworkloaddrop.Source{
				{Name: "1.sql", Statements: []string{"DROP WORKLOAD leaf"}},
				{Name: "2.sql", Statements: []string{"DROP WORKLOAD root"}},
			},
			want: chworkloaddrop.OrphanError{Source: "2.sql", Noun: "WORKLOAD", Name: "root", Dependents: []string{"member", "member_child", "team"}},
		},
		{
			name:    "a parent with a child the run created",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{"CREATE WORKLOAD fresh IN leaf", "DROP WORKLOAD leaf"}}},
			want:    chworkloaddrop.OrphanError{Source: "1.sql", Noun: "WORKLOAD", Name: "leaf", Dependents: []string{"fresh"}, Created: []string{"fresh"}},
		},
		{
			name:    "a drop on a cluster named by a string",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{"DROP WORKLOAD member ON CLUSTER '{cluster}'"}}},
			want:    chworkloaddrop.OrphanError{Source: "1.sql", Noun: "WORKLOAD", Name: "member", Dependents: []string{"member_child"}},
		},
		{
			name: "a child created on a cluster named by a string",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{
				"CREATE WORKLOAD newc ON CLUSTER '{cluster}' IN member_child", "DROP WORKLOAD member_child",
			}}},
			want: chworkloaddrop.OrphanError{Source: "1.sql", Noun: "WORKLOAD", Name: "member_child", Dependents: []string{"newc"}, Created: []string{"newc"}},
		},
		{
			name: "a parent with a held child and one the run created",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{
				"CREATE WORKLOAD in IN member", "DROP WORKLOAD member",
			}}},
			want: chworkloaddrop.OrphanError{Source: "1.sql", Noun: "WORKLOAD", Name: "member", Dependents: []string{"in", "member_child"}, Created: []string{"in"}},
		},
		{
			name:    "a resource a workload names",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{"DROP RESOURCE io"}}},
			want:    chworkloaddrop.OrphanError{Source: "1.sql", Noun: "RESOURCE", Name: "io", Dependents: []string{"team"}},
		},
		{
			name:    "a name in typographic double quotes",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{"DROP WORKLOAD \u201cmember\u201d"}}},
			want:    chworkloaddrop.OrphanError{Source: "1.sql", Noun: "WORKLOAD", Name: "member", Dependents: []string{"member_child"}},
		},
		{
			name: "a child created in a parent in typographic double quotes",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{
				"CREATE WORKLOAD \u201cfresh\u201d IN \u201cleaf\u201d", "DROP WORKLOAD leaf",
			}}},
			want: chworkloaddrop.OrphanError{Source: "1.sql", Noun: "WORKLOAD", Name: "leaf", Dependents: []string{"fresh"}, Created: []string{"fresh"}},
		},
		{
			name:    "a hexadecimal escape in a backticked name",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{"DROP WORKLOAD `\\x6dember`"}}},
			want:    chworkloaddrop.OrphanError{Source: "1.sql", Noun: "WORKLOAD", Name: "member", Dependents: []string{"member_child"}},
		},
		{
			name: "a drop a PARALLEL WITH group joins to a creation",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{
				"CREATE TABLE t (id UInt64) ENGINE = Memory PARALLEL WITH DROP WORKLOAD member",
			}}},
			want: chworkloaddrop.OrphanError{Source: "1.sql", Noun: "WORKLOAD", Name: "member", Dependents: []string{"member_child"}},
		},
		{
			name: "a parent and its child dropped in one PARALLEL WITH group",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{
				"DROP WORKLOAD member_child PARALLEL WITH DROP WORKLOAD member",
			}}},
			want: chworkloaddrop.OrphanError{Source: "1.sql", Noun: "WORKLOAD", Name: "member", Dependents: []string{"member_child"}},
		},
		{
			name: "a child a PARALLEL WITH group creates beside the parent's drop",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{
				"DROP WORKLOAD leaf PARALLEL WITH CREATE WORKLOAD fresh IN leaf",
			}}},
			want: chworkloaddrop.OrphanError{Source: "1.sql", Noun: "WORKLOAD", Name: "leaf", Dependents: []string{"fresh"}, Created: []string{"fresh"}},
		},
		{
			name: "a child moved away in the PARALLEL WITH group that drops its parent",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{
				"CREATE OR REPLACE WORKLOAD member_child IN leaf PARALLEL WITH DROP WORKLOAD member",
			}}},
			want: chworkloaddrop.OrphanError{Source: "1.sql", Noun: "WORKLOAD", Name: "member", Dependents: []string{"member_child"}},
		},
		{
			name: "a resource a PARALLEL WITH group stops naming while it drops it",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{
				"CREATE OR REPLACE WORKLOAD team IN root PARALLEL WITH DROP RESOURCE io",
			}}},
			want: chworkloaddrop.OrphanError{Source: "1.sql", Noun: "RESOURCE", Name: "io", Dependents: []string{"team"}},
		},
		{
			name:    "a nested block comment before the name",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{"DROP WORKLOAD /* a /* b */ c */ member"}}},
			want:    chworkloaddrop.OrphanError{Source: "1.sql", Noun: "WORKLOAD", Name: "member", Dependents: []string{"member_child"}},
		},
		{
			name:    "a form feed and a vertical tab as white space",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{"DROP\fWORKLOAD\vmember"}}},
			want:    chworkloaddrop.OrphanError{Source: "1.sql", Noun: "WORKLOAD", Name: "member", Dependents: []string{"member_child"}},
		},
		{
			name: "a line comment a carriage return does not end",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{
				"DROP -- leaf\rWORKLOAD leaf\nWORKLOAD member",
			}}},
			want: chworkloaddrop.OrphanError{Source: "1.sql", Noun: "WORKLOAD", Name: "member", Dependents: []string{"member_child"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := chworkloaddrop.Check(server, test.sources)

			c.Assert(err, qt.DeepEquals, &test.want)
		})
	}
}

// A statement that begins as a change to an entity and cannot be read refuses
// a run that drops one, whether the statement is the drop or a change before
// it: the check cannot say what it does.
func TestCheck_RefusesWhatItCannotRead(t *testing.T) {
	for _, test := range []struct {
		name      string
		statement string
	}{
		{name: "a drop", statement: "DROP WORKLOAD {name:Identifier}"},
		{name: "a drop in a PARALLEL WITH group", statement: "SELECT 1 PARALLEL WITH DROP WORKLOAD {name:Identifier}"},
		{name: "a block comment that never ends", statement: "DROP WORKLOAD /* a /* b */ team"},
		{name: "a creation before a drop", statement: "CREATE WORKLOAD fresh IN leaf SETTINGS weight = now()"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sources := []chworkloaddrop.Source{{Name: "2_drop.sql", Statements: []string{test.statement, "DROP WORKLOAD leaf"}}}

			err := chworkloaddrop.Check(server, sources)

			c.Assert(err, qt.ErrorIs, chworkload.ErrUnreadable)
			unreadable, ok := errors.AsType[*chworkloaddrop.UnreadableError](err)
			c.Assert(ok, qt.IsTrue)
			c.Assert(unreadable.Source, qt.Equals, "2_drop.sql")
			c.Assert(unreadable.Statement, qt.Equals, test.statement)
		})
	}
}

func TestUnreadableError_Error(t *testing.T) {
	c := qt.New(t)
	_, _, cause := chworkload.ReadChange("CREATE WORKLOAD w SETTINGS weight = now()")
	err := &chworkloaddrop.UnreadableError{Source: "2_drop.sql", Statement: "CREATE WORKLOAD w\n  SETTINGS weight = now()", Err: cause}

	c.Assert(err.Error(), qt.Equals, `2_drop.sql changes a ClickHouse workload entity in a statement Ptah cannot read, `+
		`"CREATE WORKLOAD w SETTINGS weight = now()" (cannot read the ClickHouse workload entity statement: syntax error in `+
		`workload entity statement: expected a literal as a setting value, found "now"); the run drops a workload entity, and `+
		`without reading every change Ptah cannot tell whether a drop leaves a workload without its parent, so nothing was run`)
}

func TestOrphanError_Error(t *testing.T) {
	t.Run("workload", func(t *testing.T) {
		c := qt.New(t)
		err := &chworkloaddrop.OrphanError{Source: "2_drop.sql", Noun: "WORKLOAD", Name: "team", Dependents: []string{"fresh", "member"},
			Created: []string{"fresh"}}

		c.Assert(err.Error(), qt.Equals, "2_drop.sql drops workload team while workloads remain below it at that point of the run: "+
			"fresh (created by the run), member (held by the server); ClickHouse refuses to drop a workload that has children and "+
			"runs DDL outside a transaction, so nothing was run. Drop those workloads first in the same migration, or keep team")
	})
	t.Run("resource", func(t *testing.T) {
		c := qt.New(t)
		err := &chworkloaddrop.OrphanError{Source: "2_drop.sql", Noun: "RESOURCE", Name: "io", Dependents: []string{"team"}}

		c.Assert(err.Error(), qt.Equals, "2_drop.sql drops resource io while workloads still name it in their settings at that point "+
			"of the run: team (held by the server); ClickHouse refuses the drop and runs DDL outside a transaction, so nothing was "+
			"run. Drop or replace those workloads first in the same migration, or keep io")
	})
}
