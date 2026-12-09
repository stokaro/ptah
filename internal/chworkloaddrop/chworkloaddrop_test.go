package chworkloaddrop_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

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
			name:    "statements it cannot read",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{"CREATE TABLE t (id UInt64) ENGINE = Memory", "SELECT 1"}}},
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
			want:    chworkloaddrop.OrphanError{Source: "1.sql", Noun: "WORKLOAD", Name: "leaf", Dependents: []string{"fresh"}},
		},
		{
			name:    "a resource a workload names",
			sources: []chworkloaddrop.Source{{Name: "1.sql", Statements: []string{"DROP RESOURCE io"}}},
			want:    chworkloaddrop.OrphanError{Source: "1.sql", Noun: "RESOURCE", Name: "io", Dependents: []string{"team"}},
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

func TestOrphanError_Error(t *testing.T) {
	t.Run("workload", func(t *testing.T) {
		c := qt.New(t)
		err := &chworkloaddrop.OrphanError{Source: "2_drop.sql", Noun: "WORKLOAD", Name: "team", Dependents: []string{"member", "member_child"}}

		c.Assert(err.Error(), qt.Equals, "2_drop.sql drops workload team, and the server holds workloads below it that the run does not "+
			"drop before it: member, member_child; ClickHouse refuses to drop a workload that has children and runs DDL outside a "+
			"transaction, so nothing was run. Drop those workloads first in the same migration, or keep team")
	})
	t.Run("resource", func(t *testing.T) {
		c := qt.New(t)
		err := &chworkloaddrop.OrphanError{Source: "2_drop.sql", Noun: "RESOURCE", Name: "io", Dependents: []string{"team"}}

		c.Assert(err.Error(), qt.Equals, "2_drop.sql drops resource io, and the server holds workloads that name it in their settings, "+
			"which the run does not drop or replace before it: team; ClickHouse refuses the drop and runs DDL outside a transaction, "+
			"so nothing was run. Drop or replace those workloads first in the same migration, or keep io")
	})
}
