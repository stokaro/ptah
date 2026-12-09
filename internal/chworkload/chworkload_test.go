package chworkload_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chworkload"
)

func TestParse_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		text string
		want chworkload.Statement
	}{
		{
			name: "disk resource",
			text: "CREATE RESOURCE io (WRITE DISK default, READ DISK `s3 disk`)",
			want: chworkload.Statement{Name: "io", Entity: chschema.WorkloadEntity{Resource: &chschema.Resource{Clauses: []chschema.ResourceClause{
				{Access: chschema.DiskWrite, Disk: "default"}, {Access: chschema.DiskRead, Disk: "s3 disk"},
			}}}},
		},
		{
			name: "any disk",
			text: "create resource all_io (read any disk, write any disk);",
			want: chworkload.Statement{Name: "all_io", Entity: chschema.WorkloadEntity{Resource: &chschema.Resource{Clauses: []chschema.ResourceClause{
				{Access: chschema.DiskRead}, {Access: chschema.DiskWrite},
			}}}},
		},
		{
			name: "root workload",
			text: "CREATE WORKLOAD all",
			want: chworkload.Statement{Name: "all", Entity: chschema.WorkloadEntity{Workload: &chschema.Workload{}}},
		},
		{
			name: "child with settings as the server writes them",
			text: `CREATE WORKLOAD ` + "`w odd`" + ` IN all SETTINGS weight = 1.5, max_bytes_per_second = '1Mi' FOR io -- note`,
			want: chworkload.Statement{Name: "w odd", Entity: chschema.WorkloadEntity{Workload: &chschema.Workload{Parent: "all", Settings: []chschema.WorkloadSetting{
				{Name: "weight", Value: "1.5"}, {Name: "max_bytes_per_second", Value: "'1Mi'", Resource: "io"},
			}}}},
		},
		{
			name: "string setting",
			text: "CREATE WORKLOAD w IN all SETTINGS scheduler = 'fair', priority = -1",
			want: chworkload.Statement{Name: "w", Entity: chschema.WorkloadEntity{Workload: &chschema.Workload{Parent: "all", Settings: []chschema.WorkloadSetting{
				{Name: "scheduler", Value: "'fair'"}, {Name: "priority", Value: "-1"},
			}}}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := chworkload.Parse(tt.text)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, tt.want)
		})
	}
}

func TestParse_FailurePath(t *testing.T) {
	unsupported := []struct{ name, text string }{
		{"cpu resource", "CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)"},
		{"query resource", "CREATE RESOURCE q (QUERY)"},
		{"memory resource", "CREATE RESOURCE m (MEMORY RESERVATION)"},
		{"on cluster", "CREATE WORKLOAD w ON CLUSTER c"},
		{"or replace", "CREATE OR REPLACE WORKLOAD w"},
		{"if not exists", "CREATE WORKLOAD IF NOT EXISTS w"},
	}
	for _, tt := range unsupported {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := chworkload.Parse(tt.text)
			c.Assert(err, qt.ErrorIs, chworkload.ErrUnsupportedForm)
			c.Assert(got, qt.DeepEquals, chworkload.Statement{})
		})
	}
	syntax := []struct{ name, text, want string }{
		{"not a definition", "CREATE TABLE t (x UInt8)", `.*expected RESOURCE or WORKLOAD, found "TABLE"`},
		{"empty resource", "CREATE RESOURCE r ()", `.*expected READ or WRITE in the resource definition, found "\)"`},
		{"value missing", "CREATE WORKLOAD w SETTINGS weight =", `.*expected a number or a string as the value of setting weight, found the end of the statement`},
		{"trailing text", "CREATE WORKLOAD w IN p q", `.*unexpected text after the statement, found "q"`},
		{"unterminated name", "CREATE WORKLOAD `w", `syntax error in workload entity statement at .*`},
	}
	for _, tt := range syntax {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := chworkload.Parse(tt.text)
			c.Assert(err, qt.ErrorMatches, tt.want)
			c.Assert(got, qt.DeepEquals, chworkload.Statement{})
		})
	}
}

// TestCreate_RoundTrip writes each entity and reads the statement back: the
// grammar the renderer writes is the one the reader and a declaration read.
func TestCreate_RoundTrip(t *testing.T) {
	tests := []struct {
		name   string
		entity chschema.WorkloadEntity
		want   string
	}{
		{
			name:   "resource",
			entity: chschema.WorkloadEntity{Resource: &chschema.Resource{Clauses: []chschema.ResourceClause{{Access: chschema.DiskRead, Disk: "s3-disk"}, {Access: chschema.DiskWrite}}}},
			want:   "CREATE RESOURCE `in` (READ DISK `s3-disk`, WRITE ANY DISK)",
		},
		{
			name: "workload replaced",
			entity: chschema.WorkloadEntity{Workload: &chschema.Workload{Parent: "all", Settings: []chschema.WorkloadSetting{
				{Name: "weight", Value: "3"}, {Name: "max_io_requests", Value: "10", Resource: "io"},
			}}},
			want: "CREATE WORKLOAD `in` IN all SETTINGS weight = 3, max_io_requests = 10 FOR io",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			text := chworkload.Create("in", tt.entity)
			c.Assert(text, qt.Equals, tt.want)
			parsed, err := chworkload.Parse(text)
			c.Assert(err, qt.IsNil)
			c.Assert(parsed.Entity.Same(tt.entity), qt.IsTrue)
		})
	}
}

func TestReplace(t *testing.T) {
	c := qt.New(t)
	c.Assert(chworkload.Replace("w", chschema.WorkloadEntity{Workload: &chschema.Workload{}}), qt.Equals, "CREATE OR REPLACE WORKLOAD w")
}

func TestDrop(t *testing.T) {
	c := qt.New(t)
	c.Assert(chworkload.Drop("WORKLOAD", "w-1"), qt.Equals, "DROP WORKLOAD `w-1`")
}

func TestReadChange_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		text string
		want chworkload.Change
	}{
		{name: "drop workload", text: "DROP WORKLOAD team;", want: chworkload.Change{Noun: "WORKLOAD", Name: "team", Drop: true}},
		{
			name: "conditional drop on a cluster", text: "drop resource if exists `io disk` on cluster main",
			want: chworkload.Change{Noun: "RESOURCE", Name: "io disk", Drop: true},
		},
		{
			name: "create workload", text: "-- note\nCREATE WORKLOAD leaf IN team SETTINGS max_io_requests = 5 FOR io, weight = 2 FOR io",
			want: chworkload.Change{Noun: "WORKLOAD", Name: "leaf", References: []string{"io", "team"}},
		},
		{
			name: "replace workload", text: "CREATE OR REPLACE WORKLOAD leaf IN other;",
			want: chworkload.Change{Noun: "WORKLOAD", Name: "leaf", References: []string{"other"}},
		},
		{
			name: "conditional root on a cluster", text: "CREATE WORKLOAD IF NOT EXISTS all ON CLUSTER main",
			want: chworkload.Change{Noun: "WORKLOAD", Name: "all", IfNotExists: true},
		},
		{
			name: "resource of a form the model does not hold", text: "CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)",
			want: chworkload.Change{Noun: "RESOURCE", Name: "cpu"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := chworkload.ReadChange(test.text)

			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

func TestReadChange_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		text string
	}{
		{name: "another statement", text: "DROP TABLE team"},
		{name: "a table named like a workload", text: "CREATE TABLE workload (id UInt64) ENGINE = Memory"},
		{name: "or without replace", text: "CREATE OR WORKLOAD team"},
		{name: "if without exists", text: "DROP WORKLOAD IF team"},
		{name: "if not on a drop", text: "DROP WORKLOAD IF NOT EXISTS team"},
		{name: "no name", text: "DROP WORKLOAD"},
		{name: "on without cluster", text: "DROP WORKLOAD team ON main"},
		{name: "workload body out of grammar", text: "CREATE WORKLOAD team SETTINGS weight = now()"},
		{name: "unterminated comment", text: "DROP WORKLOAD team /* left open"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := chworkload.ReadChange(test.text)

			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.DeepEquals, chworkload.Change{})
		})
	}
}
