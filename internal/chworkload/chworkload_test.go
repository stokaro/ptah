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
		{
			// The server writes a keyword name bare in create_query, measured
			// on 26.11.9.
			name: "keywords as names, as the server writes them",
			text: "CREATE WORKLOAD in IN if SETTINGS max_io_requests = 10 FOR disk # comment",
			want: chworkload.Statement{Name: "in", Entity: chschema.WorkloadEntity{Workload: &chschema.Workload{Parent: "if", Settings: []chschema.WorkloadSetting{
				{Name: "max_io_requests", Value: "10", Resource: "disk"},
			}}}},
		},
		{
			name: "names in typographic quotes and an exponent with a sign",
			text: "CREATE WORKLOAD \u201cw\u201d IN \u201call\u201d SETTINGS weight = 1.5e-3, priority = .5",
			want: chworkload.Statement{Name: "w", Entity: chschema.WorkloadEntity{Workload: &chschema.Workload{Parent: "all", Settings: []chschema.WorkloadSetting{
				{Name: "weight", Value: "1.5e-3"}, {Name: "priority", Value: ".5"},
			}}}},
		},
		{
			name: "a resource and a disk named by keywords",
			text: "CREATE RESOURCE disk (READ DISK any, WRITE ANY DISK)",
			want: chworkload.Statement{Name: "disk", Entity: chschema.WorkloadEntity{Resource: &chschema.Resource{Clauses: []chschema.ResourceClause{
				{Access: chschema.DiskRead, Disk: "any"}, {Access: chschema.DiskWrite},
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
			name: "drop on a cluster named by a string", text: "DROP WORKLOAD parent ON CLUSTER '{cluster}'",
			want: chworkload.Change{Noun: "WORKLOAD", Name: "parent", Drop: true},
		},
		{
			name: "create on a cluster named by a string", text: "CREATE WORKLOAD newc ON CLUSTER 'default' IN child",
			want: chworkload.Change{Noun: "WORKLOAD", Name: "newc", References: []string{"child"}},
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
		{
			name: "keywords as names", text: "CREATE OR REPLACE WORKLOAD in IN all SETTINGS max_io_requests = 10 FOR disk, weight = 2 FOR for",
			want: chworkload.Change{Noun: "WORKLOAD", Name: "in", References: []string{"all", "disk", "for"}},
		},
		{
			name: "a resource named by a keyword", text: "CREATE RESOURCE disk (READ DISK default, WRITE DISK default)",
			want: chworkload.Change{Noun: "RESOURCE", Name: "disk"},
		},
		{name: "a workload named if", text: "DROP WORKLOAD if", want: chworkload.Change{Noun: "WORKLOAD", Name: "if", Drop: true}},
		{name: "a conditional drop of a workload named if", text: "DROP WORKLOAD IF EXISTS if", want: chworkload.Change{Noun: "WORKLOAD", Name: "if", Drop: true}},
		{
			name: "a name in typographic double quotes", text: "DROP WORKLOAD \u201cp\u201d",
			want: chworkload.Change{Noun: "WORKLOAD", Name: "p", Drop: true},
		},
		{
			name: "a child and a parent in typographic double quotes", text: "CREATE WORKLOAD \u201cw\u201d IN \u201cp\u201d",
			want: chworkload.Change{Noun: "WORKLOAD", Name: "w", References: []string{"p"}},
		},
		{
			name: "a hexadecimal escape in a backticked name", text: "DROP WORKLOAD `\\x70`",
			want: chworkload.Change{Noun: "WORKLOAD", Name: "p", Drop: true},
		},
		{
			name: "a hexadecimal escape in a double-quoted name", text: `DROP WORKLOAD "\x70"`,
			want: chworkload.Change{Noun: "WORKLOAD", Name: "p", Drop: true},
		},
		{
			name: "a nested block comment", text: "DROP WORKLOAD /* a /* b */ c */ p",
			want: chworkload.Change{Noun: "WORKLOAD", Name: "p", Drop: true},
		},
		{
			name: "a form feed and a vertical tab", text: "DROP\fWORKLOAD\vp",
			want: chworkload.Change{Noun: "WORKLOAD", Name: "p", Drop: true},
		},
		{
			name: "a line comment a carriage return does not end", text: "DROP -- x\rWORKLOAD q\nWORKLOAD p",
			want: chworkload.Change{Noun: "WORKLOAD", Name: "p", Drop: true},
		},
		{
			name: "every literal the server reads as a value", text: "CREATE WORKLOAD w SETTINGS a = +2, b = -1, c = 0x10, d = 1_000, e = 2e6, " +
				"f = 2000000., g = 'x', h = TRUE, i = null, `j` = 3 FOR io # trailing comment",
			want: chworkload.Change{Noun: "WORKLOAD", Name: "w", References: []string{"io"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok, err := chworkload.ReadChange(test.text)

			c.Assert(err, qt.IsNil)
			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// Statements that change no workload entity are not read, and no error says
// they could not be.
func TestReadChange_OtherStatements(t *testing.T) {
	for _, text := range []string{
		"DROP TABLE team",
		"CREATE TABLE workload (id UInt64) ENGINE = Memory",
		"CREATE OR WORKLOAD team",
		"SELECT 1",
	} {
		t.Run(text, func(t *testing.T) {
			c := qt.New(t)

			got, ok, err := chworkload.ReadChange(text)

			c.Assert(err, qt.IsNil)
			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.DeepEquals, chworkload.Change{})
		})
	}
}

// A statement that begins as a change to an entity and cannot be read is
// reported as such, with the form its head names.
func TestReadChange_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		text string
		want chworkload.Change
	}{
		{name: "no name", text: "DROP WORKLOAD", want: chworkload.Change{Noun: "WORKLOAD", Drop: true}},
		{name: "a conditional drop with no name", text: "DROP WORKLOAD IF EXISTS", want: chworkload.Change{Noun: "WORKLOAD", Drop: true}},
		{name: "if not on a drop", text: "DROP WORKLOAD IF NOT EXISTS team", want: chworkload.Change{Noun: "WORKLOAD", Drop: true}},
		{name: "if not exists after or replace", text: "CREATE OR REPLACE WORKLOAD IF NOT EXISTS team", want: chworkload.Change{Noun: "WORKLOAD"}},
		{name: "on without cluster", text: "DROP WORKLOAD team ON main", want: chworkload.Change{Noun: "WORKLOAD", Drop: true}},
		{name: "a cluster named by a number", text: "DROP WORKLOAD team ON CLUSTER 123", want: chworkload.Change{Noun: "WORKLOAD", Drop: true}},
		{name: "text after a drop", text: "DROP WORKLOAD team SYNC", want: chworkload.Change{Noun: "WORKLOAD", Drop: true}},
		{
			name: "statements run in parallel", text: "DROP WORKLOAD a PARALLEL WITH DROP WORKLOAD b",
			want: chworkload.Change{Noun: "WORKLOAD", Drop: true},
		},
		{name: "a value no literal", text: "CREATE WORKLOAD team SETTINGS weight = now()", want: chworkload.Change{Noun: "WORKLOAD"}},
		{name: "a resource left open", text: "CREATE RESOURCE io (READ DISK d", want: chworkload.Change{Noun: "RESOURCE"}},
		{name: "unterminated comment", text: "DROP WORKLOAD team /* left open", want: chworkload.Change{Noun: "WORKLOAD", Drop: true}},
		{
			name: "a nested comment left open", text: "DROP WORKLOAD /* a /* b */ team",
			want: chworkload.Change{Noun: "WORKLOAD", Drop: true},
		},
		{name: "a typographic quote left open", text: "DROP WORKLOAD \u201cteam", want: chworkload.Change{Noun: "WORKLOAD", Drop: true}},
		{name: "an escape the server refuses", text: "DROP WORKLOAD `\\xZZ`", want: chworkload.Change{Noun: "WORKLOAD", Drop: true}},
		{name: "a query parameter as the name", text: "DROP WORKLOAD {name:Identifier}", want: chworkload.Change{Noun: "WORKLOAD", Drop: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok, err := chworkload.ReadChange(test.text)

			c.Assert(err, qt.ErrorIs, chworkload.ErrUnreadable)
			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// A PARALLEL WITH group runs its statements at once, so each is read alone;
// the words split nothing inside parentheses, a comment or a quoted name, and
// a comment may stand between them.
func TestParallelStatements(t *testing.T) {
	tests := []struct {
		name, text string
		want       []string
	}{
		{"no group", "DROP WORKLOAD p", []string{"DROP WORKLOAD p"}},
		{
			"a creation and a drop", "CREATE TABLE t (id UInt64) ENGINE = Memory PARALLEL WITH DROP WORKLOAD p",
			[]string{"CREATE TABLE t (id UInt64) ENGINE = Memory ", " DROP WORKLOAD p"},
		},
		{"three statements, a comment between the words", "A parallel /* c */ with B PARALLEL WITH C", []string{"A ", " B ", " C"}},
		{"inside parentheses", "SELECT (1 PARALLEL WITH 2)", []string{"SELECT (1 PARALLEL WITH 2)"}},
		{"inside a comment", "SELECT 1 /* PARALLEL WITH DROP WORKLOAD p */", []string{"SELECT 1 /* PARALLEL WITH DROP WORKLOAD p */"}},
		{"a quoted name", "SELECT `parallel` with", []string{"SELECT `parallel` with"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chworkload.ParallelStatements(test.text), qt.DeepEquals, test.want)
		})
	}
}
