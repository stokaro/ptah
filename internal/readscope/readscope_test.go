package readscope_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/objectidentity"
	"ptah.run/internal/readscope"
)

func TestIsAuthored(t *testing.T) {
	tests := []struct {
		name   string
		ctx    context.Context
		wanted bool
	}{
		{name: "a run that says nothing", ctx: t.Context(), wanted: false},
		{name: "a run that left a kind out", ctx: readscope.Without(t.Context(), readscope.Views), wanted: false},
		{name: "a read of what the run created", ctx: readscope.Authored(t.Context()), wanted: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(readscope.IsAuthored(test.ctx), qt.Equals, test.wanted)
		})
	}
}

// A read is written as a snapshot only when the run says so; an authored
// read of a dev database is not a snapshot by itself.
func TestIsSnapshot(t *testing.T) {
	tests := []struct {
		name   string
		ctx    context.Context
		wanted bool
	}{
		{name: "a run that says nothing", ctx: t.Context(), wanted: false},
		{name: "a read of what the run created", ctx: readscope.Authored(t.Context()), wanted: false},
		{name: "a read written as a snapshot", ctx: readscope.Snapshot(readscope.Authored(t.Context())), wanted: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(readscope.IsSnapshot(test.ctx), qt.Equals, test.wanted)
		})
	}
}

// LeaveOut answers true for an object ctx says the server held, and the
// record names each such object once, in the order the read met it.
func TestLeaveOut(t *testing.T) {
	c := qt.New(t)
	all := objectidentity.ID{Kind: "ptah.run/clickhouse/workload-entity", Name: objectidentity.Part{Source: "all", Normalized: "all"}}
	io := objectidentity.ID{Kind: "ptah.run/clickhouse/workload-entity", Name: objectidentity.Part{Source: "io", Normalized: "io"}}
	built := objectidentity.ID{Kind: "ptah.run/clickhouse/workload-entity", Name: objectidentity.Part{Source: "built", Normalized: "built"}}
	ctx, record := readscope.Held(t.Context(), []objectidentity.ID{all, io})

	answers := []bool{
		readscope.LeaveOut(ctx, io), readscope.LeaveOut(ctx, built), readscope.LeaveOut(ctx, all), readscope.LeaveOut(ctx, io),
		readscope.LeaveOut(t.Context(), all),
	}

	c.Assert(answers, qt.DeepEquals, []bool{true, false, true, true, false})
	c.Assert(record.LeftOut(), qt.DeepEquals, []objectidentity.ID{io, all})
}

// A record no read was told about names nothing.
func TestHeldObjectsLeftOut_NilRecord(t *testing.T) {
	c := qt.New(t)
	var record *readscope.HeldObjects

	c.Assert(record.LeftOut(), qt.IsNil)
}

func TestIsBuilt(t *testing.T) {
	tests := []struct {
		name   string
		ctx    context.Context
		wanted bool
	}{
		{name: "a run that says nothing", ctx: t.Context(), wanted: false},
		{name: "a run that names every schema", ctx: readscope.Qualified(t.Context()), wanted: false},
		{name: "a database the run built", ctx: readscope.Built(t.Context()), wanted: true},
		{name: "a read of what the run created", ctx: readscope.Authored(t.Context()), wanted: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(readscope.IsBuilt(test.ctx), qt.Equals, test.wanted)
		})
	}
}

// A database the run built is read whole: [readscope.Built] leaves out no
// kind and keeps every object a selector keeps, where [readscope.Authored]
// keeps every object.
func TestBuilt_ReadsTheWholeDatabase(t *testing.T) {
	c := qt.New(t)
	ctx := readscope.Built(t.Context())
	c.Assert(readscope.IsAuthored(ctx), qt.IsFalse)
	c.Assert(readscope.Needs(ctx, readscope.Events), qt.IsTrue)
}

func TestIsQualified(t *testing.T) {
	tests := []struct {
		name   string
		ctx    context.Context
		wanted bool
	}{
		{name: "a run that says nothing", ctx: t.Context(), wanted: false},
		{name: "a run that left a kind out", ctx: readscope.Without(t.Context(), readscope.Views), wanted: false},
		{name: "a read of what the run created", ctx: readscope.Authored(t.Context()), wanted: false},
		{name: "a run that names every schema", ctx: readscope.Qualified(t.Context()), wanted: true},
		{
			name:   "a kind left out after the run named every schema",
			ctx:    readscope.Without(readscope.Qualified(t.Context()), readscope.Views),
			wanted: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(readscope.IsQualified(test.ctx), qt.Equals, test.wanted)
		})
	}
}

func TestIsUnqualifiedCurrent(t *testing.T) {
	c := qt.New(t)

	c.Assert(readscope.IsUnqualifiedCurrent(t.Context()), qt.IsFalse)
	c.Assert(readscope.IsUnqualifiedCurrent(readscope.UnqualifiedCurrent(t.Context())), qt.IsTrue)
}

func TestNeeds(t *testing.T) {
	tests := []struct {
		name   string
		ctx    context.Context
		kind   readscope.Kind
		wanted bool
	}{
		{
			name:   "a run that says nothing needs every kind",
			ctx:    t.Context(),
			kind:   readscope.Triggers,
			wanted: true,
		},
		{
			name:   "a kind the run left out",
			ctx:    readscope.Without(t.Context(), readscope.Triggers),
			kind:   readscope.Triggers,
			wanted: false,
		},
		{
			name:   "a kind the run did not leave out",
			ctx:    readscope.Without(t.Context(), readscope.Triggers),
			kind:   readscope.Routines,
			wanted: true,
		},
		{
			name:   "a second call adds to the first",
			ctx:    readscope.Without(readscope.Without(t.Context(), readscope.Triggers), readscope.Routines),
			kind:   readscope.Triggers,
			wanted: false,
		},
		{
			name:   "leaving nothing out leaves the context as it was",
			ctx:    readscope.Without(t.Context()),
			kind:   readscope.Views,
			wanted: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(readscope.Needs(test.ctx, test.kind), qt.Equals, test.wanted)
		})
	}
}

// readOfThree is a read of one table and the two triggers on it.
var readOfThree = readscope.Read{Dialect: "mysql", Current: "app", Objects: []readscope.Object{
	{Kind: readscope.Triggers, Table: "t", Name: "keep"},
	{Kind: readscope.Triggers, Table: "t", Name: "drop"},
	{Kind: readscope.Tables, Name: "t"},
}}

// leaves returns a selector that keeps every object but the one named name.
func leaves(name string) readscope.Selector {
	return func(read readscope.Read) []bool {
		kept := make([]bool, len(read.Objects))
		for index, object := range read.Objects {
			kept[index] = object.Name != name
		}
		return kept
	}
}

func TestKeeps(t *testing.T) {
	tests := []struct {
		name   string
		ctx    context.Context
		wanted []bool
	}{
		{name: "a run that says nothing keeps every object", ctx: t.Context(), wanted: []bool{true, true, true}},
		{name: "a nil selector says nothing", ctx: readscope.Selecting(t.Context(), nil), wanted: []bool{true, true, true}},
		{
			name:   "an object the selector leaves out",
			ctx:    readscope.Selecting(t.Context(), leaves("drop")),
			wanted: []bool{true, false, true},
		},
		{
			name:   "a second selector leaves out more",
			ctx:    readscope.Selecting(readscope.Selecting(t.Context(), leaves("drop")), leaves("keep")),
			wanted: []bool{false, false, true},
		},
		{
			name:   "a read of what the run created keeps every object",
			ctx:    readscope.Authored(readscope.Selecting(t.Context(), leaves("drop"))),
			wanted: []bool{true, true, true},
		},
		{
			name: "an answer too short keeps the objects it does not reach",
			ctx: readscope.Selecting(t.Context(), func(readscope.Read) []bool {
				return []bool{false}
			}),
			wanted: []bool{false, true, true},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(readscope.Keeps(test.ctx, readOfThree), qt.DeepEquals, test.wanted)
		})
	}
}

// A selector sees the read it is asked about.
func TestKeeps_PassesTheRead(t *testing.T) {
	c := qt.New(t)
	var seen readscope.Read
	ctx := readscope.Selecting(t.Context(), func(read readscope.Read) []bool {
		seen = read
		return nil
	})

	readscope.Keeps(ctx, readOfThree)

	c.Assert(seen, qt.DeepEquals, readOfThree)
}

// TestKeeps_AsksTheSelectorsWhereADevDatabaseNamesObjectsAlike leaves an object
// out of a read of what the run created, on an engine whose dev database names
// its objects as the target does.
func TestKeeps_AsksTheSelectorsWhereADevDatabaseNamesObjectsAlike(t *testing.T) {
	c := qt.New(t)
	read := readOfThree
	read.DevNamesMatch = true
	ctx := readscope.Authored(readscope.Selecting(t.Context(), leaves("drop")))

	c.Assert(readscope.Keeps(ctx, read), qt.DeepEquals, []bool{true, false, true})
}

// TestReport marks a read nothing is written from, beside what the context
// already says.
func TestReport(t *testing.T) {
	c := qt.New(t)

	ctx := readscope.Report(readscope.Without(t.Context(), readscope.Views))

	c.Assert(readscope.IsReport(t.Context()), qt.IsFalse)
	c.Assert(readscope.IsReport(ctx), qt.IsTrue)
	c.Assert(readscope.Needs(ctx, readscope.Views), qt.IsFalse)
}
