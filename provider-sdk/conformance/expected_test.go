package conformance_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/protobuf/proto"

	"ptah.run/provider-sdk/conformance"
	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// createNotesReply is the rendering of createNotes.
func createNotesReply() *protocol.RenderResult {
	return &protocol.RenderResult{Complete: true, Units: []*protocol.Unit{{ChangeId: "create", Body: &protocol.Unit_Sql{Sql: "CREATE TABLE notes (id INTEGER)"}}}}
}

// notesAsRead is the table of createNotes as a host that lists every two-way
// feature reads it. It names no database and no display name, which are not
// compared.
func notesAsRead() *protocol.Table {
	identity := &protocol.Reference{Engine: memoryEngine, Kind: "table", Name: "notes"}
	return memoryRead{observed: true, unique: true}.table(identity, []*protocol.Column{{Name: "id", Type: "INTEGER", Nullable: true}})
}

// expecting is memoryConfig with the reply of its rendering and the table of
// its change stated.
func expecting(target conformance.Target, name string) conformance.Config {
	config := memoryConfig(target, name)
	config.Calls[0].Reply = createNotesReply()
	config.Live.Changes[0].Tables = []*protocol.Table{notesAsRead()}
	return config
}

func TestCheck_ExpectedReplies_HappyPath(t *testing.T) {
	c := qt.New(t)
	target := conformance.InProcess(newMemoryProvider(memoryDefects{}).server())

	report, err := conformance.Check(c.Context(), expecting(target, "expected"))

	c.Assert(err, qt.IsNil)
	assertConforms(c, report)
}

// A read that is wrong in the same way each time is found by the table the
// author expects, and by nothing else.
func TestCheck_ExpectedTables_FailurePath(t *testing.T) {
	c := qt.New(t)
	memory := newMemoryProvider(memoryDefects{readsText: true})

	expected, err := conformance.Check(c.Context(), expecting(conformance.InProcess(memory.server()), "expected"))
	c.Assert(err, qt.IsNil)
	silent, err := conformance.Check(c.Context(), memoryConfig(conformance.InProcess(memory.server()), "silent"))
	c.Assert(err, qt.IsNil)

	c.Assert(expected.Failures(), qt.DeepEquals, []conformance.Result{{ID: "live.changes.notes", Status: conformance.Failed,
		Detail: `after the change, table "notes" is not the expected one: columns[0].observed.data_type is "TEXT", not "INTEGER"`}})
	c.Assert(silent.Err(), qt.IsNil)
}

// Each row changes the expectation in one way, and the report says where the
// answer differs first.
func TestCheck_ExpectationDiffers_FailurePath(t *testing.T) {
	sql := func(text string) *protocol.Unit {
		return &protocol.Unit{ChangeId: "create", Body: &protocol.Unit_Sql{Sql: text}}
	}
	other := notesAsRead()
	other.Identity.Name, other.Identity.Schema = "other", "app"
	nullable := notesAsRead()
	nullable.Columns[0].Observed.IsNullable = "NO"
	wider := notesAsRead()
	wider.Columns = append(wider.Columns, &protocol.Column{Name: "body"})
	for _, test := range []struct {
		name  string
		reply *protocol.RenderResult
		table *protocol.Table
		id    string
		want  string
	}{
		{name: "another statement", reply: &protocol.RenderResult{Complete: true, Units: []*protocol.Unit{sql("CREATE TABLE notes ()")}}, table: notesAsRead(), id: "calls.render-create",
			want: `the reply is not the expected one: units[0].sql is "CREATE TABLE notes (id INTEGER)", not "CREATE TABLE notes ()"`},
		{name: "one unit more", reply: &protocol.RenderResult{Complete: true, Units: append(createNotesReply().Units, sql("x"))}, table: notesAsRead(), id: "calls.render-create",
			want: "the reply is not the expected one: units has 1 entries, not 2"},
		{name: "an unset field", reply: &protocol.RenderResult{Units: createNotesReply().Units}, table: notesAsRead(), id: "calls.render-create",
			want: "the reply is not the expected one: complete is true, not false"},
		{name: "a table the read does not hold", reply: createNotesReply(), table: other, id: "live.changes.notes",
			want: `after the change, the read has no table "other" in schema "app"; it holds "notes"`},
		{name: "a column of another nullability", reply: createNotesReply(), table: nullable, id: "live.changes.notes",
			want: `after the change, table "notes" is not the expected one: columns[0].observed.is_nullable is "YES", not "NO"`},
		{name: "a column the read leaves out", reply: createNotesReply(), table: wider, id: "live.changes.notes",
			want: `after the change, table "notes" is not the expected one: columns has 1 entries, not 2`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			config := expecting(conformance.InProcess(newMemoryProvider(memoryDefects{}).server()), "differs")
			config.Calls[0].Reply = test.reply
			config.Live.Changes[0].Tables = []*protocol.Table{test.table}

			report, err := conformance.Check(c.Context(), config)

			c.Assert(err, qt.IsNil)
			c.Assert(report.Failures(), qt.DeepEquals, []conformance.Result{{ID: test.id, Status: conformance.Failed, Detail: test.want}})
		})
	}
}

// An expectation no answer can meet is an error of the configuration.
func TestCheck_ExpectationConfig_FailurePath(t *testing.T) {
	target := conformance.InProcess(newMemoryProvider(memoryDefects{}).server())
	render := &protocol.RenderRequest{Engine: memoryEngine}
	for _, test := range []struct {
		name string
		call conformance.Call
		live *conformance.Live
		want string
	}{
		{name: "a refused call", call: conformance.Call{Name: "render", Request: render, Refused: true, Reply: createNotesReply()},
			want: `.*call render expects both a refusal and a reply`},
		{name: "the message of another RPC", call: conformance.Call{Name: "render", Request: render, Reply: &protocol.SQLAnalysis{}},
			want: `.*call render expects a SQLAnalysis, and Render answers with a RenderResult`},
		{name: "a table without a name", call: conformance.Call{Name: "render", Request: render},
			live: &conformance.Live{Address: "memory:///x", Changes: []conformance.Change{{Name: "notes", Tables: []*protocol.Table{{}}}}},
			want: `.*change notes expects a table without a name`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			report, err := conformance.Check(c.Context(), conformance.Config{Target: target, ProviderID: memoryProviderID, Calls: []conformance.Call{test.call}, Live: test.live})
			c.Assert(err, qt.ErrorIs, conformance.ErrConfig)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(report, qt.IsNil)
		})
	}
}

// The suite changes neither an expectation nor a request of its caller.
func TestCheck_LeavesTheExpectationAlone(t *testing.T) {
	c := qt.New(t)
	config := expecting(conformance.InProcess(newMemoryProvider(memoryDefects{}).server()), "untouched")
	config.Live.Changes[0].Tables[0].Identity.Database = "another"
	before := proto.CloneOf(config.Live.Changes[0].Tables[0])

	report, err := conformance.Check(c.Context(), config)

	c.Assert(err, qt.IsNil)
	c.Assert(report.Err(), qt.IsNil)
	c.Assert(proto.Equal(config.Live.Changes[0].Tables[0], before), qt.IsTrue)
}
