package chcollection_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chcollection"
)

const secret = "hunter2"

func declared(items ...chcollection.Item) *chcollection.Desired {
	return &chcollection.Desired{Items: items}
}

// shows is a server that shows the value text, and hides a server that does
// not.
func shows(text string) chcollection.Matcher {
	return func(declared string) (bool, bool) { return declared == text, true }
}

func hides(string) (same, known bool) { return false, false }

func request(desired, current []schemaext.Object, unread ...schemaext.SubjectCoverage) schemaext.ObjectComparisonRequest {
	return schemaext.ObjectComparisonRequest{
		Target: platform.ClickHouse, Identifiers: identifier.ForDialect(platform.ClickHouse), Kinds: []schemaext.Kind{chcollection.Kind},
		Desired: schemaext.ObjectState{Objects: must.Must(schemaext.NewObjects(desired...))},
		Current: schemaext.ObjectState{Objects: must.Must(schemaext.NewObjects(current...)),
			Coverage: must.Must(chcollection.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, unread))},
	}
}

func compare(c *qt.C, desired *chcollection.Desired, current *chcollection.Observed) schemaext.ObjectComparisonResult {
	c.Helper()
	result, err := chcollection.CompareService{}.CompareObjects(c.Context(), request(
		[]schemaext.Object{must.Must(chcollection.DesiredObject("db", desired))}, []schemaext.Object{must.Must(chcollection.ObservedObject("db", current))}))
	c.Assert(err, qt.IsNil)
	return result
}

// statements plans changes and renders each step in plan order, its notes
// before it.
func statements(c *qt.C, changes []schemaext.ChangeRecord) []string {
	c.Helper()
	planned, err := chcollection.PlanService{}.PlanFeatures(c.Context(), featureplan.Request{Target: platform.ClickHouse, Changes: changes})
	c.Assert(err, qt.IsNil)
	registry := must.Must(renderer.NewExtensions(chcollection.Handlers()...))
	var rendered []string
	for _, contribution := range planned.Contributions {
		for _, step := range contribution.Steps {
			written, err := registry.Render(renderer.ExtensionContext{Target: platform.ClickHouse}, ast.StatementExtension, step.Payload.Payload)
			c.Assert(err, qt.IsNil)
			rendered = append(append(rendered, step.Payload.Notes...), written...)
		}
	}
	return rendered
}

func TestCompareObjects_Change(t *testing.T) {
	tests := []struct {
		name     string
		declared *chcollection.Desired
		held     *chcollection.Observed
		want     []string
	}{
		{
			name:     "a value that differs",
			declared: declared(chcollection.NewItem("host", "h"), chcollection.NewItem("password", secret)),
			held:     &chcollection.Observed{Items: []chcollection.Held{chcollection.NewHeld("host", nil, shows("h")), chcollection.NewHeld("password", nil, shows("old"))}},
			want:     []string{"ALTER NAMED COLLECTION db SET password = $PTAH_SECRET_COLLECTION_DB_PASSWORD;"},
		},
		{
			name:     "keys added and taken out, each in a statement of its own",
			declared: declared(chcollection.NewItem("host", "h"), chcollection.NewItem("user", "$PTAH_SECRET_USER")),
			held:     &chcollection.Observed{Items: []chcollection.Held{chcollection.NewHeld("host", nil, shows("h")), chcollection.NewHeld("port", nil, nil), chcollection.NewHeld("set", nil, nil)}},
			want:     []string{"ALTER NAMED COLLECTION db SET user = $PTAH_SECRET_USER;", "ALTER NAMED COLLECTION db DELETE port, `set`;"},
		},
		{
			name:     "a flag that differs",
			declared: declared(chcollection.Item{Key: "host", Overridable: new(false)}, chcollection.Item{Key: "port", Overridable: new(true)}),
			held:     &chcollection.Observed{Items: []chcollection.Held{chcollection.NewHeld("host", new(true), nil), chcollection.NewHeld("port", new(true), nil)}},
			want:     []string{"ALTER NAMED COLLECTION db SET host = $PTAH_SECRET_COLLECTION_DB_HOST NOT OVERRIDABLE;"},
		},
		{
			name:     "a key beside a value the server hides",
			declared: declared(chcollection.NewItem("password", secret), chcollection.NewItem("user", "u")),
			held:     &chcollection.Observed{Items: []chcollection.Held{chcollection.NewHeld("password", nil, hides)}},
			want: []string{
				"Named collection db: the server does not show this account the values of password, so Ptah leaves them as they are; write a new value with ALTER NAMED COLLECTION in a migration.",
				"ALTER NAMED COLLECTION db SET user = $PTAH_SECRET_COLLECTION_DB_USER;",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result := compare(c, test.declared, test.held)
			c.Assert(result.Undecided, qt.HasLen, 0)
			c.Assert(statements(c, result.Changes), qt.DeepEquals, test.want)
		})
	}
}

func TestCompareObjects_NoChange(t *testing.T) {
	tests := []struct {
		name      string
		declared  *chcollection.Desired
		held      *chcollection.Observed
		undecided []string
	}{
		{name: "the same value", declared: declared(chcollection.NewItem("k", secret)), held: &chcollection.Observed{Items: []chcollection.Held{chcollection.NewHeld("k", nil, shows(secret))}}},
		{name: "a value in a variable", declared: declared(chcollection.NewItem("k", "$PTAH_SECRET_K")), held: &chcollection.Observed{Items: []chcollection.Held{chcollection.NewHeld("k", nil, hides)}}},
		{name: "a flag the declaration leaves out", declared: declared(chcollection.NewItem("k", secret)), held: &chcollection.Observed{Items: []chcollection.Held{chcollection.NewHeld("k", new(false), shows(secret))}}},
		{
			name: "a value the server hides", declared: declared(chcollection.NewItem("k", secret)),
			held:      &chcollection.Observed{Items: []chcollection.Held{chcollection.NewHeld("k", nil, hides)}},
			undecided: []string{"the server does not show this account the values of k, so Ptah leaves them as they are; write a new value with ALTER NAMED COLLECTION in a migration"},
		},
		{
			name: "a flag the release does not show", declared: declared(chcollection.Item{Key: "k", Overridable: new(false)}),
			held:      &chcollection.Observed{Flagless: true, Items: []chcollection.Held{chcollection.NewHeld("k", nil, hides)}},
			undecided: []string{"this release of ClickHouse does not show whether the keys k are overridable"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result := compare(c, test.declared, test.held)
			c.Assert(result.Changes, qt.HasLen, 0)
			var reasons []string
			for _, undecided := range result.Undecided {
				reasons = append(reasons, undecided.Reason)
				c.Assert(undecided.Partial, qt.IsTrue)
			}
			c.Assert(reasons, qt.DeepEquals, test.undecided)
		})
	}
}

// Two declarations, such as two schema files, are compared by what they state:
// the value, or the variable that holds it. No server hides either.
func TestCompareObjects_TwoDeclarations(t *testing.T) {
	const written = "ALTER NAMED COLLECTION db SET k = $PTAH_SECRET_COLLECTION_DB_K;"
	tests := []struct {
		name     string
		from, to chcollection.Item
		want     []string
	}{
		{"another value", chcollection.NewItem("k", "old"), chcollection.NewItem("k", secret), []string{written}},
		{"one value", chcollection.NewItem("k", secret), chcollection.NewItem("k", secret), make([]string, 0)},
		{"a variable for a value", chcollection.NewItem("k", secret), chcollection.NewItem("k", "$PTAH_SECRET_K"), []string{"ALTER NAMED COLLECTION db SET k = $PTAH_SECRET_K;"}},
		{"a value for a variable", chcollection.NewItem("k", "$PTAH_SECRET_K"), chcollection.NewItem("k", secret), []string{written}},
		{"one variable", chcollection.NewItem("k", "$PTAH_SECRET_K"), chcollection.NewItem("k", "$PTAH_SECRET_K"), make([]string, 0)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result := compare(c, declared(test.to), declared(test.from).Observed())

			c.Assert(result.Undecided, qt.HasLen, 0)
			c.Assert(append(make([]string, 0), statements(c, result.Changes)...), qt.DeepEquals, test.want)
		})
	}
}

// read is the collection of a server that answers matches about the value of k, as
// the desired side of a comparison, which a diff to a database has.
func read(matches chcollection.Matcher) *chcollection.Desired {
	return (&chcollection.Observed{Items: []chcollection.Held{chcollection.NewHeld("k", nil, matches)}}).Desired()
}

// A diff from a schema file to a database finds what the diff the other way finds:
// the server is asked about the value the file states, whichever side it is on.
func TestCompareObjects_ToAServer(t *testing.T) {
	hidden := []string{"the server does not show this account the values of k, so Ptah leaves them as they are; write a new value with ALTER NAMED COLLECTION in a migration"}
	tests := []struct {
		name      string
		from      chcollection.Item
		matches   chcollection.Matcher
		want      []string
		undecided []string
	}{
		{name: "the same value", from: chcollection.NewItem("k", secret), matches: shows(secret)},
		{name: "another value", from: chcollection.NewItem("k", "old"), matches: shows(secret), want: []string{"ALTER NAMED COLLECTION db SET k = $PTAH_SECRET_COLLECTION_DB_K;"}},
		{name: "a hidden value", from: chcollection.NewItem("k", secret), matches: hides, undecided: hidden},
		{name: "a read without the means to compare", from: chcollection.NewItem("k", secret), undecided: hidden},
		{name: "a variable", from: chcollection.NewItem("k", "$PTAH_SECRET_K"), matches: shows(secret)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result := compare(c, read(test.matches), declared(test.from).Observed())

			c.Assert(statements(c, result.Changes), qt.DeepEquals, test.want)
			var reasons []string
			for _, undecided := range result.Undecided {
				reasons = append(reasons, undecided.Reason)
			}
			c.Assert(reasons, qt.DeepEquals, test.undecided)
		})
	}
}

// Every value the comparison says nothing about is unstated, on whichever side of
// it the server is, and no other value is.
func TestUnstated(t *testing.T) {
	const (
		variable = "the schema names an environment variable in place of the value, so only the key was compared; write a new value with ALTER NAMED COLLECTION in a migration"
		servers  = "Ptah reads no value from a server, so only the key was compared; write a new value with ALTER NAMED COLLECTION in a migration"
	)
	byVariable, byValue := declared(chcollection.NewItem("k", "$PTAH_SECRET_K")), declared(chcollection.NewItem("k", secret))
	held := &chcollection.Observed{Items: []chcollection.Held{chcollection.NewHeld("k", nil, hides)}}
	tests := []struct {
		name    string
		desired *chcollection.Desired
		current *chcollection.Observed
		want    []schemaext.UnstatedPart
	}{
		{"a variable to a server", byVariable, held, []schemaext.UnstatedPart{{Label: "named collection value", Name: "k", Reason: variable}}},
		{"a server to a variable", read(shows(secret)), byVariable.Observed(), []schemaext.UnstatedPart{{Label: "named collection value", Name: "k", Reason: variable}}},
		{"two servers", read(shows(secret)), held, []schemaext.UnstatedPart{{Label: "named collection value", Name: "k", Reason: servers}}},
		{"two servers, one read as a schema", read(hides), read(hides).Observed(), []schemaext.UnstatedPart{{Label: "named collection value", Name: "k", Reason: servers}}},
		{name: "a value to a server", desired: byValue, current: held},
		{name: "a server to a value", desired: read(hides), current: byValue.Observed()},
		{name: "two schemas", desired: byVariable, current: byVariable.Observed()},
		{name: "a key the server lacks", desired: declared(chcollection.NewItem("new", "$PTAH_SECRET_K")), current: held},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(test.desired.Unstated(test.current), qt.DeepEquals, test.want)
		})
	}
}

// The declaration a comparison started from comes back whole, for the plan that
// takes the change back.
func TestObserved_KeepsWhatTheDeclarationStates(t *testing.T) {
	c := qt.New(t)
	stated := declared(chcollection.NewItem("k", secret), chcollection.Item{Key: "v", Variable: "PTAH_SECRET_V", Overridable: new(true)})

	c.Assert(stated.Observed().Desired().Equal(stated), qt.IsTrue)
}

// A collection the declaration does not name is kept and reported, one a
// configuration file defines is undecided where it is declared, and a new one
// is created.
func TestCompareObjects_LeavesOtherCollectionsAlone(t *testing.T) {
	c := qt.New(t)
	result, err := chcollection.CompareService{}.CompareObjects(c.Context(), request(
		[]schemaext.Object{must.Must(chcollection.DesiredObject("file", declared(chcollection.NewItem("k", "v")))), must.Must(chcollection.DesiredObject("new", declared(chcollection.NewItem("k", "v"))))},
		[]schemaext.Object{must.Must(chcollection.ObservedObject("other", &chcollection.Observed{Items: []chcollection.Held{{Key: "k"}}}))},
		schemaext.SubjectCoverage{Kind: chcollection.Kind, Subject: chcollection.Ref("file"), Knowledge: chcollection.Configured("CONFIG")},
	))

	c.Assert(err, qt.IsNil)
	c.Assert(statements(c, result.Changes), qt.DeepEquals, []string{"CREATE NAMED COLLECTION new AS k = $PTAH_SECRET_COLLECTION_NEW_K;"})
	c.Assert(result.Unmanaged, qt.HasLen, 1)
	c.Assert(result.Unmanaged[0].Note(), qt.Equals, "ClickHouse named collection other: the schema does not declare it, so nothing is planned for it; "+
		"DROP NAMED COLLECTION in a migration removes it")
	c.Assert(result.Undecided, qt.HasLen, 1)
	c.Assert(result.Undecided[0].Subject, qt.Equals, chcollection.Ref("file"))
	c.Assert(result.Undecided[0].Partial, qt.IsFalse)
}

// Two keys cannot read two values from one variable.
func TestSharedVariable_FailurePath(t *testing.T) {
	c := qt.New(t)
	_, err := chcollection.DesiredObject("db", declared(chcollection.NewItem("a-b", "1"), chcollection.NewItem("a_b", "2")))
	c.Assert(err, qt.ErrorMatches, `.*the keys "a-b" and "a_b" of named collection "db" read their values from one environment variable, PTAH_SECRET_COLLECTION_DB_A_B; .*`)

	_, err = chcollection.CompareService{}.CompareObjects(c.Context(), request([]schemaext.Object{
		must.Must(chcollection.DesiredObject("a", declared(chcollection.NewItem("b_c", "1")))), must.Must(chcollection.DesiredObject("a_b", declared(chcollection.NewItem("c", "2")))),
	}, nil))
	c.Assert(err, qt.ErrorMatches, `.*the key "b_c" of named collection "a" and the key "c" of named collection "a_b" read their values from one environment variable, PTAH_SECRET_COLLECTION_A_B_C; .*`)
}

func TestDesiredObject_FailurePath(t *testing.T) {
	tests := []struct {
		name  string
		value *chcollection.Desired
		want  string
	}{
		{name: "nothing", want: ".*nil named collection declaration"},
		{name: "no key", value: declared(), want: ".*needs at least one key"},
		{name: "a key that stands twice", value: declared(chcollection.NewItem("k", secret), chcollection.NewItem("k", secret)), want: `.*states the key "k" twice`},
		{name: "a variable of another prefix", value: declared(chcollection.Item{Key: "k", Variable: "HOME"}), want: `.*names the variable "HOME"; a value is read from a PTAH_SECRET_ variable only`},
		{name: "a value that is no text", value: declared(chcollection.NewItem("k", secret+"\x00")), want: `.*the key "k" of a named collection: .*contains a NUL byte`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := chcollection.DesiredObject("db", test.value)
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(err.Error(), qt.Not(qt.Contains), secret)
		})
	}
}

// A declared value is in no printed form of the model: not in any verb of fmt,
// not in a log line and not in the encoded model or operation.
func TestDeclaredValue_IsNeverPrinted(t *testing.T) {
	c := qt.New(t)
	object := must.Must(chcollection.DesiredObject("db", declared(chcollection.NewItem("password", secret))))
	value := object.Value.(*chcollection.Desired)
	operation := &chcollection.Operation{Name: "db", Change: chcollection.Change{After: value}}
	var printed bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&printed, nil))
	log.Info("json", "value", value, "item", value.Items[0], "secret", value.Items[0].Declared(), "operation", operation)
	slog.New(slog.NewTextHandler(&printed, nil)).Info("text", "value", value, "item", value.Items[0], "secret", value.Items[0].Declared(), "operation", operation)
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%d"} {
		for _, operand := range []any{object, value, *value, value.Items, value.Items[0], value.Items[0].Declared(), operation, *operation} {
			fmt.Fprintf(&printed, verb+"\n", operand)
		}
	}
	printed.Write(must.Must(json.Marshal(value)))
	printed.Write(must.Must(chcollection.Codecs()[0].Encode(value)))
	printed.Write(must.Must(chcollection.Codecs()[3].Encode(operation)))

	c.Assert(printed.String(), qt.Not(qt.Contains), secret)
	c.Assert(printed.String(), qt.Not(qt.Contains), fmt.Sprintf("%x", secret))
	c.Assert(value.DeclaredSecrets(object.Ref), qt.DeepEquals, map[string]string{"PTAH_SECRET_COLLECTION_DB_PASSWORD": secret})
}

// A change of a declared value is a change of the declaration, although no
// printed form tells the two apart.
func TestDesired_EqualComparesTheValues(t *testing.T) {
	c := qt.New(t)
	c.Assert(declared(chcollection.NewItem("k", "a")).Equal(declared(chcollection.NewItem("k", "b"))), qt.IsFalse)
	c.Assert(declared(chcollection.NewItem("k", "a")).Equal(declared(chcollection.NewItem("k", "a"))), qt.IsTrue)
	c.Assert(declared(chcollection.NewItem("k", "")).Equal(declared(chcollection.Item{Key: "k"})), qt.IsFalse)
}

func TestReverseChanges(t *testing.T) {
	held := &chcollection.Observed{Items: []chcollection.Held{{Key: "host"}, {Key: "port"}}}
	after := declared(chcollection.NewItem("host", "$PTAH_SECRET_HOST"), chcollection.NewItem("user", "u"))
	const limit = `the earlier values of named collection "db" are not recorded; before the rollback, set %s to the values to restore`
	tests := []struct {
		name        string
		change      chcollection.Change
		want        []string
		limitations []string
	}{
		{name: "a creation", change: chcollection.Change{After: after}, want: []string{"DROP NAMED COLLECTION db;"}},
		{
			name: "a change", change: chcollection.Change{Before: held, After: after, Set: []string{"host", "user"}, Delete: []string{"port"}},
			want:        []string{"ALTER NAMED COLLECTION db SET host = $PTAH_SECRET_HOST, port = $PTAH_SECRET_COLLECTION_DB_PORT;", "ALTER NAMED COLLECTION db DELETE user;"},
			limitations: []string{fmt.Sprintf(limit, "PTAH_SECRET_HOST, PTAH_SECRET_COLLECTION_DB_PORT")},
		},
		{
			name: "a drop", change: chcollection.Change{Before: held},
			want:        []string{"CREATE NAMED COLLECTION db AS host = $PTAH_SECRET_COLLECTION_DB_HOST, port = $PTAH_SECRET_COLLECTION_DB_PORT;"},
			limitations: []string{fmt.Sprintf(limit, "PTAH_SECRET_COLLECTION_DB_HOST, PTAH_SECRET_COLLECTION_DB_PORT")},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			reversals, err := chcollection.ReverseService{}.ReverseChanges(c.Context(), schemaext.ReversalRequest{Target: platform.ClickHouse,
				Changes: []schemaext.ChangeRecord{{Subject: chcollection.Ref("db"), Value: &test.change}}})
			c.Assert(err, qt.IsNil)
			c.Assert(statements(c, []schemaext.ChangeRecord{reversals[0].Change}), qt.DeepEquals, test.want)
			c.Assert(reversals[0].Limitations, qt.DeepEquals, test.limitations)
		})
	}
}
