package pgaggregate_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/feature/pgaggregate"
)

func TestValidateDesired_FailurePath(t *testing.T) {
	base := pgaggregate.Definition{Arguments: "integer", StateFunc: "int4pl", StateType: "integer"}
	for _, test := range []struct {
		name, want string
		definition func(pgaggregate.Definition) pgaggregate.Definition
	}{
		{"no state function", "needs a state function", func(d pgaggregate.Definition) pgaggregate.Definition { d.StateFunc = ""; return d }},
		{"no state type", "needs a state type", func(d pgaggregate.Definition) pgaggregate.Definition { d.StateType = " "; return d }},
		{"how no final function is called", "without a final function", func(d pgaggregate.Definition) pgaggregate.Definition { d.FinalFuncExtra = true; return d }},
		{"one half of a serialization", "together", func(d pgaggregate.Definition) pgaggregate.Definition { d.SerialFunc = "s"; return d }},
		{"a moving option alone", "needs a moving state function", func(d pgaggregate.Definition) pgaggregate.Definition { d.MovingInitialValue = new(""); return d }},
		{"a moving state function alone", "needs a moving inverse function", func(d pgaggregate.Definition) pgaggregate.Definition { d.MovingStateFunc = "m"; return d }},
		{"a hypothetical set without an order", "needs ORDER BY", func(d pgaggregate.Definition) pgaggregate.Definition { d.Hypothetical = true; return d }},
		{"another parallel word", "SAFE, RESTRICTED or UNSAFE", func(d pgaggregate.Definition) pgaggregate.Definition { d.Parallel = "MAYBE"; return d }},
		{"another modify word", "READ_ONLY, SHAREABLE or READ_WRITE", func(d pgaggregate.Definition) pgaggregate.Definition {
			d.FinalFunc, d.FinalFuncModify = "f", "NEVER"
			return d
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := pgaggregate.ValidateDesired(&pgaggregate.Desired{Definition: test.definition(base)})
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, `(?s).*`+test.want+`.*`)
		})
	}
}

func TestValidateChange_FailurePath(t *testing.T) {
	desired := &pgaggregate.Desired{Definition: pgaggregate.Definition{StateFunc: "int8inc", StateType: "bigint"}}
	for _, test := range []struct {
		name   string
		change *pgaggregate.Change
	}{
		{"nothing", nil},
		{"no operand", &pgaggregate.Change{}},
		{"a creation made again", &pgaggregate.Change{After: desired, Recreate: true}},
		{"a comment of a dropped aggregate", &pgaggregate.Change{Before: desired.Observed(), CommentOnly: true}},
		{"a comment that takes a recreation", &pgaggregate.Change{Before: desired.Observed(), After: desired, Recreate: true, CommentOnly: true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(pgaggregate.ValidateChange(test.change), qt.ErrorIs, schemaext.ErrInvalidValue)
		})
	}
}

// A copy shares nothing with its original, and a declaration survives the trip
// through an observation, without the schema of a system function.
func TestValues(t *testing.T) {
	c := qt.New(t)
	declared := &pgaggregate.Desired{Comment: "c", Definition: pgaggregate.Definition{
		Arguments: "x integer", StateFunc: "pg_catalog.int4pl", StateType: "integer", InitialValue: new("0"),
	}}

	copied := declared.Copy()
	*copied.InitialValue = "1"

	c.Assert(*declared.InitialValue, qt.Equals, "0")
	c.Assert(declared.Equal(copied), qt.IsFalse)
	c.Assert(declared.Equal(declared.Copy()), qt.IsTrue)
	again := declared.Observed().Desired()
	c.Assert(again.StateFunc, qt.Equals, "int4pl")
	again.StateFunc = declared.StateFunc
	c.Assert(again.Equal(declared), qt.IsTrue)
	c.Assert(declared.Observed().ResultType, qt.Equals, "integer")
}

// The argument list reads and writes back as it is, names, modes and ORDER BY
// included.
func TestArguments_RoundTrip(t *testing.T) {
	for _, arguments := range []string{"", "integer", "x double precision, VARIADIC rest integer[]", `"Order" text`, "ORDER BY anyelement", `fraction real ORDER BY VARIADIC "any"`} {
		t.Run(arguments, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(pgaggregate.ParseArguments(arguments).String(), qt.Equals, arguments)
		})
	}
}

// A change tells a host which routine it creates, and a change in place
// creates none.
func TestChange_CreatedRoutine(t *testing.T) {
	desired := &pgaggregate.Desired{Definition: pgaggregate.Definition{Arguments: "integer", StateFunc: "app.add", StateType: "integer", FinalFunc: "finish"}}
	ref := pgaggregate.Ref("app", "total", "integer")
	for _, test := range []struct {
		name      string
		change    *pgaggregate.Change
		created   bool
		recreated bool
	}{
		{"a creation", &pgaggregate.Change{After: desired}, true, false},
		{"a recreation", &pgaggregate.Change{Before: desired.Observed(), After: desired, Recreate: true}, true, true},
		{"a replacement", &pgaggregate.Change{Before: desired.Observed(), After: desired}, false, false},
		{"a drop", &pgaggregate.Change{Before: desired.Observed()}, false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			created := must.Must(schemaext.CreatedRoutines([]schemaext.ChangeRecord{{Subject: ref, Value: test.change}}))
			c.Assert(created, qt.HasLen, map[bool]int{true: 1}[test.created])
			c.Assert(len(created) == 1 && created[0].Recreated, qt.Equals, test.recreated)
		})
	}
	c := qt.New(t)
	defined := desired.DefinedRoutine(ref)
	c.Assert(defined.Validate(), qt.IsNil)
	c.Assert(defined.Calls, qt.DeepEquals, []string{"app.add", "finish"})
	c.Assert(defined.Label, qt.Equals, "aggregate app.total(integer)")
	c.Assert(defined.Arguments(), qt.Equals, "integer")
}
