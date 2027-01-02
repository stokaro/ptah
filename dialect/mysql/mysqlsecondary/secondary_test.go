package mysqlsecondary_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/dialect/mysql/mysqlsecondary"
)

var builder = objectidentity.NewBuilder(identifier.ForDialect("mysql"))

// table and column are the identities the facets attach to.
var (
	table  = builder.TableParts("", "orders")
	column = builder.ColumnParts("", "orders", "note")
)

func TestCodecs_RoundTrip(t *testing.T) {
	values := []struct {
		name  string
		codec int
		value schemaext.Value
		wire  string
	}{
		{"a declared engine", 0, &mysqlsecondary.DesiredEngine{Engine: "RAPID"}, `{"engine":"RAPID"}`},
		{"a declared absence", 0, &mysqlsecondary.DesiredEngine{}, `{"engine":""}`},
		{"an observed engine", 1, &mysqlsecondary.ObservedEngine{Engine: "RAPID"}, `{"engine":"RAPID"}`},
		{"a declared exclusion", 2, &mysqlsecondary.DesiredColumn{Excluded: true}, `{"excluded":true}`},
		{"an observed exclusion", 3, &mysqlsecondary.ObservedColumn{Excluded: true}, `{"excluded":true}`},
	}
	for _, test := range values {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			codec := mysqlsecondary.Codecs()[test.codec]

			encoded, err := codec.Encode(test.value)
			c.Assert(err, qt.IsNil)
			c.Assert(string(encoded), qt.Equals, test.wire)
			decoded, err := codec.Decode(encoded)
			c.Assert(err, qt.IsNil)
			c.Assert(test.value.Equal(decoded.(schemaext.Value)), qt.IsTrue)
		})
	}
}

func TestCodecs_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name  string
		codec int
		wire  string
	}{
		{"no engine key", 0, `{}`},
		{"another letter case", 0, `{"Engine":"RAPID"}`},
		{"white space around the name", 1, `{"engine":" RAPID"}`},
		{"a null exclusion", 2, `{"excluded":null}`},
		{"an unknown key", 3, `{"excluded":true,"loaded":true}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := mysqlsecondary.Codecs()[test.codec].Decode([]byte(test.wire))

			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
		})
	}
}

// comparison is a request over one owner both sides hold.
func comparison(kind schemaext.Kind, subject objectidentity.ID, desired, current schemaext.Facets) schemaext.FacetComparisonRequest {
	return schemaext.FacetComparisonRequest{
		Target: "mysql", Kinds: []schemaext.Kind{kind},
		Desired: schemaext.FacetState{Records: []schemaext.FacetRecord{{Subject: subject, Values: desired}},
			Coverage: must.Must(mysqlsecondary.Coverage(schemaext.Desired))},
		Current: schemaext.FacetState{Records: []schemaext.FacetRecord{{Subject: subject, Values: current}},
			Coverage: must.Must(mysqlsecondary.Coverage(schemaext.Observed))},
		Owners: []schemaext.ParentState{{Subject: subject, Desired: true, Current: true}},
	}
}

func declares(engine string) schemaext.Facets {
	return must.Must(mysqlsecondary.WithDesiredEngine(schemaext.Facets{}, engine))
}

func names(engine string) schemaext.Facets {
	return must.Must(mysqlsecondary.WithObservedEngine(schemaext.Facets{}, engine))
}

func TestEngineCompareService_PlansADeclaredEngine(t *testing.T) {
	for _, test := range []struct {
		name             string
		desired, current schemaext.Facets
		want             mysqlsecondary.EngineChange
	}{
		{"an engine the table does not name", declares("RAPID"), schemaext.Facets{}, mysqlsecondary.EngineChange{After: "RAPID"}},
		{"another engine", declares("RAPID"), names("OTHER"), mysqlsecondary.EngineChange{Before: "OTHER", After: "RAPID"}},
		{"a stated absence", declares(""), names("RAPID"), mysqlsecondary.EngineChange{Before: "RAPID"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := mysqlsecondary.EngineCompareService{}.CompareFacets(t.Context(), comparison(mysqlsecondary.EngineKind, table, test.desired, test.current))

			c.Assert(err, qt.IsNil)
			c.Assert(result.Complete, qt.IsTrue)
			c.Assert(result.Undecided, qt.HasLen, 0)
			c.Assert(result.Changes, qt.HasLen, 1)
			c.Assert(result.Changes[0].Change.Value, qt.DeepEquals, schemaext.ChangeValue(&test.want))
		})
	}
}

// A table that says nothing about its secondary engine keeps the one it has,
// under a source that can spell the option as well.
func TestEngineCompareService_PlansNothing(t *testing.T) {
	for _, test := range []struct {
		name             string
		desired, current schemaext.Facets
	}{
		{"an engine the declaration leaves out", schemaext.Facets{}, names("RAPID")},
		{"the same engine in another case", declares("rapid"), names("RAPID")},
		{"a stated absence of none", declares(""), schemaext.Facets{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := mysqlsecondary.EngineCompareService{}.CompareFacets(t.Context(), comparison(mysqlsecondary.EngineKind, table, test.desired, test.current))

			c.Assert(err, qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, 0)
			c.Assert(result.Undecided, qt.HasLen, 0)
		})
	}
}

func TestEngineCompareService_ReportsAnUnreadEngine(t *testing.T) {
	c := qt.New(t)
	request := comparison(mysqlsecondary.EngineKind, table, declares("RAPID"), schemaext.Facets{})
	request.Current.Coverage = schemaext.Coverage{}

	result, err := mysqlsecondary.EngineCompareService{}.CompareFacets(t.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Changes, qt.HasLen, 0)
	c.Assert(result.Undecided, qt.HasLen, 1)
	c.Assert(result.Undecided[0].Reason, qt.Equals, "the current source does not describe the table's MySQL secondary engine")
}

// The completed declaration is what a MODIFY COLUMN for another reason
// writes, so it has to state the exclusion the server holds.
func TestColumnCompareService_KeepsAnExclusionTheDeclarationLeavesOut(t *testing.T) {
	c := qt.New(t)
	request := comparison(mysqlsecondary.ColumnKind, column, schemaext.Facets{}, must.Must(mysqlsecondary.WithObservedExclusion(schemaext.Facets{})))
	request.Desired.Records = nil

	result, err := mysqlsecondary.ColumnCompareService{}.CompareFacets(t.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Desired.Records, qt.HasLen, 1)
	excluded, stated, err := mysqlsecondary.Column(result.Desired.Records[0].Values)
	c.Assert(err, qt.IsNil)
	c.Assert(stated, qt.IsTrue)
	c.Assert(excluded, qt.IsTrue)
}

func TestColumnCompareService_KeepsAStatedInclusion(t *testing.T) {
	c := qt.New(t)
	included := must.Must(mysqlsecondary.WithDesiredColumn(schemaext.Facets{}, false))
	request := comparison(mysqlsecondary.ColumnKind, column, included, must.Must(mysqlsecondary.WithObservedExclusion(schemaext.Facets{})))

	result, err := mysqlsecondary.ColumnCompareService{}.CompareFacets(t.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Desired.Records, qt.HasLen, 1)
	excluded, stated, err := mysqlsecondary.Column(result.Desired.Records[0].Values)
	c.Assert(err, qt.IsNil)
	c.Assert(stated, qt.IsTrue)
	c.Assert(excluded, qt.IsFalse)
}

func TestCompareServices_RefuseMariaDB(t *testing.T) {
	c := qt.New(t)
	request := comparison(mysqlsecondary.EngineKind, table, declares("RAPID"), schemaext.Facets{})
	request.Target = "mariadb"

	_, err := mysqlsecondary.EngineCompareService{}.CompareFacets(t.Context(), request)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedDialect)
}

// The server refuses a new engine beside an old one, and older servers refuse
// any other change of a table that names one, so an engine is cleared first
// and named last.
func TestPlanService_ClearsBeforeItNames(t *testing.T) {
	c := qt.New(t)

	result, err := mysqlsecondary.PlanService{}.PlanFeatures(t.Context(), featureplan.Request{Target: "mysql",
		Changes: []schemaext.ChangeRecord{{Subject: table, Value: &mysqlsecondary.EngineChange{Before: "OTHER", After: "RAPID"}}}})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Complete, qt.IsTrue)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
	c.Assert(result.Contributions, qt.HasLen, 1)
	steps := result.Contributions[0].Steps
	c.Assert(steps, qt.HasLen, 2)
	c.Assert(steps[0].Payload.Payload, qt.DeepEquals, any(&mysqlsecondary.SetEngine{}))
	c.Assert(steps[0].Placement, qt.Equals, plangraph.PlacementEarly)
	c.Assert(steps[1].Payload.Payload, qt.DeepEquals, any(&mysqlsecondary.SetEngine{Engine: "RAPID"}))
	c.Assert(result.Contributions[0].Dependencies, qt.DeepEquals, []plangraph.Dependency{{Before: steps[0].ID, After: steps[1].ID}})
}

// Each reversal predicts the engine the forward change leaves, none included: a
// rollback of a table refuses a change that predicts no state.
func TestReversalService_NamesTheEngineTheTableHad(t *testing.T) {
	for _, change := range []mysqlsecondary.EngineChange{{After: "RAPID"}, {Before: "RAPID"}, {Before: "RAPID", After: "OTHER"}} {
		t.Run(change.Before+" to "+change.After, func(t *testing.T) {
			c := qt.New(t)

			reversals, err := mysqlsecondary.ReversalService{}.ReverseChanges(t.Context(), schemaext.ReversalRequest{Target: "mysql",
				Changes: []schemaext.ChangeRecord{{Subject: table, Value: &change}}})

			c.Assert(err, qt.IsNil)
			c.Assert(reversals, qt.HasLen, 1)
			c.Assert(reversals[0].Change.Value, qt.DeepEquals, schemaext.ChangeValue(&mysqlsecondary.EngineChange{Before: change.After, After: change.Before}))
			c.Assert(reversals[0].ForwardState, qt.DeepEquals, []schemaext.ProjectedValue{{Placement: schemaext.FacetPlacement,
				Kind: mysqlsecondary.EngineKind, Value: &mysqlsecondary.ObservedEngine{Engine: change.After}}})
		})
	}
}

func TestPropertyService_RoundTrip(t *testing.T) {
	for _, test := range []struct {
		name     string
		format   schemaext.PropertyFormat
		fragment schemaext.PropertyFragment
		want     schemaext.Value
	}{
		{"an engine", schemaext.TablePlatformProperties,
			schemaext.PropertyFragment{Kind: mysqlsecondary.EngineKind, Properties: map[string]string{"secondary_engine": "RAPID"}}, &mysqlsecondary.DesiredEngine{Engine: "RAPID"}},
		{"no engine", schemaext.TablePlatformProperties,
			schemaext.PropertyFragment{Kind: mysqlsecondary.EngineKind, Properties: map[string]string{"secondary_engine": "NULL"}}, &mysqlsecondary.DesiredEngine{}},
		{"an exclusion", schemaext.ColumnPlatformProperties,
			schemaext.PropertyFragment{Kind: mysqlsecondary.ColumnKind, Properties: map[string]string{"secondary": "false"}}, &mysqlsecondary.DesiredColumn{Excluded: true}},
		{"an inclusion", schemaext.ColumnPlatformProperties,
			schemaext.PropertyFragment{Kind: mysqlsecondary.ColumnKind, Properties: map[string]string{"secondary": "true"}}, &mysqlsecondary.DesiredColumn{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			service := mysqlsecondary.PropertyService{}

			decoded, err := service.DecodeProperties(t.Context(), schemaext.PropertyDecodeRequest{Target: "mysql", Format: test.format, Fragments: []schemaext.PropertyFragment{test.fragment}})
			c.Assert(err, qt.IsNil)
			c.Assert(decoded, qt.DeepEquals, []schemaext.Value{test.want})
			encoded, err := service.EncodeProperties(t.Context(), schemaext.PropertyEncodeRequest{Target: "mysql", Format: test.format, Values: decoded})
			c.Assert(err, qt.IsNil)
			c.Assert(encoded, qt.DeepEquals, []schemaext.PropertyFragment{test.fragment})
		})
	}
}

func TestPropertyService_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name     string
		format   schemaext.PropertyFormat
		fragment schemaext.PropertyFragment
		wantErr  string
	}{
		{"an empty engine", schemaext.TablePlatformProperties,
			schemaext.PropertyFragment{Kind: mysqlsecondary.EngineKind, Properties: map[string]string{"secondary_engine": " "}}, `.*secondary_engine is empty; leave it out, or write NULL.*`},
		{"a column value that is no boolean", schemaext.ColumnPlatformProperties,
			schemaext.PropertyFragment{Kind: mysqlsecondary.ColumnKind, Properties: map[string]string{"secondary": "no"}}, `.*secondary is "no", not true or false`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := mysqlsecondary.PropertyService{}.DecodeProperties(t.Context(),
				schemaext.PropertyDecodeRequest{Target: "mysql", Format: test.format, Fragments: []schemaext.PropertyFragment{test.fragment}})

			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

func TestSQL_ReadsTheEngineName(t *testing.T) {
	for _, test := range []struct{ name, text, want string }{
		{"a bare name", "SECONDARY_ENGINE = RAPID", "RAPID"},
		{"no equals sign", "secondary_engine RAPID", "RAPID"},
		{"a string", "SECONDARY_ENGINE='ra''pid'", "ra'pid"},
		{"a quoted name", "SECONDARY_ENGINE=`RAPID`", "RAPID"},
		{"a comment", "SECONDARY_ENGINE /* HeatWave */ = RAPID", "RAPID"},
		{"none", "SECONDARY_ENGINE = NULL", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := mysqlsecondary.SQL().Parser.ParseSQL(t.Context(),
				sqlext.Request{Target: "mysql", Claims: []sqlext.Claim{{Pattern: "secondary-engine", Subject: "orders", Text: test.text}}})

			c.Assert(err, qt.IsNil)
			engine, stated, err := mysqlsecondary.Engine(result.Values[0].Facets)
			c.Assert(err, qt.IsNil)
			c.Assert(stated, qt.IsTrue)
			c.Assert(engine, qt.Equals, test.want)
		})
	}
}

func TestSQL_RefusesAnotherForm(t *testing.T) {
	for _, test := range []struct{ name, pattern, text, wantErr string }{
		{"no name", "secondary-engine", "SECONDARY_ENGINE =", `SECONDARY_ENGINE on table orders takes one engine name, or NULL for none`},
		{"two names", "secondary-engine", "SECONDARY_ENGINE = RAPID OTHER", `SECONDARY_ENGINE on table orders takes one engine name, or NULL for none`},
		{"a word after the attribute", "not-secondary", "NOT SECONDARY RAPID", `unexpected "RAPID" after NOT SECONDARY`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := mysqlsecondary.SQL().Parser.ParseSQL(t.Context(),
				sqlext.Request{Target: "mysql", Claims: []sqlext.Claim{{Pattern: test.pattern, Subject: "orders", Text: test.text}}})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

func TestEngineSQL(t *testing.T) {
	c := qt.New(t)

	c.Assert(mysqlsecondary.EngineSQL(""), qt.Equals, "NULL")
	c.Assert(mysqlsecondary.EngineSQL("RAPID"), qt.Equals, "RAPID")
	c.Assert(mysqlsecondary.EngineSQL("a-b`c"), qt.Equals, "`a-b``c`")
	c.Assert(mysqlsecondary.EngineSQL("null"), qt.Equals, "`null`")
}
