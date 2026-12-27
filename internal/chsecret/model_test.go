package chsecret_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chsecret"
)

// hiddenEngine is a read that holds table t, with the password of its engine and
// of one setting hidden.
func hiddenEngine() *catalog.Database {
	storage := &chschema.ObservedTable{
		Engine:   "MySQL('h:1', 'db', 't', 'u', '[HIDDEN]')",
		Settings: "a = 1, rabbitmq_password = '[HIDDEN]', rabbitmq_address = 'amqp://[HIDDEN]@h/'",
	}
	return &catalog.Database{Tables: []catalog.Table{{Name: "t", Facets: must.Must(schemaext.NewFacets(storage))}}}
}

// hiddenTable is what a report says of the table of [hiddenEngine].
var hiddenTable = chsecret.HiddenObject{
	Name:       "table t",
	Parts:      []string{"the credential in MySQL(...)", "the setting rabbitmq_address", "the setting rabbitmq_password"},
	Credential: true,
}

// TestHiddenIn_NamesEachHiddenPart reads every place of a definition that can
// hold a hidden argument, and says which part of which object it is.
func TestHiddenIn_NamesEachHiddenPart(t *testing.T) {
	c := qt.New(t)
	const cipher, says = "encrypt('aes-128-ecb', '[HIDDEN]')", "the arguments of encrypt() after the mode, which are the value it reads, the key and the IV"
	policy := must.Must(chschema.ObservedRowPolicyObject(chschema.RowPolicyRef("", "t", "p"), chschema.ObservedRowPolicy{
		Filter: new(cipher + " = 'x'"), Composition: chschema.Permissive, Roles: chschema.RoleSelection{All: true},
	}))
	read := &catalog.Database{
		Views:    []catalog.View{{Name: "v", Body: "SELECT " + cipher + " AS e FROM t"}, {Name: "plain", Body: "SELECT 1 AS x"}},
		MatViews: []catalog.MaterializedView{{Name: "m", Body: "SELECT id FROM s3('http://h/x.csv', 'AKIA', '[HIDDEN]', 'CSV')"}},
		Tables: []catalog.Table{{
			Name:    "t",
			Facets:  must.Must(schemaext.NewFacets(&chschema.ObservedTable{Engine: "MergeTree", TTL: "d + toIntervalDay(1) DELETE WHERE " + cipher + " = 'x'"})),
			Columns: []catalog.Column{{Name: "e", ColumnDefault: new(cipher)}, {Name: "g", GeneratedExpression: new(cipher)}},
		}},
		Constraints:    []catalog.Constraint{{Name: "ck", TableName: "t", CheckClause: new(cipher + " != ''")}},
		Indexes:        []catalog.Index{{Name: "i", TableName: "t", Definition: "INDEX i " + cipher + " TYPE bloom_filter GRANULARITY 1"}},
		FeatureObjects: must.Must(schemaext.Objects{}.With(policy)),
	}

	got := chsecret.HiddenIn(read)

	c.Assert(got, qt.DeepEquals, []chsecret.HiddenObject{
		{Name: "view v", Parts: []string{says}, Encryption: true},
		{Name: "materialized view m", Parts: []string{"the credential in s3(...)"}, Credential: true},
		{Name: "table t", Parts: []string{
			"the TTL: " + says, "the default of column e: " + says, "the expression of column g: " + says, "the constraint ck: " + says, "the index i: " + says,
		}, Encryption: true},
		{Name: "row policy t.p", Parts: []string{"the filter: " + says}, Encryption: true},
	})
	c.Assert(chsecret.Advice(got[:1]), qt.Equals, "replace an object by hand after a change to an argument of its encryption function")
	c.Assert(chsecret.Advice(got[1:2]), qt.Equals, chsecret.Hint)
	c.Assert(got[1].String(), qt.Equals, "materialized view m (the credential in s3(...))")
}

// TestRevealIn_FillsInTheEngineOfATable reveals the credentials of a table's
// engine and settings from each form a source states them in: the typed settings,
// the platform settings, and the common attribute.
func TestRevealIn_FillsInTheEngineOfATable(t *testing.T) {
	const engine = "MySQL('h:1', 'db', 't', 'u', 'S3cret')"
	const settings = "rabbitmq_address = 'amqp://u:" + "pw@h/', rabbitmq_password = 'S3cret'"
	const revealed = "a = 1, rabbitmq_password = 'S3cret', rabbitmq_address = 'amqp://u:" + "pw@h/'"
	tests := []struct {
		name         string
		table        schemamodel.Table
		wantSettings string
	}{
		{
			name: "typed settings",
			table: schemamodel.Table{Name: "t", Facets: must.Must(schemaext.NewFacets(&chschema.DesiredTable{
				Engine:   chschema.Setting{State: chschema.Explicit, Value: engine},
				Settings: chschema.Setting{State: chschema.Explicit, Value: settings},
			}))},
			wantSettings: revealed,
		},
		{
			name:         "platform settings",
			table:        schemamodel.Table{Name: "t", Overrides: map[string]map[string]string{"clickhouse": {"engine": engine, "settings": settings}}},
			wantSettings: revealed,
		},
		{
			name:         "the common attribute",
			table:        schemamodel.Table{Name: "t", Engine: engine},
			wantSettings: "a = 1, rabbitmq_password = '[HIDDEN]', rabbitmq_address = 'amqp://[HIDDEN]@h/'",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			held := hiddenEngine()

			got := chsecret.RevealIn("clickhouse", &schemamodel.Database{Tables: []schemamodel.Table{test.table}}, held, identifier.ForDialect("clickhouse"))

			storage, _, err := schemaext.FacetAs[*chschema.ObservedTable](got.Tables[0].Facets, chschema.TableKind)
			c.Assert(err, qt.IsNil)
			c.Assert(storage.Engine, qt.Equals, engine)
			c.Assert(storage.Settings, qt.Equals, test.wantSettings)
			c.Assert(chsecret.HiddenIn(held), qt.DeepEquals, []chsecret.HiddenObject{hiddenTable})
		})
	}
}

// TestRevealIn_ComparesALoginTheServerPrinted reads views of a server that prints
// the login of an address. The read hides it and keeps its digest, so the declared
// query is filled in only where it has the same one.
func TestRevealIn_ComparesALoginTheServerPrinted(t *testing.T) {
	const printed = "SELECT id FROM url('http://u:" + "S3cret@h/x.csv', 'CSV', 'id UInt64')"
	const hidden = "SELECT id FROM url('http://[HIDDEN]@h/x.csv', 'CSV', 'id UInt64')"
	for _, test := range []struct{ name, declared, want string }{
		{name: "the same login", declared: printed, want: printed},
		{name: "another password", declared: strings.Replace(printed, "S3cret", "changed", 1), want: hidden},
		{name: "another user", declared: strings.Replace(printed, "u:", "v:", 1), want: hidden},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chsecret.Hide(printed), qt.Equals, hidden)
			held := &catalog.Database{
				Views:    []catalog.View{{Name: "v", Body: hidden, LoginDigests: chsecret.LoginDigests(printed)}},
				MatViews: []catalog.MaterializedView{{Name: "m", Body: hidden, LoginDigests: chsecret.LoginDigests(printed)}},
			}
			desired := &schemamodel.Database{
				Views:             []schemamodel.View{{Name: "v", Body: test.declared}},
				MaterializedViews: []schemamodel.MaterializedView{{Name: "m", Body: test.declared}},
			}

			got := chsecret.RevealIn("clickhouse", desired, held, identifier.ForDialect("clickhouse"))

			c.Assert(got.Views[0].Body, qt.Equals, test.want)
			c.Assert(got.MatViews[0].Body, qt.Equals, test.want)
			c.Assert(chsecret.HiddenIn(held)[0].Parts, qt.DeepEquals,
				[]string{"the credential in url(...), which Ptah compares and does not show"})
		})
	}
}

// TestRevealIn_KeepsWhatItCannotFillIn holds the read as it is where the desired
// state does not state the table, or states another engine.
func TestRevealIn_KeepsWhatItCannotFillIn(t *testing.T) {
	tests := []struct {
		name    string
		desired *schemamodel.Database
	}{
		{name: "no table", desired: &schemamodel.Database{}},
		{name: "another engine", desired: &schemamodel.Database{Tables: []schemamodel.Table{{Name: "t", Engine: "Null"}}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := chsecret.RevealIn("clickhouse", test.desired, hiddenEngine(), identifier.ForDialect("clickhouse"))

			c.Assert(chsecret.HiddenIn(got), qt.DeepEquals, []chsecret.HiddenObject{hiddenTable})
		})
	}
}
