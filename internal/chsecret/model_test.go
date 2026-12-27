package chsecret_test

import (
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
			c.Assert(chsecret.HiddenIn(held), qt.DeepEquals, []string{"table t"})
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

			c.Assert(chsecret.HiddenIn(got), qt.DeepEquals, []string{"table t"})
		})
	}
}
