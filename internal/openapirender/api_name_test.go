package openapirender_test

import (
	"maps"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	yaml "go.yaml.in/yaml/v3"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/openapirender"
)

// apiNameFixture is one table whose storage names are deliberately unlike the
// names a published API would use.
func apiNameFixture(fields ...schemamodel.Field) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Invoice", Name: "invoices"}},
		Fields: fields,
	}
}

// A column exports under its API name where one is declared, and the property
// carrying it is the one the document names as required — a document that
// requires a property it does not define is not loadable, so the two have to
// move together (stokaro/ptah#905).
func TestRenderUsesTheDeclaredAPIName(t *testing.T) {
	c := qt.New(t)

	res, err := openapirender.Render(apiNameFixture(
		schemamodel.Field{StructName: "Invoice", Name: "id", Type: "BIGSERIAL", Primary: true},
		schemamodel.Field{
			StructName: "Invoice", Name: "billing_amount_minor",
			APIName: "amount", Type: "INTEGER",
		},
		schemamodel.Field{StructName: "Invoice", Name: "note", Type: "TEXT", Nullable: true},
	), openapirender.Options{})
	c.Assert(err, qt.IsNil)

	var doc map[string]any
	c.Assert(yaml.Unmarshal(res.Data, &doc), qt.IsNil)
	invoices := doc["components"].(map[string]any)["schemas"].(map[string]any)["invoices"].(map[string]any)
	props := invoices["properties"].(map[string]any)

	_, aliased := props["amount"]
	c.Assert(aliased, qt.IsTrue, qt.Commentf("properties=%v", props))
	_, storage := props["billing_amount_minor"]
	c.Assert(storage, qt.IsFalse,
		qt.Commentf("the column name must not also appear, or the field is published twice"))

	// The undeclared columns are untouched.
	_, plain := props["note"]
	c.Assert(plain, qt.IsTrue)

	var required []string
	for _, name := range invoices["required"].([]any) {
		required = append(required, name.(string))
	}
	c.Assert(required, qt.Contains, "amount")
	c.Assert(required, qt.Not(qt.Contains), "billing_amount_minor")
}

// The refusal happens before anything is written. An alias that shadows another
// column would drop that column from the document, and the document has no way
// to record that it lost one.
func TestRenderRefusesAnAPINameCollision(t *testing.T) {
	c := qt.New(t)

	res, err := openapirender.Render(apiNameFixture(
		schemamodel.Field{StructName: "Invoice", Name: "amount", Type: "INTEGER"},
		schemamodel.Field{
			StructName: "Invoice", Name: "billing_amount_minor",
			APIName: "amount", Type: "INTEGER",
		},
	), openapirender.Options{})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, `exports two columns as "amount"`)
	c.Assert(err.Error(), qt.Contains, "billing_amount_minor")
	c.Assert(res.Data, qt.HasLen, 0, qt.Commentf("nothing may be written on the refusing path"))
}

// A table exports under its API name, and the diagnostic path follows it: the
// path is a coordinate inside the document, so it has to resolve there.
func TestRenderUsesTheDeclaredTableAPIName(t *testing.T) {
	c := qt.New(t)

	res, err := openapirender.Render(&schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Invoice", Name: "billing_invoices", APIName: "invoices"}},
		Fields: []schemamodel.Field{
			{StructName: "Invoice", Name: "id", Type: "BIGSERIAL", Primary: true},
			{StructName: "Invoice", Name: "quirk", Type: "some_unknown_type", Nullable: true},
		},
	}, openapirender.Options{})
	c.Assert(err, qt.IsNil)

	var doc map[string]any
	c.Assert(yaml.Unmarshal(res.Data, &doc), qt.IsNil)
	schemas := doc["components"].(map[string]any)["schemas"].(map[string]any)

	_, aliased := schemas["invoices"]
	c.Assert(aliased, qt.IsTrue, qt.Commentf("schemas=%v", schemas))
	_, storage := schemas["billing_invoices"]
	c.Assert(storage, qt.IsFalse)

	c.Assert(res.Diagnostics, qt.HasLen, 1)
	c.Assert(res.Diagnostics[0].Path, qt.Equals, "components.schemas.invoices.properties.quirk")
}

// Two tables published under one name would drop one of them from the
// document, with nothing left in it to say so.
func TestRenderRefusesATableAPINameCollision(t *testing.T) {
	c := qt.New(t)

	res, err := openapirender.Render(&schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Invoice", Name: "invoices"},
			{StructName: "Billing", Name: "billing_invoices", APIName: "invoices"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Invoice", Name: "id", Type: "BIGSERIAL", Primary: true},
			{StructName: "Billing", Name: "id", Type: "BIGSERIAL", Primary: true},
		},
	}, openapirender.Options{})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, `two tables export as "invoices"`)
	c.Assert(err.Error(), qt.Contains, "billing_invoices")
	c.Assert(res.Data, qt.HasLen, 0)
}

func TestRenderRefusesInvalidSharedTableAPIName(t *testing.T) {
	c := qt.New(t)

	res, err := openapirender.Render(&schemamodel.Database{
		Tables: []schemamodel.Table{{
			StructName: "Invoice", Name: "billing_invoices", APIName: "invoice documents",
		}},
		Fields: []schemamodel.Field{{
			StructName: "Invoice", Name: "id", Type: "BIGSERIAL", Primary: true,
		}},
	}, openapirender.Options{})

	c.Assert(err, qt.ErrorMatches,
		`table "billing_invoices" declares api_name "invoice documents", which is not a valid OpenAPI component name`)
	c.Assert(res.Data, qt.HasLen, 0)
}

// The documented limitation this exists for: DECIMAL maps to `number`, which
// can lose decimal precision. Carrying it as text keeps the digits.
func TestRenderUsesTheDeclaredAPIType(t *testing.T) {
	c := qt.New(t)

	res, err := openapirender.Render(apiNameFixture(
		schemamodel.Field{StructName: "Invoice", Name: "id", Type: "BIGSERIAL", Primary: true},
		schemamodel.Field{StructName: "Invoice", Name: "plain", Type: "DECIMAL(12,2)"},
		schemamodel.Field{StructName: "Invoice", Name: "exact", Type: "DECIMAL(12,2)", APIType: "TEXT"},
	), openapirender.Options{})
	c.Assert(err, qt.IsNil)

	var doc map[string]any
	c.Assert(yaml.Unmarshal(res.Data, &doc), qt.IsNil)
	props := doc["components"].(map[string]any)["schemas"].(map[string]any)["invoices"].(map[string]any)["properties"].(map[string]any)

	c.Assert(props["plain"].(map[string]any)["type"], qt.Equals, "number")
	c.Assert(props["exact"].(map[string]any)["type"], qt.Equals, "string")
}

// An override the mapping cannot honor is refused, where an unrecognized
// COLUMN type is only warned about. The difference is deliberate: one is a
// fact about the schema, the other is a declaration that would do nothing.
func TestRenderRefusesAnUnknownAPIType(t *testing.T) {
	c := qt.New(t)

	res, err := openapirender.Render(apiNameFixture(
		schemamodel.Field{StructName: "Invoice", Name: "id", Type: "BIGSERIAL", Primary: true},
		schemamodel.Field{StructName: "Invoice", Name: "amount", Type: "DECIMAL(12,2)", APIType: "money_ish"},
	), openapirender.Options{})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, `declares api_type "money_ish"`)
	c.Assert(err.Error(), qt.Contains, "OpenAPI projection does not recognize")
	c.Assert(err.Error(), qt.Contains, `keep the column's own type "DECIMAL(12,2)"`)
	c.Assert(res.Data, qt.HasLen, 0)
}

// The control that keeps the refusal from being a blanket rejection of unmapped
// types: a column whose OWN type is unrecognized still exports, with a warning.
func TestRenderStillWarnsForAnUnknownColumnType(t *testing.T) {
	c := qt.New(t)

	res, err := openapirender.Render(apiNameFixture(
		schemamodel.Field{StructName: "Invoice", Name: "id", Type: "BIGSERIAL", Primary: true},
		schemamodel.Field{StructName: "Invoice", Name: "quirk", Type: "money_ish", Nullable: true},
	), openapirender.Options{})

	c.Assert(err, qt.IsNil)
	c.Assert(res.Diagnostics, qt.HasLen, 1)
	c.Assert(res.Diagnostics[0].Message, qt.Contains, "money_ish")
}

// The override reaches enum resolution in both directions. The type mapping
// alone knows only scalars, so asking it by itself would refuse the second
// case -- which is the one worth having: on a dialect with no native enum the
// column IS text, and publishing it as the enum is what the contract wants.
func TestRenderProjectsEnumsBothWays(t *testing.T) {
	c := qt.New(t)

	db := apiNameFixture(
		schemamodel.Field{StructName: "Invoice", Name: "id", Type: "BIGSERIAL", Primary: true},
		schemamodel.Field{StructName: "Invoice", Name: "flattened", Type: "invoice_state", APIType: "TEXT"},
		schemamodel.Field{StructName: "Invoice", Name: "promoted", Type: "VARCHAR(32)", APIType: "invoice_state"},
	)
	db.Enums = []schemamodel.Enum{{Name: "invoice_state", Values: []string{"draft", "sent"}}}

	res, err := openapirender.Render(db, openapirender.Options{})
	c.Assert(err, qt.IsNil)

	var doc map[string]any
	c.Assert(yaml.Unmarshal(res.Data, &doc), qt.IsNil)
	props := doc["components"].(map[string]any)["schemas"].(map[string]any)["invoices"].(map[string]any)["properties"].(map[string]any)

	c.Assert(props["flattened"].(map[string]any)["enum"], qt.IsNil)
	c.Assert(props["promoted"].(map[string]any)["enum"], qt.DeepEquals, []any{"draft", "sent"})
}

// Inline enum values describe the stored column, and enum resolution consults
// them before the type. Left in place they answer first and the override does
// nothing -- silently, which this annotation exists to rule out.
func TestRenderOverridesInlineEnumValues(t *testing.T) {
	c := qt.New(t)

	res, err := openapirender.Render(apiNameFixture(
		schemamodel.Field{StructName: "Invoice", Name: "id", Type: "BIGSERIAL", Primary: true},
		schemamodel.Field{
			StructName: "Invoice", Name: "state", Type: "VARCHAR(16)",
			Enum: []string{"draft", "sent"}, APIType: "TEXT",
		},
	), openapirender.Options{})
	c.Assert(err, qt.IsNil)

	var doc map[string]any
	c.Assert(yaml.Unmarshal(res.Data, &doc), qt.IsNil)
	props := doc["components"].(map[string]any)["schemas"].(map[string]any)["invoices"].(map[string]any)["properties"].(map[string]any)

	c.Assert(props["state"].(map[string]any)["type"], qt.Equals, "string")
	c.Assert(props["state"].(map[string]any)["enum"], qt.IsNil)
}

// A name declared for another target is not read here: OpenAPI publishes the
// shared name, and the GraphQL declaration beside it changes nothing.
func TestRenderIgnoresAnotherTargetsName(t *testing.T) {
	c := qt.New(t)

	db := apiNameFixture(
		schemamodel.Field{StructName: "Invoice", Name: "id", Type: "BIGSERIAL", Primary: true},
		schemamodel.Field{
			StructName: "Invoice", Name: "billing_amount_minor", Type: "INTEGER",
			APIName:  "amount",
			APINames: schemamodel.TargetNames{GraphQL: "amountMinor"},
		},
	)
	db.Tables[0].APIName = "invoices"
	db.Tables[0].APINames = schemamodel.TargetNames{OpenAPI: "invoice_documents"}

	res, err := openapirender.Render(db, openapirender.Options{})
	c.Assert(err, qt.IsNil)

	var doc map[string]any
	c.Assert(yaml.Unmarshal(res.Data, &doc), qt.IsNil)
	schemas := doc["components"].(map[string]any)["schemas"].(map[string]any)

	// The table's own OpenAPI name wins over its shared one; the column has no
	// OpenAPI name, so the shared one answers and the GraphQL one is not read.
	props := schemas["invoice_documents"].(map[string]any)["properties"].(map[string]any)
	c.Assert(schemas["invoices"], qt.IsNil)
	c.Assert(props["amount"], qt.IsNotNil)
	c.Assert(props["amountMinor"], qt.IsNil)
}

func TestRenderRefusesAnInvalidOpenAPIComponentName(t *testing.T) {
	c := qt.New(t)
	db := apiNameFixture(
		schemamodel.Field{StructName: "Invoice", Name: "id", Type: "BIGSERIAL", Primary: true},
	)
	db.Tables[0].APINames.OpenAPI = "invoice documents"

	res, err := openapirender.Render(db, openapirender.Options{})

	c.Assert(err, qt.ErrorMatches,
		`table "invoices" declares openapi_name "invoice documents", which is not a valid OpenAPI component name`)
	c.Assert(res.Data, qt.HasLen, 0)
}

// tablesNamed is a schema of tables with the given names and one column each.
func tablesNamed(names ...string) *schemamodel.Database {
	db := &schemamodel.Database{}
	for _, name := range names {
		db.Tables = append(db.Tables, schemamodel.Table{StructName: name, Name: name})
		db.Fields = append(db.Fields, schemamodel.Field{StructName: name, Name: "id", Type: "INTEGER", Primary: true})
	}
	return db
}

func schemasOf(c *qt.C, data []byte) map[string]any {
	c.Helper()
	var doc map[string]any
	c.Assert(yaml.Unmarshal(data, &doc), qt.IsNil)
	return doc["components"].(map[string]any)["schemas"].(map[string]any)
}

func TestRenderWritesAValidComponentKeyForEveryTableName(t *testing.T) {
	tests := []struct {
		name     string
		tables   []string
		wantKeys []string
		// wantPaths and wantMessages are the warnings, one per adjusted name.
		wantPaths, wantMessages []string
	}{
		{
			name:     "a valid name stays as it is",
			tables:   []string{"order_items", "a.b-c"},
			wantKeys: []string{"a.b-c", "order_items"},
		},
		{
			name:      "a space and a letter outside ASCII",
			tables:    []string{"order items", "größe"},
			wantKeys:  []string{"gr__e", "order_items"},
			wantPaths: []string{"components.schemas.order_items", "components.schemas.gr__e"},
			wantMessages: []string{
				`the name of table "order items" is not a valid OpenAPI component name, so its key is "order_items"; ` +
					`declare an openapi_name to choose the key`,
				`the name of table "größe" is not a valid OpenAPI component name, so its key is "gr__e"; ` +
					`declare an openapi_name to choose the key`,
			},
		},
		{
			name:      "a table with a valid name keeps its key",
			tables:    []string{"order items", "order_items", "order+items"},
			wantKeys:  []string{"order_items", "order_items_2", "order_items_3"},
			wantPaths: []string{"components.schemas.order_items_2", "components.schemas.order_items_3"},
			wantMessages: []string{
				`the name of table "order items" is not a valid OpenAPI component name, so its key is "order_items_2"; ` +
					`declare an openapi_name to choose the key`,
				`the name of table "order+items" is not a valid OpenAPI component name, so its key is "order_items_3"; ` +
					`declare an openapi_name to choose the key`,
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			res, err := openapirender.Render(tablesNamed(test.tables...), openapirender.Options{})

			c.Assert(err, qt.IsNil)
			c.Assert(slices.Sorted(maps.Keys(schemasOf(c, res.Data))), qt.DeepEquals, test.wantKeys)
			var paths, messages []string
			for _, diagnostic := range res.Diagnostics {
				paths = append(paths, diagnostic.Path)
				messages = append(messages, diagnostic.Message)
			}
			c.Assert(paths, qt.DeepEquals, test.wantPaths)
			c.Assert(messages, qt.DeepEquals, test.wantMessages)
		})
	}
}

func TestRenderTakesNoKeyForATableTheFilterLeavesOut(t *testing.T) {
	c := qt.New(t)

	res, err := openapirender.Render(tablesNamed("order items", "users"), openapirender.Options{ExcludeTables: []string{"order items"}})

	c.Assert(err, qt.IsNil)
	c.Assert(slices.Sorted(maps.Keys(schemasOf(c, res.Data))), qt.DeepEquals, []string{"users"})
	c.Assert(res.Diagnostics, qt.HasLen, 0)
}
