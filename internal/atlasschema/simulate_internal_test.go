package atlasschema

// White-box testing required: normalizeBaselineSerialColumns adapts
// introspected PostgreSQL SERIAL columns for dev-database baseline
// recreation, and its effect is only observable through SQL executed against
// a live PostgreSQL server. The pure rewrite rules are asserted here; the
// end-to-end behavior is covered by the live schema apply verification.

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
)

func TestNextvalSequenceName(t *testing.T) {
	tests := []struct {
		name        string
		defaultExpr string
		want        string
	}{
		{name: "regclass cast", defaultExpr: `nextval('users_id_seq'::regclass)`, want: "users_id_seq"},
		{name: "plain", defaultExpr: `nextval('users_id_seq')`, want: "users_id_seq"},
		{name: "case insensitive prefix", defaultExpr: `NEXTVAL('users_id_seq')`, want: "users_id_seq"},
		{name: "schema qualified", defaultExpr: `nextval('public.users_id_seq'::regclass)`, want: "users_id_seq"},
		{name: "quoted identifier", defaultExpr: `nextval('"Users_id_seq"'::regclass)`, want: "Users_id_seq"},
		{name: "not nextval", defaultExpr: `now()`, want: ""},
		{name: "empty", defaultExpr: "", want: ""},
		{name: "missing quotes", defaultExpr: `nextval(users_id_seq)`, want: ""},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(nextvalSequenceName(test.defaultExpr), qt.Equals, test.want)
		})
	}
}

func TestNormalizeBaselineSerialColumns(t *testing.T) {
	t.Run("implicit serial sequence becomes SERIAL", func(t *testing.T) {
		c := qt.New(t)
		baseline := &schemamodel.Database{Fields: []schemamodel.Field{
			{Name: "id", Type: "integer", DefaultExpr: `nextval('users_id_seq'::regclass)`},
			{Name: "big_id", Type: "bigint", DefaultExpr: `nextval('users_big_id_seq'::regclass)`},
			{Name: "small_id", Type: "smallint", DefaultExpr: `nextval('users_small_id_seq'::regclass)`},
		}}

		normalizeTestSerial(baseline, "postgres", "id", "big_id", "small_id")

		c.Assert(baseline.Fields[0].Type, qt.Equals, "SERIAL")
		c.Assert(baseline.Fields[0].DefaultExpr, qt.Equals, "")
		c.Assert(baseline.Fields[1].Type, qt.Equals, "BIGSERIAL")
		c.Assert(baseline.Fields[2].Type, qt.Equals, "SMALLSERIAL")
	})

	t.Run("explicitly introspected sequence keeps its default", func(t *testing.T) {
		c := qt.New(t)
		baseline := &schemamodel.Database{
			Sequences: []schemamodel.Sequence{{Name: "order_number_seq"}},
			Fields: []schemamodel.Field{
				{Name: "order_number", Type: "integer", DefaultExpr: `nextval('order_number_seq'::regclass)`},
			},
		}

		normalizeTestSerial(baseline, "postgres")

		c.Assert(baseline.Fields[0].Type, qt.Equals, "integer")
		c.Assert(baseline.Fields[0].DefaultExpr, qt.Equals, `nextval('order_number_seq'::regclass)`)
	})

	t.Run("non integer type keeps its default", func(t *testing.T) {
		c := qt.New(t)
		baseline := &schemamodel.Database{Fields: []schemamodel.Field{
			{Name: "label", Type: "text", DefaultExpr: `nextval('labels_seq'::regclass)`},
		}}

		normalizeTestSerial(baseline, "postgres", "label")

		c.Assert(baseline.Fields[0].Type, qt.Equals, "text")
		c.Assert(baseline.Sequences, qt.HasLen, 1)
		c.Assert(baseline.Sequences[0].Name, qt.Equals, "labels_seq")
		c.Assert(baseline.Fields[0].DefaultExpr, qt.Equals, `nextval('labels_seq'::regclass)`)
	})

	t.Run("non postgres dialect is untouched", func(t *testing.T) {
		c := qt.New(t)
		baseline := &schemamodel.Database{Fields: []schemamodel.Field{
			{Name: "id", Type: "integer", DefaultExpr: `nextval('users_id_seq'::regclass)`},
		}}

		normalizeTestSerial(baseline, "mysql", "id")

		c.Assert(baseline.Fields[0].Type, qt.Equals, "integer")
		c.Assert(baseline.Fields[0].DefaultExpr, qt.Equals, `nextval('users_id_seq'::regclass)`)
	})
}

func TestGeneratedColumnDevContainerSelection(t *testing.T) {
	c := qt.New(t)
	opts := ApplyOptions{DevURL: "docker://postgres/16/dev/too/many/segments", forLater: true}
	desired := &schemamodel.Database{Fields: []schemamodel.Field{{Name: "g", GeneratedExpression: "x * 2"}}}
	_, err := applyCompareOptions(t.Context(), opts, "postgres", desired, &catalog.Database{})
	c.Assert(err, qt.IsNil)
	// Invalid provisioning input exercises URL resolution without a daemon.
	opts.forLater = false
	_, err = applyCompareOptions(t.Context(), opts, "postgres", desired, &catalog.Database{})
	c.Assert(err, qt.ErrorMatches, "resolve .*")
}

func TestRehearsalSequenceReadersFollowCatalogLinks(t *testing.T) {
	c := qt.New(t)
	db := &catalog.Database{Tables: []catalog.Table{
		{Schema: "a", Columns: []catalog.Column{{OwnedSequence: "s"}}},
		{Schema: "b", Columns: []catalog.Column{{OwnedSequence: "s"}, {DefaultSequenceSchema: "a", DefaultSequence: "s", ColumnDefault: new(`nextval('s'::regclass)`)}}},
	}}
	c.Assert(sequenceReaders(db), qt.DeepEquals, map[sequenceID]int{{"a", "s"}: 2, {"b", "s"}: 1})
}

func normalizeTestSerial(baseline *schemamodel.Database, dialect string, owned ...string) {
	baseline.Tables = []schemamodel.Table{{Name: "users"}}
	table := catalog.Table{Name: "users"}
	for _, field := range baseline.Fields {
		column := catalog.Column{Name: field.Name, DataType: field.Type, ColumnDefault: new(field.DefaultExpr)}
		if slices.Contains(owned, field.Name) {
			column.OwnedSequence = nextvalSequenceName(field.DefaultExpr)
		}
		table.Columns = append(table.Columns, column)
	}
	recreateOwnedSequences(baseline, &catalog.Database{Tables: []catalog.Table{table}}, dialect)
}
