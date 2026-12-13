package chstated_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chstated"
)

// indexCoverage records knowledge of the skipping indexes of a read.
func indexCoverage(c *qt.C, knowledge schemaext.Knowledge) schemaext.Coverage {
	c.Helper()
	owned := make([]schemaext.OwnedCodec, 0, 2)
	for _, codec := range chschema.IndexCodecs() {
		owned = append(owned, schemaext.OwnedCodec{Owner: chschema.Owner, Codec: codec})
	}
	registry := must.Must(schemaext.NewRegistry(owned...))
	var kinds []schemaext.KindCoverage
	for _, model := range registry.Definitions() {
		if model.Kind == chschema.IndexKind && model.Representation == schemaext.Observed {
			kinds = append(kinds, schemaext.KindCoverage{Model: model, Knowledge: schemaext.GlobalKnowledge(knowledge)})
		}
	}
	c.Assert(kinds, qt.HasLen, 1)
	return must.Must(schemaext.NewCoverage(schemaext.Observed, kinds, nil))
}

// kindsCoverage records knowledge of each ClickHouse kind of a read, as one
// read records its skipping indexes and its refresh schedules.
func kindsCoverage(c *qt.C, known map[schemaext.Kind]schemaext.Knowledge) schemaext.Coverage {
	c.Helper()
	var owned []schemaext.OwnedCodec
	for _, codec := range slices.Concat(chschema.IndexCodecs(), chschema.RefreshCodecs()) {
		owned = append(owned, schemaext.OwnedCodec{Owner: chschema.Owner, Codec: codec})
	}
	registry := must.Must(schemaext.NewRegistry(owned...))
	var kinds []schemaext.KindCoverage
	for _, model := range registry.Definitions() {
		knowledge, ok := known[model.Kind]
		if ok && model.Representation == schemaext.Observed {
			kinds = append(kinds, schemaext.KindCoverage{Model: model, Knowledge: schemaext.GlobalKnowledge(knowledge)})
		}
	}
	c.Assert(kinds, qt.HasLen, len(known))
	return must.Must(schemaext.NewCoverage(schemaext.Observed, kinds, nil))
}

// oneView records an unknown refresh schedule of the view analytics.mv.
func oneView(knowledge schemaext.Knowledge) []schemaext.SubjectCoverage {
	builder := objectidentity.NewBuilder(identifier.ForDialect(platform.ClickHouse))
	return []schemaext.SubjectCoverage{{
		Kind: chschema.RefreshKind, Subject: builder.SchemaScopedParts(objectidentity.KindMatView, "analytics", "mv"), Knowledge: knowledge,
	}}
}

// TestRequireIndexesPart_HappyPath asks [chstated.Require] for the
// [chstated.Indexes] part and passes a read that established the skipping
// indexes, and one that carries no ClickHouse index record, such as a read of
// another dialect.
func TestRequireIndexesPart_HappyPath(t *testing.T) {
	t.Run("established", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(chstated.Require(indexCoverage(c, schemaext.Knowledge{State: schemaext.Complete}), "a SQL document", chstated.Indexes), qt.IsNil)
	})
	t.Run("no record", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(chstated.Require(schemaext.Coverage{}, "a SQL document", chstated.Indexes, chstated.Schedules), qt.IsNil)
	})
}

// TestRequireIndexesPart_FailurePath asks [chstated.Require] for the
// [chstated.Indexes] part and refuses a read whose skipping indexes are
// unknown, naming the reason, the format and, for a refusal of the account,
// the table to grant SELECT on.
func TestRequireIndexesPart_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		knowledge schemaext.Knowledge
		wantErr   string
	}{
		{
			name: "a refused read",
			knowledge: schemaext.Knowledge{State: schemaext.Uninspected,
				Reason: "the account may not read system.data_skipping_indices, so the skipping indexes are unknown"},
			wantErr: "unsupported feature: ClickHouse skipping indexes were not captured \\(the account may not read " +
				"system.data_skipping_indices, so the skipping indexes are unknown\\), and a DBML document states every " +
				"skipping index, so each table would be written without its indexes; grant SELECT on " +
				"system.data_skipping_indices to the connection's user",
		},
		{
			name:      "a catalog the server lacks",
			knowledge: schemaext.Knowledge{State: schemaext.Uninspected, Reason: "the server has no system.data_skipping_indices table"},
			wantErr: "unsupported feature: ClickHouse skipping indexes were not captured \\(the server has no " +
				"system.data_skipping_indices table\\), and a DBML document states every skipping index, so each table " +
				"would be written without its indexes",
		},
		{
			name:      "an unrepresentable index",
			knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "unparsed"},
			wantErr: "unsupported feature: ClickHouse skipping indexes were not captured \\(unparsed\\), and a DBML " +
				"document states every skipping index, so each table would be written without its indexes",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := chstated.Require(indexCoverage(c, test.knowledge), "a DBML document", chstated.Indexes)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
		})
	}
}

// TestRequireSchedulesPart_HappyPath asks [chstated.Require] for the
// [chstated.Schedules] part and passes a read that established every
// schedule.
func TestRequireSchedulesPart_HappyPath(t *testing.T) {
	c := qt.New(t)
	complete := schemaext.Knowledge{State: schemaext.Complete}
	known := must.Must(chschema.RefreshCoverage(schemaext.Observed, complete, oneView(complete)))
	c.Assert(chstated.Require(known, "a SQL document", chstated.Schedules), qt.IsNil)
}

// TestRequireSchedulesPart_FailurePath asks [chstated.Require] for the
// [chstated.Schedules] part and refuses a read that could not establish
// the schedules as a whole, or one view's.
func TestRequireSchedulesPart_FailurePath(t *testing.T) {
	complete := schemaext.Knowledge{State: schemaext.Complete}
	refused := schemaext.Knowledge{State: schemaext.Uninspected,
		Reason: "the account may not read system.view_refreshes, so which views refresh on a schedule is unknown"}
	tests := []struct {
		name    string
		known   schemaext.Coverage
		wantErr string
	}{
		{
			name:  "the whole kind",
			known: must.Must(chschema.RefreshCoverage(schemaext.Observed, refused, nil)),
			wantErr: "unsupported feature: ClickHouse refresh schedules were not captured \\(the account may not read " +
				"system.view_refreshes, so which views refresh on a schedule is unknown\\), and a SQL document states every " +
				"schedule; grant SELECT on system.view_refreshes to the connection's user",
		},
		{
			name:  "one view",
			known: must.Must(chschema.RefreshCoverage(schemaext.Observed, complete, oneView(refused))),
			wantErr: "unsupported feature: materialized view analytics.mv: its refresh schedule was not captured \\(the " +
				"account may not read system.view_refreshes, so which views refresh on a schedule is unknown\\), and a SQL " +
				"document states every schedule, so the view would be written as a plain one; grant SELECT on " +
				"system.view_refreshes to the connection's user",
		},
		{
			name: "one view whose clause the reader could not parse",
			known: must.Must(chschema.RefreshCoverage(schemaext.Observed, complete,
				oneView(schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "unparsed clause"}))),
			wantErr: "unsupported feature: materialized view analytics.mv: its refresh schedule was not captured " +
				"\\(unparsed clause\\), and a SQL document states every schedule, so the view would be written as a plain one",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := chstated.Require(test.known, "a SQL document", chstated.Schedules)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
		})
	}
}

// TestRequire_NamesEveryMissingPart refuses a read that could establish
// neither the skipping indexes nor the refresh schedules, naming both in the
// order the caller lists them, so the account's owner grants both tables
// after one run. A part the caller does not ask for is not named.
func TestRequire_NamesEveryMissingPart(t *testing.T) {
	c := qt.New(t)
	known := kindsCoverage(c, map[schemaext.Kind]schemaext.Knowledge{
		chschema.IndexKind: {State: schemaext.Uninspected,
			Reason: "the account may not read system.data_skipping_indices, so the skipping indexes are unknown"},
		chschema.RefreshKind: {State: schemaext.Uninspected,
			Reason: "the account may not read system.view_refreshes, so which views refresh on a schedule is unknown"},
	})

	both := chstated.Require(known, "a SQL document", chstated.Schedules, chstated.Indexes)
	indexesOnly := chstated.Require(known, "a DBML document", chstated.Indexes)

	c.Assert(both, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(both, qt.ErrorMatches, "unsupported feature: ClickHouse refresh schedules were not captured \\(the account may not "+
		"read system.view_refreshes, so which views refresh on a schedule is unknown\\), and a SQL document states every "+
		"schedule; grant SELECT on system.view_refreshes to the connection's user; and ClickHouse skipping indexes were not "+
		"captured \\(the account may not read system.data_skipping_indices, so the skipping indexes are unknown\\), and a SQL "+
		"document states every skipping index, so each table would be written without its indexes; grant SELECT on "+
		"system.data_skipping_indices to the connection's user")
	c.Assert(indexesOnly, qt.ErrorMatches, "unsupported feature: ClickHouse skipping indexes were not captured .*")
	c.Assert(indexesOnly, qt.Not(qt.ErrorMatches), ".*refresh schedules.*")
}
