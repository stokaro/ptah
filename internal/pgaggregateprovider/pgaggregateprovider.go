// Package pgaggregateprovider assembles the PostgreSQL aggregate owner of
// package pgaggregate as one engine provider: its codecs and services on the
// targets that have CREATE AGGREGATE, its reports, and its schema sources.
package pgaggregateprovider

import (
	"ptah.run/core/annotation"
	"ptah.run/core/hclext"
	"ptah.run/core/schemaext"
	"ptah.run/core/selectext"
	"ptah.run/core/sqlext"
	"ptah.run/core/yamlext"
	"ptah.run/engine"
	"ptah.run/feature/pgaggregate"
	"ptah.run/internal/pgaggregatesource"
)

// Provider returns a fresh descriptor of the owner. The runtime that selects
// it must also select a provider of each of its targets.
func Provider() engine.Provider {
	models := []schemaext.Kind{pgaggregate.Kind}
	changes := []schemaext.Kind{pgaggregate.ChangeKind}
	operations := []schemaext.Kind{pgaggregate.OperationKind}
	provider := engine.Provider{
		ID:          pgaggregate.Owner,
		Codecs:      pgaggregate.Codecs(),
		Selections:  []selectext.Extension{pgaggregate.Selections()},
		Annotations: []annotation.Extension{pgaggregatesource.Annotations()},
		HCL:         []hclext.Extension{pgaggregatesource.HCL()},
		SQL:         []sqlext.Extension{pgaggregatesource.SQL()},
		YAML:        []yamlext.Extension{pgaggregatesource.YAML()},
		// A view or a function may call the aggregate, so a target without it
		// refuses the declaration rather than leave it out.
		OffTarget: []engine.OffTargetPolicy{{Kinds: models, Action: schemaext.OffTargetRefuse, Label: "PostgreSQL aggregate"}},
	}
	for _, target := range pgaggregate.Targets() {
		provider.Conversions = append(provider.Conversions, engine.Conversion{Target: target, Kinds: models, Service: pgaggregate.ConvertService{}})
		provider.Comparisons = append(provider.Comparisons, engine.ObjectComparison{Target: target, Kinds: models, ChangeKinds: changes,
			Service: pgaggregate.CompareService{}})
		provider.Reversals = append(provider.Reversals, engine.Reversal{Target: target, Kinds: changes, Service: pgaggregate.ReverseService{}})
		provider.Planning = append(provider.Planning, engine.Planning{Target: target, Kinds: changes, OperationKinds: operations,
			Service: pgaggregate.PlanService{}})
		provider.Declarations = append(provider.Declarations, engine.DeclarationPlanning{Target: target, Kinds: models,
			OperationKinds: operations, Service: pgaggregate.PlanService{}})
	}
	for _, representation := range []schemaext.Representation{schemaext.Desired, schemaext.Observed} {
		provider.Reporting = append(provider.Reporting, engine.Reporting{Representation: representation,
			Definitions: pgaggregate.Definitions(), Service: pgaggregate.ReportService{}})
	}
	return provider
}
