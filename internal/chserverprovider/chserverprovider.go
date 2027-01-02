// Package chserverprovider assembles the owners of the objects a ClickHouse
// server keeps beside its databases, package chprofile's settings profiles and
// package chcollection's named collections, as engine providers: their codecs
// and services on ClickHouse, their reports, and their schema sources.
package chserverprovider

import (
	"ptah.run/core/annotation"
	"ptah.run/core/coverage"
	"ptah.run/core/featureplan"
	"ptah.run/core/hclext"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/selectext"
	"ptah.run/core/sqlext"
	"ptah.run/core/yamlext"
	"ptah.run/dialect/clickhouse/chcollection"
	"ptah.run/dialect/clickhouse/chprofile"
	"ptah.run/engine"
	"ptah.run/internal/chserversource"
)

// owner is what the two kinds state in their own words; everything else of
// their descriptors is alike.
type owner struct {
	id                       string
	model, change, operation schemaext.Kind
	label                    string
	notDescribed             coverage.Kind
	codecs                   []schemaext.Codec
	selections               selectext.Extension
	annotations              annotation.Extension
	hcl                      hclext.Extension
	sql                      sqlext.Extension
	yaml                     yamlext.Extension
	convert                  schemaext.ConversionService
	compare                  schemaext.ObjectComparisonService
	reverse                  schemaext.ReversalService
	plan                     planner
	definitions              []schemaext.ReportDefinition
	report                   schemaext.ReportingService
}

// planner plans the changes of a migration and the declarations of a render.
type planner interface {
	featureplan.Service
	featureplan.DeclarationService
}

// Profiles returns a fresh descriptor of the settings profile owner. The
// runtime that selects it must also select the ClickHouse provider.
func Profiles() engine.Provider {
	return provider(owner{id: chprofile.Owner, model: chprofile.Kind, change: chprofile.ChangeKind, operation: chprofile.OperationKind,
		label: "ClickHouse settings profile", notDescribed: chprofile.NotDescribed, codecs: chprofile.Codecs(), selections: chprofile.Selections(),
		annotations: chserversource.ProfileAnnotations(), hcl: chserversource.ProfileHCL(), sql: chserversource.ProfileSQL(), yaml: chserversource.ProfileYAML(),
		convert: chprofile.ConvertService{}, compare: chprofile.CompareService{}, reverse: chprofile.ReverseService{}, plan: chprofile.PlanService{},
		definitions: chprofile.Definitions(), report: chprofile.ReportService{}})
}

// Collections returns a fresh descriptor of the named collection owner. The
// runtime that selects it must also select the ClickHouse provider.
func Collections() engine.Provider {
	return provider(owner{id: chcollection.Owner, model: chcollection.Kind, change: chcollection.ChangeKind, operation: chcollection.OperationKind,
		label: "ClickHouse named collection", notDescribed: chcollection.NotDescribed, codecs: chcollection.Codecs(), selections: chcollection.Selections(),
		annotations: chserversource.CollectionAnnotations(), hcl: chserversource.CollectionHCL(), sql: chserversource.CollectionSQL(), yaml: chserversource.CollectionYAML(),
		convert: chcollection.ConvertService{}, compare: chcollection.CompareService{}, reverse: chcollection.ReverseService{}, plan: chcollection.PlanService{},
		definitions: chcollection.Definitions(), report: chcollection.ReportService{}})
}

// provider assembles the descriptor. A role may count on the limits of its
// profile and a table on the credentials of its collection, so a target without
// them refuses the declaration rather than leave it out.
func provider(o owner) engine.Provider {
	models, changes, operations := []schemaext.Kind{o.model}, []schemaext.Kind{o.change}, []schemaext.Kind{o.operation}
	descriptor := engine.Provider{
		ID: o.id, Codecs: o.codecs, Selections: []selectext.Extension{o.selections}, CoverageKinds: []coverage.Kind{o.notDescribed},
		CoverageLimits: []schemaext.LimitMapping{{Header: o.notDescribed, Model: o.model, Names: func(ref objectidentity.ID) []string { return []string{ref.Name.Source} }}},
		Annotations:    []annotation.Extension{o.annotations}, HCL: []hclext.Extension{o.hcl}, SQL: []sqlext.Extension{o.sql}, YAML: []yamlext.Extension{o.yaml},
		OffTarget:    []engine.OffTargetPolicy{{Kinds: models, Action: schemaext.OffTargetRefuse, Label: o.label}},
		Conversions:  []engine.Conversion{{Target: platform.ClickHouse, Kinds: models, Service: o.convert}},
		Comparisons:  []engine.ObjectComparison{{Target: platform.ClickHouse, Kinds: models, ChangeKinds: changes, Service: o.compare}},
		Reversals:    []engine.Reversal{{Target: platform.ClickHouse, Kinds: changes, Service: o.reverse}},
		Planning:     []engine.Planning{{Target: platform.ClickHouse, Kinds: changes, OperationKinds: operations, Service: o.plan}},
		Declarations: []engine.DeclarationPlanning{{Target: platform.ClickHouse, Kinds: models, OperationKinds: operations, Service: o.plan}},
	}
	for _, representation := range []schemaext.Representation{schemaext.Desired, schemaext.Observed} {
		descriptor.Reporting = append(descriptor.Reporting, engine.Reporting{Representation: representation, Definitions: o.definitions, Service: o.report})
	}
	return descriptor
}
