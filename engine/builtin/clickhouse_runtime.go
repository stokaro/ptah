package builtin

import (
	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chcompare"
	"ptah.run/dialect/clickhouse/chconvert"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chlint"
	"ptah.run/dialect/clickhouse/chplan"
	"ptah.run/dialect/clickhouse/chprepare"
	"ptah.run/dialect/clickhouse/chprobe"
	"ptah.run/dialect/clickhouse/chreport"
	"ptah.run/dialect/clickhouse/chreverse"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/clickhouse/chsource"
	"ptah.run/engine"
)

// registerClickHouseServices assembles the ClickHouse owner. Table storage,
// skipping-index settings, materialized view refresh schedules, view security
// and row policies register their comparison, planning, reversal and reporting
// services together, so no stage can accept a model another stage would
// refuse or ignore. A materialized view's storage holds no value, so it
// registers only its codecs and the comparison that reports what a read could
// not describe.
//
// Row policies are the owner's alone (ADR 0020): a source reads a declaration
// scoped to ClickHouse as one, the reader reports each policy on a table of the
// database as one, and a shared row-level security declaration is refused on
// this target. A selector names a row policy through its table, and one that
// names every row policy keeps the read off the catalog that lists them.
func registerClickHouseServices(provider *engine.Provider, name string) {
	provider.Lint = append(provider.Lint, engine.Lint{Rules: chlint.Rules(), Service: chlint.Service{}})
	provider.Annotations = append(provider.Annotations, chsource.Annotations())
	provider.YAML = append(provider.YAML, chsource.YAML())
	provider.HCL = append(provider.HCL, chsource.HCL())
	provider.SQL = append(provider.SQL, chsource.SQL())
	provider.Selections = append(provider.Selections, chsource.Selections())
	provider.Targets[0].Preparation = chprepare.Service{}
	provider.Targets[0].Creations = chprepare.Service{}
	provider.Codecs = append(provider.Codecs, chschema.Codecs()...)
	provider.Codecs = append(provider.Codecs, chschema.IndexCodecs()...)
	provider.Codecs = append(provider.Codecs, chschema.RefreshCodecs()...)
	provider.Codecs = append(provider.Codecs, chschema.ViewStorageCodecs()...)
	provider.Codecs = append(provider.Codecs, chschema.ViewSecurityCodecs()...)
	provider.Codecs = append(provider.Codecs, chschema.RowPolicyCodecs()...)
	provider.Codecs = append(provider.Codecs, chschema.WorkloadEntityCodecs()...)
	provider.Codecs = append(provider.Codecs, chschema.ColumnCodecs()...)
	provider.Codecs = append(provider.Codecs, chdiff.Codecs()...)
	provider.Codecs = append(provider.Codecs, chdiff.IndexCodecs()...)
	provider.Codecs = append(provider.Codecs, chdiff.RefreshCodecs()...)
	provider.Codecs = append(provider.Codecs, chdiff.ViewSecurityCodecs()...)
	provider.Codecs = append(provider.Codecs, chdiff.RowPolicyCodecs()...)
	provider.Codecs = append(provider.Codecs, chdiff.WorkloadEntityCodecs()...)
	provider.Codecs = append(provider.Codecs, chdiff.ColumnCodecs()...)
	provider.Codecs = append(provider.Codecs, chast.Codecs()...)
	provider.Properties = []engine.PropertySource{
		{Target: name, Format: schemaext.TablePlatformProperties, Definitions: chsource.Definitions(), Service: chsource.Service{}},
		{Target: name, Format: schemaext.IndexPlatformProperties, Definitions: chsource.IndexDefinitions(), Service: chsource.IndexService{}},
	}
	provider.Conversions = []engine.Conversion{{Target: name,
		Kinds: []schemaext.Kind{
			chschema.TableKind, chschema.IndexKind, chschema.RefreshKind, chschema.ViewStorageKind, chschema.RowPolicyKind, chschema.ColumnKind,
			chschema.WorkloadEntityKind, chschema.ViewSecurityKind,
		}, Service: chconvert.Service{}}}
	// A description that does not describe policies, such as an export of a
	// read whose account may not read system.row_policies, describes none of
	// the owner's row policies either, so a plan from it keeps the policies
	// the server holds.
	provider.CoverageLimits = append(provider.CoverageLimits,
		schemaext.LimitMapping{Header: coverage.Policy, Model: chschema.RowPolicyKind, Names: rowPolicyNames})
	// A read whose account could not inspect the server's workload entities
	// records the owner's own kind for them, which a document exported from
	// it carries in its header. No ClickHouse document claims to describe
	// workload entities, so the record limits no claim and maps onto no model.
	provider.CoverageKinds = append(provider.CoverageKinds, chschema.WorkloadEntityNotDescribed)
	provider.Comparisons = []engine.ObjectComparison{
		{Target: name, Kinds: []schemaext.Kind{chschema.RowPolicyKind},
			ChangeKinds: []schemaext.Kind{chdiff.RowPolicyKind}, OutlivesParent: true, Service: chcompare.RowPolicyService{}},
		{Target: name, Kinds: []schemaext.Kind{chschema.WorkloadEntityKind},
			ChangeKinds: []schemaext.Kind{chdiff.WorkloadEntityKind}, Service: chcompare.WorkloadEntityService{}},
	}
	provider.Normalizations = []engine.Normalization{{Target: name, Kinds: []schemaext.Kind{chschema.RowPolicyKind}, Service: chprobe.Service{}}}
	provider.FacetComparisons = []engine.FacetComparison{
		{
			Target: name, OwnerKinds: []objectidentity.Kind{objectidentity.KindTable},
			Kinds: []schemaext.Kind{chschema.TableKind}, ChangeKinds: []schemaext.Kind{chdiff.TableKind}, Service: chcompare.Service{},
		},
		{
			Target: name, OwnerKinds: []objectidentity.Kind{objectidentity.KindIndex},
			Kinds: []schemaext.Kind{chschema.IndexKind}, ChangeKinds: []schemaext.Kind{chdiff.IndexKind}, Service: chcompare.IndexService{},
		},
		{
			Target: name, OwnerKinds: []objectidentity.Kind{objectidentity.KindMatView},
			Kinds: []schemaext.Kind{chschema.RefreshKind}, ChangeKinds: []schemaext.Kind{chdiff.RefreshKind}, Service: chcompare.RefreshService{},
		},
		{
			Target: name, OwnerKinds: []objectidentity.Kind{objectidentity.KindView, objectidentity.KindMatView},
			Kinds: []schemaext.Kind{chschema.ViewStorageKind}, Service: chcompare.ViewStorageService{},
		},
		{
			Target: name, OwnerKinds: []objectidentity.Kind{objectidentity.KindView, objectidentity.KindMatView},
			Kinds: []schemaext.Kind{chschema.ViewSecurityKind}, ChangeKinds: []schemaext.Kind{chdiff.ViewSecurityKind}, Service: chcompare.ViewSecurityService{},
		},
		{
			Target: name, OwnerKinds: []objectidentity.Kind{objectidentity.KindColumn},
			Kinds: []schemaext.Kind{chschema.ColumnKind}, ChangeKinds: []schemaext.Kind{chdiff.ColumnKind}, Service: chcompare.ColumnService{},
		},
	}
	provider.Planning = []engine.Planning{
		{
			Target: name, Kinds: []schemaext.Kind{chdiff.TableKind}, ParentKinds: []schemaext.Kind{chschema.TableKind},
			OperationKinds: []schemaext.Kind{chast.AlterStorageKind}, Service: chplan.Service{},
		},
		{
			Target: name, Kinds: []schemaext.Kind{chdiff.IndexKind}, ParentKinds: []schemaext.Kind{chschema.IndexKind},
			OperationKinds: []schemaext.Kind{chast.DropSkippingIndexKind, chast.AddSkippingIndexKind}, Service: chplan.IndexService{},
		},
		{
			Target: name, Kinds: []schemaext.Kind{chdiff.RefreshKind},
			OperationKinds: []schemaext.Kind{chast.ModifyRefreshKind}, Service: chplan.RefreshService{},
		},
		{
			Target: name, Kinds: []schemaext.Kind{chdiff.ViewSecurityKind},
			OperationKinds: []schemaext.Kind{chast.ModifyViewSecurityKind}, Service: chplan.ViewSecurityService{},
		},
		{
			Target: name, Kinds: []schemaext.Kind{chdiff.ColumnKind}, ParentKinds: []schemaext.Kind{chschema.ColumnKind},
			OperationKinds: []schemaext.Kind{chast.ModifyColumnStorageKind}, Service: chplan.ColumnService{},
		},
		{
			Target: name, Kinds: []schemaext.Kind{chdiff.RowPolicyKind}, ParentKinds: []schemaext.Kind{chschema.RowPolicyKind},
			OperationKinds: []schemaext.Kind{chast.RowPolicyKind}, Service: chplan.RowPolicyService{},
		},
		{
			Target: name, Kinds: []schemaext.Kind{chdiff.WorkloadEntityKind},
			OperationKinds: []schemaext.Kind{chast.WorkloadEntityKind}, Service: chplan.WorkloadEntityService{},
		},
	}
	provider.Declarations = append(provider.Declarations, engine.DeclarationPlanning{Target: name,
		Kinds: []schemaext.Kind{chschema.WorkloadEntityKind}, OperationKinds: []schemaext.Kind{chast.WorkloadEntityKind},
		Service: chplan.WorkloadEntityService{}})
	provider.Reversals = []engine.Reversal{
		{Target: name, Kinds: []schemaext.Kind{chdiff.TableKind}, Service: chreverse.Service{}},
		{Target: name, Kinds: []schemaext.Kind{chdiff.IndexKind}, Service: chreverse.IndexService{}},
		{Target: name, Kinds: []schemaext.Kind{chdiff.RefreshKind}, Service: chreverse.RefreshService{}},
		{Target: name, Kinds: []schemaext.Kind{chdiff.ViewSecurityKind}, Service: chreverse.ViewSecurityService{}},
		{Target: name, Kinds: []schemaext.Kind{chdiff.ColumnKind}, Service: chreverse.ColumnService{}},
		{Target: name, Kinds: []schemaext.Kind{chdiff.RowPolicyKind}, Service: chreverse.RowPolicyService{}},
		{Target: name, Kinds: []schemaext.Kind{chdiff.WorkloadEntityKind}, Service: chreverse.WorkloadEntityService{}},
	}
	for _, representation := range []schemaext.Representation{schemaext.Desired, schemaext.Observed} {
		provider.Reporting = append(provider.Reporting,
			engine.Reporting{Representation: representation, Definitions: chreport.Definitions(), Service: chreport.Service{}},
			engine.Reporting{Representation: representation, Definitions: chreport.IndexDefinitions(), Service: chreport.IndexService{}},
			engine.Reporting{Representation: representation, Definitions: chreport.RefreshDefinitions(), Service: chreport.RefreshService{}},
			engine.Reporting{Representation: representation, Definitions: chreport.ViewStorageDefinitions(), Service: chreport.ViewStorageService{}},
			engine.Reporting{Representation: representation, Definitions: chreport.ViewSecurityDefinitions(), Service: chreport.ViewSecurityService{}},
			engine.Reporting{Representation: representation, Definitions: chreport.ColumnDefinitions(), Service: chreport.ColumnService{}},
			engine.Reporting{Representation: representation, Definitions: chreport.RowPolicyDefinitions(), Service: chreport.RowPolicyService{}},
			engine.Reporting{Representation: representation, Definitions: chreport.WorkloadEntityDefinitions(), Service: chreport.WorkloadEntityService{}},
		)
	}
}

// rowPolicyNames are the spellings a not-described record may name a row
// policy by: its name as written and as compared.
func rowPolicyNames(ref objectidentity.ID) []string {
	return []string{ref.Name.Source, ref.Name.Normalized}
}
