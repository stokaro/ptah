package builtin

import (
	"slices"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlast"
	"ptah.run/dialect/mysql/mysqlcompare"
	"ptah.run/dialect/mysql/mysqlconvert"
	"ptah.run/dialect/mysql/mysqldiff"
	"ptah.run/dialect/mysql/mysqllint"
	"ptah.run/dialect/mysql/mysqlplan"
	"ptah.run/dialect/mysql/mysqlprepare"
	"ptah.run/dialect/mysql/mysqlreport"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/dialect/mysql/mysqlsecondary"
	"ptah.run/dialect/mysql/mysqlsource"
	"ptah.run/engine"
	"ptah.run/internal/mysqlengine"
)

// registerMySQLServices assembles the MySQL-family owner on the mysql
// target's provider, for the mysql and mariadb targets alike: the options a
// table and an index are created with, read from platform properties and the
// common engine, an index's block-size hint, and the character set and ON
// UPDATE clause of a column. Every stage is registered together, so no stage
// can accept a value another would refuse or ignore.
//
// The common column and index changes carry automatic updates and
// FULLTEXT parsers. A changed block-size hint has its own change
// service and replaces the index in either direction.
func registerMySQLServices(provider *engine.Provider) {
	provider.Targets[0].Creations = mysqlconvert.CreationService{}
	provider.Targets[0].ReadBack = mysqlconvert.ReadBack{}
	// The character sets that decide a collation the declaration leaves to
	// the server are the owner's settings.
	provider.Targets[0].Preparation = mysqlprepare.Service{}
	// The reader reports an engine among the owner's table options, whatever
	// place the declaration states it in.
	provider.Targets[0].Lowering = mysqlengine.Lowering{}
	// The MySQL owner checks its lint rules for both engines of the family;
	// each rule names the targets it judges.
	provider.Lint = append(provider.Lint, engine.Lint{Rules: mysqllint.Rules(), Service: mysqllint.Service{}})
	provider.Annotations = append(provider.Annotations, mysqlsource.Annotations())
	provider.YAML = append(provider.YAML, mysqlsource.YAML())
	provider.HCL = append(provider.HCL, mysqlsource.HCL())
	provider.SQL = append(provider.SQL, mysqlsource.SQL())
	provider.Codecs = append(provider.Codecs, slices.Concat(
		mysqlschema.TableCodecs(), []schemaext.Codec{mysqldiff.TableCodec()},
		mysqlschema.IndexCodecs(),
		mysqlschema.IndexBlockSizeCodecs(), []schemaext.Codec{mysqldiff.IndexBlockSizeCodec()}, mysqlast.Codecs(),
		mysqlschema.ColumnSettingsCodecs(),
		mysqlschema.PartitionCodecs(), []schemaext.Codec{mysqldiff.PartitionCodec()}, mysqlast.PartitionCodecs())...)
	tables := []schemaext.Kind{mysqlschema.TableKind}
	indexes := []schemaext.Kind{mysqlschema.IndexKind}
	blockSizes := []schemaext.Kind{mysqlschema.IndexBlockSizeKind}
	columns := []schemaext.Kind{mysqlschema.ColumnSettingsKind}
	partitions := []schemaext.Kind{mysqlschema.PartitionKind}
	for _, target := range mysqlschema.Targets() {
		provider.Properties = append(provider.Properties,
			engine.PropertySource{Target: target, Format: schemaext.TablePlatformProperties, Definitions: mysqlsource.Definitions(), Service: mysqlsource.Service{}},
			engine.PropertySource{Target: target, Format: schemaext.IndexPlatformProperties, Definitions: mysqlsource.IndexDefinitions(), Service: mysqlsource.IndexService{}},
			engine.PropertySource{Target: target, Format: schemaext.ColumnPlatformProperties, Definitions: mysqlsource.ColumnDefinitions(), Service: mysqlsource.ColumnService{}},
		)
		provider.Conversions = append(provider.Conversions,
			engine.Conversion{Target: target, Kinds: tables, Service: mysqlconvert.TableService{}},
			engine.Conversion{Target: target, Kinds: indexes, Service: mysqlconvert.IndexService{}},
			engine.Conversion{Target: target, Kinds: blockSizes, Service: mysqlconvert.IndexBlockSizeService{}},
			engine.Conversion{Target: target, Kinds: columns, Service: mysqlconvert.ColumnService{}},
			engine.Conversion{Target: target, Kinds: partitions, Service: mysqlconvert.PartitionService{}},
		)
		provider.FacetComparisons = append(provider.FacetComparisons,
			engine.FacetComparison{
				Target: target, OwnerKinds: []objectidentity.Kind{objectidentity.KindTable},
				Kinds: tables, ChangeKinds: []schemaext.Kind{mysqldiff.TableKind}, Service: mysqlcompare.TableService{},
			},
			engine.FacetComparison{
				Target: target, OwnerKinds: []objectidentity.Kind{objectidentity.KindIndex},
				Kinds: indexes, Service: mysqlcompare.IndexService{},
			},
			engine.FacetComparison{
				Target: target, OwnerKinds: []objectidentity.Kind{objectidentity.KindIndex, objectidentity.KindPrimaryKey},
				Kinds: blockSizes, ChangeKinds: []schemaext.Kind{mysqldiff.IndexBlockSizeKind}, Service: mysqlcompare.IndexBlockSizeService{},
			},
			engine.FacetComparison{
				Target: target, OwnerKinds: []objectidentity.Kind{objectidentity.KindColumn},
				Kinds: columns, Service: mysqlcompare.ColumnService{},
			},
			engine.FacetComparison{
				Target: target, OwnerKinds: []objectidentity.Kind{objectidentity.KindTable},
				Kinds: partitions, ChangeKinds: []schemaext.Kind{mysqldiff.PartitionKind}, Service: mysqlcompare.PartitionService{},
			},
		)
		provider.Planning = append(provider.Planning,
			engine.Planning{Target: target, ParentKinds: tables, Service: mysqlplan.TableService{}},
			engine.Planning{Target: target, ParentKinds: indexes, Service: mysqlplan.IndexService{}},
			engine.Planning{Target: target, Kinds: []schemaext.Kind{mysqldiff.IndexBlockSizeKind}, ParentKinds: blockSizes,
				OperationKinds: []schemaext.Kind{mysqlast.ReplaceIndexKind}, Service: mysqlplan.IndexBlockSizeService{}},
			engine.Planning{Target: target, ParentKinds: columns, Service: mysqlplan.ColumnService{}},
			engine.Planning{Target: target, Kinds: []schemaext.Kind{mysqldiff.PartitionKind}, ParentKinds: partitions,
				OperationKinds: []schemaext.Kind{mysqlast.AlterPartitioningKind}, Service: mysqlplan.PartitionService{}},
		)
		provider.Reversals = append(provider.Reversals,
			engine.Reversal{Target: target, Kinds: []schemaext.Kind{mysqldiff.IndexBlockSizeKind}, Service: mysqlplan.ReversalService{}},
			engine.Reversal{Target: target, Kinds: []schemaext.Kind{mysqldiff.PartitionKind}, Service: mysqlplan.PartitionReversalService{}})
	}
	for _, representation := range []schemaext.Representation{schemaext.Desired, schemaext.Observed} {
		provider.Reporting = append(provider.Reporting,
			engine.Reporting{Representation: representation, Definitions: mysqlreport.TableDefinitions(), Service: mysqlreport.TableService{}},
			engine.Reporting{Representation: representation, Definitions: mysqlreport.IndexDefinitions(), Service: mysqlreport.IndexService{}},
			engine.Reporting{Representation: representation, Definitions: mysqlreport.IndexBlockSizeDefinitions(), Service: mysqlreport.IndexBlockSizeService{}},
			engine.Reporting{Representation: representation, Definitions: mysqlreport.ColumnDefinitions(), Service: mysqlreport.ColumnService{}},
			engine.Reporting{Representation: representation, Definitions: mysqlreport.PartitionDefinitions(), Service: mysqlreport.PartitionService{}},
		)
	}
	registerMySQLSecondaryEngine(provider)
}

// registerMySQLSecondaryEngine registers a table's SECONDARY_ENGINE and a
// column's NOT SECONDARY on the mysql target, the one engine of the family
// that has them.
func registerMySQLSecondaryEngine(provider *engine.Provider) {
	const target = platform.MySQL
	kinds := []schemaext.Kind{mysqlsecondary.EngineKind, mysqlsecondary.ColumnKind}
	provider.Annotations = append(provider.Annotations, mysqlsecondary.Annotations())
	provider.YAML = append(provider.YAML, mysqlsecondary.YAML())
	provider.HCL = append(provider.HCL, mysqlsecondary.HCL())
	provider.SQL = append(provider.SQL, mysqlsecondary.SQL())
	provider.Codecs = append(provider.Codecs, slices.Concat(mysqlsecondary.Codecs(),
		[]schemaext.Codec{mysqlsecondary.EngineChangeCodec()}, mysqlsecondary.OperationCodecs())...)
	provider.Properties = append(provider.Properties,
		engine.PropertySource{Target: target, Format: schemaext.TablePlatformProperties, Definitions: mysqlsecondary.TableDefinitions(), Service: mysqlsecondary.PropertyService{}},
		engine.PropertySource{Target: target, Format: schemaext.ColumnPlatformProperties, Definitions: mysqlsecondary.ColumnDefinitions(), Service: mysqlsecondary.PropertyService{}},
	)
	provider.Conversions = append(provider.Conversions, engine.Conversion{Target: target, Kinds: kinds, Service: mysqlsecondary.ConvertService{}})
	provider.FacetComparisons = append(provider.FacetComparisons,
		engine.FacetComparison{
			Target: target, OwnerKinds: []objectidentity.Kind{objectidentity.KindTable},
			Kinds: kinds[:1], ChangeKinds: []schemaext.Kind{mysqlsecondary.EngineChangeKind}, Service: mysqlsecondary.EngineCompareService{},
		},
		engine.FacetComparison{
			Target: target, OwnerKinds: []objectidentity.Kind{objectidentity.KindColumn},
			Kinds: kinds[1:], Service: mysqlsecondary.ColumnCompareService{},
		},
	)
	provider.Planning = append(provider.Planning, engine.Planning{Target: target, Kinds: []schemaext.Kind{mysqlsecondary.EngineChangeKind}, ParentKinds: kinds,
		OperationKinds: []schemaext.Kind{mysqlsecondary.SetEngineKind}, Service: mysqlsecondary.PlanService{}})
	provider.Reversals = append(provider.Reversals, engine.Reversal{Target: target, Kinds: []schemaext.Kind{mysqlsecondary.EngineChangeKind}, Service: mysqlsecondary.ReversalService{}})
	for _, representation := range []schemaext.Representation{schemaext.Desired, schemaext.Observed} {
		provider.Reporting = append(provider.Reporting, engine.Reporting{Representation: representation, Definitions: mysqlsecondary.ReportDefinitions(), Service: mysqlsecondary.ReportService{}})
	}
}
