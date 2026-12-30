package builtin

import (
	"ptah.run/core/annotation"
	"ptah.run/core/hclext"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/selectext"
	"ptah.run/core/sqlext"
	"ptah.run/engine"
	"ptah.run/internal/mssqlstorage"
)

// mssqlStorageProvider assembles the SQL Server storage owner -- filegroups,
// their files, partition functions and partition schemes -- on the SQL Server
// target. Its rendering joins the target's composition through
// [mssqlRegistry].
func mssqlStorageProvider() engine.Provider {
	models := mssqlstorage.Kinds()
	changes := []schemaext.Kind{mssqlstorage.ChangeKind}
	operations := []schemaext.Kind{mssqlstorage.OperationKind}
	target := platform.SQLServer
	planner := mssqlstorage.PlanService{}
	provider := engine.Provider{
		ID:          mssqlstorage.Owner,
		Annotations: []annotation.Extension{mssqlstorage.Annotations()},
		HCL:         []hclext.Extension{mssqlstorage.HCL()},
		SQL:         []sqlext.Extension{mssqlstorage.SQL()},
		Selections:  []selectext.Extension{mssqlstorage.Selections()},
		Codecs:      mssqlstorage.Codecs(),
		Conversions: []engine.Conversion{{Target: target, Kinds: models, Service: mssqlstorage.ConvertService{}}},
		Comparisons: []engine.ObjectComparison{{Target: target, Kinds: models, ChangeKinds: changes, Service: mssqlstorage.CompareService{}}},
		Reversals:   []engine.Reversal{{Target: target, Kinds: changes, Service: mssqlstorage.ReverseService{}}},
		Planning:    []engine.Planning{{Target: target, Kinds: changes, OperationKinds: operations, Service: planner}},
		Declarations: []engine.DeclarationPlanning{{Target: target, Kinds: models, OperationKinds: operations,
			Service: planner}},
	}
	for _, representation := range []schemaext.Representation{schemaext.Desired, schemaext.Observed} {
		provider.Relations = append(provider.Relations, engine.RelationDiscovery{Target: target,
			Representation: representation, Kinds: models, Service: mssqlstorage.RelationService{}})
		provider.Reporting = append(provider.Reporting, engine.Reporting{Representation: representation,
			Definitions: mssqlstorage.Definitions(), Service: mssqlstorage.ReportService{}})
	}
	return provider
}
