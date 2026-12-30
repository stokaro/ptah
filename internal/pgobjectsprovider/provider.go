// Package pgobjectsprovider registers the PostgreSQL database object owner.
package pgobjectsprovider

import (
	"ptah.run/core/annotation"
	"ptah.run/core/hclext"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/selectext"
	"ptah.run/core/sqlext"
	"ptah.run/engine"
	"ptah.run/internal/pgobjects"
)

// Provider binds declarations, catalog reads and planning to the same codecs.
func Provider() engine.Provider {
	models := []schemaext.Kind{pgobjects.Kind}
	changes := []schemaext.Kind{pgobjects.ChangeKind}
	operations := []schemaext.Kind{pgobjects.OperationKind}
	service := pgobjects.Service{}
	target := platform.Postgres
	p := engine.Provider{
		ID: pgobjects.Owner, Codecs: pgobjects.Codecs(),
		Selections:   []selectext.Extension{{Owner: pgobjects.Owner, Selections: []selectext.Selection{{Kind: pgobjects.Kind, Type: "database_object", Naming: selectext.DatabaseWide}}}},
		SQL:          []sqlext.Extension{pgobjects.SQL()},
		Annotations:  []annotation.Extension{pgobjects.Annotations()},
		HCL:          []hclext.Extension{pgobjects.HCL()},
		OffTarget:    []engine.OffTargetPolicy{{Kinds: models, Action: schemaext.OffTargetRefuse, Label: "PostgreSQL database object"}},
		Conversions:  []engine.Conversion{{Target: target, Kinds: models, Service: service}},
		Comparisons:  []engine.ObjectComparison{{Target: target, Kinds: models, ChangeKinds: changes, Service: service}},
		Planning:     []engine.Planning{{Target: target, Kinds: changes, OperationKinds: operations, Service: service}},
		Declarations: []engine.DeclarationPlanning{{Target: target, Kinds: models, OperationKinds: operations, Service: service}},
		Reversals:    []engine.Reversal{{Target: target, Kinds: changes, Service: service}},
	}
	for _, rep := range []schemaext.Representation{schemaext.Desired, schemaext.Observed} {
		p.Reporting = append(p.Reporting, engine.Reporting{Representation: rep,
			Definitions: []schemaext.ReportDefinition{{Kind: pgobjects.Kind, DisplayName: "database objects",
				Metrics: []schemaext.MetricDefinition{{Name: "database_objects", Help: "PostgreSQL database objects"}}}}, Service: service})
	}
	return p
}
