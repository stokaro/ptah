package mssqlplacement

import (
	"ptah.run/core/annotation"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/engine"
)

// Provider assembles the owner as a provider of its own on the SQL Server
// target: the codecs, the conversion, the comparison, the planning that
// refuses a move, the reversal, the reporting and the Go attribute. Rendering is the SQL
// Server renderer's, which writes the ON clause into CREATE TABLE and CREATE
// INDEX.
func Provider() engine.Provider {
	kinds := []schemaext.Kind{Kind}
	changes := []schemaext.Kind{ChangeKind}
	service := Service{}
	return engine.Provider{
		ID:          Owner,
		SQL:         []sqlext.Extension{SQL()},
		Codecs:      append(Codecs(), ChangeCodec(), OperationCodec()),
		Conversions: []engine.Conversion{{Target: platform.SQLServer, Kinds: kinds, Service: service}},
		FacetComparisons: []engine.FacetComparison{{Target: platform.SQLServer,
			OwnerKinds: []objectidentity.Kind{objectidentity.KindTable, objectidentity.KindIndex},
			Kinds:      kinds, ChangeKinds: changes, Service: service}},
		Planning: []engine.Planning{{Target: platform.SQLServer, Kinds: changes, ParentKinds: kinds,
			OperationKinds: []schemaext.Kind{OperationKind}, Service: service}},
		Reversals: []engine.Reversal{{Target: platform.SQLServer, Kinds: changes, Service: service}},
		Reporting: []engine.Reporting{
			{Representation: schemaext.Desired, Definitions: ReportDefinitions(), Service: service},
			{Representation: schemaext.Observed, Definitions: ReportDefinitions(), Service: service},
		},
		Annotations: []annotation.Extension{Annotations()},
	}
}
