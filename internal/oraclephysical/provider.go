package oraclephysical

import (
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/engine"
)

// Provider assembles the owner as a provider of its own on the oracle target.
// Every stage is registered together, so no stage can accept a value another
// would refuse or ignore. Rendering is the Oracle renderer's: it writes the
// clause into CREATE TABLE and CREATE INDEX, and the Reorganize statement in
// place of the operation.
func Provider() engine.Provider {
	kinds := []schemaext.Kind{Kind}
	changes := []schemaext.Kind{ChangeKind}
	service := Service{}
	return engine.Provider{
		ID:          Owner,
		Codecs:      append(Codecs(), ChangeCodec(), OperationCodec()),
		SQL:         []sqlext.Extension{SQL()},
		Conversions: []engine.Conversion{{Target: platform.Oracle, Kinds: kinds, Service: service}},
		FacetComparisons: []engine.FacetComparison{{Target: platform.Oracle,
			OwnerKinds: []objectidentity.Kind{objectidentity.KindTable, objectidentity.KindIndex},
			Kinds:      kinds, ChangeKinds: changes, Service: service}},
		Planning: []engine.Planning{{Target: platform.Oracle, Kinds: changes, ParentKinds: kinds,
			OperationKinds: []schemaext.Kind{OperationKind}, Service: service}},
		Reversals: []engine.Reversal{{Target: platform.Oracle, Kinds: changes, Service: service}},
		Reporting: []engine.Reporting{
			{Representation: schemaext.Desired, Definitions: ReportDefinitions(), Service: service},
			{Representation: schemaext.Observed, Definitions: ReportDefinitions(), Service: service},
		},
	}
}
