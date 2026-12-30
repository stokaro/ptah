package builtin

import (
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/engine"
	"ptah.run/internal/pgsettings"
)

func registerPostgresSettings(p *engine.Provider) {
	p.Codecs = append(p.Codecs, pgsettings.Codecs()...)
	p.SQL = append(p.SQL, pgsettings.SQL())
	target := platform.Postgres
	for _, class := range pgsettings.Classes() {
		service := pgsettings.Service{Class: class}
		kind := pgsettings.Kind(class)
		kinds := []schemaext.Kind{kind}
		changes := []schemaext.Kind{kind + "-change"}
		p.Conversions = append(p.Conversions, engine.Conversion{Target: target, Kinds: kinds, Service: service})
		p.FacetComparisons = append(p.FacetComparisons, engine.FacetComparison{Target: target, OwnerKinds: []objectidentity.Kind{objectidentity.KindTable}, Kinds: kinds, ChangeKinds: changes, Service: service})
		p.Planning = append(p.Planning, engine.Planning{Target: target, Kinds: changes, ParentKinds: kinds, OperationKinds: []schemaext.Kind{kind + "-alter"}, Service: service})
		p.Reversals = append(p.Reversals, engine.Reversal{Target: target, Kinds: changes, Service: service})
		p.OffTarget = append(p.OffTarget, engine.OffTargetPolicy{Kinds: kinds, Action: schemaext.OffTargetRefuse, Label: "PostgreSQL table " + class})
		for _, rep := range []schemaext.Representation{schemaext.Desired, schemaext.Observed} {
			p.Reporting = append(p.Reporting, engine.Reporting{Representation: rep,
				Definitions: []schemaext.ReportDefinition{{Kind: kind, DisplayName: class,
					Metrics: []schemaext.MetricDefinition{{Name: class, Help: "PostgreSQL table " + class}}}}, Service: service})
		}
	}
}
