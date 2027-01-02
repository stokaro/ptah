package capabilityprobe

import "ptah.run/core/platform/capability"

// withSecondaryEngine asks whether the server stores a table's secondary
// engine and a column kept out of it. Every engine is asked MySQL's statement,
// whose refusal is the measurement: a MySQL server stores both clauses without
// the HeatWave engine they name, and no other engine has either.
func withSecondaryEngine(p plan) plan {
	p.experiments = append(p.experiments, acceptance(capability.SecondaryEngine, nil,
		"CREATE TABLE sec_e (id int NOT NULL PRIMARY KEY, n int NOT SECONDARY) SECONDARY_ENGINE=RAPID"))
	return p
}
