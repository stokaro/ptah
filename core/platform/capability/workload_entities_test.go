package capability_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

// TestWorkloadEntities_PresetValues pins the key on every preset Ptah ships.
// Only the ClickHouse presets from 24.11 hold it: that release adds CREATE
// RESOURCE, CREATE WORKLOAD and their catalogs, and the ClickHouse comparison
// reads the key to refuse a declared entity on a server without them. No
// other engine has the object. A preset added to NamedPresets and left out of
// this table fails here, so its value is a decision rather than an
// inheritance nobody looked at.
func TestWorkloadEntities_PresetValues(t *testing.T) {
	want := map[string]bool{
		"MySQLLegacy":    false,
		"MySQL80":        false,
		"MySQL8013":      false,
		"MySQL8016":      false,
		"MySQL8017":      false,
		"MySQL8019":      false,
		"MySQL8020":      false,
		"MySQL8029":      false,
		"MySQL82":        false,
		"MySQL84":        false,
		"MariaDBLegacy":  false,
		"MariaDB102":     false,
		"MariaDB103":     false,
		"MariaDB104":     false,
		"MariaDB1052":    false,
		"MariaDB1011":    false,
		"MariaDB121":     false,
		"Postgres12":     false,
		"Postgres11":     false,
		"Postgres13":     false,
		"Postgres14":     false,
		"Postgres15":     false,
		"Postgres16":     false,
		"Postgres17":     false,
		"Postgres18":     false,
		"ClickHouse24":   false,
		"ClickHouse2411": true,
		"ClickHouse2510": true,
		"ClickHouse266":  true,
		"ClickHouse2611": true,
		"CockroachDB23":  false,
		"CockroachDB243": false,
		"CockroachDB25":  false,
		"CockroachDB26":  false,
		"CockroachDB263": false,
		"CockroachDB264": false,
		"YugabyteDB24":   false,
		"YugabyteDB25":   false,
		"SQLite324":      false,
		"SQLite325":      false,
		"SQLite326":      false,
		"SQLite331":      false,
		"SQLite352":      false,
		"SQLite3":        false,
		"SQLServer2022":  false,
		"Oracle19":       false,
		"Oracle21":       false,
		"Oracle23":       false,
	}
	presets := capability.NamedPresets()
	c := qt.New(t)
	c.Assert(presets, qt.HasLen, len(want))
	for _, preset := range presets {
		t.Run(preset.Name, func(t *testing.T) {
			c := qt.New(t)
			holds, listed := want[preset.Name]
			c.Assert(listed, qt.IsTrue, qt.Commentf("preset %s has no row here", preset.Name))
			c.Assert(preset.Capabilities.Established(capability.WorkloadEntities), qt.IsTrue)
			c.Assert(preset.Capabilities.Has(capability.WorkloadEntities), qt.Equals, holds)
		})
	}
}

// TestWorkloadEntities_FollowTheClickHouseVersion resolves a server version
// the way a live connection does: 24.10 lacks the key and 24.11 holds it.
func TestWorkloadEntities_FollowTheClickHouseVersion(t *testing.T) {
	tests := []struct {
		version string
		want    bool
	}{
		{version: "24.10.4.191", want: false},
		{version: "24.11.5.49", want: true},
		{version: "25.8.33.6", want: true},
		{version: "26.11.9.22", want: true},
	}
	for _, tt := range tests {
		t.Run(tt.version, func(t *testing.T) {
			c := qt.New(t)
			caps := capability.ForServerVersion(platform.ClickHouse, tt.version)
			c.Assert(caps.Has(capability.WorkloadEntities), qt.Equals, tt.want)
		})
	}
}
