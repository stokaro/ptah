package capability_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
)

// TestStoredQuotedNot_PresetValues pins the key on every preset Ptah ships.
// Only the ClickHouse presets below 26.11 lack it: those servers store a
// quoted not as the bare operator and then fail to read the definition back,
// and the ClickHouse renderer reads the key to refuse such an expression
// first. Every other preset holds it, so no other dialect's render changes. A
// preset added to NamedPresets and left out of this table fails here, which
// is what makes its value a decision rather than an inheritance nobody looked
// at.
func TestStoredQuotedNot_PresetValues(t *testing.T) {
	want := map[string]bool{
		"MySQLLegacy":    true,
		"MySQL80":        true,
		"MySQL8013":      true,
		"MySQL8016":      true,
		"MySQL8017":      true,
		"MySQL8019":      true,
		"MySQL8020":      true,
		"MySQL8029":      true,
		"MySQL82":        true,
		"MySQL84":        true,
		"MariaDBLegacy":  true,
		"MariaDB102":     true,
		"MariaDB103":     true,
		"MariaDB104":     true,
		"MariaDB1052":    true,
		"MariaDB1011":    true,
		"MariaDB121":     true,
		"Postgres12":     true,
		"Postgres11":     true,
		"Postgres13":     true,
		"Postgres14":     true,
		"Postgres15":     true,
		"Postgres16":     true,
		"Postgres17":     true,
		"Postgres18":     true,
		"ClickHouse24":   false,
		"ClickHouse2411": false,
		"ClickHouse2510": false,
		"ClickHouse266":  false,
		"ClickHouse2611": true,
		"CockroachDB23":  true,
		"CockroachDB243": true,
		"CockroachDB25":  true,
		"CockroachDB26":  true,
		"CockroachDB263": true,
		"CockroachDB264": true,
		"YugabyteDB24":   true,
		"YugabyteDB25":   true,
		"SQLite324":      true,
		"SQLite325":      true,
		"SQLite326":      true,
		"SQLite331":      true,
		"SQLite352":      true,
		"SQLite3":        true,
		"SQLServer2022":  true,
		"Oracle19":       true,
		"Oracle21":       true,
		"Oracle23":       true,
	}
	presets := capability.NamedPresets()
	c := qt.New(t)
	c.Assert(presets, qt.HasLen, len(want))
	for _, preset := range presets {
		t.Run(preset.Name, func(t *testing.T) {
			c := qt.New(t)
			holds, listed := want[preset.Name]
			c.Assert(listed, qt.IsTrue, qt.Commentf("preset %s has no row here", preset.Name))
			c.Assert(preset.Capabilities.Has(capability.StoredQuotedNot), qt.Equals, holds)
		})
	}
}

// TestClickHouseRefreshAndQuotedNames keeps the version thresholds separate.
func TestClickHouseRefreshAndQuotedNames(t *testing.T) {
	c := qt.New(t)
	c.Assert(capability.ClickHouse266(), qt.DeepEquals,
		capability.ClickHouse2510().With(capability.RefreshDependencyDatabase, true))
	c.Assert(capability.ClickHouse2611(), qt.DeepEquals,
		capability.ClickHouse266().With(capability.StoredQuotedNot, true))
	c.Assert(capability.ClickHouse2510().Has(capability.RefreshDependencyDatabase), qt.IsFalse)
	c.Assert(capability.ClickHouse266().Has(capability.StoredQuotedNot), qt.IsFalse)
}
