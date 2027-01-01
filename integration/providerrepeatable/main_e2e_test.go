//go:build integration

package providerrepeatable_test

import (
	"testing"

	"ptah.run/internal/clirun"
	"ptah.run/internal/testutils"
)

// TestMain removes the programs and the fixture providers the tests built when
// they end.
func TestMain(m *testing.M) {
	remove := testutils.KeepFixtureProviders()
	defer remove()
	clirun.Main(m)
}
