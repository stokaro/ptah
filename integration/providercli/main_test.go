//go:build integration

package providercli_test

import (
	"testing"

	"ptah.run/internal/clirun"
	"ptah.run/internal/testutils"
)

func TestMain(m *testing.M) {
	remove := testutils.KeepFixtureProviders()
	defer remove()
	clirun.Main(m)
}
