//go:build integration

package providercli_test

import (
	"testing"

	"ptah.run/internal/clirun"
	"ptah.run/internal/testutils"
)

func TestMain(m *testing.M) {
	defer testutils.KeepFixtureProviders()()
	clirun.Main(m)
}
