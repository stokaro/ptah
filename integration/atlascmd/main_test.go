//go:build integration

package atlas_test

import (
	"testing"

	"ptah.run/internal/clirun"
)

func TestMain(m *testing.M) {
	clirun.Main(m)
}
