//go:build integration

package providercli_test

import (
	"testing"

	"ptah.run/internal/clirun"
)

func TestMain(m *testing.M) {
	clirun.Main(m)
}
