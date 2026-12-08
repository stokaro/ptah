//go:build testcontour_fixture

package legmain_test

import (
	"os"
	"testing"

	"ptah.run/internal/dbtarget"
)

// TestMain stands for package setup that opens a database every test then
// shares.
func TestMain(m *testing.M) {
	_ = dbtarget.PostgreSQL
	os.Exit(m.Run())
}

func TestLegUnderPostgresMain(t *testing.T) { t.Log(dbtarget.Oracle) }
