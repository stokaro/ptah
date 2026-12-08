//go:build testcontour_fixture

package legskip_test

import (
	"testing"

	"ptah.run/internal/dbtarget"
)

func TestLegSkips(t *testing.T) { t.Skipf("no %s server on this leg", dbtarget.Oracle) }
