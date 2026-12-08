//go:build testcontour_fixture

package leg_test

import (
	"testing"

	target "ptah.run/internal/dbtarget"
)

func TestLegRenamedImport(t *testing.T) { t.Log(target.OracleDev) }
