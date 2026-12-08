//go:build testcontour_fixture

package heavy_test

import (
	"testing"

	"ptah.run/internal/dbtarget"
)

func TestHeavyOne(t *testing.T) { t.Log(dbtarget.Oracle) }

func TestHeavyTwo(t *testing.T) { t.Log(dbtarget.OracleDev) }

func TestHeavyThree(t *testing.T) { t.Log(dbtarget.OracleAdmin) }
