//go:build testcontour_fixture

package leg_test

import (
	"testing"

	"ptah.run/internal/dbtarget"
)

// legEngines is reached through a package-level variable.
var legEngines = []dbtarget.Engine{dbtarget.Oracle}

type harness struct{}

func (harness) engine() dbtarget.Engine { return dbtarget.OracleAdmin }

func oracleDev() dbtarget.Engine { return dbtarget.OracleDev }

func TestLegDirect(t *testing.T) { t.Log(dbtarget.Oracle) }

func TestLegThroughHelper(t *testing.T) { t.Log(oracleDev()) }

func TestLegThroughMethod(t *testing.T) { t.Log(harness{}.engine()) }

func TestLegThroughVariable(t *testing.T) { t.Log(legEngines) }

func TestOffLegMixed(t *testing.T) {
	t.Fatalf("an engine leg ran a test that also needs %v", []dbtarget.Engine{dbtarget.Oracle, dbtarget.PostgreSQL})
}

func TestOffLegNoEngine(t *testing.T) {
	t.Fatal("an engine leg ran a test that needs no engine")
}
