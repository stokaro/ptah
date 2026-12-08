//go:build testcontour_fixture

package partial_test

import (
	"testing"

	"ptah.run/internal/dbtarget"
)

func TestPartialSelected(t *testing.T) { t.Log(dbtarget.Oracle) }

func TestPartialUnselected(t *testing.T) {
	t.Fatalf("an engine leg ran a test that also needs %v", []dbtarget.Engine{dbtarget.Oracle, dbtarget.PostgreSQL})
}
