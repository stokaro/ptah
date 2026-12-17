package schemadiff_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemapreparation"
	"ptah.run/core/schemavalidation"
	"ptah.run/engine"
	"ptah.run/migration/schemadiff"
)

// acceptingValidator completes every validation with no finding.
type acceptingValidator struct{}

func (acceptingValidator) ValidateSchema(context.Context, schemavalidation.Request) (schemavalidation.Result, error) {
	return schemavalidation.Result{Complete: true}, nil
}

// TestCompareWithDatabaseInfo_HappyPath_UnvalidatedTarget compares against a
// target whose engine offers no schema validation service. An engine need not
// offer one, so the comparison goes on, and the diff names the target so that
// a command says the check did not run. The control registers a validator,
// and the diff names nothing.
func TestCompareWithDatabaseInfo_HappyPath_UnvalidatedTarget(t *testing.T) {
	cases := []struct {
		name       string
		validation schemavalidation.Service
		want       string
	}{
		{name: "no validation service", want: "custom"},
		{name: "a validation service", validation: acceptingValidator{}, want: ""},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(engine.New(engine.Provider{ID: "example.org/custom", Targets: []engine.Target{{
				Name: "custom", Aliases: []string{"alternate"}, Preparation: schemapreparation.Identity{}, Validation: tt.validation,
			}}}))
			desired, current := indexedItems()

			diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), desired, current, catalog.ServerInfo{Dialect: "alternate"}, nil, runtime)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.UnvalidatedTarget, qt.Equals, tt.want)
		})
	}
}
