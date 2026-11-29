package clisurface_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clisurface"
)

// TestFrom reads the surface a context carries, and the native one from a
// context that carries none, with the settings each surface names.
func TestFrom(t *testing.T) {
	tests := []struct {
		name          string
		ctx           context.Context
		schemaFlag    string
		engineSetting string
		repairNote    string
		commandsNote  string
	}{
		{
			name:          "no surface",
			ctx:           context.Background(),
			schemaFlag:    "--migrations-schema",
			engineSetting: "--migrations-engine or PTAH_MIGRATIONS_ENGINE",
		},
		{
			name:          "the native surface",
			ctx:           clisurface.With(context.Background(), clisurface.Native),
			schemaFlag:    "--migrations-schema",
			engineSetting: "--migrations-engine or PTAH_MIGRATIONS_ENGINE",
		},
		{
			name:          "the compat surface",
			ctx:           clisurface.With(context.Background(), clisurface.Compat),
			schemaFlag:    "--revisions-schema",
			engineSetting: "PTAH_MIGRATIONS_ENGINE",
			repairNote:    "; ptah-compat has no repair verb, so run the repair with the ptah binary",
			commandsNote:  "; ptah-compat has no repair verb, so run the ptah migrations commands with the ptah binary",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			surface := clisurface.From(test.ctx)
			c.Assert(surface.SchemaFlag(), qt.Equals, test.schemaFlag)
			c.Assert(surface.EngineSetting(), qt.Equals, test.engineSetting)
			c.Assert(surface.RepairNote(), qt.Equals, test.repairNote)
			c.Assert(surface.CommandsNote(), qt.Equals, test.commandsNote)
		})
	}
}
