package atlasmigrate

// White-box testing required: Private adapter tests need the same explicit runtime fixture as public adapter tests.

import (
	qt "github.com/frankban/quicktest"

	"ptah.run/engine"
	"ptah.run/internal/builtintest"
)

func selectedRuntime(c *qt.C) *engine.Runtime {
	c.Helper()
	runtime := builtintest.Runtime()
	return runtime
}
