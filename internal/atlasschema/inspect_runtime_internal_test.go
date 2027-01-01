package atlasschema

// White-box testing required: Private inspection and scoping tests require an explicit runtime fixture in this package.

import (
	qt "github.com/frankban/quicktest"

	"ptah.run/engine"
	"ptah.run/internal/builtintest"
)

func inspectFeatureRuntime(c *qt.C) *engine.Runtime {
	c.Helper()
	runtime := builtintest.Runtime()
	return runtime
}
