package atlas

import (
	"ptah.run/internal/atlasargs"
	"ptah.run/internal/cli/schema"
)

func atlasSchemaLintVerb() atlasVerb {
	verb := atlasSchemaValidateVerb()
	verb.use = "lint"
	verb.displayUse = "lint [flags]"
	verb.short = "Check naming and custom rules over the desired schema"
	verb.native = "schema lint"
	verb.factory = schema.NewSchemaLintCommand
	verb.nativeProjectConfig = true
	verb.flags = append(verb.flags, atlasargs.NativeStringArray("schema", "s", "Scope lint to these schemas", "schemas"))
	return verb
}
