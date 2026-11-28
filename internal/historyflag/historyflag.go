// Package historyflag carries the spelling of the command-line flag that names
// the schema of the migration history, so a refusal raised below the command
// tree names the flag of the binary the user ran.
//
// Native ptah spells it --migrations-schema, which is what a context without a
// spelling answers. ptah-compat spells it --revisions-schema, as the Atlas CLI
// does, and attaches that spelling to the command's context once, with [With],
// beside its execpolicy. migration/migrator reads it with [From] where a
// refusal tells the operator which flag to pass.
package historyflag

import "context"

const (
	// Native is the flag native ptah takes for the schema of the history.
	Native = "--migrations-schema"
	// Compat is the flag ptah-compat takes for the schema of the history.
	Compat = "--revisions-schema"
)

type contextKey struct{}

// With returns ctx carrying flag as the spelling a refusal names.
func With(ctx context.Context, flag string) context.Context {
	return context.WithValue(ctx, contextKey{}, flag)
}

// From returns the spelling ctx carries, or [Native] when it carries none.
func From(ctx context.Context) string {
	if flag, ok := ctx.Value(contextKey{}).(string); ok && flag != "" {
		return flag
	}
	return Native
}
