// Package clisurface carries, in a context, which command-line surface runs a
// command, so a refusal raised below the command tree names the settings of
// the binary the user ran.
//
// The two binaries spell some settings differently. Native ptah names the
// schema of the migration history with --migrations-schema and the table
// engine of the revision table with --migrations-engine or
// PTAH_MIGRATIONS_ENGINE. ptah-compat names the schema with
// --revisions-schema, as the Atlas CLI does, and the engine with
// PTAH_MIGRATIONS_ENGINE alone, because the community binary registers no
// engine flag. Only ptah has a repair verb, so a refusal that names a `ptah
// migrations repair` command tells a ptah-compat user which binary runs it. A
// context without a surface answers [Native].
//
// ptah-compat attaches [Compat] to the command's context once, with [With],
// beside its execpolicy. migration/migrator reads it with [From] where a
// refusal tells the operator what to pass.
package clisurface

import "context"

// Surface is the command-line surface a command runs under.
type Surface uint8

const (
	// Native is the ptah binary. It is the zero value.
	Native Surface = iota
	// Compat is the ptah-compat binary.
	Compat
)

type contextKey struct{}

// With returns ctx carrying surface.
func With(ctx context.Context, surface Surface) context.Context {
	return context.WithValue(ctx, contextKey{}, surface)
}

// From returns the surface ctx carries, or [Native] when it carries none.
func From(ctx context.Context) Surface {
	surface, _ := ctx.Value(contextKey{}).(Surface)
	return surface
}

// SchemaFlag is the flag that names the schema of the migration history.
func (s Surface) SchemaFlag() string {
	if s == Compat {
		return "--revisions-schema"
	}
	return "--migrations-schema"
}

// EngineSetting is what chooses the table engine of the revision table, as a
// refusal names it.
func (s Surface) EngineSetting() string {
	if s == Compat {
		return "PTAH_MIGRATIONS_ENGINE"
	}
	return "--migrations-engine or PTAH_MIGRATIONS_ENGINE"
}

// RepairNote is what a refusal adds after the `ptah migrations repair` command
// it names: nothing on ptah, and on ptah-compat, which has no repair verb, that
// the ptah binary runs it.
func (s Surface) RepairNote() string {
	if s == Compat {
		return "; ptah-compat has no repair verb, so run the repair with the ptah binary"
	}
	return ""
}

// CommandsNote is what a hint adds after it names `ptah migrations` commands,
// a repair among them or a `ptah migrations set` that moves the revision
// boundary below the oldest migration, which ptah-compat's `migrate set`
// refuses: nothing on ptah, and on ptah-compat that the ptah binary runs them.
func (s Surface) CommandsNote() string {
	if s == Compat {
		return "; ptah-compat has no repair verb, so run the ptah migrations commands with the ptah binary"
	}
	return ""
}
