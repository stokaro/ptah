package schemacompare

import (
	"context"
	"slices"
)

type ignoredExtensionsKey struct{}

// WithIgnoredExtensions returns ctx carrying the extensions a comparison made
// under it leaves alone, for [IgnoredExtensions].
//
// It reaches the comparison of [ptah.run/migration/shadow.PlanDynamicRollback],
// whose options are public API and carry no such list, while `migrations down
// --plan` reads one from the project config.
func WithIgnoredExtensions(ctx context.Context, names []string) context.Context {
	return context.WithValue(ctx, ignoredExtensionsKey{}, slices.Clone(names))
}

// IgnoredExtensions returns the names [WithIgnoredExtensions] put in ctx.
func IgnoredExtensions(ctx context.Context) []string {
	names, _ := ctx.Value(ignoredExtensionsKey{}).([]string)
	return slices.Clone(names)
}
