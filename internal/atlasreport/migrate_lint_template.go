package atlasreport

import "io"

// RenderMigrateLintTemplate renders a `migrate lint --format` template over
// data, the report the compatibility surface builds for the run. The template
// gets the helper set and the refusal wording the community binary gives that
// verb; see [TemplateExtensionsEnvVar] for the helpers it withholds.
//
// The report itself is built beside the Atlas check table, outside this
// package, so that the native binary, which links this package, does not link
// the table.
func RenderMigrateLintTemplate(w io.Writer, format string, data any) error {
	return renderAtlasGoTemplate(w, atlasMigrateVerbTemplateWording, format, data, migrateLintWithheldHelpers...)
}

// ValidateMigrateLintTemplate parses a `migrate lint --format` template the way
// [RenderMigrateLintTemplate] does, without running it, so a malformed template
// is refused before the run does any work.
func ValidateMigrateLintTemplate(format string) error {
	return validateAtlasGoTemplate(atlasMigrateVerbTemplateWording, format, migrateLintWithheldHelpers...)
}
