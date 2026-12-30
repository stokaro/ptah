package atlasreport

import "text/template"

// ParseDriftTemplate parses the Atlas output template once per target.
func ParseDriftTemplate(format string) (*template.Template, error) {
	return newAtlasGoTemplate(atlasMigrateVerbTemplateWording, format, templateHelpers{})
}
