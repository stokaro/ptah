package schemaselection

import "strings"

// UniqueNames returns the schema names in values in first-seen order, without
// repeats and without blank names, a blank name being empty or white space
// alone. Each other value is one schema name, byte for byte: the grammar that
// turns a command-line value into names belongs to the surface that declares
// the flag, so a comma is part of the name it appears in, and so is a space
// around it. ` a` and `a` are two schemas.
func UniqueNames(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	var schemas []string
	for _, schema := range values {
		if strings.TrimSpace(schema) == "" {
			continue
		}
		if _, ok := seen[schema]; ok {
			continue
		}
		seen[schema] = struct{}{}
		schemas = append(schemas, schema)
	}
	return schemas
}
