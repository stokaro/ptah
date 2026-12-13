// Package sourceformats reads the output of an external schema program in
// each format ptah.run/core/schemasource accepts, with the bundled readers:
// YAML, SQL and HCL with the feature owners a caller selects, through the
// readers the native and compatibility binaries use. Those readers link the
// owners whose syntax they still decode themselves, so the neutral
// core/schemasource takes them from its caller rather than importing them.
package sourceformats

import (
	"io"

	"ptah.run/core/coverage"
	"ptah.run/core/hclext"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemasource"
	"ptah.run/core/sqlext"
	"ptah.run/core/yamlext"
	"ptah.run/internal/sourcereaders"
)

// Relations says which table a standalone feature object is attached to; an
// engine runtime is one. A SQL document's DROP TABLE removes the objects
// attached to the table, as the server drops them with it.
type Relations interface {
	schemaext.RelationRuntime
	RelationKinds(target string, representation schemaext.Representation) ([]schemaext.Kind, error)
}

// New returns the readers with owners selecting the feature owners a YAML
// document may declare, sql the owners whose syntax a SQL document may carry,
// hcl the owners whose blocks an HCL document may carry, vocabulary the
// coverage kinds an SQL or HCL document's header may name, and relations the
// tables a SQL document's standalone objects are attached to. SQL and HCL are
// read by the bundled readers. Reading SQL refuses the zero sql set, and
// reading HCL the zero hcl set; pass sqlext.None or hclext.None to read the
// reader's own syntax only. With nil relations, a DROP TABLE in a SQL
// document whose model holds a standalone feature object is refused.
func New(owners yamlext.Set, sql sqlext.Set, hcl hclext.Set, vocabulary coverage.Vocabulary, relations Relations) schemasource.Formats {
	return sourcereaders.New(sourcereaders.Config{YAML: owners, SQL: sql, HCL: hcl, Vocabulary: vocabulary, Relations: relations})
}

// NewWithNotices returns the readers [New] returns, which also write a warning
// line to notices for each name a SQL document writes longer than the
// identifier limit of a server that cuts it, naming source as what was read.
// The document's objects are recorded under the name the server keeps either
// way. A nil notices behaves as [New] does: a read inside a run raises the
// warnings for the run, and a read outside one writes nothing.
func NewWithNotices(owners yamlext.Set, sql sqlext.Set, hcl hclext.Set, vocabulary coverage.Vocabulary, relations Relations, notices io.Writer, source string) schemasource.Formats {
	return sourcereaders.New(sourcereaders.Config{
		YAML: owners, SQL: sql, HCL: hcl, Vocabulary: vocabulary, Relations: relations, Notices: notices, Source: source,
	})
}
