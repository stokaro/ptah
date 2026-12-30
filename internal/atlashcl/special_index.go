package atlashcl

import (
	"github.com/hashicorp/hcl/v2/hclsyntax"

	"ptah.run/internal/mssqlindex"
)

func (p *parser) columnstoreTableIndex(kind string) bool {
	return mssqlindex.WholeTable(p.dialect, kind)
}
func (p *parser) specialIndexKind(b *hclsyntax.Block, kind string, hasColumns bool) (string, error) {
	var nonclustered *bool
	if b.Body.Attributes["nonclustered"] != nil {
		value, err := p.optionalBool(b, "nonclustered", "index", false)
		if err != nil {
			return "", err
		}
		nonclustered = &value
	}
	scheme := p.optionalString(b.Body.Attributes["tessellation_scheme"])
	method, err := mssqlindex.Kind(kind, hasColumns, nonclustered, scheme)
	if err != nil {
		return "", p.blockError(b, "%v", err)
	}
	return method, nil
}
