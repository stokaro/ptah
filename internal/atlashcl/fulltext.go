package atlashcl

import (
	"strings"

	"github.com/hashicorp/hcl/v2/hclsyntax"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
)

func (p *parser) parseFullTextCatalog(b *hclsyntax.Block) error {
	if !p.transactSQL() {
		return p.blockError(b, "fulltext_catalog is available only on SQL Server")
	}
	if len(b.Labels) != 1 || len(b.Body.Blocks) != 0 {
		return p.blockError(b, "fulltext_catalog requires a name and attributes only")
	}
	if err := p.definedTypeAttrs(b, "default"); err != nil {
		return err
	}
	flag, err := p.optionalBool(b, "default", "fulltext_catalog", false)
	if err != nil {
		return err
	}
	p.db.FullTextCatalogs = append(p.db.FullTextCatalogs, schemaext.FullTextCatalog{Name: b.Labels[0], Default: flag})
	return nil
}
func (p *parser) parseFullText(table *schemamodel.Table, b *hclsyntax.Block) error {
	if len(b.Labels) > 0 {
		return p.blockError(b, "fulltext takes no labels")
	}
	if err := p.definedTypeAttrs(b, "columns", "catalog", "primary_key", "unique_key"); err != nil {
		return err
	}
	i := schemaext.FullTextIndex{Schema: table.Schema, Table: table.Name}
	var err error
	i.Primary, err = p.optionalBool(b, "primary_key", "fulltext", false)
	if err != nil {
		return err
	}
	if attr := b.Body.Attributes["unique_key"]; attr != nil {
		raw := p.rawExpr(attr)
		if !strings.HasPrefix(raw, "index.") {
			return p.blockError(b, "fulltext unique_key requires an index reference")
		}
		i.Key = strings.TrimPrefix(raw, "index.")
	}
	if i.Primary == (i.Key != "") {
		return p.blockError(b, "fulltext requires primary_key = true or unique_key")
	}
	if attr := b.Body.Attributes["catalog"]; attr != nil {
		raw := p.rawExpr(attr)
		if strings.HasPrefix(raw, "fulltext_catalog.") {
			i.Catalog = strings.TrimPrefix(raw, "fulltext_catalog.")
		} else {
			i.Catalog = p.optionalString(attr)
		}
	}
	if len(b.Body.Blocks) > 0 && b.Body.Attributes["columns"] != nil {
		return p.blockError(b, "fulltext cannot mix columns with on blocks")
	}
	if attr := b.Body.Attributes["columns"]; attr != nil {
		i.Columns, err = p.parseColumnsAttr(b, "columns")
		if err != nil {
			return err
		}
	}
	for _, part := range b.Body.Blocks {
		if part.Type != "on" || len(part.Labels)+len(part.Body.Blocks) > 0 || part.Body.Attributes["column"] == nil {
			return p.blockError(part, "fulltext requires on blocks with a column")
		}
		if err := p.definedTypeAttrs(part, "column"); err != nil {
			return err
		}
		column, err := p.columnNameFromExpr(part, "fulltext on", part.Body.Attributes["column"])
		if err != nil {
			return err
		}
		i.Columns = append(i.Columns, column)
	}
	if len(i.Columns) == 0 {
		return p.blockError(b, "fulltext requires columns or on blocks")
	}
	p.db.FullTextIndexes = append(p.db.FullTextIndexes, i)
	return nil
}
