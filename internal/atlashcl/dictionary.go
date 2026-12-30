package atlashcl

import (
	"github.com/hashicorp/hcl/v2/hclsyntax"

	"ptah.run/core/schemaext"
	"ptah.run/internal/chdictionary"
)

func (p *parser) parseDictionary(block *hclsyntax.Block) error {
	if !chdictionary.Enabled(p.dialect) {
		return p.blockError(block, "dictionary is available only on ClickHouse")
	}
	schema, name, err := p.objectSchemaAndName(block, "dictionary")
	if err != nil {
		return err
	}
	if len(block.Body.Blocks) != 0 {
		return p.blockError(block, "dictionary accepts attributes only")
	}
	d := schemaext.Dictionary{Schema: schema, Name: name}
	fields := map[string]*string{"attributes": &d.Attributes, "primary_key": &d.Key, "source": &d.Source, "layout": &d.Layout, "lifetime": &d.Lifetime}
	for _, key := range sortedAttrNames(block.Body.Attributes) {
		if key == "schema" {
			continue
		}
		field := fields[key]
		if field == nil {
			return p.blockError(block, "unsupported dictionary attribute %q", key)
		}
		*field = p.optionalString(block.Body.Attributes[key])
	}
	if _, err := chdictionary.Statement(d, false); err != nil {
		return p.blockError(block, "%v", err)
	}
	p.db.Dictionaries = append(p.db.Dictionaries, d)
	return nil
}
