package projectconfig

import "github.com/hashicorp/hcl/v2/hclsyntax"

// PostgresDiff holds the PostgreSQL policies a project selected. An explicit
// false overrides a broader declaration of the same policy.
type PostgresDiff struct {
	NotNullLockSafe        ConfigBool
	MaterializedLockSafe   ConfigBool
	MaterializedWithNoData ConfigBool
}

func (p PostgresDiff) mergedWith(v PostgresDiff) PostgresDiff {
	return PostgresDiff{
		NotNullLockSafe:        mergeBool(p.NotNullLockSafe, v.NotNullLockSafe),
		MaterializedLockSafe:   mergeBool(p.MaterializedLockSafe, v.MaterializedLockSafe),
		MaterializedWithNoData: mergeBool(p.MaterializedWithNoData, v.MaterializedWithNoData),
	}
}

func (p atlasParser) parsePostgresDiff(block *hclsyntax.Block, cfg *Config) error {
	if p.ignoreDialectDiffBlocks {
		return p.tolerateUnknownBlock("diff", block)
	}
	if len(block.Labels) > 0 {
		return unsupportedBlock(block)
	}
	policy := &cfg.Diff.Postgres
	fields := map[string]*ConfigBool{"lock_safe": &policy.NotNullLockSafe}
	if block.Type == "materialized" {
		fields["lock_safe"] = &policy.MaterializedLockSafe
		fields["with_no_data"] = &policy.MaterializedWithNoData
	}
	for _, name := range sortedAttributeNames(block.Body.Attributes) {
		attr := block.Body.Attributes[name]
		target, known := fields[name]
		if !known {
			if err := p.tolerateUnknownAttr("diff."+block.Type, name, attr); err != nil {
				return err
			}
			continue
		}
		value, err := p.configBoolAttr(name, attr)
		if err != nil {
			return err
		}
		*target = value
	}
	if len(block.Body.Blocks) > 0 {
		return unsupportedBlock(block.Body.Blocks[0])
	}
	return nil
}
