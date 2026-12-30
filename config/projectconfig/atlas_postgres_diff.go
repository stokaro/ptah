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

func (p atlasParser) parseStatementDiff(block *hclsyntax.Block, cfg *Config) error {
	if p.ignoreDialectDiffBlocks {
		return p.tolerateUnknownBlock("diff", block)
	}
	if len(block.Labels) > 0 {
		return unsupportedBlock(block)
	}
	fields, ok := statementDiffFields(&cfg.Diff)[block.Type]
	if !ok {
		return unsupportedBlock(block)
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

// Both the environment structure check and the decoder use this list.
// A decoded option missing from the check produces an ignored-setting warning.
func statementDiffFields(diff *DiffConfig) map[string]map[string]*ConfigBool {
	policy, guards := &diff.Postgres, &diff.Guards
	return map[string]map[string]*ConfigBool{
		"not_null":     {"lock_safe": &policy.NotNullLockSafe},
		"materialized": {"lock_safe": &policy.MaterializedLockSafe, "with_no_data": &policy.MaterializedWithNoData},
		"add_table":    {"if_not_exists": &guards.AddTableIfNotExists},
		"add_column":   {"if_not_exists": &guards.AddColumnIfNotExists},
		"add_index":    {"if_not_exists": &guards.AddIndexIfNotExists},
		"drop_table":   {"if_exists": &guards.DropTableIfExists, "cascade": &guards.DropTableCascade},
	}
}
