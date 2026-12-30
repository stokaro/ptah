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
	policy := &cfg.Diff.Postgres
	guards := &cfg.Diff.Guards
	fields := make(map[string]*ConfigBool)
	switch block.Type {
	case "not_null":
		fields["lock_safe"] = &policy.NotNullLockSafe
	case "materialized":
		fields["lock_safe"] = &policy.MaterializedLockSafe
		fields["with_no_data"] = &policy.MaterializedWithNoData
	case "add_table":
		fields["if_not_exists"] = &guards.AddTableIfNotExists
	case "add_column":
		fields["if_not_exists"] = &guards.AddColumnIfNotExists
	case "add_index":
		fields["if_not_exists"] = &guards.AddIndexIfNotExists
	case "drop_table":
		fields["if_exists"] = &guards.DropTableIfExists
		fields["cascade"] = &guards.DropTableCascade
	default:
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
