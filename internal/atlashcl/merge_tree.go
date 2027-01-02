package atlashcl

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/chcolumn"
)

func (p *parser) mergeTreeStorage() bool {
	d, ok := platform.Lookup(p.dialect)
	return ok && d.Atlas.HCL.MergeTreeStorage
}

// readsMergeTree reports whether the document may hold the attributes of a
// ClickHouse table and database that the model holds for every target: one read
// for ClickHouse, and one read for no target, as an export from Go annotations
// writes it. The target such a document is rendered for refuses what it has no
// place for.
func (p *parser) readsMergeTree() bool { return p.dialect == "" || p.mergeTreeStorage() }

// The community binary has no driver for this target. Ignoring these names
// would silently change an Atlas declaration on a driver that supports them.
func mergeTreeRefuses(block, name string) bool {
	switch block {
	case "view", "materialized":
		return name == "definer" || name == "to"
	default:
		return false
	}
}

func (p *parser) mergeTreeTable(table *schemamodel.Table, block *hclsyntax.Block) error {
	for _, empty := range []struct {
		name, blocks string
		stated       *bool
	}{
		{"projections", "projection blocks", &table.ProjectionsStated},
		{assumptionsAttribute, "check blocks with assume = true", &table.AssumptionsStated},
	} {
		attr := block.Body.Attributes[empty.name]
		if attr == nil {
			continue
		}
		value, diags := attr.Expr.Value(p.ctx)
		if diags.HasErrors() || !value.IsKnown() || value.IsNull() || (!value.Type().IsTupleType() && !value.Type().IsListType()) || value.LengthInt() != 0 {
			return p.attributeError(attr, "use %s or %s = []", empty.blocks, empty.name)
		}
		*empty.stated = true
	}
	if attr := block.Body.Attributes["ttl"]; attr != nil {
		if err := p.mergeTreeProperty(block, &table.Overrides, "ttl", p.optionalSQLExpression(attr)); err != nil {
			return err
		}
	}
	if attr := block.Body.Attributes["settings"]; attr != nil {
		value, diags := attr.Expr.Value(p.ctx)
		if diags.HasErrors() {
			return p.evaluationFailed(diags)
		}
		if !value.IsWhollyKnown() || value.IsNull() || (!value.Type().IsObjectType() && !value.Type().IsMapType()) {
			return p.attributeError(attr, "settings must be an object of name = value pairs")
		}
		settings, err := mergeTreeSettings(value.AsValueMap())
		if err != nil {
			return p.attributeError(attr, "settings: %v", err)
		}
		return p.mergeTreeProperty(block, &table.Overrides, "settings", settings)
	}
	return nil
}

// The attributes of a table that declares ClickHouse ASSUME constraints: a
// check block becomes one with assume = true, and assumptions = [] states that
// the table has none.
const (
	assumeAttribute      = "assume"
	assumptionsAttribute = "assumptions"
)

// assumedCheck reports whether a check block declares an ASSUME constraint.
// One needs a name, and takes no state of a CHECK the server enforces or not.
func (p *parser) assumedCheck(block *hclsyntax.Block) (bool, error) {
	if !p.readsMergeTree() {
		return false, nil
	}
	assumed, err := p.optionalBool(block, assumeAttribute, "check", false)
	if err != nil || !assumed {
		return false, err
	}
	if blockLabel(block) == "" {
		return false, p.blockError(block, "a check with assume = true needs a name")
	}
	for _, name := range []string{"disabled", "enforced"} {
		if attr := block.Body.Attributes[name]; attr != nil {
			return false, p.attributeError(attr, "cannot combine assume and %s: no row is checked against an ASSUME constraint", name)
		}
	}
	return true, nil
}

// blockLabel is the first label of block, empty for none.
func blockLabel(block *hclsyntax.Block) string {
	if len(block.Labels) == 0 {
		return ""
	}
	return block.Labels[0]
}

var settingName = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z_0-9]*$`)

func mergeTreeSettings(values map[string]cty.Value) (string, error) {
	var clauses []string
	for _, name := range slices.Sorted(maps.Keys(values)) {
		v := values[name]
		if !settingName.MatchString(name) || v.IsNull() {
			return "", fmt.Errorf("invalid setting %q", name)
		}
		var value string
		switch v.Type() {
		case cty.String:
			value = "'" + strings.NewReplacer("\\", "\\\\", "'", "''").Replace(textOf(v)) + "'"
		case cty.Bool:
			value = strconv.FormatBool(v.True())
		case cty.Number:
			value = v.AsBigFloat().Text('f', -1)
		default:
			return "", fmt.Errorf("%q needs a string, number or boolean", name)
		}
		clauses = append(clauses, name+" = "+value)
	}
	return strings.Join(clauses, ", "), nil
}

func (p *parser) mergeTreeProjection(table *schemamodel.Table, block *hclsyntax.Block) error {
	if table.ProjectionsStated {
		return p.blockError(block, "cannot mix projection blocks and projections = []")
	}
	if len(block.Labels) != 1 || block.Labels[0] == "" || len(block.Body.Blocks) != 0 || len(block.Body.Attributes) != 1 || block.Body.Attributes["as"] == nil {
		return p.blockError(block, "projection requires one name and an as attribute")
	}
	name := block.Labels[0]
	for _, existing := range table.Projections {
		if existing.Name == name {
			return p.blockError(block, "duplicate projection %q", name)
		}
	}
	definition := "(" + p.optionalSQLExpression(block.Body.Attributes["as"]) + ")"
	if err := chcolumn.ProjectionQuery(definition); err != nil {
		return p.blockError(block, "projection %s: %v", name, err)
	}
	table.Projections = append(table.Projections, schemaext.TableProjection{Name: name, Definition: definition})
	return nil
}

func (p *parser) mergeTreeKey(table *schemamodel.Table, block *hclsyntax.Block) error {
	if len(block.Labels) > 0 {
		return p.blockError(block, "%s takes no labels", block.Type)
	}
	for _, name := range sortedAttrNames(block.Body.Attributes) {
		if name != "columns" {
			return p.blockError(block, "unsupported %s attribute %q", block.Type, name)
		}
	}
	columns, err := p.parseColumnsAttr(block, "columns")
	if err != nil {
		return err
	}
	var parts []string
	for _, name := range columns {
		parts = append(parts, "`"+strings.ReplaceAll(name, "`", "``")+"`")
	}
	for _, on := range block.Body.Blocks {
		if block.Body.Attributes["columns"] != nil {
			return p.blockError(on, "%s cannot mix columns and on blocks", block.Type)
		}
		if on.Type != "on" || len(on.Labels) > 0 || len(on.Body.Blocks) > 0 || len(on.Body.Attributes) != 1 {
			return p.blockError(on, "%s requires on blocks with a column or expr", block.Type)
		}
		var expr string
		switch {
		case on.Body.Attributes["column"] != nil:
			name, err := p.columnNameFromExpr(on, "column", on.Body.Attributes["column"])
			if err != nil {
				return err
			}
			expr = "`" + strings.ReplaceAll(name, "`", "``") + "`"
		case on.Body.Attributes["expr"] != nil:
			expr = p.optionalSQLExpression(on.Body.Attributes["expr"])
		}
		if strings.TrimSpace(expr) == "" {
			return p.blockError(on, "%s requires on blocks with a column or expr", block.Type)
		}
		parts = append(parts, expr)
	}
	if len(parts) == 0 {
		return p.blockError(block, "%s needs at least one key expression", block.Type)
	}
	key := "order_by"
	if block.Type == "partition" {
		key = "partition_by"
	}
	return p.mergeTreeProperty(block, &table.Overrides, key, strings.Join(parts, ", "))
}

func (p *parser) mergeTreeGranularity(block *hclsyntax.Block, overrides map[string]map[string]string, attr *hclsyntax.Attribute) (map[string]map[string]string, error) {
	raw := p.exprString(attr)
	n, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || n == 0 {
		return nil, p.attributeError(attr, "granularity must be a positive integer")
	}
	err = p.mergeTreeProperty(block, &overrides, "granularity", raw)
	return overrides, err
}

func (p *parser) mergeTreeProperty(block *hclsyntax.Block, overrides *map[string]map[string]string, name, value string) error {
	if strings.TrimSpace(value) == "" {
		return p.blockError(block, "empty %s", name)
	}
	target := platform.NormalizeDialect(p.dialect)
	if *overrides == nil {
		*overrides = make(map[string]map[string]string)
	}
	settings := (*overrides)[target]
	if settings == nil {
		settings = make(map[string]string)
		(*overrides)[target] = settings
	}
	if _, exists := settings[name]; exists {
		return p.blockError(block, "duplicate %s", name)
	}
	if _, exists := settings[name+".state"]; exists {
		return p.blockError(block, "duplicate %s", name)
	}
	settings[name] = value
	return nil
}

func (p *parser) mergeTreeDefault(field *schemamodel.Field, block *hclsyntax.Block) error {
	attr := block.Body.Attributes["default_kind"]
	if attr == nil {
		return nil
	}
	kind := strings.ToUpper(p.exprString(attr))
	switch kind {
	case "DEFAULT":
		if block.Body.Attributes["default"] == nil {
			return p.attributeError(attr, "default_kind DEFAULT requires default")
		}
		return nil
	case "MATERIALIZED", "ALIAS", "EPHEMERAL":
	default:
		return p.attributeError(attr, "unsupported default_kind %q", kind)
	}
	if field.GeneratedExpression != "" || field.DefaultConstraintName != "" || field.IdentityGeneration != "" {
		return p.attributeError(attr, "default_kind conflicts with the generated column, named default or identity")
	}
	expr := p.optionalSQLExpression(block.Body.Attributes["default"])
	if strings.TrimSpace(expr) == "" && kind != "EPHEMERAL" {
		return p.attributeError(attr, "default_kind %s requires default", kind)
	}
	field.GeneratedKind = kind
	field.GeneratedExpression = expr
	field.Default = ""
	field.DefaultExpr = ""
	field.DefaultSet = false
	return nil
}
