package atlashcl

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"slices"
	"strconv"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"
	"github.com/zclconf/go-cty/cty/convert"

	"ptah.run/core/coverage"
	"ptah.run/core/hclext"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/chlambda"
	"ptah.run/internal/matviewrefresh"
	"ptah.run/internal/mysqlviewsecurity"
	"ptah.run/internal/pgroleaccess"
	"ptah.run/internal/routinesetting"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/tableref"
	"ptah.run/internal/triggerdef"
	"ptah.run/internal/viewcolumns"
)

func (p *parser) parseFunction(block *hclsyntax.Block) error {
	if chlambda.Enabled(p.dialect) {
		if len(block.Labels) != 1 || len(block.Body.Blocks) != 0 || len(block.Body.Attributes) != 1 || block.Body.Attributes["as"] == nil {
			return p.blockError(block, "ClickHouse function requires one name and only the as attribute")
		}
		name, body := block.Labels[0], p.optionalString(block.Body.Attributes["as"])
		if err := chlambda.Validate(name, body); err != nil {
			return p.blockError(block, "%v", err)
		}
		p.db.Functions = append(p.db.Functions, schemamodel.Function{Name: name, Body: body})
		return nil
	}
	return p.parseRoutine(block, routineBlockFunction, "")
}

// parseProcedure reads a `procedure` block into the same [schemamodel.Function]
// the `function` block produces, differing in the kind it stamps.
//
// The block exists because the kind had nowhere else to live. A routine's kind
// survives every other Ptah surface -- the catalog readers set it from
// pg_proc.prokind and ROUTINE_TYPE, the comparator keys routines by it, and the
// SQL renderers choose CREATE PROCEDURE and DROP PROCEDURE from it -- and HCL
// was the one description that dropped it. A procedure written as a `function`
// block reads back as a function, so applying a database's own description
// dropped every procedure it had and created a `CREATE FUNCTION` with an empty
// RETURNS clause in its place (stokaro/ptah#2209).
//
// A `return` attribute is refused here rather than ignored: a procedure returns
// nothing, and a description that states otherwise is describing an object the
// engine cannot create.
func (p *parser) parseProcedure(block *hclsyntax.Block) error {
	return p.parseRoutine(block, routineBlockProcedure, schemamodel.FunctionKindProcedure)
}

// The two spellings of a routine block. Named because the parser labels errors
// with them, the attribute set differs by them, and a literal in either place
// would drift from the other.
const (
	routineBlockFunction  = "function"
	routineBlockProcedure = "procedure"
)

func (p *parser) parseRoutine(block *hclsyntax.Block, blockType, kind string) error {
	schema, name, err := p.objectSchemaAndName(block, blockType)
	if err != nil {
		return err
	}
	if err := p.rejectUnsupportedRoutineAttrs(block, blockType); err != nil {
		return err
	}
	parameters, err := p.stringAttr(block, "params", blockType)
	if err != nil {
		return err
	}
	if block.Body.Attributes["params"] != nil && len(block.Body.Blocks) > 0 {
		return p.blockError(block.Body.Blocks[0], "%s cannot mix params attribute with arg blocks", blockType)
	}
	if block.Body.Attributes["params"] == nil {
		args, err := p.parseRoutineArgs(block, blockType)
		if err != nil {
			return err
		}
		parameters = strings.Join(args, ", ")
	}
	body := p.optionalString(block.Body.Attributes["as"])
	if body == "" {
		return p.blockError(block, "%s %q requires as", blockType, name)
	}
	settings, err := p.routineSettings(block, blockType)
	if err != nil {
		return err
	}
	returns, err := p.routineReturns(block, kind)
	if err != nil {
		return err
	}
	function := schemamodel.Function{
		Name:       tableref.Canonical(schema, name),
		Kind:       kind,
		Parameters: parameters,
		Settings:   settings,
		// Read only for a function. rejectUnsupportedRoutineAttrs refuses the
		// attribute on a procedure, but the tolerant parser reports an unknown
		// attribute instead of removing it, so the body still carries it and a
		// blind read would put a return type on a procedure on that surface.
		Returns:    returns,
		Language:   p.optionalString(block.Body.Attributes["lang"]),
		Security:   p.optionalString(block.Body.Attributes["security"]),
		Volatility: p.optionalString(block.Body.Attributes["volatility"]),
		Body:       body,
		Comment:    p.optionalString(block.Body.Attributes["comment"]),
	}
	if err := p.routineCharacteristics(block, &function); err != nil {
		return err
	}
	function.Canonicalize()
	p.db.Functions = append(p.db.Functions, function)
	return p.claimOwnerRoutine(block, len(p.db.Functions)-1)
}

// routineSettings reads a routine's `set` into the `name=value` spelling the
// model holds, the value written in SQL.
//
// A document writes each value as the server keeps it in pg_proc.proconfig,
// `work_mem = "8MB"` and `search_path = "\"$user\", public"`, which is the
// spelling schema inspect writes. [routinesetting.ParseCatalog] quotes it as
// pg_get_functiondef does: written back as it stands, `SET work_mem = 8MB` is
// refused with "trailing junk after numeric literal".
//
// Without this reader a routine pinning its search_path renders without the SET
// clause and resolves unqualified names through whatever the caller set. On a
// SECURITY DEFINER routine that is the whole hazard the clause exists to close
// (stokaro/ptah#3121).
//
// The order is sorted so one declaration renders one way. A map has none of its
// own, and PostgreSQL applies every SET before the body regardless, so sorting
// costs nothing a caller can observe apart from a stable diff.
func (p *parser) routineSettings(block *hclsyntax.Block, blockType string) ([]string, error) {
	attr := block.Body.Attributes["set"]
	if attr == nil {
		return nil, nil
	}
	value, diags := attr.Expr.Value(nil)
	if diags.HasErrors() || value.IsNull() || !value.Type().IsObjectType() {
		return nil, p.blockError(block, "%s set must be an object of name = value pairs", blockType)
	}
	pairs := value.AsValueMap()
	settings := make([]string, 0, len(pairs))
	for _, name := range slices.Sorted(maps.Keys(pairs)) {
		item := pairs[name]
		name = unescapeText(name)
		if item.IsNull() {
			return nil, p.blockError(block, "%s set %q has no value", blockType, name)
		}
		converted, err := convert.Convert(item, cty.String)
		if err != nil {
			return nil, p.blockError(block, "%s set %q is not a value SET takes", blockType, name)
		}
		setting, err := routinesetting.ParseCatalog(name + "=" + textOf(converted))
		if err != nil {
			return nil, p.blockError(block, "%s set %q: %w", blockType, name, err)
		}
		settings = append(settings, setting)
	}
	return settings, nil
}

// routineReturns reads the declared return type, which only a function has.
func (p *parser) routineReturns(block *hclsyntax.Block, kind string) (string, error) {
	if kind == schemamodel.FunctionKindProcedure {
		return "", nil
	}
	table, err := p.routineReturnTable(block)
	if err != nil {
		return "", err
	}
	scalar := p.typeAttrString(block.Body.Attributes["return"])
	set, err := p.optionalBool(block, "return_set", routineBlockFunction, false)
	if err != nil {
		return "", err
	}
	if table == "" {
		if set {
			if scalar == "" {
				return "", p.blockError(block, "function return_set requires return")
			}
			return "SETOF " + scalar, nil
		}
		return scalar, nil
	}
	// Each refusal is one the server makes too. Measured on PostgreSQL 17:
	// `RETURNS integer RETURNS TABLE(...)` and `RETURNS SETOF TABLE(...)` are
	// both `syntax error at or near "TABLE"`, so a document declaring either
	// pair describes a routine no server creates.
	if scalar != "" {
		return "", p.blockError(block, "function cannot declare both return and return_table")
	}
	if set {
		return "", p.blockError(block, "function cannot declare both return_set and return_table")
	}
	return table, nil
}

// routineReturnTable renders `return_table` as the RETURNS TABLE clause, or the
// empty string for a routine that declares none.
//
// The columns are read in the order they were written rather than out of the
// evaluated object, because a TABLE clause's order is the shape of the row it
// returns. An HCL object has no order of its own, so evaluating it first and
// sorting the result would silently return the author's columns in a different
// order than they wrote -- which no diagnostic could report, because both
// spellings are valid (stokaro/ptah#3121).
func (p *parser) routineReturnTable(block *hclsyntax.Block) (string, error) {
	attr := block.Body.Attributes["return_table"]
	if attr == nil {
		return "", nil
	}
	object, ok := attr.Expr.(*hclsyntax.ObjectConsExpr)
	if !ok {
		return "", p.blockError(block, "function return_table must be an object of name = type pairs")
	}
	if len(object.Items) == 0 {
		return "", p.blockError(block, "function return_table declares no columns")
	}
	columns := make([]string, 0, len(object.Items))
	for _, item := range object.Items {
		name, err := p.returnTableColumnName(block, item.KeyExpr)
		if err != nil {
			return "", err
		}
		columnType := p.typeAttrString(&hclsyntax.Attribute{Expr: item.ValueExpr})
		if columnType == "" {
			return "", p.blockError(block, "function return_table column %q declares no type", name)
		}
		columns = append(columns, name+" "+columnType)
	}
	return "TABLE(" + strings.Join(columns, ", ") + ")", nil
}

// returnTableColumnName reads one column name out of a `return_table` key.
//
// HCL wraps a bare object key in an ObjectConsKeyExpr, which evaluates a
// traversal as a string rather than resolving it, so `a = integer` and
// `"a" = integer` are the same column.
func (p *parser) returnTableColumnName(block *hclsyntax.Block, key hclsyntax.Expression) (string, error) {
	value, diags := key.Value(nil)
	if diags.HasErrors() || value.IsNull() || value.Type() != cty.String {
		return "", p.blockError(block, "function return_table column name must be an identifier or a string")
	}
	name := strings.TrimSpace(textOf(value))
	if name == "" {
		return "", p.blockError(block, "function return_table declares an empty column name")
	}
	return name, nil
}

func (p *parser) parseRoutineArgs(block *hclsyntax.Block, blockType string) ([]string, error) {
	args := make([]string, 0, len(block.Body.Blocks))
	for _, nested := range block.Body.Blocks {
		if nested.Type != "arg" {
			if err := p.rejectUnsupportedBlock(nested, blockType); err != nil {
				return nil, err
			}
			continue
		}
		if err := p.rejectUnsupportedRoutineArgAttrs(nested, blockType); err != nil {
			return nil, err
		}
		typeAttr := nested.Body.Attributes["type"]
		if typeAttr == nil {
			return nil, p.blockError(nested, "%s arg requires type", blockType)
		}
		unnamed := len(nested.Labels) == 0 && blockType == routineBlockFunction && p.postgresTypeNames()
		if len(nested.Labels) != 1 && !unnamed {
			return nil, p.blockError(nested, "%s arg requires exactly one name label", blockType)
		}
		// optionalRawExpr, not rawExpr: an argument type is written as a bare
		// keyword (`type = bigint`) so it has no string value to evaluate, but
		// it can also be written with Atlas's sql() escape hatch, and the raw
		// source of that call is not a type -- issue #1106.
		arg, err := p.routineArgument(nested, blockType, p.functionArgType(typeAttr))
		if err != nil {
			return nil, err
		}
		args = append(args, arg)
	}
	return args, nil
}

func (p *parser) parseView(block *hclsyntax.Block) error {
	schema, name, err := p.objectSchemaAndName(block, "view")
	if err != nil {
		return err
	}
	if err := p.rejectUnsupportedViewAttrs(block); err != nil {
		return err
	}
	body := p.optionalString(block.Body.Attributes["as"])
	if body == "" {
		return p.blockError(block, "view %q requires as", name)
	}
	body, err = p.viewBodyWithDeclaredColumns(block, "view", name, body)
	if err != nil {
		return err
	}
	attributes, err := p.stringListAttr(block, "attributes")
	if err != nil {
		return err
	}
	bound, err := p.optionalBoolPtr(block, "schema_bound", "view")
	if err != nil {
		return err
	}
	if bound != nil {
		explicit := slices.ContainsFunc(attributes, func(attr string) bool { return strings.EqualFold(attr, "SCHEMABINDING") })
		if explicit && !*bound {
			return p.blockError(block, "schema_bound conflicts with SCHEMABINDING")
		}
		if !explicit && *bound {
			attributes = append(attributes, "SCHEMABINDING")
		}
	}
	options, err := p.viewSecurity(block, name)
	if err != nil {
		return err
	}
	withCheck, localCheck, err := p.viewCheckOption(block, name)
	if err != nil {
		return err
	}
	var security string
	if attr := block.Body.Attributes["security"]; attr != nil {
		value := p.exprString(attr)
		security, err = mysqlviewsecurity.Parse(value)
		if err != nil || security == "" {
			return p.attributeError(attr, "view %q security must be DEFINER or INVOKER, got %q", name, value)
		}
	}
	dependsOn, err := p.objectRefListAttr(block, "depends_on")
	if err != nil {
		return err
	}
	p.db.Views = append(p.db.Views, schemamodel.View{
		Name:       tableref.Canonical(schema, name),
		Body:       body,
		WithCheck:  withCheck,
		LocalCheck: localCheck,
		Security:   security,
		Comment:    p.optionalString(block.Body.Attributes["comment"]),
		Attributes: attributes,
		Options:    options,
		DependsOn:  dependsOn,
	})
	return nil
}

// viewCheckOption reads a view's check_option attribute, the spelling Atlas
// documents: LOCAL or CASCADED, as a bare word or a string. A view without the
// attribute has no check option. Any other value is refused by name, since
// reading it as either level would create a view that checks rows the
// document did not ask it to check, or fails to check rows it did.
func (p *parser) viewCheckOption(block *hclsyntax.Block, name string) (withCheck, local bool, err error) {
	attr := block.Body.Attributes["check_option"]
	if attr == nil {
		return false, false, nil
	}
	switch value := p.exprString(attr); value {
	case "CASCADED":
		return true, false, nil
	case "LOCAL":
		return true, true, nil
	default:
		return false, false, p.attributeError(attr, "view %q check_option must be LOCAL or CASCADED, got %q", name, value)
	}
}

// viewSecurityBlock is the block a view states PostgreSQL's security_invoker
// and security_barrier in.
const viewSecurityBlock = "security"

// viewSecurity reads a view's security block into the options it states: the
// spelling Atlas documents for a PostgreSQL view, one block without a label
// holding an invoker and a barrier bool, at least one of them set.
//
//	security {
//	  invoker = true
//	  barrier = true
//	}
//
// invoker is security_invoker and barrier is security_barrier. A view without
// the block states no options. A second block, a label, a value that is not a
// bool and a block that sets neither are refused rather than read as no
// options, because each is a declaration the view would not carry.
func (p *parser) viewSecurity(block *hclsyntax.Block, name string) ([]string, error) {
	var security *hclsyntax.Block
	for _, nested := range block.Body.Blocks {
		if nested.Type != viewSecurityBlock {
			continue
		}
		if security != nil {
			return nil, p.blockError(nested, "view %q declares more than one security block", name)
		}
		security = nested
	}
	if security == nil {
		return nil, nil
	}
	if len(security.Labels) > 0 {
		return nil, p.blockError(security, "view %q security block takes no label", name)
	}
	if err := p.rejectNestedBlocks(security, "view security"); err != nil {
		return nil, err
	}
	if err := p.rejectUnsupportedAttrs(security, map[string]bool{"invoker": true, "barrier": true}, "view security"); err != nil {
		return nil, err
	}
	var options []string
	for _, option := range []struct{ attribute, name string }{
		{attribute: "invoker", name: "security_invoker"},
		{attribute: "barrier", name: "security_barrier"},
	} {
		value, err := p.optionalBoolPtr(security, option.attribute, "view security")
		if err != nil {
			return nil, err
		}
		if value != nil {
			options = append(options, option.name+"="+strconv.FormatBool(*value))
		}
	}
	if len(options) == 0 {
		return nil, p.blockError(security, "view %q security block sets neither invoker nor barrier", name)
	}
	return options, nil
}

// A well-formed reference may name an object outside this render. A
// malformed reference must fail before it can silently drop an ordering edge.
func (p *parser) objectRefListAttr(block *hclsyntax.Block, name string) ([]string, error) {
	attr := block.Body.Attributes[name]
	if attr == nil {
		return nil, nil
	}
	list, ok := attr.Expr.(*hclsyntax.TupleConsExpr)
	if !ok {
		return nil, p.attributeError(attr, "%s requires a list of object references, got %q", name, p.rawExpr(attr))
	}
	refs := make([]string, 0, len(list.Exprs))
	for _, item := range list.Exprs {
		raw := p.rawExprNode(item)
		ref, ok := p.objectRefTargetName(raw)
		if !ok || ref == "" {
			return nil, p.expressionError(item, "%s contains unsupported reference %q", name, raw)
		}
		refs = append(refs, ref)
	}
	return refs, nil
}

func (p *parser) objectRefTargetName(raw string) (string, bool) {
	if name, err := strconv.Unquote(raw); err == nil {
		return name, true
	}
	for _, kind := range []string{"view", "materialized", "table", "function", "aggregate", "schema"} {
		if name, ok := p.traversalObjectRefName(raw, kind); ok {
			return name, true
		}
	}
	return "", false
}

// viewColumnBlock is the block naming one of a view's output columns.
const viewColumnBlock = "column"

// viewBodyWithDeclaredColumns folds a view's `column` blocks into its body.
//
// PostgreSQL accepts `CREATE VIEW v (a, b) AS SELECT x, y` and stores `SELECT x
// AS a, y AS b`, which is what pg_get_viewdef reports and what a reader hands
// the comparison. Rendering the alias list would therefore never match the
// view's own catalog row, and the view would be planned for replacement on
// every run. Rewriting the declaration into the spelling the catalog keeps
// costs nothing a caller can observe: the two statements create one view
// (stokaro/ptah#3172).
//
// A label is the column's name as the server is to store it, so one an engine
// would fold or could not read bare is written quoted: `AS UserId` names the
// column userid on PostgreSQL.
//
// A `type` inside the block is refused rather than dropped. A view's column
// types are derived by the server from the body, so a declaration stating one
// is a claim Ptah can neither render nor check, and accepting it would be the
// accept-and-ignore the compatibility policy names as the wrong answer.
func (p *parser) viewBodyWithDeclaredColumns(
	block *hclsyntax.Block, label, name, body string,
) (string, error) {
	names, err := p.viewColumnNames(block, label, name)
	if err != nil {
		return "", err
	}
	aliased, err := viewcolumns.WithAliases(body, p.dialect, names)
	if err != nil {
		return "", p.blockError(block, "%s %q: %s", label, name, err.Error())
	}
	return aliased, nil
}

// viewColumnName is a column's label as an alias of the view's body: bare where
// it is a name in lower case, and otherwise in the spelling of the target
// dialect. MySQL reads `AS "UserId"` as a string, stores the name in backquotes
// and would never compare equal to the declaration.
func viewColumnName(dialect, label string) string {
	for i, r := range label {
		if r != '_' && (r < 'a' || r > 'z') && (i == 0 || r < '0' || r > '9') {
			return sqlident.Ident(dialect, label)
		}
	}
	return label
}

// viewColumnNames reads a view's `column` blocks in the order they were
// written, which is the order of the row the view returns.
func (p *parser) viewColumnNames(block *hclsyntax.Block, label, name string) ([]string, error) {
	var names []string
	for _, nested := range block.Body.Blocks {
		if nested.Type != viewColumnBlock {
			continue
		}
		if len(nested.Labels) != 1 {
			return nil, p.blockError(nested, "%s %q column requires one name label", label, name)
		}
		if err := p.rejectNestedBlocks(nested, label+" column"); err != nil {
			return nil, err
		}
		if attr := nested.Body.Attributes["comment"]; attr != nil {
			return nil, p.attributeError(attr, "unsupported %s column attribute %q", label, attr.Name)
		}
		if err := p.rejectUnsupportedAttrs(nested, nil, label+" column"); err != nil {
			return nil, err
		}
		names = append(names, viewColumnName(p.dialect, nested.Labels[0]))
	}
	return names, nil
}

func (p *parser) parseMaterializedView(block *hclsyntax.Block) error {
	schema, name, err := p.objectSchemaAndName(block, "materialized")
	if err != nil {
		return err
	}
	if err := p.rejectUnsupportedMaterializedAttrs(block); err != nil {
		return err
	}
	body := p.optionalString(block.Body.Attributes["as"])
	if body == "" {
		return p.blockError(block, "materialized %q requires as", name)
	}
	body, err = p.viewBodyWithDeclaredColumns(block, "materialized", name, body)
	if err != nil {
		return err
	}
	// The retired attribute is refused on PRESENCE, before its value is read.
	// A value expression is not required to be a string here -- a bare
	// identifier, a variable reference and sql(...) all declare the same thing
	// -- so reading it first would let two of the three spellings through
	// (stokaro/ptah#1625).
	//
	// It stays on the supported-attribute allow-list above rather than being
	// removed from it: on the ptah-compat surface the unknown-attribute gate is
	// tolerant, so a removed entry would be discarded with a warning instead of
	// refused, which is the outcome this change exists to remove.
	if _, declared := block.Body.Attributes[matviewrefresh.Attribute]; declared {
		return p.blockError(block, "%w", matviewrefresh.Refuse(tableref.Canonical(schema, name)))
	}
	dependsOn, err := p.objectRefListAttr(block, "depends_on")
	if err != nil {
		return err
	}
	for _, child := range block.Body.Blocks {
		if child.Type != "index" {
			continue
		}
		index, err := p.parseIndex(tableref.Canonical(schema, name), name, child)
		if err != nil {
			return err
		}
		index.TableName = tableref.Canonical(schema, name)
		p.db.Indexes = append(p.db.Indexes, index)
		if err := p.claimOwnerIndex(child, len(p.db.Indexes)-1); err != nil {
			return err
		}
	}
	p.db.MaterializedViews = append(p.db.MaterializedViews, schemamodel.MaterializedView{
		Name:      tableref.Canonical(schema, name),
		Body:      body,
		Comment:   p.optionalString(block.Body.Attributes["comment"]),
		DependsOn: dependsOn,
	})
	// The block has no attribute for the view's storage parameters, so the
	// document states nothing about them, and the comparison keeps the ones
	// the database holds.
	p.storageUndescribed = append(p.storageUndescribed, coverage.Object{
		Kind: coverage.MaterializedViewOptions, Name: tableref.Canonical(schema, name),
		Reason: coverage.Unsupported, Provenance: coverage.Declared,
	})
	return p.claimOwnerMaterializedView(block, len(p.db.MaterializedViews)-1)
}

func (p *parser) parseTrigger(block *hclsyntax.Block) error {
	name, err := p.objectName(block, "trigger")
	if err != nil {
		return err
	}
	if err := p.rejectUnsupportedTriggerAttrs(block); err != nil {
		return err
	}
	eventSpec, err := p.parseTriggerEvent(block)
	if err != nil {
		return err
	}
	table := p.relationRefName(p.optionalRawExpr(block.Body.Attributes["on"]))
	if table == "" {
		return p.blockError(block, "trigger %q requires on", name)
	}
	body := p.optionalString(block.Body.Attributes["as"])
	executeFunction, args, err := p.parseTriggerExecute(block, name)
	if err != nil {
		return err
	}
	if body == "" && executeFunction == "" {
		return p.blockError(block, "trigger %q requires as or an execute block", name)
	}
	if body != "" && executeFunction != "" {
		return p.blockError(block, "trigger %q cannot declare both as and an execute block", name)
	}
	if err := p.readTriggerOrder(block); err != nil {
		return err
	}
	p.db.Triggers = append(p.db.Triggers, schemamodel.Trigger{
		Name:              name,
		Table:             table,
		Timing:            eventSpec.timing,
		Event:             eventSpec.event,
		ForEach:           firstNonEmpty(p.optionalString(block.Body.Attributes["for"]), p.optionalString(block.Body.Attributes["foreach"])),
		Body:              body,
		ExecuteFunction:   executeFunction,
		FunctionArguments: args,
		Comment:           p.optionalString(block.Body.Attributes["comment"]),
	})
	return nil
}

// triggerExecuteBlock is the block naming a function the trigger runs instead
// of a body Ptah owns.
const triggerExecuteBlock = "execute"

// parseTriggerExecute reads a trigger's `execute` block, which names an
// already-declared function rather than giving the trigger a body.
//
// The two are alternatives, and the difference is ownership: a body makes Ptah
// generate a private function per trigger and drop it with the trigger, while
// an execute block binds the trigger to a function the schema declares
// separately and several triggers may share. Accepting both on one trigger
// would describe a routine no server creates (stokaro/ptah#3113).
func (p *parser) parseTriggerExecute(block *hclsyntax.Block, name string) (string, []string, error) {
	var executeBlock *hclsyntax.Block
	for _, nested := range block.Body.Blocks {
		if nested.Type != triggerExecuteBlock {
			continue
		}
		if executeBlock != nil {
			return "", nil, p.blockError(nested, "trigger %q contains multiple execute blocks", name)
		}
		executeBlock = nested
	}
	if executeBlock == nil {
		return "", nil, nil
	}
	if err := p.rejectNestedBlocks(executeBlock, "trigger execute"); err != nil {
		return "", nil, err
	}
	if err := p.rejectUnsupportedAttrs(executeBlock, map[string]bool{"function": true, "args": true}, "trigger execute"); err != nil {
		return "", nil, err
	}
	attr := executeBlock.Body.Attributes["function"]
	if attr == nil {
		return "", nil, p.blockError(executeBlock, "trigger %q execute requires function", name)
	}
	args, err := p.stringListAttr(executeBlock, "args")
	if err != nil {
		return "", nil, err
	}
	if function, ok := p.sqlExpression(attr); ok {
		if strings.TrimSpace(function) == "" {
			return "", nil, p.blockError(executeBlock, "trigger %q execute function names no function", name)
		}
		return strings.TrimSpace(function), args, nil
	}
	if function := p.objectRefName(p.rawExpr(attr), "function"); function != "" {
		return function, args, nil
	}
	if function := strings.TrimSpace(p.optionalString(attr)); function != "" {
		return function, args, nil
	}
	return "", nil, p.blockError(executeBlock, "trigger %q execute function names no function", name)
}

type triggerEventSpec struct {
	timing string
	event  string
}

func (p *parser) parseTriggerEvent(block *hclsyntax.Block) (triggerEventSpec, error) {
	var timing string
	var event string
	for _, nested := range block.Body.Blocks {
		if nested.Type == triggerExecuteBlock {
			continue
		}
		currentTiming := triggerTimingFromBlock(nested.Type)
		if currentTiming == "" {
			if err := p.rejectUnsupportedBlock(nested, "trigger"); err != nil {
				return triggerEventSpec{}, err
			}
			continue
		}
		if timing != "" {
			return triggerEventSpec{}, p.blockError(nested, "trigger contains multiple timing blocks")
		}
		if err := p.rejectUnsupportedTriggerEventAttrs(nested); err != nil {
			return triggerEventSpec{}, err
		}
		currentEvent, err := p.triggerEventFromAttrs(nested)
		if err != nil {
			return triggerEventSpec{}, err
		}
		if currentEvent == "" {
			return triggerEventSpec{}, p.blockError(nested, "trigger timing block requires an event")
		}
		timing = currentTiming
		event = currentEvent
	}
	if timing == "" || event == "" {
		return triggerEventSpec{}, p.blockError(block, "trigger requires one timing block")
	}
	return triggerEventSpec{timing: timing, event: event}, nil
}

func (p *parser) parseRole(block *hclsyntax.Block) error {
	if block.Type == "user" && p.databaseUsers() {
		return p.parseDatabaseUser(block)
	}
	if block.Type == "user" && !p.postgresTypeNames() {
		return p.blockError(block, "user requires a PostgreSQL target")
	}
	name, err := p.objectName(block, block.Type)
	if err != nil {
		return err
	}
	if err := p.rejectUnsupportedRoleAttrs(block); err != nil {
		return err
	}
	external, err := p.roleIsExternal(block, name)
	if err != nil {
		return err
	}
	if external {
		if len(block.Body.Attributes) > 1 || len(block.Body.Blocks) != 0 {
			return p.blockError(block, "an external role cannot declare role attributes or memberships")
		}
		// References resolve against the HCL block labels. Only managed roles
		// belong in the desired role list, which also owns membership changes.
		return nil
	}
	attrs, err := p.parseRoleBoolAttrs(block)
	if err != nil {
		return err
	}
	password, err := p.stringAttr(block, "password", "role")
	if err != nil {
		return err
	}
	memberOf, err := p.rawListAttr(block, "member_of")
	if err != nil {
		return err
	}
	memberOf, memberOptions, err := p.parseRoleMemberships(block, memberOf)
	if err != nil {
		return err
	}
	// member_of = [] states that the role belongs to no role, which an absent
	// attribute does not; see [schemamodel.Role.OwnsMemberships].
	_, written := block.Body.Attributes["member_of"]
	memberOfStated := written && len(memberOf) == 0
	if len(memberOf) == 0 {
		memberOf = nil
	}
	p.db.Roles = append(p.db.Roles, schemamodel.Role{
		Name:            name,
		Login:           attrs.login,
		Password:        password,
		Superuser:       attrs.superuser,
		CreateDB:        attrs.createDB,
		CreateRole:      attrs.createRole,
		Inherit:         attrs.inherit,
		Replication:     attrs.replication,
		BypassRLS:       attrs.BypassRLS,
		BypassRLSStated: block.Body.Attributes["bypass_rls"] != nil,
		ConnectionLimit: attrs.ConnectionLimit,
		ValidUntil:      attrs.ValidUntil,

		Comment:        p.optionalString(block.Body.Attributes["comment"]),
		Group:          attrs.group,
		MemberOf:       memberOf,
		MemberOfStated: memberOfStated,
		MemberOptions:  memberOptions,
	})
	return nil
}

func (p *parser) roleIsExternal(block *hclsyntax.Block, name string) (bool, error) {
	external, err := p.optionalBool(block, "external", "role", false)
	if err != nil {
		return false, err
	}
	if p.roleExternal == nil {
		p.roleExternal = make(map[string]bool)
	}
	if previous, exists := p.roleExternal[name]; exists && previous != external {
		return false, p.blockError(block, "role %q cannot be both external and managed", name)
	}
	p.roleExternal[name] = external
	return external, nil
}

// roleMembershipBlock is the block that states the options a role's membership
// in another role carries, beside the plain `member_of` list.
const roleMembershipBlock = "membership"

// parseRoleMemberships adds the roles the `membership` blocks of a role name to
// its `member_of` list, and returns the options each block states.
//
// A block names its role with `role = role.<name>` and may state `admin`,
// `inherit` and `set`; each must be a bool, and an option left out stays
// unstated. A role named by both the list and a block is one membership, and a
// role named by two blocks is refused: the second would silently replace the
// first's options.
func (p *parser) parseRoleMemberships(
	block *hclsyntax.Block,
	memberOf []string,
) ([]string, map[string]schemamodel.RoleMembershipOptions, error) {
	var options map[string]schemamodel.RoleMembershipOptions
	seen := make(map[string]bool)
	for _, nested := range block.Body.Blocks {
		if nested.Type != roleMembershipBlock {
			continue
		}
		group, stated, err := p.parseRoleMembership(nested)
		if err != nil {
			return nil, nil, err
		}
		if seen[group] {
			return nil, nil, p.blockError(nested, "role has two membership blocks for role %q", group)
		}
		seen[group] = true
		if !slices.Contains(memberOf, group) {
			memberOf = append(memberOf, group)
		}
		if !stated.IsZero() {
			if options == nil {
				options = make(map[string]schemamodel.RoleMembershipOptions)
			}
			options[group] = stated
		}
	}
	return memberOf, options, nil
}

func (p *parser) parseRoleMembership(block *hclsyntax.Block) (string, schemamodel.RoleMembershipOptions, error) {
	if len(block.Labels) > 0 {
		return "", schemamodel.RoleMembershipOptions{}, p.blockError(block, "membership block takes no label")
	}
	if err := p.rejectNestedBlocks(block, roleMembershipBlock); err != nil {
		return "", schemamodel.RoleMembershipOptions{}, err
	}
	if err := p.rejectUnsupportedAttrs(block, map[string]bool{
		"role": true, "admin": true, "inherit": true, "set": true,
	}, roleMembershipBlock); err != nil {
		return "", schemamodel.RoleMembershipOptions{}, err
	}
	target := block.Body.Attributes["role"]
	if target == nil {
		return "", schemamodel.RoleMembershipOptions{}, p.blockError(block, "membership block requires a role attribute")
	}
	group, err := p.roleReference(target, target.Expr)
	if err != nil {
		return "", schemamodel.RoleMembershipOptions{}, err
	}
	if group == "" {
		return "", schemamodel.RoleMembershipOptions{}, p.blockError(block, "membership block role must name a role")
	}
	var options schemamodel.RoleMembershipOptions
	for _, option := range []struct {
		name  string
		field **bool
	}{{"admin", &options.Admin}, {"inherit", &options.Inherit}, {"set", &options.Set}} {
		value, err := p.optionalBoolPtr(block, option.name, roleMembershipBlock)
		if err != nil {
			return "", schemamodel.RoleMembershipOptions{}, err
		}
		*option.field = value
	}
	return group, options, nil
}

type roleBoolAttrs struct {
	BypassRLS       bool
	ConnectionLimit *int64
	ValidUntil      string
	login           bool
	superuser       bool
	createDB        bool
	createRole      bool
	inherit         bool
	replication     bool
	// group declares a YDB group; see [schemamodel.Role.Group].
	group bool
}

func (p *parser) parseRoleBoolAttrs(block *hclsyntax.Block) (roleBoolAttrs, error) {
	login, err := p.optionalBool(block, "login", block.Type, block.Type == "user")
	if err != nil {
		return roleBoolAttrs{}, err
	}
	superuser, err := p.optionalBool(block, "superuser", "role", false)
	if err != nil {
		return roleBoolAttrs{}, err
	}
	createDB, err := p.optionalBool(block, "create_db", "role", false)
	if err != nil {
		return roleBoolAttrs{}, err
	}
	createRole, err := p.optionalBool(block, "create_role", "role", false)
	if err != nil {
		return roleBoolAttrs{}, err
	}
	inherit, err := p.optionalBool(block, "inherit", "role", true)
	if err != nil {
		return roleBoolAttrs{}, err
	}
	replication, err := p.optionalBool(block, "replication", "role", false)
	if err != nil {
		return roleBoolAttrs{}, err
	}
	group, err := p.optionalBool(block, "group", "role", false)
	if err != nil {
		return roleBoolAttrs{}, err
	}
	bypass, err := p.optionalBool(block, "bypass_rls", "role", false)
	if err != nil {
		return roleBoolAttrs{}, err
	}
	limit, err := p.optionalInt64(block, "conn_limit", "role")
	if err != nil {
		return roleBoolAttrs{}, err
	}
	if limit != nil {
		if err := pgroleaccess.CheckLimit(*limit); err != nil {
			return roleBoolAttrs{}, p.blockError(block, "conn_limit: %s", err)
		}
	}
	until, err := p.stringAttr(block, "valid_until", "role")
	if err != nil {
		return roleBoolAttrs{}, err
	}
	if block.Body.Attributes["valid_until"] != nil {
		until, err = pgroleaccess.Expiration(until)
		if err != nil {
			return roleBoolAttrs{}, p.blockError(block, "valid_until: %s", err)
		}
	}
	return roleBoolAttrs{
		BypassRLS: bypass, ConnectionLimit: limit, ValidUntil: until,
		login:       login,
		superuser:   superuser,
		createDB:    createDB,
		createRole:  createRole,
		inherit:     inherit,
		replication: replication,
		group:       group,
	}, nil
}

func (p *parser) parsePermission(block *hclsyntax.Block) error {
	if len(block.Labels) != 0 {
		return p.blockError(block, "permission block does not accept labels")
	}
	if err := p.rejectUnsupportedPermissionAttrs(block); err != nil {
		return err
	}
	privileges, err := p.rawListAttr(block, "privileges")
	if err != nil {
		return err
	}
	if len(privileges) == 0 {
		return p.blockError(block, "permission requires privileges")
	}
	target := p.optionalRawExpr(block.Body.Attributes["for"])
	role, err := p.roleAttribute(block, "to")
	if err != nil {
		return err
	}
	grant := schemamodel.Grant{
		Role:       role,
		Privileges: privileges,
		Comment:    p.optionalString(block.Body.Attributes["comment"]),
	}
	grantable, err := p.optionalBool(block, "grantable", "permission", false)
	if err != nil {
		return err
	}
	grant.WithOption = grantable
	if err := p.setGrantTarget(block, "permission", &grant, target); err != nil {
		return err
	}
	if grant.Role == "" {
		return p.blockError(block, "permission requires to")
	}
	if err := p.grantColumns(block, "permission", &grant); err != nil {
		return err
	}
	p.db.Grants = append(p.db.Grants, grant)
	return nil
}

// parseRevoke reads a `revoke` block: privileges a role is declared not to
// hold on an object, which the comparator revokes wherever the database has
// them, including privileges no statement granted.
func (p *parser) parseRevoke(block *hclsyntax.Block) error {
	if len(block.Labels) != 0 {
		return p.blockError(block, "revoke block does not accept labels")
	}
	if err := p.rejectNestedBlocks(block, "revoke"); err != nil {
		return err
	}
	if err := p.rejectUnsupportedAttrs(block, map[string]bool{
		"from":       true,
		"for":        true,
		"args":       true,
		"privileges": true,
		"columns":    true,
		"comment":    true,
	}, "revoke"); err != nil {
		return err
	}
	privileges, err := p.rawListAttr(block, "privileges")
	if err != nil {
		return err
	}
	if len(privileges) == 0 {
		return p.blockError(block, "revoke requires privileges")
	}
	role, err := p.roleAttribute(block, "from")
	if err != nil {
		return err
	}
	revoked := schemamodel.Grant{
		Role:       role,
		Privileges: privileges,
		Comment:    p.optionalString(block.Body.Attributes["comment"]),
	}
	if err := p.setGrantTarget(block, "revoke", &revoked, p.optionalRawExpr(block.Body.Attributes["for"])); err != nil {
		return err
	}
	if revoked.Role == "" {
		return p.blockError(block, "revoke requires from")
	}
	if err := p.grantColumns(block, "revoke", &revoked); err != nil {
		return err
	}
	p.db.RevokedGrants = append(p.db.RevokedGrants, revoked)
	return nil
}

// grantColumns reads the `columns` a `permission` or `revoke` block limits its
// privileges to, a Ptah attribute: GRANT UPDATE (a, b) ON t is
// `columns = ["a", "b"]`. Only a table has columns.
func (p *parser) grantColumns(block *hclsyntax.Block, label string, grant *schemamodel.Grant) error {
	columns, err := p.rawListAttr(block, "columns")
	if err != nil {
		return err
	}
	if len(columns) == 0 {
		return nil
	}
	if grant.OnTable == "" {
		return p.blockError(block, "%s columns need a table target: column privileges apply to a table", label)
	}
	grant.Columns = columns
	return nil
}

// setGrantTarget sets the object a `permission` or `revoke` block is about.
//
// A routine is named by `for` and the Ptah attribute `args`, its argument
// types: PostgreSQL overloads a routine name by them. `for` is the traversal
// `function.<name>` or `procedure.<name>`, or a quoted name, which reads as a
// routine only beside `args` and takes the kind ROUTINE. `args` on any other
// target, and a routine traversal without it, are refused rather than read as
// something the author did not write.
func (p *parser) setGrantTarget(block *hclsyntax.Block, label string, grant *schemamodel.Grant, target string) error {
	argsAttr := block.Body.Attributes["args"]
	name, kind, isRoutine := p.routineRefName(target)
	switch {
	case argsAttr == nil && isRoutine:
		return p.blockError(block, "%s on %s %s needs args, its argument types: a routine's identity includes them",
			label, strings.ToLower(kind), name)
	case argsAttr == nil:
		if !p.setGrantTargetFromRef(grant, target) && !p.setObjectGrantTarget(grant, target) {
			return p.blockError(block, "%s requires table, view, schema, sequence, function or procedure target, "+
				"or an object an owner's block declares", label)
		}
		return nil
	case !isRoutine:
		unquoted, err := strconv.Unquote(strings.TrimSpace(target))
		if err != nil || unquoted == "" {
			return p.blockError(block, "%s args need a function or procedure target", label)
		}
		name, kind = unquoted, "ROUTINE"
	}
	arguments, err := p.rawListAttr(block, "args")
	if err != nil {
		return err
	}
	grant.OnRoutine = name
	grant.RoutineArguments = strings.Join(arguments, ", ")
	grant.RoutineKind = kind
	return nil
}

// routineRefName reads a `function.<name>` or `procedure.<name>` reference.
func (p *parser) routineRefName(raw string) (name, kind string, ok bool) {
	for _, routine := range []struct{ word, kind string }{{"function", "FUNCTION"}, {"procedure", "PROCEDURE"}} {
		if name, found := p.traversalObjectRefName(strings.TrimSpace(raw), routine.word); found {
			return name, routine.kind, true
		}
	}
	return "", "", false
}

// setGrantTargetFromRef sets the object a `permission` or `revoke` block is
// about, and reports false for a reference it cannot read.
func (p *parser) setGrantTargetFromRef(grant *schemamodel.Grant, target string) bool {
	if table := p.relationRefName(target); table != "" {
		grant.OnTable = table
	} else if schema := p.objectRefName(target, "schema"); schema != "" {
		grant.OnSchema = schema
	} else if sequence := p.objectRefName(target, "sequence"); sequence != "" {
		grant.OnSequence = sequence
	} else {
		return false
	}
	return true
}

// setObjectGrantTarget sets the object a `permission` or `revoke` block is
// about when `for` names a block of an owner whose objects a grant names,
// such as `coordination_node.app.locks` on YDB, and reports false for any
// other reference; see [hclext.Block.GrantKind].
func (p *parser) setObjectGrantTarget(grant *schemamodel.Grant, target string) bool {
	root := traversalRootName(target)
	shape, found := p.owners.Lookup(hclext.TopLevel, root)
	if !found || shape.Block.GrantKind == "" {
		return false
	}
	name, ok := p.traversalObjectRefName(target, root)
	if !ok {
		return false
	}
	grant.OnObject, grant.ObjectKind = name, shape.Block.GrantKind
	return true
}

// traversalRootName is the root of a reference such as `table.app.orders`,
// and "" for anything else.
func traversalRootName(raw string) string {
	expr, diags := parseExpression(strings.TrimSpace(raw), "object-reference.hcl")
	if diags.HasErrors() {
		return ""
	}
	traversal, diags := hcl.AbsTraversalForExpr(expr)
	if diags.HasErrors() || len(traversal) == 0 {
		return ""
	}
	return traversal.RootName()
}

func (p *parser) parseManagedData(block *hclsyntax.Block) error {
	if len(block.Labels) != 0 {
		return p.labeledDataBlockError(block)
	}
	if err := p.rejectNestedBlocks(block, "data"); err != nil {
		return err
	}
	if err := p.rejectUnsupportedAttrs(block, map[string]bool{
		"table": true,
		"keys":  true,
		"file":  true, "rows": true, "mode": true, "max_rows": true,
	}, "data"); err != nil {
		return err
	}
	return p.parseManagedDataBody(block)
}

// labeledDataBlockError explains a labeled data block. In a schema file, data
// declares managed seed rows and takes no labels; the labeled data sources
// users paste here by accident are atlas.hcl project-config constructs, so the
// known Atlas labels get an error that points at the right file.
func (p *parser) labeledDataBlockError(block *hclsyntax.Block) error {
	switch label := block.Labels[0]; label {
	case "external_schema":
		return p.blockError(block,
			"data %q is an atlas.hcl project-config data source, not a schema declaration; declare it in atlas.hcl, where Ptah supports it",
			label)
	case "blob_dir", "composite_schema", "remote_dir", "hcl_schema":
		return p.blockError(block,
			"data %q is an atlas.hcl project-config data source, not a schema declaration",
			label)
	default:
		return p.blockError(block, "data block does not accept labels")
	}
}

func (p *parser) parseManagedDataBody(block *hclsyntax.Block) error {
	tableName, ok := p.traversalObjectRefName(p.optionalRawExpr(block.Body.Attributes["table"]), "table")
	if !ok {
		return p.blockError(block, "data requires table reference")
	}
	tableRef, ok := tableref.Parse(tableName)
	if !ok {
		return p.blockError(block, "data table reference is invalid")
	}
	keys, err := p.stringListAttr(block, "keys")
	if err != nil {
		return err
	}
	if block.Body.Attributes["keys"] != nil && len(keys) == 0 {
		return p.blockError(block, "data requires keys to have at least one column")
	}
	file, err := p.stringAttr(block, "file", "data")
	if err != nil {
		return err
	}
	declaration := schemamodel.ManagedData{
		Table:  tableRef.Name,
		Schema: tableRef.Schema,
		Keys:   keys, File: file, SourceDir: p.sourceDir,
	}
	if err := p.readDataValues(block, &declaration); err != nil {
		return err
	}
	p.db.ManagedData = append(p.db.ManagedData, declaration)
	return nil
}

func (p *parser) objectName(block *hclsyntax.Block, blockType string) (string, error) {
	switch len(block.Labels) {
	case 1:
		return block.Labels[0], nil
	case 2:
		return block.Labels[0] + "." + block.Labels[1], nil
	default:
		return "", p.blockError(block, "%s block requires one name label", blockType)
	}
}

func (p *parser) rawListAttr(block *hclsyntax.Block, attrName string) ([]string, error) {
	attr := block.Body.Attributes[attrName]
	if attr == nil {
		return nil, nil
	}
	exprs := []hclsyntax.Expression{attr.Expr}
	if tuple, ok := attr.Expr.(*hclsyntax.TupleConsExpr); ok {
		exprs = tuple.Exprs
	}
	values := make([]string, 0, len(exprs))
	for _, expr := range exprs {
		if attrName == "member_of" {
			member, err := p.roleReference(attr, expr)
			if err != nil {
				return nil, err
			}
			values = append(values, member)
			continue
		}
		values = append(values, rawIdentifierOrString(p.rawExprNode(expr)))
	}
	return values, nil
}

// rejectUnsupportedRoutineAttrs refuses what a routine block cannot carry.
//
// `return` is the only difference between the two sets, and it is the whole
// reason the blocks are separate: a procedure returns nothing.
func (p *parser) rejectUnsupportedRoutineAttrs(block *hclsyntax.Block, blockType string) error {
	supported := map[string]bool{
		"schema":        true,
		"params":        true,
		"lang":          true,
		"return":        blockType == routineBlockFunction,
		"return_set":    blockType == routineBlockFunction,
		"return_table":  blockType == routineBlockFunction,
		"security":      true,
		"volatility":    true,
		"deterministic": true,
		"data_access":   true,
		"set":           true,
		"as":            true,
		"comment":       true,
	}
	if shape, found := p.owners.Lookup(hclext.RoutineAttributes, blockType); found {
		for _, attribute := range shape.Block.Attributes {
			supported[attribute.Name] = true
		}
	}
	return p.rejectUnsupportedAttrs(block, supported, blockType)
}

func (p *parser) rejectUnsupportedRoutineArgAttrs(block *hclsyntax.Block, blockType string) error {
	if attr := block.Body.Attributes["default"]; attr != nil {
		return p.attributeError(attr, "%s arg default cannot be represented, use params", blockType)
	}
	if err := p.rejectNestedBlocks(block, blockType+" arg"); err != nil {
		return err
	}
	return p.rejectUnsupportedAttrs(block, map[string]bool{
		"type": true, "mode": true, "charset": true,
	}, blockType+" arg")
}

func (p *parser) rejectUnsupportedViewAttrs(block *hclsyntax.Block) error {
	if err := p.rejectNestedBlocksExcept(block, "view", viewColumnBlock, viewSecurityBlock); err != nil {
		return err
	}
	return p.rejectUnsupportedAttrs(block, map[string]bool{
		"schema":       true,
		"as":           true,
		"check_option": true,
		"security":     true,
		"comment":      true,
		"attributes":   true,
		"schema_bound": true,
		"depends_on":   true,
	}, "view")
}

func (p *parser) rejectUnsupportedMaterializedAttrs(block *hclsyntax.Block) error {
	if err := p.rejectNestedBlocksExcept(block, "materialized", viewColumnBlock, "index"); err != nil {
		return err
	}
	supported := map[string]bool{
		"schema":           true,
		"as":               true,
		"refresh_strategy": true,
		"comment":          true,
		"depends_on":       true,
	}
	if shape, found := p.owners.Lookup(hclext.MaterializedViewAttributes, "materialized"); found {
		for _, attribute := range shape.Block.Attributes {
			if supported[attribute.Name] {
				return p.blockError(block, "owner attribute %q conflicts with a materialized attribute", attribute.Name)
			}
			supported[attribute.Name] = true
		}
	}
	return p.rejectUnsupportedAttrs(block, supported, "materialized")
}

func (p *parser) rejectUnsupportedTriggerAttrs(block *hclsyntax.Block) error {
	return p.rejectUnsupportedAttrs(block, map[string]bool{
		"on":       true,
		"for":      true,
		"foreach":  true,
		"precedes": true, "follows": true,
		"as":      true,
		"comment": true,
	}, "trigger")
}

func (p *parser) rejectUnsupportedTriggerEventAttrs(block *hclsyntax.Block) error {
	if err := p.rejectNestedBlocks(block, "trigger event"); err != nil {
		return err
	}
	// Every attribute the block accepts names an event, so one naming none is
	// refused rather than read as unset.
	allowed := make(map[string]bool)
	for _, keyword := range triggerdef.Keywords() {
		allowed[strings.ToLower(keyword)] = true
	}
	return p.rejectUnsupportedAttrs(block, allowed, "trigger event")
}

func (p *parser) rejectUnsupportedRoleAttrs(block *hclsyntax.Block) error {
	if err := p.rejectNestedBlocksExcept(block, "role", roleMembershipBlock); err != nil {
		return err
	}
	return p.rejectUnsupportedAttrs(block, map[string]bool{
		"login":       true,
		"password":    true,
		"superuser":   true,
		"create_db":   true,
		"create_role": true,
		"inherit":     true,
		"replication": true,
		"bypass_rls":  p.postgresTypeNames(), "conn_limit": p.postgresTypeNames(), "valid_until": p.postgresTypeNames(),
		"comment":   true,
		"group":     true,
		"member_of": true,
		"external":  true,
	}, "role")
}

func (p *parser) rejectUnsupportedPermissionAttrs(block *hclsyntax.Block) error {
	if err := p.rejectNestedBlocks(block, "permission"); err != nil {
		return err
	}
	return p.rejectUnsupportedAttrs(block, map[string]bool{
		"to":         true,
		"for":        true,
		"args":       true,
		"privileges": true,
		"columns":    true,
		"grantable":  true,
		"comment":    true,
	}, "permission")
}

func triggerTimingFromBlock(value string) string {
	switch value {
	case "before":
		return "BEFORE"
	case "after":
		return "AFTER"
	case "instead_of":
		return "INSTEAD OF"
	default:
		return ""
	}
}

// triggerEventFromAttrs reads every event a timing block sets, joined by
// " OR ", or "" when it sets none. Each attribute has to be a bool: a value
// that is not one is refused, because reading it as false would drop the
// event the author wrote.
//
// The attributes are the event keywords in lower case, read in the order
// triggerdef keeps them, which is the order PostgreSQL reports a trigger's
// events and the PostgreSQL reader builds its list in. So a block that sets
// `update` before `insert` compares with the database as written.
func (p *parser) triggerEventFromAttrs(block *hclsyntax.Block) (string, error) {
	var events []string
	for _, keyword := range triggerdef.Keywords() {
		set, err := p.optionalBool(block, strings.ToLower(keyword), "trigger event", false)
		if err != nil {
			return "", err
		}
		if set {
			events = append(events, keyword)
		}
	}
	return strings.Join(events, " OR "), nil
}

// relationRefName reads the object name out of a reference written from a
// position that can name any relation -- a `permission` target, a `trigger`'s
// `on`.
//
// A reference in HCL names a block, so the block TYPE is part of the spelling
// and a grant on a view is `for = view.<name>`: the renderer picks the word
// from what the document declares, and this reads back every word it can pick.
// Without that, Ptah could not read its own output for any database carrying a
// view, which is the failure TestRenderedPermissionRoundTrips exists to catch.
//
// The name is the only thing kept. Which relation kind it was is already in the
// document, in the block that declares it, and goschema keeps a grant's target
// in Grant.OnTable whatever kind of relation it is -- so this returns a name and
// not a kind on purpose.
func (p *parser) relationRefName(raw string) string {
	for _, kind := range []string{"table", "view", "materialized"} {
		if name := p.objectRefName(raw, kind); name != "" {
			return name
		}
	}
	return ""
}

func (p *parser) objectRefName(raw, kind string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if unquoted, err := strconv.Unquote(raw); err == nil {
		return unquoted
	}
	if name, ok := p.traversalObjectRefName(raw, kind); ok {
		return name
	}
	if strings.Contains(raw, ".") || strings.HasPrefix(raw, kind+"[") {
		return ""
	}
	return raw
}

// traversalObjectRefName reads a reference to a block of type kind,
// `<kind>.<name>` or `<kind>.<schema>.<name>`, as the name of the object it
// declares. The schema is the label of its block, and so is the name of a
// schema reference, and the object is in the schema the block names; see
// [SchemaNames].
func (p *parser) traversalObjectRefName(raw, kind string) (string, bool) {
	expr, diags := parseExpression(raw, "object-reference.hcl")
	if diags.HasErrors() {
		return "", false
	}
	traversal, diags := hcl.AbsTraversalForExpr(expr)
	if diags.HasErrors() || len(traversal) < 2 || len(traversal) > 3 {
		return "", false
	}
	root, ok := traversal[0].(hcl.TraverseRoot)
	if !ok || root.Name != kind {
		return "", false
	}
	parts := make([]string, 0, len(traversal)-1)
	for _, step := range traversal[1:] {
		part, ok := traversalPart(step)
		if !ok {
			return "", false
		}
		parts = append(parts, part)
	}
	if len(parts) == 1 {
		if kind == "schema" {
			parts[0] = p.schemaOf(parts[0])
		}
		return tableref.Canonical("", parts[0]), true
	}
	return tableref.Canonical(p.schemaOf(parts[0]), parts[1]), true
}

func traversalPart(step hcl.Traverser) (string, bool) {
	switch step := step.(type) {
	case hcl.TraverseAttr:
		return step.Name, true
	case hcl.TraverseIndex:
		if !step.Key.IsKnown() || step.Key.IsNull() || step.Key.Type() != cty.String {
			return "", false
		}
		return textOf(step.Key), true
	default:
		return "", false
	}
}

func (p *parser) roleAttribute(block *hclsyntax.Block, name string) (string, error) {
	attr := block.Body.Attributes[name]
	if attr == nil {
		return "", nil
	}
	return p.roleReference(attr, attr.Expr)
}

// A traversal names an object. Treating its source text as an account
// would grant privileges to a different principal.
func (p *parser) roleReference(attr *hclsyntax.Attribute, expr hclsyntax.Expression) (string, error) {
	if value, ok, _ := p.evaluatedText(expr); ok {
		if _, literal := expr.(*hclsyntax.TemplateExpr); literal || p.mustEvaluate(expr) {
			return value, nil
		}
	}
	traversal, diags := hcl.AbsTraversalForExpr(expr)
	if !diags.HasErrors() && len(traversal) == 1 && traversal.RootName() == "PUBLIC" {
		return "PUBLIC", nil
	}
	if !diags.HasErrors() && len(traversal) == 2 && p.matchesReference(traversal.RootName(), "role") {
		if name, ok := traversalPart(traversal[1]); ok && (traversal.RootName() != "user" || p.userLabels[name]) {
			return name, nil
		}
	}
	return "", p.attributeError(attr, "%s requires a string or role reference, got %s", attr.Name, p.rawExprNode(expr))
}

func rawIdentifierOrString(raw string) string {
	raw = strings.TrimSpace(raw)
	expr, diags := parseExpression(raw, "literal.hcl")
	if !diags.HasErrors() {
		value, valueDiags := expr.Value(nil)
		if !valueDiags.HasErrors() && value.IsKnown() && !value.IsNull() && value.Type() == cty.String {
			return textOf(value)
		}
	}
	return raw
}

func firstNonEmpty(first, second string) string {
	if first != "" {
		return first
	}
	return second
}

func bracketObjectRefName(raw, kind string) (string, bool) {
	prefix := kind + "["
	if !strings.HasPrefix(raw, prefix) || !strings.HasSuffix(raw, "]") {
		return "", false
	}
	name := strings.TrimSpace(raw[len(prefix) : len(raw)-1])
	unquoted, err := strconv.Unquote(name)
	if err != nil {
		return "", false
	}
	return unquoted, true
}

// parseSequence parses a top-level sequence block into a schemamodel.Sequence.
//
// The name and optional schema come from the block labels (one label = name,
// two labels = schema and name) or from a schema attribute. The integer bounds
// (start, increment, min_value, max_value, cache) are optional integer
// attributes; cycle and if_not_exists are optional booleans.
func (p *parser) parseSequence(block *hclsyntax.Block) error {
	schema, name, err := p.objectSchemaAndName(block, "sequence")
	if err != nil {
		return err
	}
	if err := p.rejectUnsupportedSequenceAttrs(block); err != nil {
		return err
	}
	start, err := p.optionalInt64(block, "start", "sequence")
	if err != nil {
		return err
	}
	increment, err := p.optionalInt64(block, "increment", "sequence")
	if err != nil {
		return err
	}
	minValue, err := p.optionalInt64(block, "min_value", "sequence")
	if err != nil {
		return err
	}
	maxValue, err := p.optionalInt64(block, "max_value", "sequence")
	if err != nil {
		return err
	}
	cache, err := p.optionalInt64(block, "cache", "sequence")
	if err != nil {
		return err
	}
	cycle, err := p.optionalBool(block, "cycle", "sequence", false)
	if err != nil {
		return err
	}
	ifNotExists, err := p.optionalBool(block, "if_not_exists", "sequence", false)
	if err != nil {
		return err
	}
	owner := block.Body.Attributes["owned_by"]
	if alt := block.Body.Attributes["owner"]; alt != nil {
		if owner != nil {
			return p.attributeError(alt, "sequence cannot combine owner and owned_by")
		}
		owner = alt
	}
	seq := schemamodel.Sequence{
		Name:        name,
		Schema:      schema,
		AsType:      p.optionalString(block.Body.Attributes["type"]),
		Start:       start,
		Increment:   increment,
		MinValue:    minValue,
		MaxValue:    maxValue,
		Cache:       cache,
		Cycle:       cycle,
		OwnedBy:     p.sequenceOwnedBy(owner),
		IfNotExists: ifNotExists,
		Comment:     p.optionalString(block.Body.Attributes["comment"]),
	}
	// Canonicalize before validating so recognized integer-type aliases (int8,
	// int4, ...) map to their canonical spelling, matching the Go-annotation
	// path and keeping the AS clause from churning against introspection.
	seq.Canonicalize()
	if !schemamodel.IsValidSequenceType(seq.AsType) {
		return p.blockError(block, "sequence %q type %q is invalid; expected smallint, integer, or bigint", name, seq.AsType)
	}
	p.db.Sequences = append(p.db.Sequences, seq)
	return nil
}

func (p *parser) rejectUnsupportedSequenceAttrs(block *hclsyntax.Block) error {
	if err := p.rejectNestedBlocks(block, "sequence"); err != nil {
		return err
	}
	return p.rejectUnsupportedAttrs(block, map[string]bool{
		"schema":        true,
		"type":          true,
		"start":         true,
		"increment":     true,
		"min_value":     true,
		"max_value":     true,
		"cache":         true,
		"cycle":         true,
		"owned_by":      true,
		"owner":         true,
		"if_not_exists": true,
		"comment":       true,
	}, "sequence")
}

// functionArgType reads a function argument's type, resolving a reference to a
// type the document declares before falling back to the raw source.
//
// optionalRawExpr is the fallback rather than exprString because an argument
// type is written as a bare keyword (`type = bigint`), which has no string value
// to evaluate, and it can also carry Atlas's sql() escape hatch -- issue #1106.
func (p *parser) functionArgType(attr *hclsyntax.Attribute) string {
	if attr != nil {
		if name, ok := p.typeReferenceName(attr.Expr); ok {
			return name
		}
	}
	return p.optionalRawExpr(attr)
}

func (p *parser) objectSchemaAndName(block *hclsyntax.Block, blockType string) (schema, name string, err error) {
	schemaAttr := p.optionalRefName(block.Body.Attributes["schema"])
	switch len(block.Labels) {
	case 1:
		return schemaAttr, block.Labels[0], nil
	case 2:
		schema := p.schemaOf(block.Labels[0])
		if schemaAttr != "" && schemaAttr != schema {
			return "", "", p.blockError(
				block,
				"%s %q schema label conflicts with schema attribute %q",
				blockType,
				block.Labels[1],
				schemaAttr,
			)
		}
		return schema, block.Labels[1], nil
	default:
		return "", "", p.blockError(block, "%s block requires one or two name labels", blockType)
	}
}

// optionalInt64 reads an optional integer attribute, returning nil when absent.
// A non-integer value (including a fractional number) is an error.
func (p *parser) optionalInt64(block *hclsyntax.Block, name, label string) (*int64, error) {
	attr := block.Body.Attributes[name]
	if attr == nil {
		return nil, nil
	}
	value, diags := attr.Expr.Value(p.ctx)
	if diags.HasErrors() || value.Type() != cty.Number {
		return nil, p.blockError(block, "%s attribute %q must be an integer", label, name)
	}
	// Int64 reports big.Exact only when the value is a whole number that fits in
	// an int64; a fractional or out-of-range value would otherwise be silently
	// truncated or clamped, diverging from the Go-annotation path's ParseInt.
	f := value.AsBigFloat()
	result, accuracy := f.Int64()
	if !f.IsInt() || accuracy != big.Exact {
		return nil, p.blockError(block, "%s attribute %q must be an integer within the int64 range", label, name)
	}
	return &result, nil
}

// TableSetting is a table setting a document declares in a block of its own,
// such as `hypertable`, waiting for the table it names. Schema is the schema
// the block named, empty when it named none. Block is the block's type and
// Position its place in the source, for a refusal. Dialect is the dialect
// whose identifier rules match the block's labels with a table, as its owner
// stated it (hclext.Declaration.TableSettingDialect).
type TableSetting struct {
	Schema, Table string
	Value         schemaext.Value
	Block         string
	Position      string
	Dialect       string
}

// AttachTableSettings gives each table of db the settings a block named it
// with. It is what [ParseWithOptions] does at the end of one document, and
// what a caller that assembles one schema from several documents does once all
// of them are read: a block and its table may sit in different files of one
// schema directory.
//
// A block that names a schema matches the table in that schema. A block that
// names none matches the one table with that name in any schema, and is
// refused when several schemas declare one, because the block does not say
// which it partitions. A block naming a table the schema does not declare is
// refused rather than dropped: the setting belongs to a table, and a schema
// that partitions a table it never describes asks for something no plan can
// carry. A second block for one table is refused the same way. Names compare
// under the identifier rules of the setting's dialect, the engine its owner
// says the setting exists on, such as PostgreSQL for a hypertable. db is
// changed in place; on error it may hold some settings.
func AttachTableSettings(db *schemamodel.Database, settings []TableSetting) error {
	for _, setting := range settings {
		builder := objectidentity.NewBuilder(identifier.ForDialect(setting.Dialect))
		named := qualifyHypertableName(setting.Schema, setting.Table)
		matches := tableMatches(builder, db.Tables, setting.Schema, setting.Table)
		switch {
		case len(matches) == 0:
			return settingError(setting, "%s %q names a table this schema does not declare", setting.Block, named)
		case len(matches) > 1:
			return settingError(setting, "%s %q names a table that schemas %s each declare; name the schema it belongs to",
				setting.Block, named, strings.Join(matchSchemas(db.Tables, matches), " and "))
		}
		index := matches[0]
		facets, err := db.Tables[index].Facets.With(setting.Value)
		if errors.Is(err, schemaext.ErrDuplicate) {
			return settingError(setting, "table %q declares two %s blocks", named, setting.Block)
		}
		if err != nil {
			return settingError(setting, "%s %q: %v", setting.Block, named, err)
		}
		db.Tables[index].Facets = facets
	}
	return nil
}

// tableMatches returns the positions of the tables a setting names: the table
// in the named schema, or every table with the name when no schema is named.
func tableMatches(builder objectidentity.Builder, tables []schemamodel.Table, schema, table string) []int {
	name := builder.TableParts("", table).Name.Normalized
	key := builder.TableParts(schema, table).Key()
	var matches []int
	for i, declared := range tables {
		ref := builder.TableParts(declared.Schema, declared.Name)
		if (strings.TrimSpace(schema) == "" && ref.Name.Normalized == name) || (strings.TrimSpace(schema) != "" && ref.Key() == key) {
			matches = append(matches, i)
		}
	}
	return matches
}

// matchSchemas names the schemas of the matched tables, for a refusal.
func matchSchemas(tables []schemamodel.Table, matches []int) []string {
	schemas := make([]string, 0, len(matches))
	for _, index := range matches {
		schemas = append(schemas, strconv.Quote(cmp.Or(tables[index].Schema, "(default)")))
	}
	return schemas
}

func settingError(setting TableSetting, format string, args ...any) error {
	return fmt.Errorf("parse HCL schema at %s: %w", setting.Position, fmt.Errorf(format, args...))
}

// qualifyHypertableName folds the schema back into the table name for a
// refusal, which is how a reader of the document names the table.
func qualifyHypertableName(schema, table string) string {
	if strings.TrimSpace(schema) == "" {
		return table
	}
	return schema + "." + table
}

// sequenceOwnedBy reads `owned_by` in either spelling a schema author reaches
// for: the string `"rooms.id"`, and the reference `table.rooms.column.id` that
// every other column-naming attribute in this format takes.
//
// The reference form went through optionalString, which stringifies a traversal
// whole. The renderer then split `table.rooms.column.id` on its dots and emitted
// `OWNED BY "table"."rooms"."column"."id"` -- a four-part name PostgreSQL
// refuses as an improper qualified name. That is accept-and-corrupt on the axis
// this parser refuses everywhere else (stokaro/ptah#3121).
//
// [parser.tableColumnFromExpr] is the same reader `index.on` and a foreign key's
// `ref_columns` use, so the spelling this attribute accepts cannot drift from
// theirs. An expression naming no column falls through to the string form, which
// keeps `"rooms.id"` and every other literal reading exactly as it did.
func (p *parser) sequenceOwnedBy(attr *hclsyntax.Attribute) string {
	if attr == nil {
		return ""
	}
	if table, column := p.tableColumnFromExpr(attr.Expr); table != "" && column != "" {
		return table + "." + column
	}
	return p.optionalString(attr)
}

// resolveTriggerExecuteFunctions rewrites each trigger's ExecuteFunction to the
// qualified name of the function this document declares.
//
// An `execute { function = function.f }` reference carries the function's label
// and nothing else, while the function block carries its own `schema`. Emitted
// unqualified, the statement is resolved by the server through search_path,
// which does not hold a schema the document just created: `CREATE TRIGGER ...
// EXECUTE FUNCTION "f"()` answers `function f() does not exist` for every
// function outside the connection's default schema (stokaro/ptah#3113).
//
// A reference naming no declared function is left as written. The document may
// name a function that already exists on the server, which is the arrangement
// this block exists for, and a reference Ptah cannot resolve is not evidence
// that the author was wrong.
//
// An ambiguous bare name -- the same label declared in two schemas -- is also
// left as written, because picking one would bind the trigger to a function the
// author did not name.
func (p *parser) resolveTriggerExecuteFunctions() {
	qualifiedByBareName := make(map[string][]string, len(p.db.Functions))
	for _, function := range p.db.Functions {
		bare := bareObjectName(function.Name)
		qualifiedByBareName[bare] = append(qualifiedByBareName[bare], function.Name)
	}
	for i, trigger := range p.db.Triggers {
		declared := strings.TrimSpace(trigger.ExecuteFunction)
		if declared == "" || strings.Contains(declared, ".") {
			continue
		}
		candidates := qualifiedByBareName[declared]
		if len(candidates) != 1 {
			continue
		}
		p.db.Triggers[i].ExecuteFunction = candidates[0]
	}
	// The routine a `permission` or `revoke` block names carries the block's
	// label, not its schema, for the same reason; resolved the same way, and
	// only where the label names routines in one schema.
	for _, grants := range [][]schemamodel.Grant{p.db.Grants, p.db.RevokedGrants} {
		for i := range grants {
			declared := strings.TrimSpace(grants[i].OnRoutine)
			if declared == "" || strings.Contains(declared, ".") {
				continue
			}
			if candidates := slices.Compact(slices.Sorted(slices.Values(qualifiedByBareName[declared]))); len(candidates) == 1 {
				grants[i].OnRoutine = candidates[0]
			}
		}
	}
}

// bareObjectName drops a schema qualifier from an object's name.
func bareObjectName(name string) string {
	if _, bare, qualified := strings.Cut(strings.TrimSpace(name), "."); qualified {
		return bare
	}
	return strings.TrimSpace(name)
}
