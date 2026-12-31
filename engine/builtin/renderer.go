// Package builtin assembles the database implementations bundled with Ptah.
//
// This package serves as the main entry point for converting AST nodes to SQL statements
// across different database dialects. It implements a factory pattern to create appropriate
// dialect renderers and provides a unified interface for SQL generation.
//
// The package renders for every dialect SupportedDialects names: PostgreSQL,
// MySQL, MariaDB, ClickHouse, SQLite, SQL Server, CockroachDB, YugabyteDB and
// Oracle, plus the alias spellings each of those accepts. CockroachDB and
// YugabyteDB are rendered by the PostgreSQL renderer constructed for that
// dialect, so their capability presets decide what each one emits. Unsupported dialects are reported as errors instead of falling
// back to a generic renderer. Each dialect renderer dispatches on the node's
// concrete type and refuses one it does not recognize, and
// ptah.run/internal/astrouteguard holds every renderer to a decision about
// every node kind.
//
// Example usage:
//
//	r, err := NewRenderer("postgresql")
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	sql, err := r.Render(astNode)
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	fmt.Println(sql)
//
// The renderer automatically handles dialect-specific SQL generation, including:
//   - Data type mappings
//   - Constraint syntax differences
//   - Enum handling (PostgreSQL vs MySQL inline enums)
//   - Index creation syntax
//   - Table options and engine specifications
package builtin

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemavalidation"
	"ptah.run/dialect/mysql/mysqlrender"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/engine/builtin/internal/dialects/clickhouse"
	"ptah.run/engine/builtin/internal/dialects/mariadb"
	"ptah.run/engine/builtin/internal/dialects/mssql"
	"ptah.run/engine/builtin/internal/dialects/mysql"
	"ptah.run/engine/builtin/internal/dialects/mysqllike"
	"ptah.run/engine/builtin/internal/dialects/oracle"
	"ptah.run/engine/builtin/internal/dialects/postgres"
	"ptah.run/engine/builtin/internal/dialects/sqlite"
	"ptah.run/internal/accessscope"
	"ptah.run/internal/builtinlowering"
	"ptah.run/internal/clickhouserbac"
	"ptah.run/internal/constraintkind"
	"ptah.run/internal/foreignkeyscope"
	"ptah.run/internal/modelast"
	"ptah.run/internal/mysqlindex"
	"ptah.run/internal/mysqlroutine"
	"ptah.run/internal/nullsdistinct"
	"ptah.run/internal/objectowner"
	"ptah.run/internal/pgreservedrole"
	"ptah.run/internal/pgsystemschema"
	"ptah.run/internal/referencedkey"
	"ptah.run/internal/referentialaction"
	"ptah.run/internal/renderdiag"
	"ptah.run/internal/rolepassword"
	"ptah.run/internal/routineargs"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/tablelookup"
	"ptah.run/internal/tableref"
	"ptah.run/internal/temporalkeys"
)

// SupportedDialects returns a list of all supported database dialects.
//
// The list holds the canonical dialect names declared in [platform] together
// with common alias spellings for them, so one target can appear under more
// than one name. Every entry folds onto a canonical name through
// [platform.NormalizeDialect], which also accepts aliases this list does not
// repeat: normalize a caller-supplied dialect rather than comparing it
// against these entries literally. Each call returns a fresh slice the caller
// may keep or mutate.
func SupportedDialects() []string {
	// docs/feature-inventory.json derives its dialect rows from this list
	// folded through platform.NormalizeDialect, so editing it is a
	// documented-surface change.
	return []string{"postgresql", "postgres", "mysql", "mariadb", "clickhouse", "sqlite", "sqlite3", "sqlserver", "mssql", "cockroachdb", "yugabytedb", "oracle"}
}

// NewRenderer creates a new renderer for the specified database dialect.
//
// The dialect parameter should be one of the supported dialects returned by
// SupportedDialects(). The function performs case-insensitive matching and
// handles common dialect aliases (e.g., "postgres" for "postgresql").
//
// An unsupported dialect returns a [ptaherr.RenderError] satisfying
// errors.Is(err, [ptaherr.ErrUnsupportedDialect]), so embedders can branch on
// the sentinel without matching message text.
func NewRenderer(dialect string) (renderer.RenderVisitor, error) {
	return NewRendererWithCapabilities(dialect, capability.ForDialect(dialect))
}

// NewRendererWithCapabilities creates a renderer for a concrete server
// capability set. Use this on live database paths where capabilities were
// resolved from DBInfo.Version; NewRenderer remains the offline default.
//
// A capability set that fails caps.Validate is refused with a
// [ptaherr.CapabilityError] wrapping the validation error; an unsupported
// dialect is refused the way NewRenderer describes. caps is read-only, so the
// renderer keeps it as it is. An empty set is kept too, unlike in
// [RenderSQLWithCapabilities] and the other functions that render or validate
// in one call: the renderer refuses every construct that needs a capability.
func NewRendererWithCapabilities(dialect string, caps capability.Capabilities) (renderer.RenderVisitor, error) {
	if err := caps.Validate(); err != nil {
		return nil, &ptaherr.CapabilityError{
			Dialect: dialect,
			Feature: "capability set",
			Err:     err,
			Message: fmt.Sprintf("invalid capabilities for %s: %s", platform.NormalizeDialect(dialect), err),
		}
	}
	normalizedDialect := platform.NormalizeDialect(dialect)
	var raw renderer.RenderVisitor

	switch normalizedDialect {
	case platform.Postgres, platform.CockroachDB, platform.YugabyteDB:
		owners, err := postgresOwners(normalizedDialect)
		if err != nil {
			return nil, err
		}
		raw = postgres.NewWithCapabilities(caps, normalizedDialect).WithOwners(owners)
	case platform.MySQL:
		raw = mysql.NewWithCapabilities(caps)
	case platform.MariaDB:
		raw = mariadb.NewWithCapabilities(caps)
	case platform.ClickHouse:
		raw = clickhouse.NewWithCapabilities(caps)
	case platform.SQLite:
		raw = sqlite.NewWithCapabilities(caps)
	case platform.SQLServer:
		raw = mssql.NewWithCapabilities(caps)
	case platform.Oracle:
		raw = oracle.NewWithCapabilities(caps)
	default:
		return nil, &ptaherr.RenderError{
			Dialect: dialect,
			Err:     ptaherr.ErrUnsupportedDialect,
			Message: fmt.Sprintf("unsupported database dialect: %s", dialect),
		}
	}
	return &validatingRenderer{
		inner:        raw,
		dialect:      dialect,
		capabilities: caps,
	}, nil
}

// validatingRenderer prepares a node before the dialect renderer sees it.
//
// The inner renderer is a NAMED field rather than an embedded one. Embedding
// would promote every method the interface declares, so the moment the
// interface gains one this wrapper would satisfy it without a line of code and
// the preparation below would stop running -- with no compile error, at exit 0,
// and with the AST-level refusals this type owns silently gone.
type validatingRenderer struct {
	omissions    *renderdiag.Sink
	inner        renderer.RenderVisitor
	dialect      string
	capabilities capability.Capabilities
}

// Dialect, Reset, Output, GetDialect and GetOutput reach the inner renderer
// unchanged. They are written out because the field is named; that is the price
// of the paragraph above, and it is one the compiler collects rather than one a
// reader has to remember.
func (r *validatingRenderer) Dialect() string    { return r.inner.Dialect() }
func (r *validatingRenderer) Reset()             { r.inner.Reset() }
func (r *validatingRenderer) Output() string     { return r.inner.Output() }
func (r *validatingRenderer) GetDialect() string { return r.inner.GetDialect() }
func (r *validatingRenderer) GetOutput() string  { return r.inner.GetOutput() }

// VisitNode prepares node and hands the prepared one to the dialect renderer.
//
// Preparation is where every AST-level refusal in the product lives: a column
// with no name, a foreign key whose column lists disagree in arity, a
// referential action the target has no spelling for, an INCLUDE list on a
// target without covering indexes. Two preparations rewrite rather than refuse
// -- a MySQL table carrying a foreign key gains ENGINE=InnoDB, and SQL Server
// RESTRICT becomes NO ACTION -- and neither has a second implementation below
// this wrapper.
//
// A failure clears the buffer, so an error never returns a partial statement
// and the renderer is reusable afterwards.
//
// Every entry point prepares through [prepareNode] and nothing else: Render
// is this method followed by Output, and RenderSQL prepares its whole node
// list through the same function before it visits. A refusal written into the
// preparation therefore reaches every caller, and a node kind cannot be
// prepared for one entry point and passed through unchecked by another.
func (r *validatingRenderer) VisitNode(node ast.Node) error {
	prepared, err := prepareNode(r.dialect, r.capabilities, node)
	if err != nil {
		r.Reset()
		return nodeRefusal(r.dialect, node, err)
	}
	if err := r.recordOwnedOmissions(node); err != nil {
		r.Reset()
		return nodeRefusal(r.dialect, node, err)
	}
	if list, ok := prepared.(*ast.StatementList); ok {
		return nodeRefusal(r.dialect, node, r.renderPreparedList(list))
	}
	if err := r.inner.VisitNode(prepared); err != nil {
		r.Reset()
		return nodeRefusal(r.dialect, node, err)
	}
	return nil
}

// renderPreparedList emits an already-prepared list, statement by statement.
//
// The whole list is prepared before any of it renders, which is what makes a
// list whose last statement is unrenderable produce nothing rather than a
// prefix. Each statement then goes straight to the inner renderer: preparing it
// again here would run every preparation twice and make idempotence a silent
// requirement.
func (r *validatingRenderer) renderPreparedList(list *ast.StatementList) error {
	for _, statement := range list.Statements {
		if err := r.inner.VisitNode(statement); err != nil {
			r.Reset()
			return err
		}
	}
	return nil
}

// Render clears the buffer, visits node and returns what the visit wrote. It
// is VisitNode and Output and nothing else, so the two entry points cannot
// answer one node two ways.
func (r *validatingRenderer) Render(node ast.Node) (string, error) {
	r.Reset()
	if err := r.VisitNode(node); err != nil {
		return "", err
	}
	return r.Output(), nil
}

// RenderSQL is a convenience function that creates a renderer and renders an AST node in one call.
//
// This function is useful for one-off SQL generation where you don't need to reuse the renderer.
// For multiple operations, it's more efficient to create a renderer once and reuse it.
func RenderSQL(dialect string, nodes ...ast.Node) (string, error) {
	return RenderSQLWithCapabilities(dialect, capability.ForDialect(dialect), nodes...)
}

// RenderSQLWithCapabilities renders SQL for a concrete server capability set.
//
// Every node is validated and prepared before anything renders, so a construct
// that a set stating any capability does not carry is refused rather than
// emitted or quietly downgraded. An empty set states no facts about the server,
// and the dialect's default preset ([capability.ForDialect]) is used in its
// place. The input nodes are never mutated. On any failure the result is an
// empty string and the error — never a partial script.
//
// The errors are typed, and the sentinel is the part to branch on. A refused
// feature satisfies errors.Is(err, [ptaherr.ErrUnsupportedFeature]); an
// unsupported dialect satisfies errors.Is with
// [ptaherr.ErrUnsupportedDialect], and a malformed node with
// [ptaherr.ErrInvalidSchemaDiff], as does a part of a statement, such as a
// column, a constraint or an alter operation, passed without the statement
// that carries it. A [renderer.BatchRefusalError] preserves
// declaration diagnostics and unwraps to the typed cause. A [ptaherr.RenderError]
// identifies the caller's input node. Local declaration errors retain their
// messages and satisfy the schema sentinel on visitor and batch entry points;
// branch on the sentinel rather than the message text.
func RenderSQLWithCapabilities(dialect string, caps capability.Capabilities, nodes ...ast.Node) (string, error) {
	runtime, err := bundled()
	if err != nil {
		return "", err
	}
	result, err := runtime.Render(context.Background(), renderer.Request{
		Target: renderTarget(dialect), Capabilities: caps, Nodes: nodes,
	})
	if err != nil {
		return "", err
	}
	return result.SQL()
}

// renderNodes preserves each input node's output boundary in a single batch.
// Preparation keeps the outer node count and order; nested statements remain
// within their parent's fragment and imply no transaction boundary.
func renderNodes(ctx context.Context, r renderer.RenderVisitor, nodes ...ast.Node) (renderer.Result, error) {
	r.Reset()
	if err := ctx.Err(); err != nil {
		return renderer.Result{}, err
	}
	if validating, ok := r.(*validatingRenderer); ok {
		prepared, err := prepareNodes(validating.dialect, validating.capabilities, nodes)
		if err != nil {
			return renderer.Result{}, err
		}
		for i, node := range nodes {
			if err := validating.recordOwnedOmissions(node); err != nil {
				return renderer.Result{}, &renderFailure{input: i, cause: nodeRefusal(validating.dialect, node, err)}
			}
		}
		nodes = prepared
	}
	ends := make([]int, 0, len(nodes))
	for position, node := range nodes {
		if err := ctx.Err(); err != nil {
			r.Reset()
			return renderer.Result{}, err
		}
		if err := node.Accept(r); err != nil {
			r.Reset()
			if _, ok := errors.AsType[*ptaherr.RenderError](err); ok {
				return renderer.Result{}, &renderFailure{input: position, cause: err}
			}
			return renderer.Result{}, &renderFailure{input: position, cause: &ptaherr.RenderError{
				Dialect: r.GetDialect(), Node: node, Err: err, Message: err.Error(),
			}}
		}
		ends = append(ends, len(r.Output()))
	}
	if err := ctx.Err(); err != nil {
		r.Reset()
		return renderer.Result{}, err
	}
	output := r.Output()
	result := renderer.Result{Complete: true, Fragments: renderer.SQLFragments(make([]string, 0, len(nodes)))}
	start := 0
	for _, end := range ends {
		if end < start || end > len(output) {
			r.Reset()
			return renderer.Result{}, fmt.Errorf("%w: renderer replaced accumulated output", renderer.ErrInvalidResult)
		}
		result.Fragments = append(result.Fragments, renderer.Fragment{SQL: output[start:end]})
		start = end
	}
	return result, nil
}

func prepareNodes(
	dialect string,
	caps capability.Capabilities,
	nodes []ast.Node,
) ([]ast.Node, error) {
	prepared := make([]ast.Node, len(nodes))
	for i, node := range nodes {
		cloned, err := prepareNode(dialect, caps, node)
		if err != nil {
			return nil, &renderFailure{input: i, cause: nodeRefusal(dialect, node, err)}
		}
		prepared[i] = cloned
	}
	return prepared, nil
}

// prepareNode applies the preparation node's kind asks for, and returns the
// node unchanged for a kind that asks for none. It is the one preparation the
// renderer has; see [validatingRenderer.VisitNode].
//
// An absent node is refused here, for every target alike, whether it is a nil
// interface or a nil pointer of a node type, and before the switch below: an
// arm reads its node's fields, and so does the dialect handler the node's
// type selects, so neither may be handed a nil pointer.
func prepareNode(
	dialect string,
	caps capability.Capabilities,
	node ast.Node,
) (ast.Node, error) {
	if node == nil {
		return nil, nilNodeError(dialect, "AST node")
	}
	if isNilInterface(node) {
		return nil, nilNodeError(dialect, fmt.Sprintf("%T", node))
	}
	switch typed := node.(type) {
	case *ast.ExtensionStatement:
		return prepareExtensionStatement(dialect, caps, typed)
	case *ast.ExtensionAlterOperation:
		return prepareExtensionAlter(dialect, caps, nil, typed)
	case *ast.StatementList:
		return prepareStatementListNode(dialect, caps, typed)
	case *ast.CreateTableNode:
		return prepareCreateTableNode(dialect, caps, typed)
	case *ast.AlterTableNode:
		return prepareAlterTableNode(dialect, caps, typed)
	case *ast.ConstraintNode:
		return prepareConstraintNode(dialect, caps, typed)
	case *ast.ColumnNode:
		return prepareColumnNode(dialect, caps, "", typed)
	case *ast.IndexNode:
		return prepareIndexNode(dialect, caps, typed)
	case *ast.CreateViewNode:
		return prepareCreateViewNode(dialect, typed)
	case *ast.CreateTriggerNode:
		if typed.IfNotExists {
			return nil, fmt.Errorf("%w: %s: trigger %s asks for IF NOT EXISTS, which a plan does not write", ptaherr.ErrUnsupportedFeature, dialect, typed.Name)
		}
		return prepareStandaloneFragment(dialect, caps, node)
	case *ast.CreateMaterializedViewNode:
		return prepareCreateMaterializedViewNode(dialect, typed)
	case *ast.CreateRoleNode:
		return prepareCreateRoleNode(dialect, caps, typed)
	case *ast.DropRoleNode, *ast.GrantPrivilegeNode, *ast.RevokePrivilegeNode, *ast.DenyPrivilegeNode:
		return node, refuseAccessNode(dialect, caps, node)
	default:
		return prepareStandaloneFragment(dialect, caps, node)
	}
}

// prepareStandaloneFragment answers a fragment that arrived without the
// statement that carries it: an alter operation without its ALTER TABLE, a
// type definition without its CREATE TYPE, a type operation without its ALTER
// TYPE. Any other node is returned unchanged.
//
// Every dialect renderer refuses such a fragment by saying that the statement
// carrying it renders it. That is true only where the statement would: a
// changefeed on PostgreSQL is refused inside an ALTER TABLE as well, for a
// capability the target lacks, and an enum value on YDB inside an ALTER TYPE,
// which YDB does not have. Answering that the fragment needs its parent
// sends the caller to a wrapper that cannot help. So the fragment is first
// rendered inside its statement, naming nothing, by a renderer built for the
// same target and then discarded. That statement goes through the whole path a
// real one takes -- this package's preparation, then the dialect's own
// handler -- so the refusal it returns carries the sentinel and the reason the
// real one would. Only a fragment that renders there continues to the
// dialect, which then says it needs its parent.
//
// The check is here, once, rather than in each dialect's needs-parent arm: the
// capability checks a dialect relies on live in this package, and a check in
// the dialect could not see them.
func prepareStandaloneFragment(
	dialect string,
	caps capability.Capabilities,
	node ast.Node,
) (ast.Node, error) {
	carrier, ok := fragmentCarrier(node)
	if !ok {
		return node, nil
	}
	probe, err := NewRendererWithCapabilities(dialect, caps)
	if err != nil {
		return nil, err
	}
	if err := probe.VisitNode(carrier); err != nil {
		return nil, err
	}
	return node, nil
}

// fragmentCarrier is the statement that carries fragment, naming no object,
// and false for a node that is a statement of its own.
//
// The three cases are the three marker interfaces core/ast declares for a
// statement's parts. A fourth kind of fragment needs a case here; the
// entry-point test in this package fails for one a renderer refuses as a part
// of a statement while this switch does not know it.
func fragmentCarrier(fragment ast.Node) (ast.Node, bool) {
	switch typed := fragment.(type) {
	case ast.AlterOperation:
		return &ast.AlterTableNode{Operations: []ast.AlterOperation{typed}}, true
	case ast.TypeDefinition:
		return &ast.CreateTypeNode{TypeDef: typed}, true
	case ast.TypeOperation:
		return &ast.AlterTypeNode{Operations: []ast.TypeOperation{typed}}, true
	default:
		return nil, false
	}
}

// refuseAccessNode refuses a group, or a grant or revoke on the database
// itself or on a scheme object such as a topic, on a target without the
// key that holds it, and returns nil for every other role or grant node. The
// declaration gate refuses the same in a schema; this is the half that sees a
// node built by hand.
func refuseAccessNode(dialect string, caps capability.Capabilities, node ast.Node) error {
	var (
		key     capability.Capability
		subject string
	)
	switch typed := node.(type) {
	case *ast.GrantPrivilegeNode, *ast.RevokePrivilegeNode, *ast.DenyPrivilegeNode:
		target := privilegeTargetOf(typed)
		objectKey, owned := accessscope.ObjectCapability(target.objectType)
		switch {
		case owned:
			key, subject = objectKey, target.verb+" on "+strings.ToLower(strings.TrimSpace(target.objectType))+" "+
				target.objectName+target.grantee
		case strings.EqualFold(strings.TrimSpace(target.objectType), "DATABASE"):
			key, subject = capability.DatabaseGrants, target.verb+" on the database"+target.grantee
		default:
			return nil
		}
	case *ast.CreateRoleNode:
		if !typed.Group {
			return nil
		}
		key, subject = capability.GroupPrincipals, "CREATE GROUP "+typed.Name
	case *ast.DropRoleNode:
		if !typed.Group {
			return nil
		}
		key, subject = capability.GroupPrincipals, "DROP GROUP "+typed.Name
	default:
		return nil
	}
	if caps.Has(key) {
		return nil
	}
	normalized := platform.NormalizeDialect(dialect)
	return &ptaherr.CapabilityError{
		Dialect: normalized,
		Feature: string(key),
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf("%s, which requires target capability %s, unavailable on this %s target",
			subject, key, normalized),
	}
}

// privilegeTarget is the object a GRANT or REVOKE node names, with the verb
// and the grantee a refusal names it with.
type privilegeTarget struct {
	objectType, objectName, verb, grantee string
}

// privilegeTargetOf is the target of node, a GRANT, a REVOKE or a DENY.
func privilegeTargetOf(node ast.Node) privilegeTarget {
	if revoke, ok := node.(*ast.RevokePrivilegeNode); ok {
		return privilegeTarget{revoke.ObjectType, revoke.ObjectName, "REVOKE", " from " + revoke.Role}
	}
	if deny, ok := node.(*ast.DenyPrivilegeNode); ok {
		return privilegeTarget{deny.ObjectType, deny.ObjectName, "DENY", " to " + deny.Role}
	}
	grant, _ := node.(*ast.GrantPrivilegeNode)
	return privilegeTarget{grant.ObjectType, grant.ObjectName, "GRANT", " to " + grant.Role}
}

// prepareCreateRoleNode refuses a role the target cannot create, then the
// facets no owner of the target renders.
func prepareCreateRoleNode(dialect string, caps capability.Capabilities, node *ast.CreateRoleNode) (ast.Node, error) {
	if node == nil {
		return nil, nilNodeError(dialect, "create role")
	}
	if err := refuseAccessNode(dialect, caps, node); err != nil {
		return node, err
	}
	if node.Facets.IsZero() {
		return node, nil
	}
	facets, err := prepareRoleFacets(dialect, node.Facets)
	if err != nil {
		return nil, err
	}
	cloned := *node
	cloned.Facets = facets
	return &cloned, nil
}

func prepareCreateViewNode(dialect string, node *ast.CreateViewNode) (*ast.CreateViewNode, error) {
	if node == nil {
		return nil, &ptaherr.RenderError{
			Dialect: dialect,
			Err:     ptaherr.ErrInvalidSchemaDiff,
			Message: "view node is nil",
		}
	}
	facets, err := prepareViewFacets(dialect, node.Facets)
	if err != nil {
		return nil, err
	}
	cloned := *node
	cloned.Facets = facets
	return &cloned, nil
}

func prepareCreateMaterializedViewNode(
	dialect string,
	node *ast.CreateMaterializedViewNode,
) (*ast.CreateMaterializedViewNode, error) {
	if node == nil {
		return nil, &ptaherr.RenderError{
			Dialect: dialect,
			Err:     ptaherr.ErrInvalidSchemaDiff,
			Message: "materialized view node is nil",
		}
	}
	if node.IfNotExists {
		return nil, fmt.Errorf("%w: %s: materialized view %s asks for IF NOT EXISTS, which a plan does not write", ptaherr.ErrUnsupportedFeature, dialect, node.Name)
	}
	facets, err := prepareMaterializedViewFacets(dialect, node.Facets)
	if err != nil {
		return nil, err
	}
	cloned := *node
	cloned.Facets = facets
	return &cloned, nil
}

func prepareIndexNode(dialect string, caps capability.Capabilities, node *ast.IndexNode) (*ast.IndexNode, error) {
	if node == nil {
		return nil, &ptaherr.RenderError{
			Dialect: dialect,
			Err:     ptaherr.ErrInvalidSchemaDiff,
			Message: "index node is nil",
		}
	}
	if node.Only {
		return nil, fmt.Errorf("%w: %s: index %s asks for ON ONLY, which a plan does not write", ptaherr.ErrUnsupportedFeature, dialect, node.Name)
	}
	if err := validateIndexBlockSize(dialect, node.Name, indexBlockSize(node.Facets)); err != nil {
		return nil, err
	}
	facets, err := prepareIndexFacets(dialect, node.Facets)
	if err != nil {
		return nil, err
	}
	if err := validateIndexInclude(dialect, caps, node.Name, node.Type, node.IncludeColumns); err != nil {
		return nil, err
	}
	if err := validateIndexKeyParts(dialect, node); err != nil {
		return nil, err
	}
	if node.Unique {
		if err := refuseUniqueIndexMethod(dialect, node.Name, node.Type); err != nil {
			return nil, err
		}
	}
	if err := nullsdistinct.Validate(dialect, caps, node.NullsDistinct); err != nil {
		return nil, err
	}
	if err := refuseInvisibleIndexNode(dialect, caps, node); err != nil {
		return nil, err
	}
	cloned := *node
	cloned.Facets = facets
	return &cloned, nil
}

func prepareStatementListNode(
	dialect string,
	caps capability.Capabilities,
	list *ast.StatementList,
) (*ast.StatementList, error) {
	if list == nil {
		return nil, nilNodeError(dialect, "statement list")
	}
	prepared, err := prepareNodes(dialect, caps, list.Statements)
	if err != nil {
		return nil, err
	}
	return &ast.StatementList{Statements: prepared}, nil
}

func prepareCreateTableNode(
	dialect string,
	caps capability.Capabilities,
	node *ast.CreateTableNode,
) (*ast.CreateTableNode, error) {
	if node == nil {
		return nil, nilNodeError(dialect, "create-table node")
	}
	cloned := *node
	cloned.Columns = slices.Clone(node.Columns)
	cloned.Constraints = slices.Clone(node.Constraints)
	cloned.Options = maps.Clone(node.Options)
	owned, err := prepareOwnedConstraints(dialect, caps, node.OwnedConstraints)
	if err != nil {
		return nil, err
	}
	cloned.OwnedConstraints = owned

	for i, column := range cloned.Columns {
		prepared, err := prepareColumnNode(dialect, caps, node.Name, column)
		if err != nil {
			return nil, err
		}
		cloned.Columns[i] = prepared
	}
	for i, constraint := range cloned.Constraints {
		prepared, err := prepareConstraintNode(dialect, caps, constraint)
		if err != nil {
			return nil, err
		}
		cloned.Constraints[i] = prepared
	}
	// An index the statement carries is held to what a standalone one is: a
	// target that writes a new table's indexes inside CREATE TABLE would
	// otherwise skip every index refusal for exactly those indexes.
	cloned.Indexes = slices.Clone(node.Indexes)
	for i, index := range cloned.Indexes {
		prepared, err := prepareIndexNode(dialect, caps, index)
		if err != nil {
			return nil, err
		}
		cloned.Indexes[i] = prepared
	}
	prepareTableElements(node, &cloned)
	if err := validateNamedFeatures(dialect, caps, node.OwnedObjects); err != nil {
		return nil, err
	}
	facets, err := prepareTableFacets(dialect, node.Facets)
	if err != nil {
		return nil, err
	}
	cloned.Facets = facets
	if err := validateCreateTableForeignKeyColumns(dialect, &cloned); err != nil {
		return nil, err
	}
	if err := ensureASTForeignKeyTableEngine(dialect, &cloned); err != nil {
		return nil, err
	}
	if err := requirePrimaryKey(dialect, caps, &cloned); err != nil {
		return nil, err
	}
	return &cloned, nil
}

// requirePrimaryKey refuses a keyless table on a target that refuses one
// itself. Without it the render succeeds and the server answers at apply time,
// after the statements before this one have already run: YDB says `Primary
// key is required for ydb tables.`
func requirePrimaryKey(dialect string, caps capability.Capabilities, node *ast.CreateTableNode) error {
	if !caps.Has(capability.PrimaryKeyRequired) || createTableHasPrimaryKey(node) {
		return nil
	}
	return &ptaherr.CapabilityError{
		Dialect: dialect,
		Feature: "table without a primary key",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf(
			"%s requires a primary key and table %q declares none",
			platform.NormalizeDialect(dialect),
			node.Name,
		),
	}
}

func createTableHasPrimaryKey(node *ast.CreateTableNode) bool {
	for _, column := range node.Columns {
		if column.Primary {
			return true
		}
	}
	for _, constraint := range node.Constraints {
		if constraint.Type == ast.PrimaryKeyConstraint {
			return true
		}
	}
	return false
}

func ensureASTForeignKeyTableEngine(dialect string, node *ast.CreateTableNode) error {
	normalizedDialect := platform.NormalizeDialect(dialect)
	if normalizedDialect != platform.MySQL && normalizedDialect != platform.MariaDB {
		return nil
	}
	if !createTableContainsForeignKey(node) {
		return nil
	}

	optionKey, engine := tableOption(node.Options, "ENGINE")
	if strings.TrimSpace(engine) == "" {
		if optionKey == "" {
			optionKey = "ENGINE"
		}
		if node.Options == nil {
			node.Options = make(map[string]string)
		}
		node.Options[optionKey] = "InnoDB"
		return nil
	}
	if !strings.EqualFold(strings.TrimSpace(engine), "InnoDB") {
		return invalidASTForeignKeyError(
			dialect,
			fmt.Sprintf(
				"table %q uses storage engine %q; %s foreign keys require InnoDB",
				node.Name,
				strings.TrimSpace(engine),
				normalizedDialect,
			),
		)
	}
	return nil
}

func createTableContainsForeignKey(node *ast.CreateTableNode) bool {
	for _, column := range node.Columns {
		if column.ForeignKey != nil {
			return true
		}
	}
	for _, constraint := range node.Constraints {
		if constraint.Type == ast.ForeignKeyConstraint {
			return true
		}
	}
	return false
}

func tableOption(options map[string]string, target string) (optionKey, optionValue string) {
	for key, value := range options {
		if strings.EqualFold(key, target) {
			return key, value
		}
	}
	return "", ""
}

func prepareAlterTableNode(
	dialect string,
	caps capability.Capabilities,
	node *ast.AlterTableNode,
) (*ast.AlterTableNode, error) {
	if node == nil {
		return nil, nilNodeError(dialect, "alter-table node")
	}
	cloned := *node
	cloned.Operations = slices.Clone(node.Operations)
	preparedOf := make(map[ast.AlterOperation]ast.AlterOperation, len(node.Operations))
	for i, operation := range cloned.Operations {
		prepared, err := prepareAlterOperation(dialect, caps, node, operation)
		if err != nil {
			return nil, err
		}
		cloned.Operations[i] = prepared
		preparedOf[operation] = prepared
	}
	// OneStatement holds the operations of Operations, so it takes what they became. One
	// that is not there stays as it is, and the writer takes that to mean the two no longer
	// say the same changes.
	cloned.OneStatement = slices.Clone(node.OneStatement)
	for i, operation := range cloned.OneStatement {
		if prepared, ok := preparedOf[operation]; ok {
			cloned.OneStatement[i] = prepared
		}
	}
	return &cloned, nil
}

func prepareAlterOperation(
	dialect string,
	caps capability.Capabilities,
	parent *ast.AlterTableNode,
	operation ast.AlterOperation,
) (ast.AlterOperation, error) {
	table := parent.Name
	if operation == nil {
		return nil, nilNodeError(dialect, "alter-table operation")
	}
	switch typed := operation.(type) {
	case *ast.AddConstraintOperation:
		return prepareAddConstraintOperation(dialect, caps, typed)
	case *ast.AddColumnOperation:
		if typed == nil {
			return nil, nilNodeError(dialect, "add-column operation")
		}
		if typed.IfNotExists && !rendersAddColumnIfNotExists(dialect) {
			return nil, columnExistenceGuardUnsupportedError(dialect, "ADD COLUMN IF NOT EXISTS")
		}
		cloned := *typed
		column, err := prepareColumnNode(dialect, caps, table, typed.Column)
		if err != nil {
			return nil, err
		}
		cloned.Column = column
		return &cloned, nil
	case *ast.ModifyColumnOperation:
		if typed == nil {
			return nil, nilNodeError(dialect, "modify-column operation")
		}
		cloned := *typed
		column, err := prepareColumnNode(dialect, caps, table, typed.Column)
		if err != nil {
			return nil, err
		}
		cloned.Column = column
		return &cloned, nil
	case *ast.DropColumnOperation, *ast.AlterColumnOperation:
		// One arm for both, so this switch keeps its complexity budget;
		// validateColumnOperation re-selects between them.
		if err := validateColumnOperation(dialect, caps, operation); err != nil {
			return nil, err
		}
		return operation, nil
	case *ast.AddIndexOperation, *ast.ReplaceIndexOperation, *ast.AlterIndexVisibilityOperation:
		// One arm for the three, for the reason the arm above gives.
		if err := validateIndexOperation(dialect, caps, operation); err != nil {
			return nil, err
		}
		return operation, nil
	case *ast.ExtensionAlterOperation:
		return prepareExtensionAlter(dialect, caps, parent, typed)
	default:
		if isNilInterface(operation) {
			return nil, nilNodeError(dialect, "alter-table operation")
		}
		return operation, nil
	}
}

func prepareAddConstraintOperation(dialect string, caps capability.Capabilities, operation *ast.AddConstraintOperation) (ast.AlterOperation, error) {
	if operation == nil {
		return nil, nilNodeError(dialect, "add-constraint operation")
	}
	constraint, err := prepareConstraintNode(dialect, caps, operation.Constraint)
	if err != nil {
		return nil, err
	}
	cloned := *operation
	cloned.Constraint = constraint
	return &cloned, nil
}

// validateIndexOperation refuses an index operation that asks for an
// invisible index on a target without one.
func validateIndexOperation(dialect string, caps capability.Capabilities, operation ast.AlterOperation) error {
	switch typed := operation.(type) {
	case *ast.AddIndexOperation:
		_, err := prepareIndexNode(dialect, caps, typed.Index)
		return err
	case *ast.ReplaceIndexOperation:
		_, err := prepareIndexNode(dialect, caps, typed.Index)
		return err
	case *ast.AlterIndexVisibilityOperation:
		return refuseInvisibleIndex(dialect, caps, typed.IndexName)
	}
	return nil
}

func validateDeclaredFeatures(dialect string, caps capability.Capabilities, database *schemamodel.Database) error {
	if err := validateDeclaredRowSecurity(dialect, database); err != nil {
		return err
	}
	// A block-size hint is refused by the target's support for it before the
	// facet is refused as one the target's owners do not register, so every
	// target without the feature gives the same answer.
	for _, index := range database.Indexes {
		if err := validateIndexBlockSize(dialect, index.Name, indexBlockSize(index.Facets)); err != nil {
			return err
		}
	}
	if err := validateDeclaredKeyBlockSizes(dialect, database); err != nil {
		return err
	}
	if err := validateDeclaredFacets(dialect, database); err != nil {
		return err
	}
	if err := validateNamedFeatures(dialect, caps, database.FeatureObjects); err != nil {
		return err
	}
	return schemaprep.ValidateFeatureParents(database, dialect)
}

// refuseInvisibleIndexNode refuses index when the optimizer is not to use it
// and the target has no such index. A nil or visible index passes.
func refuseInvisibleIndexNode(dialect string, caps capability.Capabilities, index *ast.IndexNode) error {
	if index == nil || !index.Invisible {
		return nil
	}
	return refuseInvisibleIndex(dialect, caps, index.Name)
}

// refuseInvisibleIndex refuses the index name, which the optimizer is not to
// use, on a target without such an index. Built visible, it would change the
// query plans its author held back from it (stokaro/ptah#3853).
func refuseInvisibleIndex(dialect string, caps capability.Capabilities, name string) error {
	if caps.Has(capability.InvisibleIndexes) {
		return nil
	}
	normalized := platform.NormalizeDialect(dialect)
	return &ptaherr.CapabilityError{
		Dialect: normalized,
		Feature: "invisible indexes",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf("index %q is invisible, which requires target capability %s, unavailable on this %s target",
			name, capability.InvisibleIndexes, normalized),
	}
}

// refuseUniqueIndexMethod refuses the unique index name built with the access
// method method on a target whose server builds no unique index with it
// ([schemaprep.UniqueIndexMethodRefused]). Rendered, the CREATE UNIQUE INDEX
// would fail only at apply, measured on PostgreSQL 18.6 as `access method
// "hash" does not support unique indexes`.
func refuseUniqueIndexMethod(dialect, name, method string) error {
	if !schemaprep.UniqueIndexMethodRefused(dialect, method) {
		return nil
	}
	normalized := platform.NormalizeDialect(dialect)
	return &ptaherr.RenderError{
		Dialect: normalized,
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf("unique index %q uses access method %q, which builds no unique index on %s; "+
			"declare it without UNIQUE or with another access method",
			name, strings.ToLower(strings.TrimSpace(method)), normalized),
	}
}

// validateDeclaredIndexOptions checks index uniqueness against the access
// method and visibility over a whole declaration, before the
// first statement is rendered, for the reason validateDeclaredNullsDistinct
// gives. A block-size hint is checked with the features; see
// validateDeclaredFeatures.
func validateDeclaredIndexOptions(
	dialect string,
	caps capability.Capabilities,
	database *schemamodel.Database,
) error {
	for _, index := range database.Indexes {
		if index.Unique {
			if err := refuseUniqueIndexMethod(dialect, index.Name, index.Type); err != nil {
				return err
			}
		}
		if !index.Invisible {
			continue
		}
		if err := refuseInvisibleIndex(dialect, caps, index.Name); err != nil {
			return err
		}
	}
	return nil
}

// validateColumnOperation refuses a DROP COLUMN guard the target cannot
// render and an ALTER COLUMN action that cannot be rendered at all.
func validateColumnOperation(dialect string, caps capability.Capabilities, operation ast.AlterOperation) error {
	if isNilInterface(operation) {
		return nilNodeError(dialect, "alter-table operation")
	}
	switch typed := operation.(type) {
	case *ast.DropColumnOperation:
		if typed.IfExists && !rendersDropColumnIfExists(dialect) {
			return columnExistenceGuardUnsupportedError(dialect, "DROP COLUMN IF EXISTS")
		}
	case *ast.AlterColumnOperation:
		return validateAlterColumnOperation(dialect, caps, typed)
	}
	return nil
}

// validateAlterColumnOperation refuses an ALTER COLUMN action that carries
// no value to set, or one no renderer spells.
func validateAlterColumnOperation(dialect string, caps capability.Capabilities, operation *ast.AlterColumnOperation) error {
	invalid := func(message string) error {
		return &ptaherr.RenderError{
			Dialect: dialect,
			Err:     ptaherr.ErrInvalidSchemaDiff,
			Message: fmt.Sprintf("ALTER COLUMN %s: %s", operation.ColumnName, message),
		}
	}
	switch operation.Action {
	case ast.AlterColumnSetDefault:
		if operation.Default == nil || (!operation.Default.HasLiteral() && operation.Default.Expression == "") {
			return invalid("SET DEFAULT carries no default")
		}
	case ast.AlterColumnSetType:
		if strings.TrimSpace(operation.Type) == "" {
			return invalid("SET DATA TYPE carries no type")
		}
	case ast.AlterColumnAddIdentity:
		generation := strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(operation.IdentityGeneration), " ", "_"))
		if generation != "ALWAYS" && generation != "BY_DEFAULT" {
			return invalid(fmt.Sprintf("ADD GENERATED carries the generation %q, which is neither ALWAYS nor BY DEFAULT",
				operation.IdentityGeneration))
		}
	case ast.AlterColumnDropExpression:
		described, _ := platform.Lookup(dialect)
		if !described.Grammar.Columns.DropStoredExpression || !caps.Has(capability.DropStoredGeneratedExpression) {
			return &ptaherr.RenderError{Dialect: dialect, Err: ptaherr.ErrUnsupportedFeature,
				Message: fmt.Sprintf("ALTER COLUMN %s: DROP EXPRESSION is unavailable", operation.ColumnName)}
		}
	case ast.AlterColumnDropDefault, ast.AlterColumnSetNotNull, ast.AlterColumnDropNotNull:
	default:
		return invalid(fmt.Sprintf("unknown action %q", operation.Action))
	}
	return nil
}

func isNilInterface(value any) bool {
	if value == nil {
		return true
	}
	reflected := reflect.ValueOf(value)
	return reflected.Kind() == reflect.Pointer && reflected.IsNil()
}

// prepareColumnNode validates one column against the target. table names the
// column's owning table where the caller knows it, and is empty where the
// column is rendered on its own.
func prepareColumnNode(
	dialect string,
	caps capability.Capabilities,
	table string,
	node *ast.ColumnNode,
) (*ast.ColumnNode, error) {
	if node == nil {
		return nil, nilNodeError(dialect, "column node")
	}
	facets, err := prepareColumnFacets(dialect, node.Facets)
	if err != nil {
		return nil, err
	}
	cloned := *node
	cloned.Facets = facets
	if node.Name == "" {
		return nil, unnamedColumnError(dialect, table)
	}
	if node.Check != "" && node.CheckNotEnforced {
		if err := refuseNotEnforcedCheck(dialect, caps, checkIdentity(node.CheckName, node.Name)); err != nil {
			return nil, err
		}
	}
	if node.ForeignKey == nil {
		return &cloned, nil
	}
	if !caps.Has(capability.ForeignKeys) {
		return nil, foreignKeysUnsupportedError(dialect)
	}

	cloned.ForeignKey = cloneForeignKeyRef(node.ForeignKey)
	if err := validateASTForeignKey(dialect, []string{node.Name}, cloned.ForeignKey); err != nil {
		return nil, err
	}
	if err := validateForeignKeyClauses(
		dialect, caps, foreignKeyClauses{
			match: cloned.ForeignKey.Match, notEnforced: cloned.ForeignKey.NotEnforced, period: cloned.ForeignKey.Period,
		},
		foreignKeyIdentity(cloned.ForeignKey.Name, node.Name),
	); err != nil {
		return nil, err
	}
	cloned.ForeignKey.OnDelete, cloned.ForeignKey.OnUpdate, err = normalizeReferentialActions(
		dialect,
		cloned.ForeignKey.OnDelete,
		cloned.ForeignKey.OnUpdate,
	)
	if err != nil {
		return nil, err
	}
	if err := pgtable.ValidateDeleteSelection(
		dialect, caps, []string{cloned.Name}, cloned.ForeignKey.OnDelete, cloned.ForeignKey.Facets,
	); err != nil {
		return nil, err
	}
	cloned.ForeignKey.Facets, err = prepareConstraintFacets(dialect, cloned.ForeignKey.Facets)
	if err != nil {
		return nil, err
	}
	setsNull, err := foreignKeySetsColumnNull(cloned.ForeignKey, cloned.ForeignKey.Facets, cloned.Name)
	if err != nil {
		return nil, err
	}
	if !cloned.Nullable && setsNull && !checksSetNullAtWrite(dialect) {
		return nil, invalidASTForeignKeyError(
			dialect,
			fmt.Sprintf("column %q uses SET NULL but is NOT NULL", cloned.Name),
		)
	}
	return &cloned, nil
}

func validateCreateTableForeignKeyColumns(dialect string, node *ast.CreateTableNode) error {
	for _, constraint := range node.Constraints {
		if constraint.Type != ast.ForeignKeyConstraint {
			continue
		}
		for _, columnName := range constraint.Columns {
			column := createTableColumn(node.Columns, columnName)
			if column == nil {
				return invalidASTForeignKeyError(
					dialect,
					fmt.Sprintf("table %q has no local foreign-key column %q", node.Name, columnName),
				)
			}
			setsNull, err := foreignKeySetsColumnNull(constraint.Reference, constraint.Facets, columnName)
			if err != nil {
				return err
			}
			if !column.Nullable && setsNull && !checksSetNullAtWrite(dialect) {
				return invalidASTForeignKeyError(
					dialect,
					fmt.Sprintf(
						"foreign key on %q.%q uses SET NULL but the local column is NOT NULL",
						node.Name,
						columnName,
					),
				)
			}
		}
	}
	return nil
}

func createTableColumn(columns []*ast.ColumnNode, name string) *ast.ColumnNode {
	for _, column := range columns {
		if column != nil && column.Name == name {
			return column
		}
	}
	return nil
}

// foreignKeySetsColumnNull combines the common update action with the selected
// owner's delete-action semantics.
func foreignKeySetsColumnNull(reference *ast.ForeignKeyRef, facets schemaext.Facets, column string) (bool, error) {
	if reference == nil {
		return false, nil
	}
	setsNull, err := pgtable.DeleteSetsColumnNull(reference.OnDelete, facets, column)
	return reference.OnUpdate == "SET NULL" || setsNull, err
}

func prepareConstraintNode(
	dialect string,
	caps capability.Capabilities,
	node *ast.ConstraintNode,
) (*ast.ConstraintNode, error) {
	if node == nil {
		return nil, nilNodeError(dialect, "constraint node")
	}
	if node.UsingIndex != "" {
		return nil, keyUsingIndexError(dialect, node)
	}
	// The hint is checked before the facets are prepared, so a target
	// without it refuses it by name rather than as an unregistered facet.
	if err := validateConstraintBlockSize(dialect, node.Type.String(), node.Name, indexBlockSize(node.Facets)); err != nil {
		return nil, err
	}
	if err := pgtable.ValidateDeleteConstraint(node.Type.String(), node.Facets); err != nil {
		return nil, err
	}
	facets, err := prepareConstraintFacets(dialect, node.Facets)
	if err != nil {
		return nil, err
	}
	cloned := *node
	cloned.Facets = facets
	// Before the foreign-key early return, not after it: a UNIQUE or PRIMARY KEY
	// constraint takes that return, and its INCLUDE payload is exactly what was
	// being dropped in silence (stokaro/ptah#2538).
	if err := validateConstraintInclude(
		dialect,
		node.Type.String(),
		node.Name,
		node.IncludeColumns,
	); err != nil {
		return nil, err
	}
	if err := validateConstraintKeyParts(dialect, node); err != nil {
		return nil, err
	}
	if err := nullsdistinct.Validate(dialect, caps, node.NullsDistinct); err != nil {
		return nil, err
	}
	if node.Type == ast.CheckConstraint && node.NotEnforced {
		if err := refuseNotEnforcedCheck(dialect, caps, checkIdentity(node.Name, "")); err != nil {
			return nil, err
		}
	}
	if err := refuseNodeDeferral(dialect, caps, node); err != nil {
		return nil, err
	}
	if err := refuseNodeWithoutOverlaps(dialect, caps, node); err != nil {
		return nil, err
	}
	if node.Type != ast.ForeignKeyConstraint {
		return &cloned, nil
	}
	if !caps.Has(capability.ForeignKeys) {
		return nil, foreignKeysUnsupportedError(dialect)
	}

	cloned.Columns = slices.Clone(node.Columns)
	cloned.Reference = cloneForeignKeyRef(node.Reference)
	if err := validateASTForeignKey(dialect, cloned.Columns, cloned.Reference); err != nil {
		return nil, err
	}
	if err := validateForeignKeyClauses(
		dialect, caps, foreignKeyClauses{
			match: cloned.Reference.Match, notEnforced: cloned.Reference.NotEnforced, period: cloned.Reference.Period,
		},
		foreignKeyIdentity(node.Name, strings.Join(node.Columns, ", ")),
	); err != nil {
		return nil, err
	}
	cloned.Reference.OnDelete, cloned.Reference.OnUpdate, err = normalizeReferentialActions(
		dialect,
		cloned.Reference.OnDelete,
		cloned.Reference.OnUpdate,
	)
	if err != nil {
		return nil, err
	}
	if err := pgtable.ValidateDeleteSelection(
		dialect, caps, cloned.Columns, cloned.Reference.OnDelete, cloned.Facets,
	); err != nil {
		return nil, err
	}
	return &cloned, nil
}

func cloneForeignKeyRef(reference *ast.ForeignKeyRef) *ast.ForeignKeyRef {
	if reference == nil {
		return nil
	}
	cloned := *reference
	cloned.Columns = slices.Clone(reference.Columns)
	return &cloned
}

func validateASTForeignKey(
	dialect string,
	localColumns []string,
	reference *ast.ForeignKeyRef,
) error {
	if reference == nil || strings.TrimSpace(reference.Table) == "" {
		return invalidASTForeignKeyError(dialect, "referenced table is empty")
	}
	referencedColumns := reference.ReferencedColumns()
	if err := validateForeignKeyColumnLists(localColumns, referencedColumns); err != nil {
		return invalidASTForeignKeyError(dialect, err.Error())
	}
	return nil
}

func validateForeignKeyColumnLists(localColumns, referencedColumns []string) error {
	if len(localColumns) == 0 || len(referencedColumns) == 0 || len(localColumns) != len(referencedColumns) {
		return fmt.Errorf(
			"foreign key has %d local columns and %d referenced columns",
			len(localColumns),
			len(referencedColumns),
		)
	}
	if err := validateForeignKeyColumns("local", localColumns); err != nil {
		return err
	}
	return validateForeignKeyColumns("referenced", referencedColumns)
}

func validateForeignKeyColumns(kind string, columns []string) error {
	seen := make(map[string]struct{}, len(columns))
	for _, column := range columns {
		if strings.TrimSpace(column) == "" {
			return fmt.Errorf("%s foreign-key column is empty", kind)
		}
		if _, duplicate := seen[column]; duplicate {
			return fmt.Errorf("%s foreign-key column %q is duplicated", kind, column)
		}
		seen[column] = struct{}{}
	}
	return nil
}

// unnamedColumnError refuses a column whose name is the empty string.
//
// A column reaches a renderer with no name when the declaration lost one -- an
// empty YAML mapping key is the reachable spelling -- and a target that does
// not refuse it writes an empty delimited identifier at exit 0. Measured 2026-08-30
// against the DDL that was produced: PostgreSQL 18 answers `zero-length
// delimited identifier`, MySQL 8.4 and MariaDB 11.8.9 answer `Incorrect column
// name` naming the empty one, and SQLite 3.53.1 is the one engine that stores
// it -- exactly one per table, since a second answers `duplicate column name`.
// Comparison keys a column by its name, so a target taking two would leave this
// pipeline nothing to tell them apart with.
//
// The refusal sits in prepareColumnNode rather than in a schema reader because
// every column reaches that function: CREATE TABLE, ADD COLUMN, MODIFY COLUMN,
// and a bare VisitColumn on the public renderer (stokaro/ptah#2608).
func unnamedColumnError(dialect, table string) error {
	subject := "a column"
	if table != "" {
		subject = fmt.Sprintf("table %q declares a column that", table)
	}
	return &ptaherr.RenderError{
		Dialect: dialect,
		Err:     ptaherr.ErrInvalidSchemaDiff,
		Message: fmt.Sprintf(
			"%s has no name; a column name is not optional, and an empty identifier is not a name this pipeline can address again",
			subject,
		),
	}
}

// nilNodeError refuses an absent node, naming what is absent: "AST node" for a
// statement, or the part a statement carries.
func nilNodeError(dialect, subject string) error {
	return &ptaherr.RenderError{
		Dialect: dialect,
		Err:     ptaherr.ErrInvalidSchemaDiff,
		Message: subject + " is nil",
	}
}

// keyUsingIndexError refuses a key made of an existing index, as a parse of
// PostgreSQL's `ADD CONSTRAINT ... USING INDEX` reads it. Its columns are the
// index's, which only the schema the statement runs against knows, so a
// renderer would write the key with no columns. A schema read from the
// statement holds the key with its columns, and renders.
func keyUsingIndexError(dialect string, node *ast.ConstraintNode) error {
	return &ptaherr.RenderError{
		Dialect: dialect,
		Err:     ptaherr.ErrInvalidSchemaDiff,
		Message: fmt.Sprintf("a %s constraint made of the existing index %s lists no columns; "+
			"render the key from a schema that holds it", node.Type.String(), node.UsingIndex),
	}
}

func invalidASTForeignKeyError(dialect, message string) error {
	return &ptaherr.RenderError{
		Dialect: dialect,
		Err:     ptaherr.ErrInvalidSchemaDiff,
		Message: "invalid foreign key: " + message,
	}
}

// rendersAddColumnIfNotExists names the dialects whose ALTER TABLE takes
// ADD COLUMN IF NOT EXISTS and whose renderer writes it.
func rendersAddColumnIfNotExists(dialect string) bool {
	described, _ := platform.Lookup(dialect)
	return described.DiffClauses.AddColumnIfNotExists
}

// rendersDropColumnIfExists names the dialects whose ALTER TABLE takes
// DROP COLUMN IF EXISTS and whose renderer writes it.
func rendersDropColumnIfExists(dialect string) bool {
	switch platform.NormalizeDialect(dialect) {
	case platform.Postgres, platform.CockroachDB, platform.YugabyteDB:
		return true
	default:
		return false
	}
}

func columnExistenceGuardUnsupportedError(dialect, clause string) error {
	normalized := platform.NormalizeDialect(dialect)
	return &ptaherr.CapabilityError{
		Dialect: normalized,
		Feature: clause,
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf("%s does not render %s", normalized, clause),
	}
}

func foreignKeysUnsupportedError(dialect string) error {
	return &ptaherr.CapabilityError{
		Dialect: dialect,
		Feature: "foreign keys",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf("%s does not support foreign keys", platform.NormalizeDialect(dialect)),
	}
}

// GetOrderedCreateStatements renders a complete schema for the default
// capability preset of dialect. Non-SQLite targets emit all tables before
// phase-two foreign key constraints, so mutually dependent tables remain
// executable. SQLite keeps foreign keys inline because it cannot add them
// after table creation.
//
// The schema is scoped to dialect through [schemamodel.ScopeToTarget] before
// it is validated: an object the document declares for other dialects only is
// excluded from the output rather than refused, and it is never checked
// against this target's capabilities either. Statement counts therefore differ
// legitimately across dialects. The input Database is not mutated.
//
// Output is deterministic: two calls over the same schema return identical
// statements, ordered so that each object is created before the objects that
// depend on it. The relative order of objects that do not depend on one
// another is stable for a given input but is not otherwise promised — it is
// derived from the schema's dependencies, not from the order the caller
// declared things in.
//
// The function validates foreign key shape, actions, and target capabilities
// before rendering. Unsupported or malformed constraints return an error and
// no partial statement list.
//
// A table-owned declaration that names no host is refused with an error
// satisfying errors.Is(err, [ptaherr.ErrInvalidSchemaDiff]). A constraint, an
// index, a row-level security enablement or policy and a trigger each reach a
// target through the table they name, in StructName or in the table field; a
// declaration carrying neither is otherwise dropped or rendered against an
// empty identifier (stokaro/ptah#2612).
//
// An index that names no column and no expression, a UNIQUE or PRIMARY KEY
// constraint that names no column, and a CHECK constraint carrying no
// expression are refused the same way. No dialect can render those as
// anything, so there is no target for which the shape would have been valid
// (stokaro/ptah#2790).
func GetOrderedCreateStatements(r *schemamodel.Database, dialect string) ([]string, error) {
	return GetOrderedCreateStatementsWithCapabilities(r, dialect, capability.ForDialect(dialect))
}

// ValidateSchema validates a complete schema against the default capability
// preset for dialect without rendering SQL. It applies the schema-level
// validation GetOrderedCreateStatements applies before it emits anything, and
// refuses those schemas.
//
// It also refuses a declaration the server would not keep as written, which a
// render still accepts, since a render describes a server's schema too: on a
// target whose server removes the trailing spaces of an ENUM value or a SET
// member, a value or member that ends in a space, in a column that does not
// take the binary character set, which keeps them.
//
// A nil schema is refused with a [ptaherr.RenderError] satisfying
// errors.Is(err, [ptaherr.ErrInvalidSchemaDiff]), and so is a table-owned
// declaration that names no host, and an enum, an ENUM column or a SET column
// that declares a value twice as the target stores it. A declaration the target
// cannot carry — a foreign key, a referential action, an extension
// installation schema, an index INCLUDE list, a unique index over an access
// method that builds no unique index, a table without a primary key on a
// target that requires one, an ENUM value the server would not keep — is
// refused with an error satisfying
// errors.Is(err, [ptaherr.ErrUnsupportedFeature]). Other
// declaration refusals carry no sentinel of their own, so treat any non-nil
// error as a refusal and branch with errors.Is on the sentinels rather than
// errors.As on a single concrete type.
func ValidateSchema(r *schemamodel.Database, dialect string) error {
	return ValidateSchemaWithCapabilities(r, dialect, capability.ForDialect(dialect))
}

// ValidateSchemaWithCapabilities validates a complete schema against a
// concrete server capability set without rendering SQL. An empty set states no
// facts about the server, and the dialect's default preset
// ([capability.ForDialect]) is used in its place.
func ValidateSchemaWithCapabilities(
	r *schemamodel.Database,
	dialect string,
	caps capability.Capabilities,
) error {
	runtime, err := bundled()
	if err != nil {
		return err
	}
	result, err := runtime.ValidateSchema(context.Background(), schemavalidation.Request{
		Target: renderTarget(dialect), Schema: r, Capabilities: caps,
	})
	if err != nil {
		return err
	}
	return result.Err(renderTarget(dialect))
}

func validateSchemaWithCapabilities(
	ctx context.Context,
	runtime featureplan.DeclarationRuntime,
	r *schemamodel.Database,
	dialect string,
	caps capability.Capabilities,
	identifiers identifier.Semantics,
) error {
	if _, err := NewRendererWithCapabilities(dialect, caps); err != nil {
		return err
	}
	if r == nil {
		return &ptaherr.RenderError{
			Dialect: dialect,
			Err:     ptaherr.ErrInvalidSchemaDiff,
			Message: "cannot validate a nil database schema",
		}
	}
	prepared, err := prepareDatabaseForRendering(r, dialect, caps, referenceScope(dialect, identifiers))
	if err != nil {
		return err
	}
	if err := schemaprep.RefuseGroupedTuples(dialect, prepared); err != nil {
		return err
	}
	if err := validateEnumDuplicates(dialect, prepared); err != nil {
		return err
	}
	if err := validateEnumTrailingSpaces(dialect, prepared); err != nil {
		return err
	}
	if err := validateDeclaredPrimaryKeys(ctx, runtime, dialect, caps, prepared); err != nil {
		return err
	}
	if schemaprep.DeclaresIndexesInCreateTable(capability.ForDialect(dialect)) {
		// That walk lowers the owners' declarations as it goes.
		return validateTablesWithInlineIndexes(ctx, runtime, dialect, caps, prepared)
	}
	return validateDeclaredObjects(ctx, runtime, dialect, caps, prepared)
}

// validateDeclaredObjects plans the owners' declarations the way the render
// plans them, so validation refuses what an owner refuses, such as a
// PostgreSQL extension installation schema on CockroachDB. A schema that
// declares no owner object has nothing to plan.
func validateDeclaredObjects(ctx context.Context, runtime featureplan.DeclarationRuntime, dialect string, caps capability.Capabilities, database schemamodel.Database) error {
	if database.FeatureObjects.IsZero() {
		return nil
	}
	return modelast.WalkDatabase(database, dialect, func(ast.Node) error { return ctx.Err() },
		builtinlowering.ForTarget(ctx, runtime, dialect, caps))
}

// validateTablesWithInlineIndexes renders every table on a target that writes a
// new table's indexes inside its CREATE TABLE, so validation refuses what the
// render of the table refuses. There an index is held to rules about its table
// -- YDB refuses an index whose columns are the key, a covered key column, and
// an index column of a type it cannot order -- and the render checks them with
// the table, because the index is part of the table's statement. A plan that
// adds such an index to a table that exists sees the index alone, so without
// this a schema that validates would plan an ADD INDEX the server refuses
// partway through a migration.
//
// Which target that is, is asked of the dialect's default preset rather than
// of caps, because that is the set the walk below asks when it puts the indexes
// into the table: the tables validated here are the ones the walk builds.
func validateTablesWithInlineIndexes(ctx context.Context, runtime featureplan.DeclarationRuntime, dialect string, caps capability.Capabilities, database schemamodel.Database) error {
	return modelast.WalkDatabase(database, dialect, func(node ast.Node) error {
		table, ok := node.(*ast.CreateTableNode)
		if !ok {
			return nil
		}
		// Validation already runs inside the selected built-in provider. Its
		// renderer checks the table without constructing another runtime and
		// canonicalizing every registered codec for each table.
		_, err := renderer.Render(ctx, renderingService{}, renderer.Request{
			Target: renderTarget(dialect), Capabilities: caps, Nodes: []ast.Node{table},
		})
		return err
	}, builtinlowering.ForTarget(ctx, runtime, dialect, caps))
}

// validateDeclaredPrimaryKeys refuses a table without a key on a target that
// requires one, before anything is emitted, so validation refuses the schemas
// the render refuses.
//
// It lowers the tables the way the render does and asks each one the question
// requirePrimaryKey asks. A key reaches a table from a field, from a composite
// key on the table, or from a PRIMARY KEY constraint, and a second reading of
// that from the model would be a second answer that can drift from the first;
// this one cannot, because it is the same function over the same nodes.
func validateDeclaredPrimaryKeys(ctx context.Context, runtime featureplan.DeclarationRuntime, dialect string, caps capability.Capabilities, database schemamodel.Database) error {
	if !caps.Has(capability.PrimaryKeyRequired) {
		return nil
	}
	return modelast.WalkDatabase(database, dialect, func(node ast.Node) error {
		table, ok := node.(*ast.CreateTableNode)
		if !ok {
			return nil
		}
		return requirePrimaryKey(dialect, caps, table)
	}, builtinlowering.ForTarget(ctx, runtime, dialect, caps))
}

// GetOrderedCreateStatementsWithCapabilities renders ordered create statements
// for a concrete server capability set. It has the same dialect-scoping,
// two-phase, and fail-closed guarantees as GetOrderedCreateStatements. An empty
// set states no facts about the server, and the dialect's default preset
// ([capability.ForDialect]) is used in its place.
func GetOrderedCreateStatementsWithCapabilities(
	r *schemamodel.Database,
	dialect string,
	caps capability.Capabilities,
) ([]string, error) {
	statements, _, err := GetOrderedCreateStatementsReportingOmissions(r, dialect, caps)
	return statements, err
}

func orderedCreateStatements(
	ctx context.Context,
	runtime featureplan.DeclarationRuntime,
	request renderer.SchemaRequest,
	sink *renderdiag.Sink,
) ([]string, error) {
	r, dialect, caps := request.Schema, request.Target, request.Capabilities
	var statements []string

	if _, err := NewRendererWithCapabilities(dialect, caps); err != nil {
		return nil, err
	}
	if r == nil {
		return nil, &ptaherr.RenderError{
			Dialect: dialect,
			Err:     ptaherr.ErrInvalidSchemaDiff,
			Message: "cannot render a nil database schema",
		}
	}
	// A render has no connection to ask which extensions the target has, and
	// the owners' objects in front of it declare them. Without this a document
	// that declares the timescaledb extension and a hypertable rendered the
	// CREATE EXTENSION and then skipped the call that needs it.
	caps, err := schemaext.ProvidedByObjects(caps, r.FeatureObjects)
	if err != nil {
		return nil, err
	}
	scope := referenceScope(dialect, request.Identifiers)
	database, err := prepareDatabaseForRendering(r, dialect, caps, scope)
	if err != nil {
		return nil, err
	}
	if err := validateConstraintTables(database, dialect); err != nil {
		return nil, err
	}
	lowering := builtinlowering.ForTarget(ctx, runtime, dialect, caps)
	lowering.DatabasePath = request.DatabasePath
	prepareTable := clusteredIndexLayout(database, dialect, request.Identifiers)
	err = modelast.WalkDatabase(database, dialect, func(node ast.Node) error {
		prepareTable(node)
		sql, err := renderNodeReporting(ctx, dialect, caps, sink, node)
		if err != nil {
			return err
		}
		// A node a dialect renders as nothing is not a statement. Keeping it
		// put a bare `;` in front of the script — SQLite renders no statement
		// for its `main` namespace, which an introspected database now
		// describes as a schema (stokaro/ptah#1264).
		if strings.TrimSpace(sql) == "" {
			return nil
		}
		statements = append(statements, sql)
		return nil
	}, lowering)
	if err != nil {
		return nil, err
	}

	return statements, nil
}

func prepareDatabaseForRendering(
	database *schemamodel.Database,
	dialect string,
	caps capability.Capabilities,
	references tablelookup.Scope,
) (schemamodel.Database, error) {
	if err := schemamodel.ValidateFieldHosts(database); err != nil {
		return schemamodel.Database{}, err
	}
	// The declared scope is resolved before anything else looks at the schema.
	// An object this target was not declared for is not part of the desired
	// state here, so it must not be validated against this target's
	// capabilities either: refusing a declaration the operator already excluded
	// from this dialect is the refusal the scope exists to remove.
	//
	// This is the render half of the seam. The compare half is in
	// [ptah.run/migration/schemadiff.CompareReportingUndecidedAdditions],
	// and both go through [schemamodel.ScopeToTarget] so `schema render` and
	// `schema apply` cannot disagree about which objects a target has.
	projected, err := prepareScopedDatabase(database, dialect, caps)
	if err != nil {
		return schemamodel.Database{}, err
	}
	database = schemaprep.BindTableReferences(projected, references)

	prepared := *database
	prepared.Tables = slices.Clone(database.Tables)
	prepared.Fields = slices.Clone(database.Fields)
	prepared.EmbeddedFields = slices.Clone(database.EmbeddedFields)
	prepared.Constraints = slices.Clone(database.Constraints)
	// Resolve shorthand owners against the complete table set before a
	// constraint is matched to an individual table during validation or DDL
	// lowering. Only the cloned constraint slice is normalized here.
	schemamodel.NormalizeTableScopedNames(&schemamodel.Database{
		Tables: prepared.Tables, Constraints: prepared.Constraints,
	})

	hasForeignKeys := false
	for i := range prepared.Fields {
		field := &prepared.Fields[i]
		if field.Foreign == "" {
			continue
		}
		hasForeignKeys = true
		if err := validateFieldForeignKey(*field, dialect); err != nil {
			return schemamodel.Database{}, err
		}
		var err error
		field.OnDelete, field.OnUpdate, err = normalizeReferentialActions(dialect, field.OnDelete, field.OnUpdate)
		if err != nil {
			return schemamodel.Database{}, err
		}
	}
	for i := range prepared.EmbeddedFields {
		embedded := &prepared.EmbeddedFields[i]
		if embedded.Mode != "relation" || embedded.Ref == "" {
			continue
		}
		hasForeignKeys = true
		if err := validateForeignKeyReference(embedded.Ref); err != nil {
			return schemamodel.Database{}, &ptaherr.RenderError{
				Dialect: dialect,
				Err:     ptaherr.ErrInvalidSchemaDiff,
				Message: fmt.Sprintf("invalid embedded foreign key on field %q: %s", embedded.Field, err),
			}
		}
		var err error
		embedded.OnDelete, embedded.OnUpdate, err = normalizeReferentialActions(dialect, embedded.OnDelete, embedded.OnUpdate)
		if err != nil {
			return schemamodel.Database{}, err
		}
	}
	constraintKeys, err := prepareForeignKeyConstraints(prepared.Constraints, dialect, caps)
	if err != nil {
		return schemamodel.Database{}, err
	}
	hasForeignKeys = hasForeignKeys || constraintKeys

	if hasForeignKeys && !caps.Has(capability.ForeignKeys) {
		return schemamodel.Database{}, foreignKeysUnsupportedError(dialect)
	}
	if err := validateSchemaForeignKeys(prepared, dialect, caps, references); err != nil {
		return schemamodel.Database{}, err
	}
	if hasForeignKeys {
		makeMySQLForeignKeyTableEnginesExplicit(&prepared, dialect)
	}
	return prepared, nil
}

func validateDatabaseDeclarations(
	dialect string,
	caps capability.Capabilities,
	database *schemamodel.Database,
) error {
	if err := validateDeclaredRowSecurity(dialect, database); err != nil {
		return err
	}
	if err := pgsystemschema.ValidateDeclaredPostgresSystemSchemas(dialect, database.Schemas); err != nil {
		return err
	}
	if err := validateDeclaredHosts(dialect, database); err != nil {
		return err
	}
	if err := validateDeclaredColumns(dialect, database); err != nil {
		return err
	}
	if err := validateDeclaredRoleNames(dialect, caps, database); err != nil {
		return err
	}
	if err := validateDeclaredAccess(dialect, caps, database); err != nil {
		return err
	}
	// Feature objects and the facets no owner of the target registers are
	// refused here because a target without them must refuse before the first
	// statement, not at the CREATE TABLE that carries one.
	if err := validateDeclaredFeatures(dialect, caps, database); err != nil {
		return err
	}
	if err := validateRoutineIdentityCollisions(dialect, database.Functions); err != nil {
		return err
	}
	if err := validateRoutineOverloads(dialect, database.Functions); err != nil {
		return err
	}
	if err := validateDeclaredKeysAndConstraints(dialect, caps, database); err != nil {
		return err
	}
	return validateDeclaredIndexIncludes(dialect, caps, database.Indexes)
}

// validateDeclaredKeysAndConstraints refuses the index, key and constraint
// options of a declaration the target cannot write, in the order
// [validateDatabaseDeclarations] reports them.
func validateDeclaredKeysAndConstraints(
	dialect string,
	caps capability.Capabilities,
	database *schemamodel.Database,
) error {
	if err := validateDeclaredConstraintTypes(database); err != nil {
		return err
	}
	if err := validateDeclaredConstraintIncludes(dialect, database); err != nil {
		return err
	}
	if err := validateDeclaredIndexOptions(dialect, caps, database); err != nil {
		return err
	}
	if err := validateDeclaredSerialColumns(dialect, database); err != nil {
		return err
	}
	if err := validateDeclaredSkippingIndexKeys(dialect, database); err != nil {
		return err
	}
	if err := validateDeclaredNullsDistinct(dialect, caps, database); err != nil {
		return err
	}
	if err := validateDeclaredKeyDeferral(dialect, caps, database); err != nil {
		return err
	}
	if err := validateDeclaredTemporalKeys(dialect, caps, database); err != nil {
		return err
	}
	if err := validateDeclaredPrimaryKeyOptions(dialect, database); err != nil {
		return err
	}
	if err := validateDeclaredConstraintMethods(dialect, database); err != nil {
		return err
	}
	return validateDeclaredEnforcementAndMatch(dialect, caps, database)
}

// A common constraint must have a common kind. Owned constraints reach the
// renderer through their provider, so an unknown string cannot become a no-op.
func validateDeclaredConstraintTypes(database *schemamodel.Database) error {
	for _, constraint := range database.Constraints {
		if !constraintkind.Valid(constraint.Type) {
			return fmt.Errorf("%w: constraint %q on %q has unsupported common kind %q", ptaherr.ErrUnsupportedFeature,
				constraint.Name, constraintOwnerName(database.Tables, constraint), constraint.Type)
		}
	}
	return nil
}

// validateDeclaredRoleNames refuses a role whose name or attributes the
// target cannot create.
func validateDeclaredRoleNames(
	dialect string,
	caps capability.Capabilities,
	database *schemamodel.Database,
) error {
	// A reserved PostgreSQL role name renders into a CREATE ROLE the server is
	// guaranteed to reject, so it is refused here, in the validation phase both
	// whole-schema rendering and migration planning run before they emit
	// anything (stokaro/ptah#1312).
	if err := pgreservedrole.ValidateDeclared(dialect, database.Roles); err != nil {
		return &ptaherr.RenderError{
			Dialect: dialect,
			Err:     err,
			Message: err.Error(),
		}
	}
	// An owner of a kind the target does not manage is refused before
	// anything renders, rather than rendered as a view without it.
	if err := objectowner.ValidateDeclared(dialect, database); err != nil {
		return err
	}
	if err := mysqllike.ValidateDeclaredRoles(dialect, caps, database.Roles); err != nil {
		return err
	}
	// A statement names a declared password by a variable its role's name
	// derives (see [rolepassword.Variable]), so two roles that share one would
	// be set to one password wherever the statements run.
	if _, err := rolepassword.Values(database.Roles); err != nil {
		return &ptaherr.RenderError{Dialect: dialect, Err: err, Message: err.Error()}
	}
	return postgres.ValidateDeclaredRoles(dialect, database.Roles)
}

// validateDeclaredAccess refuses the roles, memberships and grants the target
// cannot hold together.
func validateDeclaredAccess(
	dialect string,
	caps capability.Capabilities,
	database *schemamodel.Database,
) error {
	if err := mysqllike.ValidateDeclaredPrincipalNames(dialect, database); err != nil {
		return err
	}
	// ClickHouse roles and grants are real, and a narrower set of declarations
	// is representable there than in PostgreSQL: a role carries no attributes
	// at all, and the server absorbs a narrower grant into a broader one, so a
	// schema declaring both can never converge. The empty default database is
	// deliberate — a render is offline and has no current database, so an
	// unqualified on_table is refused rather than attached to a database
	// nobody named. See internal/clickhouserbac (stokaro/ptah#1025).
	if err := clickhouserbac.ValidateDeclared(dialect, database.Roles, database.Grants, ""); err != nil {
		return &ptaherr.RenderError{
			Dialect: dialect,
			Err:     err,
			Message: err.Error(),
		}
	}
	// A group, a membership of one role in another and a grant on the
	// database are refused where the target cannot hold them: before any
	// statement, because a skipped principal leaves the grants that name it
	// without one.
	if err := accessscope.ValidateDeclared(dialect, caps, database); err != nil {
		return &ptaherr.RenderError{
			Dialect: dialect,
			Err:     err,
			Message: err.Error(),
		}
	}
	return nil
}

// validateDeclaredPrimaryKeyOptions refuses options the target cannot write,
// whether a table or a PRIMARY KEY constraint carries them. The MySQL family
// keeps access methods and index hints that other dialects cannot express.
func validateDeclaredPrimaryKeyOptions(dialect string, database *schemamodel.Database) error {
	for _, table := range database.Tables {
		if err := validatePrimaryKeyOptions(dialect, table.QualifiedName(), table.PrimaryKeyComment, indexBlockSize(table.PrimaryKeyFacets)); err != nil {
			return err
		}
		if err := primaryKeyMethodError(dialect, table.QualifiedName(), table.PrimaryKeyMethod); err != nil {
			return err
		}
	}
	for _, constraint := range database.Constraints {
		size := indexBlockSize(constraint.Facets)
		if err := mysqlindex.ConstraintBlockSize(constraint.Type, constraint.Name, size); err != nil {
			return err
		}
		if !strings.EqualFold(strings.TrimSpace(constraint.Type), ast.PrimaryKeyConstraint.String()) {
			continue
		}
		owner := constraintOwnerName(database.Tables, constraint)
		if err := validateIndexBlockSize(dialect, owner, size); err != nil {
			return err
		}
		if err := primaryKeyMethodError(dialect, owner, constraint.UsingMethod); err != nil {
			return err
		}
	}
	return nil
}

// validateDeclaredKeyBlockSizes refuses a primary key's block-size hint where
// the target cannot write it, whether the table or a PRIMARY KEY constraint
// declares the key, and a hint on any other constraint, as an index's hint is
// refused: before the facet is refused as one the target's owners do not
// register.
func validateDeclaredKeyBlockSizes(dialect string, database *schemamodel.Database) error {
	for _, table := range database.Tables {
		if err := validateIndexBlockSize(dialect, table.QualifiedName(), indexBlockSize(table.PrimaryKeyFacets)); err != nil {
			return err
		}
	}
	for _, constraint := range database.Constraints {
		name := constraint.Name
		if strings.EqualFold(strings.TrimSpace(constraint.Type), ast.PrimaryKeyConstraint.String()) {
			name = constraintOwnerName(database.Tables, constraint)
		}
		if err := validateConstraintBlockSize(dialect, strings.ToUpper(strings.TrimSpace(constraint.Type)), name, indexBlockSize(constraint.Facets)); err != nil {
			return err
		}
	}
	return nil
}

// validateDeclaredConstraintMethods refuses an access method on a UNIQUE,
// CHECK or FOREIGN KEY constraint. Every schema source accepts `using` on any
// constraint, and only a primary key takes a method;
// on the other kinds the constraint was built without it and nothing said so
// (stokaro/ptah#3958). A primary key's method is
// [validateDeclaredPrimaryKeyOptions]'s.
func validateDeclaredConstraintMethods(dialect string, database *schemamodel.Database) error {
	for _, constraint := range database.Constraints {
		kind := strings.ToUpper(strings.TrimSpace(constraint.Type))
		method := strings.TrimSpace(constraint.UsingMethod)
		if method == "" || kind == ast.PrimaryKeyConstraint.String() {
			continue
		}
		return fmt.Errorf("%w: %s: the %s constraint %q on %q asks for USING %s, and a %s constraint takes no access method",
			ptaherr.ErrUnsupportedFeature, platform.NormalizeDialect(dialect), kind, constraint.Name,
			constraintOwnerName(database.Tables, constraint), method, kind)
	}
	return nil
}

// primaryKeyMethodError answers why dialect cannot build the primary key of
// table asking for method, and nil where it can.
func primaryKeyMethodError(dialect, table, method string) error {
	method = strings.TrimSpace(method)
	normalized := platform.NormalizeDialect(dialect)
	switch {
	case method == "":
		return nil
	case normalized != platform.MySQL && normalized != platform.MariaDB:
		return fmt.Errorf("%w: %s: the primary key of %q asks for USING %s, which only MySQL and MariaDB write",
			ptaherr.ErrUnsupportedFeature, normalized, table, method)
	case mysqlindex.Method(method) == "" && !strings.EqualFold(method, "BTREE"):
		return fmt.Errorf("%w: %s: the primary key of %q asks for USING %s; a primary key is built USING BTREE or USING HASH",
			ptaherr.ErrUnsupportedFeature, normalized, table, method)
	default:
		return nil
	}
}

// constraintOwnerName is what a refusal calls the table a constraint belongs
// to: the table it resolves to, or failing that the name it was declared with.
func constraintOwnerName(tables []schemamodel.Table, constraint schemamodel.Constraint) string {
	if owner := constraintOwnerTable(tables, constraint); owner != nil {
		return owner.QualifiedName()
	}
	if constraint.Table != "" {
		return constraint.Table
	}
	return constraint.StructName
}

// validateDeclaredKeyDeferral refuses a deferrable PRIMARY KEY, UNIQUE,
// EXCLUDE or CHECK the target cannot write, before any statement is built,
// for the reason validateDeclaredNullsDistinct gives.
func validateDeclaredKeyDeferral(dialect string, caps capability.Capabilities, database *schemamodel.Database) error {
	for _, table := range database.Tables {
		if !table.PrimaryKeyDeferrable {
			continue
		}
		if err := refuseDeferrableKey(dialect, caps, "PRIMARY KEY", keyIdentity(table.PrimaryKeyName, table.Name)); err != nil {
			return err
		}
	}
	for _, constraint := range database.Constraints {
		if !constraint.Deferrable || strings.EqualFold(constraint.Type, "FOREIGN KEY") {
			continue
		}
		if strings.EqualFold(constraint.Type, "CHECK") {
			if err := refuseDeferrableCheck(dialect, checkIdentity(constraint.Name, "")); err != nil {
				return err
			}
			continue
		}
		if err := refuseDeferrableKey(dialect, caps, constraint.Type, keyIdentity(constraint.Name, constraint.Table)); err != nil {
			return err
		}
	}
	return nil
}

// refuseNodeDeferral refuses a deferrable constraint node the target cannot
// write. A foreign key carries its deferral on its reference, so a node that
// defers is a key or a CHECK.
func refuseNodeDeferral(dialect string, caps capability.Capabilities, node *ast.ConstraintNode) error {
	switch {
	case !node.Deferrable:
		return nil
	case node.Type == ast.CheckConstraint:
		return refuseDeferrableCheck(dialect, checkIdentity(node.Name, ""))
	default:
		return refuseDeferrableKey(dialect, caps, node.Type.String(), keyIdentity(node.Name, ""))
	}
}

// validateDeclaredTemporalKeys refuses a WITHOUT OVERLAPS key and a PERIOD
// foreign key that no server builds, and then the ones the target cannot
// write, before any statement is built, for the reason
// validateDeclaredNullsDistinct gives. A foreign key's PERIOD capability is
// asked with its other clauses, in validateDeclaredEnforcementAndMatch.
//
// The shape is checked here, with the one predicate the Go annotation, YAML and
// HCL readers call, because every reader and every provider reaches this
// point, the SQL reader included, which copies the clause from the statement it
// parsed. Without the check a key of one column and a PERIOD foreign key that
// cascades reach the server, which refuses them only after the apply has run the
// statements before them; the apply rolls back and records a failed run
// (stokaro/ptah#6330).
func validateDeclaredTemporalKeys(dialect string, caps capability.Capabilities, database *schemamodel.Database) error {
	for _, table := range database.Tables {
		if err := temporalkeys.CheckPrimaryKey(table); err != nil {
			return &ptaherr.RenderError{Dialect: dialect, Err: err}
		}
	}
	for _, constraint := range database.Constraints {
		if err := temporalkeys.CheckConstraint(constraint); err != nil {
			return &ptaherr.RenderError{Dialect: dialect, Err: err}
		}
	}
	for _, table := range database.Tables {
		if !table.PrimaryKeyWithoutOverlaps {
			continue
		}
		if err := refuseTemporalKey(dialect, caps, "PRIMARY KEY", keyIdentity(table.PrimaryKeyName, table.Name)); err != nil {
			return err
		}
	}
	for _, constraint := range database.Constraints {
		if !constraint.WithoutOverlaps {
			continue
		}
		if err := refuseTemporalKey(dialect, caps, constraint.Type, keyIdentity(constraint.Name, constraint.Table)); err != nil {
			return err
		}
	}
	return nil
}

// refuseNodeWithoutOverlaps refuses a PRIMARY KEY or UNIQUE node declared
// WITHOUT OVERLAPS on a target without [capability.TemporalKeys], and answers
// nil for a node that is not.
func refuseNodeWithoutOverlaps(dialect string, caps capability.Capabilities, node *ast.ConstraintNode) error {
	if !node.WithoutOverlaps {
		return nil
	}
	return refuseTemporalKey(dialect, caps, node.Type.String(), keyIdentity(node.Name, ""))
}

// refuseTemporalKey refuses a WITHOUT OVERLAPS key or a PERIOD foreign key on
// a target without [capability.TemporalKeys]. Written without the clause, a
// key would accept the overlapping rows its author meant to forbid, and a
// foreign key would compare its range columns by equality, so the declaration
// is refused rather than weakened (stokaro/ptah#6330).
func refuseTemporalKey(dialect string, caps capability.Capabilities, kind, identity string) error {
	if caps.Has(capability.TemporalKeys) {
		return nil
	}
	clause := "WITHOUT OVERLAPS"
	if strings.EqualFold(kind, "FOREIGN KEY") {
		clause = "PERIOD"
	}
	return &ptaherr.CapabilityError{
		Dialect: dialect,
		Feature: "temporal keys",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf("%s declares a %s with %s, which requires target capability %s, unavailable on this %s target",
			identity, kind, clause, capability.TemporalKeys, platform.NormalizeDialect(dialect)),
	}
}

// refuseDeferrableCheck refuses a deferrable CHECK on a target whose
// descriptor does not keep a CHECK's deferral. Written without the clause,
// the CHECK would reject at once the rows its author arranged to fix before
// commit, so the declaration is refused rather than weakened.
func refuseDeferrableCheck(dialect, identity string) error {
	if described, found := platform.Lookup(dialect); found && described.Grammar.Constraints.Deferral.Checks {
		return nil
	}
	return &ptaherr.CapabilityError{
		Dialect: dialect,
		Feature: "deferrable checks",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf("%s does not support a DEFERRABLE CHECK; %s declares one",
			platform.NormalizeDialect(dialect), identity),
	}
}

// refuseDeferrableKey refuses a deferrable key on a target without
// [capability.DeferrableKeys]. Written without the clause, the key would
// reject at once the rows its author arranged to fix before commit, so the
// declaration is refused rather than weakened. A foreign key has a capability
// of its own and is not asked here.
func refuseDeferrableKey(dialect string, caps capability.Capabilities, kind, identity string) error {
	if caps.Has(capability.DeferrableKeys) {
		return nil
	}
	return &ptaherr.CapabilityError{
		Dialect: dialect,
		Feature: "deferrable keys",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf("%s does not support a DEFERRABLE %s; %s declares one",
			platform.NormalizeDialect(dialect), kind, identity),
	}
}

// validateDeclaredEnforcementAndMatch refuses a NOT ENFORCED CHECK or foreign
// key, and a MATCH type, the target cannot write, before any statement is
// built, for the reason validateDeclaredNullsDistinct gives.
func validateDeclaredEnforcementAndMatch(
	dialect string, caps capability.Capabilities, database *schemamodel.Database,
) error {
	for _, field := range database.Fields {
		if field.Check != "" && field.CheckNotEnforced {
			if err := refuseNotEnforcedCheck(dialect, caps, checkIdentity(field.CheckName, field.Name)); err != nil {
				return err
			}
		}
		if field.Foreign == "" {
			continue
		}
		if err := validateForeignKeyClauses(
			dialect, caps, foreignKeyClauses{match: field.ForeignKeyMatch, notEnforced: field.ForeignKeyNotEnforced},
			foreignKeyIdentity(field.ForeignKeyName, field.Name),
		); err != nil {
			return err
		}
	}
	for _, constraint := range database.Constraints {
		if err := refuseDisabledConstraint(dialect, caps, constraint); err != nil {
			return err
		}
		switch {
		case strings.EqualFold(constraint.Type, "CHECK") && constraint.NotEnforced:
			if err := refuseNotEnforcedCheck(dialect, caps, checkIdentity(constraint.Name, "")); err != nil {
				return err
			}
		case strings.EqualFold(constraint.Type, "FOREIGN KEY"):
			if err := validateForeignKeyClauses(
				dialect, caps, foreignKeyClauses{
					match: constraint.Match, notEnforced: constraint.NotEnforced, period: constraint.Period,
				},
				foreignKeyIdentity(constraint.Name, strings.Join(constraint.Columns, ", ")),
			); err != nil {
				return err
			}
		}
	}
	return nil
}

// refuseNotEnforcedCheck refuses a CHECK declared NOT ENFORCED on a target
// without [capability.NotEnforcedChecks]. Written without the clause, the
// CHECK would reject rows its author chose to keep, so the declaration is
// refused rather than hardened (stokaro/ptah#3853).
func refuseNotEnforcedCheck(dialect string, caps capability.Capabilities, identity string) error {
	if caps.Has(capability.NotEnforcedChecks) {
		return nil
	}
	return enforcementError(dialect, fmt.Sprintf(
		"%s declares a NOT ENFORCED CHECK, which requires target capability %s, unavailable on this %s target",
		identity, capability.NotEnforcedChecks, platform.NormalizeDialect(dialect),
	))
}

// refuseDisabledConstraint refuses a constraint declared disabled where the
// target has no [capability.DisabledConstraints], since written enabled it
// would refuse rows its author chose to keep, and where it is no CHECK or
// foreign key or has no name, since the statement that disables it names it.
func refuseDisabledConstraint(dialect string, caps capability.Capabilities, constraint schemamodel.Constraint) error {
	if !constraint.Disabled {
		return nil
	}
	check := strings.EqualFold(constraint.Type, "CHECK")
	identity := foreignKeyIdentity(constraint.Name, strings.Join(constraint.Columns, ", "))
	if check {
		identity = checkIdentity(constraint.Name, "")
	}
	switch {
	case !caps.Has(capability.DisabledConstraints):
		return enforcementError(dialect, fmt.Sprintf(
			"%s is declared disabled, which requires target capability %s, unavailable on this %s target",
			identity, capability.DisabledConstraints, platform.NormalizeDialect(dialect),
		))
	case !check && !strings.EqualFold(constraint.Type, "FOREIGN KEY"):
		return fmt.Errorf("%s constraint %q is declared disabled: only a CHECK or a foreign key can be", constraint.Type, constraint.Name)
	case strings.TrimSpace(constraint.Name) == "":
		return fmt.Errorf("%s is declared disabled without a name: the statement that disables a constraint names it", identity)
	}
	return nil
}

// foreignKeyClauses are the clauses of a foreign key that change how it
// checks its rows.
type foreignKeyClauses struct {
	match       string
	notEnforced bool
	period      bool
}

// validateForeignKeyClauses refuses a foreign key's NOT ENFORCED and MATCH
// type on a target without the capability for each, for the reason
// refuseNotEnforcedCheck gives: a key written without them checks rows its
// author said it does not, or lets through rows MATCH FULL refuses.
func validateForeignKeyClauses(
	dialect string, caps capability.Capabilities, clauses foreignKeyClauses, identity string,
) error {
	normalized := platform.NormalizeDialect(dialect)
	if clauses.period {
		if err := refuseTemporalKey(dialect, caps, "FOREIGN KEY", identity); err != nil {
			return err
		}
	}
	match := clauses.match
	if clauses.notEnforced && !caps.Has(capability.NotEnforcedForeignKeys) {
		return enforcementError(dialect, fmt.Sprintf(
			"%s declares a NOT ENFORCED foreign key, which requires target capability %s, unavailable on this %s target",
			identity, capability.NotEnforcedForeignKeys, normalized,
		))
	}
	var keeps capability.Capability
	switch strings.ToUpper(strings.TrimSpace(match)) {
	case "":
		return nil
	case "FULL":
		keeps = capability.ForeignKeyMatchFull
	case "PARTIAL":
		keeps = capability.ForeignKeyMatchPartial
	default:
		return fmt.Errorf("%s declares MATCH %s, which is neither FULL nor PARTIAL", identity, match)
	}
	if caps.Has(keeps) {
		return nil
	}
	return &ptaherr.CapabilityError{
		Dialect: dialect,
		Feature: "foreign key match type",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf("%s declares MATCH %s, which requires target capability %s, unavailable on this %s target",
			identity, strings.ToUpper(strings.TrimSpace(match)), keeps, normalized),
	}
}

// enforcementError is the refusal of a NOT ENFORCED constraint.
func enforcementError(dialect, message string) error {
	return &ptaherr.CapabilityError{
		Dialect: dialect,
		Feature: "not enforced constraints",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: message,
	}
}

// checkIdentity names a CHECK in a refusal: by its name, or by the column it
// is written on.
func checkIdentity(name, column string) string {
	switch {
	case name != "":
		return fmt.Sprintf("constraint %q", name)
	case column != "":
		return fmt.Sprintf("the CHECK of column %q", column)
	default:
		return "an unnamed CHECK"
	}
}

// foreignKeyIdentity names a foreign key in a refusal: by its name, or by the
// columns it is written on.
func foreignKeyIdentity(name, columns string) string {
	switch {
	case name != "":
		return fmt.Sprintf("constraint %q", name)
	case columns != "":
		return fmt.Sprintf("the foreign key over %s", columns)
	default:
		return "an unnamed foreign key"
	}
}

// keyIdentity names a key in a refusal: by its name, or by its table when
// the key has none.
func keyIdentity(name, table string) string {
	switch {
	case name != "":
		return fmt.Sprintf("constraint %q", name)
	case table != "":
		return fmt.Sprintf("an unnamed key of table %q", table)
	default:
		return "an unnamed key"
	}
}

// validateDeclaredNullsDistinct runs the NULLS [NOT] DISTINCT refusal over a
// whole declaration, before the first statement is rendered.
//
// It is not redundant with the AST check in prepareIndexNode and
// prepareConstraintNode, and the relationship is the one
// validateDeclaredConstraintIncludes already has with validateConstraintInclude:
// a declaration reaches the renderer through more than one path, and a
// refusal that fires only once a node has been built reports the first
// offending statement rather than the schema. Refusing here means a run that
// cannot be rendered writes nothing at all.
func validateDeclaredNullsDistinct(
	dialect string,
	caps capability.Capabilities,
	database *schemamodel.Database,
) error {
	for _, index := range database.Indexes {
		if err := nullsdistinct.Validate(dialect, caps, index.NullsDistinct); err != nil {
			return err
		}
	}
	for _, constraint := range database.Constraints {
		if err := nullsdistinct.Validate(dialect, caps, constraint.NullsDistinct); err != nil {
			return err
		}
	}
	return nil
}

// validateRoutineIdentityCollisions refuses two function declarations the
// target cannot tell apart.
//
// The duplicate-definition check in core/goschema keys functions by their exact
// name, which is right for PostgreSQL, where routine names ARE case-sensitive
// and `Foo` and `foo` are two functions. On MySQL and MariaDB they are one
// routine, and the comparator folds them accordingly -- so the two keyings
// disagreed, and the disagreement lost a declaration rather than reporting it:
// both names passed validation, the comparator's map kept whichever came last,
// and an apply against an empty database created ONE function from TWO
// declarations and exited 0. Measured on MySQL 26.7.0 and MariaDB 12.3.2:
//
//	declared 2 functions -> diff.FunctionsAdded = [ptah_dup_fn]
//	                     -> 1 statement planned
//	                     -> 1 row in information_schema.ROUTINES
//
// The identity is [mysqlroutine.IdentityKey], the same function the comparator
// folds with, so the check and the behavior it guards cannot drift apart. This
// lives in the dialect-aware validation seam rather than in the dialect-blind
// duplicate check because the collision only exists on targets that fold; both
// `schema render` and the migration planner pass through here.
//
// Only names that differ in spelling are reported. Two declarations of the
// SAME name are the existing duplicate-definition case, which
// core/goschema already answers -- and answers better, because it allows
// byte-identical repeats.
func validateRoutineIdentityCollisions(dialect string, functions []schemamodel.Function) error {
	if !routineNamesAreCaseInsensitive(dialect) {
		return nil
	}
	seen := make(map[objectidentity.Key]string, len(functions))
	for _, function := range functions {
		ref, ok := tableref.Parse(function.Name)
		if !ok {
			continue
		}
		// The shared identity model rather than a private struct: a private one
		// is what let this check and the comparator key the same routine two
		// ways in the first place. The name is folded by mysqlroutine before it
		// arrives, so the builder is asked to fold nothing on top of it.
		kind := objectidentity.KindFunction
		if function.IsProcedure() && platform.NormalizeDialect(dialect) != platform.Oracle {
			kind = objectidentity.KindProcedure
		}
		key := routineIdentities.
			SchemaScopedParts(kind, ref.Schema, mysqlroutine.IdentityKey(ref.Name)).
			Key()
		previous, collides := seen[key]
		if collides && previous != function.Name {
			return &ptaherr.RenderError{
				Dialect: dialect,
				Err:     ptaherr.ErrUnsupportedFeature,
				Message: fmt.Sprintf(
					"functions %q and %q differ only by case, and stored-routine names are "+
						"case-insensitive on %s, so the target cannot hold both: %s. "+
						"Rename one of them",
					previous, function.Name, dialect, routineCollisionConsequence(dialect)),
			}
		}
		seen[key] = function.Name
	}
	return nil
}

// validateRoutineOverloads refuses two routines of one kind and one name with
// different argument lists on a target that has no routine overloading.
//
// PostgreSQL tells overloads apart by their argument types, so the model keeps
// both declarations (stokaro/ptah#3672). MySQL, MariaDB, SQL Server and Oracle
// keep one routine per name, and what each does with the second declaration is
// [routineOverloadConsequence]. On none of them does the plan end with both,
// so a document declaring both is refused before any statement is planned. A
// function and a procedure of one name are left to the server: MySQL keeps
// them in two namespaces, and the others refuse the second by name.
func validateRoutineOverloads(dialect string, functions []schemamodel.Function) error {
	consequence, refused := routineOverloadConsequence(dialect)
	if !refused {
		return nil
	}
	// The schema keeps its spelling, and an unqualified routine is in the
	// target's default schema: on SQL Server [f] is [dbo].[f], so the two are
	// one routine there, and without the default the second CREATE OR ALTER
	// replaces the first in silence. Two schemas spelled apart are not judged
	// here: a collation may read them as one, and the declaration check names
	// both. The routine's own name is folded where the target folds it, as
	// validateRoutineIdentityCollisions keys it, and kept as written on SQL
	// Server, whose collation decides.
	type routineName struct {
		procedure    bool
		schema, name string
	}
	defaultSchema := identifier.ForDialect(dialect).DefaultSchema
	seen := make(map[routineName]schemamodel.Function, len(functions))
	for _, function := range functions {
		ref, ok := tableref.Parse(function.Name)
		if !ok {
			continue
		}
		name := ref.Name
		if routineNamesAreCaseInsensitive(dialect) {
			name = mysqlroutine.IdentityKey(name)
		}
		schema := ref.Schema
		if !ref.Qualified {
			schema = defaultSchema
		}
		key := routineName{procedure: function.IsProcedure(), schema: schema, name: name}
		previous, declared := seen[key]
		if !declared {
			seen[key] = function
			continue
		}
		if routineargs.InputTypes(previous.Parameters) == routineargs.InputTypes(function.Parameters) {
			continue
		}
		kind := schemamodel.FunctionKindFunction
		if function.IsProcedure() {
			kind = schemamodel.FunctionKindProcedure
		}
		return &ptaherr.RenderError{
			Dialect: dialect,
			Err:     ptaherr.ErrUnsupportedFeature,
			Message: fmt.Sprintf(
				"%s %q is declared twice, as %s(%s) and %s(%s), and %s has no routine overloading, "+
					"so the target cannot hold both: %s. Keep one of them",
				kind, function.Name, previous.Name, previous.Parameters, function.Name, function.Parameters,
				dialect, consequence),
		}
	}
	return nil
}

// routineOverloadConsequence names what a target without routine overloading
// does with the second of two same-named routines, applied as Ptah writes
// them, and reports false for a target that holds both.
//
// Measured with two functions and two procedures of one name each:
//
//   - MySQL 8.4.11 and MariaDB 11.8.9 answer the second CREATE with Error 1304,
//     "FUNCTION ptah_ovl already exists", and keep the first.
//   - SQL Server 2022 (16.0.4295.3) takes the second CREATE OR ALTER without an
//     error and keeps it in place of the first, so a call with the first one's
//     arguments answers Msg 313.
//   - Oracle 23.26.3.0.0 takes the second CREATE OR REPLACE without an error
//     and keeps it in place of the first: one FUNCTION or PROCEDURE object is
//     left, holding the second body, and a call with the first one's arguments
//     answers PLS-00306, "wrong number or types of arguments".
//
// A function and a procedure of one name are a different case, left to the
// server: Oracle 23.26.3.0.0 answers the second CREATE OR REPLACE with
// ORA-00955, "name is already used by an existing object", and keeps the first.
func routineOverloadConsequence(dialect string) (string, bool) {
	switch platform.NormalizeDialect(dialect) {
	case platform.MySQL, platform.MariaDB:
		return "the second CREATE fails with Error 1304, after the statements before it have run, " +
			"and the first stays", true
	case platform.SQLServer:
		return "Ptah writes CREATE OR ALTER, so the second replaces the first without an error, " +
			"and a call with the first one's arguments fails", true
	case platform.Oracle:
		return "Ptah writes CREATE OR REPLACE, so the second replaces the first without an error, " +
			"and a call with the first one's arguments fails", true
	default:
		return "", false
	}
}

// routineIdentities folds nothing of its own: the routine name arrives already
// folded by [mysqlroutine.IdentityKey], which is the rule the comparator uses,
// and folding again here would be the second application invariant 4 of
// docs/object_identity.md refuses.
var routineIdentities = objectidentity.NewBuilder(identifier.Semantics{})

// routineCollisionConsequence names what the target actually does with the
// second of two declarations it cannot tell apart.
//
// The two answers are different in kind and the message should not flatten
// them. MySQL and MariaDB REFUSE the second create, so the operator sees an
// error at apply time even without this check. Oracle does not refuse it:
// measured on 23.26.2.0.0, `CREATE OR REPLACE FUNCTION zz_case` followed by
// `CREATE OR REPLACE FUNCTION ZZ_CASE` reports "Function created" twice and
// leaves ONE routine carrying the SECOND body. There the check is the only
// thing standing between two declarations and one silently discarded.
func routineCollisionConsequence(dialect string) string {
	if platform.NormalizeDialect(dialect) == platform.Oracle {
		return "the second silently replaces the first and its body is what survives"
	}
	return "creating the second is Error 1304 on the first"
}

// routineNamesAreCaseInsensitive reports whether dialect folds stored-routine
// names. PostgreSQL and its family do not, which is why this is not applied
// everywhere.
func routineNamesAreCaseInsensitive(dialect string) bool {
	switch platform.NormalizeDialect(dialect) {
	case platform.MySQL, platform.MariaDB, platform.Oracle:
		return true
	default:
		return false
	}
}

func validateDeclaredIndexIncludes(
	dialect string,
	caps capability.Capabilities,
	indexes []schemamodel.Index,
) error {
	for _, index := range indexes {
		if err := validateIndexInclude(dialect, caps, index.Name, index.Type, index.IncludeColumns); err != nil {
			return err
		}
	}
	return nil
}

// indexIncludeTargets names the default dialects whose preset carries
// [capability.IndexCoveringColumns], so a refusal can say where the payload is
// rendered. It does not decide anything: validateIndexInclude reads the
// caller's own capability set, so a server resolved onto another release line
// is judged by what that line has. It is the index twin of
// constraintIncludeTargets, and the two disagree on two dialects rather than
// being one list read twice.
//
// CockroachDB spells the payload STORING and takes INCLUDE as a synonym for it,
// which a refusal here would deny. Measured on v26.3.1, one
// CREATE INDEX per row:
//
//	CREATE INDEX i1 ON a (email) INCLUDE (name)               CREATE INDEX
//	CREATE UNIQUE INDEX i2 ON a (email) INCLUDE (name)        CREATE INDEX
//	CREATE INDEX i3 ON a USING BTREE (email) INCLUDE (name)   CREATE INDEX
//	CREATE INDEX i7 ON a (email) INCLUDE (name) WHERE ...     CREATE INDEX
//	CREATE INDEX i8 ON a (email) INCLUDE (name, doc)          CREATE INDEX
//	CREATE INDEX i4 ON a USING GIN (doc) INCLUDE (name)
//	                   ERROR: inverted indexes don't support stored columns
//	CREATE INDEX i5 ON a USING GIST (geo) INCLUDE (name)
//	                   ERROR: inverted indexes don't support stored columns
//
// The payload is stored rather than swallowed -- SHOW CREATE TABLE reports
// `INDEX i1 (email ASC) STORING (name)` -- and it reads back through
// pg_index.indnkeyatts and pg_get_indexdef exactly as PostgreSQL's does, so no
// reader arm is needed for it.
func indexIncludeTargets() []string {
	var targets []string
	for _, dialect := range capability.DefaultDialects() {
		if capability.ForDialect(dialect).Has(capability.IndexCoveringColumns) {
			targets = append(targets, dialect)
		}
	}
	return targets
}

func validateIndexInclude(
	dialect string,
	caps capability.Capabilities,
	indexName, indexType string,
	includeColumns []string,
) error {
	if len(includeColumns) == 0 {
		return nil
	}
	for i, column := range includeColumns {
		if strings.TrimSpace(column) != "" {
			continue
		}
		return &ptaherr.RenderError{
			Dialect: dialect,
			Err:     ptaherr.ErrInvalidSchemaDiff,
			Message: fmt.Sprintf("index %q has an empty INCLUDE column at position %d", indexName, i+1),
		}
	}
	trimmedIndexType := strings.TrimSpace(indexType)
	if trimmedIndexType != indexType {
		return &ptaherr.RenderError{
			Dialect: dialect,
			Err:     ptaherr.ErrInvalidSchemaDiff,
			Message: fmt.Sprintf(
				"index %q access method %q has leading or trailing whitespace",
				indexName,
				indexType,
			),
		}
	}

	normalizedDialect := platform.NormalizeDialect(dialect)
	if !caps.Has(capability.IndexCoveringColumns) {
		return &ptaherr.CapabilityError{
			Dialect: dialect,
			Feature: "index INCLUDE columns",
			Err:     ptaherr.ErrUnsupportedFeature,
			Message: fmt.Sprintf(
				"%s does not support INCLUDE columns on index %q; target %s",
				normalizedDialect,
				indexName,
				englishAlternatives(indexIncludeTargets()),
			),
		}
	}

	method := strings.ToUpper(trimmedIndexType)
	allowed, supportedMethods := indexIncludeAccessMethod(normalizedDialect, method, caps)
	if allowed {
		return nil
	}
	return &ptaherr.CapabilityError{
		Dialect: dialect,
		Feature: "index INCLUDE access method",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf(
			"%s INCLUDE columns on index %q require %s; access method %q is not supported",
			normalizedDialect,
			indexName,
			supportedMethods,
			method,
		),
	}
}

// indexIncludeAccessMethod answers whether dialect takes an INCLUDE payload on
// an index of access method, upper-cased, and names the methods it does take
// for the refusal.
func indexIncludeAccessMethod(
	dialect, method string,
	caps capability.Capabilities,
) (allowed bool, supportedMethods string) {
	switch dialect {
	case platform.Postgres:
		allowed = method == "" || method == "BTREE" || method == "GIST" ||
			(method == "SPGIST" && caps.Has(capability.IndexIncludeSPGiST))
		supportedMethods = "the default, BTREE, or GIST access method"
		if caps.Has(capability.IndexIncludeSPGiST) {
			supportedMethods = "the default, BTREE, GIST, or SPGIST access method"
		}
	case platform.YugabyteDB:
		allowed = method == "" || method == "LSM" || method == "BTREE"
		supportedMethods = "the default, LSM, or BTREE access method"
	case platform.CockroachDB:
		// GIST is not a spatial arm waiting to be added: CockroachDB answers
		// `inverted indexes don't support stored columns` for GIN and GIST
		// alike, because GIST is how it spells an inverted index. HASH is not
		// an access method there at all -- `unimplemented: this syntax` -- so
		// refusing it here gives the same answer the server would.
		allowed = method == "" || method == "BTREE"
		supportedMethods = "the default or BTREE access method"
	case platform.SQLServer:
		// The default and BTREE both render a nonclustered rowstore index,
		// which takes INCLUDE. A clustered index is refused here because the
		// server refuses it: `Cannot specify included columns for a clustered
		// index` (Msg 10601, measured on 16.0.4295.3 and 17.0.5005.3). A method
		// the render reports as lost is refused too, so the payload never rides
		// on a declaration the render discards.
		allowed = method == "" || method == "BTREE"
		supportedMethods = "the default or BTREE access method"
	default:
		// A target whose capability set carries the key and has no arm here
		// is refused rather than waved through: which access methods take a
		// payload is a per-engine fact this switch has to be told.
		supportedMethods = "an access method this renderer knows for it"
	}
	return allowed, supportedMethods
}

// constraintIncludeTargets names the dialects that attach an INCLUDE payload to
// the constraint kind carrying it, and returns nil for a kind that carries none.
//
// This is deliberately NOT validateIndexInclude's set. The two questions have
// different answers on two dialects, and each cell below is one CREATE TABLE
// against a live server, measured 2026-08-30, paired with a control that drops
// only the INCLUDE clause so a refusal cannot be the rest of the statement:
//
//	dialect                  UNIQUE ... INCLUDE            PRIMARY KEY ... INCLUDE
//	postgres 18              kept                          kept
//	yugabytedb 2026.1.0.0    kept                          kept
//	cockroachdb v26.3.1      kept, as UNIQUE INDEX          ERROR: at or near
//	                         ... STORING (name)             "include": syntax error
//	mysql 26.7               ERROR 1064 syntax             ERROR 1064 syntax
//	mariadb 12.3             ERROR 1064 syntax             ERROR 1064 syntax
//	sqlserver 2025           Msg 102 syntax                Msg 102 syntax
//	oracle 23.9              ORA-03075 unexpected item     ORA-03075
//	                         INCLUDE in an out-of-line
//	                         constraint
//	sqlite 3.51              near "INCLUDE": syntax error  near "INCLUDE": syntax error
//	clickhouse 26.7          no UNIQUE constraint at all (Expected one of: CHECK, ASSUME)
//
// One row is worth reading twice, because copying the index set would get it
// wrong: CockroachDB takes the payload on an index and on a UNIQUE constraint,
// where it is a synonym for STORING, and refuses it on a primary key.
//
// ClickHouse is in neither list. It has no UNIQUE constraint, and its renderer
// refuses one with or without a payload.
func constraintIncludeTargets(constraintKind string) []string {
	switch constraintKind {
	case ast.UniqueConstraint.String():
		return []string{platform.Postgres, platform.YugabyteDB, platform.CockroachDB}
	case ast.PrimaryKeyConstraint.String():
		return []string{platform.Postgres, platform.YugabyteDB}
	default:
		return nil
	}
}

// validateConstraintInclude refuses an INCLUDE payload the target cannot attach
// to the constraint carrying it.
//
// Without it the clause was dropped in silence on five dialects and the render
// exited 0, so an author who asked for a covering constraint was handed one that
// covers nothing and told nothing (stokaro/ptah#2538). The MySQL-family planner
// already refused the same shape when it reached a migration; this is the check
// at the point a declaration meets a target, which is every producer rather than
// that one path.
func validateConstraintInclude(
	dialect, constraintKind, constraintName string,
	includeColumns []string,
) error {
	if len(includeColumns) == 0 {
		return nil
	}
	for i, column := range includeColumns {
		if strings.TrimSpace(column) != "" {
			continue
		}
		return &ptaherr.RenderError{
			Dialect: dialect,
			Err:     ptaherr.ErrInvalidSchemaDiff,
			Message: fmt.Sprintf(
				"%s constraint %q has an empty INCLUDE column at position %d",
				constraintKind,
				constraintName,
				i+1,
			),
		}
	}

	targets := constraintIncludeTargets(constraintKind)
	if len(targets) == 0 {
		return &ptaherr.RenderError{
			Dialect: dialect,
			Err:     ptaherr.ErrInvalidSchemaDiff,
			Message: fmt.Sprintf(
				"%s constraint %q carries INCLUDE columns; only a PRIMARY KEY or UNIQUE constraint can",
				constraintKind,
				constraintName,
			),
		}
	}

	normalizedDialect := platform.NormalizeDialect(dialect)
	if slices.Contains(targets, normalizedDialect) {
		return nil
	}
	return &ptaherr.CapabilityError{
		Dialect: dialect,
		Feature: "constraint INCLUDE columns",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf(
			"%s does not support INCLUDE columns on %s constraint %q; target %s",
			normalizedDialect,
			constraintKind,
			constraintName,
			englishAlternatives(targets),
		),
	}
}

// englishAlternatives renders a target list the way the refusal messages read
// them out, deriving the sentence from the allowed set so the two cannot drift.
func englishAlternatives(names []string) string {
	switch len(names) {
	case 0:
		return ""
	case 1:
		return names[0]
	case 2:
		return names[0] + " or " + names[1]
	default:
		return strings.Join(names[:len(names)-1], ", ") + ", or " + names[len(names)-1]
	}
}

// validateDeclaredConstraintIncludes runs the same refusal over a whole
// declaration, before any statement is emitted.
//
// It is not redundant with the AST check in prepareConstraintNode, and what it
// alone catches was established by deleting this call and seeing which tests
// reddened rather than by reasoning about the call graph:
//
//   - a payload on a kind that cannot carry one. FromConstraint builds a CHECK,
//     FOREIGN KEY or EXCLUDE node without copying IncludeColumns, so the payload
//     is already gone by the time a node exists and the AST gate has nothing to
//     refuse.
//   - a table-carried primary key with no declared name, which reaches the AST
//     gate as "" and produces a sentence naming nothing. Here the table is still
//     in hand, so the refusal can say which one.
//
// Everything else is caught by both, which is the same overlap
// validateDeclaredIndexIncludes has with validateIndexInclude.
func validateDeclaredConstraintIncludes(dialect string, database *schemamodel.Database) error {
	for _, table := range database.Tables {
		if err := validateConstraintInclude(
			dialect,
			ast.PrimaryKeyConstraint.String(),
			declaredPrimaryKeyName(table),
			table.PrimaryKeyInclude,
		); err != nil {
			return err
		}
	}
	for _, constraint := range database.Constraints {
		if err := validateConstraintInclude(
			dialect,
			strings.ToUpper(strings.TrimSpace(constraint.Type)),
			constraint.Name,
			constraint.IncludeColumns,
		); err != nil {
			return err
		}
	}
	return nil
}

// declaredPrimaryKeyName answers what a refusal should call a table's primary
// key. A declaration that named the constraint is reported by that name; one
// that did not is reported by the table it belongs to, because "" in the middle
// of a sentence names nothing.
func declaredPrimaryKeyName(table schemamodel.Table) string {
	if name := strings.TrimSpace(table.PrimaryKeyName); name != "" {
		return name
	}
	return table.QualifiedName()
}

func makeMySQLForeignKeyTableEnginesExplicit(database *schemamodel.Database, dialect string) {
	normalizedDialect := platform.NormalizeDialect(dialect)
	if normalizedDialect != platform.MySQL && normalizedDialect != platform.MariaDB {
		return
	}

	participants := mysqlForeignKeyTableParticipants(*database, identifier.ForDialect(normalizedDialect).DefaultSchema)
	for i := range database.Tables {
		table := &database.Tables[i]
		if _, participates := participants[table.QualifiedName()]; !participates {
			continue
		}
		engine, overridden := configuredTableEngine(*table, normalizedDialect)
		if strings.TrimSpace(engine) != "" {
			continue
		}
		if overridden {
			table.Overrides = maps.Clone(table.Overrides)
			table.Overrides[normalizedDialect] = maps.Clone(table.Overrides[normalizedDialect])
			table.Overrides[normalizedDialect]["engine"] = "InnoDB"
			continue
		}
		options, _, err := schemaext.FacetAs[*mysqlschema.DesiredTable](table.Facets, mysqlschema.TableKind)
		if err != nil || options == nil {
			table.Engine = "InnoDB"
			continue
		}
		explicit := *options
		explicit.Engine = "InnoDB"
		if facets, err := table.Facets.Replace(&explicit); err == nil {
			table.Facets = facets
		}
	}
}

// mysqlForeignKeyTableParticipants names the described tables a foreign key
// joins. A key into another database has a participant this description does
// not hold, and whose engine it cannot set; the server refuses the key if that
// table is not InnoDB. defaultSchema is the dialect's, as [referencedTable]
// reads it.
func mysqlForeignKeyTableParticipants(database schemamodel.Database, defaultSchema string) map[string]struct{} {
	participants := make(map[string]struct{})
	add := func(table *schemamodel.Table) {
		if table != nil {
			participants[table.QualifiedName()] = struct{}{}
		}
	}
	fields := schemaprep.FieldsWithEmbeddedMaterializations(&database)
	for _, field := range fields {
		if field.Foreign == "" {
			continue
		}
		owner := tableByStructName(database.Tables, field.StructName)
		if owner == nil {
			continue
		}
		add(owner)
		add(referencedTable(
			database.Tables,
			*owner,
			schemaprep.ParseForeignKeyReference(field.Foreign).Table,
			tablelookup.Scope{DefaultSchema: defaultSchema},
		))
	}
	for _, constraint := range database.Constraints {
		if !strings.EqualFold(strings.TrimSpace(constraint.Type), "FOREIGN KEY") {
			continue
		}
		owner := constraintOwnerTable(database.Tables, constraint)
		add(owner)
		add(referencedTable(database.Tables, *owner, constraint.ForeignTable, tablelookup.Scope{DefaultSchema: defaultSchema}))
	}
	return participants
}

// configuredTableEngine is the engine a table declares for dialect: the MySQL
// owner's options once the declaration's properties are decoded, its platform
// override, or the common engine. It reports whether the override states it.
func configuredTableEngine(table schemamodel.Table, dialect string) (string, bool) {
	if options, _, err := schemaext.FacetAs[*mysqlschema.DesiredTable](table.Facets, mysqlschema.TableKind); err == nil && options != nil && options.Engine != "" {
		return options.Engine, false
	}
	if overrides := table.Overrides[dialect]; overrides != nil {
		if engine, found := overrides["engine"]; found {
			return engine, true
		}
	}
	return table.Engine, false
}

func validateFieldForeignKey(field schemamodel.Field, dialect string) error {
	if err := validateForeignKeyReference(field.Foreign); err != nil {
		return &ptaherr.RenderError{
			Dialect: dialect,
			Err:     ptaherr.ErrInvalidSchemaDiff,
			Message: fmt.Sprintf("invalid foreign key on field %q: %s", field.Name, err),
		}
	}
	return nil
}

func validateForeignKeyReference(reference string) error {
	parsed := schemaprep.ParseForeignKeyReference(reference)
	if parsed == nil || strings.TrimSpace(parsed.Table) == "" {
		return fmt.Errorf("malformed reference %q", reference)
	}
	columns := parsed.ReferencedColumns()
	if len(columns) != 1 || strings.TrimSpace(columns[0]) == "" || strings.Contains(columns[0], ",") {
		return fmt.Errorf("reference %q must name exactly one column", reference)
	}
	return nil
}

func validateTableForeignKey(constraint schemamodel.Constraint, dialect string) error {
	localColumns := constraint.Columns
	foreignColumns := constraint.ForeignColumnsOrDefault()
	if strings.TrimSpace(constraint.ForeignTable) == "" || len(localColumns) == 0 || len(foreignColumns) == 0 || len(localColumns) != len(foreignColumns) {
		return &ptaherr.RenderError{
			Dialect: dialect,
			Err:     ptaherr.ErrInvalidSchemaDiff,
			Message: fmt.Sprintf(
				"invalid foreign key constraint %q: %d local columns and %d referenced columns",
				constraint.Name,
				len(localColumns),
				len(foreignColumns),
			),
		}
	}
	return nil
}

func normalizeReferentialActions(
	dialect, onDelete, onUpdate string,
) (normalizedDelete, normalizedUpdate string, err error) {
	normalizedDelete, err = normalizeReferentialAction(dialect, "ON DELETE", onDelete)
	if err != nil {
		return "", "", err
	}
	normalizedUpdate, err = normalizeReferentialAction(dialect, "ON UPDATE", onUpdate)
	if err != nil {
		return "", "", err
	}
	return normalizedDelete, normalizedUpdate, nil
}

func normalizeReferentialAction(dialect, clause, action string) (string, error) {
	action = referentialaction.Spelling(action)
	if action == "" {
		return "", nil
	}
	if !slices.Contains([]string{"NO ACTION", "RESTRICT", "CASCADE", "SET NULL", "SET DEFAULT"}, action) {
		return "", invalidReferentialActionError(dialect, clause, action)
	}

	normalizedDialect := platform.NormalizeDialect(dialect)
	switch normalizedDialect {
	case platform.MySQL, platform.MariaDB:
		if action == "SET DEFAULT" {
			return "", invalidReferentialActionError(dialect, clause, action)
		}
	case platform.SQLServer:
		if action == "RESTRICT" {
			return "NO ACTION", nil
		}
	case platform.Oracle:
		// Oracle has no ON UPDATE clause, and takes CASCADE and SET NULL alone
		// after ON DELETE (measured on 23.26: ORA-02000 and ORA-03001). A key
		// without a clause does what NO ACTION and RESTRICT ask for, so the
		// renderer writes none for them.
		if action == "SET DEFAULT" || clause == "ON UPDATE" && !referentialaction.IsDefault(action) {
			return "", invalidReferentialActionError(dialect, clause, action)
		}
	}
	return action, nil
}

func invalidReferentialActionError(dialect, clause, action string) error {
	return &ptaherr.CapabilityError{
		Dialect: dialect,
		Feature: "foreign key referential actions",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf("%s does not support %s %s", platform.NormalizeDialect(dialect), clause, action),
	}
}

func validateSchemaForeignKeys(
	database schemamodel.Database,
	dialect string,
	caps capability.Capabilities,
	references tablelookup.Scope,
) error {
	materialized := schemaprep.FieldsWithEmbeddedMaterializations(&database)
	validation := foreignKeyValidation{
		keys:          referencedkey.New(database, materialized),
		database:      database,
		dialect:       dialect,
		caps:          caps,
		references:    references,
		fields:        schemamodel.WithParentColumns(database.Tables, materialized),
		explicitNames: make(map[string]map[string]struct{}),
	}
	fieldBindings, err := validation.fieldKeys()
	if err != nil {
		return err
	}
	constraintBindings, err := validation.constraintKeys()
	if err != nil {
		return err
	}
	if platform.NormalizeDialect(dialect) == platform.SQLServer {
		return validateSQLServerCascadeGraph(dialect, append(fieldBindings, constraintBindings...))
	}
	return nil
}

// foreignKeyValidation is what the two halves of validateSchemaForeignKeys
// share: the schema, its target, and the key names the keys already checked
// have taken. The field half runs first, so its keys claim their names first.
type foreignKeyValidation struct {
	keys     *referencedkey.Keys
	database schemamodel.Database
	dialect  string
	caps     capability.Capabilities
	// references is how the target reads the table a key references: the
	// session's search path and catalog collation where a connection
	// reported them ([referenceScope]).
	references    tablelookup.Scope
	fields        []schemamodel.Field
	explicitNames map[string]map[string]struct{}
}

// fieldKeys checks the keys declared on a column, as its foreign attribute.
func (v foreignKeyValidation) fieldKeys() ([]foreignKeyBinding, error) {
	bindings := make([]foreignKeyBinding, 0)
	for _, field := range v.fields {
		if field.Foreign == "" {
			continue
		}
		owner := tableByStructName(v.database.Tables, field.StructName)
		if owner == nil {
			if isEmbeddedHelperStruct(v.database.EmbeddedFields, field.StructName) {
				continue
			}
			return nil, invalidSchemaForeignKeyError(
				v.dialect,
				fmt.Sprintf("field %q has no owning table for struct %q", field.Name, field.StructName),
			)
		}
		if err := reserveExplicitForeignKeyName(v.explicitNames, v.dialect, v.caps, *owner, field.ForeignKeyName); err != nil {
			return nil, invalidSchemaForeignKeyError(v.dialect, err.Error())
		}
		reference := schemaprep.ParseForeignKeyReference(field.Foreign)
		target := referencedTable(v.database.Tables, *owner, reference.Table, v.references)
		if target == nil && referencesUndescribedSchema(v.database, v.dialect, reference.Table, v.references) {
			continue
		}
		if target == nil {
			return nil, invalidSchemaForeignKeyError(
				v.dialect,
				fmt.Sprintf("field %q references unknown table %q", field.Name, reference.Table)+
					sqlident.NamesakeHint(v.dialect, "table", reference.Table, tableNames(v.database.Tables))+
					tablelookup.SessionSchemaHint(v.database.Tables, reference.Table, v.references),
			)
		}
		referencedColumns := reference.ReferencedColumns()
		if err := validateSchemaForeignKeyColumns(
			v.fields,
			v.dialect,
			*owner,
			[]string{field.Name},
			*target,
			referencedColumns,
			field.OnDelete,
			field.OnUpdate,
			schemaext.Facets{},
		); err != nil {
			return nil, err
		}
		if err := v.keys.Check(v.dialect, v.caps, *target, referencedColumns); err != nil {
			return nil, err
		}
		bindings = append(bindings, foreignKeyBinding{
			name:     foreignKeyLabel(field.ForeignKeyName, *owner, []string{field.Name}),
			owner:    owner.QualifiedName(),
			target:   target.QualifiedName(),
			onDelete: field.OnDelete,
			onUpdate: field.OnUpdate,
		})
	}
	return bindings, nil
}

// tableNames lists the name of every table, as the model spells it.
func tableNames(tables []schemamodel.Table) []string {
	names := make([]string, 0, len(tables))
	for _, table := range tables {
		names = append(names, table.Name)
	}
	return names
}

// constraintKeys checks the keys declared as table constraints.
func (v foreignKeyValidation) constraintKeys() ([]foreignKeyBinding, error) {
	bindings := make([]foreignKeyBinding, 0)
	for _, constraint := range v.database.Constraints {
		if !strings.EqualFold(strings.TrimSpace(constraint.Type), "FOREIGN KEY") {
			continue
		}
		owner := constraintOwnerTable(v.database.Tables, constraint)
		if owner == nil {
			return nil, invalidSchemaForeignKeyError(
				v.dialect,
				fmt.Sprintf("constraint %q has no owning table", constraint.Name),
			)
		}
		if err := reserveExplicitForeignKeyName(v.explicitNames, v.dialect, v.caps, *owner, constraint.Name); err != nil {
			return nil, invalidSchemaForeignKeyError(v.dialect, err.Error())
		}
		columns := constraint.ForeignColumnsOrDefault()
		target := referencedTable(v.database.Tables, *owner, constraint.ForeignTable, v.references)
		if target == nil && referencesUndescribedSchema(v.database, v.dialect, constraint.ForeignTable, v.references) {
			continue
		}
		if target == nil {
			return nil, invalidSchemaForeignKeyError(
				v.dialect,
				fmt.Sprintf("constraint %q references unknown table %q", constraint.Name, constraint.ForeignTable)+
					sqlident.NamesakeHint(v.dialect, "table", constraint.ForeignTable, tableNames(v.database.Tables))+
					tablelookup.SessionSchemaHint(v.database.Tables, constraint.ForeignTable, v.references),
			)
		}
		if err := validateSchemaForeignKeyColumns(
			v.fields,
			v.dialect,
			*owner,
			constraint.Columns,
			*target,
			columns,
			constraint.OnDelete,
			constraint.OnUpdate,
			constraint.Facets,
		); err != nil {
			return nil, err
		}
		if err := v.keys.Check(v.dialect, v.caps, *target, columns); err != nil {
			return nil, err
		}
		bindings = append(bindings, foreignKeyBinding{
			name:     foreignKeyLabel(constraint.Name, *owner, constraint.Columns),
			owner:    owner.QualifiedName(),
			target:   target.QualifiedName(),
			onDelete: constraint.OnDelete,
			onUpdate: constraint.OnUpdate,
		})
	}
	return bindings, nil
}

// referencesUndescribedSchema reports whether a foreign key names a table in a
// schema the description holds nothing of, which the renderer writes as
// declared and leaves to the server: the columns and the key it references are
// in the other schema, so there is nothing here to check them against.
// Refusing it as an unknown table would leave `db read`, `schema inspect
// --format sql` and `schema compare` unable to describe a schema holding such a
// key at all. [foreignkeyscope.Outside] decides which keys those are, and the
// comparison asks it too. A table declared without a schema is in the default
// schema of scope, the session's where a connection reported one.
func referencesUndescribedSchema(database schemamodel.Database, dialect, reference string, scope tablelookup.Scope) bool {
	_, outside := foreignkeyscope.Outside(database, dialect, reference, scope.DefaultSchema)
	return outside
}

// validateConstraintTables is [schemaprep.ValidateConstraintTables] for a
// render of the whole schema. Without it a constraint naming no declared table
// is in no CREATE TABLE and the render says nothing: a YAML constraint naming
// ITEMS for items, or a table of another file that was never added to the
// sources. A composite merges its sources before the render, so a table
// another source declares is found.
//
// It belongs to a render of the whole schema alone. A schema validation is
// also asked of a rollback's target, which holds what the plan changes and may
// leave a constraint's table out.
func validateConstraintTables(database schemamodel.Database, dialect string) error {
	if err := schemaprep.ValidateConstraintTables(&database); err != nil {
		return &ptaherr.RenderError{
			Dialect: dialect,
			Err:     fmt.Errorf("%w: %w", ptaherr.ErrInvalidSchemaDiff, err),
			Message: err.Error(),
		}
	}
	return nil
}

func isEmbeddedHelperStruct(embeddedFields []schemamodel.EmbeddedField, structName string) bool {
	for _, embedded := range embeddedFields {
		if embedded.StructName == structName || embedded.EmbeddedTypeName == structName {
			return true
		}
	}
	return false
}

func reserveExplicitForeignKeyName(
	reserved map[string]map[string]struct{},
	dialect string,
	caps capability.Capabilities,
	table schemamodel.Table,
	name string,
) error {
	if name == "" {
		return nil
	}
	if err := validateExplicitForeignKeyName(dialect, name); err != nil {
		return err
	}
	scope := schemaprep.ForeignKeyNameScope(table, dialect, caps)
	normalizedName := schemaprep.ForeignKeyNameKey(name, dialect)
	if reserved[scope] == nil {
		reserved[scope] = make(map[string]struct{})
	}
	if _, duplicate := reserved[scope][normalizedName]; duplicate {
		return fmt.Errorf("foreign-key name %q is duplicated in %s", name, scope)
	}
	reserved[scope][normalizedName] = struct{}{}
	return nil
}

// validateExplicitForeignKeyName refuses a name the target would reject or
// truncate.
//
// The limit and its unit come from [capability.Identifiers] rather than from a
// dialect switch here. The switch this replaced carried the numbers 63, 64 and
// 128 and, more importantly, carried the byte-versus-character rule that
// decides whether a multibyte name fits.
//
// That removes this file's copy of the rule. One other remains:
// internal/schemaprep carries its own three-arm switch because it
// truncates a generated name to fit rather than refusing it, and the truncation
// needs a budget in the limit's unit that IdentifierLimit does not expose. Its
// predicate agrees with capability.Identifiers today — 144 verdicts across
// every boundary shape, zero disagreements — so what remains is a drift hazard
// rather than a wrong answer. Do not add a third copy.
func validateExplicitForeignKeyName(dialect, name string) error {
	normalizedDialect := platform.NormalizeDialect(dialect)
	limit := capability.Identifiers(normalizedDialect)
	if !limit.Exceeds(name) {
		return nil
	}
	return fmt.Errorf("foreign-key name %q exceeds the %s identifier limit of %s", name, normalizedDialect, limit)
}

type foreignKeyBinding struct {
	// name is the foreign key as a refusal names it: its name, or its table
	// and columns where the declaration gives it none.
	name     string
	owner    string
	target   string
	onDelete string
	onUpdate string
}

func validateSchemaForeignKeyColumns(
	fields []schemamodel.Field,
	dialect string,
	owner schemamodel.Table,
	localColumns []string,
	target schemamodel.Table,
	referencedColumns []string,
	onDelete,
	onUpdate string,
	facets schemaext.Facets,
) error {
	if err := validateForeignKeyColumnLists(localColumns, referencedColumns); err != nil {
		return invalidSchemaForeignKeyError(dialect, err.Error())
	}
	if schemamodel.ColumnsComeFromElsewhere(fields, owner) || schemamodel.ColumnsComeFromElsewhere(fields, target) {
		return nil
	}
	if missing := firstMissingTableColumn(dialect, fields, owner, localColumns); missing != "" {
		return invalidSchemaForeignKeyError(
			dialect,
			fmt.Sprintf("table %q has no local foreign-key column %q", owner.QualifiedName(), missing),
		)
	}
	if missing := firstMissingTableColumn(dialect, fields, target, referencedColumns); missing != "" {
		return invalidSchemaForeignKeyError(
			dialect,
			fmt.Sprintf("referenced table %q has no column %q", target.QualifiedName(), missing),
		)
	}
	if err := validateForeignKeyTableStorage(dialect, owner, target); err != nil {
		return err
	}
	for i, localColumn := range localColumns {
		localField := tableColumn(dialect, fields, owner, localColumn)
		referencedField := tableColumn(dialect, fields, target, referencedColumns[i])
		if err := validateForeignKeyColumnCompatibility(
			dialect,
			owner,
			localField,
			target,
			referencedField,
			onDelete,
			onUpdate,
			facets,
		); err != nil {
			return err
		}
	}
	return nil
}

func validateForeignKeyTableStorage(dialect string, owner, target schemamodel.Table) error {
	normalizedDialect := platform.NormalizeDialect(dialect)
	if normalizedDialect != platform.MySQL && normalizedDialect != platform.MariaDB {
		return nil
	}
	for _, table := range []schemamodel.Table{owner, target} {
		engine := effectiveTableEngine(table, normalizedDialect)
		if !strings.EqualFold(engine, "InnoDB") {
			return invalidSchemaForeignKeyError(
				dialect,
				fmt.Sprintf(
					"table %q uses storage engine %q; %s foreign keys require InnoDB",
					table.QualifiedName(),
					engine,
					normalizedDialect,
				),
			)
		}
	}
	return nil
}

func effectiveTableEngine(table schemamodel.Table, dialect string) string {
	configured, _ := configuredTableEngine(table, dialect)
	engine := strings.TrimSpace(configured)
	if engine == "" {
		return "InnoDB"
	}
	return engine
}

func validateForeignKeyColumnCompatibility(
	dialect string,
	owner schemamodel.Table,
	local schemamodel.Field,
	target schemamodel.Table,
	referenced schemamodel.Field,
	onDelete,
	onUpdate string,
	facets schemaext.Facets,
) error {
	normalizedDialect := platform.NormalizeDialect(dialect)
	local = schemaprep.EffectiveFieldForPlatform(local, normalizedDialect)
	referenced = schemaprep.EffectiveFieldForPlatform(referenced, normalizedDialect)
	if err := validateForeignKeyNullability(dialect, owner, local, onDelete, onUpdate, facets); err != nil {
		return err
	}

	if normalizedDialect == platform.SQLite {
		return nil
	}
	if normalizedDialect == platform.MySQL || normalizedDialect == platform.MariaDB {
		if err := validateMySQLFamilyGeneratedForeignKey(
			dialect,
			owner,
			local,
			target,
			referenced,
			onDelete,
			onUpdate,
		); err != nil {
			return err
		}
	}
	localType := normalizeForeignKeyColumnType(local.Type, normalizedDialect)
	referencedType := normalizeForeignKeyColumnType(referenced.Type, normalizedDialect)
	if localType == "" || referencedType == "" ||
		!foreignKeyColumnTypesCompatible(localType, referencedType, normalizedDialect) {
		return incompatibleForeignKeyColumnTypesError(dialect, owner, local, target, referenced)
	}
	if normalizedDialect == platform.MySQL || normalizedDialect == platform.MariaDB {
		if mysqlForeignKeyTypeUsesCharset(localType) || mysqlForeignKeyTypeUsesCharset(referencedType) {
			if err := validateMySQLForeignKeyTextMetadata(
				dialect,
				owner,
				local,
				target,
				referenced,
			); err != nil {
				return err
			}
		}
		if mysqlForeignKeyTypeBase(localType) == "ENUM" && !slices.Equal(local.Enum, referenced.Enum) {
			return incompatibleForeignKeyColumnTypesError(dialect, owner, local, target, referenced)
		}
	}
	return nil
}

func incompatibleForeignKeyColumnTypesError(
	dialect string,
	owner schemamodel.Table,
	local schemamodel.Field,
	target schemamodel.Table,
	referenced schemamodel.Field,
) error {
	return invalidSchemaForeignKeyError(
		dialect,
		fmt.Sprintf(
			"foreign-key columns %q.%q (%s) and %q.%q (%s) have incompatible types",
			owner.QualifiedName(),
			local.Name,
			local.Type,
			target.QualifiedName(),
			referenced.Name,
			referenced.Type,
		),
	)
}

func validateMySQLFamilyGeneratedForeignKey(
	dialect string,
	owner schemamodel.Table,
	local schemamodel.Field,
	target schemamodel.Table,
	referenced schemamodel.Field,
	onDelete,
	onUpdate string,
) error {
	desired := local.GeneratedExpression != "" || referenced.GeneratedExpression != ""
	if !desired {
		return nil
	}
	normalizedDialect := platform.NormalizeDialect(dialect)
	if normalizedDialect == platform.MariaDB ||
		!generatedForeignKeyColumnsAreStored(local, referenced) {
		return invalidSchemaForeignKeyError(
			dialect,
			fmt.Sprintf(
				"generated columns cannot participate in portable %s foreign keys: %q.%q references %q.%q",
				normalizedDialect,
				owner.QualifiedName(),
				local.Name,
				target.QualifiedName(),
				referenced.Name,
			),
		)
	}
	if slices.Contains([]string{"CASCADE", "SET NULL", "SET DEFAULT"}, onUpdate) ||
		slices.Contains([]string{"SET NULL", "SET DEFAULT"}, onDelete) {
		return invalidSchemaForeignKeyError(
			dialect,
			fmt.Sprintf(
				"stored generated foreign-key columns do not support ON DELETE %s ON UPDATE %s",
				referentialActionOrDefault(onDelete),
				referentialActionOrDefault(onUpdate),
			),
		)
	}
	return nil
}

func generatedForeignKeyColumnsAreStored(fields ...schemamodel.Field) bool {
	for _, field := range fields {
		if field.GeneratedExpression == "" {
			continue
		}
		kind := strings.ToUpper(strings.TrimSpace(field.GeneratedKind))
		if kind != "STORED" {
			return false
		}
	}
	return true
}

func referentialActionOrDefault(action string) string {
	if action == "" {
		return "NO ACTION"
	}
	return action
}

func validateMySQLForeignKeyTextMetadata(
	dialect string,
	owner schemamodel.Table,
	local schemamodel.Field,
	target schemamodel.Table,
	referenced schemamodel.Field,
) error {
	localColumnCharset, _, err := mysqlrender.ColumnClauses(local.Facets)
	if err != nil {
		return err
	}
	referencedColumnCharset, _, err := mysqlrender.ColumnClauses(referenced.Facets)
	if err != nil {
		return err
	}
	localCharset := effectiveColumnMetadata(localColumnCharset, effectiveTableMetadata(owner, dialect, "charset"))
	referencedCharset := effectiveColumnMetadata(
		referencedColumnCharset,
		effectiveTableMetadata(target, dialect, "charset"),
	)
	if localCharset != "" && referencedCharset != "" && localCharset != referencedCharset {
		return incompatibleForeignKeyTextMetadataError(
			dialect,
			"character sets",
			owner,
			local,
			localCharset,
			target,
			referenced,
			referencedCharset,
		)
	}
	localCollation := effectiveColumnMetadata(local.Collate, effectiveTableMetadata(owner, dialect, "collate"))
	referencedCollation := effectiveColumnMetadata(
		referenced.Collate,
		effectiveTableMetadata(target, dialect, "collate"),
	)
	if localCollation != "" && referencedCollation != "" && localCollation != referencedCollation {
		return incompatibleForeignKeyTextMetadataError(
			dialect,
			"collations",
			owner,
			local,
			localCollation,
			target,
			referenced,
			referencedCollation,
		)
	}
	return nil
}

func effectiveTableMetadata(table schemamodel.Table, dialect, key string) string {
	value := ""
	if options, _, err := schemaext.FacetAs[*mysqlschema.DesiredTable](table.Facets, mysqlschema.TableKind); err == nil && options != nil {
		value = options.Charset
	}
	if key == "collate" {
		value = table.Collate
	}
	if overrides := table.Overrides[platform.NormalizeDialect(dialect)]; overrides != nil {
		if override, found := overrides[key]; found {
			value = override
		}
	}
	return value
}

func effectiveColumnMetadata(columnValue, tableValue string) string {
	value := strings.TrimSpace(columnValue)
	if value == "" {
		value = strings.TrimSpace(tableValue)
	}
	value = strings.ToLower(value)
	if value == "utf8" || strings.HasPrefix(value, "utf8_") {
		return "utf8mb3" + strings.TrimPrefix(value, "utf8")
	}
	return value
}

func incompatibleForeignKeyTextMetadataError(
	dialect,
	metadata string,
	owner schemamodel.Table,
	local schemamodel.Field,
	localValue string,
	target schemamodel.Table,
	referenced schemamodel.Field,
	referencedValue string,
) error {
	return invalidSchemaForeignKeyError(
		dialect,
		fmt.Sprintf(
			"foreign-key columns %q.%q and %q.%q have incompatible %s %q and %q",
			owner.QualifiedName(),
			local.Name,
			target.QualifiedName(),
			referenced.Name,
			metadata,
			localValue,
			referencedValue,
		),
	)
}

func normalizeForeignKeyColumnType(fieldType, dialect string) string {
	normalized := strings.ToUpper(strings.Join(strings.Fields(fieldType), " "))
	normalized = strings.TrimSpace(strings.ReplaceAll(normalized, " AUTO_INCREMENT", ""))
	unsigned := strings.Contains(normalized, " UNSIGNED") || strings.Contains(normalized, " ZEROFILL")
	normalized = strings.TrimSpace(strings.ReplaceAll(normalized, " UNSIGNED", ""))
	normalized = strings.TrimSpace(strings.ReplaceAll(normalized, " ZEROFILL", ""))
	normalized = normalizeForeignKeyColumnTypeAlias(normalized, dialect)
	if unsigned {
		normalized += " UNSIGNED"
	}
	return normalized
}

func normalizeForeignKeyColumnTypeAlias(fieldType, dialect string) string {
	if dialect == platform.MySQL || dialect == platform.MariaDB {
		if fieldType == "BOOL" || fieldType == "BOOLEAN" {
			return "TINYINT"
		}
		fieldType = stripMySQLIntegerDisplayWidth(fieldType)
	}
	switch {
	case strings.HasPrefix(fieldType, "CHARACTER VARYING("):
		return "VARCHAR" + strings.TrimPrefix(fieldType, "CHARACTER VARYING")
	case strings.HasPrefix(fieldType, "CHARACTER("):
		return "CHAR" + strings.TrimPrefix(fieldType, "CHARACTER")
	case strings.HasPrefix(fieldType, "DECIMAL("):
		return "NUMERIC" + strings.TrimPrefix(fieldType, "DECIMAL")
	}
	switch fieldType {
	case "SMALLSERIAL", "SERIAL2", "INT2":
		return "SMALLINT"
	case "SERIAL", "SERIAL4", "INT", "INT4":
		return "INTEGER"
	case "BIGSERIAL", "SERIAL8", "INT8":
		return "BIGINT"
	case "CHARACTER VARYING":
		return "VARCHAR"
	case "CHARACTER":
		return "CHAR"
	case "DECIMAL":
		return "NUMERIC"
	default:
		return fieldType
	}
}

func foreignKeyColumnTypesCompatible(localType, referencedType, dialect string) bool {
	if localType == referencedType {
		return !mysqlFamilyForeignKeyTypeUnsupported(localType, dialect)
	}
	target, _ := platform.Lookup(dialect)
	switch target.Comparison.ForeignKeyTypeComparison {
	case "postgres":
		local, referenced := postgresForeignKeyTypeFamily(localType), postgresForeignKeyTypeFamily(referencedType)
		return local != "" && (local == referenced || local == "integer" && referenced == "NUMERIC")
	case "integer-width":
		return postgresForeignKeyTypeFamily(localType) == "integer" && postgresForeignKeyTypeFamily(referencedType) == "integer"
	case "oracle":
		local, _, _ := strings.Cut(localType, "(")
		referenced, _, _ := strings.Cut(referencedType, "(")
		return local == referenced && slices.Contains([]string{"VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR", "NUMBER"}, local)
	}
	if dialect != platform.MySQL && dialect != platform.MariaDB {
		return false
	}
	if mysqlFamilyForeignKeyTypeUnsupported(localType, dialect) ||
		mysqlFamilyForeignKeyTypeUnsupported(referencedType, dialect) {
		return false
	}
	return mysqlStringTypeFamily(localType) != "" &&
		mysqlStringTypeFamily(localType) == mysqlStringTypeFamily(referencedType)
}

// postgresForeignKeyTypeFamily recognizes comparable types whose declarations
// need not be identical. PostgreSQL's integer equality operators compare all
// integer widths; varchar length modifiers do not change its equality type.
// This does not infer a cast between unrelated or user-defined types.
func postgresForeignKeyTypeFamily(fieldType string) string {
	if slices.Contains([]string{"SMALLINT", "INTEGER", "BIGINT"}, fieldType) {
		return "integer"
	}
	base, modifier, hasModifier := strings.Cut(fieldType, "(")
	if hasModifier {
		_, suffix, ok := strings.Cut(modifier, ")")
		if !ok {
			return ""
		}
		base = strings.TrimSpace(base) + suffix
	}
	switch base {
	case "VARCHAR", "TEXT":
		return "text"
	case "TIMESTAMP WITHOUT TIME ZONE", "TIME WITHOUT TIME ZONE":
		return strings.TrimSuffix(base, " WITHOUT TIME ZONE")
	case "TIMESTAMP WITH TIME ZONE", "TIME WITH TIME ZONE":
		return strings.TrimSuffix(base, " WITH TIME ZONE") + "TZ"
	case "NUMERIC", "CHAR", "TIMESTAMP", "TIMESTAMPTZ", "TIME", "TIMETZ", "BIT", "BIT VARYING":
		return base
	}
	return ""
}

func mysqlStringTypeFamily(fieldType string) string {
	base := mysqlForeignKeyTypeBase(fieldType)
	if slices.Contains([]string{"CHAR", "VARCHAR", "BINARY", "VARBINARY"}, base) {
		return base
	}
	return ""
}

func mysqlForeignKeyTypeUsesCharset(fieldType string) bool {
	return slices.Contains([]string{
		"CHAR", "VARCHAR", "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT", "ENUM", "SET",
	}, mysqlForeignKeyTypeBase(fieldType))
}

func mysqlForeignKeyTypeBase(fieldType string) string {
	base, _, _ := strings.Cut(fieldType, "(")
	return strings.TrimSuffix(base, " UNSIGNED")
}

func mysqlFamilyForeignKeyTypeUnsupported(fieldType, dialect string) bool {
	if dialect != platform.MySQL && dialect != platform.MariaDB {
		return false
	}
	base := mysqlForeignKeyTypeBase(fieldType)
	return slices.Contains([]string{
		"TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT",
		"TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB", "JSON",
	}, base)
}

func stripMySQLIntegerDisplayWidth(fieldType string) string {
	for _, integerType := range []string{"TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT"} {
		prefix := integerType + "("
		if strings.HasPrefix(fieldType, prefix) && strings.HasSuffix(fieldType, ")") {
			return integerType
		}
	}
	return fieldType
}

func tableColumn(dialect string, fields []schemamodel.Field, table schemamodel.Table, column string) schemamodel.Field {
	key := identifier.ForDialect(dialect).ColumnIdentityKey
	for _, field := range fields {
		if field.StructName == table.StructName && key(field.Name) == key(column) {
			return field
		}
	}
	return schemamodel.Field{}
}

func firstMissingTableColumn(dialect string, fields []schemamodel.Field, table schemamodel.Table, columns []string) string {
	available := make(map[string]struct{})
	key := identifier.ForDialect(dialect).ColumnIdentityKey
	for _, field := range fields {
		if field.StructName == table.StructName {
			available[key(field.Name)] = struct{}{}
		}
	}
	for _, column := range columns {
		if _, found := available[key(column)]; !found {
			return column
		}
	}
	return ""
}

func tableByStructName(tables []schemamodel.Table, structName string) *schemamodel.Table {
	for i := range tables {
		if tables[i].StructName == structName {
			return &tables[i]
		}
	}
	return nil
}

func constraintOwnerTable(tables []schemamodel.Table, constraint schemamodel.Constraint) *schemamodel.Table {
	for i := range tables {
		if schemaprep.ConstraintBelongsToTable(constraint, tables[i]) {
			return &tables[i]
		}
	}
	return nil
}

// referencedTable finds the declared table reference names from owner, as
// the target reads it under scope ([tablelookup.ResolveReference]).
func referencedTable(tables []schemamodel.Table, owner schemamodel.Table, reference string, scope tablelookup.Scope) *schemamodel.Table {
	resolved := tablelookup.ResolveReference(tables, owner, reference, scope)
	for i := range tables {
		if tables[i].QualifiedName() == resolved {
			return &tables[i]
		}
	}
	return nil
}

// referenceScope is how dialect reads the table a foreign key references:
// along the search path, and under the catalog collation, that identifiers
// states where a connection reported them, and as the dialect reads it
// offline where identifiers states no default schema and no path. A SQL
// Server user whose default schema is app reads REFERENCES u as app.u where
// app holds u, which the offline default schema dbo would refuse.
func referenceScope(dialect string, identifiers identifier.Semantics) tablelookup.Scope {
	if identifiers.DefaultSchema == "" && len(identifiers.SearchPath) == 0 {
		return tablelookup.ScopeOf(dialect, "")
	}
	return tablelookup.SessionScopeOf(dialect, identifiers)
}

func invalidSchemaForeignKeyError(dialect, message string) error {
	return &ptaherr.RenderError{
		Dialect: dialect,
		Err:     ptaherr.ErrInvalidSchemaDiff,
		Message: "invalid foreign key: " + message,
	}
}

// foreignKeyLabel names a foreign key of owner over columns in a refusal.
func foreignKeyLabel(name string, owner schemamodel.Table, columns []string) string {
	if name != "" {
		return fmt.Sprintf("%q", name)
	}
	return fmt.Sprintf("the unnamed key on %q (%s)", owner.QualifiedName(), strings.Join(columns, ", "))
}

// cascadeStep is one foreign key of a cascade: a change of the table the key
// references reaches table, which holds the key.
type cascadeStep struct {
	table string
	key   string
}

func validateSQLServerCascadeGraph(dialect string, bindings []foreignKeyBinding) error {
	deleteGraph := make(map[string][]cascadeStep)
	updateGraph := make(map[string][]cascadeStep)
	for _, binding := range bindings {
		step := cascadeStep{table: binding.owner, key: binding.name}
		if isCascadingReferentialAction(binding.onDelete) {
			deleteGraph[binding.target] = append(deleteGraph[binding.target], step)
		}
		if isCascadingReferentialAction(binding.onUpdate) {
			updateGraph[binding.target] = append(updateGraph[binding.target], step)
		}
	}
	if err := validateSQLServerCascadeActionGraph(dialect, "ON DELETE", deleteGraph); err != nil {
		return err
	}
	return validateSQLServerCascadeActionGraph(dialect, "ON UPDATE", updateGraph)
}

func isCascadingReferentialAction(action string) bool {
	return action != "" && action != "NO ACTION"
}

// validateSQLServerCascadeActionGraph refuses a graph in which the cascades of
// one table reach a table twice. The start tables are taken in order, so one
// schema always gives one refusal.
func validateSQLServerCascadeActionGraph(
	dialect,
	clause string,
	graph map[string][]cascadeStep,
) error {
	for _, start := range slices.Sorted(maps.Keys(graph)) {
		// paths holds the steps that reach each table from start.
		paths := map[string][]cascadeStep{start: nil}
		queue := []string{start}
		for len(queue) > 0 {
			current := queue[0]
			queue = queue[1:]
			for _, step := range graph[current] {
				path := append(slices.Clone(paths[current]), step)
				first, reached := paths[step.table]
				if reached {
					return &ptaherr.CapabilityError{
						Dialect: dialect,
						Feature: "SQL Server cascading referential actions",
						Err:     ptaherr.ErrUnsupportedFeature,
						Message: fmt.Sprintf(
							"sqlserver does not allow %s cycles or multiple cascade paths reaching table %q: %s",
							clause, step.table, describeCascades(start, first, path),
						),
					}
				}
				paths[step.table] = path
				queue = append(queue, step.table)
			}
		}
	}
	return nil
}

// describeCascades names the foreign keys of the two paths from start that
// reach one table, from the table where the paths part. first is empty past
// that table for a cycle, whose path returns to the table it left.
func describeCascades(start string, first, second []cascadeStep) string {
	for len(first) > 0 && len(second) > 1 && first[0] == second[0] {
		start, first, second = first[0].table, first[1:], second[1:]
	}
	if len(first) == 0 {
		return fmt.Sprintf("a change of %q comes back to it through %s", start, cascadeKeys(second))
	}
	return fmt.Sprintf("a change of %q reaches it through %s, and through %s", start, cascadeKeys(first), cascadeKeys(second))
}

// cascadeKeys lists the foreign keys of path in the order a change follows
// them.
func cascadeKeys(path []cascadeStep) string {
	keys := make([]string, 0, len(path))
	for _, step := range path {
		keys = append(keys, step.key)
	}
	return strings.Join(keys, " then ")
}

func prepareForeignKeyConstraints(constraints []schemamodel.Constraint, dialect string, caps capability.Capabilities) (bool, error) {
	hasForeignKeys := false
	for i := range constraints {
		constraint := &constraints[i]
		if err := pgtable.ValidateDeleteConstraint(constraint.Type, constraint.Facets); err != nil {
			return false, err
		}
		if !strings.EqualFold(strings.TrimSpace(constraint.Type), "FOREIGN KEY") {
			continue
		}
		hasForeignKeys = true
		if err := validateTableForeignKey(*constraint, dialect); err != nil {
			return false, err
		}
		var err error
		constraint.OnDelete, constraint.OnUpdate, err = normalizeReferentialActions(dialect, constraint.OnDelete, constraint.OnUpdate)
		if err != nil {
			return false, err
		}
		if err := pgtable.ValidateDeleteSelection(
			dialect, caps, constraint.Columns, constraint.OnDelete, constraint.Facets,
		); err != nil {
			return false, err
		}
	}
	return hasForeignKeys, nil
}

func checksSetNullAtWrite(dialect string) bool {
	target, _ := platform.Lookup(dialect)
	return target.Comparison.ForeignKeyChecksSetNullAtWrite
}

func validateForeignKeyNullability(dialect string, owner schemamodel.Table, local schemamodel.Field, onDelete, onUpdate string, facets schemaext.Facets) error {
	setsNull, err := pgtable.DeleteSetsColumnNull(onDelete, facets, local.Name)
	if err != nil {
		return err
	}
	if (onUpdate == "SET NULL" || setsNull) && !local.Nullable && !checksSetNullAtWrite(dialect) {
		return invalidSchemaForeignKeyError(
			dialect,
			fmt.Sprintf(
				"foreign key on %q.%q uses SET NULL but the local column is NOT NULL",
				owner.QualifiedName(),
				local.Name,
			),
		)
	}
	return nil
}
