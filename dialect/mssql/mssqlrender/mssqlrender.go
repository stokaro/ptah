// Package mssqlrender lowers the SQL Server security policy operation to
// T-SQL. It reads only the operation it is handed: no database, no
// comparison. Which statements a change needs is decided once, by
// [mssqldiff.SecurityPolicy.Edit], which the planner reads too.
package mssqlrender

import (
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/dialect/mssql/mssqlast"
	"ptah.run/dialect/mssql/mssqlschema"
	"ptah.run/internal/sqlserverexec"
)

// Handlers returns the owner's render handlers: the security policy operation
// as a statement of its own, on SQL Server only.
func Handlers() []renderer.ExtensionHandler {
	return []renderer.ExtensionHandler{
		renderer.TypedHandler(&mssqlast.SecurityPolicy{}, ast.StatementExtension, validate, render),
	}
}

// Registry returns [Handlers] as a registry.
func Registry() (renderer.Extensions, error) { return renderer.NewExtensions(Handlers()...) }

func validate(ctx renderer.ExtensionContext, value *mssqlast.SecurityPolicy) error {
	if platform.NormalizeDialect(ctx.Target) != platform.SQLServer {
		return renderer.UnsupportedExtension(ctx.Target, mssqlast.SecurityPolicyKind, ast.StatementExtension)
	}
	if err := value.Validate(); err != nil {
		return &ptaherr.RenderError{Dialect: ctx.Target, Err: ptaherr.ErrInvalidSchemaDiff, Message: err.Error()}
	}
	return nil
}

// render writes the statements of one change in the order its edit gives. A
// created policy names its state and schema binding even where they are the
// defaults, so the statement says what the policy is without the reader
// knowing them. Where the declaration wrote no schema for its table, each
// statement that names the table, or the policy that takes its schema, reads
// the schema when it runs ([changeNames]).
func render(_ renderer.ExtensionContext, value *mssqlast.SecurityPolicy) ([]string, error) {
	n := changeNames(value)
	edit := value.Change.Edit()
	var statements []string
	if edit.Drop {
		statements = append(statements, n.statement(func(t *text) {
			t.write("DROP SECURITY POLICY ")
			n.writePolicy(t)
			t.write(";")
		}))
	}
	if edit.Create {
		statements = append(statements, n.statement(func(t *text) { n.create(t, value.Change.After) }))
	}
	if edit.Disable {
		statements = append(statements, n.state("OFF"))
	}
	clauses := make([]predicateClause, 0, len(edit.Drops)+len(edit.Alters)+len(edit.Adds))
	for _, predicate := range edit.Drops {
		clauses = append(clauses, predicateClause{verb: "DROP", predicate: predicate})
	}
	if edit.SeparateDrops && len(clauses) > 0 {
		statements = append(statements, n.alter(clauses))
		clauses = clauses[:0]
	}
	for _, predicate := range edit.Alters {
		clauses = append(clauses, predicateClause{verb: "ALTER", predicate: predicate})
	}
	for _, predicate := range edit.Adds {
		clauses = append(clauses, predicateClause{verb: "ADD", predicate: predicate})
	}
	if len(clauses) > 0 {
		statements = append(statements, n.alter(clauses))
	}
	if edit.Enable {
		statements = append(statements, n.state("ON"))
	}
	return statements, nil
}

// CreateStatement is the CREATE SECURITY POLICY a plan runs to create policy
// under name: every predicate in canonical order, its arguments as declared,
// and the state, schema binding and replication behavior named even where
// they are SQL Server's defaults. A normalization probe runs the same
// statement to ask the server how it stores the declaration. Every name is
// written with its schema, the ones the declaration left out in dbo, where
// a comparison reads them.
func CreateStatement(name mssqlschema.ObjectName, policy *mssqlschema.DesiredSecurityPolicy) string {
	n := names{policy: name}
	return n.statement(func(t *text) { n.create(t, policy) })
}

// text is a statement split at each place the schema the batch reads goes
// ([sqlserverexec.ResolvedSchemaStatement]). A statement with no such place
// is one part.
type text struct{ parts []string }

func (t *text) write(s string) { t.parts[len(t.parts)-1] += s }

// place leaves a place for the schema the batch reads.
func (t *text) place() { t.parts = append(t.parts, "") }

// names writes the policy and the tables of one change. A table the
// declaration wrote without a schema, which its predicates carry in dbo for
// comparison, is written with the schema SQL Server resolves its one-part name
// to when the statement runs, read from table, and so is the policy when the
// declaration wrote no schema for it either. A plan applied by a login whose
// default schema holds the table then binds the table CREATE TABLE [t] beside
// it creates there, not dbo's.
type names struct {
	policy mssqlschema.ObjectName
	// resolvePolicy is true where the policy takes the schema the batch reads.
	resolvePolicy bool
	// resolved holds the tables written with the schema the batch reads, as
	// the predicates name them.
	resolved map[mssqlschema.ObjectName]bool
	// table is the table whose schema the batch reads, one part.
	table string
}

// changeNames reads which names of value take the schema the batch reads:
// the tables of the declared predicates where the declaration wrote no
// schema for them, the table of the first predicate in canonical order
// standing for all of them, and the policy where it wrote none for it either.
// A predicate the database holds on such a table is dropped from the same
// table. A removed policy is named as the read names it.
func changeNames(value *mssqlast.SecurityPolicy) names {
	n := names{policy: mssqlschema.ObjectName{Schema: value.Schema, Name: value.Name}}
	after := value.Change.After
	if after == nil || !after.ResolveTableSchema || len(after.Predicates) == 0 {
		return n
	}
	sorted := mssqlschema.SortedPredicates(after.Predicates)
	n.table, n.resolvePolicy = sorted[0].Table.Name, after.ResolveSchema
	n.resolved = make(map[mssqlschema.ObjectName]bool, len(sorted))
	for _, predicate := range sorted {
		n.resolved[predicate.Table] = true
	}
	return n
}

// statement builds one statement, as a batch that reads the schema where it
// left a place for it.
func (n names) statement(build func(t *text)) string {
	t := &text{parts: []string{""}}
	build(t)
	if len(t.parts) == 1 {
		return t.parts[0]
	}
	return sqlserverexec.ResolvedSchemaStatement{Table: n.table, Parts: t.parts}.Statement()
}

// writePolicy writes the policy's name, in the schema the batch reads where
// the declaration wrote none.
func (n names) writePolicy(t *text) {
	if n.resolvePolicy {
		t.writeResolved(n.policy)
		return
	}
	t.write(n.policy.String())
}

// writeTable writes the name of a predicate's table, in the schema the batch
// reads where the declaration wrote none.
func (n names) writeTable(t *text, table mssqlschema.ObjectName) {
	if n.resolved[table] {
		t.writeResolved(table)
		return
	}
	t.write(table.String())
}

// writeResolved writes name in the schema the batch reads.
func (t *text) writeResolved(name mssqlschema.ObjectName) {
	t.place()
	t.write("." + sqlserverexec.QuoteName(name.Name))
}

// create writes CREATE SECURITY POLICY with every predicate in canonical order
// and every value named.
func (n names) create(t *text, policy *mssqlschema.DesiredSecurityPolicy) {
	enabled, schemaBinding, notForReplication := policy.Resolved()
	t.write("CREATE SECURITY POLICY ")
	n.writePolicy(t)
	for i, predicate := range mssqlschema.SortedPredicates(policy.Predicates) {
		if i > 0 {
			t.write(",")
		}
		t.write("\n    ")
		n.clause(t, predicateClause{verb: "ADD", predicate: predicate})
	}
	t.write(fmt.Sprintf("\n    WITH (STATE = %s, SCHEMABINDING = %s)", onOff[enabled], onOff[schemaBinding]))
	if notForReplication {
		t.write("\n    NOT FOR REPLICATION")
	}
	t.write(";")
}

// state writes the ALTER SECURITY POLICY that turns the policy on or off.
func (n names) state(state string) string {
	return n.statement(func(t *text) {
		t.write("ALTER SECURITY POLICY ")
		n.writePolicy(t)
		t.write(" WITH (STATE = " + state + ");")
	})
}

// alter writes one ALTER SECURITY POLICY of clauses.
func (n names) alter(clauses []predicateClause) string {
	return n.statement(func(t *text) {
		t.write("ALTER SECURITY POLICY ")
		n.writePolicy(t)
		for i, clause := range clauses {
			if i > 0 {
				t.write(",")
			}
			t.write("\n    ")
			n.clause(t, clause)
		}
		t.write(";")
	})
}

// predicateClause is one predicate clause of an ALTER or a CREATE: a verb
// and the predicate it names.
type predicateClause struct {
	verb      string
	predicate mssqlschema.Predicate
}

// clause writes one predicate clause. A DROP names only the slot; ADD and
// ALTER name the invocation too, its arguments as declared.
func (n names) clause(t *text, clause predicateClause) {
	predicate := clause.predicate
	t.write(clause.verb + " " + string(predicate.Type) + " PREDICATE ")
	if clause.verb != "DROP" {
		t.write(predicate.Invocation() + " ")
	}
	t.write("ON ")
	n.writeTable(t, predicate.Table)
	if predicate.Operation != "" {
		t.write(" " + string(predicate.Operation))
	}
}

// onOff spells a switch as a WITH option writes it.
var onOff = map[bool]string{false: "OFF", true: "ON"}
