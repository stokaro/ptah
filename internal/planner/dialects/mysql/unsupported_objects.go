package mysql

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/modelast"
	"ptah.run/internal/mysqlroutine"
	"ptah.run/internal/oracleroutine"
	"ptah.run/internal/tableref"
)

// reportUnsupportedObjects appends the AST nodes for the declared object kinds
// this planner's targets cannot host, so each target's renderer turns them into
// the same named not-supported comment `ptah schema render` already produces.
//
// Without this the two surfaces disagree: `schema render --dialect mysql` on a
// schema declaring a standalone sequence emits
// `-- CREATE SEQUENCE order_number_seq not supported in mysql`, while
// `schema apply --dry-run` against live MySQL 9.7 and live MariaDB 10.11.18
// plans the CREATE TABLE alone and says nothing about it
// (stokaro/ptah#931 items 5 and 8). An extension is the extension owner's,
// and a target that cannot host one says so through the off-target policy.
//
// The nodes carry identity only. Neither renderer emits DDL for these kinds, so
// identity is all they read, and the resulting comments are stripped before
// execution by atlasschema.SplitApplyStatements.
//
// No kind is withheld from a target by name here. Withholding sequences from
// SQL Server answers a renderer that meets a sequence node with a flat
// "CREATE SEQUENCE is not supported" -- false of an engine that has had
// sequences since 2012. That message names Ptah's generator rather than the
// engine, so there is nothing for such a hold-out to protect and the target
// does not decide whether the object is reported (stokaro/ptah#929 item 5).
//
// Roles and functions join sequences because the converter that feeds `render`
// hands both to the renderer for every target, and a plan that says nothing
// about an object `render` names is the same disagreement between the two
// surfaces that #929 is about, pointing the other way.
func (p *Planner) reportUnsupportedObjects(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	result = p.reportUnsupportedSequences(result, diff)
	return p.reportUnsupportedRoutinesAndRoles(result, diff)
}

// reportUnsupportedSequences names the sequences a target in this family cannot
// generate, and stays out of the way of one that can.
//
// The identity-only nodes below render as a named skip comment. A target
// declaring capability.Sequences gets real DDL from planSequences instead,
// which is what makes the key mean what its own doc comment says: a preset may
// claim it only where a path emits, reads back and plans the object
// (stokaro/ptah#1626).
func (p *Planner) reportUnsupportedSequences(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	if p.capabilities().Has(capability.Sequences) {
		return result
	}
	for _, sequence := range diff.SequencesAdded {
		result = append(result, ast.NewCreateSequence(sequence.QualifiedName()))
	}
	for _, sequence := range diff.SequencesModified {
		result = append(result, ast.NewAlterSequence(sequence.SequenceName))
	}
	for _, sequence := range diff.SequencesRemoved {
		result = append(result, ast.NewDropSequence(sequence.QualifiedName()))
	}
	return result
}

// reportUnsupportedRoutinesAndRoles appends the identity-only nodes for the role
// and function kinds these targets do not generate. It is split from
// reportUnsupportedObjects so that adding a kind does not push that function
// past the cyclomatic-complexity gate.
//
// Functions are here only for a target whose capability set declines them. A
// target that declares capability.Functions gets real DDL from
// planFunctions instead, which is what makes the key mean what its own doc
// comment says: a preset may claim it only where a path emits, reads back and
// plans the object.
func (p *Planner) reportUnsupportedRoutinesAndRoles(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	result = p.reportUnsupportedRoles(result, diff)
	result = p.reportUnsupportedAccessControl(result, diff)
	if p.capabilities().Has(capability.Functions) {
		return result
	}
	for _, routine := range diff.FunctionsAdded {
		result = append(result, ast.NewCreateFunction(routine.Name))
	}
	for _, routine := range diff.FunctionsRemoved {
		result = append(result, ast.NewDropFunction(routine.Name))
	}
	for _, routine := range diff.ProceduresRemoved {
		result = append(result, ast.NewDropFunction(routine.Name).SetKind(schemamodel.FunctionKindProcedure))
	}
	return result
}

// reportUnsupportedRoles names the roles a target in this family cannot manage,
// and stays out of the way of one that can.
//
// A target declaring capability.RoleManagement gets real DDL from planRoles
// instead (stokaro/ptah#1698).
func (p *Planner) reportUnsupportedRoles(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	if p.capabilities().Has(capability.RoleManagement) {
		return result
	}
	for _, role := range diff.RolesAdded {
		result = append(result, ast.NewCreateRole(role.Name))
	}
	for _, role := range diff.RolesModified {
		result = append(result, ast.NewAlterRole(role.RoleName))
	}
	for _, role := range diff.RolesRemoved {
		result = append(result, ast.NewDropRole(role.Name))
	}
	return result
}

// reportUnsupportedAccessControl appends the identity-only nodes for grants and
// row-level security, which the renderer answers with a named skip comment.
//
// These two were the last kinds this planner dropped in silence: a declared
// grant or RLS policy produced no statement and no diagnostic, so the
// operator's declared intent disappeared between the schema they wrote and the
// plan they reviewed with nothing saying so (stokaro/ptah#1628). Roles,
// sequences and functions were already reported this way; these follow the same
// path rather than a new one.
//
// The nodes carry identity only. They are not DDL this target can run -- the
// renderer turns each into a comment -- so a privilege list or a policy body
// would be detail nobody reads.
func (p *Planner) reportUnsupportedAccessControl(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	// Outside the gate below, because no target this planner serves has
	// ALTER DEFAULT PRIVILEGES however much of the rest of access control it
	// manages. A target that plans a real GRANT still has nothing to plan here.
	if p.capabilities().Has(capability.RoleManagement) {
		// Grants are planned as real DDL; RLS is not, and the two are split
		// below so a target that manages roles still reports the policy it
		// cannot host.
		return p.reportUnsupportedRowLevelSecurity(result, diff)
	}
	for _, grant := range diff.GrantsAdded {
		result = append(result, ast.NewGrantPrivilege(
			grant.Role, grant.ObjectType, grant.ObjectName, []string{grant.Privilege}))
	}
	for _, grant := range diff.GrantsRemoved {
		result = append(result, ast.NewRevokePrivilege(
			grant.Role, grant.ObjectType, grant.ObjectName, []string{grant.Privilege}))
	}
	return p.reportUnsupportedRowLevelSecurity(result, diff)
}

// reportUnsupportedRowLevelSecurity names the shared row-level security no
// target in this family plans.
//
// It is split from the grants above because the two moved apart: SQL Server
// manages roles and grants (stokaro/ptah#1699). SQL Server's row-level
// security is a security policy its owner plans from feature changes, so a
// shared policy or switch change reaches this planner only from a diff built
// by hand, and is reported like on every other target here.
func (p *Planner) reportUnsupportedRowLevelSecurity(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	for _, table := range diff.RLSEnabledTablesAdded.Names() {
		result = append(result, ast.NewAlterTableEnableRLS(table))
	}
	for _, table := range diff.RLSEnabledTablesRemoved.Names() {
		result = append(result, ast.NewAlterTableDisableRLS(table))
	}
	for _, policy := range diff.RLSPoliciesAdded {
		result = append(result, ast.NewCreatePolicy(policy.PolicyName, policy.TableName))
	}
	for _, policy := range diff.RLSPoliciesModified {
		result = append(result, ast.NewCreatePolicy(policy.PolicyName, policy.TableName))
	}
	for _, policy := range diff.RLSPoliciesRemoved {
		result = append(result, ast.NewDropPolicy(policy.PolicyName, policy.TableName))
	}
	return result
}

// planFunctions plans the create, replace and drop of stored functions for a
// target that hosts them.
//
// A target whose routine CREATE preserves the object and its privileges
// ([descriptor.Dialect.ReplaceRoutineWithoutDrop]) needs only the CREATE.
// Other targets get a separate DROP followed by the full CREATE: MySQL
// answers CREATE OR REPLACE FUNCTION with Error 1064.
//
// The drop is planned rather than rendered inside the CREATE. As the first line
// of VisitCreateFunction it makes one node render two statements, and an
// element of GetOrderedCreateStatements holding two statements is executed as
// one string by the compatibility dev-database path, where the driver's default
// DSN refuses it. Emitting the drop as its own node keeps every element a
// single statement without giving up the replacement.
//
// An ADDED function gets no drop. Nothing of that name is there to replace, and
// an IF EXISTS that makes an unconditional prefix safe hides that distinction
// rather than expressing it.
//
// A target that declines capability.Functions plans nothing here; its named
// skips come from reportUnsupportedRoutinesAndRoles.
func (p *Planner) planFunctions(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	if !p.capabilities().Has(capability.Functions) {
		return result
	}
	// The declaration travels WITH the change, so this renders what it was
	// handed rather than looking the name back up (stokaro/ptah#2315).
	for _, routine := range diff.FunctionsAdded {
		result = append(result, modelast.FromFunction(routine.Function))
	}
	for _, fnDiff := range diff.FunctionsModified {
		fn := fnDiff.Desired
		if fn.Name == "" {
			continue
		}
		changes := strings.Join(slices.Sorted(maps.Keys(fnDiff.Changes)), ", ")
		node := modelast.FromFunction(fn)
		// The two halves of a replacement travel together or not at all.
		//
		// The renderer answers a CREATE FUNCTION whose language this target
		// cannot run with a named skip comment and no DDL. Planning the DROP
		// anyway made `schema apply` execute the drop, create nothing, and
		// report success -- the operator asked for a change and got a deletion.
		// Measured on MySQL 26.7.0 and MariaDB 12.3.2: zero rows in
		// information_schema.ROUTINES afterwards.
		//
		// The CREATE node is still emitted, and that is deliberate: it renders
		// the skip comment, so the plan says which function was left alone
		// instead of silently omitting it. Nothing executable is produced.
		if !p.runsRoutineLanguage(fn.Language) {
			node.SetComment(fmt.Sprintf(
				"Function %s differs (%s) but its language is not one this target runs; "+
					"left unchanged, and NOT dropped", fn.Name, changes))
			result = append(result, node)
			continue
		}
		// The drop half carries the kind for the same reason the removal path
		// does: DROP FUNCTION and DROP PROCEDURE are different statements, and
		// a server answers the wrong one by name. A replacement that dropped a
		// procedure as a function would fail on the drop and leave the old body
		// in place while reporting the plan it did not run.
		//
		// Both halves name the schema the read found the routine in, and both
		// keep the declared spelling of the routine's own name: the
		// comparison paired it with the routine the read found, so it names
		// that routine on this server, and the server stores it on create.
		// The declaration may leave the schema out, and SQL Server resolves an
		// unqualified name in the session's default schema first, which is not
		// dbo for every account. Measured on SQL
		// Server 2025 for an account whose default schema app holds an f of
		// its own, with the comparison pairing a declared f with [dbo].[f]:
		// DROP FUNCTION [f] dropped [app].[f], a routine the plan never named,
		// and CREATE OR ALTER FUNCTION [f] then replaced [dbo].[f]
		// (stokaro/ptah#6786).
		replacement, moved := inHeldSchema(fn, fnDiff)
		if moved {
			node = modelast.FromFunction(replacement)
		}
		// A change confined to the characteristics an ALTER sets is made in
		// place. Dropped and created again, the routine takes the connected
		// account as its definer and loses its grants, and the definer guard
		// refuses a DEFINER routine another account owns.
		if p.altersRoutine(fnDiff) {
			node.AlterCharacteristics = true
			if p.describes() {
				node.SetComment(fmt.Sprintf("Alter %s %s: %s", routineWord(fn), fn.Name, changes))
			}
			result = append(result, node)
			continue
		}
		if p.describes() {
			node.SetComment(fmt.Sprintf("Modify %s %s: %s", routineWord(fn), fn.Name, changes))
		}
		if p.replacesRoutine(fnDiff) {
			drop := ast.NewDropFunction(replacement.Name).
				SetKind(fn.Kind).
				SetIfExists()
			if p.describes() {
				drop.SetComment(fmt.Sprintf("Replace %s %s: %s", routineWord(fn), fn.Name, changes))
			}
			result = append(result, drop)
		}
		result = append(result, node)
	}
	if p.dropsRoutinesLate() {
		// Removed after the tables and the feature objects that may call them;
		// see [Planner.removeRoutines].
		return result
	}
	return p.removeRoutines(result, diff)
}

// removeRoutines drops the functions and procedures the desired schema no
// longer declares. MySQL, MariaDB and Oracle drop them with the other routine
// changes. SQL Server drops them after the tables and the feature objects
// that may call them, since it refuses DROP FUNCTION while a schema-bound
// object, such as a security policy, still references the function (Msg
// 3729, measured on SQL Server 2025); a policy that stops calling one is
// changed in the dependent window before.
func (p *Planner) removeRoutines(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	if !p.capabilities().Has(capability.Functions) {
		return result
	}
	for _, routine := range diff.FunctionsRemoved {
		drop := ast.NewDropFunction(routine.Name).SetIfExists()
		if p.describes() {
			drop.SetComment("WARNING: Ensure no other objects depend on this function")
		}
		result = append(result, drop)
	}
	// The verb has to match the object; the comparator kept the two apart for
	// exactly this statement (stokaro/ptah#1722).
	for _, routine := range diff.ProceduresRemoved {
		drop := ast.NewDropFunction(routine.Name).
			SetKind(schemamodel.FunctionKindProcedure).
			SetIfExists()
		if p.describes() {
			drop.SetComment("WARNING: Ensure no other objects depend on this procedure")
		}
		result = append(result, drop)
	}
	return result
}

// routineWord names the object a plan comment is about, so a comment on a
// procedure does not call it a function.
func routineWord(fn schemamodel.Function) string {
	if fn.IsProcedure() {
		return "procedure"
	}
	return "function"
}

// replacesRoutine reports whether the plan replaces a changed routine by DROP
// and CREATE: the target hosts routines, and the change names the routine it
// declares, in a language this target runs, and its CREATE cannot preserve the
// object in place. [Planner.planFunctions] emits the two statements exactly
// then, and [Planner.replacedRoutines] reads the same
// answer for the privileges the DROP takes, so the statements and the grants
// cannot disagree about a routine.
func (p *Planner) replacesRoutine(change difftypes.FunctionDiff) bool {
	return p.capabilities().Has(capability.Functions) &&
		change.Desired.Name != "" &&
		p.runsRoutineLanguage(change.Desired.Language) &&
		!replaceRoutineWithoutDrop.Get(p.targetDialect()) &&
		!p.altersRoutine(change)
}

// altersRoutine reports whether the plan changes a changed routine in place,
// by ALTER FUNCTION or ALTER PROCEDURE: the target's routine grammar is the
// MySQL family's, and every change is a characteristic such a statement sets
// ([mysqlroutine.AltersInPlace]). [Planner.planFunctions] writes the ALTER
// then, and [Planner.replacesRoutine] answers false for it.
func (p *Planner) altersRoutine(change difftypes.FunctionDiff) bool {
	return p.capabilities().Has(capability.Functions) &&
		change.Desired.Name != "" &&
		p.runsRoutineLanguage(change.Desired.Language) &&
		altersRoutineCharacteristics.Get(p.targetDialect()) &&
		mysqlroutine.AltersInPlace(change.Changes, change.Desired.Security)
}

// altersRoutineCharacteristics is whether the dialect writes routines in the
// MySQL family's compound-statement grammar, whose ALTER FUNCTION and ALTER
// PROCEDURE set the data access, SQL SECURITY and COMMENT in place.
var altersRoutineCharacteristics = descriptortable.New(func(described descriptor.Dialect) bool {
	return described.Grammar.Routines.Body == descriptor.RoutineCompoundStatement
})

// replaceRoutineWithoutDrop keeps the statement choice and the grant
// preservation choice on the same descriptor fact.
var replaceRoutineWithoutDrop = descriptortable.New(func(described descriptor.Dialect) bool {
	return described.ReplaceRoutineWithoutDrop
})

// runsRoutineLanguage reports whether a routine declared in this language
// becomes real DDL on the dialect this planner renders for.
//
// This planner serves four dialects and they do not run the same routine
// language: the MySQL family and SQL Server run SQL, Oracle runs PL/SQL. The
// predicate has to be the one the RENDERER for that dialect uses, because the
// two decide halves of the same replacement -- the planner decides whether the
// DROP is emitted and the renderer decides whether the CREATE is. When they
// disagreed on the MySQL family, an apply executed the drop, created nothing,
// and reported success.
func (p *Planner) runsRoutineLanguage(language string) bool {
	if p.dialect == platform.Oracle {
		return oracleroutine.RunsLanguage(language)
	}
	return mysqlroutine.RunsLanguage(language, externalRoutineLanguages.Get(p.dialect))
}

// externalRoutineLanguages is each dialect's routine languages other than
// SQL, the ExternalLanguages of its [descriptor.RoutineGrammar]; the renderer
// reads the same field.
var externalRoutineLanguages = descriptortable.New(func(described descriptor.Dialect) []string {
	return described.Grammar.Routines.ExternalLanguages
})

// inHeldSchema is fn named in the schema the read found the routine change
// replaces in, from [difftypes.FunctionDiff.CurrentName], with the declared
// spelling of its own name. It reports false, and fn is planned as declared,
// where the read named no schema: a routine of the session's own database, or
// a diff no read produced.
func inHeldSchema(fn schemamodel.Function, change difftypes.FunctionDiff) (schemamodel.Function, bool) {
	held, ok := tableref.Parse(change.CurrentName)
	if !ok || !held.Qualified {
		return fn, false
	}
	declared, ok := tableref.Parse(fn.Name)
	if !ok {
		return fn, false
	}
	fn.Name = tableref.Canonical(held.Schema, declared.Name)
	return fn, true
}
