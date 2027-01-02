// Package schemaprecondition builds the CREATE SCHEMA node a migration plan
// emits before the objects that are declared inside that schema, and refuses a
// database change a planner does not plan.
//
// It exists so that the two planners which emit such a node -- the PostgreSQL
// family's and SQL Server's -- construct it the same way. Both derive the
// schema NAME from the qualified names of the objects they are creating, and
// stopping there leaves everything else the declaration says about the schema
// with nowhere to go: the plan creates a schema and drops the comment the
// author wrote for it, on every run, with the next comparison seeing a schema
// whose comment the declaration has and the database does not
// (stokaro/ptah#2618).
package schemaprecondition

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
)

// Node returns the creation for one schema, carrying what the declaration says
// about it.
//
// name is the schema an added object needs, which is why the node is emitted at
// all; declared is every schema the desired document declares, normally
// [ptah.run/core/difftypes.SchemaDiff.DeclaredSchemas].
// A name no declaration matches yields the bare guarded creation, which is the
// established behavior for a schema reached only through an object's qualifier.
//
// The renderers decide what survives: PostgreSQL writes COMMENT ON SCHEMA, SQL
// Server stores the comment as an extended property with
// sp_addextendedproperty, and the MySQL-family renderer writes DEFAULT
// CHARACTER SET and COLLATE, and ClickHouse writes ENGINE and COMMENT.
// Attaching them all here keeps that decision in one place per dialect rather
// than in the planner.
//
// A name two declarations fold onto yields the bare creation as well. Two
// schemas that compare equal name no one declaration, and attaching one of
// their comments would be a coin toss written into the user's database; the
// schema still gets created, so nothing is lost that was not already ambiguous.
func Node(name string, declared []schemamodel.Schema, semantics identifier.Semantics) *ast.CreateSchemaNode {
	node := &ast.CreateSchemaNode{Name: name, IfNotExists: true}
	match := find(name, declared, semantics)
	if match == nil {
		return node
	}
	node.Comment = match.Comment
	node.Charset = match.Charset
	node.Collate = match.Collate
	node.Engine = match.Engine
	return node
}

// find returns the single declaration naming the same schema as name, or nil.
//
// An exact match wins before any folding, so a document that spells the name
// the way the object's qualifier does is never re-interpreted. Otherwise the
// two are compared under the dialect's rule for a schema name, which is what
// joins `App` and `app` on SQL Server and keeps them apart on PostgreSQL.
func find(name string, declared []schemamodel.Schema, semantics identifier.Semantics) *schemamodel.Schema {
	for i := range declared {
		if declared[i].Name == name {
			return &declared[i]
		}
	}
	key := semantics.TableIdentityKey(name)
	var found *schemamodel.Schema
	for i := range declared {
		if semantics.TableIdentityKey(declared[i].Name) != key {
			continue
		}
		if found != nil {
			return nil
		}
		found = &declared[i]
	}
	return found
}

// RefuseServerSchemas refuses a diff that creates, drops or changes a
// database, for a planner of dialect that plans no databases. The comparison
// records those changes only for a whole MySQL or MariaDB server
// (stokaro/ptah#3789), so another planner reaches one only through a diff
// built by hand, and planning nothing would report the two sides equal.
func RefuseServerSchemas(dialect string, diff *difftypes.SchemaDiff) error {
	if diff == nil || len(diff.SchemasAdded)+len(diff.SchemasRemoved)+len(diff.SchemasModified) == 0 {
		return nil
	}
	return fmt.Errorf("%w: the diff creates, drops or changes a database, which only a MySQL or MariaDB plan of a whole server does; the %s planner plans none",
		ptaherr.ErrUnsupportedFeature, dialect)
}

// RefuseDatabaseChanges refuses a diff that changes a database's character set or
// collation, for a planner that creates and drops schemas and has no such
// statement. Planning nothing would report the two sides equal.
func RefuseDatabaseChanges(dialect string, diff *difftypes.SchemaDiff) error {
	if diff == nil || len(diff.SchemasModified) == 0 {
		return nil
	}
	return fmt.Errorf("%w: the diff changes a database, which only a MySQL or MariaDB plan of a whole server does; the %s planner plans none",
		ptaherr.ErrUnsupportedFeature, dialect)
}

// RefuseIndexChangesInPlace refuses a diff that renames an index or writes an
// index's comment in place, for a planner of dialect that plans neither. The
// comparison records a rename only on a target with capability.IndexRename,
// which no built-in engine has, and a comment only on a target with
// capability.CommentAttributes or capability.IndexComments, which of the
// built-in engines only the PostgreSQL family has, so another planner reaches
// one only through a diff built by hand, and planning nothing would leave the
// index as it was and report the two sides equal. An executable provider's
// engine that holds either plans it through its provider.
func RefuseIndexChangesInPlace(dialect string, diff *difftypes.SchemaDiff) error {
	if err := RefuseIndexRenames(dialect, diff); err != nil {
		return err
	}
	if diff == nil || len(diff.IndexCommentsChanged) == 0 {
		return nil
	}
	change := diff.IndexCommentsChanged[0]
	return fmt.Errorf("%w: the diff writes the comment of index %q of table %q apart from the index, which only "+
		"a PostgreSQL-family plan or an executable provider's does; the %s planner plans none",
		ptaherr.ErrUnsupportedFeature, change.Name, change.TableName, dialect)
}

// RefuseDenies refuses a diff that adds or takes away a DENY
// ([difftypes.SchemaDiff.DeniesAdded], [difftypes.SchemaDiff.DeniesRemoved])
// for a planner of dialect, unless the dialect's grammar has a DENY
// ([ptah.run/core/platform/descriptor.StatementForms.Deny]). Only SQL Server's
// reader reads a DENY row, and a declared one is refused on another target
// before anything is compared, so such a diff was built by hand or for another
// target, and planning nothing would leave the permission as it is.
func RefuseDenies(dialect string, diff *difftypes.SchemaDiff) error {
	if diff == nil || len(diff.DeniesAdded)+len(diff.DeniesRemoved) == 0 {
		return nil
	}
	if described, ok := platform.Lookup(dialect); ok && described.Grammar.Forms.Deny {
		return nil
	}
	denied := slices.Concat(diff.DeniesAdded, diff.DeniesRemoved)[0]
	return fmt.Errorf("%w: the diff changes the DENY of %s on %s %q to %q, and the %s target has no DENY",
		ptaherr.ErrUnsupportedFeature, denied.Privilege, strings.ToLower(denied.ObjectType), denied.ObjectName, denied.Role, dialect)
}

// RefuseConstraintDisables refuses a diff that disables a constraint, for a
// planner of dialect whose target caps lack
// [capability.DisabledConstraints]. The comparison records a disable only from
// a declaration the renderer accepted, which a target without the capability
// refuses, so a planner reaches one only through a diff built by hand, and
// planning nothing would leave the constraint checking every row.
func RefuseConstraintDisables(dialect string, caps capability.Capabilities, diff *difftypes.SchemaDiff) error {
	if diff == nil || len(diff.ConstraintsDisabled) == 0 || caps.Has(capability.DisabledConstraints) {
		return nil
	}
	disabled := diff.ConstraintsDisabled[0]
	return fmt.Errorf("%w: the diff disables constraint %q of table %q, which requires target capability %s, unavailable on this %s target",
		ptaherr.ErrUnsupportedFeature, disabled.Name, disabled.TableName, capability.DisabledConstraints, dialect)
}

// RefuseIndexRenames is the rename half of [RefuseIndexChangesInPlace], for a
// planner that writes an index's comment in place and renames no index.
func RefuseIndexRenames(dialect string, diff *difftypes.SchemaDiff) error {
	if diff == nil || len(diff.IndexesRenamed) == 0 {
		return nil
	}
	rename := diff.IndexesRenamed[0]
	return fmt.Errorf("%w: the diff renames index %q of table %q to %q, and the %s planner plans no index rename",
		ptaherr.ErrUnsupportedFeature, rename.From, rename.TableName, rename.To, dialect)
}

// RefuseSerialSequenceChanges refuses a diff that changes the start or the
// increment of a Serial column's sequence, for a planner of dialect that plans
// no such change. The comparison records one only on a target with
// capability.SerialSequenceOptions, which no built-in engine has, so a built-in
// planner reaches one only through a diff built by hand, and planning nothing
// would leave the sequence as it was and report the two sides equal.
func RefuseSerialSequenceChanges(dialect string, diff *difftypes.SchemaDiff) error {
	if diff == nil {
		return nil
	}
	for _, table := range diff.TablesModified {
		for _, column := range table.ColumnsModified {
			for _, key := range []string{"identity_start", "identity_increment"} {
				if change, changed := column.Changes[key]; changed {
					return fmt.Errorf("%w: the diff changes %s of column %q of table %q (%s), which only an "+
						"executable provider's plan does; the %s planner plans none", ptaherr.ErrUnsupportedFeature, key, column.ColumnName,
						table.TableName, change, dialect)
				}
			}
		}
	}
	return nil
}

// RefuseRoleMemberships refuses a diff that adds, changes or removes the
// membership of a role in another, for a planner whose target lacks
// capability.RoleMembership. The comparison records memberships only on a
// target with the key, so such a planner reaches one only through a diff built
// by hand, and planning nothing would leave the member holding what it held
// and report the two sides equal.
func RefuseRoleMemberships(dialect string, caps capability.Capabilities, diff *difftypes.SchemaDiff) error {
	switch {
	case diff == nil || caps.Has(capability.RoleMembership):
		return nil
	case len(diff.RoleMembershipsAdded) > 0:
		membership := diff.RoleMembershipsAdded[0]
		return fmt.Errorf("%w: the diff makes %q a member of %q, and the %s planner plans no role membership",
			ptaherr.ErrUnsupportedFeature, membership.Member, membership.Role, dialect)
	case len(diff.RoleMembershipsModified) > 0:
		membership := diff.RoleMembershipsModified[0]
		return fmt.Errorf("%w: the diff changes the options of %q in %q, and the %s planner plans no role membership",
			ptaherr.ErrUnsupportedFeature, membership.Member, membership.Role, dialect)
	case len(diff.RoleMembershipsRemoved) > 0:
		membership := diff.RoleMembershipsRemoved[0]
		return fmt.Errorf("%w: the diff takes %q out of %q, and the %s planner plans no role membership",
			ptaherr.ErrUnsupportedFeature, membership.Member, membership.Role, dialect)
	default:
		return nil
	}
}

// RefuseSharedRowSecurity refuses every shared row-level security entry, for
// a planner of dialect whose row-level security an owner plans from its own
// models: the PostgreSQL family's row-security owner and ClickHouse's row
// policies. Their sources and readers never fill these lists, so an entry was
// built by hand; planning it would bypass the owner, and planning nothing
// would report a control applied that is not.
func RefuseSharedRowSecurity(dialect string, diff *difftypes.SchemaDiff) error {
	if diff == nil || len(diff.RLSPoliciesAdded)+len(diff.RLSPoliciesRemoved)+len(diff.RLSPoliciesModified)+len(diff.RLSEnabledTablesAdded)+
		len(diff.RLSEnabledTablesRemoved)+len(diff.RLSForceChanged)+len(diff.RLSPolicyIdentityConflicts) == 0 {
		return nil
	}
	return fmt.Errorf("%w: shared row-level security entries on %s; the owner plans "+
		"row-level security on this target from its own models", ptaherr.ErrUnsupportedFeature, dialect)
}
