package sqlschema

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlext"
	"ptah.run/internal/parser"
	"ptah.run/internal/sqldecl"
)

// applyOwnerStatement applies an owner's statement, which the parse read
// through the owner: it adds the objects the statement declares to database,
// and replaces the ones it amends where they were declared, in database or in
// what the earlier documents declared. handled is false for any other
// statement.
//
// An object is added as a declaration, so declaring an extension a second
// time with the same definition declares nothing new, and one that differs is
// refused; see [schemaext.Objects.Declare]. A second declaration its owner
// states was guarded is skipped instead, as the server skips the statement;
// see [skipsGuardedRepeat]. A child object names its table as
// the statement writes it, and is keyed by the table the schema declares; see
// [declaredChild]. The owner's facets of a table are merged into the table
// the schema declares; see [setTableFacets]. A statement that reports a change
// without objects or table facets is refused with [ErrUnmodeledStatement].
//
// A file runs its statements in order, so an object it created already, and
// creates again without a guard, is refused where the server refuses that
// statement; see [refuseRepeatedCreate].
func applyOwnerStatement(database *schemamodel.Database, document *Document, stmt ast.Node, sourcePlatform string) (handled bool, err error) {
	statement, ok := stmt.(*ast.ExtensionStatement)
	if !ok {
		return false, nil
	}
	note, owned := document.ownerStatement(statement)
	if !owned {
		return false, nil
	}
	if note.UnmodeledReason != "" {
		return true, fmt.Errorf("%w: %s", ErrUnmodeledStatement, note.UnmodeledReason)
	}
	if changesUndeclared(statement, note) {
		return true, fmt.Errorf("%w: %s", ErrUnmodeledStatement, firstLine(note.Text))
	}
	databases := declaringDatabases(database, document.base)
	for _, name := range note.TableReferences {
		if _, err := requiredOwnerTable(databases, name, note.Text, sourcePlatform); err != nil {
			return true, err
		}
	}
	for _, name := range note.RoleReferences {
		if _, err := requiredRole(databases, name, note.Text, sourcePlatform); err != nil {
			return true, err
		}
	}
	for _, object := range note.Objects {
		if definer, ok := object.Value.(schemaext.TypeDefiner); ok {
			id := definer.DefinedType(object.Ref).ID
			name := schemamodel.QualifyTableName(ownerName(id.Schema), ownerName(id.Name))
			statement := "CREATE TYPE " + name
			if id.Kind == objectidentity.KindDomain {
				statement = "CREATE DOMAIN " + name
			}
			if err := temporarySchemaRefusal(sourcePlatform, statement, name, string(id.Kind)); err != nil {
				return true, err
			}
		}
		object.Ref = declaredChild(databases, object.Ref, sourcePlatform)
		if skipsGuardedRepeat(databases, object) {
			continue
		}
		objects, err := database.FeatureObjects.Declare(object)
		if err != nil {
			return true, err
		}
		if err := refuseRepeatedCreate(database.FeatureObjects, object, sourcePlatform); err != nil {
			return true, err
		}
		database.FeatureObjects = objects
	}
	for _, object := range note.Replaces {
		object.Ref = declaredChild(databases, object.Ref, sourcePlatform)
		if err := replaceDeclared(database, document.base, object, note.Text); err != nil {
			return true, err
		}
	}
	if note.TableFacets != nil {
		return true, setTableFacets(databases, *note.TableFacets, note.Text, sourcePlatform)
	}
	if note.RoleFacets != nil {
		return true, setRoleFacets(databases, *note.RoleFacets, note.Text, sourcePlatform)
	}
	return true, nil
}

// skipsGuardedRepeat reports whether the server skips the statement that
// declares object: its owner states the statement was guarded, as CREATE
// EXTENSION IF NOT EXISTS is ([schemaext.Guarded]), and a statement before it,
// in this file or an earlier file of the document, declared the same object.
// The server keeps the first declaration whole and reads nothing of the
// second, so the two need not agree: measured on PostgreSQL 18.6, `CREATE
// EXTENSION pgcrypto; CREATE EXTENSION IF NOT EXISTS pgcrypto SCHEMA ext;`
// leaves pgcrypto in public. Combined as declarations instead, the two are
// refused as conflicting definitions of one extension.
func skipsGuardedRepeat(databases []*schemamodel.Database, object schemaext.Object) bool {
	guarded, ok := object.Value.(schemaext.Guarded)
	if !ok || !guarded.Guarded() {
		return false
	}
	return slices.ContainsFunc(databases, func(database *schemamodel.Database) bool {
		_, found, _ := database.FeatureObjects.Get(object.Ref)
		return found
	})
}

// changesUndeclared reports an owner's statement that changes a named object
// without declared objects, replacements, table facets or role facets, such
// as DROP EXTENSION. A schema document has no representation for that change.
func changesUndeclared(statement *ast.ExtensionStatement, note parser.OwnerStatement) bool {
	if len(note.Objects) > 0 || len(note.Replaces) > 0 || note.TableFacets != nil || note.RoleFacets != nil || note.DescribedBy != 0 {
		return false
	}
	reporter, ok := statement.Payload.(ast.ExtensionChangeReporter)
	return ok && strings.TrimSpace(reporter.SchemaChange().Name) != ""
}

// declaringDatabases are the models a statement's table names resolve in:
// the document's own and, when there is one, the earlier documents'.
func declaringDatabases(database, base *schemamodel.Database) []*schemamodel.Database {
	if base == nil {
		return []*schemamodel.Database{database}
	}
	return []*schemamodel.Database{database, base}
}

// declaredChild keys a child object, one whose identity names its table as
// its parent, by the table the schema declares under that name; see
// [childTable]. A table the schema does not declare stays as the statement
// wrote it, since a child may name a table the document leaves to the
// database.
func declaredChild(databases []*schemamodel.Database, ref objectidentity.ID, sourcePlatform string) objectidentity.ID {
	table := childTable(databases, ref, sourcePlatform)
	if table == nil {
		return ref
	}
	declared := objectidentity.NewBuilder(identifier.ForDialect(sourcePlatform)).TablePartsVerbatim(table.Schema, table.Name)
	ref.Schema, ref.Parent = declared.Schema, declared.Name
	return ref
}

// childTable is the declared table a child object's identity names as its
// parent, as an ALTER TABLE finds a table, and nil for an object that is no
// child or names no declared table. An identity holds the schema it was
// built with, which defaults an unwritten one, so a parent in the dialect's
// default schema also names the table the schema declares without one.
func childTable(databases []*schemamodel.Database, ref objectidentity.ID, sourcePlatform string) *schemamodel.Table {
	if ref.Parent.Empty() || !ref.Database.Empty() || !ref.Namespace.IsZero() || !ref.Catalog.Empty() {
		return nil
	}
	return declaredOwnerTable(databases, objectidentity.ID{Schema: ref.Schema, Name: ref.Parent}, sourcePlatform)
}

// declaredOwnerTable resolves a table identity from an owner's declaration.
// An explicit default schema also reaches a table declared without a schema.
func declaredOwnerTable(databases []*schemamodel.Database, ref objectidentity.ID, sourcePlatform string) *schemamodel.Table {
	if !ref.Database.Empty() || !ref.Namespace.IsZero() || !ref.Catalog.Empty() {
		return nil
	}
	written := schemamodel.QualifyTableName(ownerName(ref.Schema), ownerName(ref.Name))
	if table := resolveTable(databases, normalizeSQLTableReference("", written), sourcePlatform); table != nil {
		return table
	}
	if ref.Schema.Normalized != identifier.ForDialect(sourcePlatform).DefaultSchema {
		return nil
	}
	return resolveTable(databases, normalizeSQLTableReference("", schemamodel.QualifyTableName("", ownerName(ref.Name))), sourcePlatform)
}

// Owner identities may retain SQL quotes or carry catalog components. Only a
// part marked as quoted needs decoding before it becomes a table reference.
func ownerName(part objectidentity.Part) string {
	if part.Quoted {
		return identifierPart("", part.Source)
	}
	return part.Source
}

// requiredOwnerTable resolves a table a statement requires at this point in
// the script, including a statement whose final facets stand on a later claim.
func requiredOwnerTable(databases []*schemamodel.Database, writtenName, statement, sourcePlatform string) (*schemamodel.Table, error) {
	schema, name := normalizeSQLTableIdentifier(sourcePlatform, writtenName)
	ref := objectidentity.NewBuilder(identifier.ForDialect(sourcePlatform)).TablePartsVerbatim(schema, name)
	if table := declaredOwnerTable(databases, ref, sourcePlatform); table != nil {
		return table, nil
	}
	return nil, undeclared(statementRefusal{
		text: fmt.Sprintf("%s: table %q is not declared in this schema", statementExcerpt(statement), writtenName),
		err:  ErrUnmodeledStatement,
	})
}

// setTableFacets merges an owner's facets into the table the schema declares
// under the name the statement writes, and refuses a table it does not
// declare and a facet the table already holds. written is the statement,
// which a refusal names first.
func setTableFacets(databases []*schemamodel.Database, facets sqlext.TableFacets, written, sourcePlatform string) error {
	table, err := requiredOwnerTable(databases, facets.Name, written, sourcePlatform)
	if err != nil {
		return err
	}
	merged, err := table.Facets.Merge(facets.Facets)
	if err != nil {
		return fmt.Errorf("%s: %w", statementExcerpt(written), err)
	}
	table.Facets = merged
	return nil
}

// setRoleFacets merges an owner's facets into the role the schema declares
// under the name the statement writes, read as CREATE ROLE reads one, and
// refuses a role it does not declare and a facet the role already holds.
// written is the statement, which a refusal names first.
func setRoleFacets(databases []*schemamodel.Database, facets sqlext.RoleFacets, written, sourcePlatform string) error {
	role, err := requiredRole(databases, facets.Name, written, sourcePlatform)
	if err != nil {
		return err
	}
	merged, err := role.Facets.Merge(facets.Facets)
	if err != nil {
		return fmt.Errorf("%s: %w", statementExcerpt(written), err)
	}
	role.Facets = merged
	return nil
}

// requiredRole is the role the schema declares under the name a statement
// writes, read as CREATE ROLE reads one, and refuses a role it does not
// declare at this point of the script.
func requiredRole(databases []*schemamodel.Database, writtenName, written, sourcePlatform string) (*schemamodel.Role, error) {
	name := roleName(sourcePlatform, writtenName)
	for _, database := range databases {
		for i := range database.Roles {
			if database.Roles[i].Name == name {
				return &database.Roles[i], nil
			}
		}
	}
	return nil, undeclared(statementRefusal{
		text: fmt.Sprintf("%s: role %q is not declared in this schema", statementExcerpt(written), name),
		err:  ErrUnmodeledStatement,
	})
}

// replaceDeclared replaces object where it was declared: in database, the
// document's own declarations, or in base, the earlier documents', which a
// change is made to in place; see [ReadOnto]. written is the statement that
// amends it, which a refusal names first.
func replaceDeclared(database, base *schemamodel.Database, object schemaext.Object, written string) error {
	for _, declared := range []*schemamodel.Database{database, base} {
		if declared == nil {
			continue
		}
		_, found, err := declared.FeatureObjects.Get(object.Ref)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		replaced, err := declared.FeatureObjects.Replace(object)
		if err != nil {
			return err
		}
		declared.FeatureObjects = replaced
		return nil
	}
	subject := sqldecl.Owned(object.Ref)
	return undeclared(statementRefusal{
		text: fmt.Sprintf("%s: %s %q is not declared in this schema", statementExcerpt(written), subject.Kind, subject.Name),
		err:  ErrUnmodeledStatement,
	})
}

// statementRefusal is a refusal of a statement that leads with the statement
// rather than with err's text, and still answers errors.Is for err.
type statementRefusal struct {
	text string
	err  error
}

func (e statementRefusal) Error() string { return e.text }

func (e statementRefusal) Unwrap() error { return e.err }

// statementExcerpt is a statement as written, its whitespace runs read as one
// space and cut to a length a refusal can carry.
func statementExcerpt(written string) string {
	const limit = 80
	excerpt := strings.Join(strings.Fields(written), " ")
	if runes := []rune(excerpt); len(runes) > limit {
		return string(runes[:limit]) + "..."
	}
	return excerpt
}

// refuseRepeatedCreate refuses object when the file declared it before, held
// being what the file declared, and its statement carries no guard
// ([schemaext.Guarded]), where the source dialect's server refuses such a
// statement ([descriptor.Statements.OwnerCreateOnce]). Measured on PostgreSQL
// 18.6, `CREATE EXTENSION pgcrypto; CREATE EXTENSION pgcrypto;` stops at the
// second statement with `extension "pgcrypto" already exists`. Without this,
// an equal second declaration combines with the first
// ([schemaext.Redeclarable]) and the file reads as one the server runs. A
// read with no dialect keeps no dialect's rule, as a table created twice is
// refused only where the stored names are followed. A second declaration
// that differs from the first is refused by [schemaext.Objects.Declare]
// before this is asked, and one in a later file of a schema directory by the
// directory's check.
func refuseRepeatedCreate(held schemaext.Objects, object schemaext.Object, sourcePlatform string) error {
	guarded, ok := object.Value.(schemaext.Guarded)
	if !ok || guarded.Guarded() {
		return nil
	}
	if !factsOf(sourcePlatform).statements.OwnerCreateOnce {
		return nil
	}
	_, found, err := held.Get(object.Ref)
	if err != nil || !found {
		return err
	}
	declared := sqldecl.Owned(object.Ref)
	return fmt.Errorf("%w: %s %q is created again without IF NOT EXISTS, and the server refuses the second declaration",
		ErrNameInUse, declared.Kind, declared.Name)
}
