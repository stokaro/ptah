package atlashcl

import (
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tablelookup"
	"ptah.run/internal/tableref"
)

// pendingForeignRef is one foreign key whose target table still has to be
// read against the whole document.
//
// It cannot be resolved where it is parsed: a `foreign_key` block may name a
// table block that appears further down the file, so the reference is recorded
// during the walk and read once the walk is over.
type pendingForeignRef struct {
	// field indexes db.Fields for a single-column key the parser records on
	// its column, and is -1 otherwise. The field is already appended by the
	// time the reference is recorded, and nothing removes fields during the
	// walk.
	field int
	// constraint indexes db.Constraints for a key the parser records as a
	// constraint of the table, and is -1 otherwise. Nothing removes
	// constraints during the walk either.
	constraint int
	// owner is the table declaring the foreign key. Its schema is both the
	// tie-breaker for a name several schemas carry and the schema this
	// reference does not have to spell out -- see [resolveDocumentTableName].
	owner  schemamodel.Table
	table  string
	column string
}

// resolveDocumentTableRefs restores the schema of every table reference that
// would otherwise lose it, reading it off the block the reference names.
//
// A reference in HCL names a block by its labels, so a table in another schema
// is named `table.users`, not `table.other.users` -- see the measurement on
// objectRef in internal/atlashclrender. schemamodel.Finalize reads the schema
// back off the referenced block for indexes, policies, grants and triggers.
// The positions it does not cover are handled here:
//
//   - A foreign key, recorded on its column as `Foreign = "<table>(<column>)"`
//     or as a Constraint. Finalize keeps a reference without a schema as
//     written, since the target engine reads one as it reads it in SQL (see
//     [tablelookup.ResolveReference]), so the schema of the block the key
//     names is written into it wherever that reading could reach another
//     table; see [parser.documentTableName]. The pinned Atlas community binary
//     v1.3.0 writes this shape for a cross-schema key in its own inspect
//     output: `ref_columns = [table.users.column.id]` with `users` declared in
//     schema `other`.
//   - A `data` block's table, whose schema schemamodel.Finalize never touches and
//     whose block has no owning table to supply one.
//   - A `permission` target or a `trigger`'s `on` naming a VIEW, a MATERIALIZED
//     view or a SEQUENCE. Finalize reads a grant's or a trigger's schema off a
//     TABLE block and does nothing for these, by the note at the end of
//     schemamodel.Finalize, so the schema the short form drops would be dropped for
//     good. The renderer only writes the short form where the document declares
//     the block, so the block is right there to read it back off
//     (stokaro/ptah#1234).
//
// An ambiguous name is left exactly as written, matching what goschema and
// [tablelookup.ResolveReference] both do with one: two tables of a name in
// different schemas make the short form mean neither, and inventing a winner
// would silently point the reference at the wrong table.
func (p *parser) resolveDocumentTableRefs() {
	for _, pending := range p.pendingForeignRefs {
		resolved := p.documentTableName(pending.owner, pending.table)
		if pending.field >= 0 {
			p.db.Fields[pending.field].Foreign = resolved + "(" + pending.column + ")"
			continue
		}
		p.db.Constraints[pending.constraint].ForeignTable = resolved
	}
	for i := range p.db.ManagedData {
		data := &p.db.ManagedData[i]
		if data.Schema != "" {
			continue
		}
		// A data block has no owning table, so no schema is implicit in it and
		// the referenced block's is the only one there is.
		resolved := resolveDocumentTableName(p.db.Tables, schemamodel.Table{}, data.Table, "")
		ref, ok := tableref.Parse(resolved)
		if !ok || !ref.Qualified {
			continue
		}
		data.Schema = ref.Schema
		data.Table = ref.Name
	}
	for _, grants := range [][]schemamodel.Grant{p.db.Grants, p.db.RevokedGrants} {
		for i := range grants {
			grant := &grants[i]
			grant.OnTable = p.qualifyFromRelationBlock(grant.OnTable)
			grant.OnSequence = p.qualifyFromRelationBlock(grant.OnSequence)
		}
	}
	for i := range p.db.Triggers {
		trigger := &p.db.Triggers[i]
		trigger.Table = p.qualifyFromRelationBlock(trigger.Table)
	}
}

// qualifyFromRelationBlock writes back the schema of the `view`, `materialized`
// or `sequence` block a bare relation reference names.
//
// It answers only for a name no TABLE block claims, so it can never disagree
// with the resolution schemamodel.Finalize does for those: a relation name belongs
// to one namespace per schema, and where a table block carries the label the
// table path already restores whatever there is to restore.
//
// A block that declares no schema of its own restores nothing, which keeps a
// single-schema document exactly as it was written -- a bare name there is bare
// because there was never a schema on it, not because a spelling dropped one.
func (p *parser) qualifyFromRelationBlock(name string) string {
	ref, ok := tableref.Parse(name)
	if !ok || ref.Qualified {
		return name
	}
	for _, table := range p.db.Tables {
		if table.Name == ref.Name {
			return name
		}
	}
	schema := relationBlockSchema(p.db, ref.Name)
	if schema == "" {
		return name
	}
	return tableref.Canonical(schema, ref.Name)
}

// relationBlockSchema is the schema carried by the single view, materialized
// view or sequence block this document declares under a label, and empty where
// there is not exactly one.
//
// EVERY declaration under the label is counted, including the ones carrying no
// schema of their own, and that is what makes "exactly one" mean what it says. A
// block with no schema is not a block that is absent -- it is the one in the
// schema being read, so a document declaring `view "v"` and `view "v"` in
// `other` declares the label TWICE and resolves neither. Counting only the
// qualified ones made that document look unambiguous and moved the bare
// reference into `other`, where Deduplicate then merged it with the grant that
// really was on `other.v` and one of the two grants disappeared.
//
// A single declaration carrying no schema still restores nothing, because there
// is nothing to restore: the empty entry falls through the caller's own check.
func relationBlockSchema(db *schemamodel.Database, label string) string {
	var found []string
	for _, view := range db.Views {
		if ref, ok := tableref.Parse(view.Name); ok && ref.Name == label {
			found = append(found, ref.Schema)
		}
	}
	for _, view := range db.MaterializedViews {
		if ref, ok := tableref.Parse(view.Name); ok && ref.Name == label {
			found = append(found, ref.Schema)
		}
	}
	for _, sequence := range db.Sequences {
		if sequence.Name == label {
			found = append(found, sequence.Schema)
		}
	}
	if len(found) != 1 {
		return ""
	}
	return found[0]
}

// documentTableName is the foreign key reference to the table block an
// unqualified name in the document names; see [resolveDocumentTableName].
//
// A target in the owner's schema keeps the bare name only where the
// document's dialect is known to read a bare reference in the referencing
// table's own schema, as MySQL and SQLite do. PostgreSQL and SQL Server read
// one in the session's default schema ([platform.Lookup] answers which), so
// `table.accounts` from a table of `app` written bare would name the
// `accounts` of `public` or `dbo`. A document read for no dialect qualifies
// too, since the engine that reads the name is not known yet.
func (p *parser) documentTableName(owner schemamodel.Table, name string) string {
	var bareSchema string
	if described, known := platform.Lookup(p.dialect); known && !described.Schemas.BareReferenceInSessionSchema {
		bareSchema = owner.Schema
	}
	return resolveDocumentTableName(p.db.Tables, owner, name, bareSchema)
}

// resolveDocumentTableName reads the schema of an unqualified table reference
// off the table block the document declares, and writes it into the name
// when the reference cannot be read without it.
//
// bareSchema is the schema the target engine reads a bare reference in, where
// that is known to be the owner's, and empty otherwise. A target in it keeps
// the bare name it was written with. Qualifying that case there would be a
// change with nothing behind it, and it is not free: measured by qualifying
// unconditionally, it renders `REFERENCES "main"."users" ("id")` on SQLite,
// which that engine refuses with `near ".": syntax error`, and
// TestInspectSource_FileExportThenDevInspectionRoundTrip goes red on exactly
// that statement.
//
// A reference that already carries a schema keeps it. The author wrote it, and
// this is a restore of what a spelling drops, not a normalizer.
func resolveDocumentTableName(tables []schemamodel.Table, owner schemamodel.Table, name, bareSchema string) string {
	ref, ok := tableref.Parse(name)
	if !ok || ref.Qualified {
		return name
	}
	// Every table of a document sits in a schema block, so no table is
	// declared without a schema for a default schema to place.
	resolved, ok := tableref.Parse(tablelookup.ResolveReference(tables, owner, name, tablelookup.Scope{}))
	if !ok || !resolved.Qualified || resolved.Schema == bareSchema {
		return name
	}
	return tableref.Canonical(resolved.Schema, resolved.Name)
}
