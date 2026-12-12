package descriptor

import "fmt"

// Cleanup states what a cleanup of a development database destroys on an
// engine and how it spells the statements, which internal/schemaclean reads,
// and where the engine's writer lists from its catalog what the schema reader
// does not describe, which the writer reads. The zero value is an engine the
// cleanup has not measured: its plan reports the tables every writer drops
// and nothing else.
type Cleanup struct {
	// ForeignKeys, Views, MaterializedViews, Enums, Domains, Composites,
	// Ranges and Functions are the kinds beyond tables the writer's cleanup
	// destroys and the reader's snapshot carries, so the plan lists them.
	ForeignKeys       bool `json:"foreign_keys,omitempty"`
	Views             bool `json:"views,omitempty"`
	MaterializedViews bool `json:"materialized_views,omitempty"`
	Enums             bool `json:"enums,omitempty"`
	Domains           bool `json:"domains,omitempty"`
	Composites        bool `json:"composites,omitempty"`
	Ranges            bool `json:"ranges,omitempty"`
	Functions         bool `json:"functions,omitempty"`
	// CatalogInventory reports that the cleanup was measured against the
	// engine's catalog as PostgreSQL keeps it: the PostgreSQL family's writer
	// then lists the runtime objects the snapshot does not carry, orders
	// views by their dependencies and locks the relations a scoped plan
	// drops.
	CatalogInventory bool `json:"catalog_inventory,omitempty"`
	// StoredObjects reports that the writer drops events and stored routines
	// the snapshot does not carry, which the MySQL family's writer then lists
	// from the catalog as MySQL keeps it.
	StoredObjects bool `json:"stored_objects,omitempty"`
	// RevisionTables reports that the writer drops Ptah's revision tables
	// while the reader hides them by name, so the cleanup finds them itself.
	RevisionTables bool `json:"revision_tables,omitempty"`
	// RevisionProbe is the catalog query that finds the revision tables in a
	// schema. Its first parameter is the schema and {names} stands for the
	// placeholders of the table names that follow. Empty means the writer
	// finds them by name itself.
	RevisionProbe string `json:"revision_probe,omitempty"`
	// RevisionTablesEverywhere reports that the reader leaves the revision
	// table names out of every directory, so each one the writer finds is
	// listed, two directories may each hold one.
	RevisionTablesEverywhere bool `json:"revision_tables_everywhere,omitempty"`
	// WriterListing reports that the writer lists what it drops, each object
	// with its drop statement, in its drop order, so the plan is that list.
	WriterListing bool `json:"writer_listing,omitempty"`
	// SchemaScoped reports that the writer drops only the objects of its own
	// schema, DefaultSchema when none is configured, and that a scoped plan
	// retries a refused drop once the drops after it are done. On a server
	// that rolls schema changes back as a unit (capability.TransactionalDDL)
	// the plan runs in one transaction, each drop under a savepoint. On any
	// other server each drop commits as it runs and no savepoint is set. A
	// schema-scoped dialect states the savepoint's Create and Rollback
	// (Dialect.Savepoint).
	SchemaScoped bool `json:"schema_scoped,omitempty"`
	// Restrict reports that a drop refuses dependents: DROP TABLE, DROP
	// VIEW and DROP SEQUENCE end with RESTRICT, and a routine is dropped by
	// its parameter list with RESTRICT.
	Restrict bool `json:"restrict,omitempty"`
	// Sync reports that every drop of a cleanup ends with SYNC, so the drop
	// returns once the data is gone, and that a materialized view is dropped
	// with DROP VIEW, the engine's only statement for it.
	Sync bool `json:"sync,omitempty"`
	// DropSettings is the SETTINGS clause every drop of a cleanup ends with,
	// after SYNC ([Cleanup.DropTail]): of a table, a view, a dictionary, a
	// revision table after a replay and a scratch database. Empty means none.
	// On ClickHouse it lifts the limits on the size of a dropped table, which
	// a server's configuration can set below the size of what a replay wrote.
	DropSettings string `json:"drop_settings,omitempty"`
	// ForeignKeyDrop is the clause that drops a foreign key from its table,
	// "DROP CONSTRAINT" when empty.
	ForeignKeyDrop string `json:"foreign_key_drop,omitempty"`
	// DropsDatabases reports that a schema the cleanup drops is a database,
	// dropped with DROP DATABASE.
	DropsDatabases bool `json:"drops_databases,omitempty"`
	// ViewsFirst reports that the writer drops views before the foreign keys
	// and tables they read, and routines after the tables.
	ViewsFirst bool `json:"views_first,omitempty"`
	// QualifiedDrops reports that the plan names every object it drops with
	// its schema. The writer's catalog lists the objects the reader leaves
	// out with their schema, so an object the reader reports with none is
	// named in the connection's schema too, and every statement of a plan
	// reads alike.
	QualifiedDrops bool `json:"qualified_drops,omitempty"`
}

// DropTail is the end of every DROP that Ptah's own cleanup runs on the
// engine, whatever it drops: " SYNC" where Sync holds, then DropSettings,
// each after one space. The zero value answers "". It carries no RESTRICT,
// since a DROP DATABASE takes none; [Cleanup.RelationDropTail] is the end of
// a DROP TABLE or DROP VIEW, which does.
func (c Cleanup) DropTail() string {
	tail := ""
	if c.Sync {
		tail = " SYNC"
	}
	if c.DropSettings != "" {
		tail += " " + c.DropSettings
	}
	return tail
}

// RelationDropTail is the end of each DROP TABLE and DROP VIEW in the plan a
// scoped cleanup of the user's objects runs on the engine, as `schema clean`
// does: " RESTRICT" where Restrict holds, then [Cleanup.DropTail]. RESTRICT
// comes first because it belongs to the drop itself, and SYNC and the drop
// settings end every drop of the cleanup. The zero value answers "".
//
// A DROP TABLE of a table Ptah created for its own use, such as the revision
// table a shadow replay leaves or the sentinel a capability probe writes, ends
// with [Cleanup.DropTail] alone. Each engine that sets Restrict refuses
// dependents on a DROP that names no CASCADE, so the keyword changes no
// outcome there; the plan writes it so the statement a reader reviews says so.
func (c Cleanup) RelationDropTail() string {
	if c.Restrict {
		return " RESTRICT" + c.DropTail()
	}
	return c.DropTail()
}

// validateCleanup checks the fields declared in this file.
func (d Dialect) validateCleanup() error {
	if d.Cleanup.SchemaScoped && (d.Savepoint.Create == "" || d.Savepoint.Rollback == "") {
		return fmt.Errorf("%w: dialect %q: a schema-scoped cleanup retries a refused drop under a savepoint, so the dialect states how a savepoint is created and rolled back",
			ErrInvalidDescriptor, d.Name)
	}
	return nil
}
