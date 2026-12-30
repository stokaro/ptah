package descriptor

// Lint states how migration lint reads a dialect's migrations.
// internal/lintdialect, internal/lintscan and migration/lint read it and
// check the enumerated values when they do. The zero value is a dialect lint
// does not analyze.
type Lint struct {
	// Analyzed reports that lint has rules for the dialect, so a run may name
	// it. A dialect Ptah knows and lint cannot analyze leaves it false: a run
	// against it would match no dialect rule and exit 0 having read nothing it
	// understands.
	Analyzed bool `json:"analyzed,omitempty"`
	// DynamicSQL is how the dialect's routine language runs text as a
	// statement, which the injection rule reads: "execute" (EXECUTE
	// expression), "prepare-from" (PREPARE name FROM expression), "exec"
	// (EXEC (expression) and sp_executesql), or empty for none lint reads.
	DynamicSQL string `json:"dynamic_sql,omitempty"`
	// InjectionAdvice is the safe way to build a statement in that language,
	// which an injection finding ends with. Empty gives the generic advice.
	InjectionAdvice string `json:"injection_advice,omitempty"`
	// NotNullConsequence says what the engine does with a row holding NULL
	// when a column is made NOT NULL by restating its definition, which the
	// rule for that change reports. Empty means the rule does not run on the
	// dialect.
	NotNullConsequence string `json:"not_null_consequence,omitempty"`
	// ExtendedImplicitFill reports that adding a required column without a
	// default also fills text, binary large object, JSON, date, datetime and
	// spatial columns on engines using the mytype grammar.
	ExtendedImplicitFill bool `json:"extended_implicit_fill,omitempty"`
	// ModifyAttributes accepts MODIFY [ ( ] column [type] NOT NULL [ ) ],
	// including a list of changes that leave unstated attributes intact.
	ModifyAttributes bool `json:"modify_attributes,omitempty"`

	// NotNullByType reports that a column is made NOT NULL by a type that
	// drops its Nullable wrapper rather than by a NOT NULL clause.
	NotNullByType bool `json:"not_null_by_type,omitempty"`
	// SetNotNullRebuilds reports that the engine enforces NOT NULL on
	// existing nullable data only through a staged rebuild and backfill.
	SetNotNullRebuilds bool `json:"set_not_null_rebuilds,omitempty"`
	// AtlasRebuildColumnDiff reports that Atlas-compatible lint reads a table
	// replacement as one change to the replaced table, as the community
	// binary's analyzer for the engine does. A lost column is then a
	// column-drop finding rather than a table-drop finding, which needs a dev
	// baseline, and the summary counts the replacement as one schema change.
	AtlasRebuildColumnDiff bool `json:"atlas_rebuild_column_diff,omitempty"`
	// TrackPendingRebuildColumns enables checking the live column list and
	// following table and column changes in earlier pending migrations.
	TrackPendingRebuildColumns bool `json:"track_pending_rebuild_columns,omitempty"`
	// RebuildSequenceTable is an internal table that stores autoincrement
	// counters. An insert into it can accompany a rebuild without writing
	// any row to the rebuilt table.
	RebuildSequenceTable string `json:"rebuild_sequence_table,omitempty"`
	// MergeTreeKeys checks for an explicit table primary key or its
	// sorting key fallback on MergeTree-family engines.
	MergeTreeKeys bool `json:"merge_tree_keys,omitempty"`
	// BareAddColumnList allows one ADD to introduce several column
	// definitions separated by commas without enclosing parentheses.
	BareAddColumnList bool `json:"bare_add_column_list,omitempty"`
	// DropListKinds reports that an ALTER TABLE DROP drops a constraint
	// unless COLUMN is written, and that each name of a DROP list drops what
	// the item before it drops: `DROP x` drops the constraint x, and `DROP
	// COLUMN a, b, CONSTRAINT c, d` drops the columns a and b and the
	// constraints c and d. False where `DROP x` drops the column x.
	DropListKinds bool `json:"drop_list_kinds,omitempty"`
	// AlterTableWords are the words the dialect takes between ALTER and
	// TABLE, in upper case, such as MariaDB's ONLINE. They say how the server
	// runs the statement and not what it changes, so lint, the apply gate and
	// the safety rating read the statement without them.
	AlterTableWords []string `json:"alter_table_words,omitempty"`
	// AlterTableOptions are the options the dialect takes between the table
	// of an ALTER TABLE and its first action, each as its upper-case words,
	// with ? for a value of one word: `ON CLUSTER ?`, `WITH NOCHECK`. The
	// first action is read after them.
	AlterTableOptions []string `json:"alter_table_options,omitempty"`
	// AtlasDeclaredTypes reports that Atlas-compatible lint prints a column
	// type as the migration declared it, lower-cased and without its length
	// or precision, as the community binary does for an engine that keeps
	// the declared type name. False prints the engine's catalog name or
	// Ptah's own prose.
	AtlasDeclaredTypes bool `json:"atlas_declared_types,omitempty"`
	// OnlineMeasured reports that the online lint mode has a measurement for
	// the dialect behind it.
	OnlineMeasured bool `json:"online_measured,omitempty"`
	// ExtensionAdvisories reports that a run reads, from a dev database of
	// the dialect, what CREATE EXTENSION and ALTER EXTENSION ... UPDATE
	// install, and matches each extension installed against reviewed
	// advisory data, which the rules security/vulnerable-extension and
	// coverage/unassessed-extension report.
	ExtensionAdvisories bool `json:"extension_advisories,omitempty"`
	// AtlasAnalyzer is the code prefix of the Atlas lint analyzer whose
	// engine-specific codes cover the dialect, such as "MY", so an Atlas code
	// a policy names is aliased only where its analyzer runs. Empty means no
	// engine-specific Atlas analyzer covers it.
	AtlasAnalyzer string `json:"atlas_analyzer,omitempty"`
	// TypeRestatements is the type grammar that proves a type clause
	// restates a column's current type, named for the package that reads it:
	// "pgtype" or "mytype" under internal/lintkit, "restated" for an ALTER COLUMN that
	// names the type with no word before it, compared as written, or empty for none.
	TypeRestatements string `json:"type_restatements,omitempty"`
	// ListedObjects are the kinds of object, besides tables with their
	// columns and indexes, that a read of the engine's dev database lists in
	// full, named as a lint baseline names them ("type", "view",
	// "materialized_view", "trigger", "sequence"). Lint reads one the state
	// does not hold as absent, so an IF EXISTS drop of it drops nothing. A
	// kind the read leaves out, or lists only in part, must not be named:
	// lint would then pass over the drop of an object that was there. Empty
	// names none, and every such drop is judged as if the object existed.
	ListedObjects []string `json:"listed_objects,omitempty"`
}
