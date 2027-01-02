package schemamodel

import (
	"fmt"
	"hash/fnv"
	"slices"
	"strings"

	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/internal/tableref"
	"ptah.run/internal/triggerdef"
)

// Database is the desired-state model of a whole schema: every declared object
// kind, plus the derived dependency maps that decide creation order. Every
// authoring frontend produces one — Go annotations
// ([ptah.run/core/goschema]), YAML ([ptah.run/core/yamlschema]),
// HCL, SQL, DBML, and a caller assembling the struct by hand — and the
// renderer, planner, and schema-diff layers consume it without knowing which
// one did. The current-state counterpart is [ptah.run/catalog].
//
// A Database assembled by hand is not finished until [Finalize] has run:
// Dependencies, FunctionDependencies, SelfReferencingForeignKeys, the expanded
// embedded columns, and the resolved table-scoped names are derived rather
// than declared. [Merge] runs the same finalization over several sources and
// additionally reports identity conflicts; Finalize alone validates nothing.
//
// The JSON encoding of this struct IS the desired-state fingerprint that plan
// files record, so field tags are load-bearing: a new field must carry
// `omitempty` or `omitzero` so a schema that does not use it keeps the
// fingerprint it already had. [Database.NotDescribed] and [Field.APIExpose]
// spell out the reasoning.
type Database struct {
	// FullTextCatalogs are SQL Server full-text containers.
	FullTextCatalogs []schemaext.FullTextCatalog `json:",omitempty"`
	// FullTextIndexes are keyed by the qualified table name.
	FullTextIndexes []schemaext.FullTextIndex `json:",omitempty"`
	// DefinedTypes holds scalar aliases and table types.
	DefinedTypes []schemaext.SQLServerType `json:",omitempty"`
	// ReferenceKeys retains the key declarations available to foreign keys
	// before an exclusion. Validation can consult them, but rendering and
	// comparison see only the selected keys. Nil uses the selected keys alone.
	ReferenceKeys *ReferenceKeys `json:"-"`

	// FeatureObjects holds individually named feature objects, including table-owned children.
	FeatureObjects schemaext.Objects `json:"feature_objects,omitzero"`
	// FeatureCoverage records the model definitions and scopes this source actually describes.
	FeatureCoverage schemaext.Coverage `json:"feature_coverage,omitzero"`
	// Facets carries typed settings owned by feature providers.
	Facets         schemaext.Facets `json:"facets,omitzero"`
	Schemas        []Schema
	Tables         []Table
	Fields         []Field
	Indexes        []Index
	Constraints    []Constraint // Common table constraints: PRIMARY KEY, UNIQUE, FOREIGN KEY, CHECK.
	Enums          []Enum
	EmbeddedFields []EmbeddedField
	// Dictionaries are lookup objects populated from a source relation.
	Dictionaries               []schemaext.Dictionary         `json:",omitempty"`
	Functions                  []Function                     // PostgreSQL custom functions
	Sequences                  []Sequence                     // PostgreSQL standalone sequences (CREATE SEQUENCE)
	Views                      []View                         // Database views
	MaterializedViews          []MaterializedView             // Database materialized views
	Triggers                   []Trigger                      // Database triggers
	RLSPolicies                []RLSPolicy                    // PostgreSQL Row-Level Security policies
	RLSEnabledTables           []RLSEnabledTable              // Tables with RLS enabled
	Roles                      []Role                         // PostgreSQL roles
	Grants                     []Grant                        // PostgreSQL privilege grants
	ManagedData                []ManagedData                  // Declarative reference/seed row data for tables
	Dependencies               map[string][]string            // table -> list of tables it depends on
	FunctionDependencies       map[string][]string            // function -> list of functions it depends on
	SelfReferencingForeignKeys map[string][]SelfReferencingFK // table -> list of self-referencing foreign keys

	// RevokedGrants are privileges the schema says a grantee does not hold,
	// one privilege per entry. A SQL schema file writes them as REVOKE.
	//
	// They are separate from Grants because absence is a statement of its
	// own. A grant the schema does not list is only unasserted, unless the
	// grantee is a role the schema manages; a revoked one is asserted
	// absent whoever the grantee is, including PUBLIC and a role the schema
	// does not create. A privilege is never in both lists. A SQL schema file
	// composes them in statement order, so a later GRANT takes a privilege
	// out of this list and a later REVOKE takes it out of Grants; a source
	// with no statement order that lists one in both is refused, see
	// [ValidateRevokedGrants].
	RevokedGrants []Grant `json:",omitempty"`

	// DeniedGrants are privileges the schema denies a grantee, one privilege
	// per entry. A SQL schema file writes them as DENY, which SQL Server alone
	// has. A denied privilege is withheld from the grantee and from every
	// member of it, whatever grant, schema permission or role membership gives
	// it otherwise, so it is a statement of its own, as a revoked one is. A
	// denied privilege is never in Grants or RevokedGrants: on the server a
	// GRANT, a DENY and a REVOKE of one privilege replace each other, and a
	// SQL schema file composes them in statement order. A source with no
	// statement order that grants and denies one privilege is refused, see
	// [ValidateDeniedGrants]. WithOption is never set on one.
	//
	// A comparison plans a DENY a database lacks, for any grantee, and takes a
	// DENY the schema does not declare from a role the schema manages only.
	DeniedGrants []Grant `json:",omitempty"`

	// EmbeddedSources retains source-only helper declarations needed to
	// materialize embedded columns again after a schema is merged or finalized.
	EmbeddedSources EmbeddedSources

	// NotDescribed records what this description does not claim to describe, so
	// a comparator can tell an object the description says is gone from one it
	// was never asked about. The zero value claims everything, which is what a
	// hand-authored schema file is; see [ptah.run/core/coverage].
	//
	// `omitzero` is load-bearing rather than cosmetic. This struct's JSON
	// encoding IS the desired-state fingerprint (see
	// [ptah.run/internal/atlasschema.SchemaFingerprint] and the plan
	// file's `to` attribute), so a field that serialized unconditionally would
	// change the fingerprint of every schema anyone has already planned against
	// -- the one thing "adding coverage changes no existing plan" promises it
	// does not do. A description that declares no limits must encode exactly as
	// it did before this field existed.
	NotDescribed coverage.Set `json:",omitzero"`
}

// ReferenceKeys is the input to reference validation before selectors
// remove indexes or constraints. The slices share the source's lifetime
// and must remain read-only.
type ReferenceKeys struct {
	Tables      []Table
	Fields      []Field
	Constraints []Constraint
	Indexes     []Index
}

// Schema represents a database schema/namespace.
type Schema struct {
	// Facets carries typed settings owned by feature providers.
	Facets  schemaext.Facets `json:"facets,omitzero"`
	Name    string           // Schema name, e.g. "public"
	Comment string           // Optional schema comment/description
	Charset string           // Optional default character set (MySQL/MariaDB)
	Collate string           // Optional default collation (MySQL/MariaDB)
	Engine  string           // Optional database engine with its arguments and settings (ClickHouse)
}

// EmbeddedField represents an embedded field in a Go struct that should be handled specially
// during schema generation. Embedded fields allow for composition and reuse of common field
// patterns across multiple tables.
//
// The EmbeddedField supports four different modes of handling:
//   - "inline": Injects the embedded struct's fields directly as separate columns
//   - "json": Serializes the entire embedded struct into a single JSON/JSONB column
//   - "relation": Creates a foreign key relationship to another table
//   - "skip": Completely ignores the embedded field during schema generation
//
// Usage in Go structs:
//
//	type User struct {
//	    ID int64
//	    //ptah:embedded mode="inline"
//	    Timestamps  // Results in: created_at, updated_at columns
//
//	    //ptah:embedded mode="json" name="metadata" type="JSONB"
//	    Meta UserMeta  // Results in: metadata JSONB column
//
//	    //ptah:embedded mode="relation" field="company_id" ref="companies(id)"
//	    Company Company  // Results in: company_id INTEGER + FK constraint
//	}
type EmbeddedField struct {
	FieldName string // Go field name that distinguishes repeated embeddings of the same type.

	StructName       string                       // Join key shared with the host table and its fields. Each table needs a unique key.
	Mode             string                       // inline, json, relation, skip
	Prefix           string                       // For inline mode - prefix for field names
	Name             string                       // For json mode - column name
	Type             string                       // For json/relation mode - generated column type
	Nullable         bool                         // Whether the field can be null
	Field            string                       // For relation mode - foreign key field name
	Ref              string                       // For relation mode - reference table(column)
	OnDelete         string                       // For relation mode - ON DELETE action
	OnUpdate         string                       // For relation mode - ON UPDATE action
	Comment          string                       // Comment for the field/column
	EmbeddedTypeName string                       // The name of the embedded type (e.g., "Timestamps")
	Overrides        map[string]map[string]string // Platform-specific overrides
}

// EmbeddedSources preserves helper declarations separately from materialized
// database columns so Finalize and Merge remain idempotent.
type EmbeddedSources struct {
	Fields      []Field
	Definitions []EmbeddedField
}

// TargetNames carries the API names that apply to one export target only.
//
// A shared APIName answers all three targets and is what a schema normally
// declares. These exist for the case that shared name cannot cover: a format's
// own naming rules. A name that is legal in OpenAPI can be illegal in GraphQL,
// and the author who wants a deliberate GraphQL name should not have to change
// what the other two publish. Target-specific field names must already satisfy
// the target grammar; target-specific table names are target type-name stems
// and must produce a valid final type without fallback sanitation
// (stokaro/ptah#905, stokaro/ptah#2607).
//
// An empty target name falls back to APIName, and an empty APIName to the
// database name, so an unannotated schema exports exactly as it always did.
type TargetNames struct {
	OpenAPI  string `ptah_export:"openapi_name"`
	GraphQL  string `ptah_export:"graphql_name"`
	Protobuf string `ptah_export:"proto_name"`
}

// Field represents a database column/field definition parsed from Go struct field annotations.
// This is the core building block for table schema generation, containing all the metadata
// needed to generate appropriate CREATE TABLE column definitions for different database platforms.
//
// Field is created by parsing //ptah:schema:field annotations from Go struct fields:
//
//	type Product struct {
//	    //ptah:schema:field name="id" type="SERIAL" primary="true"
//	    ID int64
//
//	    //ptah:schema:field name="name" type="VARCHAR(255)" not_null="true" unique="true"
//	    Name string
//
//	    //ptah:schema:field name="price" type="DECIMAL(10,2)" check="price > 0" default="0.00"
//	    Price float64
//
//	    //ptah:schema:field name="status" type="ENUM" enum="active,inactive" default="active"
//	    Status string
//
//	    //ptah:schema:field name="category_id" type="INTEGER" foreign="categories(id)"
//	    CategoryID int64
//	}
//
// The Field supports platform-specific overrides through the Overrides field:
//
//	//ptah:schema:field name="id" type="SERIAL" platform.mysql.type="INT AUTO_INCREMENT"
//	    ID int64
type Field struct {
	// Facets carries typed settings owned by feature providers.
	Facets     schemaext.Facets `json:"facets,omitzero"`
	StructName string           // Join key shared with its table and embeddings. Each table needs a unique key.
	FieldName  string           // Name of the Go struct field
	Name       string           // Database column name
	// RenamedFrom is the prior stored name in this table, when the declaration requests a rename.
	RenamedFrom string `json:",omitempty"`
	// APIName is the name this column carries in an exported API schema, when
	// that is meant to differ from the column name. Empty leaves the exporters
	// deriving it from Name as they always have.
	//
	// The two identities are separate on purpose: a storage rename should not
	// rename a published field, and a storage-shaped name should not have to
	// become the public one — `billing_amount_minor` can be exported as
	// `amount` and stay itself in the database (stokaro/ptah#905).
	APIName string `ptah_export:"api_name"`
	// APINames overrides APIName for a single export target, and is empty in
	// the ordinary case. See TargetNames.
	APINames TargetNames `ptah_export:",inline"`
	// APIType re-maps this column for API export only: the exporters project it
	// as though the column had this type. It names a type Ptah's own mapping
	// already recognizes, so no format-specific vocabulary is introduced and
	// the same declaration serves OpenAPI, GraphQL and Protobuf.
	//
	// It is for a representation the storage type cannot express well rather
	// than for a new one -- a DECIMAL carried as TEXT keeps its digits, where
	// the numeric mapping would hand it to a float. It changes no value and
	// adds no runtime validation (stokaro/ptah#905).
	APIType string `ptah_export:"api_type"`
	// APIExpose declares whether this column reaches an exported API contract,
	// and in which direction: "none", "read", "write" or "read-write". Empty
	// means the column says nothing, and what that resolves to is the export's
	// field policy rather than a property of the column.
	//
	// It is a declaration about a CONTRACT, not an access-control mechanism. A
	// column omitted here is absent from the generated document; it is not
	// protected at runtime by anything Ptah emits, because Ptah emits no
	// runtime (stokaro/ptah#904).
	//
	// The omitempty is load-bearing rather than tidy: the JSON encoding of
	// [Database] IS the desired-state fingerprint that plan files record, so a
	// field serializing unconditionally would change that fingerprint for every
	// schema anyone has already planned against. See
	// TestDatabaseJSONEncodingIsTheFingerprint.
	APIExpose string `json:",omitempty" ptah_export:"api_expose"`
	Type      string // Database column type (e.g., "VARCHAR(255)", "INTEGER")
	// TypeRawSQL records that Type was written with Atlas HCL's sql() raw
	// expression -- `type = sql("USER_DEFINED")` -- rather than as a type the
	// grammar names. Type still holds the reduced SQL text so rendered DDL is
	// valid, but a writer that emits Atlas HCL must put the call back: the
	// pinned Atlas community binary refuses the bare identifier
	// (`There is no type named "USER_DEFINED"`) and accepts only the call.
	TypeRawSQL bool
	// TypeIsDeclaredText records that Type names a type of the target engine
	// as it stands: read back from a catalog that stored it verbatim rather
	// than resolving it, or read from a SQL file by a caller that takes the
	// engine's own type names, as ptah-compat does on SQL Server.
	//
	// A renderer honors it by writing the type as it stands instead of
	// canonicalizing the spelling: a description that rewrote `VARCHAR(80)`
	// to `TEXT` would replay as a different table, and the comparison then
	// planned a rebuild that changed nothing (stokaro/ptah#2040). Read in SQL
	// Server's own types, a file's varchar(20) is the single-byte varchar,
	// where the portable mapping writes NVARCHAR(20).
	//
	// A Go, YAML or HCL declaration never carries it, and neither does a SQL
	// file read in portable names, so each still renders through the
	// dialect's canonical spelling.
	//
	// `omitzero` is load-bearing rather than cosmetic, for the reason
	// [Database.NotDescribed] gives: this struct's JSON encoding IS the
	// desired-state fingerprint, so a field that serialized unconditionally
	// would change the fingerprint of every schema anyone has already planned
	// against.
	TypeIsDeclaredText bool `json:",omitzero"`
	Nullable           bool // Whether the column allows NULL values
	Primary            bool // Whether this is a primary key column
	AutoInc            bool // Whether this column auto-increments
	// IdentityGeneration stores PostgreSQL identity generation mode: ALWAYS or BY_DEFAULT.
	IdentityGeneration string
	// IdentityStart stores the optional PostgreSQL identity START WITH value.
	IdentityStart string
	// IdentityIncrement stores the optional PostgreSQL identity INCREMENT BY value.
	IdentityIncrement string
	// IdentityOptions stores raw PostgreSQL identity sequence options for SQL round-trips.
	IdentityOptions string
	// OwnedSequenceType is the integer type of the sequence a serial column
	// owns, where a database read found one that is not the column's type; see
	// [ptah.run/catalog.Column.OwnedSequenceType]. A declaration leaves it empty.
	//
	// It is not a type the schema asks for. A serial column always declares the
	// sequence its serial type builds, and is created with that one. The field
	// only says that the source holds another, so that a comparison with a
	// database whose column holds the same finds no change. `omitzero` keeps it
	// out of the fingerprint of every schema that has no such column, as for
	// TypeIsDeclaredText.
	OwnedSequenceType string `json:",omitzero"`

	Unique         bool   // Whether this column has a unique constraint
	UniqueExpr     string // Custom unique constraint expression
	Default        string // Default value for the column
	DefaultSet     bool   // Whether Default is set, including an empty string literal
	DefaultExpr    string // Default expression (e.g., "NOW()", "UUID()", "CURRENT_TIMESTAMP", "1", "true")
	Foreign        string // Foreign key reference (e.g., "users(id)")
	ForeignKeyName string // Custom foreign key constraint name
	OnDelete       string // Foreign key ON DELETE action (CASCADE, SET NULL, RESTRICT, NO ACTION)
	OnUpdate       string // Foreign key ON UPDATE action (CASCADE, SET NULL, RESTRICT, NO ACTION)
	// ForeignKeyNameDerived marks a ForeignKeyName that Ptah chose because the
	// declaration named none. A comparison lets a key the server named itself
	// satisfy such a declaration; a name the author wrote is never paired with
	// a server-chosen one.
	ForeignKeyNameDerived bool
	// Deferrable marks a single-column foreign key whose check may be postponed
	// to the end of a transaction. See
	// [ptah.run/core/ast.ForeignKeyRef.Deferrable].
	Deferrable bool
	// Initially is the default timing of a deferrable check: "deferred",
	// "immediate", or empty for a clause the author did not write.
	Initially string
	// ForeignKeyMatch is the MATCH type of the column's foreign key: "FULL" or
	// "PARTIAL", and empty for MATCH SIMPLE, which is what a key is without
	// the clause. See [ptah.run/core/ast.ForeignKeyRef.Match].
	ForeignKeyMatch string
	// ForeignKeyNotEnforced marks a column's foreign key the server keeps and
	// does not check. See [ptah.run/core/ast.ForeignKeyRef.NotEnforced].
	ForeignKeyNotEnforced bool
	Enum                  []string // Enum values for ENUM type fields
	Check                 string   // Check constraint expression
	// CheckName is an optional constraint name for the column-level CHECK.
	// Left empty, the CHECK is rendered unnamed, and a comparison expects the
	// name the server gives it: on PostgreSQL `<table>_<column>_check` when
	// the condition names exactly one column and `<table>_check` otherwise, on
	// MySQL `<table>_chk_<n>` in column order, on MariaDB the column's own
	// name. Other targets expect `<table>_<column>_check`.
	CheckName string
	// CheckNameDerived marks a CheckName that Ptah chose because the
	// declaration named none, on a server that would otherwise name the CHECK
	// with a hash no file can know: SQL Server, where the name is
	// `<table>_<column>_check`, numbered past every constraint name of the
	// schema. A comparison lets a CHECK the server named satisfy such a
	// declaration, and a writer of a declaration leaves the name out; a name
	// the author wrote is never paired with a server-chosen one.
	CheckNameDerived bool
	// CheckNotEnforced marks the column-level CHECK as one the server keeps and
	// does not check. See [ptah.run/core/ast.ConstraintNode.NotEnforced].
	CheckNotEnforced bool
	// NotNullConstraintName is an optional explicit constraint name for the
	// column's NOT NULL, carried only where the target persists one as an
	// addressable catalog object. See
	// [ptah.run/core/ast.ColumnNode.NotNullConstraintName].
	NotNullConstraintName string
	// DefaultConstraintName is an optional name for the column's default,
	// carried where the target keeps a default as a named constraint (SQL
	// Server). Left empty, the default is rendered unnamed and a comparison
	// accepts whatever name the database holds. See
	// [ptah.run/core/ast.DefaultValue.ConstraintName].
	DefaultConstraintName string
	// GeneratedExpression stores the raw SQL expression for generated columns.
	GeneratedExpression string
	// GeneratedKind stores the generated column kind, such as VIRTUAL or STORED.
	GeneratedKind string
	// Collate stores the column collation.
	Collate   string
	Comment   string                       // Column comment
	Overrides map[string]map[string]string // Platform-specific overrides (e.g., platform.mysql.type)

	// GeneratedFromEmbedded distinguishes materialized embedded columns from
	// source declarations so Finalize can rebuild them after schema mutation.
	GeneratedFromEmbedded bool
}

// IndexUnstated names the parts of a PostgreSQL index a source cannot spell. A
// comparison leaves a live index as it is there: a Go annotation or an HCL
// document written from a database that holds the part would otherwise plan a
// rebuild that drops it. The zero value is a source that can spell all of them,
// such as SQL, where an absent clause asks for an index without it.
type IndexUnstated struct {
	// StorageParams reports that the source has no place for a storage
	// parameter other than pages_per_range.
	StorageParams bool
	// Collations reports that the source has no place for the collation of a
	// key.
	Collations bool
	// Sharding reports that the source has no place for HASH, or for an ASC that
	// is not the same as saying nothing, on a key of a YugabyteDB index.
	Sharding bool
}

// UnstatedIndexClauses is what a source that names the columns of an index, and
// has no clause for the rest of a key, leaves unstated: Go annotations, YAML,
// DBML and HCL.
func UnstatedIndexClauses() IndexUnstated {
	return IndexUnstated{StorageParams: true, Collations: true, Sharding: true}
}

// IndexPart represents one column or expression inside an index definition.
type IndexPart struct {
	Name     string // Column name
	Expr     string // Raw index expression
	Operator string // PostgreSQL operator class for this part
	Prefix   string // MySQL index prefix length
	Desc     bool   // Whether this part is ordered DESC
	// Collation is the collation this part orders by on PostgreSQL and
	// YugabyteDB, where it names one with COLLATE: the name as the catalog
	// holds it, such as C, or the schema and the name, each in double quotes,
	// such as "app"."MixedCase". Empty is the collation of the column or the
	// expression.
	Collation string
	// Sharding is how YugabyteDB splits the index by this part, where the part
	// says so: [IndexShardingHash] for HASH and [IndexShardingRange] for ASC or
	// DESC. Empty leaves it to the server, which hashes the first part and
	// orders the others.
	Sharding string
	// NullsOrder is an explicit NULLS ordering for this part: "FIRST",
	// "LAST", or empty for the direction's default (NULLS LAST for ASC,
	// NULLS FIRST for DESC on PostgreSQL).
	NullsOrder string
}

// The values of IndexPart.Sharding, matching
// [ptah.run/core/ast.IndexShardingHash] and
// [ptah.run/catalog.IndexShardingHash].
const (
	IndexShardingHash  = "HASH"
	IndexShardingRange = "RANGE"
)

// Index NULLS ordering spellings for IndexPart.NullsOrder, matching
// [ptah.run/core/ast.NullsOrderFirst] and
// [ptah.run/catalog.NullsOrderFirst] so the value survives every
// hop between the three index-part shapes unchanged.
const (
	NullsOrderFirst = "FIRST"
	NullsOrderLast  = "LAST"
)

// Index represents a database index definition parsed from Go struct annotations.
// Indexes are used to improve query performance and enforce uniqueness constraints
// on one or more columns.
//
// Index is created by parsing //ptah:schema:index annotations:
//
//	type User struct {
//	    //ptah:schema:field name="id" type="SERIAL" primary="true"
//	    ID int64
//
//	    //ptah:schema:field name="email" type="VARCHAR(255)" not_null="true"
//	    Email string
//
//	    //ptah:schema:field name="status" type="VARCHAR(50)"
//	    Status string
//
//	    // Single column index
//	    //ptah:schema:index name="idx_users_email" fields="email" unique="true"
//	    _ int
//
//	    // Multi-column index
//	    //ptah:schema:index name="idx_users_email_status" fields="email,status"
//	    _ int
//
//	    // PostgreSQL GIN index for JSONB fields
//	    //ptah:schema:index name="idx_users_tags" fields="tags" type="GIN"
//	    _ int
//
//	    // Partial index with WHERE condition
//	    //ptah:schema:index name="idx_active_users" fields="status" condition="deleted_at IS NULL"
//	    _ int
//
//	    // Trigram similarity index
//	    //ptah:schema:index name="idx_users_name_trgm" fields="name" type="GIN" ops="gin_trgm_ops"
//	    _ int
//
//	    // Cross-table index targeting specific table
//	    //ptah:schema:index name="idx_products_name" fields="name" table="products"
//	    _ int
//	}
//
// # ClickHouse data-skipping indexes
//
// On ClickHouse, a data-skipping index's type and granularity belong to the
// ClickHouse owner. They are declared as platform properties,
// `platform.clickhouse.type` and `platform.clickhouse.granularity`, which the
// selected owner decodes into a facet before preparation or rendering. The
// common `type=` key names the skipping-index type on ClickHouse as well. The
// type accepts any spelling ClickHouse understands, such as `minmax`, `set(N)`,
// `bloom_filter(p)` or `tokenbf_v1(...)`; the granularity counts table granules
// per index block. A setting left out keeps an existing index's value and gives
// a new index the creation default, `minmax` with granularity 1.
//
//	type Event struct {
//	    //ptah:schema:field name="payload" type="String"
//	    Payload string
//
//	    //ptah:schema:index name="idx_e_payload" fields="payload" type="bloom_filter(0.01)" platform.clickhouse.granularity="64"
//	    _ int
//	}
type Index struct {
	// Facets carries typed settings owned by feature providers.
	Facets     schemaext.Facets `json:"facets,omitzero"`
	StructName string           // Name of the Go struct this index belongs to
	Name       string           // Index name (e.g., "idx_users_email")
	Fields     []string         // Column names included in the index
	// Parts carries structured index elements for dialect-specific metadata,
	// such as DESC ordering and expression indexes. Fields remains the legacy
	// column/expression list for compatibility.
	Parts   []IndexPart
	Unique  bool   // Whether this is a unique index
	Comment string // Index comment/description
	// Overrides contains target-scoped source properties. Selected feature
	// owners decode claimed keys into facets before preparation or rendering.
	// It is declaration syntax, not an alternative representation of settings.
	Overrides map[string]map[string]string
	// Invisible marks an index the optimizer does not use while the server
	// keeps maintaining it: MySQL's INVISIBLE and MariaDB's IGNORED. A target
	// without an invisible index refuses one rather than build it visible.
	Invisible bool
	// NullsDistinct carries PostgreSQL UNIQUE INDEX NULLS [NOT] DISTINCT
	// state. Nil means the clause was not specified.
	NullsDistinct *bool

	// Type carries the dialect-specific index type. For PostgreSQL this is
	// GIN/GIST/BTREE/HASH. On ClickHouse the owner decodes it into the
	// data-skipping-index facet, so no ClickHouse renderer reads it here.
	Type string
	// Condition is the WHERE clause for partial or filtered indexes.
	Condition string
	// Concurrently records that the source asked for PostgreSQL's non-locking
	// index build -- `CREATE INDEX CONCURRENTLY`.
	//
	// The parser has always accepted the keyword and the conversion dropped it,
	// so a `.sql` desired state asking for a concurrent build was planned as a
	// locking one, silently. On a table large enough for the request to be
	// worth making, that is the difference between a migration and an outage
	// (stokaro/ptah#1663). internal/sqlschema records the same loss for
	// ClickHouse skipping-index granularity.
	//
	// Three readers act on it, and the render path was the last to arrive
	// (stokaro/ptah#3042). internal/planner/dialects/postgres plans the build,
	// internal/modelast carries it onto the AST so the PostgreSQL renderer can
	// emit the keyword, and internal/txrequire reads that node to route the
	// statement out of a transaction block -- which is what a concurrent build
	// cannot run inside. A target in this family without the capability, such
	// as CockroachDB or Spanner, records the loss rather than building under a
	// lock without saying so.
	Concurrently bool
	// Operator is the operator class (PostgreSQL only, e.g. "gin_trgm_ops").
	Operator string
	// IncludeColumns carries INCLUDE payload columns for PostgreSQL,
	// YugabyteDB, and Spanner PostgreSQL-dialect covering indexes.
	IncludeColumns []string
	// StorageParams carries YDB full-text analyzer options and PostgreSQL index storage parameters rendered as
	// WITH (key='value'), for example pages_per_range for BRIN indexes.
	StorageParams map[string]string
	// TableName is the cross-table association (overrides StructName-based
	// resolution when set).
	TableName string
	// Unstated names what the source this index came from has no place for, so
	// its silence about it is no request to change a live index.
	Unstated IndexUnstated

	// Requires names the objects this index cannot be built without, under a
	// common kind, so the model names them without importing their owners:
	// the extensions it needs, as [objectidentity.KindExtension] identities of
	// their exact names, sorted. They are the catalog's answer rather than the
	// index's own DDL spelling, filled in when the schema was read from a live
	// PostgreSQL catalog.
	//
	// An operator class is printed only when it is not the default for its key's
	// type on the index's access method, so an index resting on a default class
	// an extension supplies spells no token of that extension: `USING gin (n)`
	// over an integer column needs btree_gin, and `isbn` at least says a word
	// [Extension.Provides] can match. The catalog is asked instead of the text
	// (stokaro/ptah#1286).
	//
	// A printed class such as pg_trgm's `gin_trgm_ops` is recorded here too. The
	// field is the catalog's answer, not "the part the DDL left out", so a reader
	// of it must not conclude that the document names nothing behind the edge.
	//
	// Empty means not measured or nothing to report. Annotation and YAML sources
	// have no catalog to ask and leave it unset.
	Requires []objectidentity.ID
}

// Constraint declares a common table-level CHECK, UNIQUE, PRIMARY KEY or
// FOREIGN KEY constraint. Feature-owned constraints live in Database.FeatureObjects.
type Constraint struct {
	// Facets carries typed settings owned by feature providers. On a
	// PRIMARY KEY constraint they are the settings of the table's primary
	// key, which [Table.PrimaryKeyFacets] carries for a key declared on the
	// table.
	Facets     schemaext.Facets `json:"facets,omitzero"`
	StructName string           // Name of the Go struct this constraint belongs to
	Name       string           // Constraint name (e.g., "positive_total")
	Type       string           // Constraint type: CHECK, UNIQUE, PRIMARY KEY, FOREIGN KEY
	Table      string           // Table name (if different from struct name)

	// NameDerived marks a FOREIGN KEY name, or the name of a CHECK written on
	// a column, in an unlabeled HCL check block or in a table's checks list,
	// that Ptah chose because the declaration named none. See
	// [Field.ForeignKeyNameDerived].
	NameDerived bool

	// ServerNamed marks a CHECK or UNIQUE a description of a database read
	// under a name the server chose ([ptah.run/catalog.Constraint.GeneratedName]).
	// The description leaves it unnamed, and a render writes it with no name,
	// as its declaration was, so the server names it again. Ptah names no
	// such CHECK itself, where it names an unnamed CHECK of any other source.
	ServerNamed bool

	// UsingMethod is the index access method of a PRIMARY KEY.
	UsingMethod string

	// CHECK constraint specific fields
	CheckExpression string // Check expression for CHECK constraints

	// UNIQUE/PRIMARY KEY constraint specific fields
	Columns []string // Column names for UNIQUE/PRIMARY KEY constraints
	// IncludeColumns carries PostgreSQL INCLUDE columns for covering UNIQUE
	// constraints.
	IncludeColumns []string
	// NullsDistinct carries PostgreSQL UNIQUE NULLS [NOT] DISTINCT state.
	// Nil means the clause was not specified.
	NullsDistinct *bool

	// FOREIGN KEY constraint specific fields
	ForeignTable   string   // Referenced table name
	ForeignColumn  string   // Referenced column name for single-column foreign keys
	ForeignColumns []string // Referenced column names for composite foreign keys
	OnDelete       string   // ON DELETE action
	OnUpdate       string   // ON UPDATE action
	// Deferrable marks a FOREIGN KEY, UNIQUE, PRIMARY KEY or CHECK constraint
	// whose check may be postponed to the end of a transaction. See
	// [ptah.run/core/ast.ForeignKeyRef.Deferrable] and
	// [ptah.run/core/ast.ConstraintNode.Deferrable]. A target without the
	// capability refuses a deferrable constraint rather than write it plain.
	Deferrable bool
	// Initially is the default timing of a deferrable check: "deferred",
	// "immediate", or empty for a clause the author did not write.
	Initially string
	// Match is the MATCH type of a FOREIGN KEY: "FULL" or "PARTIAL", and empty
	// for MATCH SIMPLE, which is what a key is without the clause. See
	// [ptah.run/core/ast.ForeignKeyRef.Match].
	Match string
	// NotEnforced marks a CHECK or a FOREIGN KEY the server keeps and does not
	// check. See [ptah.run/core/ast.ConstraintNode.NotEnforced].
	NotEnforced bool
	// WithoutOverlaps marks a PRIMARY KEY or UNIQUE constraint whose last column
	// is a range or multirange the key keeps from overlapping. See
	// [ptah.run/core/ast.ConstraintNode.WithoutOverlaps].
	WithoutOverlaps bool
	// Period marks a FOREIGN KEY whose last referencing and referenced columns
	// are ranges, written with PERIOD. See
	// [ptah.run/core/ast.ForeignKeyRef.Period].
	Period bool
	// NotValid marks a CHECK or FOREIGN KEY constraint that may stay
	// unvalidated: the server checks new rows and has not checked the rows the
	// table held when the constraint was added. A database that holds it
	// validated satisfies it, and one that holds it NOT VALID is left so. A
	// constraint without it is one the rows already present must satisfy, so
	// a database holding it NOT VALID is planned a VALIDATE CONSTRAINT. It is
	// written only where a constraint is added to a table that exists; a
	// table created with it has no rows to leave unchecked.
	NotValid bool
	// Disabled declares a CHECK or FOREIGN KEY the server keeps and checks no
	// row against until it is enabled again: SQL Server's NOCHECK CONSTRAINT.
	// A plan disables it where the database holds it enabled, and creates it
	// disabled. A database that holds it disabled but declared without
	// Disabled is planned enabled, with every row checked. It requires
	// [ptah.run/core/platform/capability.DisabledConstraints]; a target
	// without it refuses the declaration.
	Disabled bool

	// Requires names the objects the index backing this constraint cannot be
	// built without, as the catalog resolves them. The dependency metadata
	// survives conversion even when the backing index is omitted. See [Index.Requires].
	Requires []objectidentity.ID

	Comment string // Constraint comment/description
}

// ForeignColumnsOrDefault returns the referenced column list for FOREIGN KEY
// constraints, falling back to ForeignColumn for legacy single-column callers.
func (c Constraint) ForeignColumnsOrDefault() []string {
	if len(c.ForeignColumns) > 0 {
		return c.ForeignColumns
	}
	if c.ForeignColumn != "" {
		return []string{c.ForeignColumn}
	}
	return nil
}

// Table represents a database table configuration parsed from Go struct annotations.
// This defines the overall table properties and metadata that will be used to generate
// CREATE TABLE statements.
//
// Table is created by parsing //ptah:schema:table annotations:
//
//	//ptah:schema:table name="users" comment="User accounts table"
//	type User struct {
//	    //ptah:schema:field name="id" type="SERIAL" primary="true"
//	    ID int64
//
//	    //ptah:schema:field name="email" type="VARCHAR(255)" not_null="true"
//	    Email string
//	}
//
// Platform-specific configurations can be specified using overrides:
//
//	//ptah:schema:table name="products" platform.mysql.engine="InnoDB" platform.mysql.comment="Product catalog"
//	type Product struct {
//	    // ... fields
//	}
//
// Composite primary keys can be defined using the primary_key attribute:
//
//	//ptah:schema:table name="user_roles" primary_key="user_id,role_id"
//	type UserRole struct {
//	    //ptah:schema:field name="user_id" type="INTEGER" foreign="users(id)"
//	    UserID int64
//
//	    //ptah:schema:field name="role_id" type="INTEGER" foreign="roles(id)"
//	    RoleID int64
//	}
type Table struct {
	// Mode specifies generated periods, optimized storage or graph semantics.
	Mode *schemaext.TableMode `json:",omitempty"`
	// Projections lists the stored queries declared on this table.
	Projections []schemaext.TableProjection `json:",omitempty"`
	// ProjectionsStated distinguishes an explicitly empty set from no declaration.
	ProjectionsStated bool `json:",omitempty"`
	// Assumptions lists the ClickHouse ASSUME constraints declared on this
	// table.
	Assumptions []schemaext.TableAssumption `json:",omitempty"`
	// AssumptionsStated distinguishes an explicitly empty set from no declaration.
	AssumptionsStated bool `json:",omitempty"`
	// Facets carries typed settings owned by feature providers.
	Facets     schemaext.Facets `json:"facets,omitzero"`
	StructName string           // Unique key that joins this table to Field.StructName and EmbeddedField.StructName.
	Name       string           // Database table name
	// RenamedFrom is the prior stored name in this schema, when the declaration requests a rename.
	RenamedFrom string `json:",omitempty"`
	// APIName is the name this table carries in an exported API schema, when
	// that differs from the table name. Empty leaves the exporters deriving it
	// from Name as they always have.
	//
	// It is the table-level half of the same separation the field carries: a
	// storage rename should not rename a published type, so an established
	// `Invoice` can keep its name while the table underneath becomes
	// `billing_invoices` (stokaro/ptah#905).
	APIName string `ptah_export:"api_name"`
	// APINames overrides APIName for a single export target, and is empty in
	// the ordinary case. See TargetNames.
	APINames TargetNames `ptah_export:",inline"`
	Schema   string      // Optional database schema/namespace (PostgreSQL-style)
	// Engine is the table's storage engine as a declaration writes it, the
	// bare `engine` attribute, which more than one target reads: the MySQL
	// family writes it as ENGINE, under an engine its own table options state,
	// and ClickHouse starts its settings from it.
	Engine     string
	Collate    string   // Table default collation (MySQL/MariaDB specific)
	Comment    string   // Table comment/description
	PrimaryKey []string // Composite primary key column names
	// PrimaryKeyName is the name a declaration gave the primary key, empty
	// when it named none.
	//
	// A constraint name is what a later ALTER TABLE ... DROP CONSTRAINT names,
	// what a hand-written migration refers to, and what an operator reads in an
	// error. Nothing carried it, so a declared `CONSTRAINT c_pk PRIMARY KEY (b)`
	// reached PostgreSQL as `t_named_pkey` and `--dry-run` reported the schema
	// synced afterwards -- for a composite key as well as a single-column one
	// (stokaro/ptah#2180).
	PrimaryKeyName string
	// PrimaryKeyServerNamed marks a primary key a description of a database
	// read under a name the server chose
	// ([ptah.run/catalog.Constraint.GeneratedName]). The description leaves the
	// key unnamed, and a render writes it with no name, as its declaration was,
	// so the server names it again. Ptah names no such key itself, where it
	// names an unnamed key of any other source on a server that would name it
	// with a hash.
	PrimaryKeyServerNamed bool
	// PrimaryKeyParts carries dialect-specific metadata for composite primary
	// key elements, such as MySQL prefix lengths and DESC ordering.
	PrimaryKeyParts []PrimaryKeyPart
	// PrimaryKeyInclude carries PostgreSQL INCLUDE columns for table-level
	// primary keys.
	PrimaryKeyInclude []string
	// PrimaryKeyMethod is the access method a MySQL-family primary key asks
	// for, `USING HASH` after its parts: "HASH", or empty for the engine's
	// default. MariaDB keeps it and reports INDEX_TYPE HASH; MySQL builds BTREE
	// on InnoDB. The key renders as a table constraint, because the column
	// spelling has no place for the clause.
	PrimaryKeyMethod string
	// PrimaryKeyFacets carries the typed settings feature providers own of
	// the primary key the table declares in [Table.PrimaryKey] or
	// [Table.PrimaryKeyParts], such as the MySQL family's KEY_BLOCK_SIZE
	// hint. A setting needs a key to hang on, so a renderer writes the key as
	// a table constraint when the table carries one. A PRIMARY KEY
	// [Constraint] carries its own in [Constraint.Facets].
	PrimaryKeyFacets schemaext.Facets `json:"primary_key_facets,omitzero"`
	// PrimaryKeyComment is the MySQL-family primary index comment.
	PrimaryKeyComment string
	// PrimaryKeyDeferrable marks a primary key whose uniqueness check may be
	// postponed to the end of a transaction, as
	// [Constraint.Deferrable] does for another constraint. A deferrable key
	// renders as a table constraint, because the column spelling has no
	// place for the clause on every target.
	PrimaryKeyDeferrable bool
	// PrimaryKeyInitially is the default timing of a deferrable primary key:
	// "deferred", "immediate", or empty for a clause the author did not write.
	PrimaryKeyInitially string
	// PrimaryKeyWithoutOverlaps marks a primary key whose last column is a range
	// or multirange that the key keeps from overlapping. See
	// [ptah.run/core/ast.ConstraintNode.WithoutOverlaps]. Such a key renders as
	// a table constraint, because the column spelling has no place for the
	// clause.
	PrimaryKeyWithoutOverlaps bool
	Checks                    []string                     // Table-level check constraints
	CustomSQL                 string                       // Custom SQL to append to CREATE TABLE
	Overrides                 map[string]map[string]string // Platform-specific overrides

	// DependsOn names tables this one must be created after, beyond the ones
	// its foreign keys imply. See [BuildDependencyGraph] for what a declared
	// edge answers that a reference cannot.
	DependsOn []string `json:",omitempty"`
}

// PrimaryKeyPart represents one column reference inside a table primary key.
type PrimaryKeyPart struct {
	Name   string // Column name
	Prefix string // MySQL index prefix length
	Desc   bool   // Whether the column is ordered DESC
}

// QualifiedName returns the schema-qualified database table name when a schema
// is configured, or the plain table name otherwise.
func (t Table) QualifiedName() string {
	return QualifyTableName(t.Schema, t.Name)
}

// QualifyTableName returns an unambiguous schema-qualified table reference.
// Components containing identifier delimiters are encoded with SQL-standard
// double quotes so a literal dot cannot be confused with schema qualification.
// Renderers remain responsible for converting that canonical reference to the
// target dialect's quote style.
func QualifyTableName(schema, table string) string {
	return tableref.Canonical(schema, table)
}

// Enum represents a global enumeration type definition that can be shared across
// multiple tables and fields. Global enums are automatically generated when ENUM type
// fields are defined in struct annotations.
//
// What makes an enum "global":
// Global enums are database-level type definitions (particularly in PostgreSQL) that can be
// referenced by multiple tables and columns. Unlike inline enum constraints, global enums:
//   - Are created once as a database type (CREATE TYPE ... AS ENUM in PostgreSQL)
//   - Can be reused across multiple tables and columns
//   - Provide better type safety and consistency
//   - Allow for easier maintenance when enum values need to be modified
//
// How global enums are created:
// When you define a field with type="ENUM" and enum values, Ptah automatically generates
// a global enum with a standardized name pattern: "enum_{struct_name}_{field_name}":
//
//	type User struct {
//	    //ptah:schema:field name="status" type="ENUM" enum="active,inactive,suspended" default="active"
//	    Status string  // Creates global enum: "enum_user_status"
//	}
//
//	type Post struct {
//	    //ptah:schema:field name="status" type="ENUM" enum="draft,published,archived" default="draft"
//	    Status string  // Creates global enum: "enum_post_status"
//	}
//
// Database platform differences:
//   - PostgreSQL: Creates actual ENUM types (CREATE TYPE enum_user_status AS ENUM ('active', 'inactive'))
//   - MySQL/MariaDB: Uses ENUM column type with values (status ENUM('active', 'inactive'))
//   - SQLite: Uses CHECK constraints with IN clauses (status TEXT CHECK (status IN ('active', 'inactive')))
//
// Example of generated SQL:
//
//	PostgreSQL:
//	  CREATE TYPE enum_user_status AS ENUM ('active', 'inactive', 'suspended');
//	  CREATE TABLE users (status enum_user_status DEFAULT 'active');
//
//	MySQL:
//	  CREATE TABLE users (status ENUM('active', 'inactive', 'suspended') DEFAULT 'active');
type Enum struct {
	// Facets carries typed settings owned by feature providers.
	Facets schemaext.Facets `json:"facets,omitzero"`
	Name   string           // The generated enum type name (e.g., "enum_user_status")
	// Schema owns the enum, empty for the connection's or document's default
	// schema. It is a field rather than a qualifier folded into Name because
	// Name is what a column's declared type is matched against, and a domain,
	// composite and range each keep the two apart for the same reason.
	//
	// An enum is a TYPE, so its identity is (schema, name) exactly as a
	// domain's is: public.mood and extra.mood are two types with different
	// value sets. Without this field an enum read out of a non-default schema
	// was described as belonging to the connected one, and applying that
	// description built the type in the wrong schema and typed the column that
	// uses it against the wrong type (stokaro/ptah#1276).
	Schema string
	Values []string // The allowed enum values (e.g., ["active", "inactive", "suspended"])
	// Comment is the type's own comment. The PostgreSQL family stores it with
	// COMMENT ON TYPE; a dialect that writes an enum inline in a column has no
	// type to hold one.
	Comment string
}

// QualifiedName returns schema.name when Schema is set, or Name otherwise.
//
// Name is returned VERBATIM when Schema is empty, rather than through
// QualifyTableName, because Name is not always a bare identifier here. A SQL
// schema file loaded through internal/sqlschema parks the qualifier in
// Name -- `public.e1` -- and an enum may legitimately be named with a literal
// dot, which QualifyTableName canonicalizes by quoting. Running either through
// it changes the identifier: `public.e1` becomes the single quoted name
// "public.e1", and the already-quoted "tenant.data" gains a second layer.
func (e Enum) QualifiedName() string {
	if strings.TrimSpace(e.Schema) == "" {
		return e.Name
	}
	return QualifyTableName(e.Schema, e.Name)
}

// Function represents a PostgreSQL custom function definition parsed from Go struct annotations.
//
// Functions are defined using //ptah:schema:function annotations and are used to create
// custom PostgreSQL functions that can be referenced by RLS policies, triggers, or application code.
//
// Function is created by parsing //ptah:schema:function annotations:
//
//	//ptah:schema:function name="set_tenant_context" params="tenant_id_param TEXT" returns="VOID" language="plpgsql" security="DEFINER" body="BEGIN PERFORM set_config('app.current_tenant_id', tenant_id_param, false); END;"
//	type User struct {
//	    // ... fields
//	}
//
// The function definition supports various PostgreSQL function attributes:
//   - Parameters: Function parameter definitions (e.g., "tenant_id_param TEXT, user_id INTEGER")
//   - Returns: Return type specification (e.g., "VOID", "TEXT", "INTEGER")
//   - Language: Function language (e.g., "plpgsql", "sql")
//   - Security: Security context (e.g., "DEFINER", "INVOKER")
//   - Volatility: Function volatility (e.g., "STABLE", "IMMUTABLE", "VOLATILE")
//   - Body: Function implementation code
//
// Example generated SQL:
//
//	CREATE FUNCTION set_tenant_context(tenant_id_param TEXT)
//	RETURNS VOID AS $$
//	BEGIN
//	    PERFORM set_config('app.current_tenant_id', tenant_id_param, false);
//	END;
//	$$ LANGUAGE plpgsql SECURITY DEFINER;
type Function struct {
	// SourceDefiner records an explicit account in a MySQL SQL source so
	// planning can refuse a change of execution privileges.
	SourceDefiner string `json:"-"`

	// Facets carries typed settings owned by feature providers.
	Facets     schemaext.Facets `json:"facets,omitzero"`
	StructName string           // Name of the Go struct this function is associated with
	Name       string           // Function name (e.g., "set_tenant_context")
	// Kind separates a function from a procedure. Empty means "function",
	// which is what every declaration written before procedures existed meant.
	//
	// The two are one model because they are one catalog row on both engines
	// that have them -- pg_proc with prokind 'f' or 'p', ROUTINE_TYPE FUNCTION
	// or PROCEDURE -- and they differ in exactly one property a schema can
	// state: a procedure returns nothing and is invoked with CALL
	// (stokaro/ptah#1722).
	Kind       string
	Parameters string // Function parameters (e.g., "tenant_id_param TEXT")
	Returns    string // Return type (e.g., "VOID", "TEXT")
	Language   string // Function language (e.g., "plpgsql", "sql")
	Security   string // Security context (e.g., "DEFINER", "INVOKER")
	Volatility string // Function volatility (e.g., "STABLE", "IMMUTABLE", "VOLATILE")
	// DataAccess is the SQL data access the routine states where its
	// volatility does not imply it: NO SQL, CONTAINS SQL, READS SQL DATA or
	// MODIFIES SQL DATA, as MySQL and MariaDB report it. Empty means the one
	// the target writes for the volatility. Only the MySQL family has the
	// characteristic.
	DataAccess string `json:",omitempty"`
	// SQLMode is the sql_mode the routine runs with, on MySQL and MariaDB,
	// which keep the mode of the session that created it. Nil states none: a
	// routine Ptah creates takes the session's mode, and the comparison does
	// not compare the mode the server holds. An empty string is a mode too,
	// the one that names no mode.
	SQLMode *string `json:",omitempty"`
	// Settings are the routine's own configuration settings, each as
	// `name=value` with the value in SQL, as a `SET name = value` clause
	// writes it: `work_mem='8MB'`, `search_path=pg_catalog`.
	//
	// A SECURITY DEFINER routine without a pinned search_path resolves
	// unqualified names through whatever the caller set. Ptah could not express
	// the remedy at all: the parser refused the clause and the renderer emitted
	// routines that could never carry it (stokaro/ptah#2356).
	Settings []string `json:",omitempty"`

	Body    string // Function body/implementation
	Comment string // Optional comment for documentation

	// Dialects scopes this declaration to the named target dialects. See
	// [ScopeToTarget].
	Dialects []string `json:",omitempty"`
}

// Sequence represents a standalone PostgreSQL sequence object parsed from Go
// annotations.
//
// A sequence is a distinct schema object created with CREATE SEQUENCE and
// controlled with ALTER SEQUENCE / DROP SEQUENCE. It is separate from the
// implicit, table-owned sequences that back SERIAL / BIGSERIAL / SMALLSERIAL
// columns: those are created and dropped automatically with their owning
// column and are never emitted as standalone objects.
//
// Sequence is created by parsing //ptah:schema:sequence annotations:
//
//	//ptah:schema:sequence name="order_number_seq" start="1000" increment="1" cache="20"
//	type OrderNumberSeq struct{}
//
// Supported attributes mirror the PostgreSQL CREATE SEQUENCE options:
//   - AsType: the underlying integer type (e.g. "bigint", "integer", "smallint")
//   - Start: the START WITH value
//   - Increment: the INCREMENT BY value (must be non-zero)
//   - MinValue / MaxValue: the MINVALUE / MAXVALUE bounds
//   - Cache: the CACHE size
//   - Cycle: whether the sequence wraps around (CYCLE vs NO CYCLE)
//   - OwnedBy: an optional "table.column" association (OWNED BY), a column
//     of a table in the sequence's own schema. A name is written bare
//     unless it would read back as another name: a name that holds a dot or
//     a double quote, begins with a backtick or a bracket, or begins or ends
//     with white space is double-quoted, so `"a.b".id` is the column id of
//     the table "a.b", and `a."x.y"` the column "x.y" of the table a. An
//     owner in another schema is written with the schema first.
//
// Example generated SQL:
//
//	CREATE SEQUENCE order_number_seq AS bigint START WITH 1000 INCREMENT BY 1 CACHE 20;
type Sequence struct {
	// Facets carries typed settings owned by feature providers.
	Facets      schemaext.Facets `json:"facets,omitzero"`
	StructName  string           // Name of the Go struct this sequence is associated with
	Name        string           // Sequence name (e.g., "order_number_seq")
	Schema      string           // Optional schema/namespace (PostgreSQL-style)
	AsType      string           // Optional underlying integer type (e.g., "bigint")
	Start       *int64           // Optional START WITH value
	Increment   *int64           // Optional INCREMENT BY value (must be non-zero)
	MinValue    *int64           // Optional MINVALUE bound
	MaxValue    *int64           // Optional MAXVALUE bound
	Cache       *int64           // Optional CACHE size
	Cycle       bool             // Whether the sequence uses CYCLE (default NO CYCLE)
	OwnedBy     string           // Optional "table.column" association (OWNED BY)
	IfNotExists bool             // Whether to use IF NOT EXISTS clause
	Comment     string           // Optional comment for documentation

	// CachePerSession reports that each session caches Cache values, as a
	// CockroachDB sequence created with PER SESSION CACHE does. False is the
	// engine's default scope, per node on CockroachDB. No annotation sets it:
	// a read of a CockroachDB database does, and a comparison keeps the scope
	// the database holds.
	CachePerSession bool

	// Dialects scopes this declaration to the named target dialects. See
	// [ScopeToTarget].
	Dialects []string `json:",omitempty"`
}

// sequenceTypeAliases maps accepted spellings of a sequence's underlying
// integer type to the canonical form that PostgreSQL's format_type reports, so
// an annotation using an alias (e.g. int8) does not churn against an
// introspected sequence.
var sequenceTypeAliases = map[string]string{
	"smallint": "smallint",
	"int2":     "smallint",
	"integer":  "integer",
	"int":      "integer",
	"int4":     "integer",
	"bigint":   "bigint",
	"int8":     "bigint",
}

// IsValidSequenceType reports whether asType is an empty (unspecified) or
// recognized sequence integer type. It backs the parser's fail-fast validation
// that keeps unvalidated text out of the rendered AS clause.
func IsValidSequenceType(asType string) bool {
	normalized := strings.ToLower(strings.TrimSpace(asType))
	if normalized == "" {
		return true
	}
	_, ok := sequenceTypeAliases[normalized]
	return ok
}

// Canonicalize normalizes sequence attributes so every downstream consumer
// (planner, renderer, comparator) sees the same values regardless of how the
// annotation was typed. Recognized integer-type aliases are mapped to the
// canonical form; unrecognized types are left as-is for the parser to reject.
func (s *Sequence) Canonicalize() {
	s.Name = strings.TrimSpace(s.Name)
	s.AsType = strings.ToLower(strings.TrimSpace(s.AsType))
	if canonical, ok := sequenceTypeAliases[s.AsType]; ok {
		s.AsType = canonical
	}
	s.OwnedBy = strings.TrimSpace(s.OwnedBy)
	s.Comment = strings.TrimSpace(s.Comment)
}

// QualifiedName returns schema.name when Schema is set, or Name otherwise. It
// is the stable identity used to match a declared sequence against an
// introspected one.
func (s Sequence) QualifiedName() string {
	return QualifyTableName(s.Schema, s.Name)
}

// View represents a database view definition parsed from Go annotations.
//
// View is created by parsing //ptah:schema:view annotations:
//
//	//ptah:schema:view name="active_users" body="SELECT * FROM users WHERE deleted_at IS NULL" with_check="false"
//	type User struct{}
type View struct {
	// SourceDefiner records an explicit account in a MySQL SQL source so
	// planning can refuse a change of execution privileges.
	SourceDefiner string `json:"-"`

	// Facets carries typed settings owned by feature providers.
	Facets     schemaext.Facets `json:"facets,omitzero"`
	StructName string           // Name of the Go struct this view is associated with
	Name       string           // View name
	Body       string           // SELECT query used as the view body
	WithCheck  bool             // Whether to add WITH CHECK OPTION where supported
	Comment    string           // Optional comment for documentation
	// Security is MySQL and MariaDB's SQL SECURITY mode. Empty requests the
	// server default, DEFINER. INVOKER runs the view as its caller.
	Security string `json:",omitempty"`

	// LocalCheck narrows WithCheck to the LOCAL level: a row written through
	// the view is checked against this view's own condition, and not against
	// the conditions of the views it reads. Without it a check option is
	// CASCADED, which is what WITH CHECK OPTION means when it names no level.
	// LocalCheck without WithCheck declares no check option. Only targets
	// whose check option has levels (PostgreSQL, MySQL, MariaDB) render a
	// LOCAL view; the others refuse it.
	LocalCheck bool `json:",omitempty"`

	// Attributes carries a view's own WITH clause on the targets that have one
	// -- SQL Server's SCHEMABINDING and VIEW_METADATA. See
	// [ptah.run/catalog.View] for why they are the view's rather
	// than its body's (stokaro/ptah#2125).
	Attributes []string `json:",omitempty"`

	// Options is the view's PostgreSQL options, each `name=value`, such as
	// security_invoker=true or security_barrier=true: what CREATE VIEW writes
	// as WITH (...) and pg_class.reloptions holds. The check option is not one
	// of them; it is WithCheck.
	//
	// The list is the whole of what the view holds. A view declared without
	// options is a view without them, so a comparison plans the removal of an
	// option the database holds and the declaration leaves out, as it does for
	// a body or a check option the declaration leaves out. Only targets with
	// [ptah.run/core/platform/capability.ViewOptions] render a view that
	// carries options; every other target refuses it.
	Options []string `json:",omitempty"`

	// DependsOn names objects this view must be created after, beyond the ones
	// its body mentions. See [ptah.run/internal/deporder.ViewLike] for what a
	// declared edge answers that a scan of the body cannot.
	DependsOn []string `json:",omitempty"`

	// Owner is the role that owns the view, spelled as the server stores the
	// role's name. A view without a declared owner keeps whatever owner it
	// has: no plan changes it, and a plan that drops and creates the view
	// again gives it back to the owner the database reported. A declared
	// owner is reconciled: a new view is given to it after its CREATE, a view
	// another role owns is given to it with ALTER VIEW ... OWNER TO, and a
	// view created again is given to it in the same plan, before its grants.
	// Declaring an owner never declares the role. Only a target whose
	// descriptor lists views among its managed owner kinds takes one; every
	// other target refuses it.
	Owner string `json:",omitempty"`

	// Dialects scopes this declaration to the named target dialects. See
	// [ScopeToTarget].
	Dialects []string `json:",omitempty"`
}

// MaterializedView represents a database materialized view definition parsed
// from Go annotations.
//
// MaterializedView is created by parsing //ptah:schema:matview annotations:
//
//	//ptah:schema:matview name="user_stats" body="SELECT user_id, COUNT(*) FROM users GROUP BY user_id"
//	type UserStats struct{}
//
// A materialized view carries no refresh strategy. Refreshing is an operation
// rather than schema state: the view is populated when it is created, a changed
// definition is reconciled as DROP and CREATE, and it goes stale only when its
// source data changes -- which a schema comparison cannot observe. See
// [ptah.run/internal/matviewrefresh] for the whole reasoning and the
// refusal a declaration of the retired attribute gets (stokaro/ptah#1625). A
// schedule an engine stores with the view, such as a ClickHouse REFRESH
// EVERY|AFTER clause, is a setting of that engine's owner in Facets.
type MaterializedView struct {
	// Facets carries typed settings owned by feature providers.
	Facets     schemaext.Facets `json:"facets,omitzero"`
	StructName string           // Name of the Go struct this materialized view is associated with
	Name       string           // Materialized view name
	Body       string           // SELECT query used as the materialized view body
	Comment    string           // Optional comment for documentation

	// Options is the materialized view's PostgreSQL storage parameters, each
	// `name=value`, such as fillfactor=70 or autovacuum_enabled=false: what
	// CREATE MATERIALIZED VIEW writes as WITH (...) and pg_class.reloptions
	// holds. As for [View.Options], the list is the whole of what the view
	// holds, and a change to it alone is made in place rather than by
	// replacing the view. A description with a
	// [ptah.run/core/coverage.MaterializedViewOptions] record for the view
	// states nothing about them instead, and a comparison takes the ones the
	// database holds: an HCL document records this for every materialized view
	// it declares, since the block has no attribute for them. Only targets
	// with [ptah.run/core/platform/capability.MaterializedViewOptions] render
	// a materialized view that carries options.
	Options []string `json:",omitempty"`

	// DependsOn names objects this view must be created after, beyond the ones
	// its body mentions. See [ptah.run/internal/deporder.ViewLike] for what a
	// declared edge answers that a scan of the body cannot.
	DependsOn []string `json:",omitempty"`

	// Owner is the role that owns the materialized view, under the rules
	// [View.Owner] states. Changing it alone keeps the view's rows.
	Owner string `json:",omitempty"`

	// Dialects scopes this declaration to the named target dialects. See
	// [ScopeToTarget].
	Dialects []string `json:",omitempty"`
}

// Trigger represents a database trigger definition parsed from Go annotations.
//
// Trigger is created by parsing //ptah:schema:trigger annotations:
//
//	//ptah:schema:trigger name="set_updated_at" table="users" timing="BEFORE" event="UPDATE" for="ROW" body="NEW.updated_at = NOW(); RETURN NEW;"
//	type User struct{}
type Trigger struct {
	// SourceDefiner records an explicit account in a MySQL SQL source so
	// planning can refuse a change of execution privileges.
	SourceDefiner string `json:"-"`

	// Facets carries typed settings owned by feature providers.
	Facets     schemaext.Facets `json:"facets,omitzero"`
	StructName string           // Name of the Go struct this trigger is associated with
	Name       string           // Trigger name
	Table      string           // Target table
	Timing     string           // BEFORE, AFTER, or INSTEAD OF
	// Event is the statement or statements the trigger fires on: INSERT,
	// UPDATE, DELETE or TRUNCATE, several joined by OR, and an UPDATE may name
	// its columns, as in `INSERT OR UPDATE OF a, b`. [Trigger.Canonicalize]
	// puts the members in the order PostgreSQL reports them.
	Event   string
	ForEach string // ROW or STATEMENT
	Body    string // Trigger body
	Comment string // Optional comment for documentation

	// When is the condition of the trigger's WHEN clause, without its
	// parentheses. Empty means the trigger fires unconditionally, unless
	// WhenUnread is set.
	When string `json:",omitempty"`
	// WhenUnread reports that the trigger was converted from a database read
	// that could not report its WHEN condition, so When is empty whatever the
	// server holds; see [ptah.run/catalog.Trigger.WhenUnread]. A comparison
	// does not compare such a condition, and a plan that creates or replaces
	// the trigger is refused, since no statement it could write is known to
	// be right. A trigger a document states never sets it.
	WhenUnread bool `json:",omitempty"`
	// OldTable and NewTable name the transition tables of a REFERENCING
	// clause. Empty means the trigger declares none.
	OldTable string `json:",omitempty"`
	NewTable string `json:",omitempty"`
	// OldAlias and NewAlias are the names a row trigger's body and WHEN
	// condition give the old and the new row, as Oracle's REFERENCING OLD AS
	// o NEW AS n states them. Empty means the default name, OLD or NEW, and a
	// target without row aliases refuses any other.
	OldAlias string `json:",omitempty"`
	NewAlias string `json:",omitempty"`
	// Disabled declares a trigger that is created disabled and does not fire
	// until it is enabled, as Oracle's CREATE TRIGGER ... DISABLE creates
	// one. A comparison plans ALTER TRIGGER ... ENABLE or DISABLE where only
	// the status differs. A target that keeps no trigger status refuses it.
	Disabled bool `json:",omitempty"`

	// ExecuteFunction names an already-existing function the trigger executes
	// instead of a body Ptah owns. It is set when a SQL schema file spells
	// EXECUTE FUNCTION with a function Ptah does not generate (see
	// [Trigger.RunsDeclaredFunction]), so reading such SQL back does not
	// silently rebind the trigger to a Ptah-generated function. Body and
	// ExecuteFunction are alternatives: when ExecuteFunction is set, Ptah does
	// not render a function definition for the trigger.
	ExecuteFunction string
	// FunctionReference names the function Ptah generates for the trigger
	// where a read or a schema file found it, schema-qualified when it named a
	// schema, when that is not FunctionName resolved as a bare name. Empty
	// creates the function as FunctionName where the session resolves a bare
	// name. It says where the function is and what it is called, not what it
	// should be: a comparison plans no move or rename when it differs, and a
	// replacement rewrites the function it names.
	FunctionReference string `json:",omitempty"`
	// FunctionArguments are the text values passed to the trigger function.
	FunctionArguments []string `json:",omitempty"`
	// Follows names the trigger of the same table, timing and event that runs
	// just before this one, on an engine that runs such triggers in an order
	// a CREATE TRIGGER states with FOLLOWS or PRECEDES, as MySQL and MariaDB
	// do. Empty means the trigger runs first, or, where no trigger of the
	// group names one, that the declaration states no order.
	Follows string `json:",omitempty"`
	// SQLMode is the sql_mode the trigger runs with, on MySQL and MariaDB,
	// which keep the mode of the session that created it. Nil states none: a
	// trigger Ptah creates takes the session's mode, and the comparison does
	// not compare the mode the server holds. An empty string is a mode too,
	// the one that names no mode.
	SQLMode *string `json:",omitempty"`

	// Dialects scopes this declaration to the named target dialects. See
	// [ScopeToTarget].
	Dialects []string `json:",omitempty"`
}

// Canonicalize fills in trigger defaults and case-folds attributes reported in
// canonical uppercase by database catalogs.
func (t *Trigger) Canonicalize() {
	t.Timing = strings.ToUpper(strings.TrimSpace(t.Timing))
	t.Event = CanonicalTriggerEvent(t.Event)
	t.ForEach = strings.ToUpper(strings.TrimSpace(t.ForEach))
	t.ExecuteFunction = strings.TrimSpace(t.ExecuteFunction)
	t.When = strings.TrimSpace(t.When)
	t.OldTable = strings.TrimSpace(t.OldTable)
	t.NewTable = strings.TrimSpace(t.NewTable)
	t.Follows = strings.TrimSpace(t.Follows)
	t.OldAlias = strings.TrimSpace(t.OldAlias)
	t.NewAlias = strings.TrimSpace(t.NewAlias)
	if t.ForEach == "" {
		t.ForEach = "ROW"
	}
}

// CanonicalTriggerEvent spells a trigger's event list one way: each event
// keyword in upper case, the members in the order PostgreSQL reports them and
// joined by " OR ", and an UPDATE's columns separated by ", " in the order
// declared, which is the order the server keeps. PostgreSQL reports
// `DELETE OR UPDATE OF b, a` for a trigger declared `UPDATE OF b, a OR
// DELETE`, so the two spellings have to be one.
//
// A column is kept as written, quotes and case included, because whether
// `Total` names the column total or Total depends on the engine that reads the
// statement. A member naming no known event keeps its place after the ones
// that do.
func CanonicalTriggerEvent(event string) string {
	return triggerdef.Canonical(event, nil)
}

// generatedFunctionPrefix starts the name of every function Ptah generates
// for a trigger ([Trigger.FunctionName]).
const generatedFunctionPrefix = "ptah_trigger_"

// RunsDeclaredFunction reports whether executed, the function a database says
// this trigger runs, is a function declared on its own rather than the one Ptah
// generates for this trigger. An empty executed says nothing and reports false.
//
// It is the one answer to "is this function the trigger's own". Reading a
// database into a declaration keeps a declared function by name and folds a
// generated one back into a body; removing a trigger leaves a declared function
// in place and drops a generated one with it. The two must agree, or a
// function described as shared is dropped with the first trigger that goes.
//
// The generated function is recognized by its name in any schema. A read names
// a function outside the schema it resolves names in with that schema, and the
// generated one is created wherever the session that created it resolved a
// bare name, so `app.ptah_trigger_app__items_t` is still the trigger's own.
// FunctionName is built from the table as the declaration spells it, so the
// name is recognized with the table written bare or in any schema:
// `ptah_trigger_items_t` and `ptah_trigger_public__items_t` are both the
// function of trigger t on items or on public.items. A function of another
// name is declared on its own, a function of another trigger's name included,
// which is what lets two triggers share one.
func (t Trigger) RunsDeclaredFunction(executed string) bool {
	return executed != "" && !t.generatedName(functionNamePart(executed))
}

// generatedName reports whether name is a name [Trigger.FunctionName] gives
// this trigger, for its table written bare or with any schema. A name long
// enough to be hashed is recognized only as FunctionName spells it.
func (t Trigger) generatedName(name string) bool {
	if name == t.FunctionName() {
		return true
	}
	suffix := "_" + sanitizeTriggerFunctionPart(t.Name)
	if !strings.HasPrefix(name, generatedFunctionPrefix) || !strings.HasSuffix(name, suffix) ||
		len(name) < len(generatedFunctionPrefix)+len(suffix) {
		return false
	}
	table := t.Table
	if ref, ok := tableref.Parse(strings.TrimSpace(table)); ok {
		table = ref.Name
	}
	bare := sanitizeTriggerFunctionPart(table)
	segment := name[len(generatedFunctionPrefix) : len(name)-len(suffix)]
	return segment == bare || strings.HasSuffix(segment, "__"+bare)
}

// GeneratedFunction is the function Ptah generates for the trigger, as a
// statement names it: FunctionReference when that is set, and FunctionName
// otherwise.
func (t Trigger) GeneratedFunction() string {
	if t.FunctionReference == "" {
		return t.FunctionName()
	}
	return t.FunctionReference
}

// GeneratedFunctionReference is executed, the function a database or a schema
// file says this trigger runs, when it is the function Ptah generates for this
// trigger and is not FunctionName named bare. It is empty for a declared function, for nothing
// reported, and for FunctionName itself, which is where an empty
// FunctionReference creates it. A schema part is kept and quoted only where it
// has to be.
func (t Trigger) GeneratedFunctionReference(executed string) string {
	trimmed := strings.TrimSpace(executed)
	if trimmed == "" || t.RunsDeclaredFunction(trimmed) {
		return ""
	}
	ref, ok := tableref.Parse(trimmed)
	if !ok {
		return ""
	}
	if !ref.Qualified {
		if ref.Name == t.FunctionName() {
			return ""
		}
		return tableref.Canonical("", ref.Name)
	}
	return tableref.Canonical(ref.Schema, ref.Name)
}

// functionNamePart is the name a function reference names, without the schema
// in front of it and without its quotes.
func functionNamePart(reference string) string {
	trimmed := strings.TrimSpace(reference)
	if ref, ok := tableref.Parse(trimmed); ok {
		return ref.Name
	}
	return trimmed
}

// FunctionName returns the deterministic PostgreSQL trigger function name used
// for this trigger. PostgreSQL stores executable trigger code in a function, so
// Ptah manages that linked function as part of the trigger definition.
//
// The table segment and the name segment are each produced by
// sanitizeTriggerFunctionPart and joined by one "_". That function escapes
// every underscore a segment keeps, so the joining "_" is the only unescaped
// one anywhere in the two segments and the pair is always recoverable from the
// join: table "a_b" trigger "c" and table "a" trigger "b_c" land on different
// names, where joining the two segments directly would give both the same
// "ptah_trigger_a_b_c".
func (t Trigger) FunctionName() string {
	name := generatedFunctionPrefix + sanitizeTriggerFunctionPart(t.Table) + "_" + sanitizeTriggerFunctionPart(t.Name)
	if len(name) <= maxPostgreSQLIdentifierLength {
		return name
	}

	hash := fnv.New32a()
	_, _ = hash.Write([]byte(t.Table))
	_, _ = hash.Write([]byte{0})
	_, _ = hash.Write([]byte(t.Name))
	suffix := fmt.Sprintf("_%08x", hash.Sum32())
	return name[:maxPostgreSQLIdentifierLength-len(suffix)] + suffix
}

const maxPostgreSQLIdentifierLength = 63

// sanitizeTriggerFunctionPart normalizes value into one segment of the name
// FunctionName builds: lower case, every run of characters outside
// [a-z0-9_] collapsed to a single "_", leading and trailing "_" trimmed,
// "object" for a result with nothing left, and a leading "_" for a result
// that would otherwise read as a number to PostgreSQL.
//
// The segment built so far then has every "_" it carries doubled to "__".
// That doubling happens last, so the digit-escape prefix above is doubled
// along with the rest. A segment therefore never contains a lone, undoubled
// underscore anywhere in it, including at the very start, and FunctionName's
// single joining "_" stays the one character that decides where one segment
// ends and the next begins, whatever underscores the original table or
// trigger name held.
func sanitizeTriggerFunctionPart(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	var builder strings.Builder
	builder.Grow(len(value))
	lastUnderscore := false
	for i := range len(value) {
		character := value[i]
		if isIdentifierPart(character) {
			builder.WriteByte(character)
			lastUnderscore = false
			continue
		}
		if !lastUnderscore {
			builder.WriteByte('_')
			lastUnderscore = true
		}
	}

	result := strings.Trim(builder.String(), "_")
	if result == "" {
		result = "object"
	} else if result[0] >= '0' && result[0] <= '9' {
		result = "_" + result
	}
	return strings.ReplaceAll(result, "_", "__")
}

func isIdentifierPart(character byte) bool {
	return character >= 'a' && character <= 'z' ||
		character >= '0' && character <= '9' ||
		character == '_'
}

// The two routine kinds one Function can carry.
const (
	// FunctionKindFunction returns a value and is called in an expression.
	FunctionKindFunction = "function"
	// FunctionKindProcedure returns nothing and is invoked with CALL.
	FunctionKindProcedure = "procedure"
)

// IsProcedure reports whether this routine is a procedure.
func (f Function) IsProcedure() bool {
	return strings.EqualFold(strings.TrimSpace(f.Kind), FunctionKindProcedure)
}

// Canonicalize fills in the implicit defaults of the model and case-folds the
// attributes that pg_proc/pg_language always report in canonical form. Apply
// it immediately after constructing or mutating a Function so every downstream
// consumer — parser, planner, renderer, comparator — sees the same values.
//
//   - Language: lowercased and never defaulted. Each engine runs routines in
//     a language of its own -- plpgsql on PostgreSQL, SQL on MySQL, MariaDB
//     and SQL Server, PL/SQL on Oracle -- so an omitted language means the
//     target's, and only a target can say which that is. A comparison reads
//     it through the target's rules (schemacomparison.Routines), and each
//     renderer writes its own.
//   - Security: uppercased and never defaulted. A routine that states no
//     mode runs with its caller's rights on PostgreSQL and SQL Server and with
//     its definer's on MySQL, MariaDB and Oracle, so an omitted mode means the
//     target's, read through the target's rules as the language is.
//   - Volatility: empty → "VOLATILE"; otherwise uppercased. pg_proc surfaces
//     this as "IMMUTABLE", "STABLE", or "VOLATILE".
//   - DataAccess: uppercased, with one space between its words, and never
//     defaulted: empty means the one the volatility implies.
//   - Kind: trimmed and lowercased but never defaulted. Empty already means
//     function everywhere that reads it, and filling it in would rewrite every
//     declaration written before procedures existed into a form its author did
//     not type.
//   - Returns and Parameters: lowercased outside quotes, because PostgreSQL
//     stores types in canonical lowercase (pg_get_function_result,
//     pg_get_function_arguments) and lowercases unquoted parameter names too.
//     An annotation written as returns="VOID" would otherwise false-diff
//     against pg_proc on every run. A string literal, a quoted identifier and
//     a dollar-quoted string keep their case, because the server keeps it: a
//     default declared 'X' is not the default 'x'.
//
// The DB-side read path (internal/dbschema/postgres/reader.go) returns canonical case
// by construction, so it does not need to call this. The motivating callers
// are the annotation parser (which sees raw user-typed text) and any
// programmatic constructor — test fixtures, downstream API consumers — that
// builds Function values without going through the parser.
func (f *Function) Canonicalize() {
	// Lower-cased but NOT defaulted. Empty already means function everywhere
	// that reads it, and filling it in would rewrite every declaration written
	// before procedures existed into a form its author did not type.
	f.Kind = strings.ToLower(strings.TrimSpace(f.Kind))
	f.Language = strings.ToLower(f.Language)
	f.Security = strings.ToUpper(f.Security)
	f.Volatility = strings.ToUpper(f.Volatility)
	if f.Volatility == "" {
		f.Volatility = "VOLATILE"
	}
	f.DataAccess = strings.Join(strings.Fields(strings.ToUpper(f.DataAccess)), " ")
	// Returns and Parameters: PostgreSQL stores types in canonical lowercase
	// (`pg_get_function_result`, `pg_get_function_arguments`) and lowercases
	// unquoted parameter names too. Mirror that on the Go side so an
	// annotation written as `returns="VOID"` or `params="x TEXT"` doesn't
	// false-diff on every run against pg_proc. Only the unquoted words: the
	// renderer writes these fields into the CREATE, so a folded literal is a
	// changed default (stokaro/ptah#3673).
	f.Returns = canonicalReturns(f.Returns)
	f.Parameters = lowerOutsideQuotes(f.Parameters)
}

// canonicalReturns folds a return clause onto the spelling the catalog reports.
//
// The type names go to lowercase for the reason above. The two clause keywords
// do not: measured on PostgreSQL 17, `pg_get_function_result` prints `SETOF
// integer` and `TABLE(a integer, b text)` -- keyword upper, type lower. A
// blanket lowercase would make a set-returning function differ from its own
// catalog row on every comparison, and the plan would replace a routine nobody
// touched, forever.
func canonicalReturns(returns string) string {
	lowered := lowerOutsideQuotes(returns)
	if rest, found := strings.CutPrefix(lowered, "setof "); found {
		return "SETOF " + rest
	}
	if rest, found := strings.CutPrefix(lowered, "table("); found {
		return "TABLE(" + rest
	}
	return lowered
}

// RLSPolicy represents a PostgreSQL Row-Level Security policy definition parsed from Go struct annotations.
//
// RLS policies are defined using //ptah:schema:rls:policy annotations and provide database-level
// tenant isolation by automatically filtering rows based on specified conditions.
//
// RLSPolicy is created by parsing //ptah:schema:rls:policy annotations:
//
//	//ptah:schema:rls:policy name="user_tenant_isolation" table="users" for="ALL" to="inventario_app" using="tenant_id = get_current_tenant_id()"
//	type User struct {
//	    //ptah:schema:field name="tenant_id" type="TEXT" not_null="true"
//	    TenantID string
//	    // ... other fields
//	}
//
// The policy definition supports various PostgreSQL RLS policy attributes:
//   - Name: Policy name for identification
//   - Table: Target table name the policy applies to
//   - PolicyFor: Operations the policy applies to (e.g., "ALL", "SELECT", "INSERT", "UPDATE", "DELETE")
//   - ToRoles: Database roles the policy applies to (e.g., "app_user", "PUBLIC")
//   - UsingExpression: USING clause expression for row filtering
//   - WithCheckExpression: WITH CHECK clause expression for INSERT/UPDATE validation
//
// Example generated SQL:
//
//	CREATE POLICY user_tenant_isolation ON users
//	    FOR ALL
//	    TO inventario_app
//	    USING (tenant_id = get_current_tenant_id());
type RLSPolicy struct {
	StructName          string // Name of the Go struct this policy is associated with
	Name                string // Policy name (e.g., "user_tenant_isolation")
	Table               string // Target table name (e.g., "users")
	PolicyFor           string // Operations policy applies to (e.g., "ALL", "SELECT")
	ToRoles             string // Target roles (e.g., "inventario_app", "PUBLIC")
	UsingExpression     string // USING clause expression for row filtering
	WithCheckExpression string // WITH CHECK clause expression (optional)
	Comment             string // Optional comment for documentation

	// Restrictive declares the policy AS RESTRICTIVE rather than the
	// AS PERMISSIVE default.
	//
	// The distinction is not a spelling: permissive policies are OR-ed with
	// each other and restrictive ones are AND-ed over the result, so a row
	// passes when some permissive policy admits it and every restrictive
	// policy admits it. A restrictive policy declared permissive therefore
	// grants the access it was written to withhold (stokaro/ptah#3121).
	Restrictive bool `json:",omitempty"`

	// Dialects scopes this declaration to the named target dialects. See
	// [ScopeToTarget].
	Dialects []string `json:",omitempty"`
}

// RLSEnabledTable represents a table that has Row-Level Security enabled.
//
// RLS must be enabled on a table before policies can be applied to it.
// This is done using //ptah:schema:rls:enable annotations.
//
// RLSEnabledTable is created by parsing //ptah:schema:rls:enable annotations:
//
//	//ptah:schema:rls:enable table="users"
//	type User struct {
//	    // ... fields
//	}
//
// Example generated SQL:
//
//	ALTER TABLE users ENABLE ROW LEVEL SECURITY;
type RLSEnabledTable struct {
	StructName string // Name of the Go struct this RLS enablement is associated with
	Table      string // Table name to enable RLS on (e.g., "users")
	Comment    string // Optional comment for documentation

	// Forced additionally subjects the table's owner to its policies, which
	// enabling alone does not do: PostgreSQL exempts the owner until the
	// table is also FORCE ROW LEVEL SECURITY. The two are separate flags on
	// the relation, so this is separate state rather than a stronger spelling
	// of enablement (stokaro/ptah#3121).
	Forced bool `json:",omitempty"`

	// Dialects scopes this declaration to the named target dialects. See
	// [ScopeToTarget].
	Dialects []string `json:",omitempty"`
}

// Role represents a PostgreSQL role definition parsed from Go struct annotations.
//
// Roles are defined using //ptah:schema:role annotations and are used to create
// PostgreSQL database roles that can be referenced by RLS policies, granted permissions,
// or used for authentication and authorization.
//
// Role is created by parsing //ptah:schema:role annotations:
//
//	//ptah:schema:role name="app_user" login="true" password="encrypted_password" comment="Application user role"
//	//ptah:schema:role name="admin_user" login="true" superuser="true" comment="Administrator role"
//	//ptah:schema:role name="readonly_user" login="true" comment="Read-only user role"
//	type UserRoles struct {
//	    // Dummy struct to hold role annotations
//	}
//
// The role definition supports various PostgreSQL role attributes:
//   - Name: Role name (e.g., "app_user")
//   - Login: Whether role can login (default: false)
//   - Password: Encrypted password (optional)
//   - Superuser: Whether role is superuser (default: false)
//   - CreateDB: Whether role can create databases (default: false)
//   - CreateRole: Whether role can create other roles (default: false)
//   - Inherit: Whether role inherits privileges (default: true)
//   - Replication: Whether role can initiate replication (default: false)
//   - Comment: Optional comment for documentation
//
// Example generated SQL:
//
//	-- Application user role
//	CREATE ROLE app_user WITH LOGIN PASSWORD 'encrypted_password';
//
//	-- Administrator role
//	CREATE ROLE admin_user WITH LOGIN SUPERUSER;
//
//	-- Read-only user role
//	CREATE ROLE readonly_user WITH LOGIN;
type Role struct {
	// BypassRLS allows this role to bypass row security policies.
	BypassRLS bool `json:"bypass_rls,omitempty"`
	// BypassRLSStated distinguishes explicit NOBYPASSRLS from an omitted option.
	BypassRLSStated bool `json:"bypass_rls_stated,omitempty"`
	// ConnectionLimit bounds concurrent sessions. Minus one removes the limit.
	ConnectionLimit *int64 `json:"conn_limit,omitempty"`
	// ValidUntil is a UTC password expiration timestamp, infinity or -infinity.
	ValidUntil string `json:"valid_until,omitempty"`

	// DatabaseUser marks a SQL Server database user in the shared principal namespace.
	DatabaseUser bool `json:",omitempty"`
	// LoginName names the existing server login. An empty value selects WITHOUT LOGIN.
	LoginName string `json:",omitempty"`
	// Facets carries typed settings owned by feature providers.
	Facets      schemaext.Facets `json:"facets,omitzero"`
	StructName  string           // Name of the Go struct this role is associated with
	Name        string           // Role name (e.g., "app_user")
	Login       bool             // Whether role can login (default: false)
	Password    string           // Encrypted password (optional)
	Superuser   bool             // Whether role is superuser (default: false)
	CreateDB    bool             // Whether role can create databases (default: false)
	CreateRole  bool             // Whether role can create other roles (default: false)
	Inherit     bool             // Whether role inherits privileges (default: true)
	Replication bool             // Whether role can initiate replication (default: false)
	Comment     string           // Optional comment for documentation

	// Group is YDB's: it declares the role as a group, a principal of its own
	// kind that never logs in and is the only kind with members, as YDB's
	// CREATE GROUP makes one. False declares a role, which on YDB is a user. A
	// target without [ptah.run/core/platform/capability.GroupPrincipals]
	// refuses a declared group, because its roles are of one kind and it could
	// not keep the distinction.
	Group bool `json:",omitempty"`

	// MemberOf names the roles this role is a member of, holding every
	// permission they hold, on a target with
	// [ptah.run/core/platform/capability.RoleMembership]. A named role need not
	// be declared here: YDB's own groups, such as DATA-READERS, are groups a
	// declaration can join. A target without the key refuses the list.
	MemberOf []string `json:",omitempty"`

	// MemberOfStated says the declaration states an empty member_of list, as
	// `member_of=""` in an annotation, `member_of: []` in YAML or `member_of =
	// []` in HCL: the role belongs to no role. A provider's SQL document
	// reading sets it for each role it declares in no group, because such a
	// document states a membership only by a statement. It is false where
	// MemberOf names a role, which states the memberships already, and a
	// reader of a live server leaves it false. See [Role.OwnsMemberships].
	MemberOfStated bool `json:",omitempty"`

	// MemberOptions holds the options a membership states, keyed by the group
	// name as MemberOf spells it. A group with no entry states none. A target
	// without [ptah.run/core/platform/capability.RoleMembershipAdmin] refuses
	// a stated admin option, and one without
	// [ptah.run/core/platform/capability.RoleMembershipInheritSet] a stated
	// inherit or set option, rather than leaving it out of the plan.
	MemberOptions map[string]RoleMembershipOptions `json:",omitempty"`

	// Dialects scopes this declaration to the named target dialects. See
	// [ScopeToTarget].
	Dialects []string `json:",omitempty"`
}

// OwnsMemberships reports whether the declaration states every membership of
// the role: MemberOf names a role, or MemberOfStated says an empty list is
// meant. A role that owns its memberships loses one the server holds in
// another declared role and MemberOf leaves out. A role that does not keeps
// every membership the server holds, because a declaration that never wrote
// member_of says nothing about them.
func (r Role) OwnsMemberships() bool {
	return r.MemberOfStated || len(r.MemberOf) > 0
}

// String names the role. It leaves every other attribute out, the password
// first of all, so a role printed with %v or %s, or listed in a report of
// changes, never shows its password.
func (r Role) String() string {
	return r.Name
}

// Grant represents a PostgreSQL privilege grant parsed from Go annotations.
//
// Grants are defined using //ptah:schema:grant annotations and are used to
// manage access-control privileges for roles that Ptah manages as first-class
// schema objects.
//
// Example:
//
//	//ptah:schema:grant role="app_user" privilege="USAGE" on_schema="public"
//	//ptah:schema:grant role="app_user" privilege="SELECT,INSERT" on_table="users"
//	type AccessControl struct{}
type Grant struct {
	StructName string   // Name of the Go struct this grant is associated with
	Role       string   // Role receiving the privilege
	Privileges []string // Privileges to grant, e.g. SELECT, INSERT, USAGE
	OnTable    string   // Target table, mutually exclusive with the other targets
	OnSchema   string   // Target schema, mutually exclusive with the other targets
	OnSequence string   // Target sequence, mutually exclusive with the other targets
	WithOption bool     // Whether the grant includes WITH GRANT OPTION
	GrantedBy  string   // Grantor reported by database introspection, if available
	Comment    string   // Optional comment for documentation

	// OnRoutine names a function or procedure target, mutually exclusive with
	// the other targets. RoutineArguments are its argument types,
	// comma-separated as the declaration wrote them; they are part of the
	// target, because PostgreSQL overloads a routine name by its argument
	// types. RoutineKind is the keyword the declaration used: FUNCTION,
	// PROCEDURE or ROUTINE, and FUNCTION when empty. It is part of the target
	// too: FUNCTION and PROCEDURE never name one routine, since MySQL and
	// MariaDB keep functions and procedures in two namespaces, and PostgreSQL
	// refuses FUNCTION on a procedure and PROCEDURE on a function. ROUTINE
	// names the routine whichever its kind; see [Grant.SameTarget].
	OnRoutine        string `json:",omitempty"`
	RoutineArguments string `json:",omitempty"`
	RoutineKind      string `json:",omitempty"`

	// OnDatabase is YDB's today, the one target with
	// [ptah.run/core/platform/capability.DatabaseGrants]: it names the
	// database itself as the target, mutually exclusive with the other
	// targets: the database the schema is applied to, whatever its name. A
	// target without the key refuses it.
	OnDatabase bool `json:",omitempty"`

	// OnObject names a target of a kind none of the fields above names, and
	// ObjectKind names that kind, one of [GrantObjectKinds]. Both are YDB's
	// today: a scheme object with an access list of its own, such as a topic
	// or an async replication. OnObject is spelled as OnTable is, the
	// object's name qualified by its schema, except that a resource pool,
	// which belongs to the database, is named by its name alone. It is
	// mutually exclusive with the other targets. A target without the
	// capability key of the kind refuses it.
	OnObject   string `json:",omitempty"`
	ObjectKind string `json:",omitempty"`

	// Columns limits the privileges to these columns of the OnTable target:
	// GRANT UPDATE (a, b) ON t. Empty means the whole table. A column
	// privilege and the table privilege of the same name are two privileges,
	// as they are in the catalog, and a REVOKE of the table privilege takes
	// the column privileges with it.
	Columns []string `json:",omitempty"`

	// Dialects scopes this declaration to the named target dialects. See
	// [ScopeToTarget].
	Dialects []string `json:",omitempty"`

	// GrantOptionRevoked reports that the schema takes the grant option on
	// these privileges, as a REVOKE GRANT OPTION FOR after the GRANT declares
	// it: the role holds the privileges without the option. A comparison takes
	// an option the database holds even from a role the schema does not
	// manage, which a GRANT without WITH GRANT OPTION alone does not ask for.
	// WithOption is false where it is set.
	GrantOptionRevoked bool `json:",omitempty"`
}

// Canonicalize fills in normalized privilege and object names used by renderers
// and comparators.
//
// ALL PRIVILEGES becomes ALL, which every comparison and revoke reads as the
// keyword. Kept as written, a revoke of ALL PRIVILEGES names a privilege no
// catalog reports: the plan revokes nothing while the role holds everything,
// and reads as synced.
// The grantee keeps every byte of its name: a space can distinguish it from
// another principal, including the PUBLIC grantee.
func (g *Grant) Canonicalize() {
	seen := make(map[string]bool)
	privileges := make([]string, 0, len(g.Privileges))
	for _, privilege := range g.Privileges {
		trimmed := strings.TrimSpace(privilege)
		if trimmed == "" {
			continue
		}
		normalized := strings.ToUpper(trimmed)
		if strings.Join(strings.Fields(normalized), " ") == "ALL PRIVILEGES" {
			normalized = "ALL"
		}
		if !seen[normalized] {
			seen[normalized] = true
			privileges = append(privileges, normalized)
		}
	}
	g.Privileges = privileges
	g.OnTable = strings.TrimSpace(g.OnTable)
	// A schema keeps its bytes, since ` a` and `a` are two schemas, and only
	// a blank one is cleared. A source that reads a name from text, an
	// annotation or YAML, trims it there.
	if strings.TrimSpace(g.OnSchema) == "" {
		g.OnSchema = ""
	}
	g.OnSequence = strings.TrimSpace(g.OnSequence)
	g.OnRoutine = strings.TrimSpace(g.OnRoutine)
	g.RoutineArguments = strings.TrimSpace(g.RoutineArguments)
	g.RoutineKind = strings.ToUpper(strings.TrimSpace(g.RoutineKind))
	g.OnObject = strings.TrimSpace(g.OnObject)
	g.ObjectKind = strings.Join(strings.Fields(strings.ToUpper(g.ObjectKind)), " ")
	var columns []string
	for _, column := range g.Columns {
		column = strings.TrimSpace(column)
		if column != "" && !slices.Contains(columns, column) {
			columns = append(columns, column)
		}
	}
	g.Columns = columns
	if g.OnRoutine != "" && g.RoutineKind == "" {
		g.RoutineKind = "FUNCTION"
	}
}

// TargetKey names the object a grant is about, for messages and for telling
// whether two grants of one schema name the same object. It is not a SQL
// spelling.
//
// The key carries the kind of target and its name as written, so a table and a
// schema of one name stay apart. A column grant's key names its columns, and
// [Grant.ByColumn] splits a grant into keys of one column each. A routine's
// key starts with its kind and includes its argument types, compared without
// regard to case or spacing: `FUNCTION f()` and `PROCEDURE f()` are two
// targets. Names are not resolved against a schema search path, so `users` and
// `public.users` have different keys; a comparison against a database
// normalizes both sides on its own.
//
// Equal keys name one object, but a routine named with ROUTINE also names the
// function or the procedure of its name, whose key differs; [Grant.SameTarget]
// is the comparison that knows it.
func (g Grant) TargetKey() string {
	switch {
	case g.OnDatabase:
		return "DATABASE"
	case strings.TrimSpace(g.OnObject) != "":
		return strings.Join(strings.Fields(strings.ToUpper(g.ObjectKind)), " ") + " " + strings.TrimSpace(g.OnObject)
	case strings.TrimSpace(g.OnSchema) != "":
		return "SCHEMA " + g.OnSchema
	case strings.TrimSpace(g.OnSequence) != "":
		return "SEQUENCE " + strings.TrimSpace(g.OnSequence)
	case strings.TrimSpace(g.OnRoutine) != "":
		return routineKind(g) + " " + routineTarget(g)
	case len(g.Columns) > 0:
		return "TABLE " + strings.TrimSpace(g.OnTable) + " (" + strings.Join(g.Columns, ", ") + ")"
	default:
		return "TABLE " + strings.TrimSpace(g.OnTable)
	}
}

// SameTarget reports whether g and other name the same object: their
// [Grant.TargetKey] values are equal, or both name one routine by its name and
// argument types and their kinds meet. FUNCTION meets FUNCTION and PROCEDURE
// meets PROCEDURE; ROUTINE meets every kind, as PostgreSQL's GRANT ON ROUTINE
// names a function or a procedure alike. FUNCTION and PROCEDURE never meet:
// measured on PostgreSQL 18.7, GRANT ON PROCEDURE f() fails with "f() is not a
// procedure" for a function f, and MySQL keeps a function and a procedure of
// one name as two routines.
func (g Grant) SameTarget(other Grant) bool {
	if !onRoutine(g) || !onRoutine(other) {
		return g.TargetKey() == other.TargetKey()
	}
	return routineTarget(g) == routineTarget(other) && routineKindsMeet(routineKind(g), routineKind(other))
}

// onRoutine reports whether [Grant.TargetKey] names g's target as a routine.
func onRoutine(g Grant) bool {
	return !g.OnDatabase && strings.TrimSpace(g.OnObject) == "" && strings.TrimSpace(g.OnSchema) == "" &&
		strings.TrimSpace(g.OnSequence) == "" && strings.TrimSpace(g.OnRoutine) != ""
}

// routineKind is the kind a routine grant names, FUNCTION when it names none,
// as [Grant.Canonicalize] fills it in.
func routineKind(g Grant) string {
	if kind := strings.ToUpper(strings.TrimSpace(g.RoutineKind)); kind != "" {
		return kind
	}
	return "FUNCTION"
}

// routineTarget is a routine grant's name and argument types, the argument
// types folded for case and spacing.
func routineTarget(g Grant) string {
	arguments := strings.Join(strings.Fields(strings.ToLower(g.RoutineArguments)), " ")
	arguments = strings.ReplaceAll(arguments, " ,", ",")
	return strings.TrimSpace(g.OnRoutine) + "(" + arguments + ")"
}

// routineKindsMeet reports whether grants on routines of these kinds, one name
// and one argument list, name one routine. It is the one rule [Grant.SameTarget]
// and the deduplication of grants share, so the two cannot disagree on which
// grants fold.
func routineKindsMeet(a, b string) bool {
	return a == b || a == routineKindAny || b == routineKindAny
}

// routineKindAny is the routine kind that names a function or a procedure.
const routineKindAny = "ROUTINE"

// ByColumn returns the grant as one grant per column it names, each naming
// that column alone, so that two grants can be compared column by column. A
// grant that names no column is returned as it is. The privilege list is
// shared with g; the column lists are new.
func (g Grant) ByColumn() []Grant {
	if len(g.Columns) == 0 {
		return []Grant{g}
	}
	split := make([]Grant, 0, len(g.Columns))
	for _, column := range g.Columns {
		one := g
		one.Columns = []string{column}
		split = append(split, one)
	}
	return split
}

// ManagedData declares a set of reference/seed rows that Ptah manages as
// desired-state data for a target table. It is parsed from
// //ptah:schema:data annotations.
//
// Unlike other schema objects, the row values are not embedded in the Go source:
// the annotation points to an external YAML row-data file. The Go annotation
// parser reads comment text and cannot evaluate Go value expressions, and
// reference data naturally lives in a data file rather than in code, so the file
// reference is the source of truth for the rows themselves.
//
// ManagedData is created by parsing //ptah:schema:data annotations:
//
//	//ptah:schema:data table="countries" key="code" file="countries.yaml"
//	type Country struct {
//	    //ptah:schema:field name="code" type="VARCHAR(2)" primary="true"
//	    Code string
//
//	    //ptah:schema:field name="name" type="VARCHAR(255)" not_null="true"
//	    Name string
//	}
//
// Composite keys are declared as a comma-separated list, e.g. key="tenant_id,code".
//
// The referenced file is a top-level YAML list of row maps, resolved relative to
// the directory of the Go source file that carries the annotation. Use
// [ptah.run/core/manageddata.LoadRows] to read it:
//
//   - code: US
//     name: United States
//   - code: CZ
//     name: Czechia
//
// The key column(s) form each row's logical identity and are consumed by the
// (later) data-diff phase to match a desired row against an existing one.
type ManagedData struct {
	// Mode selects INSERT, UPSERT, or SYNC. An empty value selects the
	// full comparison used for external files.
	Mode string `json:",omitempty"`
	// MaxRows bounds both the live and desired sets. Zero means unbounded.
	MaxRows    int      `json:",omitempty"`
	StructName string   // Name of the Go struct this data annotation is associated with
	Table      string   // Target table the rows belong to
	Schema     string   // Database schema the table belongs to; empty targets the connection's default schema
	Keys       []string // Key column(s) forming each row's logical identity (parsed from the comma-separated "key" attribute)
	File       string   // Path to the YAML row-data file, verbatim, relative to SourceDir
	// SourceDir identifies the directory of the Go source file that carried the
	// annotation. ParseDir and ParseDirRaw store an absolute directory so each
	// entry retains its root after composite merging. ParseFS and ParseSource
	// retain a filesystem-relative directory because they have no host root.
	SourceDir string
	// Rows carries the declared rows once something has read File, and is the
	// only form that survives publication: File and SourceDir point into the
	// working copy of whoever wrote the annotation, and an artifact that
	// travels carries neither. [ptah.run/core/manageddata.LoadRowValues] fills it.
	//
	// A nil slice means the file has not been read, which is why publication
	// refuses it rather than publishing a table with no rows. An empty non-nil
	// slice means the file was read and declares none.
	Rows []ManagedRow
}

// SelfReferencingFK represents a field-level self-referencing foreign key that
// migration planners emit after creating its table.
//
// Self-referencing foreign keys occur when a table has a foreign key that references
// its own primary key, such as a "parent_id" field in a hierarchical structure.
// Ptah tracks these references separately because PostgreSQL-family and MySQL-
// family planners use a table-first, foreign-key-second creation strategy.
// SQL permits a self reference inside CREATE TABLE, and SQLite renderers use
// that inline form because SQLite cannot add a foreign key with ALTER TABLE.
// Table-level foreign keys remain in Database.Constraints so composite column
// lists are never collapsed into this single-field representation.
//
// Example:
//
//	//ptah:schema:table name="users"
//	type User struct {
//	    //ptah:schema:field name="id" type="SERIAL" primary="true"
//	    ID int64
//
//	    //ptah:schema:field name="parent_id" type="INTEGER" foreign="users(id)" foreign_key_name="fk_users_parent"
//	    ParentID *int64
//
//	    //ptah:schema:field name="name" type="VARCHAR(255)"
//	    Name string
//	}
//
// This would generate:
//
//	CREATE TABLE users (
//	    id SERIAL PRIMARY KEY,
//	    parent_id INTEGER,
//	    name VARCHAR(255)
//	);
//
//	ALTER TABLE users ADD CONSTRAINT fk_users_parent
//	    FOREIGN KEY (parent_id) REFERENCES users(id);
type SelfReferencingFK struct {
	FieldName      string // Name of the field (e.g., "parent_id")
	Foreign        string // Foreign key reference (e.g., "users(id)")
	ForeignKeyName string // Name of the foreign key constraint (e.g., "fk_users_parent")
	OnDelete       string // ON DELETE action (CASCADE, SET NULL, RESTRICT, NO ACTION)
	OnUpdate       string // ON UPDATE action (CASCADE, SET NULL, RESTRICT, NO ACTION)
	Deferrable     bool   // Whether the check can be deferred
	Initially      string // Default check timing when deferrable
	Match          string // MATCH type, empty for MATCH SIMPLE
	NotEnforced    bool   // Whether the server keeps the key without checking it
}

// SameConstraint reports whether k and other are one foreign key of one table:
// the same column under the same constraint name. Two keys of a column under
// different names are two constraints, and one key whose actions are spelled
// twice is still one.
func (k SelfReferencingFK) SameConstraint(other SelfReferencingFK) bool {
	return k.FieldName == other.FieldName && k.ForeignKeyName == other.ForeignKeyName
}
