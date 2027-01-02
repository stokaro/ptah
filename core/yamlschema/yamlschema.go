// Package yamlschema reads a desired schema written in Ptah's YAML format.
//
// # One of the authoring formats
//
// A desired schema reaches Ptah as a *schemamodel.Database, and YAML is one of the
// formats that produce it. Go annotations, YAML, HCL, SQL, and DBML each have a
// reader of their own, each returns the same model, and everything downstream —
// rendering, diffing, planning, linting, migration generation — sees only that
// model and cannot tell which reader filled it. A schema authored in YAML is
// therefore as complete an input as one authored in Go: it is a peer of the
// other four, not a convenience wrapper over one of them.
//
// This package is the YAML reader. Parse takes the document as bytes, ParseFile
// reads it from a path; both return the model:
//
//	db, err := yamlschema.ParseFile(context.Background(), runtime.YAML(), "schema.yaml")
//	if err != nil {
//		return err
//	}
//	statements, err := builtin.GetOrderedCreateStatements(db, "postgres")
//
// ptah/core/schemasource covers the other direction, running an external
// program that writes YAML, HCL, or SQL to its standard output. It parses that
// output through this package. Reach for it when the schema is produced by
// another tool; reach for this package when the YAML is already in hand.
//
// # What the document holds
//
// The top level is a set of object collections, each keyed by name: tables,
// indexes, constraints, enums, extensions, functions, rls_policies,
// rls_enabled_tables (also accepted as rls_enabled), roles, grants, revokes,
// default_privileges, views, matviews and triggers. A selected feature owner
// adds keys of its own, such as YDB's topics and secrets and ClickHouse's
// row_policies, and keys to a table or an index entry, such as a YDB table's
// changefeeds; a key no selected owner reads is unknown. A table carries
// its columns in declaration order, along with its primary key, checks, engine,
// comment, and per-platform overrides. A column carries the type, its
// nullability, key and uniqueness flags, defaults, generated and identity
// expressions, a foreign key with its referential actions, character set and
// collation, and its own per-platform overrides. Tables and columns can also
// declare shared and per-target API names; columns additionally carry API-only
// type and exposure metadata.
//
// A grant or revoke names its target with on_table, on_schema, on_sequence,
// on_database, on_function and on_procedure, whose value carries the
// argument types: purge(uuid), or, on YDB, on_topic, on_coordination_node,
// on_secret, on_external_data_source, on_external_table,
// on_async_replication, on_transfer or on_streaming_query, each spelled as
// on_table is, or on_resource_pool, which takes the pool's name alone. A revokes entry says the role must not hold the privileges,
// and a privilege both granted and revoked to one role on one object is
// refused. A grant beside a revoke of ALL on the same object is accepted and
// means the role keeps that grant and nothing else.
//
// A default_privileges key is a label rather than a default name, because a
// default privilege has no name. The role whose new objects it covers, the
// schema, the object type and the grantee identify it. An entry without a
// schema is the global default, ALTER DEFAULT PRIVILEGES without IN SCHEMA.
//
// # Strictness
//
// Parsing is strict in two ways that a permissive YAML reader is not. An
// unknown key is an error rather than a silent drop, so a misspelled attribute
// cannot pass as an intentional setting. A second YAML document in the same
// stream is refused rather than ignored, so a schema split across a `---`
// separator cannot half-apply.
//
// Errors are returned, never printed. A refused document is a
// [ptaherr.ParseError], which holds the file, line and column where the
// reader knows them.
package yamlschema

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"sort"
	"strings"

	"go.yaml.in/yaml/v3"

	"ptah.run/core/coverage"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/yamlext"
	"ptah.run/internal/dialectscope"
	"ptah.run/internal/docrefusal"
	"ptah.run/internal/grantsource"
	"ptah.run/internal/matviewrefresh"
	"ptah.run/internal/mysqlviewsecurity"
	"ptah.run/internal/objectowner"
	"ptah.run/internal/routineargs"
	"ptah.run/internal/routinesetting"
	"ptah.run/internal/tableref"
	"ptah.run/internal/temporalkeys"
	"ptah.run/internal/viewcheck"
	"ptah.run/internal/viewoptions"
	"ptah.run/internal/yamlvalue"
)

// ParseFile reads a YAML schema file and parses it with Parse, returning the
// same *schemamodel.Database that Go annotations, HCL, SQL, and DBML produce.
// A read failure is wrapped but keeps the underlying filesystem error, so
// errors.Is(err, fs.ErrNotExist) still answers for a missing file and
// errors.As reaches the *fs.PathError naming the path.
//
// owners selects the feature owners whose models the document can declare, as
// it does for Parse.
func ParseFile(ctx context.Context, owners yamlext.Set, path string) (*schemamodel.Database, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !owners.Selected() {
		return nil, fmt.Errorf("parse YAML schema: %w", yamlext.ErrUnselected)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read schema file: %w", err)
	}

	return parseDocument(ctx, owners, data, path)
}

// Parse parses a YAML schema document into the same *schemamodel.Database
// that Go annotations, HCL, SQL, and DBML produce.
//
// The input is exactly one YAML document. An unknown key is an error rather
// than a silent drop, and a second document after a `---` separator is
// refused. A document that decodes but declares an incomplete object — an
// index without fields, a top-level constraint without a table, a duplicate
// column — is refused as well. Every refusal names the document position or
// the object key it concerns, so the author can find it; none of the message
// text is contract. errors.As finds a [ptaherr.ParseError] in it, whose Line,
// Column and Offset are set where the position is known and zero where only the
// object key is. An unselected owner set and a canceled context are errors of
// the caller and hold none.
//
// The model does not depend on YAML map order: the same bytes always produce
// the same model, whatever order the decoder walked the maps in. Within a
// table, columns keep the order they were declared in, because column order
// is part of the schema the author wrote. Tables and functions come back
// ordered by their dependencies.
//
// owners selects the feature owners whose models the document can declare,
// usually the YAML set of the runtime the caller renders and compares with.
// The document claims knowledge of an owner's models only when the parse
// selects the owner; otherwise they stay unknown rather than absent. The zero
// set is refused with [yamlext.ErrUnselected]; [yamlext.None] selects no
// owner on purpose.
func Parse(ctx context.Context, owners yamlext.Set, data []byte) (*schemamodel.Database, error) {
	return parseDocument(ctx, owners, data, "")
}

func parseDocument(ctx context.Context, owners yamlext.Set, data []byte, filename string) (*schemamodel.Database, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !owners.Selected() {
		return nil, fmt.Errorf("parse YAML schema: %w", yamlext.ErrUnselected)
	}
	db, err := readDocument(ctx, owners, data, filename)
	if err != nil {
		return nil, refusedDocument(data, filename, err)
	}
	return db, nil
}

func readDocument(ctx context.Context, owners yamlext.Set, data []byte, filename string) (*schemamodel.Database, error) {
	var doc document
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(&doc); err != nil {
		return nil, undecodable("parse YAML schema", err)
	}
	var extraDoc document
	if err := decoder.Decode(&extraDoc); err == nil {
		return nil, fmt.Errorf("parse YAML schema: multiple YAML documents are not supported")
	} else if err != io.EOF {
		return nil, undecodable("parse YAML schema", err)
	}
	if err := checkOwnedKeys(owners, data, doc.Owned); err != nil {
		return nil, err
	}

	header, err := coverage.DecodeHeader(string(data), coverage.Vocabulary{}, nil)
	if err != nil {
		return nil, fmt.Errorf("parse YAML schema coverage header: %w", err)
	}

	db, err := doc.toDatabase(ctx, owners, data, filename)
	if err != nil {
		return nil, err
	}
	db.NotDescribed = db.NotDescribed.Merge(header)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return db, nil
}

type document struct {
	Tables            map[string]tableSpec      `yaml:"tables"`
	Indexes           map[string]indexSpec      `yaml:"indexes"`
	Constraints       map[string]constraintSpec `yaml:"constraints"`
	Enums             map[string]enumSpec       `yaml:"enums"`
	Functions         map[string]functionSpec   `yaml:"functions"`
	RLSPolicies       map[string]rlsPolicySpec  `yaml:"rls_policies"`
	RLSEnabledTables  map[string]rlsEnableSpec  `yaml:"rls_enabled_tables"`
	RLSEnabled        map[string]rlsEnableSpec  `yaml:"rls_enabled"`
	Roles             map[string]roleSpec       `yaml:"roles"`
	Grants            map[string]grantSpec      `yaml:"grants"`
	Revokes           map[string]revokeSpec     `yaml:"revokes"`
	Views             map[string]viewSpec       `yaml:"views"`
	MaterializedViews map[string]matViewSpec    `yaml:"matviews"`
	Triggers          map[string]triggerSpec    `yaml:"triggers"`

	// Owned holds the top-level keys the frontend does not read itself. A
	// selected owner's section is handed to the owner; any other key is
	// refused as unknown.
	Owned map[string]yaml.Node `yaml:",inline"`
}

type checkExpressions []string

// SQL commas belong to the expression. Only a sequence separates checks.
func (c *checkExpressions) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode {
		*c = []string{node.Value}
		return nil
	}
	var values stringList
	if err := node.Decode(&values); err != nil {
		return err
	}
	*c = checkExpressions(values)
	return nil
}

type tableSpec struct {
	Schema      stringScalar `yaml:"schema"`
	StructName  stringScalar `yaml:"struct_name"`
	Name        stringScalar `yaml:"name"`
	APIName     stringScalar `yaml:"api_name"`
	OpenAPIName stringScalar `yaml:"openapi_name"`
	GraphQLName stringScalar `yaml:"graphql_name"`
	ProtoName   stringScalar `yaml:"proto_name"`
	Engine      stringScalar `yaml:"engine"`
	Comment     stringScalar `yaml:"comment"`
	PrimaryKey  columnList   `yaml:"primary_key"`
	// PrimaryKeyWithoutOverlaps applies WITHOUT OVERLAPS to the last column of
	// primary_key, a range or multirange (PostgreSQL 18). It is read by
	// temporalFlag, which refuses a key written with no value.
	PrimaryKeyWithoutOverlaps yaml.Node                  `yaml:"primary_key_without_overlaps"`
	Checks                    checkExpressions           `yaml:"checks"`
	CustomSQL                 stringScalar               `yaml:"custom_sql"`
	Columns                   orderedMap[fieldSpec]      `yaml:"columns"`
	Fields                    orderedMap[fieldSpec]      `yaml:"fields"`
	Indexes                   orderedMap[indexSpec]      `yaml:"indexes"`
	Constraints               orderedMap[constraintSpec] `yaml:"constraints"`
	RLSEnabled                bool                       `yaml:"rls_enabled"`

	Platform  platformSpec `yaml:"platform"`
	Overrides platformSpec `yaml:"overrides"`

	// Owned holds the keys the frontend does not read itself: the ones a
	// selected owner adds to a table, such as a YDB table's changefeeds, and
	// anything else, which is refused as unknown.
	Owned map[string]yaml.Node `yaml:",inline"`
}

type fieldSpec struct {
	FieldName          stringScalar  `yaml:"field_name"`
	Name               stringScalar  `yaml:"name"`
	APIName            stringScalar  `yaml:"api_name"`
	OpenAPIName        stringScalar  `yaml:"openapi_name"`
	GraphQLName        stringScalar  `yaml:"graphql_name"`
	ProtoName          stringScalar  `yaml:"proto_name"`
	APIType            stringScalar  `yaml:"api_type"`
	APIExpose          stringScalar  `yaml:"api_expose"`
	Type               stringScalar  `yaml:"type"`
	Nullable           *bool         `yaml:"nullable"`
	NotNull            bool          `yaml:"not_null"`
	Primary            bool          `yaml:"primary"`
	AutoIncrement      bool          `yaml:"auto_increment"`
	AutoInc            bool          `yaml:"auto_inc"`
	IdentityGeneration stringScalar  `yaml:"identity_generation"`
	IdentityStart      stringScalar  `yaml:"identity_start"`
	IdentityIncrement  stringScalar  `yaml:"identity_increment"`
	IdentityOptions    stringScalar  `yaml:"identity_options"`
	Unique             bool          `yaml:"unique"`
	UniqueExpr         stringScalar  `yaml:"unique_expr"`
	Generated          stringScalar  `yaml:"generated"`
	GeneratedKind      stringScalar  `yaml:"generated_kind"`
	Stored             bool          `yaml:"stored"`
	Default            *stringScalar `yaml:"default"`
	DefaultExpr        stringScalar  `yaml:"default_expr"`
	Foreign            stringScalar  `yaml:"foreign"`
	ForeignKeyName     stringScalar  `yaml:"foreign_key_name"`
	OnDelete           stringScalar  `yaml:"on_delete"`
	OnUpdate           stringScalar  `yaml:"on_update"`
	Enum               enumValueList `yaml:"enum"`
	Check              stringScalar  `yaml:"check"`
	CheckName          stringScalar  `yaml:"check_name"`
	Collate            stringScalar  `yaml:"collate"`
	Comment            stringScalar  `yaml:"comment"`
	Platform           platformSpec  `yaml:"platform"`
	Overrides          platformSpec  `yaml:"overrides"`

	// Owned holds the keys the frontend does not read itself: the ones a
	// selected document owner adds to a column, and anything else, which is
	// refused as unknown.
	Owned map[string]yaml.Node `yaml:",inline"`
}

// An omitted index key must not trigger an owner's decoder. Keep explicit
// empty strings separate from omitted keys until buildIndex delivers them.
func indexScalar(s *stringScalar) string {
	if s == nil {
		return ""
	}
	return string(*s)
}

type indexSpec struct {
	Name      stringScalar  `yaml:"name"`
	Fields    columnList    `yaml:"fields"`
	Columns   columnList    `yaml:"columns"`
	Include   columnList    `yaml:"include"`
	Unique    bool          `yaml:"unique"`
	Comment   stringScalar  `yaml:"comment"`
	Type      *stringScalar `yaml:"type"`
	Condition stringScalar  `yaml:"condition"`
	Where     stringScalar  `yaml:"where"`
	Operator  *stringScalar `yaml:"ops"`
	TableName stringScalar  `yaml:"table"`
	Platform  platformSpec  `yaml:"platform"`

	// Owned holds the keys the frontend does not read itself: the ones a
	// selected owner adds to an index, such as a YDB index's partitioning,
	// and anything else, which is refused as unknown.
	Owned map[string]yaml.Node `yaml:",inline"`
}

type constraintSpec struct {
	Name            stringScalar `yaml:"name"`
	Type            stringScalar `yaml:"type"`
	Table           stringScalar `yaml:"table"`
	UsingMethod     stringScalar `yaml:"using"`
	CheckExpression stringScalar `yaml:"check"`
	Columns         columnList   `yaml:"columns"`
	ForeignTable    stringScalar `yaml:"foreign_table"`
	ForeignColumn   stringScalar `yaml:"foreign_column"`
	ForeignColumns  columnList   `yaml:"foreign_columns"`
	// WithoutOverlaps applies WITHOUT OVERLAPS to the last column of a PRIMARY
	// KEY or UNIQUE, and Period applies PERIOD to the last columns of a
	// FOREIGN KEY (PostgreSQL 18). Both are read by temporalFlag.
	WithoutOverlaps yaml.Node `yaml:"without_overlaps"`
	Period          yaml.Node `yaml:"period"`
	// Disabled declares a CHECK or FOREIGN KEY the server keeps and checks no
	// row against (SQL Server NOCHECK CONSTRAINT). temporalFlag reads it, for
	// the same reason: a key with no value would declare it enabled.
	Disabled yaml.Node    `yaml:"disabled"`
	OnDelete stringScalar `yaml:"on_delete"`
	OnUpdate stringScalar `yaml:"on_update"`
	Comment  stringScalar `yaml:"comment"`
}

type enumSpec struct {
	Values  enumValueList `yaml:"values"`
	Comment stringScalar  `yaml:"comment"`
}

func (s *enumSpec) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind == yaml.SequenceNode || value.Kind == yaml.ScalarNode {
		var values enumValueList
		if err := value.Decode(&values); err != nil {
			return err
		}
		s.Values = values
		return nil
	}

	type rawEnumSpec enumSpec
	var raw rawEnumSpec
	if err := decodeKnownFields(value, &raw); err != nil {
		return err
	}
	*s = enumSpec(raw)
	return nil
}

type functionSpec struct {
	StructName stringScalar         `yaml:"struct_name"`
	Name       stringScalar         `yaml:"name"`
	Parameters stringScalar         `yaml:"parameters"`
	Params     stringScalar         `yaml:"params"`
	Returns    stringScalar         `yaml:"returns"`
	Language   stringScalar         `yaml:"language"`
	Security   stringScalar         `yaml:"security"`
	Volatility stringScalar         `yaml:"volatility"`
	Owned      map[string]yaml.Node `yaml:",inline"`
	// Settings are the routine's own configuration settings, each `name=value`.
	Settings []stringScalar `yaml:"settings"`
	Body     stringScalar   `yaml:"body"`
	Comment  stringScalar   `yaml:"comment"`
}

type viewSpec struct {
	StructName stringScalar `yaml:"struct_name"`
	Name       stringScalar `yaml:"name"`
	Body       stringScalar `yaml:"body"`
	// WithCheck is the view's check option, read by [viewcheck.Parse]: true
	// or cascaded, local, or false.
	WithCheck stringScalar `yaml:"with_check"`
	Security  stringScalar `yaml:"security"`
	// Options are the view's PostgreSQL options, each `name=value`.
	Options []stringScalar `yaml:"options"`
	Comment stringScalar   `yaml:"comment"`
	// Owner is the role that owns the view; see [schemamodel.View.Owner]. It
	// is a yaml.Node so that `owner:` with no value is refused rather than
	// read as an unmanaged owner.
	Owner yaml.Node `yaml:"owner"`
}

type matViewSpec struct {
	StructName stringScalar `yaml:"struct_name"`
	Name       stringScalar `yaml:"name"`
	Body       stringScalar `yaml:"body"`
	// RefreshStrategy is retired and kept only so a document that declares it
	// is refused by name. Deleting the field would make the strict decoder
	// answer `field refresh_strategy not found`, which reads as a typo and says
	// nothing about why a correctly spelled key stopped working
	// (stokaro/ptah#1625). It is a yaml.Node so that `refresh_strategy:` with
	// no value, and an empty string, are refused as well as a real value.
	RefreshStrategy yaml.Node `yaml:"refresh_strategy"`
	// Options are the materialized view's PostgreSQL storage parameters, each
	// `name=value`.
	Options []stringScalar `yaml:"options"`
	Comment stringScalar   `yaml:"comment"`
	// Owner is the role that owns the materialized view, read as
	// [viewSpec.Owner] is.
	Owner yaml.Node            `yaml:"owner"`
	Owned map[string]yaml.Node `yaml:",inline"`
}

// objectOwner reads the owner key of the object what describes, empty when
// the document does not write it. A key with no role, a value that is not a
// string, and a role [objectowner.ValidateRole] refuses are refused.
func objectOwner(what string, node yaml.Node) (string, error) {
	if node.Kind == 0 {
		return "", nil
	}
	if node.Kind != yaml.ScalarNode || node.Tag == "!!null" {
		return "", yamlvalue.Refuse(&node, "%s: owner: %w: write the role's name as a string", what, objectowner.ErrInvalidOwner)
	}
	if err := objectowner.ValidateRole(node.Value); err != nil {
		return "", yamlvalue.Refuse(&node, "%s: owner: %w", what, err)
	}
	return node.Value, nil
}

type triggerSpec struct {
	StructName stringScalar `yaml:"struct_name"`
	Name       stringScalar `yaml:"name"`
	Table      stringScalar `yaml:"table"`
	Timing     stringScalar `yaml:"timing"`
	Event      stringScalar `yaml:"event"`
	ForEach    stringScalar `yaml:"for"`
	When       stringScalar `yaml:"when"`
	OldTable   stringScalar `yaml:"old_table"`
	NewTable   stringScalar `yaml:"new_table"`
	Body       stringScalar `yaml:"body"`
	Comment    stringScalar `yaml:"comment"`
}

type rlsPolicySpec struct {
	StructName          stringScalar `yaml:"struct_name"`
	Name                stringScalar `yaml:"name"`
	Table               stringScalar `yaml:"table"`
	PolicyFor           stringScalar `yaml:"for"`
	ToRoles             stringScalar `yaml:"to"`
	UsingExpression     stringScalar `yaml:"using"`
	WithCheckExpression stringScalar `yaml:"with_check"`
	// As is PERMISSIVE or RESTRICTIVE, as the annotation's `as` is.
	As      stringScalar `yaml:"as"`
	Comment stringScalar `yaml:"comment"`
	// Dialects scopes the policy, as it scopes a default privilege. A scope
	// naming ClickHouse is refused, and one naming only targets no selected
	// owner reads keeps it a shared declaration.
	Dialects yaml.Node `yaml:"dialects"`
}

type rlsEnableSpec struct {
	StructName stringScalar `yaml:"struct_name"`
	Table      stringScalar `yaml:"table"`
	Comment    stringScalar `yaml:"comment"`
	Dialects   yaml.Node    `yaml:"dialects"`
}

type roleSpec struct {
	StructName  stringScalar `yaml:"struct_name"`
	Name        stringScalar `yaml:"name"`
	Login       bool         `yaml:"login"`
	Password    stringScalar `yaml:"password"`
	Superuser   bool         `yaml:"superuser"`
	CreateDB    bool         `yaml:"create_db"`
	CreateRole  bool         `yaml:"create_role"`
	Inherit     *bool        `yaml:"inherit"`
	Replication bool         `yaml:"replication"`
	Comment     stringScalar `yaml:"comment"`
	// Group declares a YDB group, and MemberOf the groups the role is a
	// member of, each with optional membership options such as
	// readers(admin;inherit=false); see [schemamodel.Role] and
	// [schemamodel.ParseMemberOf].
	Group bool `yaml:"group"`
	// MemberOf is a pointer so that `member_of: []` and `member_of: ""`,
	// which state that the role belongs to no role, differ from an absent
	// key; see [schemamodel.Role.OwnsMemberships].
	MemberOf *stringList `yaml:"member_of"`

	// Owned holds the keys the frontend does not read itself: the ones a
	// selected owner adds to a role, such as PostgreSQL's settings, and
	// anything else, which is refused as unknown.
	Owned map[string]yaml.Node `yaml:",inline"`
}

type grantSpec struct {
	StructName stringScalar `yaml:"struct_name"`
	Role       stringScalar `yaml:"role"`
	Privilege  stringList   `yaml:"privilege"`
	Privileges stringList   `yaml:"privileges"`
	OnTable    stringScalar `yaml:"on_table"`
	OnSchema   stringScalar `yaml:"on_schema"`
	OnSequence stringScalar `yaml:"on_sequence"`
	// OnFunction and OnProcedure name a routine with its argument types,
	// `purge(uuid)`, as the Go annotations do: PostgreSQL overloads a name by
	// them.
	OnFunction    stringScalar `yaml:"on_function"`
	OnProcedure   stringScalar `yaml:"on_procedure"`
	OnDatabase    bool         `yaml:"on_database"`
	objectTargets `yaml:",inline"`
	WithOption    bool         `yaml:"with_option"`
	Comment       stringScalar `yaml:"comment"`
}

// objectTargets are the keys a grant and a revoke name a YDB scheme object
// by, one per kind [schemamodel.GrantObjectKinds] lists.
type objectTargets struct {
	OnTopic              stringScalar `yaml:"on_topic"`
	OnCoordinationNode   stringScalar `yaml:"on_coordination_node"`
	OnSecret             stringScalar `yaml:"on_secret"`
	OnExternalDataSource stringScalar `yaml:"on_external_data_source"`
	OnExternalTable      stringScalar `yaml:"on_external_table"`
	OnAsyncReplication   stringScalar `yaml:"on_async_replication"`
	OnTransfer           stringScalar `yaml:"on_transfer"`
	OnStreamingQuery     stringScalar `yaml:"on_streaming_query"`
	OnResourcePool       stringScalar `yaml:"on_resource_pool"`
}

// byAttribute is each target named, by the attribute that names it.
func (t objectTargets) byAttribute() map[string]string {
	return map[string]string{
		"on_topic":                string(t.OnTopic),
		"on_coordination_node":    string(t.OnCoordinationNode),
		"on_secret":               string(t.OnSecret),
		"on_external_data_source": string(t.OnExternalDataSource),
		"on_external_table":       string(t.OnExternalTable),
		"on_async_replication":    string(t.OnAsyncReplication),
		"on_transfer":             string(t.OnTransfer),
		"on_streaming_query":      string(t.OnStreamingQuery),
		"on_resource_pool":        string(t.OnResourcePool),
	}
}

// revokeSpec is one entry under `revokes`: privileges a role is declared not
// to hold on an object, the YAML spelling of a schema file's REVOKE. It names
// its target as a grant does and has no grant option.
type revokeSpec struct {
	StructName    stringScalar `yaml:"struct_name"`
	Role          stringScalar `yaml:"role"`
	Privilege     stringList   `yaml:"privilege"`
	Privileges    stringList   `yaml:"privileges"`
	OnTable       stringScalar `yaml:"on_table"`
	OnSchema      stringScalar `yaml:"on_schema"`
	OnSequence    stringScalar `yaml:"on_sequence"`
	OnFunction    stringScalar `yaml:"on_function"`
	OnProcedure   stringScalar `yaml:"on_procedure"`
	OnDatabase    bool         `yaml:"on_database"`
	objectTargets `yaml:",inline"`
	Comment       stringScalar `yaml:"comment"`
}

type platformSpec map[string]map[string]stringScalar

func (d document) toDatabase(ctx context.Context, owners yamlext.Set, data []byte, filename string) (*schemamodel.Database, error) {
	if err := checkSourceValues(data, sourcePlatforms{targets: owners.Platforms(), groups: owners.PlatformGroups()}); err != nil {
		return nil, err
	}
	db := &schemamodel.Database{
		Dependencies:               make(map[string][]string),
		FunctionDependencies:       make(map[string][]string),
		SelfReferencingForeignKeys: make(map[string][]schemamodel.SelfReferencingFK),
	}

	enums := d.addEnums(db)
	var indexEntries []string
	if err := d.addTables(db, owners, data, enums, &indexEntries); err != nil {
		return nil, err
	}
	if err := d.addIndexes(db, owners, &indexEntries); err != nil {
		return nil, err
	}
	if err := d.addConstraints(db); err != nil {
		return nil, err
	}
	if err := d.addFunctions(db, owners); err != nil {
		return nil, err
	}
	if err := d.addViews(db); err != nil {
		return nil, err
	}
	if err := d.addMaterializedViews(db, owners); err != nil {
		return nil, err
	}
	if err := checkIndexNames(db, indexEntries); err != nil {
		return nil, err
	}
	if err := d.addTriggers(db); err != nil {
		return nil, err
	}
	if err := d.addRLS(db, owners); err != nil {
		return nil, err
	}
	if err := d.addOwnerSections(db, owners, data); err != nil {
		return nil, err
	}
	if err := d.addOwnerDocuments(ctx, db, owners, data, filename); err != nil {
		return nil, err
	}
	// Once every owner has said which tables take their columns from another.
	nameKeyColumnsAsDeclared(db)
	// Once every owner has declared what it reads, each narrows the claim
	// by what the document declares of its models.
	ownerCoverage, err := owners.Cover(db.FeatureCoverage, db.FeatureObjects)
	if err != nil {
		return nil, err
	}
	db.FeatureCoverage = ownerCoverage
	if err := d.addRoles(db, owners); err != nil {
		return nil, err
	}
	if err := d.addGrants(db); err != nil {
		return nil, err
	}
	if err := d.addRevokes(db); err != nil {
		return nil, err
	}

	schemamodel.Finalize(db)
	// After Finalize, which merges the entries of one identity and resolves the
	// table a grant or revoke names: a document has no statement order, so a
	// privilege one entry grants and another revokes cannot be resolved.
	if err := schemamodel.ValidateRevokedGrants(db); err != nil {
		return nil, fmt.Errorf("parse YAML schema: %w", err)
	}
	return db, nil
}

func (d document) addEnums(db *schemamodel.Database) enumDeclarations {
	declared := make(enumDeclarations, len(d.Enums))
	for _, name := range sortedKeys(d.Enums) {
		values := []string(d.Enums[name].Values)
		declared[name] = enumDeclaration{values: values, entry: fmt.Sprintf("enum entry %q", name)}
		db.Enums = append(db.Enums, schemamodel.Enum{
			Name:    name,
			Values:  values,
			Comment: strings.TrimSpace(string(d.Enums[name].Comment)),
		})
	}
	return declared
}

func (d document) addTables(db *schemamodel.Database, owners yamlext.Set, data []byte, enums enumDeclarations, indexEntries *[]string) error {
	// The selected owners claim what a YAML document can declare of their
	// models, such as CockroachDB row-level TTL in a table's cockroachdb
	// platform group, so a table without one requests none.
	claims, err := owners.Coverage()
	if err != nil {
		return &docrefusal.CallerError{Err: err}
	}
	db.FeatureCoverage = claims

	tableNames := make(declarationNames[string], len(d.Tables))
	for _, tableKey := range sortedKeys(d.Tables) {
		table := d.Tables[tableKey]
		structName := valueOrDefault(table.StructName, tableKey)
		// The names of the objects a table holds keep their bytes.
		declaredTable := valueOrDefault(table.Name, tableKey)
		tableName, err := declaredName("table name", declaredTable)
		if err != nil {
			return fmt.Errorf("table %q: %w", tableKey, err)
		}
		if err := refuseDottedTableName(declaredTable); err != nil {
			return fmt.Errorf("table %q: %w", tableKey, err)
		}
		schema, err := schemaName(table.Schema)
		if err != nil {
			return fmt.Errorf("table %q: %w", tableKey, err)
		}

		scalars, sections, err := ownedKeys(owners, yamlext.EntryTable, fmt.Sprintf("table %q", tableKey), table.Owned)
		if err != nil {
			return err
		}
		facets, err := owners.DecodeEntryAttributes(yamlext.EntryTable, scalars)
		if err != nil {
			return fmt.Errorf("table %q: %w", tableKey, err)
		}
		declared := schemamodel.Table{
			StructName: structName,
			Name:       tableName,
			Schema:     schema,
			APIName:    string(table.APIName),
			APINames: schemamodel.TargetNames{
				OpenAPI:  string(table.OpenAPIName),
				GraphQL:  string(table.GraphQLName),
				Protobuf: string(table.ProtoName),
			},
			Engine:     string(table.Engine),
			Comment:    string(table.Comment),
			PrimaryKey: table.PrimaryKey.named(),

			Checks:    cleanStrings(stringList(table.Checks)),
			CustomSQL: string(table.CustomSQL),
			Overrides: mergePlatform(withoutGroups(table.Platform, owners.PlatformGroups()), table.Overrides),

			Facets: facets,
		}
		if err := temporalPrimaryKey(&declared, table.PrimaryKeyWithoutOverlaps); err != nil {
			return err
		}
		qualified := declared.QualifiedName()
		if err := tableNames.add(qualified, fmt.Sprintf("table %q", qualified), fmt.Sprintf("table entry %q", tableKey)); err != nil {
			return err
		}
		db.Tables = append(db.Tables, declared)
		owned := yamlext.Table{Key: tableKey, Schema: schema, Name: tableName, Struct: structName}
		if err := addTableSections(db, owners, data, owned, sections); err != nil {
			return err
		}

		if err := addFields(db, owners, structName, tableKey, table.Columns, table.Fields, enums); err != nil {
			return err
		}
		if err := addTableIndexes(db, owners, structName, tableKey, table.Indexes, indexEntries); err != nil {
			return err
		}
		if err := addTableConstraints(db, structName, tableName, table.Constraints); err != nil {
			return err
		}
	}

	return nil
}

// addFields adds the columns of a table entry. A column entry holds no key
// the frontend does not read but the ones a document owner reads, which
// addOwnerDocuments hands to it.
func addFields(db *schemamodel.Database, owners yamlext.Set, structName, tableKey string, columns, fields orderedMap[fieldSpec], enums enumDeclarations) error {
	names := make(declarationNames[string], len(columns)+len(fields))
	keys := make(map[string]bool, len(columns)+len(fields))
	for _, group := range []struct {
		name    string
		entries orderedMap[fieldSpec]
	}{{name: yamlext.EntryColumn, entries: columns}, {name: "fields", entries: fields}} {
		for _, column := range group.entries {
			if keys[column.Name] {
				return fmt.Errorf("duplicate column %q in columns and fields", column.Name)
			}
			keys[column.Name] = true
			if err := checkColumnKeys(owners, tableKey, column); err != nil {
				return err
			}
			field, err := buildField(structName, column.Name, column.Value)
			if err != nil {
				return err
			}
			entry := fmt.Sprintf("%s entry %q of table entry %q", group.name, column.Name, tableKey)
			if err := names.add(field.Name, fmt.Sprintf("column %q", field.Name), entry); err != nil {
				return err
			}
			if len(field.Enum) > 0 && (field.Type == "" || field.Type == "ENUM") {
				field.Type = "enum_" + strings.ToLower(structName) + "_" + strings.ToLower(field.FieldName)
				enum := schemamodel.Enum{Name: field.Type, Values: field.Enum}
				if err := enums.add(db, enum, entry); err != nil {
					return err
				}
			}
			db.Fields = append(db.Fields, field)
		}
	}

	return nil
}

// checkColumnKeys refuses a key of a column entry that neither the frontend
// nor a selected owner reads, naming the line of its value.
func checkColumnKeys(owners yamlext.Set, tableKey string, column yamlvalue.Entry[fieldSpec]) error {
	for _, key := range sortedKeys(column.Value.Owned) {
		if found, _ := owners.EntryKey(yamlext.EntryColumn, key); found {
			continue
		}
		node := column.Value.Owned[key]
		return refuseAt(&node, "unknown key %q of column %q of table %q", key, column.Name, tableKey)
	}
	return nil
}

func buildField(structName, key string, spec fieldSpec) (schemamodel.Field, error) {
	fieldName := valueOrDefault(spec.FieldName, key)
	columnName := valueOrDefault(spec.Name, key)

	nullable := true
	if spec.Nullable != nil {
		nullable = *spec.Nullable
	}
	if spec.NotNull {
		nullable = false
	}
	identityGeneration := normalizeIdentityGeneration(string(spec.IdentityGeneration))
	if spec.IdentityGeneration != "" && identityGeneration == "" {
		return schemamodel.Field{}, fmt.Errorf("column %q has unsupported identity_generation %q", key, spec.IdentityGeneration)
	}
	if identityGeneration == "" && hasIdentitySettings(spec) {
		identityGeneration = "BY_DEFAULT"
	}

	var defaultValue string
	if spec.Default != nil {
		defaultValue = string(*spec.Default)
	}

	return schemamodel.Field{
		StructName: structName,
		FieldName:  fieldName,
		Name:       columnName,
		APIName:    string(spec.APIName),
		APINames: schemamodel.TargetNames{
			OpenAPI:  string(spec.OpenAPIName),
			GraphQL:  string(spec.GraphQLName),
			Protobuf: string(spec.ProtoName),
		},
		APIType:             string(spec.APIType),
		APIExpose:           string(spec.APIExpose),
		Type:                string(spec.Type),
		Nullable:            nullable,
		Primary:             spec.Primary,
		AutoInc:             spec.AutoIncrement || spec.AutoInc || identityGeneration != "",
		IdentityGeneration:  identityGeneration,
		IdentityStart:       string(spec.IdentityStart),
		IdentityIncrement:   string(spec.IdentityIncrement),
		IdentityOptions:     string(spec.IdentityOptions),
		Unique:              spec.Unique,
		UniqueExpr:          string(spec.UniqueExpr),
		Default:             defaultValue,
		DefaultSet:          spec.Default != nil,
		DefaultExpr:         string(spec.DefaultExpr),
		Foreign:             string(spec.Foreign),
		ForeignKeyName:      string(spec.ForeignKeyName),
		OnDelete:            string(spec.OnDelete),
		OnUpdate:            string(spec.OnUpdate),
		Enum:                []string(spec.Enum),
		Check:               string(spec.Check),
		CheckName:           string(spec.CheckName),
		GeneratedExpression: string(spec.Generated),
		GeneratedKind:       yamlGeneratedColumnKind(spec),
		Collate:             string(spec.Collate),
		Comment:             string(spec.Comment),
		Overrides:           mergePlatform(spec.Platform, spec.Overrides),
	}, nil
}

func hasIdentitySettings(spec fieldSpec) bool {
	return spec.IdentityStart != "" || spec.IdentityIncrement != "" || spec.IdentityOptions != ""
}

// yamlGeneratedColumnKind is the generated kind a column declares:
// generated_kind, or STORED from stored. A generated_kind without generated is
// kept, and the render decides whether the target takes the kind without an
// expression, as ClickHouse takes EPHEMERAL; stored without generated is
// ignored.
func yamlGeneratedColumnKind(spec fieldSpec) string {
	if kind := strings.TrimSpace(string(spec.GeneratedKind)); kind != "" {
		return strings.ToUpper(kind)
	}
	if strings.TrimSpace(string(spec.Generated)) == "" {
		return ""
	}
	if spec.Stored {
		return "STORED"
	}
	return ""
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func normalizeIdentityGeneration(value string) string {
	switch strings.ToUpper(strings.ReplaceAll(value, " ", "_")) {
	case "ALWAYS":
		return "ALWAYS"
	case "BY_DEFAULT":
		return "BY_DEFAULT"
	default:
		return ""
	}
}

func addTableIndexes(db *schemamodel.Database, owners yamlext.Set, structName, tableKey string, indexes orderedMap[indexSpec], entries *[]string) error {
	for _, index := range indexes {
		if owned, err := ownedIndex(owners, index.Name, structName, index.Value); err != nil || owned {
			// An owner reads the entry; see entryCapture.ownedIndex.
			if err != nil {
				return err
			}
			continue
		}
		value, err := buildIndex(owners, index.Name, structName, index.Value)
		if err != nil {
			return err
		}
		db.Indexes = append(db.Indexes, value)
		*entries = append(*entries, fmt.Sprintf("index entry %q of table entry %q", index.Name, tableKey))
	}
	return nil
}

func (d document) addIndexes(db *schemamodel.Database, owners yamlext.Set, entries *[]string) error {
	for _, key := range sortedKeys(d.Indexes) {
		if owned, err := ownedIndex(owners, key, "", d.Indexes[key]); err != nil || owned {
			// An owner reads the entry; see entryCapture.ownedIndex.
			if err != nil {
				return err
			}
			continue
		}
		index, err := buildIndex(owners, key, "", d.Indexes[key])
		if err != nil {
			return err
		}
		db.Indexes = append(db.Indexes, index)
		*entries = append(*entries, fmt.Sprintf("index entry %q", key))
	}
	return nil
}

// ownedIndex reports whether an owner reads the index entry in place of the
// frontend (see yamlext.Extension.ReadsIndex), and refuses such an entry
// where the frontend would refuse the index, where it writes a key the owner
// would never receive, or a key no owner reads. Its owner's keys reach the
// owner with the entry.
func ownedIndex(owners yamlext.Set, key, structName string, spec indexSpec) (bool, error) {
	owner, owned, err := owners.IndexOwner(indexScalar(spec.Type))
	if err != nil {
		return false, fmt.Errorf("index %q: %w", key, err)
	}
	if !owned {
		return false, nil
	}
	if len(spec.Fields.named()) == 0 && len(spec.Columns.named()) == 0 {
		return true, fmt.Errorf("index %q requires fields", key)
	}
	if structName == "" && string(spec.TableName) == "" {
		return true, fmt.Errorf("top-level index %q requires table", key)
	}
	if len(spec.Include.named()) != len(spec.Include) {
		return true, fmt.Errorf("index %q names an empty include column", key)
	}
	var uncarried []string
	for _, written := range []struct {
		key string
		set bool
	}{{"condition", spec.Condition != ""}, {"where", spec.Where != ""}, {"platform", len(spec.Platform) != 0}} {
		if written.set {
			uncarried = append(uncarried, written.key)
		}
	}
	if len(uncarried) != 0 {
		return true, fmt.Errorf("index %q is a %q index, which %s reads in place of the frontend, and %s receives no %s of it", key, indexScalar(spec.Type), owner, owner,
			strings.Join(uncarried, ", "))
	}
	if _, _, err := ownedKeys(owners, yamlext.EntryIndex, fmt.Sprintf("index %q", key), spec.Owned); err != nil {
		return true, err
	}
	// A key another owner reads in process would never reach that owner:
	// the frontend builds no index for it to read the key from.
	for _, written := range sortedKeys(spec.Owned) {
		if !owners.DocumentKey(yamlext.EntryIndex, written) {
			return true, fmt.Errorf("index %q is a %q index, which %s reads in place of the frontend, and key %q is another owner's", key, indexScalar(spec.Type), owner, written)
		}
	}
	return true, nil
}

func buildIndex(owners yamlext.Set, key, structName string, spec indexSpec) (schemamodel.Index, error) {
	fields := spec.Fields.named()
	if len(fields) == 0 {
		fields = spec.Columns.named()
	}
	if len(fields) == 0 {
		return schemamodel.Index{}, fmt.Errorf("index %q requires fields", key)
	}
	if structName == "" && string(spec.TableName) == "" {
		return schemamodel.Index{}, fmt.Errorf("top-level index %q requires table", key)
	}
	var include []string
	if len(spec.Include) > 0 {
		include = spec.Include.named()
		if len(include) != len(spec.Include) {
			return schemamodel.Index{}, fmt.Errorf("index %q names an empty include column", key)
		}
	}
	// The keys owners add to an index, such as YDB's partitioning and
	// full-text options, are read by their owners into settings and options
	// of the index; an owner reads the index's type and operator class too.
	scalars, _, err := ownedKeys(owners, yamlext.EntryIndex, fmt.Sprintf("index %q", key), spec.Owned)
	if err != nil {
		return schemamodel.Index{}, err
	}
	if spec.Type != nil {
		scalars["type"] = string(*spec.Type)
	}
	if spec.Operator != nil {
		scalars["ops"] = string(*spec.Operator)
	}
	facets, err := owners.DecodeEntryAttributes(yamlext.EntryIndex, scalars)
	if err != nil {
		return schemamodel.Index{}, fmt.Errorf("index %q: %w", key, err)
	}
	options, err := owners.DecodeEntryParameters(yamlext.EntryIndex, scalars)
	if err != nil {
		return schemamodel.Index{}, fmt.Errorf("index %q: %w", key, err)
	}

	return schemamodel.Index{
		Facets:         facets,
		StructName:     structName,
		Name:           valueOrDefault(spec.Name, key),
		Fields:         fields,
		IncludeColumns: include,
		Unique:         spec.Unique,
		Comment:        string(spec.Comment),
		Type:           indexScalar(spec.Type),
		Condition:      firstNonEmpty(string(spec.Where), string(spec.Condition)),
		Operator:       indexScalar(spec.Operator),
		TableName:      string(spec.TableName),
		Overrides:      mergePlatform(spec.Platform, nil),
		StorageParams:  options,
		Unstated:       schemamodel.UnstatedIndexClauses(),
	}, nil
}

func addTableConstraints(db *schemamodel.Database, structName, tableName string, constraints orderedMap[constraintSpec]) error {
	for _, constraint := range constraints {
		value, err := buildConstraint(constraint.Name, structName, tableName, constraint.Value)
		if err != nil {
			return err
		}
		db.Constraints = append(db.Constraints, value)
	}
	return nil
}

func (d document) addConstraints(db *schemamodel.Database) error {
	for _, key := range sortedKeys(d.Constraints) {
		constraint, err := buildConstraint(key, "", "", d.Constraints[key])
		if err != nil {
			return err
		}
		db.Constraints = append(db.Constraints, constraint)
	}
	return nil
}

func buildConstraint(key, structName, tableName string, spec constraintSpec) (schemamodel.Constraint, error) {
	constraintTable := string(spec.Table)
	if constraintTable == "" && structName == "" {
		constraintTable = tableName
	}
	constraintType := strings.ToUpper(string(spec.Type))
	columns := spec.Columns.named()
	if err := validateConstraint(key, structName, constraintTable, constraintType, columns, spec); err != nil {
		return schemamodel.Constraint{}, err
	}

	constraint := schemamodel.Constraint{
		StructName:      structName,
		Name:            valueOrDefault(spec.Name, key),
		Type:            constraintType,
		Table:           constraintTable,
		UsingMethod:     string(spec.UsingMethod),
		CheckExpression: string(spec.CheckExpression),
		Columns:         columns,
		ForeignTable:    string(spec.ForeignTable),
		ForeignColumn:   string(spec.ForeignColumn),
		ForeignColumns:  spec.ForeignColumns.named(),
		OnDelete:        string(spec.OnDelete),
		OnUpdate:        string(spec.OnUpdate),
		Comment:         string(spec.Comment),
	}
	owner := fmt.Sprintf("constraint %q", key)
	var err error
	if constraint.WithoutOverlaps, err = temporalFlag(spec.WithoutOverlaps, owner, "without_overlaps"); err != nil {
		return schemamodel.Constraint{}, err
	}
	if constraint.Period, err = temporalFlag(spec.Period, owner, "period"); err != nil {
		return schemamodel.Constraint{}, err
	}
	if constraint.Disabled, err = temporalFlag(spec.Disabled, owner, "disabled"); err != nil {
		return schemamodel.Constraint{}, err
	}
	if err := temporalkeys.CheckConstraint(constraint); err != nil {
		return schemamodel.Constraint{}, err
	}
	return constraint, nil
}

// temporalPrimaryKey reads a table's primary_key_without_overlaps onto
// declared and checks the key it qualifies.
func temporalPrimaryKey(declared *schemamodel.Table, node yaml.Node) error {
	var err error
	if declared.PrimaryKeyWithoutOverlaps, err = temporalFlag(
		node, fmt.Sprintf("table %q", declared.Name), "primary_key_without_overlaps",
	); err != nil {
		return err
	}
	return temporalkeys.CheckPrimaryKey(*declared)
}

// temporalFlag reads a temporal key attribute. An absent key is false, and a
// value is read as every YAML boolean of a schema is. A key written with no
// value is refused: YAML reads it as null, which a boolean takes as false, and
// read as false it would declare a plain key, which accepts the overlapping
// rows its author meant to forbid. The node is kept for that reason, since a
// null never reaches a boolean's decoder.
func temporalFlag(node yaml.Node, owner, name string) (bool, error) {
	if node.Kind == 0 {
		return false, nil
	}
	// An alias reads as the node its anchor names, so `period: *n` over
	// `&n null` has no value either.
	for node.Kind == yaml.AliasNode && node.Alias != nil {
		node = *node.Alias
	}
	if node.Kind == yaml.ScalarNode && node.ShortTag() == "!!null" {
		return false, yamlvalue.Refuse(&node, "%s has %s with no value; write true or false", owner, name)
	}
	var value bool
	if err := node.Decode(&value); err != nil {
		return false, undecodable(owner+": "+name, err)
	}
	return value, nil
}

func validateConstraint(key, structName, tableName, constraintType string, columns []string, spec constraintSpec) error {
	if structName == "" && tableName == "" {
		return fmt.Errorf("top-level constraint %q requires table", key)
	}

	switch constraintType {
	case "PRIMARY KEY", "UNIQUE":
		if len(columns) == 0 {
			return fmt.Errorf("constraint %q requires columns", key)
		}
	case "FOREIGN KEY":
		if len(columns) == 0 {
			return fmt.Errorf("constraint %q requires columns", key)
		}
		return validateForeignKeyColumns(key, columns, spec)
	case "CHECK":
		if spec.CheckExpression == "" {
			return fmt.Errorf("constraint %q requires check", key)
		}
	case schemaext.AssumptionConstraint:
		return validateAssumption(key, columns, spec)
	case "":
		return fmt.Errorf("constraint %q requires type", key)
	default:
		return fmt.Errorf("constraint %q has unsupported type %q", key, constraintType)
	}
	return nil
}

// validateAssumption refuses a ClickHouse ASSUME constraint without a check,
// and one that states a key the constraint does not have.
func validateAssumption(key string, columns []string, spec constraintSpec) error {
	assumption := schemaext.TableAssumption{Name: valueOrDefault(spec.Name, key), Expression: string(spec.CheckExpression)}
	if err := assumption.Validate(); err != nil {
		return fmt.Errorf("constraint %q: %w", key, err)
	}
	if len(columns) > 0 || spec.Comment != "" || spec.UsingMethod != "" || spec.ForeignTable != "" {
		return fmt.Errorf("constraint %q of type ASSUME takes a name, a table and a check alone", key)
	}
	return nil
}

// validateForeignKeyColumns refuses a foreign key whose referenced columns are
// missing, written twice, or not paired one to one with columns. Given both
// foreign_column and foreign_columns, one would be dropped without a word, and
// a list of another length names a key the server refuses.
func validateForeignKeyColumns(key string, columns []string, spec constraintSpec) error {
	foreignColumns := spec.ForeignColumns.named()
	switch {
	case spec.ForeignTable == "" || (spec.ForeignColumn == "" && len(foreignColumns) == 0):
		return fmt.Errorf("constraint %q requires foreign_table and foreign_column or foreign_columns", key)
	case spec.ForeignColumn != "" && len(foreignColumns) > 0:
		return fmt.Errorf("constraint %q sets both foreign_column and foreign_columns; write one", key)
	case len(foreignColumns) > 0 && len(foreignColumns) != len(columns):
		return fmt.Errorf("constraint %q has %d columns and %d foreign_columns; each column needs one referenced column",
			key, len(columns), len(foreignColumns))
	case spec.ForeignColumn != "" && len(columns) != 1:
		return fmt.Errorf("constraint %q has %d columns and one foreign_column; each column needs one referenced column",
			key, len(columns))
	default:
		return nil
	}
}

func (d document) addFunctions(db *schemamodel.Database, owners yamlext.Set) error {
	type routineIdentity struct {
		name, inputTypes string
		procedure        bool
	}
	declared := make(declarationNames[routineIdentity], len(d.Functions))
	for _, key := range sortedKeys(d.Functions) {
		spec := d.Functions[key]
		parameters := string(spec.Parameters)
		if parameters == "" {
			parameters = string(spec.Params)
		}
		attributes, _, err := ownedKeys(owners, yamlext.EntryFunction, fmt.Sprintf("function %q", key), spec.Owned)
		if err != nil {
			return err
		}
		facets, err := owners.DecodeEntryAttributes(yamlext.EntryFunction, attributes)
		if err != nil {
			return fmt.Errorf("function %q: %w", key, err)
		}
		settings := make([]string, 0, len(spec.Settings))
		for _, setting := range spec.Settings {
			settings = append(settings, string(setting))
		}

		fn := schemamodel.Function{
			StructName: string(spec.StructName),
			Name:       valueOrDefault(spec.Name, key),
			Parameters: parameters,
			Returns:    string(spec.Returns),
			Language:   string(spec.Language),
			Security:   string(spec.Security),
			Volatility: string(spec.Volatility),
			// The settings key was accepted and never read, so a YAML
			// document's search_path reached nothing (stokaro/ptah#3630).
			Settings: routinesetting.NormalizeAll(settings),
			Facets:   facets,
			Body:     string(spec.Body),
			Comment:  string(spec.Comment),
		}
		fn.Canonicalize()
		identity := routineIdentity{name: fn.Name, inputTypes: routineargs.InputTypes(fn.Parameters), procedure: fn.IsProcedure()}
		signature := identity.name + "(" + identity.inputTypes + ")"
		kind := "function"
		if identity.procedure {
			kind = "procedure"
		}
		if err := declared.add(identity, fmt.Sprintf("%s %q", kind, signature), fmt.Sprintf("function entry %q", key)); err != nil {
			return err
		}
		db.Functions = append(db.Functions, fn)
	}
	return nil
}

// scalarStrings is values as strings, nil for none.
func scalarStrings(values []stringScalar) []string {
	var out []string
	for _, value := range values {
		out = append(out, string(value))
	}
	return out
}

func (d document) addViews(db *schemamodel.Database) error {
	declared := make(declarationNames[string], len(d.Views))
	for _, key := range sortedKeys(d.Views) {
		spec := d.Views[key]
		if string(spec.Body) == "" {
			return fmt.Errorf("view %q requires body", key)
		}
		options, err := viewoptions.Normalize(scalarStrings(spec.Options))
		if err != nil {
			return fmt.Errorf("view %q: %w", key, err)
		}
		withCheck, localCheck, err := viewcheck.Parse(string(spec.WithCheck))
		if err != nil {
			return fmt.Errorf("view %q: with_check: %w", key, err)
		}
		security, err := mysqlviewsecurity.Parse(string(spec.Security))
		if err != nil {
			return fmt.Errorf("view %q: security: %w", key, err)
		}
		owner, err := objectOwner(fmt.Sprintf("view %q", key), spec.Owner)
		if err != nil {
			return err
		}
		name := valueOrDefault(spec.Name, key)
		if err := declared.add(name, fmt.Sprintf("view %q", name), fmt.Sprintf("view entry %q", key)); err != nil {
			return err
		}
		db.Views = append(db.Views, schemamodel.View{
			StructName: string(spec.StructName),
			Name:       name,
			Body:       string(spec.Body),
			WithCheck:  withCheck,
			LocalCheck: localCheck,
			Security:   security,
			Comment:    string(spec.Comment),
			Options:    options,
			Owner:      owner,
		})
	}
	return nil
}

// addMaterializedViews reads each view and its owner attributes in key order.
func (d document) addMaterializedViews(db *schemamodel.Database, owners yamlext.Set) error {
	declared := make(declarationNames[string], len(d.MaterializedViews))
	for _, key := range sortedKeys(d.MaterializedViews) {
		spec := d.MaterializedViews[key]
		if string(spec.Body) == "" {
			return fmt.Errorf("materialized view %q requires body", key)
		}
		if spec.RefreshStrategy.Kind != 0 {
			return matviewrefresh.Refuse(valueOrDefault(spec.Name, key))
		}
		attributes, _, err := ownedKeys(owners, yamlext.EntryMaterializedView, fmt.Sprintf("materialized view %q", key), spec.Owned)
		if err != nil {
			return err
		}
		facets, err := owners.DecodeEntryAttributes(yamlext.EntryMaterializedView, attributes)
		if err != nil {
			return fmt.Errorf("materialized view %q: %w", key, err)
		}
		options, err := viewoptions.Normalize(scalarStrings(spec.Options))
		if err != nil {
			return fmt.Errorf("materialized view %q: %w", key, err)
		}
		owner, err := objectOwner(fmt.Sprintf("materialized view %q", key), spec.Owner)
		if err != nil {
			return err
		}
		name := valueOrDefault(spec.Name, key)
		if err := declared.add(name, fmt.Sprintf("materialized view %q", name), fmt.Sprintf("materialized view entry %q", key)); err != nil {
			return err
		}
		db.MaterializedViews = append(db.MaterializedViews, schemamodel.MaterializedView{
			Facets:     facets,
			StructName: string(spec.StructName),
			Name:       name,
			Body:       string(spec.Body),
			Comment:    string(spec.Comment),
			Options:    options,
			Owner:      owner,
		})
	}
	return nil
}

func (d document) addTriggers(db *schemamodel.Database) error {
	for _, key := range sortedKeys(d.Triggers) {
		spec := d.Triggers[key]
		if string(spec.Table) == "" {
			return fmt.Errorf("trigger %q requires table", key)
		}
		if string(spec.Timing) == "" {
			return fmt.Errorf("trigger %q requires timing", key)
		}
		if string(spec.Event) == "" {
			return fmt.Errorf("trigger %q requires event", key)
		}
		if string(spec.Body) == "" {
			return fmt.Errorf("trigger %q requires body", key)
		}
		trigger := schemamodel.Trigger{
			StructName: string(spec.StructName),
			Name:       valueOrDefault(spec.Name, key),
			Table:      string(spec.Table),
			Timing:     string(spec.Timing),
			Event:      string(spec.Event),
			ForEach:    string(spec.ForEach),
			When:       string(spec.When),
			OldTable:   string(spec.OldTable),
			NewTable:   string(spec.NewTable),
			Body:       string(spec.Body),
			Comment:    string(spec.Comment),
		}
		trigger.Canonicalize()
		db.Triggers = append(db.Triggers, trigger)
	}
	return nil
}

// addRLS hands the document's row-level security to its owners. An entry a
// selected owner reads by its target scope goes to that owner: without
// `dialects`, or scoped to the PostgreSQL family, it is the row-security
// owner's, a policy becoming an object and an enablement the switches facet
// of its table, which the document must declare. An entry scoped to
// ClickHouse is refused: a ClickHouse row policy is its owner's, declared
// under the owner's row_policies key, and ClickHouse has no switch. An entry
// scoped to other targets stays shared. [yamlext.Set.TargetOwner] is the one
// place that routes an entry by its scope.
func (d document) addRLS(db *schemamodel.Database, owners yamlext.Set) error {
	var entries []yamlext.Entry
	for _, key := range sortedKeys(d.Tables) {
		if d.Tables[key].RLSEnabled {
			entries = append(entries, yamlext.Entry{Key: rlsEnabledTablesKey, Origin: fmt.Sprintf("tables.%s.rls_enabled", key),
				Attributes: map[string]string{"struct_name": valueOrDefault(d.Tables[key].StructName, key)}})
		}
	}
	for _, group := range []struct {
		name  string
		specs map[string]rlsEnableSpec
	}{{"rls_enabled_tables", d.RLSEnabledTables}, {"rls_enabled", d.RLSEnabled}} {
		for _, key := range sortedKeys(group.specs) {
			spec := group.specs[key]
			origin := fmt.Sprintf("%s.%s", group.name, key)
			attributes := presentAttributes(map[string]string{"struct_name": string(spec.StructName),
				"table": valueOrDefault(spec.Table, key), "comment": string(spec.Comment)})
			entry, owned, err := routeRowSecurity(owners, rlsEnabledTablesKey, origin, spec.Dialects, attributes)
			if err != nil {
				return err
			}
			if owned {
				entries = append(entries, entry)
				continue
			}
			if scopesClickHouse(entry.Targets) {
				return fmt.Errorf("%s: %w: ClickHouse has no row-level security switch: a row policy filters rows once it exists; "+
					"leave clickhouse out of the enablement's dialects", origin, ptaherr.ErrInvalidAttributeValue)
			}
			db.RLSEnabledTables = append(db.RLSEnabledTables, schemamodel.RLSEnabledTable{StructName: string(spec.StructName),
				Table: valueOrDefault(spec.Table, key), Comment: string(spec.Comment), Dialects: entry.Targets})
		}
	}
	for _, key := range sortedKeys(d.RLSPolicies) {
		spec := d.RLSPolicies[key]
		origin := "rls_policies." + key
		restrictive, err := policyRestrictive(origin, string(spec.As))
		if err != nil {
			return err
		}
		attributes := presentAttributes(map[string]string{"struct_name": string(spec.StructName), "name": valueOrDefault(spec.Name, key),
			"table": string(spec.Table), "for": string(spec.PolicyFor), "to": string(spec.ToRoles), "as": string(spec.As),
			"using": string(spec.UsingExpression), "with_check": string(spec.WithCheckExpression), "comment": string(spec.Comment)})
		entry, owned, err := routeRowSecurity(owners, rlsPoliciesKey, origin, spec.Dialects, attributes)
		if err != nil {
			return err
		}
		if owned {
			entries = append(entries, entry)
			continue
		}
		if scopesClickHouse(entry.Targets) {
			return fmt.Errorf("%s: %w: a ClickHouse row policy is not a row-level security policy; declare it under "+
				"row_policies instead", origin, ptaherr.ErrInvalidAttributeValue)
		}
		db.RLSPolicies = append(db.RLSPolicies, schemamodel.RLSPolicy{
			StructName: string(spec.StructName), Name: valueOrDefault(spec.Name, key), Table: string(spec.Table),
			PolicyFor: string(spec.PolicyFor), ToRoles: string(spec.ToRoles), UsingExpression: string(spec.UsingExpression),
			WithCheckExpression: string(spec.WithCheckExpression), Comment: string(spec.Comment), Restrictive: restrictive,
			Dialects: entry.Targets,
		})
	}
	contributions, err := owners.ReadEntries(entries, d.documentTables(db))
	if err != nil {
		return err
	}
	for _, contribution := range contributions {
		if err := contribute(db, "row-level security", contribution); err != nil {
			return err
		}
	}
	return nil
}

// policyRestrictive reads a policy's `as`, which decides how the policy
// combines with the table's others. An unrecognized value is refused rather
// than read as the default: PERMISSIVE is the weaker of the two, so folding a
// misspelled RESTRICTIVE into it would grant the access the policy was
// written to withhold, as the annotation refuses it (stokaro/ptah#3121).
func policyRestrictive(origin, written string) (bool, error) {
	switch strings.ToUpper(strings.TrimSpace(written)) {
	case "", "PERMISSIVE":
		return false, nil
	case "RESTRICTIVE":
		return true, nil
	default:
		return false, fmt.Errorf("%s: %w: as must be PERMISSIVE or RESTRICTIVE, got %q", origin, ptaherr.ErrInvalidAttributeValue, written)
	}
}

// The frontend keys whose row-level security entries an owner may read by
// their target scope. rls_enabled and a table's rls_enabled route as
// rls_enabled_tables.
const (
	rlsPoliciesKey      = "rls_policies"
	rlsEnabledTablesKey = "rls_enabled_tables"
)

// routeRowSecurity reads a row-level security entry's `dialects` and asks
// the owners whether one reads the entry. It returns the entry as an owner
// reads it, with the scope it was written with either way.
func routeRowSecurity(owners yamlext.Set, key, origin string, dialects yaml.Node, attributes map[string]string) (yamlext.Entry, bool, error) {
	scope, err := rowSecurityScope(origin, dialects)
	if err != nil {
		return yamlext.Entry{}, false, err
	}
	entry := yamlext.Entry{Key: key, Origin: origin, Attributes: attributes, Targets: scope}
	_, owned, err := owners.TargetOwner(key, scope)
	if err != nil {
		return yamlext.Entry{}, false, fmt.Errorf("%s: %w", origin, err)
	}
	return entry, owned, nil
}

// presentAttributes drops the attributes an entry leaves empty, so an owner
// reads a field the entry leaves out as absent, as it does from a Go
// annotation.
func presentAttributes(attributes map[string]string) map[string]string {
	for name, value := range attributes {
		if value == "" {
			delete(attributes, name)
		}
	}
	return attributes
}

// scopesClickHouse reports whether a row-level security entry's scope names a
// target whose row policy is its owner's and not row-level security, as its
// descriptor says (descriptor.Conversion.RowPolicyOwned): ClickHouse.
func scopesClickHouse(scope []string) bool {
	return slices.ContainsFunc(scope, func(target string) bool {
		described, _ := platform.Lookup(target)
		return described.Conversion.RowPolicyOwned
	})
}

// rowSecurityScope reads a row-level security entry's `dialects`. An entry
// without the key names no target.
func rowSecurityScope(origin string, node yaml.Node) ([]string, error) {
	if node.Kind == 0 {
		return nil, nil
	}
	var written stringList
	if err := node.Decode(&written); err != nil {
		return nil, undecodable(origin+" has an invalid dialects value", err)
	}
	scope, err := dialectscope.Parse(strings.Join(cleanStrings(written), ","))
	if err != nil {
		return nil, yamlvalue.Refuse(&node, "%s dialects: %w", origin, err)
	}
	return scope, nil
}

// addRoles reads the role entries. Two entries may name one role, and they
// are one declaration when they agree; entries that disagree are refused
// naming both keys, because [schemamodel.Finalize] would keep the first and
// drop the other's attributes.
func (d document) addRoles(db *schemamodel.Database, owners yamlext.Set) error {
	declaredBy := make(map[string]string, len(d.Roles))
	for _, key := range sortedKeys(d.Roles) {
		spec := d.Roles[key]
		attributes, _, err := ownedKeys(owners, yamlext.EntryRole, fmt.Sprintf("role %q", key), spec.Owned)
		if err != nil {
			return err
		}
		facets, err := owners.DecodeEntryAttributes(yamlext.EntryRole, attributes)
		if err != nil {
			return fmt.Errorf("role %q: %w", key, err)
		}
		inherit := true
		if spec.Inherit != nil {
			inherit = *spec.Inherit
		}
		// Nil for none, as the annotation parser leaves it.
		var written stringList
		if spec.MemberOf != nil {
			written = *spec.MemberOf
		}
		memberOf, memberOptions, err := schemamodel.ParseMemberOf(cleanStrings(written))
		if err != nil {
			return fmt.Errorf("role %q: %w", key, err)
		}
		db.Roles = append(db.Roles, schemamodel.Role{
			StructName:     string(spec.StructName),
			Name:           valueOrDefault(spec.Name, key),
			Login:          spec.Login,
			Password:       string(spec.Password),
			Superuser:      spec.Superuser,
			CreateDB:       spec.CreateDB,
			CreateRole:     spec.CreateRole,
			Inherit:        inherit,
			Replication:    spec.Replication,
			Comment:        string(spec.Comment),
			Group:          spec.Group,
			MemberOf:       memberOf,
			MemberOfStated: spec.MemberOf != nil && len(memberOf) == 0,
			MemberOptions:  memberOptions,
			Facets:         facets,
		})
		name := db.Roles[len(db.Roles)-1].Name
		if first, repeated := declaredBy[name]; repeated {
			if err := schemamodel.ValidateRoles(db); err != nil {
				return fmt.Errorf("roles %q and %q: %w", first, key, err)
			}
			continue
		}
		declaredBy[name] = key
	}
	return nil
}

func (d document) addGrants(db *schemamodel.Database) error {
	for _, key := range sortedKeys(d.Grants) {
		spec := d.Grants[key]
		grant, err := buildGrant("grant", key, revokeSpec{
			StructName: spec.StructName, Role: spec.Role, Privilege: spec.Privilege, Privileges: spec.Privileges,
			OnTable: spec.OnTable, OnSchema: spec.OnSchema, OnSequence: spec.OnSequence,
			OnFunction: spec.OnFunction, OnProcedure: spec.OnProcedure, OnDatabase: spec.OnDatabase,
			objectTargets: spec.objectTargets, Comment: spec.Comment,
		})
		if err != nil {
			return err
		}
		grant.WithOption = spec.WithOption
		db.Grants = append(db.Grants, grant)
	}
	return nil
}

// addRevokes reads the `revokes` entries into the model's revoked grants.
func (d document) addRevokes(db *schemamodel.Database) error {
	for _, key := range sortedKeys(d.Revokes) {
		revoked, err := buildGrant("revoke", key, d.Revokes[key])
		if err != nil {
			return err
		}
		if revoked.Role == "" || len(revoked.Privileges) == 0 {
			return fmt.Errorf("revoke %q requires role and privileges", key)
		}
		db.RevokedGrants = append(db.RevokedGrants, revoked)
	}
	return nil
}

// buildGrant reads the part a grant and a revoke share: the role, the
// privileges and the target.
func buildGrant(kind, key string, spec revokeSpec) (schemamodel.Grant, error) {
	targets := spec.byAttribute()
	targets["on_table"], targets["on_schema"], targets["on_sequence"] = string(spec.OnTable), string(spec.OnSchema), string(spec.OnSequence)
	targets["on_function"], targets["on_procedure"] = string(spec.OnFunction), string(spec.OnProcedure)
	first, second := grantsource.ConflictingTargets(func(attribute string) bool {
		return attribute == "on_database" && spec.OnDatabase || strings.TrimSpace(targets[attribute]) != ""
	})
	if second != "" {
		return schemamodel.Grant{}, fmt.Errorf("%s %q names a target with both %s and %s; a %s names one object",
			kind, key, first, second, kind)
	}
	privileges := cleanStrings(spec.Privilege)
	if len(privileges) == 0 {
		privileges = cleanStrings(spec.Privileges)
	}
	onSchema, err := schemaName(spec.OnSchema)
	if err != nil {
		return schemamodel.Grant{}, fmt.Errorf("%s %q on_schema: %w", kind, key, err)
	}
	grant := schemamodel.Grant{
		StructName: string(spec.StructName),
		Role:       string(spec.Role),
		Privileges: privileges,
		OnTable:    string(spec.OnTable),
		OnSchema:   onSchema,
		OnSequence: string(spec.OnSequence),
		OnDatabase: spec.OnDatabase,
		Comment:    string(spec.Comment),
	}
	for _, routine := range []struct {
		attribute, kind, value string
	}{
		{"on_function", "FUNCTION", string(spec.OnFunction)},
		{"on_procedure", "PROCEDURE", string(spec.OnProcedure)},
	} {
		if strings.TrimSpace(routine.value) == "" {
			continue
		}
		name, arguments, ok := routineargs.SplitTarget(routine.value)
		if !ok {
			return schemamodel.Grant{}, fmt.Errorf(
				"%s %q %s %q needs the argument types in parentheses, as in purge(uuid): "+
					"PostgreSQL tells overloaded routines apart by them", kind, key, routine.attribute, routine.value)
		}
		grant.OnRoutine, grant.RoutineArguments, grant.RoutineKind = name, arguments, routine.kind
	}
	for _, object := range schemamodel.GrantObjectKinds() {
		if value := strings.TrimSpace(targets[object.Attribute]); value != "" {
			grant.OnObject, grant.ObjectKind = value, object.Kind
			break
		}
	}
	grant.Canonicalize()
	return grant, nil
}

func sortedKeys[V any](values map[string]V) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func valueOrDefault(value stringScalar, fallback string) string {
	if string(value) != "" {
		return string(value)
	}
	return fallback
}

// schemaName is a field that names a schema, read as [declaredName] reads a
// table's name. Every layer below keeps a schema name's bytes, because
// PostgreSQL holds "app " and "app" as two schemas, so `schema: '"app "'` is
// how a document names the first.
//
// An object's name keeps its bytes. The catalog holds " note" and "note" as two
// columns, so a column, an index or a constraint named with a space names the
// live object of that name, and trimming it planned a DROP of that object.
func schemaName(value stringScalar) (string, error) {
	return declaredName("schema name", string(value))
}

// refuseDottedTableName refuses a table name, in a table's key or its name
// field, that holds a dot outside one quoted identifier: a bare `db.t`, a
// qualified `"db".t`, or a dot with nothing on one side of it. Every other
// place a document names a table, such as a row policy's table, reads `db.t`
// as table t in db, while a table entry keeps its name whole, so a dotted key
// would create a table named "db.t" that nothing naming db.t reaches. The
// schema field states the database or schema, and a name written as one
// quoted identifier in double quotes, '"db.t"', keeps its dot.
func refuseDottedTableName(value string) error {
	trimmed := strings.TrimSpace(value)
	if !strings.Contains(trimmed, ".") {
		return nil
	}
	ref, ok := tableref.Parse(trimmed)
	if ok && !ref.Qualified && strings.HasPrefix(trimmed, `"`) {
		return nil
	}
	whole := documentPart(trimmed)
	if ok && ref.Qualified {
		return fmt.Errorf("%w: table name %q holds a dot, which a table entry would keep as one name while a reference "+
			"to it reads %q as table %q in %q: write %q in the table's schema field and %q as its key, "+
			"or write the name as one quoted identifier, '%s', to keep the dot",
			ptaherr.ErrInvalidAttributeValue, trimmed, trimmed, ref.Name, ref.Schema,
			documentPart(ref.Schema), documentPart(ref.Name), whole)
	}
	return fmt.Errorf("%w: table name %q holds a dot, which a table entry would keep as one name while a reference "+
		"to a table reads a dot as the end of its schema's name: write the table's own name as its key and its schema "+
		"in the schema field, or write the name as one quoted identifier, '%s', to keep the dot",
		ptaherr.ErrInvalidAttributeValue, trimmed, whole)
}

// documentPart is how a document writes name so that [declaredName] reads it
// back: as it is, or as one quoted identifier in double quotes, each double
// quote inside doubled, when the bare spelling would hold a dot, keep white
// space at one end, or open with a quote.
func documentPart(name string) string {
	if name == strings.TrimSpace(name) && !strings.Contains(name, ".") && !strings.HasPrefix(name, `"`) {
		return name
	}
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// declaredName is the name a table entry or a schema field declares, read as
// [tableref.DocumentName] reads it.
func declaredName(what, value string) (string, error) {
	return tableref.DocumentName(what, value)
}

// enumValueList is the values of an enum, at the top level or on a column. A
// value is data rather than a name, and PostgreSQL holds ' sad' and 'sad' as
// two values, so an item of a sequence keeps its bytes: [happy, ' sad'] declares
// ' sad'. Trimmed, a declaration of a live enum would differ from it, and the
// plan would rebuild the type with a cast the stored ' sad' cannot pass. The
// one-line form "happy, sad" is a list an author typed, where the space after a
// comma is layout, so its parts lose the space around them and an empty part
// is left out. A quoted empty string in a sequence declares a value.
type enumValueList []string

// UnmarshalYAML reads a sequence or a comma-separated scalar, as [stringList]
// does.
func (l *enumValueList) UnmarshalYAML(value *yaml.Node) error {
	var values stringList
	if err := value.Decode(&values); err != nil {
		return err
	}
	if value.Kind == yaml.ScalarNode {
		*l = cleanStrings(values)
		return nil
	}
	*l = enumValueList(values)
	return nil
}

func cleanStrings(values stringList) []string {
	result := make([]string, 0, len(values))
	for _, value := range values {
		trimmed := strings.TrimSpace(value)
		if trimmed != "" {
			result = append(result, trimmed)
		}
	}
	return result
}

// withoutGroups returns spec without the groups a document owner claims.
// The value of such a group is the owner's, and a copy in the table's overrides
// would reach a consumer that refuses overrides it cannot project. Only the
// platform key is read this way: a group written under overrides stays, so it
// is never dropped without reaching the owner.
func withoutGroups(spec platformSpec, groups []string) platformSpec {
	if !slices.ContainsFunc(groups, func(group string) bool { _, written := spec[group]; return written }) {
		return spec
	}
	kept := maps.Clone(spec)
	for _, group := range groups {
		delete(kept, group)
	}
	return kept
}

func mergePlatform(primary, secondary platformSpec) map[string]map[string]string {
	if len(primary) == 0 && len(secondary) == 0 {
		return nil
	}

	result := make(map[string]map[string]string)
	copyPlatform(result, primary)
	copyPlatform(result, secondary)
	return result
}

func copyPlatform(target map[string]map[string]string, source platformSpec) {
	for group, values := range source {
		if target[group] == nil {
			target[group] = make(map[string]string)
		}
		for key, value := range values {
			target[group][key] = string(value)
		}
	}
}

// The value types the frontend reads its keys with, shared with the owners
// that read keys of their own.
type (
	stringScalar      = yamlvalue.Scalar
	stringList        = yamlvalue.List
	orderedMap[V any] = yamlvalue.OrderedMap[V]
)

func decodeKnownFields[V any](node *yaml.Node, target *V) error {
	return yamlvalue.DecodeKnownFields(node, target)
}
