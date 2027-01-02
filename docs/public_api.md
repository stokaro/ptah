# Public Go API

Ptah is pre-GA, but embedders need a documented surface and a typed error
contract. Packages in this document are the only non-command, non-example,
non-fixture packages that may remain importable without an explicit review.
For task-oriented guidance and examples, see the
[Reusable components](site/src/content/docs/extend/components.md)
guide.

`catalog.ObjectOwner.OwnerCanLogin` is a `*bool`: nil means that inspection did
not establish the owner's login status. A non-nil false value means the owner
cannot log in. `ObjectOwner.Clone` copies that value independently. The JSON
field `owner_can_login` is null for unknown state. Access analysis must preserve
this distinction. Membership edges can name principals outside the managed
role list; `coverage.RoleMembership` and `coverage.ObjectOwner` track these
observations independently.

`dbschema.DatabaseConnection.VulnerabilityScanState` reports the connected
engine's server scan state. Built-in engines declare it in their dialect
descriptor. A native provider advertises `security.vulnerability-scan` or
`security.vulnerability-scan-not-applicable` at both provider and engine scope.
The state does not establish that a reviewed source covers the current release
or that the operator controls server patching.

A PostgreSQL or YugabyteDB read reports what an object's owner holds by default in
`catalog.Database.Grants`, one row per privilege with `Grant.Implicit` set, whether
the object's ACL is NULL or spells it out. `Grant.OwnerDefault` and
`Grant.OwnerRevoked` name those rows: no statement wrote them, so code that walks the
grants as what somebody granted leaves them out.

An Oracle read reports a grant on a package with `Grant.UndescribedObject` set. No
read describes the package, so a comparison never removes the row because the other
side lacks it, and a description leaves it out.

A read reports a column's collation twice. `catalog.Column.Collate` (JSON
`collate`) is the collation the column declares, empty where it takes the one it
inherits: its table's on MySQL and MariaDB, its type's on PostgreSQL and
CockroachDB, the database's on SQL Server, `BINARY` on SQLite, and
`USING_NLS_COMP` on Oracle, which a read reports as none.
`catalog.Column.EffectiveCollate` (JSON `effective_collate`) is the collation
the column compares with, declared or inherited, and is what every output
written from a read prints. A description that is not a read, such as a schema
file or a provider's answer, sets both to the collation it names.

## Stable Embedder API

These packages are intended for application and tool embedders:

- `ptah.run/atlascompat`
- `ptah.run/config`
- `ptah.run/config/projectconfig`
- `ptah.run/core/annotation`
- `ptah.run/core/ast`
- `ptah.run/core/astbuilder`
- `ptah.run/core/coverage`
- `ptah.run/core/dataext`
- `ptah.run/core/difftypes`
- `ptah.run/core/featureplan`
- `ptah.run/core/goschema`
- `ptah.run/core/lintext`
- `ptah.run/core/manageddata`
- `ptah.run/core/objectidentity`
- `ptah.run/core/planext`
- `ptah.run/core/plangraph`
- `ptah.run/core/schemamodel`
- `ptah.run/core/platform`
- `ptah.run/core/platform/capability`
- `ptah.run/core/platform/descriptor`
- `ptah.run/core/platform/identifier`
- `ptah.run/core/ptaherr`
- `ptah.run/core/query`
- `ptah.run/core/renderer`
- `ptah.run/core/routineext`
- `ptah.run/core/schemacapture`
- `ptah.run/core/schemacomparison`
- `ptah.run/core/schemapreparation`
- `ptah.run/core/schemaproperties`
- `ptah.run/core/schemaext`
- `ptah.run/core/schemaprojection`
- `ptah.run/core/schemavalidation`
- `ptah.run/core/selectext`
- `ptah.run/engine`
- `ptah.run/engine/builtin`
- `ptah.run/core/schemasource`
- `ptah.run/core/hclext`
- `ptah.run/core/sqlext`
- `ptah.run/core/sqlutil`
- `ptah.run/core/yamlext`
- `ptah.run/core/yamlschema`
- `ptah.run/dbschema`
- `ptah.run/dbschema/azuresql`
- `ptah.run/dialect/clickhouse/chast`
- `ptah.run/dialect/clickhouse/chcollection`
- `ptah.run/dialect/clickhouse/chcompare`
- `ptah.run/dialect/clickhouse/chconvert`
- `ptah.run/dialect/clickhouse/chdiff`
- `ptah.run/dialect/clickhouse/chlint`
- `ptah.run/dialect/clickhouse/chplan`
- `ptah.run/dialect/clickhouse/chprepare`
- `ptah.run/dialect/clickhouse/chprobe`
- `ptah.run/dialect/clickhouse/chprofile`
- `ptah.run/dialect/clickhouse/chresolve`
- `ptah.run/dialect/clickhouse/chschema`
- `ptah.run/dialect/clickhouse/chsource`
- `ptah.run/dialect/clickhouse/chreport`
- `ptah.run/dialect/clickhouse/chrender`
- `ptah.run/dialect/clickhouse/chreverse`
- `ptah.run/dialect/cockroachdb/crdbast`
- `ptah.run/dialect/cockroachdb/crdbcompare`
- `ptah.run/dialect/cockroachdb/crdbconvert`
- `ptah.run/dialect/cockroachdb/crdbdiff`
- `ptah.run/dialect/cockroachdb/crdbplan`
- `ptah.run/dialect/cockroachdb/crdbrender`
- `ptah.run/dialect/cockroachdb/crdbreport`
- `ptah.run/dialect/cockroachdb/crdbreverse`
- `ptah.run/dialect/cockroachdb/crdbschema`
- `ptah.run/dialect/cockroachdb/crdbsource`
- `ptah.run/dialect/mssql/mssqlast`
- `ptah.run/dialect/mssql/mssqlcompare`
- `ptah.run/dialect/mssql/mssqlconvert`
- `ptah.run/dialect/mssql/mssqldiff`
- `ptah.run/dialect/mssql/mssqllint`
- `ptah.run/dialect/mssql/mssqlplan`
- `ptah.run/dialect/mssql/mssqlprepare`
- `ptah.run/dialect/mssql/mssqlprobe`
- `ptah.run/dialect/mssql/mssqlproperty`
- `ptah.run/dialect/mssql/mssqlrelation`
- `ptah.run/dialect/mssql/mssqlrender`
- `ptah.run/dialect/mssql/mssqlreport`
- `ptah.run/dialect/mssql/mssqlreverse`
- `ptah.run/dialect/mssql/mssqlroutine`
- `ptah.run/dialect/mssql/mssqlschema`
- `ptah.run/dialect/mysql/mysqlast`
- `ptah.run/dialect/mysql/mysqlcompare`
- `ptah.run/dialect/mysql/mysqlconvert`
- `ptah.run/dialect/mysql/mysqldiff`
- `ptah.run/dialect/mysql/mysqllint`
- `ptah.run/dialect/mysql/mysqlplan`
- `ptah.run/dialect/mysql/mysqlprepare`
- `ptah.run/dialect/mysql/mysqlrender`
- `ptah.run/dialect/mysql/mysqlreport`
- `ptah.run/dialect/mysql/mysqlroutine`
- `ptah.run/dialect/mysql/mysqlschema`
- `ptah.run/dialect/mysql/mysqlsecondary`
- `ptah.run/dialect/mysql/mysqlsource`
- `ptah.run/dialect/postgres/pglint`
- `ptah.run/dialect/postgres/pgproject`
- `ptah.run/dialect/postgres/pgrole`
- `ptah.run/dialect/postgres/pgrolerender`
- `ptah.run/dialect/postgres/pgroutine`
- `ptah.run/dialect/postgres/pgtable`
- `ptah.run/dialect/postgres/pgtableprobe`
- `ptah.run/dialect/postgres/pgtablerender`
- `ptah.run/dialect/sqlite/sqlitetable`
- `ptah.run/dialect/timescaledb/tsast`
- `ptah.run/dialect/timescaledb/tscompare`
- `ptah.run/dialect/timescaledb/tsconvert`
- `ptah.run/dialect/timescaledb/tsdiff`
- `ptah.run/dialect/timescaledb/tsplan`
- `ptah.run/dialect/timescaledb/tsprobe`
- `ptah.run/dialect/timescaledb/tsrelation`
- `ptah.run/dialect/timescaledb/tsrender`
- `ptah.run/dialect/timescaledb/tsreport`
- `ptah.run/dialect/timescaledb/tsreverse`
- `ptah.run/dialect/timescaledb/tsschema`
- `ptah.run/dialect/timescaledb/tssource`
- `ptah.run/catalog`
- `ptah.run/docs`
- `ptah.run/feature/oratype`
- `ptah.run/feature/pgaggregate`
- `ptah.run/feature/pgdefaultprivilege`
- `ptah.run/feature/pgdefaultprivilege/privilegecompare`
- `ptah.run/feature/pgdefaultprivilege/privilegeconvert`
- `ptah.run/feature/pgdefaultprivilege/privilegeplan`
- `ptah.run/feature/pgdefaultprivilege/privilegerender`
- `ptah.run/feature/pgdefaultprivilege/privilegereport`
- `ptah.run/feature/pgdefaultprivilege/privilegereverse`
- `ptah.run/feature/pgdefaultprivilege/privilegeselect`
- `ptah.run/feature/pgextension`
- `ptah.run/feature/pgextension/extensioncompare`
- `ptah.run/feature/pgextension/extensionconvert`
- `ptah.run/feature/pgextension/extensionplan`
- `ptah.run/feature/pgextension/extensionrender`
- `ptah.run/feature/pgextension/extensionreport`
- `ptah.run/feature/pgextension/extensionreverse`
- `ptah.run/feature/pgpolicy`
- `ptah.run/feature/pgpolicy/policycompare`
- `ptah.run/feature/pgpolicy/policyconvert`
- `ptah.run/feature/pgpolicy/policyplan`
- `ptah.run/feature/pgpolicy/policyprobe`
- `ptah.run/feature/pgpolicy/policyreport`
- `ptah.run/feature/pgpolicy/policyrender`
- `ptah.run/feature/pgpolicy/policyreverse`
- `ptah.run/feature/pgpublication`
- `ptah.run/feature/pgpublication/publicationcompare`
- `ptah.run/feature/pgpublication/publicationconvert`
- `ptah.run/feature/pgpublication/publicationplan`
- `ptah.run/feature/pgpublication/publicationrender`
- `ptah.run/feature/pgpublication/publicationreport`
- `ptah.run/feature/pgpublication/publicationreverse`
- `ptah.run/feature/pgtype`
- `ptah.run/feature/pgtype/typecompare`
- `ptah.run/feature/pgtype/typeconvert`
- `ptah.run/feature/pgtype/typeplan`
- `ptah.run/feature/pgtype/typeprobe`
- `ptah.run/feature/pgtype/typerender`
- `ptah.run/feature/pgtype/typereport`
- `ptah.run/feature/pgtype/typereverse`
- `ptah.run/feature/synonym`
- `ptah.run/migration/datadiff`
- `ptah.run/migration/declarative`
- `ptah.run/migration/dbtest`
- `ptah.run/migration/diffpolicy`
- `ptah.run/migration/generator`
- `ptah.run/migration/importer`
- `ptah.run/migration/lint`
- `ptah.run/migration/migrationfile`
- `ptah.run/migration/migrator`
- `ptah.run/migration/planner`
- `ptah.run/migration/risk`
- `ptah.run/migration/safety`
- `ptah.run/migration/schemadiff`
- `ptah.run/migration/seeder`
- `ptah.run/migration/shadow`
- `ptah.run/sourceformats`

`atlascompat` is a narrow compatibility surface for external Atlas parity and
conformance tooling. It intentionally wraps parser, HCL schema,
conversion, and migration sum internals without making those implementation
packages importable directly.

`atlascompat.SchemaToAST` takes caller context, a selected `LoweringRuntime`,
the desired schema, target, and capabilities. The runtime supplies declaration
planning and the target's source-property owners: the schema's table and index
properties are decoded into owner facets before lowering, as rendering and
comparison decode them. It returns a statement list and an error.

Invalid identities and feature state without an AST lowering path return a nil
list. Table facets and named feature children remain attached to their table,
and index facets to their index node. Facet values and target bindings reach
the selected renderer unchanged; lowering does not establish that the renderer
supports them. Other facet placements are refused. Standalone objects use the
selected declaration owners and join the common creation graph. Missing owners,
incomplete receipts, graph conflicts, and cancellation return no statement
list.
Coverage records describe source knowledge and never authorize destructive SQL.
A concrete table facet with an explicit absent claim is refused before visiting
any statement.

`config/projectconfig` is the canonical typed project configuration IR. Its
online-DDL policy is parsed, merged, validated, and then passed to migration
execution without a second configuration-file read.
`ParseAtlasFSWithOptions` lets embedders evaluate `atlas.hcl` against an
already anchored or immutable `fs.FS`; `file()` and `fileset()` resolve only
through that filesystem. Use `ParseAtlasFSCollectionWithOptions`,
`ParseAtlasCollectionWithOptions`, or `LoadCollection` when an env `for_each`
can select several independent configs. The singular functions require exactly
one selected instance and return an error rather than discarding the others.

`AtlasLoadOptions.RejectListMapForEach` lets a compatibility adapter retain
tuple, object, and set expansion while refusing Ptah's list/map extension. Its
zero value keeps the complete dynamic-environment capability.

An env is selected only by name. An empty `EnvName` in `LoadOptions` or
`AtlasLoadOptions`, or an empty name passed to `ParsePtah`, `LoadPtahFile`,
`ParseAtlas` or `LoadAtlasFile`, selects no env block however many the files
declare: the top-level settings, variables and locals are evaluated and no env
block is. `Config.DeclaredEnvs` lists the env blocks the loaded files declare,
with the declaring file, so a caller that lacks a value and selected none can
name the envs that could have supplied it.

`AtlasLoadOptions.RejectCompositeSchema` refuses a `data "composite_schema"`
block with the community binary's own message; its zero value evaluates the
block. `Config.CompositeSchema` returns the parts behind a
`CompositeSchemaMarkerScheme` value in `Config.SchemaSources`, as a copy, and
`Config.HasCompositeSchemaSource` reports whether a source is one.
`AtlasLoadOptions.RejectBlobDir` does the same for a `data "blob_dir"` block; its
zero value registers the bucket prefix as a read-only migration directory, which
`Config.MigrationDirectorySource` returns and which reads the bucket when it is
opened. `Config.SecurityScan` holds the merged `security` blocks.
`AtlasLoadOptions.Context` and `LoadOptions.Context` govern project data-source
database calls, runtime-variable reads, and subprocesses; nil uses a background
context.

`Config.MigrationDirectoryFS` returns the immutable filesystem behind a
resolved `data.template_dir` URL. Embedders that consume migration directory
URLs from project config must check this method before treating the URL as a
local or remote directory. `Config.MigrationDirectorySource` additionally
returns the sandbox-relative backing path that a host can use when a writing
operation must synchronize new migration files.

`Config.IgnoredConstructs` identifies names that
Atlas CE accepts without acting on, with kind and source location. `Merge`
preserves this diagnostic metadata from both inputs. Ptah's command layer warns
for each entry; embedders can choose their own reporting policy.

`core/objectidentity` provides the structured identity and reference rules used
by comparison and planning. Source spelling stays separate from normalized
identity. `CheckConstraintParts` preserves quoted text in a dialect-neutral
CHECK identity. Schema comparison applies the target's rules for quoting,
escapes, and casts to the condition. Custom feature kinds use the same
contract as common objects.

A component the target's default filled in is marked `Defaulted`, and its
`Source` holds that default; `Part.Authored` returns what the source wrote,
the empty string for a defaulted component, for a consumer that resolves an
unqualified name under a default of its own. A table's primary key has an
identity of its own, `KindPrimaryKey`, built by `PrimaryKeyOf` or
`Builder.PrimaryKeyParts` from its table's: a table has at most one key, and
the name the key carries differs by engine and by source, so the key a
declaration describes pairs with the one a catalog reports under any name.

`Builder.Function` and `Builder.Procedure` build a routine's identity from its
qualified name and its input argument types, under `KindFunction` and
`KindProcedure`, so overloads and a function and a procedure of one name are
distinct routines. `ID.Signature` is an immutable `Parts` tuple. Each component
keeps its source spelling and normalized comparison value; commas inside a
component do not split it. `ID.SignatureText` formats these components for
diagnostics and must not be used as SQL or a comparison key.

`ID.String` writes an identity for a person, its kind first; `ID.Path` writes
the same without the kind, for a report that names the kind in words. A
component holding a dot or a double quote is quoted in both, so two
identities never read alike.

An `ID` encodes as JSON with snake_case keys (`kind`, `database`, `catalog`, `schema`,
`namespace`, `parent`, `name`, `signature`, and `source`, `normalized`, `quoted`,
`defaulted` in a part), and an empty component, part field or signature is
left out. Every report that names a subject uses this form, and so does the
schema fingerprint a saved plan records. Namespace and signature tuples encode
as arrays of parts. A scalar `signature` from an older Ptah is refused;
pre-v1 compatibility is not owed.

`core/manageddata.LoadRowValues` reads a managed-data YAML file while retaining
scalar spelling and tags in `schemamodel.ManagedRow`. `LoadRows` reads resolved Go
values for row comparison. Both accept one YAML document and bound the read
by their `rootDir` argument. A file outside it returns `ErrOutsideRoot`.
`ResolveRows` resolves carried declarations without opening a file. It and
`LoadRows` refuse unquoted numbers whose SQL spelling would change. The schema
model owns the data types. The parser package owns YAML interpretation and
source-file access. Captured schema contracts can carry rows without importing
the YAML parser.

`core/annotation` is the contract between the Go annotation frontend,
`core/goschema`, and the feature owners. `Attribute.AllowEmpty` lets a required
attribute carry an empty or whitespace-only string. The attribute must be
present. Parsing and Go export enforce the same rule; required attributes
without `AllowEmpty` need nonempty values.

An `Extension` holds:

- an owner's directives and their decoder;
- the attributes it adds to the frontend's own directives, the directive's
  own attributes it reads beside them, such as an index's type, and the
  decoders that turn them into facets and into options the common model
  carries, such as an index's WITH options; attributes marked `PrimaryKey`
  are settings of the primary key the table directive declares, which
  `Set.DecodePrimaryKeyAttributes` decodes apart from the table's own;
- the models it produces;
- the frontend directives whose target-scoped declarations it reads;
- the `ptah:schema:notdescribed` kinds it reads;
- the coverage a Go annotation source holds about those models, given the
  not-described declarations of those kinds the source wrote.

A decoder reads one declaration at a time. An owner whose declarations refer
to each other or to the file's tables, such as a consumer of a changefeed
declared later in the file, sets `File` instead, and its `FileDecoder` reads
every declaration of one file before `Finish` contributes what they declare
together. A `FileDecoder` that also implements `FileCoverage` narrows the
owner's claim for its file once it has finished. `Tables.Owning` places a part
on its table by the rule the frontend applies to owner facets, and
`Tables.Reference` places a declaration that may name a table another file
declares. A `DeclarationError` names the attribute a refusal is about and,
from `Finish`, the declaration it refuses; the frontend reports the refusal
there as a `ptaherr.ParseError` that wraps the owner's error.

An owner may read the `ptah:schema:index` declarations of some index types in
place of the frontend: `Extension.ReadsIndex` reports whether it reads a
written type, and needs `File`. The frontend then builds no index of the
declaration and hands it, with every attribute it writes and the index as its
subject, to the owner's `FileDecoder` through `Reader.DecodeIndex`;
`Set.IndexOwner` names the owner of a type, and two owners of one type are an
error. An encoder writes such an index back as an `EncodedIndex` in
`EncodeResult.Indexes`, which the writer writes as the frontend's index
directive of the table's struct, after the table's own indexes.

A declaration can describe a column or an index. A `Directive` whose `Describes`
is `SubjectColumn` is written on a field beside that field's
`ptah:schema:field` directive, and one that describes `SubjectIndex` beside the
single `ptah:schema:index` directive of its comment. The frontend hands the
decoder the part as `Declaration.Subject`: the struct, the column or index name
the directive writes and, for an index, the table it names. A group of
attributes with `PerFile` set adds attributes to the frontend's table, field or
index directive and reads them through the owner's `FileDecoder`, which gets
the declaration from `Reader.DecodeAttributes` with the same subject. A
`Contribution` whose `Subject` names a column or an index attaches its facet to
that part once the file is read, and the frontend refuses a facet whose part the
file does not declare.

A `PerFile` attribute written as a platform property,
`platform.<dialect>.<name>`, is the owner's alone: the frontend leaves it out of
the `Overrides` of the table, field or index it describes (`Set.ReadsPerFile`
reports which attributes those are).

An owner may also read declarations of the frontend's own directives that
their target scope makes its own. A `TargetScope` names a directive, the
dialects whose declarations the owner reads, and whether it also reads the
declarations that name none: the row-security owner reads `rls:policy` and
`rls:enable` without a scope or scoped to PostgreSQL-family targets, and the
SQL Server owner reads them scoped to SQL Server.
`Set.TargetOwner` is the one place that routes a declaration by its scope, and
it refuses a scope that names one owner's targets beside others. The routed
declaration carries its `Targets`, and a facet it contributes keeps them.

`NewSet` freezes the extensions one parse selects and refuses a directive, an
attribute of one directive, a not-described kind, or a model that two owners
claim. `Set.Reader` reads one file's owner declarations for the frontend.
`engine.Provider.Annotations` registers extensions, and
`engine.Runtime.Annotations` returns the frozen set.

`Extension.Retainer` checks whether an export retains the meaning of directives
before source cleanup. `Set.Retained` sends each owner one batch per source file:
its declarations, the file's table bindings, and the exported objects and table
facets of its kinds. Results follow declaration order. A missing retainer leaves
those directives unsafe to remove. Errors, cancellation and a result count that
differs from the declaration count discard the whole reply. The shared cleaner
selects owners through the same directive and target-scope routes as parsing;
it imports no concrete feature model.


Every goschema entry point takes the set first. The zero set is refused with
`ErrUnselected`, and `None` reads the frontend's own directives only. A parse
that does not select an owner ignores the owner's directives, as it ignores a
directive it does not know. An exhaustive set, which a runtime uses, refuses both.
The parse refuses the owner's attributes and
not-described kinds as unknown, and it does not enroll the owner's models in
coverage, so they stay unknown rather than absent.

`Extension.Encoder` is the mirror for the Go annotation writer, and
`Extension.Encodes` lists the models of `Kinds` it writes. A model the
extension declares and does not encode, such as a setting written as a
platform property, is not handed to it. `NewSet` refuses an encoder without
models, models without an encoder, and a model the extension does not declare.

The PostgreSQL extension owner supplies its Go encoder. Select the bundled
runtime's annotations when exporting extension objects.
The shared Go writer links no concrete owner and refuses objects whose encoder
is not selected.

- `Set.Encode` hands each encoder what the schema holds of its models: the
  objects and the facets of its `Encodes`, every table the source declares,
  and the coverage of its `Kinds`. A facet arrives on the `Slot` that holds it:
  the declaration of the frontend's own directive, such as a table, its primary
  key, or an index of it, with its `Table` and `Name`. `Slot.PrimaryKey` marks
  a table's primary key and a PRIMARY KEY constraint, so an owner can refuse a
  key's setting on another constraint. Every encoder is asked,
  also for a schema that holds none of its models, since an owner may refuse a
  coverage record a source cannot carry. Each is handed the request's
  `Target`, the target the source is written for, empty when the export
  names none.
- The encoder returns `EncodedDirective` values as data: the directive, its
  `Placement` (`AfterSchemas`, `AfterViews` or `AfterPrivileges` among the
  standalone objects, `AfterTable` beside the `Table` it names), its attributes as name
  and value, and the `Targets` its dialects attribute scopes it to. The writer
  quotes every value and writes the dialects attribute last. `Set.Encode`
  returns the directives owner by owner in the order of the owners' names,
  and the writer keeps that order at each placement, so the order of a source
  does not depend on registration.
- `Set.Encode` refuses a directive that reading the source back would hand to
  another owner, or to none: one the owner does not declare, or a frontend
  directive whose targets route it elsewhere. It also refuses an unknown
  placement, a table the schema does not declare, an attribute without a name
  or written twice, and the dialects attribute, which `Targets` writes.
- The encoder also returns `SlotAttributes`: attributes it adds to a
  declaration of the frontend's own that it was handed, such as a
  materialized view's refresh schedule or an index's block-size hint. The
  writer writes them after the directive's own attributes and before its
  dialects attribute. `AfterProperties` asks for a place after the platform
  properties of a table or an index, which no other directive carries. A
  `platform.<target>.<name>` attribute is one the owner decodes from a
  platform property, such as a column's character set.
- `Set.Encode` refuses attributes of a declaration the owner was not handed,
  or of one at one position twice, and an attribute the owner does not add to
  that directive, in a group of the primary key exactly where the declaration
  is one. Two owners writing one attribute of one declaration are refused with
  `schemaext.ErrDuplicate`. The writer refuses a platform property the
  directive does not read. `Slot.String` names a declaration in these
  refusals.
- `AfterPolicies` places a directive beside a table, after the table's own
  row-level security policies, such as a ClickHouse row policy or a
  PostgreSQL policy. `AfterSwitches` places one after the table's own
  `rls:enable` directives, such as the switch of a PostgreSQL table.
- `EncodeResult.Limits` holds the `EncodedLimit` values an owner writes: a
  kind of its `Extension.Limits`, and an object name or none, which the
  writer writes as `ptah:schema:notdescribed` at the start of every file it
  generates. `Set.Encode` refuses a limit reading the source back would hand
  to another owner or to none, and one written twice. `Reason` and `Provenance`
  preserve the limit's evidence using the closed `coverage` vocabulary. The
  writer includes an explicit empty provenance when it is unknown; omitting
  the attribute in authored source means `coverage.Declared`.
- `AfterViews` places a directive among the standalone objects after the
  views and materialized views and before the roles, such as a YDB topic.
- A `SlotFacets` also carries the declaration's `Options`, such as an index's
  WITH options, and its `Reads`, the attributes of the frontend's own that the
  owner reads beside its own, such as an index's type. An owner whose
  attributes of the directive spell options is handed them, and claims the
  ones it writes in `SlotAttributes.Options`. The writer refuses an option no
  owner claims. `Set.Encode` refuses a claim of an option the declaration does
  not hold, and one two owners make.
- `EncodeRequest.Fields` lists every field the writer writes as a
  `FieldDeclaration`, and an owner returns `EncodeResult.FieldTypes`: the Go
  type of a field of its target, such as a YDB `Uint64` as `uint64`.
  `Set.Encode` refuses a type of a field the request does not hold, one
  without a name, and two owners typing one field.
- The writer reports no losses. A value an owner cannot write is the owner's
  to refuse with an error, which refuses the export.
- `Table.QualifiedName` is the spelling a `table` attribute names a table by,
  which `QualifiedName` and `Tables.Owning` read back as that table.

`core/schemacapture` holds complete table declarations and observations for
contextual services. Both include common children, named feature objects, and
feature coverage. `Clone` isolates mutable common definitions; feature containers
retain immutable ownership. The zero value means no table was captured. Neither
an empty child list nor a projected observation proves absence or execution.
These data contracts import no migration pipeline or concrete provider package.

`schemacapture.DeclareTable` assembles declarations for comparison and document
projection. `ConstraintsFor` and `EnumsFor` select independent child definitions;
`Owns` is the rule `ConstraintsFor` and `DeclareTable` select constraints and
indexes by. A bare table reference reaches a table in a schema only when the
child names no struct or that table's struct, so same-named tables in two
schemas keep their own children. `OwnsTrigger` resolves a trigger target for
both declaration capture and validation. If `t` and `audit.t` both exist,
a trigger on `t` belongs to the unqualified table.
`difftypes.TableObservationFor` assembles comparison-time observations.
`SchemaDiff.RemovedTableNeeds` and `SchemaDiff.RemovedColumnNeeds` record
dependencies for `diffpolicy` when a policy keeps the table or column.
These fields belong to the in-memory comparison and are absent from JSON.

An observation also holds the grants the read found on the table itself, one
row for each column of a column privilege, and `GrantsDescribed`, which is
false when the read did not describe grants: an empty list then says nothing
about the table. A plan that replaces the table reads them to give the new
table the old one's grants.
`difftypes.TableRemovals.ObservedReferences` reads the foreign keys the captures
of removed tables hold between them, so a planner drops a referenced table after
the tables that reference it, which a declaration that no longer names them
cannot order.

`schemamodel.TableGraphOf` derives from the declarations which tables each table
is created after and which foreign keys reference their own table. It changes
nothing and needs no `Finalize`. `BuildDependencyGraph` stores its result, and
`SelfReferencingFK.SameConstraint` says when two such keys are one.
It knows no target, so it reads a reference without a schema as a table of the
same schema first. `schemamodel.SelfReferencesOf` lists the keys a table has on
itself by the reading its caller passes, such as the one of a search path.

The `Changes` maps of a `difftypes` modification hold each change as one text,
`old -> new`. `difftypes.ChangeText` writes it and `difftypes.CutChange` reads
the two values back. A value can contain an arrow of its own, such as a default
that reads a JSON field. Where that makes the text ambiguous, the separator is
an arrow with more dashes than any other in the text.

`schemacapture.PrimaryKeyFacets` and `DatabasePrimaryKeyFacets` address the
settings of a table's primary key: those of the first PRIMARY KEY constraint
the table owns, or the table's `PrimaryKeyFacets`, so a comparison and an owner
planning the key read the same place. `ConstraintSubject` uses this identity for
primary keys and a table-scoped identity for other named constraints. It retains
the resolved catalog and schema of the table. An unnamed constraint cannot own
separately addressed facets.

`core/lintext` is the contract between migration lint and the engine owners
that contribute to it. It carries no Go closure, so an owner may answer it
from another process:

- `Rule` describes a rule as data: its name, title, default severity, the
  targets it judges, whether it applies to a rollback half, what it reads
  besides the text, and the rules it subsumes. `Rule.Validate` refuses one a
  host cannot publish.
- `Splitter` splits a lint run's sources for one dialect, every file in one
  call, into `Statement` values that carry each form rules read: the span and
  line, the canonical text, the words, the routine a statement defines, and
  the comments directly above it, which the host reads suppression
  directives from.
- A statement's `Effects` are facts a rule shared by every dialect reads and
  only the dialect's owner recognizes: a drop that loses state, a unique index
  in the dialect's own spelling, the steps of a table rebuild. A split lists
  the facts it judged in `SplitResult.Judged`; a host takes the owner's
  rebuild steps in place of matching them itself.
- `FactSafetyEffect` is the owner's judgment of a statement only it
  recognizes, which a safety assessment takes in place of reading the words.
  Its `Effect.Impact` is `schemaext.Behavioral` or `schemaext.Destructive`,
  never additive, and its `Effect.Reason` says why. Only this fact carries an
  impact or a reason, and a statement carries one judgment at most.
- The statement facts let a linter read an owner's split instead of parsing
  it. `FactStatementKind` gives each statement its `Effect.Class` (a
  `StatementClass`) and its kind in the dialect's words, and a split that
  judges it gives every statement exactly one. `FactMissingPrimaryKey` names a
  table a `ClassCreateTable` statement creates without a primary key, and
  `FactRequiredCapability` names in `Effect.Capability` a key of the
  capability registry the statement needs, which the host compares with the
  target's capabilities.
- `Annotator` judges facts over a split the owner did not make: a run that
  names no target splits with the host's dialect-blind scanner and asks every
  annotator in one call. The answer is best-effort, and a statement the
  owner's own lexing would split differently is declined, which a host reports
  as unjudged rather than as one without the fact.
- `Service` checks the rules an owner publishes over a whole run, one call
  per run with every file. A `CheckResult` must be `Complete`; an error is
  never a clean run. A finding about a statement may name its `Subject`s.
- `CheckRequest.TransactionOwner` says who opens the transaction each file of
  the run runs in. The zero value, `TransactionOwnerMigrator`, is a migrator
  that wraps each file unless the file opts out; `TransactionOwnerFile` is one
  that opens none, as golang-migrate does. An owner judges a value it does not
  know as the zero value.
- A rule whose `Input` reads a baseline is served in two calls. The first
  carries no `CheckRequest.Baseline`, and the owner names, in
  `CheckResult.BaselineSubjects`, the statements it wants the schema state
  for. The host reads the state those files' versions start from on a dev
  database and calls again with the `Baseline`; without a dev database it
  reports the input as unmet. The package documentation is the full account.
- `ValidateSplit`, `ValidateAnnotate` and `ValidateCheck` refuse a reply that
  does not answer its request, wrapping `ErrInvalid`.
- `Checks` is the in-process `Service` over Go functions that an owner
  registers instead of answering requests by hand. It judges text, so it
  refuses a rule that reads a baseline.

`engine.Provider.Lint` publishes an owner's rules and the service that checks
them, `engine.Target.Splitter` registers a target's splitter, and
`engine.Target.Annotator` its annotator; the bundled runtime registers a
splitter for every built-in dialect. `engine.Runtime` answers
`lintext.Runtime`: `LintRules` reads the published rules without calling an
owner, `SplitStatements` asks the target's splitter under its canonical name,
`AnnotateStatements` asks every annotator once and joins the answers, and
`CheckMigrations` sends each owner its rule names in one call and joins the
findings and baseline subjects. Several owners may publish one name, each for
targets no other owner of the name judges and at one severity, and a rule
judges targets the runtime registers; registration refuses anything else.

`core/routineext` is the contract between the hosts that analyze a routine
body and the owner that reads it. A body is written in the engine's own
language, so a host hands the owner every body of one document in one
`Reader.ReadBodies` call and reads back each body's statements as data: the
text of each, and whether it runs as written, writes no table, composes SQL at
run time, or steers others, with the statements a control statement runs and
the number of conditions it tests.

A `Reading` also says whether a name in the body that names a column is that
column, and whether the owner left the body unsplit because it does not read
the body's language. `ValidateRead` refuses a reply that does not answer its
request, wrapping `ErrInvalid`. `engine.Target.RoutineBodies` registers a target's
reader, and `engine.Runtime.ReadRoutineBodies` asks it under the target's
canonical name; a target without one wraps `ptaherr.ErrUnsupportedDialect`.

`dialect/postgres/pgroutine` is the PostgreSQL owner's routine body reader.
`Reader` splits a PL/pgSQL body into the statements of its outer block, each
IF, CASE, loop, nested block and EXCEPTION section carrying the statements it
runs and the conditions it tests, and reads a body in any other language as one
unsplit statement. The bundled
runtime registers it on every target of the PostgreSQL family. `Language` is
the language of a PostgreSQL routine that declares none, plpgsql, and
`Security` the mode one that states none runs with, INVOKER.

`pgroutine.Properties` owns PostgreSQL function `LEAKPROOF`, `STRICT` and
`PARALLEL`. `WithProperties` attaches a normalized `DesiredProperties` facet;
`WithObservedProperties` attaches catalog observations. Server defaults carry
no facet. `PropertiesCodecs`, `PropertiesChangeCodec` and `PropertiesService`
provide versioned data contracts for conversion, comparison and reversal.
`PropertiesCoverage` records complete declarations and the functions a catalog
read inspects. An unknown overload stays undecided. Function identity includes
its input signature throughout source export and comparison. These properties
are absent from common function structs; callers use the owner facet.

`dialect/postgres/pgrole` owns the configuration defaults a PostgreSQL role
holds in every database. `DesiredSettings` and `ObservedSettings` attach to a
role's facets through `WithSettings` and `WithObservedSettings`; the common
role and AST structs carry no setting field. A declared `Setting` holds a value
written in SQL, as `ParseValue` returns it, or an explicit `Reset`; an observed
one holds the text `pg_db_role_setting.setconfig` keeps. `ParseName` and
`ParseValue` refuse text a statement could not carry, every error wrapping
`schemaext.ErrInvalidValue`.

`Matches` compares a declared value with a stored
one the way the server stores it. `Changes` compares only the settings a
declaration names: a value is set where the role holds another or none, a reset
is planned only for a setting the role holds, and a setting nobody declared is
never in the result.

`SettingsService` converts, compares, plans and reverses
batches without database access, on PostgreSQL alone; a role created or
dropped by the same plan carries its settings in its own statements, so the
comparison plans nothing for it. `AlterSettings` renders `ALTER ROLE ... SET`
and `RESET` in the change's name order, names quoted. `SettingsCodecs`,
`SettingsChangeCodec` and `OperationCodec` define versioned data contracts.
`dialect/postgres/pgrolerender` registers the operation's renderer and lowers a
new role's declared values into the statements after its `CREATE ROLE`.

`dialect/postgres/pgtable` owns table persistence. `DesiredPersistence` and
`ObservedPersistence` attach to table facets; common table and AST structs carry
no persistence flag. `PersistenceCodecs`, `PersistenceChangeCodec` and
`PersistenceOperationCodec` define versioned data contracts. `PersistenceService`
converts, compares, plans and reverses batches without database access. Planning
requires captured parent state and refuses conflicting operands. A refused batch
contains diagnostics and no executable prefix.

Complete `PersistenceCoverage` makes a missing facet mean a logged table.
Missing source coverage leaves persistence unmanaged; an unknown catalog value
leaves the comparison undecided. `WithPersistence` adds a nondefault declaration;
use `schemaext.NewFacets` with `DesiredPersistence{Unlogged: false}` to retain an
explicit default. PostgreSQL plans `ALTER TABLE ... SET LOGGED` or `SET UNLOGGED`.
Other targets report an omitted declaration.
`dialect/postgres/pgtablerender` renders the owner's prefix and typed operation.
Its preparation and omission helpers preserve inputs and reject unknown targets.

`pgtable.DesiredPartition` and `ObservedPartition` carry ordered RANGE, LIST and
HASH keys, including expression SQL, collation and operator class. `PartitionService`
converts captured values, compares keys and accounts for parent table actions.
An existing key cannot change in place. Unknown coverage or unresolved server
spelling leaves the comparison undecided. `dialect/postgres/pgtableprobe.Service`
normalizes a declaration in a rolled-back transaction through `ProbeSession`.
It attaches a source-bound `NormalizedPartition` without changing the declaration.
The common table and AST models carry the feature through facets.

`pgtable.DesiredPartitionMember` and `ObservedPartitionMember` carry a partition's
parent and bound, which `ParsePartitionBound` reads and `PartitionBoundKey` compares.
The declaration implements `schemaext.TableDefinition`, because a declared partition
has no column list, and both implement `schemaext.TableParent`, which orders a
partition after its parent. The observation does not define its table, so a source
with no syntax for a partition still plans the removal of one it leaves out.

`PartitionMemberService` converts, compares, plans and reverses membership.
A `PartitionMemberChange` that changes a parent or bound produces a
`MovePartition` for `DETACH PARTITION` and another for `ATTACH PARTITION`.
A partition that names a parent the desired schema removes is refused.
The change's `ReferencingKeys`
string names foreign keys whose rows can block the detachment. When the partition
becomes an ordinary table, comparison treats inherited constraints and indexes
as independent after detachment.

`pgtableprobe.PartitionMemberService` normalizes a held partition's
bound in a rolled-back transaction, and `pgtablerender.CreateTablePartitionOf` renders
the clause that takes the place of a column list. `catalog.Constraint.Inherited` marks
a partition's copy of its parent's constraint, which no statement on the partition can
change.

`hclext.EncodedBlock.References` carries the SQL names a table child uses, so
HCL export retains extensions required by key expressions and modifiers.

`pgtable.DesiredDeleteColumns` and `ObservedDeleteColumns` attach PostgreSQL
`ON DELETE SET NULL` and `SET DEFAULT` selections to a foreign key's facets.
`DeleteColumnsService` compares sets using captured common key columns: under
complete coverage, an absent selection means every local column. Unknown
coverage leaves comparison undecided. Planning replaces a changed selection in
one transaction and restores the declared constraint comment; a common key
replacement already carries the selection. Conversion, change, and operation
codecs carry versioned data for process adapters.

SQL owners receive `sqlext.ReferenceContext` with each referential-action suffix
in their document batch. Each claim has an independent context snapshot. Go
annotations read and write `on_delete_columns`; HCL export receives an
independent `hclext.KeyContext` and refuses a selection it cannot express.

PostgreSQL exclusion constraints are independently named
`pgtable.DesiredExclusion` and `ObservedExclusion` objects. `ExclusionRef`
includes the parent table, so equal constraint names on different tables remain
distinct. Common constraint structs and constraint AST nodes accept only
PRIMARY KEY, UNIQUE, FOREIGN KEY and CHECK. `SupportsExclusion` reports the
targets the owner creates the constraint on, which is PostgreSQL alone.

`ExclusionService` converts, compares, plans and reverses captured batches.
A definition change uses a transactional drop and creation; a comment-only
change retains the constraint. `pgtableprobe.ExclusionService` resolves desired
expressions through the connected PostgreSQL server and binds the result to the
source definition. A stale or missing answer cannot establish equality.
`catalog.Index.ManagedBy` identifies the owner of a backing index, preventing
ordinary index export and comparison from treating it as an independent object.

`dialect/mysql/mysqlroutine` is the MySQL owner's routine body reader for MySQL
and MariaDB. `Reader` splits a compound body into the statements of its outer
`BEGIN ... END` and reads a `RETURN` body as one statement. It does not split
the statements a branch, a loop, a nested block or a handler runs, so it
reports each of those as opaque. MySQL resolves a name that a declared
variable and a column share to the variable, so no reading reports its column
reads as attributable. The bundled runtime registers it on the mysql and
mariadb targets.

`dialect/mssql/mssqlroutine` is the SQL Server owner's routine body reader.
`Reader` splits a T-SQL body into the statements of its outer `BEGIN ... END`,
or of the body itself when it has none, ending a statement at a semicolon or
where a keyword that only starts one begins. It does not split the statements
an `IF`, a `WHILE` or a nested block runs, so it reports each of those as
opaque. `EXEC` or `EXECUTE` running a string or `sp_executesql` is dynamic. A
T-SQL variable carries an `@` prefix and cannot share a name with a column, so
every reading reports its column reads as attributable. The bundled runtime
registers it on the sqlserver target. `Language` is the language of every SQL
Server routine, as the reader reports it, and `Security` the mode one that
states none runs with, INVOKER: `EXECUTE AS CALLER`.

`mssqlroutine.NormalizeParameters` removes optional parameter `AS` tokens and
formats separators as the catalog reports them. It preserves names, order,
type dimensions, and quoted values, ignores comments, and is idempotent. The
SQL Server lowering service applies it before comparison and moves
subject-specific coverage to the normalized routine identity.

`dialect/mssql/mssqllint` is the SQL Server owner's part of what reads
migration SQL. `Splitter` splits a migration as the lint scanner does for the
sqlserver target and judges PolyBase's `DROP EXTERNAL TABLE` and `DROP EXTERNAL
DATA SOURCE` as behavioral (`lintext.FactSafetyEffect`), with the reasons
`DropExternalTableReason` and `DropExternalDataSourceReason`: neither removes
data SQL Server stores, and both break what reads through them. The bundled
runtime registers it on the sqlserver target.

`dialect/postgres/pglint` is the PostgreSQL owner's lint rules: `Rules`
publishes the PG and TX families and the online rules online/unproven and online/lock-held-across-scan as data,
and `Service` checks them, rules that read the starting schema state included.
The bundled runtime registers both on the postgres target.

`dialect/clickhouse/chlint` publishes the ClickHouse migration rules.
Its service checks table swaps, column mutations and materialization over
existing parts.

`dialect/mysql/mysqllint` is the MySQL owner's lint rules for MySQL and
MariaDB: `Rules` publishes the MY family and the online rule online/unproven as data, and
`Service` checks them. The bundled runtime registers both on the mysql target;
each rule names the targets it judges.

`core/featureplan.Service` plans a batch of typed changes against captured
parents and explicit target facts. `Provider.Planning` assigns change kinds and
attached `ParentKinds` to their owner and declares the operation kinds it may
return. `ContextKinds` independently assigns named object assessment, including
objects whose declarations are unchanged. Parent models require both desired and observed codecs. The runtime validates
the entire request before dispatch. Local codecs isolate requests and replies
without encoding or semantic service calls. Missing services, malformed replies,
errors, and cancellation return no result. A successful result explicitly sets
`Complete`, including a no-op.

A completed refusal returns `Diagnostics` and no contributions or receipts.
Diagnostics contain data and optional change, parent, or context-object indexes.
Context-object indexes refer to `Request.Objects.AllSubjects()`. The runtime
validates assigned kinds and remaps service indexes to the caller's batch. It collects refusals from every selected service and discards all
operations if any service refuses. Provider failures and cancellation discard
diagnostics as well. `Result.Err(request)` converts a validated outcome into
`featureplan.RefusalError` for local callers, preserving schema and capability
error identities. The common planning host performs this conversion before
lowering operations. Transport adapters carry the diagnostic data.

A captured table's `Action` requests `DropTable` or `RebuildTable` assessment.
`CreateTable` asks owners about a table the plan creates. Its CREATE TABLE
carries attached settings. Each owner creates named children in its own steps.
The PostgreSQL-family planner sends every created table that has a named child
for owner assessment. An unaccounted child is refused.

The zero action supplies context only. The runtime calls every assigned parent
model for the target even without child changes, concrete feature values, or
source coverage. Callers cannot narrow the registered `ParentKinds`. Concrete
attached state without a parent planning owner is refused before dispatch.
An unavailable parent planning service is an error even for an empty capture.
`Table.CapturedKinds` names the kinds whose state the capture carries, on the
table, its columns, indexes, constraints and triggers, in owned objects, and in
coverage records under it; the runtime refuses an action on a table any of them
has no owner for, and a host that sends only such tables asks the same
question. `engine.Runtime.ParentKinds` lists a target's registered
`ParentKinds`, sorted, and implements `featureplan.ParentVocabulary`, which a
host asks before it makes namespace claims under a captured table.

Each `ParentPlan` accounts for one model and table action, preserving the exact
subject, kind, and action. Its strategy describes how the parent operation treats
that state. Unknown observations do not become absent because the child diff is
empty. Missing receipts and incomplete responses are errors. Parent strategies
may contribute steps, which must join the same graph as other changes.

`Request.Objects` carries independent desired and observed object states with
source coverage. Each context planner receives the complete named-object
inventory of its owner on the selected target. Registered `ContextKinds` select
which objects it must assess. The runtime calls that service even without
changes or concrete values: unknown namespace coverage can hide a dependent
object. Callers cannot narrow this assignment.

`ObjectContext.Subjects(kinds)` returns the ordered union of native records and
native subject coverage for assigned kinds; desired spelling wins. Kind-wide
and parent-namespace coverage add no invented object identity. Each `ObjectPlan`
receipt preserves one union subject, its model kind, a strategy, and any steps it
requires. Missing, duplicate, reordered, or foreign receipts refuse the whole
result. An unchanged object may account for lifecycle steps through its receipt.
`ChangedSubjects` is derived from accepted changes before service batching; it
adds no write ownership.

Rollback context converts captured observations into declarations and applies
only complete owner-provided forward projections to its current objects. A
changed object without a projection becomes explicitly uninspected. Its prior
observation and desired declaration cannot stand in for the unknown result.

Each `ChangePlan` preserves its input subject and kind and records a strategy,
including changes that need no operation. Its step references, together with
parent and object receipts, account for every emitted operation. Operations retain typed payloads, grammatical placement,
single-line notes, and parent identities. A service reply must join the complete
host graph before its operations can be used; dependencies may refer to other
owners' steps.

An operation's `Phase` selects the host window its step joins.
Every host accepts `PhaseDefault`. The migration planners of the PostgreSQL
family and of SQL Server accept `PhaseDependent`: each places the operation
after its creations and changes and before its removals, in one window whose
creations and drops the owner orders. The external provider host accepts that
phase with the same ordering. Other embedded hosts and a whole-schema render
refuse it.

`PhasePrerequisite` is for an object every other object may use, such as a
PostgreSQL extension. The migration planners of the PostgreSQL
family place its creations and changes after the schema preconditions and
before every other creation, and its drops after the last removal; a
whole-schema render runs it after its schema statements and before the rest.
Every other host refuses it. The runtime refuses a phase the contract does not
define.

`PhaseType` is for a data type that columns, routine signatures and other
types may name, such as a PostgreSQL domain. The migration planners of the
PostgreSQL family place its creations and in-place changes after the enums and
the routines whose signatures name no type the plan creates, and before the
routines that do and the tables. A step that drops a type no step of the phase
creates again runs after the tables, routines and roles are removed and before
the enums are. Both halves of a type dropped and created again ask for the
phase and stay in the creation window, where the owner orders them; a split
replacement needs the dependent, type or lifecycle phase. A
whole-schema render runs such a step after its enums and before the routines
that name a type and the tables. Every other host refuses it.

A type that names the row type of a relation the plan creates or drops fits
neither window of `PhaseType`. Its owner asks for `PhaseDefault` and orders
the step against the relation's common step.

`PhaseLifecycle` places operations across a host-defined span of its common
sequence. The external provider host offers the complete sequence when both
sides negotiate `planning.lifecycle`. Resource effects and explicit dependencies
order stops, replacements and restarts around common operations. Rewriting a
common step preserves its incoming and outgoing dependencies. This phase does
not change the dependent phase's insertion point. A host without a lifecycle
span refuses the phase, and conflicting or cyclic dependencies return no plan.

`schemaext.LossyOwnerReplacement` is a value that says where the object it is
attached to keeps rows. `schemaext.OwnerReplacementLoss` returns what a drop and
a creation of the object would lose, as text, and an empty string for a value
that reports no loss and for any other value. `schemadiff` refuses to replace a
materialized view whose observed value reports a loss, and one whose value the
read could not capture, even if the declaration states a value.

`schemaext.TypeDefiner` is a value whose object defines a named data type, and
`schemaext.TypeCreator` is a change that creates, rebuilds or changes one in
place. Each answers with a `schemaext.DefinedType`: the type's identity under a
common kind, `objectidentity.KindDomain`, `KindComposite` or `KindRange`, and
the type spellings its definition names. `schemaext.DefinedTypes` and
`schemaext.CreatedTypes` collect the answers. A collection refuses an object
whose value answers under another kind or without a name, and `CreatedTypes`
refuses such a change, each with `ErrInvalidValue`. A migration plan and a whole-schema
render create a routine whose signature names such a type after the type, as
they do for an enum.

`schemaext.RoutineDefiner` is a value whose object defines a routine a query
calls by name, such as a PostgreSQL aggregate. `schemaext.RoutineCreator` is a
change that creates one, and `schemaext.RoutineRemover` a change that drops one.
Each answers with a `schemaext.DefinedRoutine`: the routine's identity under
`objectidentity.KindFunction`, a label, and the routines and the types its
definition names. `schemaext.DefinedRoutines`, `schemaext.CreatedRoutines` and
`schemaext.RemovedRoutines` collect the answers. A plan and a whole-schema render
create the routine after those it calls and before the functions and views that
call it. A plan drops it in the opposite order.
`catalog.Database.RoutineUses` holds the calls a read found, one
`catalog.RoutineUse` for each. A comparison keeps a function that such a routine
calls, and `difftypes.FunctionDiff.CalledBy` names the caller of a changed one.

`schemaext.TypeObserver` supplies the current definition
for drop ordering. `schemaext.TypeRebuilder` identifies a surviving change
without an in-place form. Changed dependents share that replacement requirement
across owners. `featureplan.TypeContext` carries current and desired type
identities and references, including unchanged types used to resolve a path.

`schemaext.ConstraintDefiner` exposes a local `DefinedConstraint` projection
of an owned table constraint. The projection retains its feature identity and
parent and states whether it owns an index of the same name. `Expressions`
carries SQL expressions for consumers that inspect column and routine references.
`DefinedConstraints` returns projections in identity order with independent
expression lists. Collections refuse changed identities and missing parents
with `ErrInvalidValue`. The zero collection returns no projections.

PostgreSQL source naming reserves these constraint names and backing index
names alongside common declarations. Quoted names retain their case and literal
dots. The accessor performs no I/O; a provider adapter captures its projection
with the decoded value.

`schemaext.SchemaNameHolder` is a value whose object holds its name in the
object namespace of its schema, beside the schema's tables and views; its
`HoldsSchemaName` answers for the object as it is and performs no I/O.
`schemaext.SchemaNames` returns the identities of those objects, each once, in
identity order, as values independent of the collection, and nil for the zero
collection. The caller filters by schema; `Schema.Defaulted` marks a schema the
target's default fills in. On SQL Server, where constraints share that
namespace, a constraint name Ptah derives passes over the names of the objects
the plan keeps, compared without regard to case; an object the plan drops is
dropped ahead of the constraint and does not count.

`featureplan.Request.Types` supplies desired and observed type identities and
references, including unchanged types and types owned by another provider.
`DeclarationRequest.Types` supplies the declared side during whole-schema
rendering. These records contain common data; a receiver needs no codec for
another owner's model. References retain their SQL spelling for the receiving
owner to interpret. Missing records do not establish absence or complete
inspection of a namespace.

The runtime preserves order and source spelling, refuses invalid or duplicate
type identities on either side, and copies each reference list for every
service call. A provider cannot mutate the caller's context or another
provider's batch. `DefinedType.Validate` checks the common kind and name;
`DefinedType.Clone` copies references without changing their order.

`difftypes.UserTypeVocabulary.Defined` carries the types the declaration's
owner objects define, such as a domain or a composite type, and
`UserTypeVocabularyOf` fills it, so a created table's column that names one is
qualified with the schema the type is declared in. A comparison reads an
owner's domain as a domain when it compares a column typed by one.

`schemaext.SchemaPlacement` is a value or a change that puts its object into a
named schema; a host that creates the schemas a plan or a render puts objects
into creates that one too, unless it is the connection's default. It is given
the object's identity, so an owner whose object takes the schema its identity
names, as a created domain does, answers from it.

`schemaext.SchemaInstallation` is an observed value of an object that belongs
to the whole database while the database installed it into one schema, as an
extension is. A host confined to one schema, such as a schema-scoped cleanup,
reasons only about the objects installed in that schema.

`schemaext.CapabilityProvider` is a value or a change whose object, once
created, provides capabilities; it is given the object's identity, which holds
what a value alone does not, such as an extension's name.
`schemaext.ProvidedByChanges` widens a set with what a list of changes
provides, and a rendered plan widens its target's capabilities with what the
changes it creates provide. `schemaext.ProvidedByObjects` does the same for a
collection of objects, and a whole-schema render widens its target's
capabilities with what the objects it declares provide.

`core/featureplan.DeclarationService` plans authored standalone objects, and
the named children of a declared table, for schema creation.
`Provider.Declarations` assigns desired model kinds and allowed operation kinds
to an owner. This service requires no observed or change codec:
an authored CREATE request does not claim that a live object was inspected and
found absent. Declared tables and common-step metadata provide dependency context.
Each service receives one isolated batch, and each `DeclarationPlan` preserves
the input identity and accounts for the operations that create it. The runtime
refuses duplicate objects, a child of a table the request does not declare,
unregistered kinds, missing receipts, and unaccounted operations before
returning a successful reply.

`DeclarationRuntime.DeclaresKind` identifies kinds with separate creation
steps. A whole-schema render schedules those children through their owners
against the common creation steps. Other children stay with their tables.
PostgreSQL exclusions use separate `ALTER TABLE ... ADD CONSTRAINT` steps so
equivalent definitions retain every declared name and comment.

`catalog.Index.ManagedBy` identifies the feature object that creates and
removes a backing index. Its zero value reports no feature ownership. The
catalog retains the index metadata; schema export describes the index through
its owner. Comparison leaves an owned index alone when the desired schema
declares no standalone index at that identity.

`DeclarationResult.Diagnostics` records completed refusals with optional object
indexes. Any refusal discards every operation and receipt; provider failures
discard the whole result. `DeclarationResult.Err(request)` preserves local schema
and capability error identities. Successful contributions still need scheduling
with the complete host graph. These local request types are not a wire protocol;
a process adapter maps common definitions to explicit protocol records.

`core/plangraph.Schedule` combines owner contributions into a deterministic
dependency order before rendering. Steps carry typed payloads, structured object
effects, transaction requirements, and conservative safety assessments. It refuses
missing steps, cycles, competing writers, unordered reads and writes, and
inconsistent declared lifecycles. A cycle's error names the steps of one cycle,
starting at its least step in owner and name order, so the text does not depend
on contribution order. Cancellation returns no partial plan.
Ordering preserves unknown effects and transaction requirements as unknown.
The scheduler copies metadata slices; payload ownership stays with the caller.
A step's `Placement` is a preference, never a dependency: among the steps ready
to run, `PlacementEarly` steps come first, so an owner keeps a step ahead of the
host's statements without depending on one of them.

`LifecycleDependencies` orders effects of different contributions on one
subject. A drop precedes a replacement creation. An early reader runs before
the drop, and other readers run after the creation. The same choice applies
to a single alteration. For a creation alone, readers run after it. For a drop
alone, readers run first. A host passes every contribution before rewrites
merge them. A pair the contributions already order is left to
`Schedule`.

`ScheduleRewritten` lets a target owner replace explicitly named host steps with
one contributed ordering unit. It transfers incoming and outgoing dependencies
to that unit before calling the same scheduler. Claims cannot overlap or name
steps outside the supplied host contribution. Each source needs a known object
footprint; its logical write actions must remain in the replacement. The owner
supplies the replacement's complete semantics, risk, and transaction assessment.
Combining steps does not establish transactional execution.

`featureplan.Request.Policy` is the operator's planning policy, as the planner
that builds the request received it in `planext.Options`: a table rebuild with
the words that ask for one (`planext.DefaultTableRebuildRequest` on the native
commands), online alteration, concurrent index builds and drops, and NOT NULL
without a backfill. It is a request, not a prediction: an owner without a
behavior plans as it would without it. The runtime copies it into each batch and
refuses an index subject that is not a named index, or one named twice in a
list, with `schemaext.ErrInvalidValue`.

`featureplan.Request.CommonSteps` exposes accepted common operations with their
identities, effects, and available column-addition operands. Each selected service
receives an independent snapshot. `Result.Rewrites` claims source steps by identity
and names a contributed replacement; the runtime validates and copies those claims,
and the host applies them to its complete graph. A refusal discards the claims.
`AlterTable` requests parent assessment even when no attached feature changed.

`CommonStep.CommonObject` is the operand of a step that changes a common object
beyond tables: a view, materialized view, sequence, role, membership, grant,
revocation or comment, as its AST node. It is nil for every other step.
`CommonStep.RenamedIndex` names the index a step renames in place on its
parent, as the table holds it and as the declaration names it; such a step
reads the parent, drops the held index name and creates the declared one. It
is nil for every other step.
Common AST operands are local data; process adapters must map them to an explicit
protocol schema instead of serializing Go AST structs.

An owner's changes contribute graph steps with table references and explicit
drop-before-add dependencies. Surrounding target-planner phases participate in
that order as batches; their object-level effects remain unspecified. Parent
rebuilds own their attached objects. A target planner orders the statements
inside its own phases; the graph orders owner steps against those phases as
whole batches.

`core/renderer.Service` renders a complete batch with a context and explicit
capabilities. `engine.New` freezes the caller's provider selection and rejects
conflicting target names or aliases. An empty runtime has no built-ins.
`Runtime.Render` propagates service failures and cancellation without partial
SQL. An accepted result sets `Complete` and contains one `Fragments` entry per
input node. A `renderer.Fragment` holds SQL text, a typed native operation, or
host-owned `Annotation` prose, exclusively. An annotation has no input references.
Empty SQL accounts for a node that emits nothing. SQL fragments
can contain several statements. `ExecutableUnits` preserves exact operation
boundaries and is required for native fragments. The boundary clones native
payloads and annotation text and refuses invalid clones.

`renderer.Comment`
prefixes every physical line when projecting annotation text into SQL comments.
`renderer.Annotation` positions notes before a unit or after the final unit;
`ValidateAnnotations` refuses unordered and out-of-range positions. Planner
execution units exclude notes, including trailing and annotation-only plans.

`Result.SQL()` joins SQL without adding separators and returns an error if any
fragment is native or the result is invalid. `Result.SQLFragments()` preserves
node boundaries and has the same refusal. Both return no prefix on failure.
`renderer.SQLFragments` wraps existing SQL text without parsing it. Persisting
native fragments requires the selected operation codec; default JSON encoding
refuses them. Use
`renderer.Render` to invoke a selected service and reject incomplete replies;
`Runtime.Render` applies the same check. Providers may work in process without
serialization. `engine/builtin.New` selects the bundled implementations.

`engine/builtin.Select` selects them one owner at a time, by the `Owner` constant
of the owner's package, such as `pgextension.Owner`. A selected owner comes whole:
its source readers, its codecs and its services on every target it serves. Most
readers live in internal packages, so a provider put together by hand from the
exported parts of a bundled owner can lack one; its Go directives are then
refused as unknown, as those of an owner that is not selected are. Only a directive
the frontend knows by name itself, such as `extension`, is passed over. Every
built-in target is registered, with the services of its own engine. An unknown
identity is refused with `engine.ErrInvalidRegistration`, and the error lists the
bundled ones. In a `feature/` package, `Codecs` returns every codec the owner
registers: those of its models, its changes and its operations.

`Request.Form` says which units the caller can use:

- `renderer.FormAny`, the zero value, takes SQL text and native operations, as
  a plan that runs through the owner that rendered it does.
- `renderer.FormText` takes SQL text only, for output a later run reads back
  as text. An owner refuses a change it performs only through a native call
  with an error wrapping `renderer.ErrNativeSQL`, and `renderer.Render`
  refuses a text reply that holds a native fragment the same way.
- `renderer.FormFile` takes the units of a migration file written in a format
  the engine declares: units whose preconditions hold on any database at the
  file's version, binding no identity of the planned database's objects. An
  owner refuses a change it cannot write that way with an error wrapping
  `renderer.ErrNoFileForm`, and an owner whose units bind no such identity
  renders it as `FormAny`.

The SQL functions of `migration/planner`,
`migration/safety`'s rendered assessment and the SQL migration file writers
render in `FormText`; the writer of a native migration file renders in
`FormFile`; `planner.GenerateSchemaDiffRenderedPlan` renders in `FormAny`.

A completed AST refusal sets `Complete` and returns `Diagnostics`, with no
fragments or omissions. Each diagnostic may identify its request node with a
zero-based `Input` index. The guard returns `BatchRefusalError`, preserving the
diagnostic data and exposing typed schema/capability errors with the caller's
input-node reference. Service errors mean rendering could not be performed.
An empty batch still requires completion; an empty reply is not success.

`Omissions` records declared properties the provider did not emit. These records
use the same validation and snapshot contract as whole-schema rendering.
Reporting is not necessarily exhaustive; an empty list does not prove lossless
rendering.

`migration/importer.WithRendering` supplies a renderer, canonical target name,
and capability snapshot for Liquibase typed changes. It accepts custom targets
and does not select a built-in provider. `Parser.Parse` and `Import` require a
caller context. Rendering failures, incomplete replies, and recorded omissions
refuse conversion before migration files are written. Cancellation is checked
before parsing, during rendering, and before directory emission. The native
import command selects the bundled renderer with its resolved release profile.
This replaces the implicit `WithDialect` and `WithDialectCapabilities` factories.

`core/renderer.SchemaService` lowers and renders a whole captured schema.
`Target.SchemaRendering` selects it independently of AST rendering. Requests
carry target facts and read-only schema data. Results set `Complete` and carry
ordered SQL fragments in `Statements`, with recorded `renderer.Omission` values.
The grouping preserves the provider's output and does not define transactions.
`SchemaRequest.DatabasePath` is the absolute path of the database a rendered
description was read from, such as `/local`. It is where the read was made,
not part of the schema: a YDB render names a grant on the database itself by
it and refuses that grant when it is empty, as it is for a declaration.

An empty `Capabilities` means the caller stated no target facts. A built-in
target then uses the dialect preset, in `SchemaRequest`, in `renderer.Request`
and in `schemavalidation.Request`, as `planext.Options` does for planning. A
provider receives the set unchanged.

A schema refusal is a completed reply with validation diagnostics and no SQL
or omissions. `renderer.RenderSchema` checks the reply and converts a refusal
into `SchemaRefusalError`, whose diagnostic data and typed schema/capability
errors remain available. Missing completion, malformed output, provider failure,
and cancellation return no output. In-process services use typed schema values;
transport adapters encode whole requests and diagnostic data, not Go errors.
The runtime applies declaration target scope, then checks model codecs before
invoking the selected schema renderer. Excluded declarations require no codec
for this target. Validation uses the same ordering.

`Runtime.ResolveTarget` returns a `schemaext.TargetSelection` containing the
canonical name and every alias registered for it. Unregistered targets are
errors. The snapshot owns its names and contains no services or capabilities.
`schemamodel.ScopeToTarget` and `OmissionsForTarget` require this resolved value
and reject its zero value. An empty declaration scope includes every resolved
target; a nonempty scope matches only registered names, ignoring ASCII case
and surrounding whitespace. Built-in registration takes every accepted name,
including transport aliases, from the built-in dialect descriptors: the ones
the process dialect registry starts with.

Typed declarations can scope objects to custom registered targets. Go annotation
and YAML scope parsing still accept only built-in names. Those source frontends
do not yet expose custom-target registration.

Native rendering, inspection reports, dev-schema materialization, agent schema
gates, and the schema census use this selection. An agent gate reports completed
schema refusals as findings and service failures as errors. Both census surfaces
accept an explicit runtime and discard the measurement on operational failure,
including a failure after earlier cells completed. A registry's
`schemaext.UnknownCodecError` counts as a declaration refusal because the registry
cannot dispatch that model. A callback error wrapping `ErrUnknownCodec` alone
does not establish this receipt and stops the measurement.

`core/schemavalidation.Service` validates a whole captured schema in one
contextual call. `Target.Validation` selects the service explicitly. Requests
carry the target, capabilities, identifier semantics, and `NoSkipped` policy.
Schema values are read-only; validation neither loads source documents nor
inspects a server. `schemavalidation.Validate` copies the outer schema and fact
maps, validates the reply, and discards diagnostics on errors or cancellation.
Nested schema values remain read-only under the service contract.

A completed reply sets `Complete` even when there are no findings. Diagnostics
classify invalid schemas, unsupported features, and omitted declarations.
`Result.Err(target)` returns `schemavalidation.RefusalError` for a nonempty
completed report. Its accessors retain an independent diagnostic snapshot;
`errors.Is` and `errors.As` still expose the schema and capability causes.
Its text names the declaration each diagnostic refuses, as
`table "items": <message>`, unless the message holds the object exactly, in the
same case and as a whole word.
An absent completion receipt or malformed diagnostic returns `ErrInvalidResult`
without a refusal receipt. A service failure remains an error, even when it wraps
a schema or capability sentinel. The runtime checks selected model codecs before dispatch.
A missing validator never selects built-in validation implicitly.

`migration/safety.AssessRendered` and `AssessRenderedWithCapabilities` require
the caller's context and a `safety.RenderingRuntime`: the selected
`renderer.Service`, and the owners' judgment of what it renders. Assessment
units render in one batch, and the target's owner judges every rendered
statement in one call more. Fragments retain the source operation for each SQL
statement, including null-fill and narrowing-type checks. An extension's risk
applies to all statements in its fragment; unknown effects continue to require
manual review. Generation and checkpoints use the selected renderer for safety,
forward SQL, and rollback SQL.

`migration/safety.AssessSQL` classifies a batch of statements with a
`safety.Runtime`. The target's splitter judges the statements only its owner
recognizes, as `lintext.FactSafetyEffect`; with no target every annotator
judges them, the most severe impact wins, and a statement an owner declined is
`Destructive`. Every other statement is read by its words. On a target whose
text is T-SQL, every statement the server runs from the text is read, the
statements of a block, an `IF` and a `WHILE` included, and text whose statement
boundaries cannot be found is `Destructive`. This changes the Go API; pre-v1, so
no compatibility is owed.

Each assessment `AssessSQL` returns names its statement's object in `Subject`,
read from the statement's leading words, and is empty for text that holds
several statements. `migration/safety.StatementTargets` reads each statement
of a text the same way into a `StatementTarget`: the uppercased words before the
object's name with their modifiers (`CREATE UNIQUE INDEX CONCURRENTLY`), the
name's parts without quotes, and for an ALTER the head of each clause after the
name (`ADD COLUMN body TEXT`). It stops a clause before a literal, so it reads
no value. An engine with no descriptor is read with the default lexer rather
than refused, where `AssessSQL` returns `ErrUnsupportedDialect`.

All `migration/planner.GenerateSchemaDiff*` functions and `Planner.GenerateMigrationAST`
require the caller's context and selected runtime. AST planning consumes
`featureplan.Runtime`. SQL planning consumes `planner.Runtime`, which adds
rendering to feature planning and local codecs. `engine.SchemaRuntime` adds schema
comparison, validation, and whole-schema rendering for workflows that use all these stages. Nil runtimes are refused even
for empty changes. The same context reaches selected planning and rendering;
errors or cancellation expose no AST or SQL prefix. This changes the Go API;
pre-v1, so no compatibility is owed.

`schemaext.DatabaseContext` separates the selected database from the root used
for authored absolute references. `Target.DatabaseContext` resolves an opaque
address without opening it. `Provider.ContextBindings` assigns each target and
owned model kind to one `ValueContextService`; `Runtime.BindValueContexts`
snapshots the complete ordered input before dispatch and returns no partial
batch. Model identity and target scopes stay unchanged. A bound value refuses
another context. `engine.SchemaRuntime` includes these services so source loads
can bind before scope selection and dependency collection. Implementations
update directly; pre-v1, so compatibility with an incomplete runtime is not owed.

`ValueContextRequest.From` names the context a desired value is bound to when
the batch moves it to `Context`; an owner that names `From`'s database becomes
relative, and the payload is kept. The target binds a moved value again under
`Context`, so its references are read against `Context`'s `SourceDatabase`,
which may be another root. The runtime refuses a move of an observation before
dispatch. A rehearsal moves the target's values into its dev realm this way,
and `schema diff` moves the values of a `--to` side read from a database to
the context of the `--from` side's read.

`Provider.Conversions` assigns each target and feature kind to one conversion
service. The provider must own the desired and observed codecs for that kind.
`Runtime.ConvertFeatures` batches values by registration and preserves their
original order. A missing handler, malformed reply, service failure, or canceled
context returns no converted values. A codec alone cannot supply a conversion.

`Provider.Comparisons` assigns named object kinds and change codecs to a batched
comparison service. `Runtime.CompareObjects` validates both source states and
the complete reply. It rejects lost declarations, unrelated changes, and child
operations already owned by a parent transition. A reply includes effective
desired objects for table captures and structured diagnostics for undecided
changes. A completed reply sets `Complete`, including when it has no changes.
Provider failures and cancellation return no partial result. An enrolled kind
with unrepresentable source-wide state requires a selected comparer even without
values. A source-wide uninspected namespace makes no claim about applicability
to the selected target; its knowledge remains unchanged without a handler.
Concrete values, explicit defaults, and subject limitations require a handler.

The runtime refuses an object below a table its own side does not hold.
`ObjectComparison.OutlivesParent` relaxes that for the current side only: it
declares that the target keeps an object of the registration's kinds when its
table is dropped, bound to the table's name, as ClickHouse keeps a row policy.
The service then receives such an object, or a coverage record for one, and
its change or diagnostic for it is the object's own rather than part of a
table's transition, including where the plan creates a table of that name.
`Runtime.OutlivesParent` answers whether a registration declares it.

`difftypes.SchemaDiff.FeatureChanges` carries such a change apart from any
table entry only for a kind the runtime answers true for, and the table's
creation leaves the object out. A change of any other kind below a table the
database does not hold joins the declared table's entry, and the comparison
refuses it when no table of the name is declared. A declared object still needs
its declared table.

`Provider.FacetComparisons` assigns attached model kinds and their change codecs
to a contextual comparison service. Each registration must declare its common
object kinds in `OwnerKinds`. The runtime captures that list and sends only those
owners, including owners without concrete facet values. Values and subject
coverage attached to the wrong kind fail before any comparison service runs.
`Runtime.CompareFacets` uses the common owner's identity and lifecycle. Several models may attach to one owner, but a
model cannot also be registered as a named object on the same target. Replies
must set `Complete`, retain explicit declarations, and preserve source knowledge.
A change requires declared intent and observed state; an explicit subject limit
takes priority over a partial concrete value. Parent creation and removal own
their attached state, so they cannot also produce separate facet changes.

`DesiredConstraints` and `CurrentConstraints` carry `schemaext.ConstraintContext`
values for each source side. A context supplies the constraint kind and local
columns in key order. Providers can compare a setting that selects columns
against the complete key without querying the database. Missing context means
the definition is unknown. It does not mean the key has no columns. The runtime
validates each context against its common owner and source side, then gives
each service independent snapshots for its declared `OwnerKinds`. The migration
comparator captures these definitions even when a constraint has no facet value.

Facet providers check `FacetComparisonRequest.Includes` for each model and
common owner. A source binding can exclude one model while retaining another
on the same owner. Excluded values are removed before codec checks; their
bindings survive repeated projection. Whole-schema validation and rendering
check the remaining model identities without changing source coverage; later
comparison still uses that coverage for owners without an exclusion. The runtime suppresses the corresponding
observed values during comparison and refuses changes, adopted values, or
undecided diagnostics for excluded pairs. A captured parent observation still
retains its actual settings for rebuild and reversal.

`Runtime.CompareFeatures` joins named-object and facet comparison. It validates
both input surfaces before dispatch and returns no result if either fails.
Installing a provider never enrolls its models in a captured source. The
migration comparator consumes this combined service through
`schemapreparation.Runtime`. It captures facets of tables, columns, indexes,
primary keys, named constraints, materialized views, and routines. Effective
desired settings are applied before common table captures. Index identities
follow the selected table or schema namespace; other named constraints are
scoped to their table. Table-owned changes attach to the table diff;
schema-scoped index changes use the schema diff.

Preparation, CREATE prediction, and reverse projection preserve named constraint facets under the same identity.
A single-column foreign key or unique constraint with facets stays a constraint
when converted to a declaration; column shorthand cannot carry its settings.
Other attachment points refuse because their comparison identity capture is not
implemented. A successful runtime reply sets `Complete`;
undecided diagnostics remain distinct from operational failures.

`ComparisonRequest.Requests` carries `schemaext.ChangeRequest` values: changes
the caller asks for that no comparison can find, such as a new value for an
object whose value the server never returns. A request belongs to one
comparison and to neither schema state. An `ObjectComparison` lists the
`Actions` it accepts; the runtime sends each request to the owner of its
subject's named-object kind, in subject and action order, and refuses a
request no owner accepts, a duplicate, and one naming a facet model before any
service runs. `config.CompareOptions.FeatureRequests` is how a migration
comparison receives them.

A request may name its object as the operator wrote it instead, in
`ChangeRequest.Written`, for an owner to read with its own rules: the
`--rotate-secret` path does. `schemaext.WrittenRequests` builds them. The
runtime offers a written request to every owner on the target that accepts its
action, and an owner that reads the spelling answers it once in
`ObjectComparisonResult.Resolved` with the desired object it names. The runtime
refuses, naming the spelling, a written request no owner reads
(`ptaherr.ErrUnsupportedFeature`) and one two owners read
(`schemaext.ErrInvalidValue`), and refuses a resolution of a request that names
its subject or of an object the owner's batch does not hold as desired.
`Resolved` indexes the caller's request list.

An owner counts the objects it compared in `ObjectComparisonResult.Counts`, one
`schemaext.ObjectCount` per change kind: the objects both sides hold, and how
many of its changes add or remove an object, since a change carries no
direction a caller could read. The runtime refuses a count its changes
contradict, a kind the service does not own and a kind counted twice. It sums
the owners of a kind and leaves the kind out when one owner that ran did not
count it. A facet owner counts the objects its settings stand for in
`FacetComparisonResult.Counts`, under the same rules: the row-level security
owner counts a table with `ENABLE` or `FORCE` on. `ComparisonResult.Counts`
carries the object and facet counts together, a schema diff carries them in
`SchemaDiff.FeatureCounts`, and `safety.Inventory` reports each counted kind
under its change kind.

A comparison returns each explicit declaration as the source made it. The one
exception is `schemaext.CompletedDeclaration`: an owner whose declaration leaves
a part open, such as a ClickHouse security clause that names no account, may
return it with that part filled in from the current state. A plan that writes
the object again then keeps what the source did not decide.

Before table preparation, comparison binds table and index coverage claims to the
same identifier semantics and default database as their common owners. Explicit schemas
remain explicit. Binding preserves source knowledge, refuses identity collisions,
and leaves the source snapshots unchanged.

`Provider.Reversals` assigns each target and change kind to its codec owner.
`Runtime.ReverseChanges` validates the complete input before dispatching one
batch per registered service. Each reply preserves its subject and change kind,
reconstructs its directional operands, and describes its strategy and recovery
limits. Missing handlers, invalid replies, errors, and cancellation return no
partial result. Callers must retain and report the limits with the plan. A
reply with no change value says the reverse direction runs no statement, as
for a value nothing can read back; it keeps its subject, must state at least one
limitation, and a host publishes no reverse change for it.

`Reversal.ForwardState` carries complete typed values for the state left by each
accepted forward change. It distinguishes named objects from attached facets;
a nil value establishes absence. The runtime checks model ownership and rejects
competing projections. A host applies these values to its prior capture and
preserves unlisted siblings. It must not replace the capture with the requested
schema, because a diff policy may have excluded some requested changes.
`Registry.ProjectObjects` and `Registry.ProjectFacets` apply these predictions
to captured objects and attached settings. They update affected subjects while
retaining unrelated values and source knowledge limits. Facet replacement keeps
its target binding. Removal drops that binding; excluded facets cannot be
projected. Both operations refuse unreadable prior state and never enroll a kind
merely because the runtime gained its codec.

`schemaext.ReversalRuntime` is the narrow contract for this stage. A predicted
post-forward operand is not inspection evidence. `ErrIrreversible` means the
owner cannot restore the prior schema definition; recoverable definitions with
unrecoverable data carry explicit limitations instead.

`Target.Constraints` selects a `schemaprojection.ConstraintService` for common
constraint side effects. `Runtime.ProjectConstraints` gives that owner independent
captures before and after accepted intrinsic changes. It validates the transition
operands, preserves the target's identifier semantics, and rejects malformed or
misowned replies. A result contains complete table state or an explicit unavailable
reason. Missing support never means that constraints leave indexes unchanged.
`ConstraintResult.Validate` checks this outcome contract for custom runtime
implementations too; the generator refuses missing or conflicting outcomes.

`dialect/postgres/pgproject.Constraints` projects PostgreSQL primary and unique
backing indexes, column key flags, and foreign-key defaults. It retains unrelated
indexes. Partition descendants, exclusion-index expressions, and an uncaptured
server-generated NOT NULL name require further projection evidence. Other targets
need their own selected service; PostgreSQL behavior is not inherited by aliases
for different engines.

`dialect/mssql/mssqlreverse.Constraints` is the SQL Server service. A SQL Server
read holds a key without its backing index, and SQL Server keeps a key's columns
NOT NULL with or without it, so a key, foreign key or CHECK change leaves the
rest of the table as the request states it. A constraint that carries facets is
reported unavailable.

`Provider.Reporting` assigns inventory labels and count metrics to the owner of
each model representation. `Runtime.ReportFeatures` validates and snapshots the
whole request before calling one service per registration. It preserves value
order and rejects undeclared metrics, negative counts, and partial replies.
Metadata is frozen at registration. Distinct models may contribute to the same
metric when its name and help agree. The schema statistics sum their counts and
publish one metric. Conflicting definitions and repeated names within one model
are refused. Errors or cancellation discard the report.

Reporting needs model ownership, not a target registration. Its optional target
is source context, so an export from Go declarations can report omitted values
without choosing a database. `schemaext.ReportingRuntime` supplies this stage;
`schemaext.ModelRuntime` supplies codecs without requiring unrelated services.
Counts describe captured values. A zero count does not establish inspected
absence.

Schema conversion passes named objects and every attached facet through this
service. `Registry.ConvertCoverage` preserves source knowledge while selecting
the destination model definitions. It does not enroll additional kinds or turn
unknown state into absence. An unresolved default request cannot become an
observation. If common-object conversion removes the envelope carrying a facet,
the conversion refuses rather than omitting the facet.

`core/schemaext` defines namespaced feature identities, immutable data
collections, positive source coverage, explicit codecs, and operation effects.
`IdentifierValue.IdentifierNames` exposes unquoted catalog names from owned
values. Live comparison resolves names from active facets through the target
catalog before dispatching facet comparison. Excluded facets contribute none.

`Facets` holds one typed value per kind; `Objects` holds individually named
values with structured references. Insertions and lookups clone values.
Duplicate kinds or object identities and nil payloads are errors. `Value.Equal`
compares local representations; target-aware comparison resolves defaults and
inspection limits separately. `OwnedCoverage` enrolls one model in a source's
coverage claim from its owner's codecs alone, so a runtime that registers more
models later cannot widen a claim already captured.

`DecodeObject` decodes one strict JSON object for a codec: it refuses a key
outside the `ObjectShape`, spelled exactly, so a key in another letter case
that `encoding/json` would match to a struct field is refused too. It also
refuses a null where the shape allows none, an empty value under a `NonEmpty`
key, which an `omitempty` encoder never writes, a missing required key, a
duplicate key, and a value that is not an object. A refusal wraps
`ErrInvalidValue` and names the first offending key in sorted order.
`ValidText` refuses invalid UTF-8 and a NUL byte, which a statement or a
catalog cannot carry faithfully.

`ModelCodec` builds the codec of a payload whose wire form is its Go value as
`encoding/json` writes it, from the owner's shape check, validator and
canonical form: a model value, a change or an operation. A model value clones
itself; another payload names its clone function. Cloning, encoding and
decoding validate first, and every refusal is an `InvalidModelError` of the
codec's kind and representation; one the validator already typed is returned
unchanged.

`engine.Provider.Relations` assigns dependency discovery by target, model kind,
and source representation. `runtime.CaptureRelations` validates a complete
`schemaext.RelationRequest` before dispatching one batch per owner. Each concrete
value has an ordered receipt. Missing handlers, malformed receipts, errors, and
cancellation return no snapshot. A receipt can explicitly report unresolved
references; source coverage remains unchanged. `runtime.RelationKinds` names the
kinds that have relation discovery for a target and representation, so a caller
can ask about those values only.

A `schemaext.ValueRelations` receipt says how a value relates to tables in three
ways, and its declaration lists them side by side. A child names its table as
its identity's parent. A `Dependencies` entry is an object the value references,
which the server refuses to drop while the value references it. `Attachment` is
the one table the value hangs off without being its child: the server drops the
value with it, a scope keeps or leaves the value with it, and the value's owner
plans its changes alone, as for a SQL Server extended property. A receipt that
gives an attachment to a child or a facet, names something other than a table,
or repeats a dependency is refused.

`RelationReader` is implemented by a captured value whose stored definition
reads relations by name, as a PostgreSQL row-security policy's expressions do.
A host that plans `DROP ... CASCADE` of a relation asks each captured value
whether the drop takes it along, without knowing its model.
`ReadsRelation(relation)` answers with nothing known about the session, so an
unqualified name may be in any schema.

A value that also implements
`RelationReaderInSchema` is asked through `ReadsRelationIn(reader, relation,
semantics)` with the `identifier.Semantics` of the session that read it: a
relation named without a schema is in `DefaultSchema`, and a name written
without one in the definition may be in any schema of `SearchPath`; any other
reader is asked `ReadsRelation`. Both tests are syntactic and err toward
reading the relation, which keeps the value: known semantics turn an answer to
false only where the definition names the relation's name somewhere the
relation is not.

`RelationSnapshot.CaptureRelated` captures the connected feature context around
structured object references. It retains each multi-table object once, with its
complete definition, and includes other values sharing its dependencies.
Exclusive table ownership comes from the object identity; facet ownership comes
from its location. Unknown namespaces or unresolved references return
`ErrIncompleteRelations`, even when some definitions are known. Runtime growth
does not enroll an older source in a new model. Returned references establish
neither the existence of their targets nor permission to expand user scope.

Built-in scope selection uses these contracts. Before `--include`,
`--exclude` or `--schema` narrows a comparison or an inspection, it captures
the tables each standalone feature object binds on either side. An object is
kept whole when the scope holds every table it binds and left out when it holds
none. A scope that would split one is refused, naming the tables on each side,
since comparing the object would change bindings outside the scope. A kind the
scope selects by its own name keeps that selection; for it the tables decide
only the refusal of a split.

`core/selectext` is how an owner tells a scope to name its objects. A
`Selection` states, as data, the selector type that names an object of one
kind (`topic` in `*[type=topic]`), how a selector reads its name, whether
excluding it excludes a table of its name (`Relation`), and the `Fields` an
exclusion may subtract from it. A name is read in its schema (`InSchema`), as
a database-wide name (`DatabaseWide`), or by whether the object has a schema
(`SchemaOrDatabase`), where one without is on the database and no schema
selects or removes it; `Selection.ByNameAlone` answers which. What only the owner can compute is one batched
`Service.SelectObjects` call for each side: it returns the kept objects with
the requested fields cleared, and the objects the kept ones require, such as
the resource pool a kept classifier routes to, which a scope keeps and an
exclusion ignores.

An owner's object whose identity has a parent, such as a row-security policy,
belongs to that table and is named through it, as an index is: an exclusion
matches `table.object` and `schema.table.object`, and an include keeps the
object with its table.

`Selection.OutlivesTable` says that the server keeps such an object when its
table is dropped, as ClickHouse keeps a row policy. A cleanup that drops the
table refuses an exclusion of every other object of a table, which it would
lose.

`Selection.Aliases` are further selector types that name an object the way its
type does, for an object that is also one of a common type under its own name:
a PostgreSQL exclusion constraint is a `constraint`, and the index that
enforces it carries its name, so `index` names it too. `Selection.Types`
returns the type and then its aliases.

`engine.Provider.Selections` registers an `Extension`, and
`engine.Runtime.Selections` returns the frozen `Set`, ordered by selector type
then model kind. `Set.ForType` returns every model named by a selector type,
as its type or an alias, ordered by model kind.
Models may share a type when its naming, relation behavior, and fields agree.
A selector applies to every matching model; field clearing stays with each
model's owner. Returned selections and field lists are independent copies.
Conflicting definitions and duplicate model registrations are refused.

`SchemaWide` describes state applying throughout an explicit schema, or globally
when the schema is empty. It has no selector type, field selectors, or relation
marker. Its `Extension.Scopes` service receives one `ScopeRequest` per owner
and comparison side. `DescribeScopes` reports each object and coverage subject
with its schema and decoded named roles. The model kind routes coverage even
when its subject has a different identity kind. Complete replies name every
requested subject exactly once; malformed replies and cancellation return no
partial result. Requests and returned role lists are independent snapshots.
A retained object retains its declared schema and roles. Unknown coverage without
a value remains diagnostic and retains no declarations.

`Extension.Baseline` subtracts a dev database's starting-point state in one
contextual batch. Owners can subtract individual rights within an ACL. Other
objects are selected as a whole by identity. `Extension.Additive` selects the
additions inside changes of its registered `ChangeKinds`; schema tests use this
to retain grants while leaving revocations out. The registering provider owns
each change codec. Without that service, `StateRemoval` decides whether the
whole change is omitted. Both services return a decision for every input in
order. Missing decisions, changed identities, invalid payloads, and cancellation
return errors and no partial result. Inputs and outputs are independent snapshots.

`engine.SchemaRuntime` includes `selectext.Runtime`. The zero set is refused
with `selectext.ErrUnselected`, and `selectext.None` names the common objects
alone. `tssource.Selections`
names a continuous aggregate, and `synonym.Selections` a synonym, whose
comment an exclusion may subtract.

Built-in comparison uses them too. Once the plan is known, it refuses one that
drops a table, a column or a function a standalone object of the effective
desired feature state still binds, and one that drops or replaces any function
while an object's owner could not list every reference. The effective state
counts unchanged objects and observed ones the description could not express,
so dropping a table never removes another object's binding silently: the
declaration removes the binding, which the owner plans, or the comparison
refuses. Functions count only on a target whose plans write routines.

The external-provider fixture checks the public path without built-in
providers. It builds as a module of its own, imports only packages this ledger
lists under Stable Embedder API, and links no package under `engine/builtin`,
`dialect` or `feature`. Process adapters must map model values and references
into explicit records; implicit JSON encoding of a relation value or snapshot is
refused.

`ChangeValue` implementations that also implement `OwnerReplacement` report
whether applying them requires replacing the common owner; `ReplacesOwner`
answers false for a value that does not. The migration comparator honors it
for materialized views and routines, which it can replace, and for a native
object that stands below no table where a planning service of the target plans
the change's kind (`Runtime.PlansChange`), because that service writes the
replacement. It refuses it with `ptaherr.ErrUnsupportedFeature` on a table, an
index of a table (the host's `index` kind), and a native object below a table.

A planning service that replaces a native object plans a drop and a creation of
the subject, the drop ordered first, or one step that alters the subject in
place of both; a schedule that creates the subject before it drops it is
refused with `ptaherr.ErrInvalidSchemaDiff`. The service also plans the
creation again of every object its drop removes with the subject, such as an
index it names by its collection, or refuses the change: the host sees such an
object as one standing on its own, not as part of the subject.

A `ChangeValue` that also implements `StateRemoval` says whether applying it
takes state away from the database: it drops an object, or turns off a
setting the database had on. The owner whose change can remove state must
implement it, because only the owner knows; a change that never removes
state may leave it out. Silence reads as "removes nothing": `RemovesState`
answers false for a value that does not implement it, so an additive apply
such as `migration/dbtest` keeps that change. It leaves out a change that
takes state away, and applies one whose owner says it does not even beside no
structural change.

A table facet value that also implements `TableDefinition` and reports true
defines what its table is, rather than adding a setting to an ordinary one:
the owner's declaration, not a column list, recreates the table.
`DefiningKind` names the kind of such a value in a table's facets. The
migration comparator compares no columns of a table either side defines this
way, and removes a live one only when `PlansDefinedTableRemoval` says the
desired coverage describes the defining kind for the table, `Complete` or
`Absent`; any other answer, a kind the source never enrolled included, keeps
it. A SQLite virtual table is the first such kind.

`Facets.WithTargetScope` binds a value to target names from its source.
`ForTarget` uses an explicit `TargetSelection`, including its registered aliases.
An excluded value retains its binding without its payload. `Kinds` and `Len`
describe concrete values; `DeclaredKinds` includes exclusions, and `IsZero`
remains false when an exclusion is present. Reproject the source declaration
when selecting a target that needs a previously excluded value.

`Object.Targets` binds an object to target names from its source in the same
way. A collection normalizes and sorts the names, and the binding travels with
the object through every collection it is copied into. `Objects.ForTarget`
keeps an unrestricted object and one whose binding names the target, and
leaves the others out. It keeps no record of them, because an object is named:
`schemamodel.OmissionsForTarget` reports each one with its identity in
`ScopedObject.Ref`, and the comparison suppresses the observed object of that
identity, bound to the connection's identifiers, so an exclusion is never read
as a drop. `HasTargetScopes` reports whether any object is bound, and
`Objects.Equal` ignores bindings, as `Facets.Equal` does.

Built-in schema rendering and direct AST rendering resolve facet scopes before
checking support. An excluded table facet contributes no SQL; its source
binding remains available in the captured model. Included unknown facets are
refused, as is rendering a captured exclusion on a target that needs its value.
Go annotation export refuses facet bindings it cannot preserve, including
bindings whose payload was excluded.

`EncodeObjects` and `DecodeObjects` carry an object's binding in
`EncodedObject.Targets`. `EncodeFacets` and `DecodeFacets` carry `EncodedFacet`
records with separate host-owned target bindings and owner-defined payload
envelopes. An excluded
record has no payload and needs no model codec. `SnapshotFacets` and common
schema conversion preserve bindings; ordinary value replacement does too.
Changing a value's target scope does not change its local semantic equality.

`EncodeChanges` and `DecodeChanges` carry `ChangeRecord` values as
`EncodedChange` records: the structured subject beside an envelope that names
the owner, the namespaced change kind, the change representation and the codec
version. A kind without a change codec in the registry returns an
`UnknownCodecError` naming it; an envelope recorded under another
representation wraps `ErrInvalidValue`, and a different owner, version or
definition wraps `ErrIncompatibleCodec`. Either direction returns no partial
batch. Ptah's own diff and drift JSON documents write owner changes this way.

`Coverage` records the model definitions a source actually describes. Its zero
value is uninspected. Registering another provider cannot make an older source
authoritative over that provider's objects. Subject claims distinguish explicit
absence, requested defaults, complete inspection, and unrepresentable state.

`KindCoverage.Knowledge` is an immutable `KnowledgeDomain`. `GlobalKnowledge`
states an unrestricted claim. `NewScopedKnowledge` records an outside claim and
bounded `NamespaceKnowledge` regions. `NamespaceScope` selects target names,
database, catalog, schema, and whole namespace path components. `SubjectKinds`
limits identity kinds, `Parent` limits a column's owning table, and `PathExact`
requires the whole path to match. `SchemaSubtree` extends `Schema` to every
schema nested below it under `SchemaSeparator`, the one character the target
separates nested schemas with, which `identifier.Semantics.SchemaSeparator`
carries for an executable provider's engine; the empty root schema then covers
every schema. A nil qualifier
is unrestricted; a present empty qualifier matches only the empty component.
Source spelling is preserved; matching uses owner-normalized components.

Call `Coverage.ForTarget` before looking up claims for a selected engine.
`Coverage.Lookup` gives explicit subject and parent claims priority over namespace
regions. Overlapping regions combine conservatively. `Coverage.Merge` intersects
source knowledge point by point, so disjoint complete regions cannot establish
complete coverage together. A merged subject claim must hold across every
retained target name. Knowledge from another engine cannot complete that claim.
`Unscoped` reports a conservative global claim;
`IsUninspected` checks every captured claim, including bounded regions.

Coverage documents and `ptah:feature-coverage` headers use format 2. They preserve
namespace boundaries through encoding and representation conversion and refuse
scalar knowledge records. Source formats that only carry global limits refuse
bounded domains. `KnowledgeDomain.MapScopes` transforms every region while
retaining its knowledge and independent source. It can split a region but
refuses an erased region or a partial result. Inputs and results are copied.
The caller must use the same identity rules for regions and explicit subjects.

Common identity binding projects the selected target, then binds typed relative
namespace regions together with their subjects. Table parents, index namespaces,
routine schemas, and connection defaults follow the same builders on both paths.
Qualified native regions keep their database and path components. Ambiguous
regions without sufficient subject kinds or identity bounds remain refused.

`Coverage.SelectSubjects` projects explicit subject and parent records while
retaining the source's kind-wide knowledge. Apply the same projection to schema
objects: deleting an override alone makes lookups fall back to kind-wide knowledge.
Table selection carries retained feature children and their coverage together.

Providers supply versioned `Codec` descriptors through `Provider.Codecs`.
`Runtime.Codecs` returns the frozen registry. Its context-aware batch methods
refuse unknown kinds, changed definitions, and incompatible versions without
partial results. Wire identity uses the provider, semantic kind, representation,
version, and definition hash; Go package names are absent. A codec registration
does not establish target support. `Clone`, `Encode`, and `Canonical` remain
pure local operations. `Codec.Decode` is local too. `Canonical` leaves out what
depends on the account that captured the value, and `Registry.Fingerprint`
leaves out a value whose canonical form is JSON null.

An external owner instead
registers `Provider.ModelDecoder`, or one shared `OwnedCodec.BatchDecoder`
when constructing a registry directly, and leaves `Codec.Decode` unset.
`Registry.Decode` checks every envelope before dispatch and invokes each owner
once across its kinds and representations. The owner returns the complete
ordered batch; errors, cancellation, or invalid results return no prefix.
Registration snapshots the decoder callback. Resolved values retain no process
client, so copying, comparison, encoding, and fingerprints work after shutdown.
Loading external serialized values requires the selected owner again; persisted
bytes cannot supply their own trusted semantic projection.

`Fingerprint` uses owner-defined canonical ordering, retaining ordered lists;
it does not decide semantic equality. Default JSON serialization of feature
collections is refused so callers cannot lose concrete payload types. A
`catalog.Database` that holds such a collection is refused with it: the type is
not a storage format, and no function encodes the whole value.

`dialect/clickhouse/chschema` owns the ClickHouse table-settings model and its
versioned codecs. A desired setting distinguishes an unmanaged omission, a
request for the target default, and an explicit value. An explicit empty value
remains distinct from a default request. An observation requires every clause,
including empty optional values, and may carry `ReplicaDefaults`, a server fact
with no declared counterpart. Sorting and primary keys stay separate even
when their expressions agree. Codecs preserve expression text and order.

Register `chschema.Codecs()` with the selected provider to encode table facets.
`ObservedTable.Desired` makes every property explicit; `DesiredTable.Observed`
refuses unresolved settings. This projection records a prediction, not a new
database observation. Invalid model values return `schemaext.InvalidModelError`,
which identifies the kind and representation and wraps `ErrInvalidValue`.

`chschema.IndexCodecs()` handles data-skipping facets under `IndexKind`.
`DesiredIndex` retains type and granularity intent; key expressions remain in
the common index parts.
`ObservedIndex` requires a nonempty type and positive granularity. Integer
values retain their full precision through the codecs. `ObservedIndex.Desired`
makes settings explicit, while `DesiredIndex.Observed` refuses unresolved
settings. Null, duplicate or unknown fields, and invalid intent are refused.
`ValidateDesiredIndex` also refuses an explicit type that names a PostgreSQL or
MySQL access method, such as `GIN` or `BTREE`, as an invalid model value,
because no ClickHouse server accepts one. Registering these codecs establishes model understanding without granting
target support or inspection completeness.

The bundled runtime registers the table and skipping-index models with their
source properties, preparation, conversion, comparison, planning, reversal, and
reporting.
Programmatically supplied desired facets render through the schema API and new
table migration plans with their reverse DROP plans. A typed facet and storage
overrides on the same table are refused together, including empty overrides.
Other targets and non-table
attachment points refuse active ClickHouse table facets.

Existing-table comparison needs complete captured typed settings. The bundled
reader supplies them with subject-level coverage. Keys compare without their
outer grouping, and table settings compare as a set of `name = value` entries
in which `index_granularity` that only the current table names is no
difference. A Replicated MergeTree engine declared without its Keeper path and
replica name equals the table's engine when the table names the path and
replica of `ObservedTable.ReplicaDefaults`, the server's defaults the bundled
reader records for a replicated table. Without them engines compare as
written.

`chplan.Service` plans changes to the sorting key, sampling key, TTL rules and
settings of a MergeTree table in place and assesses storage dependencies before
common column changes. Column additions the new clauses need precede the
change; removal of a column only the prior clauses use follows it. Removing or
modifying a column the table's storage uses after the change is refused.

When the sorting key gains an expression, the result claims every common column
addition of the table through `featureplan.Result.Rewrites`, because ClickHouse
adds to the key only columns the same `ALTER TABLE` adds; the claim needs each
addition's `CommonStep.AddedColumn`. A change to the engine, `PARTITION BY` or
`PRIMARY KEY`, a sorting key that is not reachable in place, a sampling key
outside the primary key, and a change to a setting ClickHouse fixes at creation
are refused by name with `ptaherr.ErrUnsupportedFeature`. Missing observations
and coverage remain unknown and prevent planning.

`chast.AlterStorage` carries both complete storage operands and the columns it
adds with a new sorting key, as `chast.Column` values. Its codec and `chrender`
handler refuse a transition the planner would refuse and render every changed
clause, so the operation cannot acknowledge a change it does not make. Use it
inside `ast.ExtensionAlterOperation` with an `ast.AlterTableNode` parent. An
empty desired TTL removes the rule; whitespace-only rules are invalid.
Non-owning targets refuse the payload without returning partial SQL.

`Effect`
reports a behavioral change, or a destructive one when an engine that merges
rows by its sorting key loses a key expression. Setting or changing a table
TTL is also destructive unless every rule only moves or recompresses rows.
The planner contributes explicit
object effects and requires execution outside a transaction. Its result must
join the host's complete graph before execution.

`chast.AddSkippingIndex` carries the index name, SQL expression, type, and
unsigned 64-bit index granularity. Its explicit codec and `chrender` handler
work without the bundled runtime. Use the same ALTER envelope and parent as TTL
operations.
`Validate` holds a type to `chschema.ValidateDesiredIndex`.
`DeclaredFacets` returns the operation's settings as a `chschema.DesiredIndex`
facet bound to the clickhouse target, stating what the operation renders: an
empty type selects `minmax`. Zero granularity, including an omitted
`GRANULARITY` in SQL, selects the type's default of 100000000 for
`vector_similarity` and `text` or 1 for classic skipping indexes.
`SkippingIndexExpression` joins key parts in the format `ADD INDEX` takes.
Several parts, or one part that is a top-level comma list as the catalog
reports a tuple key, become one tuple.

`chast.DropSkippingIndex` removes an index by name, and its effect reports the
loss of index data built for existing parts. Other targets refuse both
operations. `ast.ExtensionChangeReporter` supplies the logical addition or
removal for schema-change reports independently of its workload risk.
Payloads without a valid single-action report retain a parent-level modification.
The former `ast.AddSkippingIndexOperation` is removed without an alias. This
changes behavior; pre-v1, so no compatibility is owed.

`chreverse.Service` reconstructs the prior storage clauses and projects the
forward state for reverse planning. This projection establishes no inspection
evidence. Its recovery limitations report what each restored clause cannot
recover: rows and values TTL expired or aggregated and its data movement, work
done under changed settings, and rows an engine merged while its sorting key
lacked a dropped expression. Whether ClickHouse can run the reverse in place is
decided when the reverse is planned, against the columns it adds and removes.

`chcompare.Service` compares resolved table settings through a selected
provider's `FacetComparisons` registration. Each `chdiff.Table` captures the
complete prior observation and fully explicit desired settings. Its codec keeps
both operands, including explicit empty settings. Changes concern surviving
tables; creation and removal belong to the common table lifecycle.

Comparison ignores whitespace between SQL tokens and redundant outer key
parentheses while preserving quoted text, identifier case, and key order.
Missing evidence needed for declared settings produces an undecided diagnostic.
An unmentioned table without inspected settings stays unmanaged; registering a
model does not create intent on every table. Explicit inspection limits remain
undecided. These services perform no database I/O or ALTER planning.

`chresolve.Table` retains the declaration beside fully explicit settings and
records each property's origin. Creation uses `MergeTree` and common ordered
primary-key columns when the engine and sorting key are omitted, each column
name quoted as `chresolve.ColumnKey` writes it. A common engine
declaration is a fallback; target-specific engine intent takes precedence. A default
primary key inherits the resolved sorting key. An explicit empty sorting or
primary key renders as `tuple()` and stays empty in the table's catalog state.
Missing sorting-key input for a MergeTree table returns `ErrMissingSortingKey`.

For existing tables, omitted settings retain a usable observation; a default
request selects the creation rule instead. Callers must check source coverage
before supplying that observation. Missing evidence required by an omitted
setting returns `ErrUnknownCurrent` without a partial result. Resolution does
not establish server support or a new observation.

`chresolve.Index` applies the same separation to skipping-index settings.
`IndexRequest` accepts captured settings or established creation intent;
`IndexResult` retains the declaration, prepared values, and `IndexOrigins`.
Omitted creation settings and explicit default requests select Ptah's `minmax`
type and granularity `1`. These rules do not describe server configuration.
Existing indexes retain usable observations for omitted settings. Key expressions
remain in the common index, and unknown required settings return `ErrUnknownCurrent`.

`chconvert.Service` projects complete table and index observations into explicit
declarations and fully resolved declarations into predicted observations. It
preserves empty table properties, separate sorting and primary keys, and unsigned
64-bit index granularity. Unresolved settings, invalid inputs, and cancellation
return no partial batch, including mixed table and index batches. The migration generator uses
this conversion to capture the table that a reverse DROP removes; the prediction
does not replace a catalog read.

`Provider.Properties` assigns source property keys to feature owners for a
selected target and format. A `PropertySource` must own the desired model codec
for each kind, and two definitions cannot claim the same key in that format.
`PropertyDefinition.Prefixes` also claims every key that begins with a
lower-case prefix, compared without regard to case, so the owner decodes or
refuses a misspelled key in its namespace instead of leaving it unread.
`PropertyDefinition.Claims` answers both forms. A prefix may cover its own
definition's keys and no key or prefix of another definition. A prefix widens
only what a decoder is handed; an encoder's output must use the exact `Keys`.

`PropertyDefinitions` returns independent copies for a frontend to group input
without knowing the feature's Go type. A definition's `Absorbs` names the
common attributes it takes over, each into one of its keys; registration refuses
an attribute of another format, a key the definition does not own, and a second
owner of one attribute on a target and format. `schemaext.IndexTypeAttribute`,
the common index type, is the one attribute defined. `PropertyFormats`
distinguishes a selected target without property services from an unknown
target.

`DecodeProperties` and `EncodeProperties` preserve ordered batches and explicit
empty values. Every input is validated before dispatch. Replies must preserve
the count, kind order, and property ownership; codecs validate desired models.
Provider errors and cancellation discard the entire result. Unsupported formats
remain errors on empty batches. These operations establish no catalog coverage.

`chsource.Service` implements the table platform property grammar. A bare key
carries an explicit setting, including empty. A `.state` suffix with value
`default` requests its creation rule; a setting cannot have both spellings.
An omitted setting writes neither key. Register `chsource.Definitions()` and the
service in an application-selected provider. The bundled runtime registers this
service for source lowering and Go annotation export.

`chsource.IndexService` and `IndexDefinitions()` supply the index property
format, `schemaext.IndexPlatformProperties`. They own `type` and `granularity`
with the same intent grammar. Explicit granularity must be a positive decimal
integer within the unsigned 64-bit range. Registration selects decoding, not
server support or a migration strategy.

`chcompare.IndexService` compares resolved skipping-index settings of indexes
both sides hold and adopts unmanaged observations without changing the source.
Missing observations and explicit knowledge limits remain undecided. Common
index lifecycle owns creation and removal. `chdiff.Index` and `IndexCodecs()`
preserve complete directional operands, including unsigned 64-bit granularity;
its effect is behavioral because applying it replaces the index.

`chplan.IndexService` plans a settings change as `chast.DropSkippingIndex`
followed by `chast.AddSkippingIndex` with the declared key expression and the
desired settings, outside a transaction. Both operands must agree with the
captured index on both table sides. The removal is ordered before common
changes to columns the captured expression reads, and the addition after
changes to columns the declared expression reads. When the host's common steps
drop and create the same index, the service contributes no steps and accounts
for the change through that replacement.

Because the removal comes first, the service refuses a declared key that names a
column the desired table does not declare, checking each bare key part and bare
call argument, and a plan that removes a column the declared expression reads.
Parent receipts cover every table action: a surviving table keeps its settings
unless a change or a common replacement covers the difference, a dropped table
loses them, and a rebuilt table gets its declared skipping indexes again
with their settings.

`chreverse.IndexService` restores the captured definition and reports that
replacement cannot restore materialized index data. Reverse planning projects
the forward settings onto the captured index. `chreport.IndexService` and
`IndexDefinitions()` supply counts and omission labels.

`chschema.ColumnCodecs()` handles a column's `CODEC` and `TTL` under
`ColumnKind`. `DesiredColumn` and `ObservedColumn` each hold the codec list and
the TTL expression, as written or as the server prints them. A column without
the value holds neither clause, and a value that states no clause is refused.
`ColumnCoverage` builds the model's coverage, `Column` reads either
representation from a facet collection, and `WithObservedColumn` records a
read. `RefuseKeyTTL` refuses a TTL on a column that a sorting, primary or
partition key reads, wrapping `ptaherr.ErrUnsupportedFeature`, because the
server refuses it with code 44.

`chsource.SQL` reads both clauses into a value bound to the ClickHouse target
and claims complete coverage, so a column a SQL document writes without a clause
declares the clause absent. `chsource.HCL` does the same with a column block's
`codec` and `ttl` attributes, through `hclext.ColumnAttributes`, and its encoder
writes both back from either representation. A value that would end the column
definition early is refused with `schemaext.ErrInvalidValue`. Go annotations and
YAML have no spelling for either clause and make no claim.

`chcompare.ColumnService` compares the clauses of columns both sides hold. A
codec compares codec by codec, and a parameter the declaration leaves out
matches the one the server filled in; a TTL compares in the spelling the server
stores. Under a source that claims the clauses, an omitted clause is a removal.
Under one that does not, the held clauses are adopted into the effective
declaration, so nothing changes and a rebuilt table keeps them. `chdiff.Column`
carries the held `Before` and the declared `After` clauses, where an empty
clause is one the column does not have; its effect is behavioral.

`chplan.ColumnService` plans each change as `chast.ModifyColumnStorage` inside
the ALTER envelope that names the table, outside a transaction, and before any
common change to the same column. The step writes the clauses as a subject of
their own kind, `ColumnKind`, and reads the column, so a common step may change
the same column. Where a common step changes the column's type, nullability or
generation, rather than only its default (`ColumnMetadataOnly`), a declared
codec is set in a second step after it, and the held codec is removed before
it, since a codec may fit one type and not the other. Its `Type` is the held
column type, set exactly when a TTL is set, because 24.10 refuses `MODIFY
COLUMN c TTL ...` without a type.

`chrender` writes the codec statement first and the TTL statement second:
`MODIFY COLUMN c CODEC(...)` or `MODIFY COLUMN c REMOVE CODEC`, then `MODIFY
COLUMN c <type> TTL ...` or `MODIFY COLUMN c REMOVE TTL`. A table created again
takes the clauses from the declaration, and no column change is planned on it.
`chreverse.ColumnService` restores the prior clauses in place, and
`chconvert.Service` projects both representations.
`catalog.Column.StorageClauses` holds only `STATISTICS` and `SETTINGS`. This
changes behavior; pre-v1, so no compatibility is owed.

`chschema.RefreshCodecs()` handles a materialized view's refresh schedule under
`RefreshKind`. `DesiredRefresh` and `ObservedRefresh` each hold a `Schedule`:
`EVERY` or `AFTER` with its interval, and the optional `OFFSET`, `RANDOMIZE
FOR`, `DEPENDS ON` and `APPEND` clauses. A view without a schedule has no
value; whether that absence is known is coverage, which `RefreshCoverage`
builds. `Schedule.Clause` renders the clause the CREATE carries, and
`Schedule.Clone` copies a schedule without sharing its dependency list.

`chsource.RefreshFacets` reads a declared clause into a facet bound to the
ClickHouse target, in the spelling the server stores, and refuses an unsupported
clause. `chsource.Annotations`, `chsource.YAML`, `chsource.HCL`, and
`chsource.SQL` use that model. Each selected source claims complete refresh
coverage, so a view without a schedule declares a plain view. Go, YAML, and HCL
also accept an empty `refresh` string for that declaration. A parse without the
owner refuses its attributes and leaves its coverage unknown. Go and HCL
exports refuse an uncaptured schedule instead of declaring a plain view.

`chcompare.RefreshService` compares schedules of views both sides hold, reading
both in the spelling the server stores, with dependencies qualified by the
view's schema. An unmanaged observed schedule is adopted into the effective
declaration, so a view replaced for another reason keeps it. A stored schedule
the reader could not read is undecided. `chdiff.Refresh` carries an observed
`Before` and a desired `After`, where nil is a plain view; its codec writes
null for that side. `ReplacesOwner` is true when a schedule is gained or lost,
or `APPEND` changes, because `MODIFY REFRESH` refuses those; the effect of such
a change is destructive. `String` writes the transition as two clauses.

`chplan.RefreshService` plans an in-place change as `chast.ModifyRefresh`
inside the ALTER envelope that names the view, outside a transaction, and
contributes nothing when the host replaces the view. `chreverse.RefreshService`
restores the prior schedule in place, or reports that replacing the view does
not restore its rows. `chconvert.Service` projects refresh observations and
declarations; `chreport.RefreshService` and `RefreshDefinitions()` supply the
count and omission label. The former `ast.MatViewRefreshSpec`,
`ast.AlterMaterializedViewRefreshNode`, the `Refresh` fields of
`ast.CreateMaterializedViewNode`, `schemamodel.MaterializedView` and
`catalog.MaterializedView` are removed without aliases. This changes behavior;
pre-v1, so no compatibility is owed.

`chschema.RowPolicyCodecs()` handles ClickHouse row policies under
`RowPolicyKind`, the ClickHouse model of ADR 0020. A policy is a feature
object identified by its database, table and name through `RowPolicyRef`, so
two tables may each hold a policy of one name; an empty database is the
connection's. `ValidateRowPolicyRef` refuses a reference without a table,
because a database-wide policy (`ON db.*`) is a variant this model does not
hold.

`DesiredRowPolicy` declares the SELECT filter, permissive or restrictive
composition and a `RoleSelection`; an omitted filter is a policy without USING,
an omitted composition is permissive, and a zero selection applies the policy
to nobody, as a policy without TO does.

`DesiredRowPolicy.NormalizedFilter` is the connected server's spelling of the
filter. A live comparison attaches it, because the server reformats a filter
and 24.10 and 26.9 format it differently; a source never writes it.
`ObservedRowPolicy` holds what `system.row_policies` reports, with composition
and selection always stated.

`RoleSelection` holds named users and roles, or `TO ALL` with optional
exceptions, each list a set, so a role named `ALL` stays a name. Its
`MarshalJSON` writes both lists in byte order, so a policy encodes the same
alone and inside a change or an operation. The codecs refuse unknown, null and
empty-valued keys and a selection ClickHouse cannot express, as do the
`chdiff` and `chast` codecs that carry a policy, each refusal a
`schemaext.InvalidModelError`. `RowPolicyCoverage` builds the model's coverage.

`chast.RowPolicyCommand` represents authored CREATE, ALTER, and DROP syntax
without an observed before state. `FilterSet` and `RolesSet` distinguish an
omitted clause from `USING NONE` or `TO NONE`. It carries `DesiredRowPolicy`
values, a versioned operation codec, and an unknown access assessment.
`chsource.SQL` folds ALTER into an earlier declaration, preserving omitted
clauses, and keeps DROP available to syntax readers while refusing it as a
desired schema. `chrender.Handlers` renders authored commands and planned
transitions through the same clause writer.

The ClickHouse provider registers the row policy services, and row policies
are the owner's alone. `chsource.Annotations` adds the Go directive
`chsource.RowPolicyDirective` (`//ptah:schema:rowpolicy`), whose policies are
bound to the clickhouse target, and `chsource.RowPolicyCoverage` is the claim a
desired source that declares them makes.

The extension's encoder writes each policy beside the table it filters and
each refresh schedule as the view's `refresh` attribute. It refuses a policy
on a table the schema does not declare, and a schedule or a policy a read
could not describe.

A YAML `rls_policies` entry scoped to
ClickHouse declares a row policy too, and `chsource.YAML` makes the same claim on a YAML
document. The ClickHouse reader reports each policy on a table of
the database as an `ObservedRowPolicy`, and a read the account may not make as
uninspected. A shared row-level security declaration or diff entry is refused
on ClickHouse.

`chcompare.RowPolicyService` pairs policies by
resolved identity, so a declaration that leaves the database to the
connection matches the policy the server reports with the database named. A
policy whose table the plan creates or removes is left to that table's
transition. A held policy that a source cannot describe is adopted into the
effective declaration rather than dropped, and a policy whose presence or
content was not established is undecided.

`chprobe.Service` attaches `NormalizedFilter` to each declared policy the
server holds by asking the server to format the declared filter inside a
rolled-back transaction of the probe session; where no probe ran, the
comparison compares the filters token by token.

`chdiff.RowPolicy` carries an observed `Before`, a desired `After`, where nil
is an absent policy, and an `Access` assessment. A change of composition alone
narrows access (permissive to restrictive) or widens it; every other change
is unknown. The effect of a creation or an alteration is behavioral, and of a
drop destructive. `chast.RowPolicy` is the operation `chrender` writes as
`CREATE ROW POLICY`, `ALTER ROW POLICY` or `DROP ROW POLICY`.

`chplan.RowPolicyService` plans one statement per change outside a
transaction. ClickHouse keeps a policy when its table is dropped, so the
service drops the captured policies of a dropped table itself, and a created
table renders its declared policies after `CREATE TABLE`.
`chreverse.RowPolicyService` restores the prior policy and reports that doing
so cannot undo rows read while the forward plan applied.
`chreport.RowPolicyService` and `RowPolicyDefinitions()` supply the count and
omission label.

`schemaproperties.DecodeTables` attaches decoded property groups as desired
facets bound to the selected target. It consumes only claimed keys; other keys
and target groups remain in `Overrides`. `EncodeTables` writes table facets as
properties for that target. `DecodeIndexes` and `EncodeIndexes` apply these
rules to index owners. Index decoding consumes the common `Type` declaration
only when a selected definition absorbs `schemaext.IndexTypeAttribute`, and it
refuses an index property of the selected target that no owner claims, because
nothing else reads index properties. `DecodeColumns` and `EncodeColumns`
apply the table rules to the fields in `schemaext.ColumnPlatformProperties`;
an unclaimed key stays, since the same group carries the common per-target
overrides. `Decode` applies the table, the index and then the column rules.
Export writes owned settings to scoped properties.

These operations refuse duplicate alias keys and mixed typed and property
declarations, even when a property's value is empty. They copy the selected
owners, also when there is nothing to decode or export, and leave other schema
data shared and read-only. Errors and cancellation return no schema. They
establish no inspection coverage and do not resolve omitted settings.

`dialect/mysql/mysqlsecondary` owns a MySQL table's secondary engine,
`SECONDARY_ENGINE = RAPID` on MySQL HeatWave, as the table facet `EngineKind`,
and a column kept out of it, `NOT SECONDARY`, as the column facet `ColumnKind`.
Both are bound to the mysql target. `Engine` and `Column` read either
representation of a facet collection, and `WithDesiredEngine`,
`WithObservedEngine`, `WithDesiredColumn` and `WithObservedExclusion` build one.
An empty desired engine and a column that is not excluded state an absence; a
table or a column that states nothing holds no facet, and the comparison keeps
what the server holds for it.

The package holds the SQL, HCL, YAML, Go
annotation and platform property sources, the comparison, conversion, planning,
reversal and reporting services, the change `EngineChange` and the operation
`SetEngine`. `mysqlrender.SecondaryEngineOption` and
`mysqlrender.NotSecondaryClause` write the clauses, and refuse them with
`ptaherr.ErrUnsupportedFeature` on a target without
`capability.SecondaryEngine`.

`dialect/mysql/mysqlschema` owns the options a MySQL or MariaDB table is
created with as a table facet under `TableKind`. `DesiredTable` holds the
engine, the first auto-increment value and the default character set a
declaration states; `ObservedTable` holds the character set a read reports,
since the engine and the next auto-increment value are not read.
`WithObservedTable` adds that observation, bound to the MySQL family, as a
read of a MySQL or MariaDB server records it on the table.
`ValidateDesiredTable` refuses an engine or a character set that is not a name
and an auto-increment value that is not a whole number. `TableCodecs` and
`TableCoverage` complete the model under `Owner`.

`mysqlsource.Service` reads
the options from the `engine`, `auto_increment` and `charset` platform
properties of the mysql and mariadb targets; an engine stated there is written
over the table's common engine. `mysqlcompare.TableService` plans no change of an existing
table's options, `mysqlplan.TableService` accounts for them through table
creation and removal, and `mysqlrender.CreateTableOptions` writes them into
CREATE TABLE; `mysqldiff`, `mysqlconvert` and `mysqlreport` complete the
provider.

`dialect/sqlite/sqlitetable` owns the options a SQLite table is created
with, STRICT and WITHOUT ROWID, as a table facet under `TableKind`.
`DesiredTable` and `ObservedTable` hold the two flags in `Options`, whose
`SQLiteRowidShape` method is how the comparison reads them to decide whether
SQLite holds a primary key column NOT NULL. `PropertyService` reads the
`strict` and `without_rowid` platform properties of the sqlite target, each
`true` or `false`, and refuses any other value. `CompareService` plans no
change of an existing table's options, since SQLite has no statement for one,
and `PlanService` accounts for them through table creation, rebuild and
removal. `TableOptions` is what the SQLite renderer writes after the column
list; `TableCodecs`, `TableCoverage`, `ChangeCodec`, `ConvertService` and
`ReportService` complete the owner.

The same package owns the module declaration that makes a table virtual,
under `VirtualKind`. `DesiredVirtual` and `ObservedVirtual` hold the module and
its arguments as written in `Virtual`, and implement
`schemaext.TableDefinition`: a virtual table has no column list of its own.
`VirtualCoverage` records the claim a source makes; a SQLite `.sql` document
and the SQLite reader claim it complete, and no other source claims it.
`VirtualCompareService` reports a changed declaration, and a virtual table on
one side and an ordinary one on the other, as a change, and
`VirtualPlanService` refuses every such change: SQLite has no ALTER VIRTUAL
TABLE. `VirtualDeclaration` is what the SQLite renderer writes in place of a
column list, `VirtualOf` reads either representation, and `VirtualCodecs`,
`VirtualChangeCodec`, `VirtualConvertService` and `VirtualReportService`
complete it.

`mysqlschema` owns an index's options under `IndexKind` the same way:
`DesiredIndex` and `ObservedIndex` hold the parser of a FULLTEXT index, read
from the index's `parser` platform property by `mysqlsource.IndexService`,
attached by `mysqlsource.SQL` bound to `Targets` with `WithIndexOptions`, and
written by `mysqlrender.IndexOptions` into `WITH PARSER`. The table and index
services of `mysqlcompare`, `mysqlconvert`, `mysqlplan` and `mysqlreport`
share one shape. The index comparison registers no change kinds: it reports
no change, as the column settings comparison does.

`mysqlschema` owns the `KEY_BLOCK_SIZE` hint of an index and of a primary key
under its own kind, `IndexBlockSizeKind`, because it is compared and planned
where the options of `IndexKind` are not. An index holds it in its facets; a
primary key in the facets `schemacapture.PrimaryKeyFacets` reads, under the
key's identity; `HoldsBlockSize` names the two. `DesiredIndexBlockSize` holds
a declared hint, zero for none; `ObservedIndexBlockSize` holds the hint a read
reports and whether the server keeps one at all, which MariaDB does on every
table and MySQL only with `ROW_FORMAT=COMPRESSED`. The reader describes the
hint of every index and primary key and gives each the observation where
`ObservationNeeded` says it says more than its absence.
`mysqlconvert.CreationService` gives a converted declaration the same
observations through `TableCreation.Observed`, from the row format its table
declares.

`IndexBlockSizeCoverage` builds the claim a source makes;
`mysqlsource.BlockSizeCoverage` is the one the Go, SQL, YAML and HCL sources
make, so an index they declare without a hint requests none.
`mysqlsource.Annotations` reads the `key_block_size` attribute of the Go index
and constraint directives and the `primary_key_block_size` attribute of the
table directive, a primary key attribute in the sense of
`annotation.DirectiveAttributes.PrimaryKey`, and `mysqlsource.YAML` makes the
YAML claim. A `key_block_size` on a constraint other than a PRIMARY KEY is
refused with the error the renderer gives, since MySQL keeps a UNIQUE key's
hint on the unique index it is.

The encoder of `mysqlsource.Annotations` writes the hint back to the
directive that declared it: `key_block_size` on an index and on a PRIMARY KEY
constraint, and `primary_key_block_size` on the table. It writes a column's
`charset` and `on_update` and an index's `parser` as platform properties, once
for each target the setting is bound to.

`mysqlcompare.IndexBlockSizeService` reports a `mysqldiff.IndexBlockSize`
change where a retained hint differs from the declared one.
`mysqlplan.IndexBlockSizeService` plans it as one
`mysqlast.ReplaceIndex` operation that drops and adds the index, or the
primary key (`mysqlast.Index.Primary`), with its declared definition, asking
MySQL for `ALGORITHM=COPY`; where a common step already writes the index or
the key, it plans nothing, since that rebuild writes the declared hint.
`mysqlast.PrimaryKeyFromDeclaration` reads a declared key as the common
planner lowers it. `mysqlplan.ReversalService` reverses the change.
`mysqlrender.IndexDefinition` is the one writer of a MySQL-family index
definition, the primary key's included, used by the common renderer and by
the operation's handler in `mysqlrender.Handlers`.

`mysqlrender.Registry()` returns the shared registry. Callers cannot
replace the registry function. `mysqlast.AlterPartitioning.SQL` returns an
empty clause for invalid operations. Call `Validate` for the error.

The former `ast.IndexNode.KeyBlockSize`, `schemamodel.Index.KeyBlockSize`,
`catalog.Index.KeyBlockSize` and `difftypes.IndexChange.RequiresTableCopy`
fields are removed without aliases, and so are the primary key's
`ast.ConstraintNode.KeyBlockSize`, `schemamodel.Constraint.KeyBlockSize`,
`schemamodel.Table.PrimaryKeyBlockSize`, `catalog.Constraint.KeyBlockSize` and
`difftypes.ConstraintAdditionInfo.KeyBlockSize`.

The former `ast.IndexNode.Parser`, `ast.IndexNode.ForeignKeyIndex` and
`schemamodel.Index.Parser` fields are removed without aliases. A SQL schema
file's parse answers which index a `FOREIGN KEY name (columns)` clause names,
which does not travel on a common node; the parser travels as the owner's
facet.

The former `AutoIncrement` and `Charset` fields of `schemamodel.Table` are
removed without aliases; `schemamodel.Table.Engine` stays a common declaration
attribute. This changes behavior; pre-v1, so no compatibility is owed.

`mysqlschema` also owns the MySQL-family settings of a column that no other
target has a clause for, its character set and its `ON UPDATE` expression, as
a column facet under `ColumnSettingsKind`.
`DesiredColumnSettings` and `ObservedColumnSettings` hold the two settings, an
empty one stating nothing; a value stating neither is refused. The server
reports a character set for every text column, so an observed one does not mean
a declaration wrote it.

`Settings` reads either representation from a facet collection.
`WithColumnSettings` and `WithObservedColumnSettings` add a value bound to
`Targets`, mysql and mariadb, which is how `mysqlsource.SQL` and the reader
declare them. `mysqlsource.SQL` reads `CHARSET`, `CHARACTER SET` and `ON
UPDATE` as column options in a MySQL, MariaDB or target-less document, and a
clause written twice keeps the last. It reads a key's `KEY_BLOCK_SIZE` and a
FULLTEXT index's `WITH PARSER` as index options the same way, and claims that
a document states every index's block size. Atlas HCL, Go annotations and
YAML state the column settings as platform properties.

The column owner is split over these services:

- `mysqlsource.ColumnService` decodes and encodes the `charset` and
  `on_update` column platform properties.
- `mysqlcompare.ColumnService` is the comparison owner on column subjects. It
  keeps the declared settings, adopts nothing and reports no change, so a
  column whose only difference is one of these settings is not planned, and a
  column modified for another reason is rewritten with the declared settings.
  It registers no change kinds; `engine.FacetComparison` accepts that, and the
  runtime refuses any change such an owner reports.
- `mysqlplan.ColumnService` accounts for the settings through table creation,
  rebuild and removal.
- `mysqlrender.ValidateColumnFacets` and `ColumnClauses` serve the
  MySQL-family column definition.
- `mysqlconvert.ColumnService` and `mysqlreport.ColumnService` complete the
  provider.

The former `UpdateExpression` and `Charset` fields of `ast.ColumnNode`,
`schemamodel.Field` and `catalog.Column`, and their setters and builder
methods, are removed without aliases.

`dialect/cockroachdb/crdbschema` owns CockroachDB row-level TTL as a table
facet under `RowTTLKind`. `DesiredRowTTL` and `ObservedRowTTL` each hold a
`Policy` whose fields are the storage parameters, which `Parameters` returns in
statement order under the names CockroachDB uses. A table without a TTL has no
value; whether that absence is known is coverage, which `RowTTLCoverage` builds
under the bundled provider identity `Owner`. `ValidateDesired` refuses what the
server refuses or does not keep as written: a parameter without
`ttl_expiration_expression` or `ttl_expire_after`, a count below one, and an
interval or poll duration the owner cannot read. `DecodeDeclared` reads declared
parameters strictly and `DecodeStored` reads catalog parameters leniently. The
codecs write each parameter under its own name and a flag only when it is true.

`crdbsource.Service` decodes and encodes `platform.cockroachdb` table
properties, one per storage parameter. Its definition also claims the derived
`ttl` marker, so declaring it is refused with the server's reason, and every key
that begins with `ttl` in any case, so a misspelled or upper-case parameter is
refused by name.
`crdbsource.Coverage` describes a source format that can declare a TTL. Go
annotations, YAML and CockroachDB SQL enroll it through their `crdbsource`
extensions. A table without a policy in one of these sources requests no TTL.
HCL, hand-built schemas and a parse without the owner leave a live policy
unmanaged.

`crdbcompare.Service` compares the facet on tables both sides hold and reads
`ttl_expire_after` and `ttl_row_stats_poll_interval` through the value each
spelling denotes. `crdbdiff.RowTTL` carries an observed `Before` and a desired
`After`; a nil side is a known absence. A source that manages the policy
against uninspected live state is undecided, declaring one or declaring none,
unless the capability set establishes that the target has no row-level TTL. So
is a declaration the source could not describe, on a table the plan creates
too, and a live policy the read could not describe. An unmanaged live policy is
adopted into the effective declaration so a rebuild keeps it.

`crdbast.AlterRowTTL` carries one change in `ast.ExtensionAlterOperation`.
`crdbrender` lowers it to `RESET (ttl)` for a removal, and otherwise to a
`SET` of every parameter the new policy names followed by a `RESET` of the
parameters it stops naming, so an enabler stays set at every step. `crdbrender.CreateTableClause` renders the `WITH`
clause of a CREATE TABLE. Both refuse a target without
`capability.RowLevelTTL`, and other targets refuse the payload and the facet.
`crdbplan.Service` plans changes in place, accounts for the policy a dropped
table takes with it, and refuses a rebuild. `crdbreverse.Service` restores the
prior policy and reports that rows deleted under the forward policy cannot be
recovered. `crdbconvert.Service` and `crdbreport.Service` complete the provider.

The former `ast.RowTTLSpec`, `ast.SetRowTTLOperation`,
`ast.ResetRowTTLOperation`, the `RowTTL` fields of `ast.CreateTableNode`,
`schemamodel.Table` and `catalog.Table`, and `difftypes.RowTTLChange` are
removed without aliases. This changes behavior; pre-v1, so no compatibility is
owed.

The former `ast.VectorIndexSpec` and the `Vector` fields of `ast.IndexNode`,
`schemamodel.Index` and `catalog.Index` are removed without aliases. This
changes behavior; pre-v1, so no compatibility is owed.

The former `ast.RowDeletionPolicySpec`, `ast.SetRowDeletionPolicyOperation`,
`ast.DropRowDeletionPolicyOperation`, the `RowDeletionPolicy` fields of
`ast.CreateTableNode`, `schemamodel.Table` and `catalog.Table`, and
`difftypes.RowDeletionPolicyChange` are removed without aliases, and so are the
bare `row_deletion_*` table attributes and YAML keys: each engine's policy is a
platform property of that engine. This changes behavior; pre-v1, so no
compatibility is owed.

An export refuses excluded facets, bindings outside the selected target, missing
source codecs, and empty fragments that cannot preserve a facet's presence.
Native Go export uses both operations before writing annotations. Whole-schema
rendering, validation, and comparison decode source properties after target
selection. Document-to-catalog projection resolves creation rules through the
selected creation projector before converting representations. Its coverage
describes predicted values, preserves explicit source limits, and proves no
inspection or execution.

The ClickHouse reader attaches `chschema.ObservedTable` to each returned table.
It preserves both key expressions, including equal or empty keys. Coverage is
complete only for tables retained in that read. Each skipping index carries a
`chschema.ObservedIndex` with the full type and unsigned granularity from
`system.data_skipping_indices`; the key expression stays in the common
columns. Index coverage is complete for the database when the read of that
catalog table succeeds, and uninspected when the server refuses it for
privilege or answers that it is unknown. A server whose catalog table has no `type_full`
column fails the read with an error that names the column.
`chreport.Service` supplies the storage-settings count and omission label for
formats that cannot retain facets.

A refreshable materialized view carries a `chschema.ObservedRefresh` read from
its CREATE statement, for the views `system.view_refreshes` lists. Refresh
coverage is complete for each view read, except a view whose stored clause
cannot be read, such as one with refresh `SETTINGS`, which is unrepresentable.
`system.view_refreshes` is read only when the database holds a materialized
view. When the server refuses it for privilege or answers that it is unknown,
every view's refresh coverage is uninspected and the read goes on; any other
failure fails the read.

`chschema.ViewStorageKind` names where a materialized view keeps its rows. A
`chschema.DesiredViewStorage` or `chschema.ObservedViewStorage` holds either a
`chschema.ViewTarget`, the table a `TO` clause names, or a
`chschema.InnerStorage` in `Inner`, the engine and clauses of the view's own
table. `InnerStorage.Columns` is the view's column list. An observation leaves
it empty for a view that stores the columns its query gives. A view without a
value has `chschema.DefaultInnerStorage()`, `ENGINE = MergeTree ORDER BY
tuple()`. `ViewTarget.Schema` is empty for a table in the view's own database.

`ObservedViewStorage.ReplicaDefaults` records the server's Keeper path and
replica name for the inner table of a `Replicated*MergeTree` engine, and
`ObservedViewStorage.StoredColumns` the column list of that table, whether or
not the query gives those columns. `ObservedViewStorage.ColumnsUnread` is the
server's answer where it did not say which columns the query gives;
`Inner.Columns` then holds the stored list. Both depend on what the reading
account may do, so the canonical form of the observation leaves them out, and a
schema fingerprint is the same for every account. `chschema.ViewStorageCodecs()`
encodes both representations, and refuses a value with neither storage or with
both; `chschema.ViewStorageCoverage` records knowledge of the kind.

The reader claims the kind for every view it returns, and attaches a value to
each view whose storage is not the default or whose columns are not the ones its
query gives. It reads an inner storage from the table that holds the rows. A
view whose stored clause it could not read becomes an unrepresentable subject.
The ClickHouse renderer writes the declared clause between the view's name and
`AS`.

`chcompare.ViewStorageService` compares two inner storages by the rules that
compare the storage of two tables, and their column lists by the rules that
compare the columns of two tables. It reports a difference undecided, since
ClickHouse changes no view's storage in place, and so is a view either side
could not describe. A view without a value, on a desired side whose coverage of
the kind is not complete, adopts the storage the database holds, unless that is
the default storage: a changed query replaces such a view with the columns the
new query gives.

An observed `Inner` storage implements `schemaext.LossyOwnerReplacement`, so a
changed query does not replace the view. A `TO` target reports no loss, and
neither does an inner table with the default storage, whatever its columns.
`chconvert.Service` projects the storage in both directions, and
`chreport.ViewStorageService` and `ViewStorageDefinitions()` supply the counts
and the omission label.

`chschema.WorkloadEntityKind` covers resources and workloads. They share
a server-wide namespace. `chschema.WorkloadEntityRef` preserves case.
`chschema.DesiredWorkloadEntity` and `chschema.ObservedWorkloadEntity`
hold a `Resource` or a `Workload`. Resources schedule disk reads and
writes only. A setting is keyed by name and resource. Numeric values
compare by value, strings by content, and a number differs from a string.
`chschema.WorkloadEntityCodecs` handles both representations and
`chschema.WorkloadEntityCoverage` records which subjects the reader knows.

`chcompare.WorkloadEntityService` compares the entities.
`chplan.WorkloadEntityService` creates parents and resources before the
workloads that reference them. `chreverse.WorkloadEntityService` reverses
the changes and `chreport.WorkloadEntityService` describes them.

`dialect/clickhouse/chprofile` owns the settings profiles of a ClickHouse server. A
profile is one feature object of `Kind`, identified by its name alone, which `Ref`
builds. `Desired` and `Observed` share a `Definition`: the inherited profiles in
order, the settings with their constraints, and a `chschema.RoleSelection`. The
comparison manages the profiles a declaration names and reports every other as
unmanaged. `FormatSettings`, `FormatTargets` and `FormatNames` write the lists of
the statements.

`dialect/clickhouse/chcollection` owns the named collections of a ClickHouse server
in the same way. No model, change, operation or statement holds a value. `Item`
names the environment variable its value is read from, and `VariableOf` answers the
derived one. `NewItem` reads a value the way a schema source does, and a value the
declaration states itself stays in a `Secret`, which only `Reveal` returns. `Held` is
a key a read found, with a `Matcher` that compares a declared value with the one the
server holds and says when the server hides it.

`schemaext.SecretDeclarer` is a declared value that states secrets. Its
`DeclaredSecrets` answers them by the environment variables the statements name, for
the run that executes a plan of the same schema. `schemaext.ServerObject` is a
declared value of an object that belongs to the whole server, which a dev database
cannot hold a copy of. `Registry.ServerObjectKinds` lists those kinds, each with the
words its statements use, which tell whether a saved plan writes the kind.
`schemaext.RoleNamer` is a value that names roles, such as a settings profile or a row
policy, and a read describes a role that such a value names.

`chcollection.Command`, `chprofile.Command` and `pgaggregate.Command` are the
`ALTER`, `DROP` and `COMMENT ON AGGREGATE` statements of a migration file. Lint reads the
change each makes. They hold no state of the object and no value, a schema file refuses
them, and no target renders them.

`chschema.ViewSecurityKind` names whose rights a view runs with, on a plain view
and on a materialized view. `chschema.DesiredViewSecurity` and
`chschema.ObservedViewSecurity` hold a `chschema.ViewSecurity`: a `Mode`, which
is `SecurityDefiner`, `SecurityInvoker` or `SecurityNone`, and the `Definer` it
names, which may be empty. `ViewSecurity.Clause` writes the clause with the
account quoted. `ObservedViewSecurity.OwnAccount` marks a definer that is the
account of the read, in a database the run built itself; `Desired` leaves that
name out. A view without a value has no clause. `chschema.ViewSecurityCodecs()`
encodes both representations, and `chschema.ViewSecurityCoverage` records
knowledge of the kind. The reader claims the kind for every view it returns, and
a clause it cannot read becomes an unrepresentable subject.

`chcompare.ViewSecurityService` compares the mode, and the definer where the
declaration names one in the `DEFINER` mode. A declaration that names none takes
the held definer, which `DesiredViewSecurity.CompletesDeclaration` allows. A view
without a value adopts the clause the database holds, also from a view of the
other kind under its name, on a desired side whose coverage of the kind is not
complete. With complete coverage, a plain view loses the clause. A materialized
view adopts it and is undecided, since no ALTER takes the clause away.
`chdiff.ViewSecurity` carries an observed `Before` and a desired `After`, where
nil is a view without a clause, and an access assessment that
`chdiff.NewViewSecurity` makes.

`chplan.ViewSecurityService` plans a change of either view as
`chast.ModifyViewSecurity` inside the ALTER envelope that names the view, and
contributes nothing for a view the host writes again. A plain view that loses the
clause gets `INVOKER`, which is how a view without one runs. The service refuses
`INVOKER` on a materialized view. `chast.ProbeViewSecurity` asks the server for
the rights a clause needs: it creates a view named `ProbeViewSecurityName` with
the clause and drops it. The planner puts one ahead of the first `DROP` for each
clause of a view that the plan creates again.
`chreverse.ViewSecurityService` restores the prior clause. For
a materialized view that had none, it returns a reversal without a change and
states the limitation. `chconvert.Service` projects the clause in both
directions, and `chreport.ViewSecurityService` and `ViewSecurityDefinitions()`
supply the count and the omission label.

Rendering a desired schema whose coverage marks a table, index or materialized
view setting unrepresentable or uninspected lowers the object without it and
emits a comment naming the setting and the reason. A comparison refuses to
replace a materialized view while the current side marks one of its settings
that way and the desired side neither states the setting nor asks for its
absence. `objectidentity.Builder.SchemaScoped` builds a schema-scoped identity
from a declared name that may carry its schema.

`Target.Preparation` selects `schemapreparation.Service` for captured tables.
A missing service is unavailable; providers that need no normalization register
`schemapreparation.Identity` explicitly. The service may resolve desired column
primary-key flags and mark them prepared. `ResolvedFacets` contains
`schemaext.FacetRecord` values keyed by declared table or index identities.
The runtime rejects duplicate or invented owners, undeclared kinds, and new
target scopes. Source facets, target bindings, observations, and knowledge stay
unchanged. The runtime validates ownership and snapshots values through codecs
before comparison. Incomplete or invalid replies and cancellation return no result.

A prepared table's `IndexMethods` may state the kind of each declared index,
keyed by its name and spelled as the target's reader spells
`catalog.Index.Method`. The index comparison then hands the target's index
rules that kind in the declared index's `Type`, and the diff keeps the type the
source wrote. The runtime rejects a kind for an index the table does not
declare, and an input that already states kinds.

A prepared table's `InheritedCollations` may state the collation a declared
column that names none takes on the target, keyed by the column's name, and
`DefaultCollation` the table's default collation as the target resolves the
declaration. The column comparison compares an inherited collation as if the
column declared it, and the table comparison reports a changed default in
`difftypes.TableDiff.CollationChange`; the declaration keeps naming no
collation. The runtime rejects a collation for a column the table does not
declare or that declares its own, an empty one, and an input that already
states either field.

A prepared table's `StoredTypes` may state the type the target stores a
declared column as, keyed by the column's name, where a read reports another
type than the declared one: MySQL and MariaDB store `varchar(10) CHARACTER SET
binary` as `varbinary(10)`. The column comparison accepts a current column of
the declared type or of the stored one, and the declaration keeps its type.
The runtime rejects a stored type for a column the table does not declare, an
empty one, and an input that already states the field.

`Request.CharsetDefaultCollations` and
`Request.CharsetAliases` carry the server facts of the same names on
`catalog.Database`: the collation each character set takes where a declaration
names no collation, and the character set an alias such as `utf8` names in the
session the read used. Both are nil where the read reports none.
`mysqlprepare.Service` resolves both fields for MySQL and MariaDB from those
facts and the declaration's table and column character sets, falling back to
the target descriptor's aliases where the read reports none, states the stored
type of each character column of the binary character set, and refuses any
other target.

`Request.DatabaseCollation` carries `catalog.Database.CurrentCollate`, the
default collation of the database the read connected to, empty where the read
reports none. `mssqlprepare.Service` resolves the inherited collation of SQL
Server columns that omit `COLLATE` or name `DATABASE_DEFAULT`. A computed
column takes its collation from the expression. The service accepts only
SQL Server.

`Target.Lowering` selects `schemapreparation.Lowering`. It rewrites the whole
desired schema into the shape the target's reader reports it in before a
comparison reads it, such as a YDB UNIQUE constraint as the unique index the
server holds. A nil service leaves the declaration as written.
`Runtime.LowerDesired` sends the scoped desired schema, the database's read, the
resolved capabilities and the identifier semantics under the target's canonical
name. A service must not modify the request. An error, a nil result and
cancellation return no schema.

`Target.Spelling` is a second `schemapreparation.Lowering`, for the common
objects beyond tables: it rewrites the values of the desired views,
materialized views, sequences, roles and grants into the spelling the target's
reader reports, such as a view's query as the engine stores it. It serves the
comparison alone; the diff carries each view, materialized view, sequence and
role as declared, and a grant in the target's spelling of its privileges.
`Runtime.SpellDesired` calls it under the target's canonical name, and returns
the request's schema unchanged for a target without one or a nil schema. A
result that renames, adds or drops a view, materialized view, sequence or role,
or changes the number of grants or revocations, fails with
`schemapreparation.ErrInvalid`. An error, a nil result and cancellation return
no schema.

`Target.Comparison` holds the `schemacomparison.Rules` a target gives the shared
comparison, where its catalog reports a declaration in a form the shared rules
cannot read. `Rules.Columns` compares a column's type and default in place of
the shared reading, says whether the target creates a column NOT NULL whatever
it declares, compares a column's sequence start and increment on a target with
`capability.SerialSequenceOptions`, and reads a default the catalog reports as a
typed literal back as its value.

`atlascompat.ConversionRuntime` includes `schemaext.TargetResolver` so catalog
readback binds an engine alias to its canonical target before dispatch.

`Rules.ColumnService` selects a contextful offline batch owner for common
columns. It is exclusive with `Rules.Columns`. `ColumnsRequest` preserves
complete desired and current parents and the host's exact ordered column pairs.
Each pair names the delegated type, default, nullability, and sequence aspects.
`AcceptColumns` requires every requested receipt, in order, with both identities
unchanged. Explicit nullability overrides descriptor inference while authored
fields remain intact. Domain identities and generated expressions retain their
separate owners; sequence start and increment are delegated only when the target
supports them. Sequence restart remains an operation operand. With
`Rules.ColumnCollations` set, each pair also names the `ColumnCollation`
aspect, and the owner answers the collation apart from the type, so a changed
collation is a change of its own.

`ColumnDefaultsRequest` includes every observed column, including columns needed
for rollback after removal. `AcceptColumnDefaults` distinguishes absent defaults,
explicit empty literals, and expressions. Missing or malformed receipts refuse
the conversion without falling back to common parsing. Selected column services
also bypass live type and default spelling probes.

`schemaprojection.TableCreation.Columns` carries complete ordered common-column
predictions when `ColumnsPrepared` is true. Acceptance requires exact column
names, types, and nullability. The shared projection preserves source facets
under their existing owners and never treats a prediction as catalog inspection.

The index rules decide when an index is the declared one:

- `Rules.Indexes` compares an index's kind and build settings, and a target
  that registers it has the whole index definition compared. It also says which
  facet kinds an index rename keeps; without it an index carrying any facet is
  dropped and built again rather than renamed.
- `Rules.IndexDefinitions` decides alone whether an index is rebuilt, in place
  of the shared comparison of uniqueness and keys and of `Rules.Indexes`, for a
  target whose index has no uniqueness or whose key is one expression. A target
  that registers neither has its indexes compared by name.
- `Rules.IndexPredicates` removes the decorations a target's catalog adds to a
  partial index's predicate before the shared reading compares it.
- `Rules.ForeignKeyIndexes` finds the index the server builds for a foreign
  key, on a target whose descriptor states `Comparison.ForeignKeyBackingIndex`,
  so the comparison does not drop it.

`Rules.GeneratedExpressions` gives a generated column's expression the spelling
both sides share on the target, and a reported change quotes that spelling.
`Rules.Views` compares view and materialized view queries in place of the
shared reading. `Rules.ViewQueries` decides them instead, in one batch of
`ViewQueryPair` values: each declared view the comparison matches with a held
one, a materialized view's query without its data clause, beside the columns
of every declared table. Each answer is a `ViewQueryAnswer`: the comparison
keeps a view the target calls equivalent, replaces one it calls different, and
reads a pair it leaves undecided by the shared reading. A target registers one
of the two.

`Rules.Routines` states the language and the security mode the target applies
to a routine that declares none, and the shared comparison reads an omitted
value as the target's on both sides, while the diff keeps the declaration as
written; `RoutineDefaults` is a `Routines` that answers with its own values. A
nil member keeps the shared rule, and a typed-nil member is an invalid
registration. `Runtime.ComparisonRules` returns a target's rules under any of
its names, and refuses an unregistered target with
`ptaherr.ErrUnsupportedDialect`.

`Target.Creations` selects `schemaprojection.TableCreationService` for offline
source projection. It receives decoded table captures and returns a complete
ordered batch of computed facets and column key membership. `TableCreation.Facets`
contains `schemaext.FacetRecord` values keyed by the captured table, primary key,
index, or named constraint. `TableCreationInput.FacetOwners` returns the sorted
eligible identities, including empty slots, from the same inventory used by
acceptance. Transports use it to preserve the core ownership boundary.

Computed facets use the desired representation for subsequent owner conversion;
they may describe creation defaults absent from the source. Duplicate or invented
owners, changed identity spelling, excluded kinds, and new bindings are refused.
The runtime validates keys, model ownership, and codecs. Missing services, partial replies, errors, and cancellation
return no prediction. `IdentityCreations` explicitly selects no additional effects.

`TableCreationRequest.CharsetDefaultCollations` and
`TableCreationRequest.CharsetAliases` carry the character set facts of the
server the tables are predicted for, in the shape of the `catalog.Database`
fields of the same names: a dev database's read where the caller has one, or
the defaults the target descriptor states in
`descriptor.CollationNames.CharsetDefaults`. `TableCreation.Collation` is the
default collation a read of the created table reports, and
`TableCreation.ColumnCollations` the collation each declared column that names
none takes. Document projection sets them on the projected table and its
columns, so a comparison against a document sees a changed default collation
as it does against a read. The runtime refuses a predicted collation for a
column the table does not declare or that declares its own, and an empty one.

`TableCreation.ColumnTypes` is the type a read reports for each declared column
the target stores under another type, such as `varbinary(10)` for
`varchar(10) CHARACTER SET binary` on MySQL and MariaDB, and the projected
column holds it. The runtime refuses a predicted type for an undeclared column,
and an empty one.

`TableCreation.Observed` holds what a CREATE of the declaration leaves that its
declared values do not convert to, because it depends on the table rather than
on one value: a conversion sees each value alone. Its records name the table,
a declared index or the table's primary key, and hold values in the observed
representation. Document
projection applies them after conversion, so each replaces the converted value
of its kind on that owner, or adds one where the declaration holds none, bound
to the selected target. The runtime refuses the same malformed records it
refuses in `Facets`, and a model the selected target does not convert, since an
observation stands in for a conversion.

Document projection preserves explicit source knowledge limits. New computed
kinds are bound to the selected target and gain coverage only for their captured
owners; sibling objects remain uninspected. The source declaration stays unchanged. `CompareSchemas` requires
`schemadiff.DocumentRuntime`; it predicts the current document before comparison.
Column-only changes use representation conversion without applying table
creation defaults.

`chprepare.Service` derives column membership from ClickHouse key expressions.
Table settings use `chresolve.Table` and require complete feature coverage before
retaining observed values. Typed index settings use `chresolve.Index`. Captured
index settings remain usable when sibling enumeration is incomplete; an explicit
limit on that index takes precedence. Native index settings must be decoded into
facets before preparation, without a competing common type.
CREATE prediction resolves typed index facets independently of table-facet
exclusions. Key expressions stay in common index fields and parts.

The shared comparator consumes prepared column flags
without reading ClickHouse clauses. Tables sharing a Go struct retain separate
captures. `SchemaDiff.TablePreparation` stores source and prepared captures;
filtering and cloning preserve independent copies of this provenance. A reverse
plan prepares its own copy: a table it leaves alone is the table the forward
plan leaves, moved to the declaration the database held. The capture is not
reverse intent or evidence that a migration ran. Report JSON omits it;
durable plan serialization requires an explicit capture codec.

`core/ast.ExtensionStatement` and `ExtensionAlterOperation` carry typed,
cloneable owner payloads. The ALTER interface stays sealed. An
`ExtensionAlterOperation` may sit in an `ast.AlterTableNode` that names a
materialized view, which is how an owner changes a setting of the view in
place. `ast.CreateMaterializedViewNode.Facets` carries owner settings the
CREATE states inline; rendering prepares them for the target like table facets
and refuses an active value the target's owner does not accept.

`dialect/timescaledb/tsschema` owns the TimescaleDB models. Hypertable
settings are a table facet under `HypertableKind`: `DesiredHypertable` declares
the partitioning column, an optional chunk interval, `IfNotExists` and a
comment; `ObservedHypertable` records the first dimension, its type, the
interval the catalog reports and the dimension count. A continuous aggregate is
a named object under `ContinuousAggregateKind` in `Database.FeatureObjects`,
identified by `ContinuousAggregateRef`. `DesiredContinuousAggregate` keeps the
body as written and a nil `MaterializedOnly` for the server's default;
`Normalized` holds a connected server's spelling of the body and is set only by
normalization. `DesiredHypertable` and `DesiredContinuousAggregate` require
the timescaledb extension (`schemaext.Requirer`), so the extension's owner does
not drop it while a declaration uses it.

`dialect/timescaledb/tssource` declares both Go annotation directives,
`//ptah:schema:hypertable` and `//ptah:schema:continuousaggregate`, through
`Annotations`, an `annotation.Extension` the bundled runtime registers. A parse
that does not select it reads neither directive and claims no knowledge of
either model. Its encoder writes a hypertable directive after its table's
directive and an aggregate after the schema's other standalone objects, and
refuses a hypertable on anything but a table, an invalid value, and a coverage
limit the source cannot spell.

The common schema, catalog, AST, coverage and diff types carry no TimescaleDB
field. `CompleteCoverage` is the claim a source makes when it
describes every hypertable and aggregate; `RequireNoLimits` refuses a subject
limit a document format cannot write.

`tscompare.HypertableService` compares the settings of surviving tables. An
omitted chunk interval matches any reported interval, and the column compares
without letter case. `tscompare.AggregateService` compares aggregates by
schema-scoped identity under the request's identifier rules; a body is compared
only after normalization, and an omitted option matches. Both keep an
undescribed observation when the desired source cannot describe the kind, and
report an undecided change when the read could not describe the subject.
`tsdiff.Hypertable` and `tsdiff.ContinuousAggregate` carry both operands and
their safety effects. An aggregate change whose option alone differs is made in
place (`SetsOption`), and one that drops the aggregate names the aggregates that
read it (`ReadBy`).

`tsplan.Service` plans `tsast.CreateHypertable` for an existing table and
`tsast.ContinuousAggregate` for each aggregate transition, as statement
extensions. It refuses a hypertable the desired schema leaves ordinary, a
changed partitioning column and a changed chunk interval, because TimescaleDB
has no statement for the first two and Ptah plans none for the third. An
aggregate whose name a common step also creates as a relation is refused.
Aggregates are created after the ones their bodies read and dropped before them,
and a drop of one that another aggregate still reads is refused.

A new table carries its hypertable facet on `CreateTableNode`, and the
PostgreSQL-family renderer writes `create_hypertable` after the table through
`tsrender.LowerTableFacets`. `tsrender.Registry` renders both payloads and
refuses targets outside the PostgreSQL family; a target without
`capability.Hypertables` or `capability.ContinuousAggregates` writes a skip
line and records an omission. `tsrelation.Service` reports the hypertable an
observed aggregate reads. `tsreverse.Service` reverses both changes and reports
that a recreated aggregate starts empty. `tsprobe.Service` normalizes declared
aggregates the database holds inside rolled-back transactions of the probe
session it is given.

`engine.Provider.Normalizations` registers a `schemaext.NormalizationService`
for a target and kinds whose desired codecs the provider owns. One target and
kind has one normalizer; an empty kind list, a nil service, an unknown target
or a kind without the provider's desired codec is refused with
`engine.ErrInvalidRegistration`.

`engine.Runtime.NormalizeObjects` resolves the target and refuses an unknown
one with `ptaherr.ErrUnsupportedDialect` before any owner is asked. It sends
each owner one batch: the declared objects of its kinds, the observations of
the same kinds, the coverage of those kinds, and the request's
`schemaext.ProbeSession`. Objects of a kind no owner normalizes pass through
unchanged and are not snapshotted, so a target without a normalizer returns
the declaration it was given.

A reply must be `Complete` and return every
object under its identity and kind with the source coverage unchanged;
otherwise the call fails with `schemaext.ErrInvalidValue`. An owner error, a
refused reply and cancellation return no result. Objects keep their identity
order. `engine.SchemaRuntime`, `migration/schemadiff.DatabaseRuntime` and
`migration/generator.Runtime` include the method, so a live comparison
normalizes declarations before it compares them.

`engine.Provider.FacetNormalizations` registers the corresponding service for
settings attached to common objects. A registration names its target, model
kinds and common owner kinds, and requires both desired and observed codecs.
`engine.Runtime.NormalizeFacets` sends each owner one batch of active settings,
source coverage, parent presence and the probe session. Target exclusions and
unregistered model kinds pass through without probes. A reply retains each
subject, kind and target binding, plus the source coverage; errors and
cancellation discard all batches. Returned records keep the input order.

`schemaext.FacetNormalizationService` is part of the live comparison and
migration runtime contracts. `CompareWithDatabase` binds facet subjects to the
connection's identifier semantics before dispatch, then uses the returned
settings for validation and comparison. An ordinary current table remains a
present parent even when it has no facet. Pure comparison performs no probes.
These request and result models keep owner payloads behind registered codecs;
a transport adapter implements the same service and probe-session contract.

A `schemaext.ProbeSession` runs one body inside a transaction it rolls back
whatever the body does. It answers `ran == false` with a nil error when no
isolated transaction is available; the body did not run, and an owner treats
every probe as unanswered. Object normalizers refuse a nil session. A facet normalizer with a nil session
performs no probes and leaves missing target facts unanswered.
A `dbschema.DatabaseConnection` is a probe session.
`schemadiff.Connection` is what a database-aware comparison takes: a probe
session that also reports the server's `Info` and resolves identifier
semantics. A `dbschema.DatabaseConnection` implements it, and the comparison
does not link the schema readers through it. A nil `Connection`, one that holds
a nil pointer included, is refused with `ErrInvalidSchemaDiff`.

`schemadiff.ResolveGeneratedExpressions` asks a `Connection`, usually a dev
database, how it stores each declared generated column that the current state
also holds as generated. Only PostgreSQL and YugabyteDB are asked; elsewhere the
result is nil. Put in `config.CompareOptions.GeneratedExpressions`, the answers
are what `CompareWithDatabase` compares, and the comparison asks its own
connection only about the columns they leave out. An answer with `Resolved`
false is a column the server refused to spell, and a
`schemadiff.GeneratedExpressionRefusal` beside the map carries the server's
reason. A nil desired schema or database returns no answers, and a nil
connection is refused.

`schemaext.ComparisonRequest.DeclaredRelations` and
`schemaext.ObjectComparisonRequest.DeclaredRelations` name the tables, views and
materialized views the desired schema declares, each identity's kind saying
which, for an owner whose objects hold their names as relations or reference
one. A table has the identity its parent has. The runtime refuses an entry that
is not a named table, view or materialized view with
`schemaext.ErrInvalidValue`, sends the owner a copy in identity order, and
leaves the caller's slice unchanged. A nil list declares none.

`schemaext.ComparisonRequest.DeclaredRoles` and
`schemaext.ObjectComparisonRequest.DeclaredRoles` name the common roles the
desired schema manages, under the request's identifier rules. They do not add
roles found only in the catalog or named only by a privilege. An empty list
manages none. The runtime validates unqualified role identities, orders them,
and gives each service an independent copy. Owners can decide which existing
state they may remove from this captured batch without reading the server.

`schemaext.ObjectComparisonRequest.DeclaredObjects` names the desired objects
of the models an owner reads beside its own, the kinds its
`engine.ObjectComparison.DeclaredKinds` lists, such as the topics another owner
compares for an owner of transfers that read them. The runtime fills it for
each owner from the request's whole desired schema, in identity order and each
once, and replaces what a caller set; an owner that lists no declared kind
receives none. Registration refuses a declared kind the owner does not register
a desired model for, one named twice and one of the owner's own kinds with
`engine.ErrInvalidRegistration`.

`schemaext.ObjectComparisonRequest.DeclaredFacets` carries desired facets, each
with its owner. A caller names the desired facets of the whole comparison; the
runtime gives each owner the records of the facet kinds its
`engine.ObjectComparison.DeclaredFacetKinds` lists, each record holding only
those kinds with a value, in owner order, such as the changefeeds of each
declared table for an owner of transfers that read them. An owner that lists no
declared facet kind receives none. Registration refuses a declared facet kind
as it refuses a declared kind.

`schemaext.ObjectComparisonRequest.CurrentContext` is the current state of the
models an owner reads beside its own, for an owner whose
`engine.ObjectComparison.CurrentContext` is set: the current objects of its
declared kinds, the current facets of its declared facet kinds, each record
holding only those kinds with a value, in owner order, and the current coverage
of all those kinds, such as the topics and changefeeds the read holds for an
owner of transfers that read them. The runtime fills it from the request's
whole current state and from `CurrentFacets`, the current facets a caller
names for the whole comparison, and replaces what a caller set; another owner
receives the zero value. Registration refuses an owner that reads a current
context and names no declared kind or declared facet kind, or names one its
owner registers no observed model for, with `engine.ErrInvalidRegistration`.

`schemaext.ComparisonRequest.Exclusions` and `DeclaredColumns`, and the same
fields of `schemaext.ObjectComparisonRequest`, give an owner the run's context.
An `Exclusion` is a subject the configuration leaves out, by a kind of the
common not-described vocabulary and a name spelled exactly as configured: the
owner plans nothing for it and reports nothing undecided about it. The runtime
refuses an exclusion of a kind it does not read. `config.CompareOptions.Exclusions`
turns the extension ignore list into exclusions. A `DeclaredColumn` is a
column the desired schema declares, with its table and its type as spelled,
for an owner whose objects a column may depend on.

`schemaext.Requirer` is a desired value that cannot exist without other
objects, such as a TimescaleDB hypertable without its extension. It names them
under a common kind, such as `objectidentity.KindExtension`, so the owner of
the value does not import the owner of the object. The runtime collects what
the desired objects and facets require and sends it to every object owner as
`schemaext.ObjectComparisonRequest.Required`, in identity order and each once.
It refuses an identity without a kind or a name with `schemaext.ErrInvalidValue`.
`Requires()` returns `([]objectidentity.ID, error)`. An unresolved dependency
context returns an error before comparison, selection, or rendering; an empty
list means the value has no dependencies.
An owner does not plan the removal of an object `Required` names, even when the
desired source claims to describe every object of its kind.

`schemaext.ComparisonRequest.DatabasePath`,
`schemaext.ObjectComparisonRequest.DatabasePath` and
`featureplan.Request.DatabasePath` carry the absolute path of the database the
state describes, such as `/local`, so an owner can read a path an object or a
statement writes absolute against it. The comparison host takes it from the
read (`catalog.Database.DatabasePath`) and the planning hosts from the diff
(`difftypes.SchemaDiff.CurrentDatabasePath`); the runtime sends every batch the
caller's value. It is empty when the target has none or the caller does not
know it, as for a declaration rendered without a database, and an owner then
cannot tell an absolute path of this database from one of another.

`atlascompat.DBSchemaToGoSchema` requires a context, target name, and an
`atlascompat.ConversionRuntime`, which selects the target's feature conversion
and its comparison rules; a default the target's column rules read as a literal
is carried as its value. It returns a schema and an error, and refuses a target
the runtime did not register. `FacetSlots` on the desired
and observed database models enumerates the mutable slots holding immutable
facet collections, so representation converters account for every common scope.
A desired table carries the settings of the primary key it declares in
`schemamodel.Table.PrimaryKeyFacets`, a PRIMARY KEY constraint in its own
`Facets`; the catalog holds them on the PRIMARY KEY constraint. A key folded
into its table keeps them, and one written as a constraint does too.

`core/renderer.Extensions` freezes local handlers by kind, payload type, and
statement role. It refuses unknown kinds, incorrect types, and unsupported
roles before rendering. A supported standalone ALTER payload requires its real
parent; validation never invents a table. Non-owning targets refuse the
extension even when the caller supplies another target's capabilities.
Handlers run inside the provider's batched rendering service.

Payloads may supply local `schemaext.EffectSource` metadata for safety reports.
Missing, invalid, or unexplained effects require manual review at the
`Destructive` severity. Schema reversal cannot restore records or consumer
positions lost when a changefeed is dropped.

A change or operation payload that affects what roles may read or write also
implements `schemaext.AccessEffectSource`. Its `schemaext.AccessEffect` is
separate from `Effect`. `Access` is one of these values, and `Reason` is a
required one-line explanation:

- `AccessWidens`: the change can grant access, even if it also restricts some.
- `AccessNarrows`: the change can remove access and cannot grant any.
- `AccessUnchanged`: the owner established that no role gains or loses access.
  Unchanged predicate text alone does not establish it.
- `AccessUnknown`: the owner cannot establish the effect.

The owner computes the assessment while it holds the captured model,
enforcement state, and sibling objects, and stores it in the payload as data.
`Access.Valid` and `AccessEffect.Validate` reject the zero value, other
spellings, and a reason that is empty, not valid UTF-8, padded with white
space, or that holds a control character or a line or paragraph separator,
with `ErrInvalidValue`. The JSON form is the record
`{"access": ..., "reason": ...}`. Encoding or decoding an invalid record fails.
Decoding refuses unknown, duplicate, or missing fields, a key spelled in
another letter case, and a value that is not a string. An owner embeds
`schemaext.AccessEffectSchema()` in its codec `Definition`, so the definition
hash follows the record shape; its reason pattern states the same constraint
`Validate` enforces.

Codec snapshots, encoding, decoding, and `ChangeRecord.Clone` refuse a payload
that implements the interface without a valid assessment, and refuse a clone
that lost it. A codec that drops the record therefore fails when it decodes,
and a planning reply whose operation lacks one is refused with no partial
result. `ValidatePayload` checks identity only, so a codec prototype needs no
assessment. A payload without the interface makes no claim about access.

`migration/safety` reads the assessment beside the lifecycle effect and takes
the higher severity. `AccessWidens` and `AccessUnknown` are `Destructive`,
`AccessNarrows` is `Warning`, and `AccessUnchanged` adds nothing. An assessment
it cannot validate is reported as `AccessUnknown`, never as unchanged.

`core/ast.PlacementOf` classifies how a node carries owner operations:
`NoExtension`, `IsolatedExtension` for a node that is exactly one owner
operation (an `ExtensionStatement`, an `ExtensionAlterOperation`, an ALTER
TABLE whose only operation is one, or a statement list holding only such a
node), and `MixedExtension` for a node holding an owner operation beside other
work or more than one. `OwnerOperations` returns the owner payloads a node
carries, read from the same node shapes.
`migration/planner.GenerateSchemaDiffASTWithOptions` refuses a plan containing
a `MixedExtension` node with an error wrapping
`migration/planner.ErrInvalidPlan`, whichever planner built it. That error
names a planner that broke the planning contract, not a defect in the diff, so
it is not `ptaherr.ErrInvalidSchemaDiff`. The bundled planners build every
owner operation as a node of its own.

`StatementAssessment.Access` and `AccessReason` report the assessment for each
statement an isolated owner operation rendered, and stay empty for every
statement no owner operation rendered. Every statement of an isolated node
takes that node's verdict, and only its own: a policy beside a `DROP TABLE` in
the plan keeps its verdict, and two policies keep two. A statement rendered by
a `MixedExtension` node takes the node's verdict raised to `Destructive`, with
an unknown access effect when the owner operation makes an access claim,
because which of its statements the operation wrote is not known. Raising
keeps a widening the node established. Nothing is rendered twice. A node
carrying several assessed operations reports the strongest, in the order
unchanged, narrows, unknown, widens. The text and HTML reports print it under
the statement. `AccessSeverity` is the severity an assessment requires.

`ClassifySchemaDiff` counts assessed changes under
`feature_access_widened:<kind>`, `feature_access_narrowed:<kind>`,
`feature_access_unchanged:<kind>`, and `feature_access_unknown:<kind>`, apart
from their `feature_changes:<kind>` lifecycle finding. A change that cannot be
snapshotted, an invalid assessment included, is counted as `Destructive` under
`feature_changes:<kind>` and, when it declares an assessment,
`feature_access_unknown:<kind>`; the kind is left out only when the change
names no valid one. Encoding the same diff through the owners' codecs refuses
that change instead. Comparison snapshots every change through its owner's
codec, so only a diff assembled by hand carries one.

`migration/safety.Inventory` counts each kind of object the comparison pairs
one by one on both sides: the desired side is the pairs in
`difftypes.SchemaDiff.Matched` and the additions, and the database side the
pairs and the removals, with the additions and the removals counted as
`ClassifySchemaDiff` counts them, so a kind with no finding counts the same on
both sides. `Kind` is the stem of the kind's findings. A kind neither side holds
is left out and the entries are sorted by kind. `difftypes.MatchedCounts`
documents what each pair count holds; a diff assembled by hand carries zero
pairs. A feature owner's objects are not counted. `functions_removed` counts the
procedures a diff removes beside the functions.

`ClassifySchemaDiff` counts every change a comparison reports under at least
one category, so a diff for which `HasChanges` answers true has findings. A
modified table or enum type is counted by what changed in it. The categories
and their severities are listed on the drift findings reference page,
`docs/site/src/content/docs/reference/drift-findings.md`.

`migration/safety.FindingCategories` returns every category
`ClassifySchemaDiff` can report, sorted by name, as `FindingCategory` values:
the severities a finding of the category can carry, from the lowest rank to
the highest, and whether it is written alone (`Bare`) or followed by a colon
and a feature owner's change kind (`Qualified`). It reads the declarations the
classifier counts from, and each call returns a new slice. The drift command
writes it, with the reference rows' and the undecided objects' categories, to
`docs/drift-findings.json`.

`migration/planner.GenerateSchemaDiffRenderedPlan` plans and renders a diff
once and returns a `RenderedPlan`: the rendering request, which holds the
planned nodes, and one fragment per node. `Units()` returns SQL or native
operations with their input-node indexes. It clones native payloads and retains
exact execution boundaries. SQL scripts use the target's statement splitter.

`PlannedStatements` requires a complete SQL projection. It splits it one
fragment at a time and gives each statement the index of the node that
rendered it, or -1 for a comment no statement follows. A comment-only piece of
a fragment joins the next statement and takes its node, and no fragment's
statements run into the next fragment's. `Statements` is the SQL of
`PlannedStatements`, and `SQL` the joined script; they are what
`GenerateSchemaDiffSQLStatementsWithOptions` and
`GenerateSchemaDiffSQLWithOptions` return for the same input. These SQL
projections now return errors and refuse native operations without returning a
partial plan. This changes the Go API; pre-v1, so no compatibility is owed.

`safety.OwnerVerdicts` takes the planned nodes and that provenance and returns,
position for position, the verdict of the owner operation that rendered each
statement, or a zero assessment. A statement an owner operation rendered always
carries a severity. Nothing is split, counted or compared there, and an index
outside the nodes is refused with `renderer.ErrInvalidResult`. `Fold` attaches
a verdict to the same statement classified from its text: the severity only
rises and the strongest access assessment is kept.

`safety.ColumnVerdicts` takes the planned nodes, that provenance and the statements,
and returns, position for position, what a column modification establishes that a
statement's words cannot say, or a zero assessment: a verdict the node reports as
`Destructive`, or a dropped default. `ALTER COLUMN c TYPE timestamp(0)` reads the same
whatever type it replaces. A node that renders several statements gives its verdict
only to one that changes the type or restates the column.

`core/difftypes.ColumnDiff` and `core/ast.ModifyColumnOperation` carry `TypeNarrows`, the
comparison's answer on the target engine, since a type that declares no size or precision
holds what the engine says. `ColumnDiff.PreviousType` is the type the column holds as the catalog spells
it, since the `type` entry of `Changes` may hold a folded name with the size gone.
`safety.IsTypeNarrowing` has no engine, and answers false for a transition that declares a
size or a precision on one side only, or that names `real` or `float`, each of which is
four bytes on one engine and eight on another.

`ColumnDiff.Rounding` describes a forward conversion that changes a value without
an error: fewer digits after the point, including a float under a decimal or an
integer, fewer significant digits under a floating-point type, no time of day
under a date, or no time zone, and on the
PostgreSQL family and ClickHouse an array whose elements change that way, and on
ClickHouse a Map or a Tuple whose elements do. `ReverseRounding`
records the reverse conversion independently; a widening can have only
`ReverseRounding`, since new values can need more digits when it is rolled back.

Each contains the engine's type spellings and whether the conversion is
temporal; the kind of loss is read from the two types. A nil pointer means that direction has no
recognized rounding conversion. The bidirectional generator swaps these facts
when reversing the diff and writes each direction's value checks into its own
migration file.

A saved schema plan uses `OwnerVerdicts`, `ColumnVerdicts` and `Fold`, and the column
verdict marks no statement `owned`. The JSON plan marks each
statement an owner operation rendered with `owned` and records `access`,
`access_reason`, and the owner's higher verdict. Reading a plan refuses an
unrecognized access value, an access value without its reason, a reason
without a value, an access value on a statement that is not `owned`, and a
severity below the one the access value requires.

An `--edit` that leaves the statement sequence as it was, comments and
whitespace aside, keeps every recorded verdict by position. After any other
edit, a statement whose text the plan recorded takes the strongest verdict
recorded for that text. When the plan carried an `owned` statement, every
statement that carries an owner verdict and every statement the edit
introduced is then raised to `Destructive` with an unknown access effect; the
raise keeps the reason the statement had and never lowers an access value. The
edit does not try to decide which changes leave an owner's verdict valid;
planning again gives fresh verdicts. The Atlas `.plan.hcl` format stores SQL
alone, so a plan read back from it has only the text verdict.

`feature/pgpolicy` owns the PostgreSQL row-security models of ADR 0020. A
policy is a feature object of `PolicyKind`, identified by its schema, table and
name through `PolicyRef`, so two tables may each hold a policy of one name.
`DesiredPolicy` declares the command, the role selectors, optional USING and
WITH CHECK expressions, permissive or restrictive composition, and a comment.
An omitted value requests PostgreSQL's default (ALL, PUBLIC, permissive), and a
nil expression declares no clause. `ObservedPolicy` holds what `pg_policy`
reports, every value definite.

A `RoleSelector` is a keyword or a role name and never both, and a name keeps
its exact bytes. PostgreSQL reserves the role names `public` and `none` and
stores `TO "public"` as PUBLIC, so neither is accepted as a name; PUBLIC is the
keyword, and it stands alone, because the server keeps only PUBLIC from a list
that names other roles beside it. An observation carries only the PUBLIC
keyword, because the catalog resolves the others to a role when the policy is
created. The role list is a set: equality and the canonical encoding ignore its
order, and a reader records a role `polroles` lists twice once. `PolicyRef`
takes its parts as the catalog stores them, untrimmed, because PostgreSQL keeps
a policy named ` p` beside one named `p`.

`DesiredTableState` and `ObservedTableState` are a table facet
of `TableStateKind` that holds ENABLE and FORCE ROW LEVEL SECURITY as
independent flags. The codecs refuse unknown, null, empty and case-variant
keys, a clause the command does not take, and an empty expression, and a
refused value is a `schemaext.InvalidModelError`.

Changes and operations carry the owner's access assessment as data.
`PolicyChange` holds the observed and declared policy, the comparison's
comment-only finding, which the operands cannot show because the catalog
respells expressions, and an `AccessEffect`. `TableStateChange` holds both
switch states. `PolicyAccess` and `TableStateAccess` assess what a change can
do:

- a permissive policy that reaches more commands or roles can widen access,
  and a restrictive one can only narrow it;
- a changed expression, and a role keyword the server resolves when the
  policy is created, are unknown;
- ENABLE and FORCE narrow, DISABLE and NO FORCE widen, and FORCE matters only
  while row security is enabled.

`UnenforcedAccess` is the assessment for a table that enforces row security
neither before nor after the change, and `CreatedTableAccess` the assessment
for a statement on a table the plan creates, which no role could read before.
`PolicyOperation`,
`PolicyCommentOperation` and `TableStateOperation` are the statement payloads.
A comment is its own operation, gated by `capability.PolicyComments`, because
CockroachDB holds policies and not their comments.

The change and operation codecs check each operand, and each change inside an
operation, with its own codec. The model's wire rules hold there too, and a
value encodes to the same bytes nested as alone. A refused value is a
`schemaext.InvalidModelError`.

`feature/pgpolicy/policyrender` renders the payloads for the PostgreSQL
family. CREATE POLICY writes only what the declaration names, so PostgreSQL
applies its own defaults. `PolicyChange.CanAlter` selects ALTER POLICY when the
effective command and composition agree and no clause is removed. Other
definition changes use DROP and CREATE. ENABLE precedes FORCE. The TO list is
written in the canonical role order, and `CreateStatement` is the one place
the statement is written. `LowerTableFacets`
turns a new table's declared switches into the statements that follow its
CREATE TABLE. The builtin runtime registers the change and operation codecs and
composes the handlers on every PostgreSQL-family target.

A declaration can carry a connected server's spelling of itself,
`DesiredPolicy.Normalized`: the role list and clauses as `pg_policy` would
report them. PostgreSQL stores a clause as a parse tree whose casts depend on
the column types, and it records the role CURRENT_USER and its siblings
resolved to, so the declared text alone differs from the catalog for a policy
nobody changed. `ComparedRoles` is the role list a comparison and the access
assessment hold against an observation. `DesiredPolicy.Observed` and
`ObservedPolicy.Desired` project between the representations. A projected
policy with session role keywords sets `ObservedPolicy.UnresolvedRoles`
until the server supplies the role names.

`feature/pgpolicy/policycompare` compares policies by schema, table and name.
`PolicyService` resolves PostgreSQL's defaults (an omitted FOR is ALL, an
omitted TO is PUBLIC, an omitted AS is permissive), compares the role list as
a set, and compares the clauses through the server's spelling where a probe
attached one and through a textual fold otherwise. `TableStateService` compares
ENABLE and FORCE on surviving tables; where a source describes the switches, a
table without the facet has both off. Neither changes what a source could not
describe: an observed policy or switch it could not describe is adopted into
the effective declaration, and unread current state is undecided. A policy or
switch on a table the plan creates or drops belongs to the table's lifecycle.

`feature/pgpolicy/policyconvert` projects both models between representations.
`feature/pgpolicy/policyprobe` attaches the spelling: inside a rolled-back
transaction it copies the policy's table into `pg_temp` with `LIKE`, creates
the declared policy on the copy and reads `pg_policy` back. A probe the server
refuses, in a read-only transaction, for a role without SELECT on the table or
for a role that does not exist yet, is not an error, and neither is CockroachDB
refusing every such probe. The declaration then takes the database's spelling of
each clause that means the same, and is otherwise compared as declared.

`feature/pgpolicy/policyplan` plans the changes of surviving tables and the
policies of a table the plan creates. Every operation asks for the dependent
phase. A statement names its table as the source spelled it, so a table the
source left in the default schema is named without one. ALTER POLICY needs no
transaction and keeps the policy's comment; a separate comment step is planned
only when that comment changes. A change that needs DROP and CREATE requires
one transaction, and a declared comment is set after creation. A table's switches
are written under `TableStateSubject`, apart from the table the host alters.

The steps of one table run in access order: what can only narrow access first,
what can widen it last, and a change of unknown effect between, so a plan without a
transaction never admits more than its start or its end. A table the host drops
takes its policies and switches with it, and one it alters keeps them; a
rebuild is refused.

A table the host creates gets its policies from the owner, with unchanged
access, and its switches from the statements after its CREATE TABLE. A
whole-schema render has no phases, so there each declared policy is created
after every common step: its expressions may name any table, view or routine
the render creates.

`feature/pgpolicy/policyreverse` swaps a change's
operands, projects the forward declaration as the server reports it, and
assesses the access of each inverse again. Every inverse states that it does
not undo access the forward plan granted or withheld, and a policy TO a role
keyword nobody resolved is irreversible.

`feature/pgpolicy/policyreport` counts policies, and the tables whose
switches are on, for inventory and omission reports. A dropped policy and a
switch turned off are the changes that take state away (`RemovesState`).

The bundled runtime selects these services on PostgreSQL, CockroachDB and
YugabyteDB. No source or reader produces the models yet, so they act only on
values a caller builds.

`dialect/mssql/mssqlproperty` owns SQL Server extended properties. A property
is one feature object of `Kind`, addressed to the database, a schema, a table or
a column; `Property.Ref` folds every part, since the default collation compares
names without case, and keeps the table out of the parent slot, so the owner
plans it apart from the table's own transition. `DesiredProperty` and
`ObservedProperty` hold the value; a read records a value held under a type Ptah
cannot write back as unrepresentable coverage (`UnrepresentableValue`) instead
of a value. `DeclaredObject` binds a declaration to SQL Server. The package
holds every stage's service: `CompareService`, `PlanService`, which joins the
host's dependent window and reads the table or column a property is on,
`ReverseService`, `ConvertService`, `ReportService` and the render `Handlers`.

`mssqlproperty.RelationService` reports the table a property on a table or a
column hangs off as its attachment, so a DROP TABLE removes the property and a
scope keeps or leaves it with the table. `mssqlproperty.Selections` names a
property by the selector type `extended_property`, in its schema or, for one
on the database, by its name alone.

`mssqlproperty.Operation.Subject` is the object a planned property statement
acts on, the column, table or schema the property is on, and the safety report
names the statement by it; a property on the database has no subject.

`mssqlproperty.IsCommentName` reports a property named MS_Description in any
case. Ptah models that property as the comment of the object it is on, so the
owner declares none: the Go directive refuses it, and the SQL reader hands such
a call to the shared grammar, which reads it as the comment.

`feature/pgextension` owns the PostgreSQL extension model. An extension is a
database-wide feature object of `ExtensionKind`, identified by its exact name
through `Ref`; no folding makes two spellings one extension. `DesiredExtension`
declares an installation schema, a version, a comment and IF NOT EXISTS, and an
empty field leaves its choice to the server. `ObservedExtension` holds what
`pg_extension` reports, whether the extension may move to another schema, and
`Provides`, the catalog names the extension supplies that do not resolve
without it.

An `ObservedExtension` is a `schemaext.SchemaInstallation`, installed in the
schema `pg_extension` reports. A `DesiredExtension` is
`schemaext.Redeclarable`, and states IF NOT EXISTS as `schemaext.Guarded`.
`Subject` names an extension in a plan step's effects under the common
`objectidentity.KindExtension`, so another owner can order its steps after the
extension without importing this package.

A declaration made from a read also carries the read's `Provides`. No
statement writes it and no comparison reads it; an export uses it to keep an
extension a document still depends on. `Names` and `Select` read and filter
the extensions of a collection by name and leave every other object alone.

`Change` holds both operands and what the comparison established: the schema a
surviving extension moves to, resolved under the target's default, and whether
its comment changes. A version update needs no record of its own. `Operation`
is the payload of CREATE EXTENSION, ALTER EXTENSION ... UPDATE TO, ALTER
EXTENSION ... SET SCHEMA and DROP EXTENSION. Only a drop takes `IfExists` and
`Cascade`, and a plan's drop names IF EXISTS. `CommentOperation` is gated by
`capability.ExtensionComments`. The codecs refuse unknown, null, empty
and case-variant keys, and a refused value is a `schemaext.InvalidModelError`.

`feature/pgextension/extensionrender` renders the payloads for the PostgreSQL
family. CockroachDB creates an extension and does nothing else with one, so
an installation schema and every alteration are refused there. The
builtin runtime selects the owner, its reports included, on every
PostgreSQL-family target and composes the handlers there. The Go annotation,
YAML, HCL and SQL sources hand an extension declaration to the owner, and the
PostgreSQL reader hands it the installed extensions. A declaration without a
target scope reaches every target, and one outside the family skips or refuses
it by the off-target policy. A scope is different: a Go declaration whose
`dialects` names a target outside the family is refused, and so is a CREATE
EXTENSION in a SQL document read for one, which that target refuses as well.

The SQL source reads a migration's DROP EXTENSION and ALTER EXTENSION as the
`Operation` each performs, which migration lint and safety classify; a schema
document refuses both, because they declare nothing.

The schema model has no extension list of its own: `schemamodel.Database` and
`catalog.Database` hold an extension only as this owner's object. A Go parse
that does not select the owner declares nothing for an extension directive.

`feature/pgextension/extensioncompare` compares extensions by name. The
installation schema is compared under the target's default schema, the version
only where the declaration names one, and the comment only where the
declaration states one and the target stores it. An extension the run excludes
(`schemaext.Exclusion`) is never planned, in either direction. An extension a
declared column's type needs, one a desired value requires under
`objectidentity.KindExtension` (`schemaext.ObjectComparisonRequest.Required`),
one the server installs in every database, and one the desired source did not
describe is not dropped. None of them is created for that reason. One the read
could not establish is not created but reported undecided.

`feature/pgextension/extensionconvert` projects a declaration to the
observation it predicts and an observation to the declaration that keeps it.
A prediction sets `ObservedExtension.RelocationUnknown` because the server
determines whether an installed extension can move. A
`DesiredExtension` and a `Change` that installs or moves an extension name its
schema (`schemaext.SchemaPlacement`), and installing timescaledb provides
TimescaleDB's capabilities (`schemaext.CapabilityProvider`). The provider maps
the `extension` not-described kind onto the model.

`feature/pgextension/extensionplan` plans every operation in
`featureplan.PhasePrerequisite`: an installation and the comment it states, a
drop with the warning notes, and for a surviving extension the version, then
the schema, then the comment. A lower version and a move of an extension that
is not relocatable are refused, as the server refuses them, and so are an
installation schema and every change of an installed extension on
CockroachDB. `feature/pgextension/extensionreverse` drops what the forward
plan installed, installs again what it dropped, and moves an extension and its
comment back; a version stays where the forward plan put it, and the reversal
says so in a limitation. `feature/pgextension/extensionreport` counts
extensions under the `extensions` metric.

`feature/pgpublication` owns the PostgreSQL logical replication publication
model. A publication is a database-wide feature object of `PublicationKind`,
identified by its exact name through `Ref`; it lives in no schema and on no
table. `DesiredPublication` declares one of four membership forms: no members,
the tables it names (`Member`, a schema and a table), the schemas whose every
table it publishes, and `AllTables`. The forms stay apart because a table
created later joins a schema-wide or database-wide publication and no other.
A nil `Publish` publishes the four operations and an empty one publishes none;
`EffectivePublish` and `EffectiveGeneratedColumns` give the set and the setting
the server applies. An empty `Owner` leaves the owner unmanaged.
`ObservedPublication` holds what the catalog reports, a member's row filter and
column list included, which `FilterWords` spells.

`Change` holds both operands and what the comparison established: `Rebuild`
for a change to or from FOR ALL TABLES, which ALTER PUBLICATION cannot make,
the tables and schemas added and dropped otherwise, `Refiltered` for a member
whose row filter or column list differs, `Options`, and the declared `Owner`.
`Operation` is the payload of CREATE PUBLICATION, ALTER PUBLICATION ... ADD,
DROP and SET, ALTER PUBLICATION ... SET (options), ALTER PUBLICATION ... OWNER
TO and DROP PUBLICATION; every table is written with ONLY. The codecs refuse
unknown, null, empty and case-variant keys, and a refused value is a
`schemaext.InvalidModelError`. `Selections` names publications in a command's
scope by name alone, under the selector type `publication`; a selection of
schemas or tables names none.

`feature/pgpublication/publicationrender` renders the payloads on PostgreSQL
and refuses every other target, the rest of the PostgreSQL family included.
TABLES IN SCHEMA needs `capability.PublicationSchemas`, and
publish_generated_columns needs `capability.PublicationGeneratedColumns`;
`RefuseUnsupported` is the refusal a renderer and a planner share.

The builtin runtime selects the owner on PostgreSQL. The SQL and HCL sources hand a
publication declaration to the owner, and the PostgreSQL reader hands it the
publications of a read that covers every schema the database describes. A read
narrowed to some of them reports none and leaves the comparison undecided. The
SQL source reads a migration's ALTER PUBLICATION and DROP PUBLICATION as the
`Operation` each performs; a schema document refuses a DROP and an ALTER of a
publication it does not declare, and refuses a row filter, a column list and
TABLES IN SCHEMA CURRENT_SCHEMA by name.

`feature/pgpublication/publicationcompare` compares publications by name.
`Qualify` places a declared table that names no schema in `DefaultSchema`.
Membership is compared in its own form, the publish set and both settings as
the server applies them, and the owner only where the declaration names one.
A desired schema that declares no publication drops none: publications are
managed from the first one it declares, so one a replication consumer or an
image created stays until then. A publication the run excludes is never
planned, one the desired source could not describe is not dropped, and one
the read could not establish is not created but reported undecided.

`feature/pgpublication/publicationconvert` projects a declaration to the
observation it predicts and an observation to the declaration that keeps it.
`feature/pgpublication/publicationplan` plans every change in
`featureplan.PhaseDependent`, after the tables, schemas and roles a migration
creates and before the ones it drops, and orders a step after the host step
that creates what it reads. Within one change the steps run drop, create, add
members, drop members, options, owner. A rebuild is behavioral, and a
`Refiltered` member is refused. A whole-schema render creates a publication
after its tables and schemas. `feature/pgpublication/publicationreverse`
reverses a change member by member and option by option, and creates a dropped
publication again with the members, options and owner it had.
`feature/pgpublication/publicationreport` counts publications under the
`publications` metric.

`migration/generator.GenerateMigrationOptions.EnvironmentPublications` names
the publications the database held before the current state was built, as
`EnvironmentExtensions` names extensions; nil compares every publication the
database holds.

`feature/pgtype` owns the PostgreSQL user-defined types other than enums:
domains (`DomainKind`), composite types (`CompositeKind`) and range types
(`RangeKind`). Each type is a feature object identified by its schema and name
through `Ref`, under PostgreSQL's identifier rules; `QualifiedName` writes the
schema the source wrote. `DesiredDomain`, `DesiredComposite` and
`DesiredRange` declare a type, and the `Observed` models hold what the catalog
reports, a domain's named CHECK constraints included. Every value defines its
type through `schemaext.TypeDefiner` under the common
`objectidentity.KindDomain`, `KindComposite` or `KindRange`, so a host
qualifies, orders and compares by the type without importing this package.
`WithReferences` copies a declaration with the types, functions and collations
its definition names respelled, and leaves its expressions alone.

A domain declares any number of `DomainCheck` constraints, each with a name or
with none for the one the server assigns. `NormalizedDomain` holds what a
connected server answered about them and about the default: its spelling of an
expression, its refusal of one, or `Unanswered`, why it judged none. The
collation of a domain and of a composite attribute is spelled as a column's is:
the catalog's name, or both parts quoted for one that names its schema.

`DomainChange`, `CompositeChange` and `RangeChange` hold both operands and the
attributes the comparison found different. `DomainChange.CheckDelta` answers
which constraints an in-place change drops and adds. A composite type's change also
carries the attribute delta ALTER TYPE reaches the declaration with. A change
that declares a type creates it for a host (`schemaext.TypeCreator`), and a drop
removes state (`schemaext.StateRemoval`). The seven operations write CREATE
DOMAIN, ALTER DOMAIN, CREATE TYPE ... AS, ALTER TYPE ... ATTRIBUTE, CREATE TYPE
... AS RANGE, DROP DOMAIN or DROP TYPE, and COMMENT ON DOMAIN or COMMENT ON
TYPE. Each creation, alteration and comment names the capability key it needs.

`feature/pgtype/typerender` renders them for the PostgreSQL family. An
in-place CHECK change names the constraint it adds, so a rollback can drop it.
A change that creates a
type places it in the schema its identity names (`schemaext.SchemaPlacement`),
and a declaration that a server spelled predicts its observation in that
spelling. The bundled runtime selects the owner on every PostgreSQL-family
target, with its reports.

Go annotations, HCL, PostgreSQL SQL and the catalog reader produce owned
domain, composite and range objects. A source that names no target is read as
PostgreSQL's. A domain or composite type declared for Oracle is the Oracle type
owner's, `feature/oratype`. A declaration no selected owner reads, such as a
domain scoped to MySQL or a CREATE DOMAIN of a read that selected no type
owner, is refused with `ptaherr.ErrUnsupportedFeature`. The common
not-described kinds `domain` and `composite` stay common, and the runtime
folds them into each owner's coverage before it compares. The common schema
and AST models carry no domain, composite or range payload. Schema statistics
count `domains`, `composite_types` and `range_types` through the owners.

The HCL writer places declared `domain`, `composite` and `range` blocks among
the types (`hclext.UserTypes`). Go and HCL exports retain unknown range
coverage with a `notdescribed` annotation or `ptah:not-described` header.
Reading an export does not grant authority to remove types it did not inspect.
Quoted type, collation, operator class and function references retain their
case and schema.

`Selections` names the three kinds to a command's scope with the selector
types of the common types: `domain`, `composite_type` and `range`. The
scope, the strict compatibility policy, the declared schema list, schema
cleanup and annotation cleanup read an owner's type as the common type of its
kind, through `schemaext.TypeDefiner`, and a scope keeps one a kept column
names.

`feature/pgtype/typecompare` compares types by kind, schema and name. Type
spellings are compared in the form format_type reports, a composite type's
attributes in order and by name as the catalog spells it, and a range type's
optional attributes only where the declaration states or clears them. A
domain's CHECK and default are compared only in the server's spelling, which
`feature/pgtype/typeprobe` attaches by creating the declaration in pg_temp
inside a rolled-back transaction; without it they are written at creation and
never compared. A comment is compared only where the target stores the kind's
comment. A type the read could not establish is reported undecided, and one
the desired source did not describe or asked to default is not dropped.
`feature/pgtype/typeconvert` projects a declaration to the observation it
predicts and an observation to the declaration that keeps it.

`feature/pgtype/typeplan` plans creations, changes in place and rebuilds in
`featureplan.PhaseType`: the drops of rebuilt types first, ordered by what
the current definitions name, then every creation and its comment, ordered by
what the declarations name, then ALTER DOMAIN and ALTER TYPE ... ATTRIBUTE. A
domain whose only differences are its CHECK, default or NOT NULL changes in
place, and so does a composite type with an attribute delta
(`AttributeDelta`); everything else is a non-CASCADE drop and a creation, and
so is a changed type that names a rebuilt one. A type nothing declares is
dropped in that phase's removal window, with `IF EXISTS` and CASCADE only in
the annotated statement style, and the comment of a type
that survives joins `featureplan.PhaseDependent`. A type the target cannot
create is refused with the scope advice the common refusal gives.

A type over the row type of a table the plan creates, directly or through the
types it names, joins `featureplan.PhaseDefault` instead, after the table's
common step. A removed type over a table the plan drops joins it before the
table's drop, unless a later drop still uses the type; the common steps' type
reads say which. A table, column or routine the plan creates that uses such a
type, a type over a view the plan creates, and such a type that would be
rebuilt are refused.

`feature/pgtype/typereverse` drops what the forward plan created, creates
again what it dropped, and returns a surviving type to its observation. A
domain CHECK the forward plan adds in place carries a name the plan chose, the
sole constraint's own or `<domain>_check`, the name PostgreSQL gives an
unnamed one, so the reversal drops it by that name. `feature/pgtype/typereport` counts the three kinds under
`domains`, `composite_types` and `range_types`.

`feature/synonym` owns synonyms, the aliases SQL Server and Oracle resolve to
another object. A synonym is one feature object of `Kind`, identified by its
schema and name. `Synonym.Ref` keeps both as written, and `Synonym.RefWith`
applies a connection's identifier rules, which decide whether two spellings are
one alias. The target is not part of the identity, so a changed target is one
change. `TargetParts` reads a target of one to four parts from the right and
`DeclaredTarget` writes it back, an empty middle part included. `SameTarget`
compares two targets without their quoting, under the connection's identifier
rules, with an absent schema read as the default schema.

`DeclaredObject` binds a declaration to `Targets`, SQL
Server and Oracle. The package holds every stage's service: `CompareService`,
`PlanService`, `ReverseService`, `ConvertService`, `ReportService` and the
render `Handlers` for both targets. On SQL Server a planned change joins the
host's dependent window. On Oracle it joins the type window, and a separate
compile step joins the dependent window.

`synonym.Operation.Subject` is the synonym a planned statement creates or
drops, and the safety report names the statement by it. A retarget uses
`CREATE OR REPLACE SYNONYM` on Oracle. SQL Server drops the synonym and
creates it again.

`feature/pgaggregate` owns the user-defined aggregates of PostgreSQL and
YugabyteDB, its `Targets`. An aggregate is one feature object of `Kind`,
identified by its schema, name and argument types, which `Ref` builds under
PostgreSQL's identifier rules and `RefWith` under a connection's. `Desired` and
`Observed` share a `Definition`, whose fields are the options of `CREATE
AGGREGATE`. `Arguments` is the argument list as SQL writes it, and
`ParseArguments` reads it as an `ArgumentList`.

Both values implement `schemaext.RoutineDefiner`, and `Change` implements
`schemaext.RoutineCreator`, so a host orders the aggregate after the functions it
calls and before its callers. `Change.Recreate` marks a change that `CREATE OR
REPLACE AGGREGATE` cannot make. The package holds every stage's service and the
render handlers. `Operation` is the one payload, and its `Action` says whether it
creates, replaces, recreates, comments on or drops the aggregate.

`feature/oratype` owns Oracle's user-defined types: domains (`DomainKind`),
which Oracle 23 creates with CREATE DOMAIN, and object types
(`ObjectTypeKind`), created with CREATE TYPE ... AS OBJECT. An object type is
the subset the model describes: ordered, typed attributes with no methods and
no supertype, FINAL and instantiable. Each type is a feature object identified by its schema and name
through `Ref`, under Oracle's identifier rules, which compare names without
regard to ASCII case. Every value defines its type through
`schemaext.TypeDefiner` under the common `objectidentity.KindDomain` or
`KindComposite`.

`DomainChange` and `ObjectTypeChange` hold both operands and what the
comparison found different. The three operations write CREATE DOMAIN, CREATE
OR REPLACE TYPE ... AS OBJECT, and DROP DOMAIN or DROP TYPE, without FORCE. A
declared comment is written as a SQL comment line before the creation, since
Oracle stores none on either kind.

The package holds every stage's service for the Oracle target:

- `CompareService` compares a domain by its base type, in a canonical
  spelling, and its NOT NULL; a domain's CHECK and default are written at
  creation and never compared. An object type is compared by its attributes,
  in order, names without regard to case and types in the spelling the
  catalog reports (`SameAttributes`). A declared type the read recorded
  as unrepresentable, which it found and could not describe, is reported
  undecided rather than created.
- `PlanService` joins `featureplan.PhaseType`: creations before the routines
  and tables that may name a type, and drops after the tables. An object type
  whose attributes changed is replaced in place. A change of a domain's base
  type or NOT NULL is refused, naming the domain, since Oracle's ALTER DOMAIN
  changes neither. A domain on a release line without CREATE DOMAIN is
  refused with the scope advice the common refusal gives.
- `ReverseService`, `ConvertService`, `ReportService`, which counts under
  `domains` and `composite_types`, and the render `Handlers` complete it.

Go annotations scoped to Oracle, the `domain` and `composite` HCL blocks of an
Oracle document, Oracle SQL and the Oracle catalog reader produce its objects,
and the selector types are `domain` and `composite_type`.

`dialect/mssql/mssqlschema` owns the SQL Server security policy model of ADR
0020. A policy is one feature object of `SecurityPolicyKind`, identified by its
schema and name through `SecurityPolicyRef`, with no table parent, because one
policy may bind several tables. `DesiredSecurityPolicy` holds its predicates,
its state, its schema binding, whether replication agents skip it, and the Go
struct it was read from. Equality includes whether to resolve the
table and policy schemas at execution time. A nil `Enabled` or `SchemaBinding` requests SQL
Server's default, ON. Its `Normalized` predicates are the connected server's
spelling of the declared ones, attached by a probe before a live comparison
and never rendered. `ServerPredicates` reads them where a probe attached them,
and `UndecidedPredicates` names the predicates a probe has to ask about. `ObservedSecurityPolicy` holds what
`sys.security_policies` and `sys.security_predicates` report, every value
definite. Either may hold no predicate, as SQL Server allows.

Each `Predicate` keeps its table and its function as schema-qualified
`ObjectName`s, the function's arguments in parameter order, FILTER or BLOCK,
and for a block predicate the exact operation: AFTER INSERT, AFTER UPDATE,
BEFORE UPDATE or BEFORE DELETE, or none for every write. The predicates are a
set: equality and the canonical encoding ignore their order. Validation
refuses a filter predicate with an operation and two predicates for one
operation on one table, where a block predicate for every operation conflicts
with any other block predicate on that table. Two spellings of a table that
differ in letter case or trailing spaces count as one table, since a
case-insensitive database refuses them as one; a case-sensitive database would
accept them. A blank schema, name or argument is refused.

The decoders accept only what the encoders write, so an omitted value spelled
out, such as an empty struct name or argument list, is refused. Every refusal
of a value, from a validator, a codec or an object constructor, is a
`schemaext.InvalidModelError`; `ValidateSecurityPolicyRef` refuses an identity
with `schemaext.ErrInvalidValue`.

The package also holds the offline comparison the services share: `CompareArgument`
reads a declared predicate argument and the catalog's spelling as T-SQL
tokens, since SQL Server stores `tenant_id` as `[tenant_id]` and `CAST(t AS
int)` as `CONVERT([int],[t])`. Two single identifiers or literals agree or
differ, equal token sequences agree, and anything else is `Undecided`.
`ComparePolicy` applies that to whole policies under identifier rules,
comparing a declaration by its `Normalized` spelling where it has one, and
`EnabledTableConflicts` finds a table two enabled policies bind, which SQL
Server refuses with Msg 33264. `ParseInvocation` reads a predicate written as
a call of a two-part function, in a declaration's spelling or the catalog's,
and `CatalogPredicate` reads one row of `sys.security_predicates`.

The owner's services are registered for SQL Server in the bundled runtime. The
Go source declares a row-level security annotation scoped to SQL Server as a
security policy, and the owner's annotation encoder writes each policy back as
those annotations beside the tables it binds. It refuses a policy the
annotations cannot say: one turned off, not schema bound or not for
replication, one with a BEFORE UPDATE block predicate, and one binding no
table or a table the schema does not declare. The SQL Server reader reports
the policies a database holds, recording one whose predicate it cannot read as
uninspected. The shared row-level security model holds no SQL Server policy: a
shared policy or switch node that reaches the SQL Server renderer is named and
skipped.

- `mssqlcompare` pairs policies by schema and name. It plans a creation, a drop
  or a change carrying `mssqldiff.Assess`'s access effect, and reports a pair
  that differs only in arguments the server may have rewritten as undecided.
  It keeps an observed policy a description could not express, and refuses a
  desired schema in which two enabled policies bind one table.
- `mssqlrelation` names the tables and predicate functions a policy binds,
  complete only when every argument is a column or a literal.
- `mssqlplan` places a change in the dependent phase. Its step reads every
  table, function and argument column the policy binds before and after. When
  a table moves from one enabled policy to another, the step that releases it
  runs before the step that takes it, and both need the plan's transaction. A
  whole-schema render creates each policy after the common statements.
- `mssqldiff.SecurityPolicy.Edit` is the statement plan the renderer writes
  and the planner sizes its transaction by. Schema binding and replication are
  changed by drop and create, a slot is altered where both sides spell it the
  same, and the state is set around the predicate statements. A dropped and an
  added predicate of one type and operation go in two statements where some
  collation of SQL Server has the names of their tables as one.
- `mssqlconvert`, `mssqlreverse` and `mssqlreport` convert, reverse and count
  policies.
- `mssqlprobe` attaches the server's spelling of a declared policy whose
  comparison with the one the database holds is undecided. It creates the
  declaration turned off, under a probe name, with
  `mssqlrender.CreateStatement`, reads `sys.security_predicates` back, and
  rolls the creation back. A probe the server refuses leaves the declaration
  unanswered.

The options a SQL Server routine's header writes are a routine facet of the
same package, owned by `RoutineOwner`. `DesiredRoutineOptions` and
`ObservedRoutineOptions` of `RoutineOptionsKind` hold `RoutineOptions`: the
user the routine runs as, as `WITH EXECUTE AS 'name'` writes it, and
`SCHEMABINDING`, `RECOMPILE` and `RETURNS NULL ON NULL INPUT`, each as
`sys.sql_modules` reports it. A facet states at least one option. A routine
with no named principal runs as its caller or its owner, which its common
security mode states: `INVOKER` is `EXECUTE AS CALLER`, and `DEFINER` is
`EXECUTE AS OWNER`. A named principal is a `DEFINER` routine, and the renderer
refuses one beside `INVOKER`.

`WithRoutineOptions`, `WithObservedRoutineOptions` and `RoutineOptionsOf` add
and read the facet. `RoutineOptions.Same` compares two sets of options, the
principals as `SamePrincipal` compares them: preserving letter case and
ignoring trailing spaces. Live comparison resolves principal names under the
target catalog collation. Both facet values implement `IdentifierValue` so
the comparison includes those names. `RoutineOptionsCoverage` claims
a source describes the options. Only a SQL document and the reader describe
them; a source that does not, such as a Go annotation, leaves the routine's
options unmanaged.

- `mssqlcompare.RoutineOptionsService` reports an `mssqldiff.RoutineOptions`
  for a routine both sides hold whose options differ. A change replaces the
  routine, and `mssqlreverse.RoutineOptionsService` reverses it to the options
  the routine held.
- `mssqlconvert` converts the facet between its representations.

`dialect/mssql/mssqlroutine.Volatility` is the volatility the reader reports for
every SQL Server routine. T-SQL has no volatility clause, and the engine's
determinism verdict is no declaration's to state.

`engine/builtin.GetOrderedCreateStatements` and its capability-aware variant
render complete schema DDL fail-closed. Non-SQLite targets return all table
creation statements before phase-two foreign keys; SQLite keeps foreign keys
inline. Invalid or unsupported foreign keys return typed errors and no partial
statement list. Foreign-key-capable capability sets select exactly one
referenced-key policy: `ForeignKeysRequireUniqueReference`,
`ForeignKeysRequireIndexedReference`, or `ForeignKeysCreateBackingIndex`.
`ValidateSchema` and `ValidateSchemaWithCapabilities` run the same complete
schema validation without rendering SQL. The selected built-in validation service
uses those checks before comparison produces a diff for planning.

Validation also refuses a declaration the server would not keep as written,
which the render accepts because a render describes a server's schema too: on
MySQL and MariaDB, an ENUM value or a SET member that ends in a space, in a
column that does not take the binary character set.

`GetOrderedCreateStatementsReportingOmissions` renders the same statements and
also returns the declarations the target did not carry, as `renderer.Omission`
values. The record belongs to the neutral rendering contract.
It is the same render rather than a second one, so the statements it returns
equal what the capability-aware variant returns for the same arguments.

A `renderer.Omission` names the target, a stable `Reason`, the owning object, the lost
property where a property rather than the object was lost, the declared value,
and a remedy only where one works on that target. The order is deterministic
and does not follow the walk.

A refusal is an error, not an omission: a non-nil error carries no statements
and no omissions, because nothing was rendered for a declaration to be missing
from. Reporting is not exhaustive over every property every dialect drops. It
covers what a renderer names as skipped, the table options a target cannot
carry, the comments a target does not store, an index's partial condition and
operator class, and a column's identity clauses. stokaro/ptah#2983 records what
remains.

An object whose key payload is empty is refused with
`ptaherr.ErrInvalidSchemaDiff` before any statement is emitted:

- an index naming no column and no expression;
- a UNIQUE or PRIMARY KEY constraint naming no column;
- a CHECK constraint carrying no expression.

These are not dialect refusals. No engine accepts the shape, so the guard sits
on the AST that both entry points converge on and `RenderSQL` refuses the same
nodes. A blank column name counts as no column, because a structured key part
carrying only a direction or a prefix length converts to one.

`core/ast` models DDL as a tree of nodes. The dialect engines in
`engine/builtin` turn that tree into schema SQL. `core/query` models DML
and provides fluent builders for SELECT, INSERT, UPDATE, and DELETE.
`FromSchema`, `FromSchemaAs`, `JoinSchema`, and the write builders'
`InSchema` take the schema separately from the table name.

`RenderSelect`, `RenderInsert`, `RenderUpdate`, and `RenderDelete` return
parameterized SQL and its arguments for a named dialect. Each renderer has
a `WithCapabilities` variant that takes the capabilities of a release line.
On YDB the arguments are `sql.NamedArg` values named after the placeholders.
`RegisterDialect` adds an engine to the query builder alone. It takes a
`Spelling` with the descriptor's fields, such as the query dialect an
executable provider declares.

`core/ast.RevokePrivilegeNode.GrantedBy` and `SetGrantedBy` select the catalog
grantor whose permission row a SQL Server revoke removes. The name is decoded
and preserved verbatim. SQL Server writes `AS [grantor]` after `CASCADE` when
present; an empty name leaves out `AS`. Other built-in dialects leave this
SQL Server-specific field out. A plan built from a live SQL Server read names
every grantor holding a permission the comparison removes.
Generated inverse statements without a captured grantor retain the default
grantor of the statement being reversed.

`core/astbuilder` builds `core/ast` nodes by method chaining instead of by
nested struct literals. `NewTable` and `NewIndex` return one statement node;
`NewSchema` returns an `*ast.StatementList`. The builders return AST types and
nothing of their own, so a chain and a hand-written literal mix freely, and a
node the builders do not model stays reachable through `core/ast` directly. The
schema-scoped types — `SchemaTableBuilder` and its siblings — carry the same
configuration methods as the standalone ones and differ in where `End` returns.

Opening a table or index adds it to the schema immediately in opening order.
Calling `End` returns the parent without adding a second statement.
AST constructors and setters copy slice arguments, including variadic lists.
Both table builders take matching local and referenced column lists through
`CompositeForeignKey`. Use `ForeignKey` for a single column.
Nothing here validates: an unknown type, an unresolved foreign key, or an
unparsable default reaches the AST and is reported by `engine/builtin` or by the
database.

`core/yamlschema` reads a desired schema written in Ptah's YAML format. `Parse`
takes the document as bytes and `ParseFile` reads it from a path; both return
the `*schemamodel.Database` that Go annotations, HCL, SQL, and DBML also
produce, and nothing downstream can tell which reader filled it. Parsing is
strict in two ways: an unknown key is an error rather than a silent drop, and a
second YAML document in the same stream is refused rather than ignored.
`core/schemasource` covers the other direction — an external program that
writes YAML to its standard output — and parses that output through this
package.

Both entry points take the caller context followed by a `yamlext.Set`: the feature owners whose models
the document can declare. `core/yamlext` is that contract. An `Extension`
names its owner, the models it claims and the knowledge a YAML document holds
about them; `engine.Provider.YAML` registers it, and `engine.Runtime.YAML`
returns the frozen set. A document claims knowledge of an owner's models only
when the parse selects the owner, so a parse without it leaves them unknown
rather than absent. The zero set is refused with `yamlext.ErrUnselected`, and
`yamlext.None` selects no owner on purpose.

An owner may also read top-level keys of its own. Each `yamlext.Section` names
a key and decodes its value through a callback. The callback refuses a key the
owner's type does not declare and names the line, as the frontend does for its
own keys. The decoder receives the document's tables, and `Tables.Find`
applies the document's rule for a table reference. It returns objects and
facets of those tables. A key that no selected owner reads is unknown and
refused, so a parse without the owner refuses the owner's section instead of
dropping it.

An owner that needs the whole document sets `Extension.Document` and declares
its top-level `Sections` and table `EntrySections` without local decoders.
The frontend invokes it once, including when every claimed key is absent.
`yamlext.Document` carries the original bytes and filename, all resolved common
table bindings, and the owner's present fragments in source order. YAML nodes
retain scalar spelling, tags, explicit nulls, aliases, sequence order, and line
and column positions. Each owner receives a private copy. Duplicate mapping
keys and cyclic aliases in captured fragments are refused before dispatch.

A document owner may claim one group of a table entry's `platform` key. An
`EntrySection` whose key is `yamlext.PlatformKeyPrefix` and a group name, such
as `platform.ydb`, hands the owner the value of `platform: {ydb: ...}` of each
table that writes it, as a fragment with the path `tables`, the table key and
the claimed key. `yamlext.PlatformGroup` reads the key, and `Set.PlatformGroups`
lists the groups the owners of a set claim. The claimed group is the owner's:
the frontend leaves it out of the table's `Overrides`. The same group written
under `overrides`, and every group nobody claims, stay in `Overrides`. Only a
document owner can claim a group, and any other dotted table key is refused when
the set is built.

A document owner may also claim a key of a column or an index entry: an
`EntrySection` with `Entry` set to `yamlext.EntryColumn` or
`yamlext.EntryIndex`. Its fragment's path names the entry, as `Fragment`
lists the shapes and `Fragment.Entry` reads them, a table's `columns` and
`fields`, its `indexes` and the top-level `indexes` among them, and
`Fragment.Name` is the name the entry declares. A top-level index key needs a
table the document declares.

A document owner may read the index entries of some types in place of the
frontend: `Extension.ReadsIndex` reports whether it reads a written type, and
needs `Document`. The frontend builds no index of such an entry and hands it as
one fragment at the entry's path, with `Fragment.Index` holding what the
frontend read of it and the values of the owner's keys of index entries.
`Set.IndexOwner` names the owner of a type.

`EntrySection.Reads` names keys of the entry itself the owner reads with its
own, such as an index's `type`: a fragment carries the ones the entry writes in
`Fragment.Inherited`, and each stays the frontend's key. A read that is not a
key of the frontend's entry is refused when the document is parsed. A
contribution's `Column` or `Index` attaches its facet to that column or index
of its table, and one the table does not declare is refused. A key of a column
entry that no selected owner reads is refused as unknown, naming its line.

`DocumentResult` returns contributions and explicit desired coverage together.
No objects does not imply absence, and no coverage record means uninspected.
The set refuses undeclared model kinds, another owner's coverage, invalid table
bindings, and mixing document callbacks with local decoding or coverage for the
same owner. Cancellation or an owner failure returns no partial result. These
contracts support process adapters without importing the provider SDK into core;
the adapter owns conversion to the negotiated source protocol.

An owner may also read entries of the frontend's own keys that their target
scope makes its own. This is the YAML twin of `annotation.TargetScope`: the
row-security owner reads `rls_policies` and `rls_enabled_tables` entries
without a scope or scoped to PostgreSQL-family targets. `Set.TargetOwner`
routes an entry by the rule the Go annotation contract applies, and the
owner's `Entries` reads every routed entry of a document at once. An entry
reaches the owner as the attribute map the Go annotation of the same
declaration carries, so one reader serves both frontends. `Extension.Cover`
narrows the document's claim by what it declares of the owner's models.

An owner may add keys to the frontend's table, index, function, and
materialized-view entries too. `EntryMaterializedView` selects `matviews`. An
`EntryAttributes` names scalar keys. Its `Reads` can also request an index's
`type` and `ops` when the entry supplies them. `NewSet` rejects reads of
other keys or on other entries. An `EntrySection` reads a table key whose value is not a scalar,
such as a table's changefeeds, through the same strict decode callback a
`Section` gets.

`core/sqlext` is the SQL schema reader's contract with the owners whose syntax
a SQL document carries. An `Extension` names its owner and targets and
registers each piece of syntax as a `Pattern`: a `Site` where it stands, the
words it opens with, the words that may or may not follow them, the words that
end it, and whether a document that names no target consults it too.

An `Extension` may also state `Statements`, the `StatementFacts` of its
targets' servers that the reader follows for a target no dialect descriptor
describes, such as whether `DROP VIEW IF EXISTS` of a table's name is skipped.
One owner states them for a target, `Set.Statements` answers them, and the zero
value is the answer that accepts nothing a server could refuse.

Matching is data, so the reader finds every span with its own lexer. It hands
an owner's `Parser` every span of one document in one call and applies the
`Value` it returns for each: an index or named child objects a table element
or an ALTER TABLE operation declares, the owner's operation payload, or facets of a view, a
table, a column, a key or a routine.

A `Claim` states its place twice. `Offset` is where the span starts in the
text the reader read, which an owner's refusal states with `ptaherr.At`.
`Written` is a `Position` in the document as its author wrote it: the byte
offset, and the line and the column counted in bytes, which differ from
`Offset` where the reader rewrote a client delimiter directive.
`Request.Length` is that document's length. An owner that records where a span
stands, such as a provider that sends the span over its own wire, reads those.

A `Claim` also carries the `Selection` in effect where the span stands: the
schema a `SET search_path` selected, as the document spells it, which an owner
reads with its own case folding and unquoting and puts in front of a name of
one part; or a `Refusal` for a selection the reader cannot follow, which the
owner returns for such a name. An empty `Selection` leaves a name of one part
in the target's default schema. After a search path of several schemas the
`Refusal` is set, and `Created` names the schema the server creates an object
of one name part in, where the document shows that schema to exist: an owner
puts it in front of the name of the object its statement creates, and returns
the `Refusal` for any other name of one part. An owner that does not read
`Created` refuses both.

A `TableElement` returns one of `Index`, `Objects` or `Constraint`. An
`AlterOperation` requires its operation payload and may also declare an index
or child objects. Each child uses an extension's declared kind and identifies
its subject table as its parent. The schema reader refuses a child of another
table and duplicate identities, including declarations in earlier files.
`CreateTableNode.OwnedObjects` holds inline values, and `TableElement.Objects`
records their identities in the table body's order. A shared DROP TABLE
removes those children with their table.

`Value.Constraint` carries an `ast.OwnedIndexConstraint`: an owner value and
source metadata for an index-backed constraint. `Name` may be empty;
`NameParts` and `NameSuffix` describe the target-derived name. `FoldKey`
identifies equal declarations of the same kind within one CREATE TABLE. An
empty key disables folding. PostgreSQL resolves these declarations alongside
common constraints in body order and preserves a later explicit name when it
folds that declaration into an unnamed one. ALTER additions never fold.
`CreateTableNode.OwnedConstraints` and `TableElement.OwnedConstraint` retain
the declarations until the schema reader resolves them.

`Extension.Comments` accepts a `CommentRequest` containing final `CommentEdit`
values for one source file. The shared reader resolves each name and tracks
renames, drops and table lifetimes before calling an owner once for its batch.
Empty comment text clears a comment. `Set.ApplyComments` snapshots inputs and
refuses missing editors, changed identities or scopes, malformed results and
provider failures. A canceled call returns no objects. An editor changes typed
values; it does not resolve the shared SQL statement grammar.

A `ViewClause` between a materialized view's name and AS, a `PlainViewClause`
at the same place in a CREATE VIEW, a `TablePrefix` between CREATE and TABLE,
a `TableOption` after a CREATE TABLE's column list, a `ColumnOption` among a
column's constraints, an `IndexOption` after a key's parts and a
`RoutineOption` carry facets alone, and no index or operation. Every facet a
value carries is of one of the extension's `Facets` kinds.

A `RoutineOption` is one option of the `WITH` list of a T-SQL CREATE FUNCTION
or CREATE PROCEDURE, between the signature and the AS that opens the body. The
reader splits the list at its top-level commas, so a span is one whole option,
and an option no owner claims is refused by the reader. The SQL Server owner
claims `EXECUTE AS`, `SCHEMABINDING`, `RECOMPILE` and `RETURNS NULL ON NULL
INPUT` there, and answers the options of one routine as one facet.

A `TablePrefix` span ends before TABLE or another owner's prefix. The shared
parser reads the table name, columns and constraints, then supplies the full
name in `Claim.Subject`. Each returned facet attaches to that table. A prefix
without a valid CREATE TABLE is refused before any owner runs.

A `ColumnOption` or `IndexOption` span ends where the element's next option
begins: a clause or key option the reader parses itself, or the opening word
of any owner's pattern at the site, so a pattern lists no stop word the reader
or another owner owns. Each claim carries the number of its column definition
or key in `Claim.Definition`, so an owner combines several options of one
element into one facet: it answers the facet on one claim and an empty value,
which adds nothing, on the others.

An `IndexOption` claim carries the key's FULLTEXT or SPATIAL prefix in
`Claim.IndexType`, and `Claim.CreateIndex` reports a claim among the options of
a CREATE INDEX statement rather than of a key in a table element, so an owner
whose option a target takes only on CREATE INDEX can refuse it on a key. The reader reads a version guard among a key's options,
`/*!50100 ... */`, as the options it holds, so an option inside one is a claim
at its own position in the document, and a guard ends the option before it.
The facets reach the index the key
builds, or the PRIMARY KEY constraint, and a UNIQUE key with such an option is
read as a unique index.

A `Statement` pattern claims a whole top-level statement. Its value carries
the owner's statement payload, which the parse places where the statement
stood, the objects the statement declares, and new values of objects declared
before it, such as the comment a COMMENT ON gives an object a CREATE declared.
Each object is of one of the extension's `Kinds`. A request carries the objects
of those kinds that earlier documents of the load declared, so an owner can
amend an object an earlier file of a schema directory declared, and refuse
one nothing declared with an error wrapping `sqlext.ErrUndeclared`. The reader
adds the declared objects, refusing a duplicate, and replaces each amended one
where it was declared.

A child object, one whose identity names its table as its parent, is keyed by
the table the load declares under that name, as an ALTER TABLE finds its table;
a table the load does not declare stays as written. A statement's
`TableFacets` set the owner's facets of a table the load declares, such as
the row-level security switch an ALTER TABLE sets. They must contain a facet
and name a table. An undeclared table is refused with an error wrapping
`sqlext.ErrUndeclared`; a duplicate facet kind is refused. An owner may group
statements that set the same facet and return its final value on the last
claim.

An earlier statement sets `Value.DescribedBy` to the one-based index
of that later claim in the owner's request. The later value must supply
objects, replacements, table facets or role facets, and cannot defer to another
claim.
This keeps each operation visible to lint while validating that the combined
model is present.

`Value.TableReferences` requires a table at the statement's own position,
even when a later claim supplies the combined facets. `Value.RoleFacets` and
`Value.RoleReferences` do the same for a role the load declares, read as
`CREATE ROLE` reads its name, such as the settings `ALTER ROLE r SET` gives r;
an undeclared role is refused with an error wrapping `sqlext.ErrUndeclared`. `Value.UnmodeledReason`
refuses a statement as a desired-schema declaration while retaining its payload
for syntax-only readers.

`Set.Parse` takes a `Document`: its `Declared` objects
and source-ordered `DroppedTables` records. Each owner receives an independent
copy of the removal records, so it can end pending state without parsing the
shared DROP TABLE grammar. A DROP TABLE removes the table's children and the subject coverage of
the table and its children, including facet and child-namespace claims.

A `Statement`, `TableElement` or `AlterOperation` pattern may read the
object's name before it decides: `AfterName` are the words that must follow the qualified name, which
the reader reads with its own grammar, and `Next` and `NotNext` then apply to
the word after them. `CREATE TYPE x AS (` and `CREATE TYPE x AS ENUM` are
told apart so, as are `CONSTRAINT name WIDGET` and ordinary constraints.
`Candidate.MatchesNamed` tests the pattern. A set freezes the registered
patterns and returns independent candidates. An owner whose
statement pattern matched syntax it does not own answers `Value.Declined`,
with no other field: the reader reads the statement's text by itself with
the shared grammar and places what it reads where the statement stood. Only
a statement may decline.

An owner may instead state the amendment of an object it cannot find, and the
reader refuses it, leading with the statement: `COMMENT ON EXTENSION citext IS
'x': extension "citext" is not declared in this schema`. A reader of syntax
alone, such as migration lint, which reads each statement by itself, then never
sees a refusal for what other statements declare.

A statement may declare, instead of objects, a common table its owner
defines with no column list, as a `TableDeclaration`: its name, IF NOT EXISTS
and the owner's facets. The parse places a CREATE TABLE of them where the
statement stood, so every reader of a table reads it, and the statement
declares nothing else.

`engine.Provider.SQL` registers an extension, and `engine.Runtime.SQL` returns
the frozen set. An extension reads targets its provider registers. A provider
that does not register a target may still declare its objects there through
`Statement`, `TableElement` or `AlterOperation` patterns. Each of its `Kinds`
is a model whose
desired codec the provider owns and which it compares or plans on that
target. The PostgreSQL extension owner reads CREATE EXTENSION on every
PostgreSQL-family target so. Two patterns one document could consult at one
site that can match the same syntax are refused at registration. The zero set
is refused with `sqlext.ErrUnselected`, and `sqlext.None` reads the shared
grammar alone.

A provider may also read syntax that only sets facets of its own on a target
another provider registers: every pattern stands at a site that takes facets
alone, and each of the extension's `Facets` kinds is one whose desired codec
the provider owns and which it compares on that target. The MySQL owner reads
a MariaDB column's character set so.

`Extension.Coverage` is the claim a document of the owner's targets makes. A
document that names no target makes it only when every pattern of the
extension, at least one, is untargeted, because such a document can write all
the extension reads. It is handed the entries of the document's
`ptah:not-described` header whose kind is one of `Extension.Header`, such as a
YDB topic the document leaves unmanaged. Its `CoverageRequest.Declared` holds
all objects the document declares after its statements are applied, including
amendments and removal of a dropped table's children. An owner can derive a
default from these declarations, such as leaving the switches of a table with
policies unspecified. A grammar that reads a whole load receives the final
objects of that load for each file's claim, with each file's own header limits.

`Extension.Limits` writes those header entries. It requires `Coverage` and
`Header` so the owner can read its entries back. `Set.Limits` gives a SQL
writer the entries for its target and refuses kinds outside the owner's
`Header`. For example, `schema inspect --format sql` writes a `range` entry
when the source could not describe PostgreSQL range types. The entry also
appears in each split SQL file. A file without the entry claims to describe
every range type, so a plan from it can drop a range type the target holds.

An owner whose target is not written in the shared grammar registers a
`Grammar` instead of patterns, and one target takes one grammar. The reader
hands it every document of one load in one call, in the order the load runs
them as one script, and the owner returns what the whole script declares and
what each file declares, as data, for the schema directory check the reader
keeps. The reader adds each document's header. A refusal of one document is a
`FileError` naming it. An owner reports a statement that changes an object no
document of the load declares with an error wrapping `sqlext.ErrUndeclared`,
so a reader that loaded sources in another format beside the load can say the
object may be theirs: a document of the load changes only what the load
declares.

`sqlitetable.SQL` reads `CREATE VIRTUAL TABLE` in a SQLite document and in one
that names no target, as a table its `DesiredVirtual` facet defines, and claims
virtual tables complete for a SQLite document unless its header names
`sqlitetable.VirtualDirective`. The claim is a second extension with no syntax,
so a document that names no target reads the statement and claims nothing.

The PostgreSQL policy owner reads CREATE POLICY, COMMENT ON POLICY and
ALTER TABLE ENABLE or FORCE ROW LEVEL SECURITY on PostgreSQL, CockroachDB and
YugabyteDB, and in documents that name no target. The shared grammar reads
none of these declarations. The owner preserves role selectors, policy
expressions and comments, and records table switches as facets. FORCE requires
ENABLE in the same file and table lifetime for a desired schema; syntax-only
readers retain an independent FORCE operation. DROP TABLE ends that table's
pending switches and policies.

`chsource.SQL` reads ClickHouse's data-skipping index inside a column list and
in ALTER TABLE ... ADD INDEX, and a materialized view's refresh schedule and
storage clause, and claims refresh coverage for a ClickHouse document.
`atlascompat.ParseSQLOptions.SQL` selects the owners a parse reads with; its
zero value reads the shared grammar alone. A lint run reads statements with the
SQL owners of its `lint.Runtime`.

`core/hclext` is the HCL schema reader's contract with the owners whose blocks
an HCL document carries. An `Extension` registers each block as a `Block`
shape: the site it stands at, its type, how its labels name the object, and
the attributes it takes and of which `Kind`. A top-level block is named by
`SchemaAndName`, by `SchemaAndQualifiedName`, where a one-label `schema.name`
names the schema too, or by `JoinedName`, where two labels join into one name
and the block takes no `schema`. A shape at the `IndexAttributes` site adds
attributes to the reader's own `index` block. `TableAttributes` does the same
for a `table` block, with no `Naming`. A shape at the `InTable` site is
a block inside a `table`, with no labels.

A shape at the `TablePlatform` site reads a table's `platform` block whose
label is its `Type` or one of its `Aliases`: each `override` is a `String`
attribute named by the override's label. The reader claims a table that writes such a block, joins the blocks of
one table under the type and its aliases into one claim, and keeps every other
`platform` block among the table's overrides. `Claim.Site` names the site of
the shape that matched.

An owner may read the `index` blocks of some types in place of the reader:
`Extension.ReadsIndex` reports whether it reads a written type, and needs a
`Decoder`. The reader builds no index of such a block and claims it with
`Set.IndexShape`, the owner's `IndexAttributes` shape or one that adds no
attribute, and an `Index` whose `Owned` holds the columns, covered columns,
uniqueness and comment it read. The returned facets belong to the table. An
encoder writes such an index back as an `EncodedIndex` in
`EncodeResult.Indexes`, which the writer writes among the table's index
blocks.

`MaterializedViewAttributes` adds
attributes to a `materialized` block, also with no `Naming`. Its returned facets
attach to the exact view, including equal names in different schemas.
`EncodeRequest.MaterializedViews` supplies the owner's facets to its writer;
`SlotMaterializedView` identifies each view by its complete model name. The
frontend reserves its own attributes at both entry points.

`ColumnAttributes` adds attributes to a table's `column` block, with no
`Naming`. Every column is claimed, whether or not it writes one of the owner's
attributes, with the column's name and its table, so an owner can treat a
column that writes none as declaring none. The returned facets attach to that
column alone. `EncodeRequest.Columns` supplies the owner's facets to its
writer, and the writer places the returned attributes after the column's
comment. An owner attribute named as one of the frontend's own column
attributes is refused when the set is built from a reader, and when an encoder
returns it.

Top-level shapes may share a block type when their `Dialects` do not overlap.
`Unscoped` selects one reader when neither the caller nor the block names a
dialect. `Set.ForDialect` returns a view with a default dialect and leaves the
original set unchanged. Built-in aliases are normalized; custom dialect names
remain distinct. An explicit block `dialect` attribute overrides the default,
and `Claim.Dialect` carries the selected dialect. A missing reader is refused,
even when unknown names are tolerated, unless the frontend reads that block
type itself: a domain or composite block of a dialect no owner scopes keeps
the common model. The selector identifies the model; it does not narrow an
object's target scope.

`EncodedBlock.Dialect` selects the reader of an exported scoped block.
`Set.Encode` fills an omitted selector from the shape's first dialect and
refuses a selector that routes to another owner. The writer emits the selector
so the block keeps its model under another caller's default dialect. A block
of the `Unscoped` shape is written without a selector, so the document stays
plain HCL; a caller that names no dialect, or one of the shape's, reads it
with the same shape. `EncodeRequest.Target` names the one target a document is
written for, and a block whose selector would be that target is written
without one, since a reader of the document for that target selects the same
shape. `schema inspect` writes its document for the inspected target.

`EncodeRequest.NotDescribed` is the `ptah:not-described` record the document's
header carries. An owner whose model the description did not inspect leaves
the model's blocks out only where that record names the model's kind, and
refuses the export otherwise, since a document that declares no block of the
kind and records no limit claims there are none.

- The reader checks a block against its shape with the refusals it gives its
  own blocks, including the tolerance for unknown names.
- The reader evaluates every attribute in its own context. An owner receives
  values, never expressions: a `String` is a string, a `Text` is the text the
  reader produced, and a `Bool` is a bool: null reads as absent and any other
  value is refused, as the reader refuses one in its own blocks. Variables, locals, functions and the
  confinement of `file()` stay the reader's.
- A `TypeName` attribute is a type, read as a column's `type` is read.
  `<block>.<label>`, where the block declares types, reads as the label, with
  its schema in front where the reference writes one. The reader's own `enum`
  declares types, and so does an owner's top-level shape with `DeclaresType`.
  The reference resolves whether or not the file declares the type, since a
  schema directory is read one file at a time. Any other value reads as
  `Text` reads it.
- An `SQL` attribute reads an `sql()` call as its SQL, with `Kind` SQL, and
  any other value as `Text` reads it, with `Kind` Text. An owner can then tell
  an expression from a literal. `Number` is the writer's alone, and a shape
  that lists one is refused.
- A `TopLevel` or `InTable` shape may list `Children`, nested one level deep.
  Each child takes one name label unless `Child.Unlabeled` is true. Unlabeled
  children take no labels and may repeat. `Child.OptionalLabel` lets each block
  of the type take a label or none, as an aggregate's arguments do. The owner receives `Claim.Children`
  in document order. Named children of one type have distinct names. Unknown
  attributes and blocks are refused at their source positions. Children may
  declare references to local columns; other reference kinds are refused.
- `Ref` and `Refs` with `Refers: "column"` carry local column names, including
  names with literal dots. The reader accepts parsed references such as
  `column["tenant.id"]`, parentheses, conditional references, and literal names.
  It refuses qualified table references and values that name no local column.
  The owner checks whether a referenced column exists. The writer emits these
  values as column references and refuses a column reference with a schema.
- A `Ref` attribute is a required reference to an object of the type its
  `Refers` names, which the owner receives as a `Reference{Kind, Schema,
  Name}`. A reference to a `table` the document declares carries that table's
  schema. One that several declared tables match is refused, naming their
  schemas. A missing reference, or one to another type, is refused as
  `<type> "<name>" requires <attribute>`. An `Attribute.Optional` reference
  the block leaves out has no entry.
- A reference to a `schema` names one schema: a string, a string template,
  `schema.app` or `schema["app"]`. Anything else is refused as `<type>
  attribute "<attribute>" must be a string template or exact schema
  reference`. A `SchemaAndName` block may list the naming's own `schema` that
  way, and the reference then names the block's schema and agrees with a
  schema label.
- A `Refs` attribute is a list of references, where a string or an identifier
  names the object as written. An element that refers to another type is
  refused. So is a string that spells a reference, such as `"role.app"`.
- Once a document is read, the owner's `Decoder` gets every block of its in one
  call and returns, for each, the objects it declares and a `TableSetting` on
  the table its labels name, which the reader attaches once the load's tables
  are known. `TableSettingDialect` names the engine the setting exists on,
  whose identifier rules match the labels with a table. An owner of index attributes gets every `index` block, with the
  table, type and operator the reader read in `Claim.Index`, and returns the
  `Facets` the reader adds to that index. A `TableAttributes` owner receives
  every table, including those without its attributes, with its schema, name
  and struct identity in `Claim.Table`. Returned facets attach to that exact
  table, so equal names in different schemas stay separate. An `InTable` claim carries its table
  in `Claim.Table`, and its `Facets` go to that table, as do a `TablePlatform`
  claim's. `Claim.At` says where a
  block stands, for a refusal that names two blocks, and `Claim.Range` and
  `ClaimChild.Range` give the file, the first byte and the byte after the
  last, each with its line and column, for an owner that positions what it
  reads.
- A `ClaimError` refuses one block, positioned at it. Of an owner's refusal and
  the reader's own, the reader reports the one earlier in the document, so the
  result does not depend on when the owner runs. A refusal that names no
  block, such as two blocks that declare one object, refuses the document as a
  whole. The reader reports it after its own checks of the whole document, and
  only when no owner refused a single block.
- `Extension.Coverage` is the claim every HCL document makes. A document can
  mix block dialects. Its `CoverageRequest` holds the header entries of the kinds
  the extension lists in `Header`, and, when `CapturedCoverage` is set, the
  bodies of the document's `ptah:feature-coverage` header. A document with
  that header is refused when no selected owner reads it. `Declared` holds
  the objects the document declares, and `Claims` the owner's claims of the
  document, as its decoder received them, which `Set.Coverage` takes from
  the document's `Matches`.

`engine.Provider.HCL` registers an extension, and `engine.Runtime.HCL` returns
the frozen set. The zero set is refused with `hclext.ErrUnselected`, and
`hclext.None` reads the reader's own blocks.

`Extension.Encoder` is the mirror for the HCL writer.

- `Set.Encode` hands each encoder what the document holds of its kinds: the
  objects, the tables with their facets of those kinds
  (`EncodeRequest.Tables`), the writer's column, index, and primary key and
  constraint blocks with theirs (`Columns`, `Indexes`, `Keys`, each a `Slot`
  with its facets), and the coverage. Every encoder is asked, also for a
  document that holds none of its kinds, since an owner may refuse a coverage
  limit it cannot write.
- The encoder returns `EncodedBlock` values as data: type, `Placement`
  (`BeforeTypes`, `UserTypes`, `AfterTables`, `AfterTriggers`, or
  `WithinTable` with the block's `Table`),
  schema, name, `Scope`, and `EncodedAttribute` values. The writer quotes a
  `String`, writes a `Bool` bare, an `SQL` value as `sql("...")`, a `Ref` to
  a table as the reference the document resolves, and a `Refs` list of roles
  as role references where the document declares the role. Within one
  placement it orders blocks by type, schema, scope and name, so the order
  does not depend on registration. `UserTypes` stands after the sequences and
  before the enums, and the writer's own domains, composite types and ranges
  are ordered there with the owners' blocks by the same rule.
- Top-level blocks and blocks `WithinTable` may write `Children`. Each
  `EncodedChild` has a type, attributes, and either a name or `Unlabeled: true`.
  An unlabeled child requires an empty name. Children follow the block's
  attributes in the owner's order. `Set.Encode` refuses duplicate named
  children, missing required names, and child types that clash with attributes.
- A block's `Losses` are reported at its `Path`, the owner's display path, which
  nothing parses, before the block; an `Unwritten` block reports them and is
  left out. The Atlas-compatible surface leaves out an owner's block of a type
  the pinned binary refuses, as it leaves out its own, and keeps one the
  document needs by a name in its `Provides`.
- `SchemaRole` says what a block's schema is. A `SchemaNamespace` takes an
  inspected document's default schema when it is blank, and a
  `SchemaAddress` is left out when blank. A `SchemaPlacement`, such as an
  extension's, takes the default only when empty, is written as a string
  where the target owns the schema, and does not order the block.
- `EncodeResult.Header` holds lines the writer adds to the document's header
  comment, after its `ptah:not-described` entries, such as a captured
  `ptah:feature-coverage` claim the owner reads back.
- A block's `Object` and `Targets` say which object it writes and the targets
  reading it back binds that object to, so a scope the block restores is not a
  loss. An object of a kind no encoder writes is reported as one HCL does not
  represent.
- `Extension.Unrecorded` names models whose not-described records no header
  entry or captured claim can carry. The writer reports such a record, of an
  object the document does not hold, as a loss.
- `EncodeResult.Attributes` adds to the writer's own blocks, one
  `SlotAttributes` for each `Slot` the encoder was handed. The writer places
  an attribute where the Atlas layout puts it, such as a table's `engine`,
  which takes the place of the common one. An index writes an owner's other
  attributes after its `include`, in the owner's order, and refuses one it
  writes itself; any other block refuses an attribute it has no place for. A
  `Number` is written bare. `SQL` text is written as `sql(...)`
  and never evaluated. `Set.Encode` refuses two encoders writing one attribute
  of one block. The writer reports `Losses` where it writes the block, at the
  path it names the block with, and refuses a document that repeats a block's
  name where both hold an owner's facets.

`synonym.HCL` reads and writes the `synonym` block, `tssource.HCL` the
`hypertable` and `continuous_aggregate` blocks, and `mssqlproperty.HCL` the
`extended_property` block. The bundled PostgreSQL runtime reads and writes
the `policy` and `extension` blocks and a table's `row_security` block.

`mysqlsource.HCL` reads no block: it claims that an index an HCL document
declares has no block size, since the format cannot spell one. Its encoder
writes a table's engine, charset and auto-increment value, a column's charset
and `on_update`, and an index's parser into the writer's blocks, and reports a
block size as a loss. `sqlitetable.HCL` writes a table's `strict` and
`without_rowid`.

`atlascompat.ParseAtlasHCL`, `ParseAtlasHCLFile`, and
`ParseAtlasHCLWithOptions` take the caller context as their first argument.
Owner decoding receives that context, and cancellation returns no schema.
`core/yamlschema.Parse` and `ParseFile` also take a context first and refuse a
result after cancellation.

`atlascompat.ParseAtlasHCL` and `ParseAtlasHCLFile` select no owner, so those
blocks and attributes and the captured header are refused there, and no
owner's claim is made. `ParseAtlasHCLWithOptions` takes
the owners in `ParseHCLOptions.HCL`, usually a runtime's HCL set.
Pass decoded values as a `map[string]string` in `ParseHCLOptions.Variables`.
Each value supplies one variable, including any literal commas. The parser
converts the string to the declared type and uses the default for an omitted
key. A missing required value is an error.

`pgextension.DesiredExtension.Schema` records a PostgreSQL extension's
installation schema, and the owner renders it as `CREATE EXTENSION ... WITH
SCHEMA ...` after any `IF NOT EXISTS` clause and before `VERSION`. An empty
schema means the target's default schema. Embedders should preserve the field
when converting or copying an extension object; dropping it can move an
extension into the wrong namespace.

`schemamodel.Database.ReferenceKeys` holds the original key declarations
when a selector hides a column or an index. Foreign key validation can
consult this read-only data. Rendering and comparison use only the selected
objects. Leave the field nil on an unfiltered database.

`core/coverage` carries what a schema description does **not** claim to
describe. `schemamodel.Database.NotDescribed` and
`catalog.Database.NotDescribed` hold one, and schema comparison consults both:
the desired state's record gates removals and the introspected state's record
gates additions. Its zero value applies no limits to common kinds. Set it
when a reader was asked about less than the whole database, or a projection
left something out on purpose; leaving it zero there is how an object nobody
looked at becomes a `DROP`.

Feature models use `schemaext.Coverage`, whose zero value is unknown.
Resource pools and classifiers have no common coverage kind.

A common kind can also limit an owner's model: a document whose header says
it does not describe policies describes none of the row-security owner's
policies. The owner states this in `engine.Provider.CoverageLimits` with a
`schemaext.LimitMapping`. `schemaext.ComparisonRequest.DesiredLimits` and
`CurrentLimits` carry each side's record, and the runtime folds the mapped
records into the model's coverage before the owner compares
(`schemaext.Coverage.WithLimits`). A record naming the whole kind leaves the
model uninspected. A record naming one object leaves each subject it names
uninspected. A mapping onto a facet model, or onto a model the provider does
not own, is an invalid registration.

A declaration written without a target scope reaches every target, including
ones where no owner serves its model. The owner states once, in
`engine.Provider.OffTarget` (an `engine.OffTargetPolicy` per set of models),
what such a target does with one of its objects: `schemaext.OffTargetSkip`
leaves it out and reports one line, and `schemaext.OffTargetRefuse` refuses it,
naming the targets that host the model. A target serves a model when an owner
compares it or plans its declarations there. The runtime applies the statement
before validation, the whole-schema render, comparison and conversion
(`Runtime.ScopeOffTarget`, which a runtime offers as `schemaext.OffTargetScoper`).

A skipped object is a `schemaext.SkippedObject`: a render writes its
`Note` as a comment statement and an omission, a comparison returns it in
`ComparisonResult.Skipped`, and a schema diff carries it in
`SchemaDiff.SkippedFeatures`, which `HasChanges` does not count and a plan
writes as a comment. `engine.Target.RefusesSkips` makes a target refuse what an
owner would skip there. A model without a statement reaches the target's
services as before.

The policy's `Label` is the owner's name for its model wherever a user meets
one of its objects: the skip line, the undecided report, where
`Runtime.CompareFeatures` fills `schemaext.UndecidedChange.Label` from it, and
the note `schema render` writes for an object scoped to other targets, which
asks `Runtime.Label`, and the rollback note a generated down migration carries
for an owner's change. A model whose owner states no policy is named by its
kind. Each of them, and the refusal of an object a target does not host, writes
the object's name as `objectidentity.ID.Path` writes it: a schema filled in
from the default is included, and a dotted name is quoted. One object has one
spelling in every report.

`schemaext.Redeclarable` is an owner's statement that its object is idempotent
to declare: two packages that each use pg_trgm may each declare it. It is a
property of the model, not a way for a host to tolerate duplicates. A source
that meets a second declaration of the same identity keeps one of two equal
ones and refuses two that differ in value or target scope, naming the identity
(`Objects.Declare`, `Objects.MergeDeclarations`). A model whose value does not
state it, such as a row-level security policy, keeps every second declaration a
refusal.

`schemaext.Guarded` is an owner's statement that its object was declared
under the statement's "may already exist" clause, as CREATE EXTENSION IF NOT
EXISTS declares one. A SQL schema directory runs its files in order, so it
admits a later file's guarded declaration of an object an earlier file
declared and refuses an unguarded one, naming the object by the noun its kind
ends in: `read state from "002.sql": extension "pg_trgm" already exists`.
Whether the two declarations then combine is `Redeclarable`'s question.

The constants of `core/coverage` are the common kinds. An owner that records
state it does not model declares its own kinds, and registers the ones a
document may name in `engine.Provider.CoverageKinds`. An executable provider
declares them in its engine description under `schema.not-described`, and
the host registers them there for it.

Common comparison limits include `MaterializedView`, `Routine`, `Trigger`,
and `Index`. A trigger or index omission can identify the owning relation and
the object name using `schema.relation.name`.

`Runtime.CoverageVocabulary` returns a
`coverage.Vocabulary` of the common kinds and every selected provider's; two
providers claiming one kind, or a provider claiming a common kind, is an
invalid registration. The zero vocabulary holds the common kinds only, so an
owner's kind is refused by name unless its owner was selected. `coverage.Runtime`
is the one-method interface a reader of document headers takes it through;
`engine.SchemaRuntime` includes it, and the annotation set a runtime builds
carries the same vocabulary for a Go `notdescribed` declaration.

A kind a read records for its owner to consult in the same process, which no
document names, is registered in `engine.Provider.ProcessCoverageKinds`. `Vocabulary.WithProcess` adds such
kinds and `Vocabulary.InProcess` reports one. `ParseKind` still refuses it, and
a kind may not be registered both ways. A document writer leaves a record of
an in-process kind out, and refuses a record of a kind its vocabulary does not
know at all rather than leave it out. Leaving it out would describe the
database as complete where the read was not.

An owner states which of its kinds a document format has no spelling for in
`engine.Provider.CoverageFormatLimits`, as `coverage.FormatLimit` values: a
`coverage.Format` (`FormatHCL`, `FormatDBML`, `FormatYAML` or `FormatSQL`) and
the kinds. Each kind must be one the provider registers in `CoverageKinds`.
`Vocabulary.WithFormatLimits` adds the statements, and refuses an unknown
format, a common kind, a kind the vocabulary does not accept and a kind stated
twice for one format. `Vocabulary.FormatLimits` returns the kinds for one
format, sorted.

A schema document loader records each of them as not described,
with the reason `unsupported` and the provenance `derived-from-fact`, so a
document's silence about one is not read as a request to remove it. A run whose vocabulary does not select an
owner records none of that owner's kinds.

`coverage.DecodeHeader` takes the vocabulary and an explicit `HeaderExtension`
callback, or nil for the vocabulary only. The callback receives validated
directives outside the vocabulary and records them in the owning feature's
coverage. It cannot override a kind the vocabulary holds. Unclaimed kinds and
callback errors refuse the document. `Vocabulary.Validate` checks a set's
records.
`Object.Directive` encodes an owner-validated record without adding it to the
common set. Split exports carry recognized owner records, including their
reason, provenance, and exact name, in every output file.

`Registry.EncodeCoverageHeader` and `DecodeCoverageHeader` transport a versioned
feature account in a leading `ptah:feature-coverage` comment. They validate exact
model identities without adding registered models to the account. No header
means no claims. `coverage.HeaderComments` supplies the shared boundary before
the first content line. HCL uses this account for coordination nodes; ordinary
Atlas HCL does not establish their absence. Split HCL preserves the account in
every member. A registration's `OwnedCodec.Predecessors` are earlier
identities of its model: `DecodeCoverage` and `DecodeCoverageHeader` read a
record named under one as the same claim of the registration's model, under
its current identity, and refuse a document that names the model under both.
Encoding writes only current identities.

Every schema comparison takes a context and an explicitly selected runtime.
Catalog comparisons accept `schemapreparation.Runtime`. Document comparisons
accept `schemadiff.DocumentRuntime`, which also selects CREATE prediction. Offline target-aware
entry points accept `schemadiff.TargetRuntime`, which also validates the desired
schema against target facts.

Comparisons resolve the target before selecting default capabilities or checking
identifiers. They collect scoped omissions before filtering the desired schema
and suppress the same observed identities, so an excluded declaration cannot
request a drop. `ValidateRolePasswordComparison` also requires the resolved
`TargetSelection` and refuses an unresolved value.

Live comparison requires `schemadiff.DatabaseRuntime`,
adding the selected AST renderer for normalization probes. Each probe renders
its cleanup or fallback statements in the same batch before execution. Completed
rendering refusals, omissions, and empty fragments leave normalization unresolved.
Service failures and malformed replies abort comparison.

Oracle generated-expression probes render all probe tables through the selected
service in one batch. They require nonempty SQL for every table and reject
reported omissions before opening the dev database. Inference-store schema
creation uses the same batch contract for its tables and indexes. The native
inference command supplies an explicit PostgreSQL baseline profile; store reads
do not require rendering.

`ValidateDesiredSchema` requires context and a selected
`schemavalidation.Runtime`, which combines validation with target resolution;
nil declarations are errors. Provider
failures return an error and no diff.
Nil schema pointers are missing inputs and return `ErrInvalidSchemaDiff`.
Pass an explicit empty schema value to compare against an empty declaration or
catalog; its feature coverage still determines what the source established.
A comparison involving feature values, or a limit a source recorded about one
subject, also requires an explicit target. A kind-level knowledge claim with no
value on either side does not: a PostgreSQL-family read records what it knows
about the TimescaleDB models even where it found none. A supplied
identifier-semantics snapshot must cover every compared identity; an incomplete
snapshot is refused rather than replaced by fallback name rules.

`schemadiff.CompareReportingUndecidedAdditions` returns established changes,
`schemadiff.Diagnostics`, and an error. The diagnostics retain common-object
coverage limits and feature limits with structured subject identities and
reasons. `schemadiff.CompareReportingUndecidedAdditionsFor` provides the same
report for a target whose capabilities the caller states without a connection,
such as a named server version or the server a dev database answers with; an
empty set takes the dialect's default preset. `schemadiff.CompareWithDatabaseReportingUndecidedAdditions`
provides the same report while resolving the connected catalog's identifier
semantics.
Callers presenting partial results must also report those limits. Non-reporting
entry points refuse an incomplete comparison with `ErrIncompleteComparison`
and return no diff; `errors.As` exposes the diagnostics through
`IncompleteComparisonError`.

`schemaext.UndecidedChange.Partial` marks a limit on a part of an object whose other
parts match, such as the values of a named collection the server does not show.
`Diagnostics.Partial` returns those limits and `Diagnostics.Unknown` the others. A
caller that checks whether two states agree can report the first and stop on the
second. `shadow.MigrationVerifyOptions.Diagnostics` receives them from a shadow
verification, which without it fails on them too.

`schemaext.PartlyStated` is a declared value that may leave out a part of its object, such
as a value a statement names an environment variable for. `schemaext.UnstatedParts` returns
those parts for the objects two states both hold, and `Diagnostics.Unstated` has the ones of a
comparison. They are no limits: `Diagnostics.Err` passes over them. A caller reports them
beside the changes, which hold none for them. `GenerateMigrationOptions.OnUndecided`
receives them too. `shadow.AppliedResult.NotCompared` and `migrator.DriftCheck.NotCompared`
carry a line for each, and the check passes.

`schemadiff.RefusalError` identifies a completed common declaration check and
preserves its original error. Selected validation diagnostics use
`schemavalidation.RefusalError`. Service failures and malformed provider replies
remain errors without either receipt; an error's message or sentinel alone
does not establish that comparison completed its checks.

`generator.GenerateMigrationOptions.Runtime` requires a `generator.Runtime`,
which combines comparison, conversion, validation, planning, rendering, and
reversal services. Rollback validation uses the same selection on the captured
prior schema before publishing files. The
`BidirectionalSchemaPlanOptions` and `CheckpointFromShadowOptions` require the
same explicit selection. `shadow.MigrationVerifyOptions`, `shadow.BaselineVerifyOptions`, and
`shadow.DynamicRollbackOptions` carry the services their comparisons use.
Migration and baseline verification include selected target validation. Dynamic
rollback keeps that selection through replay and comparison. A generator caller that accepts partial
comparison evidence supplies `OnUndecided` and reports its structured limits;
without that callback, incomplete evidence returns `ErrIncompleteComparison`.

A PostgreSQL enum whose values stand in another order stays as it is, and
`OnNotPlanned` receives a line that says so. `config.CompareOptions` asks for the
change with `RebuildReorderedEnums`, for a plan made with `migration/planner` too.
Without the request `SchemaDiff.HasChanges` answers false for a difference of the
order alone, so a caller that applies until there are no changes ends.
`SchemaDiff.EnumsKeepingOrder` names the enums, for a caller that reports the two
schemas as equal otherwise. `shadow.AppliedResult.NotPlanned`,
`shadow.BaselineVerifyOptions.OnNotPlanned` and `migrator.DriftCheck.NotPlanned`
carry the same lines for a verification that passes.

`GenerateMigrationOptions.Diagnostics` receives warnings that do not stop a
plan, one line each. With `Schemas` empty and a URL that pins no `search_path`
on an engine that selects schemas with one, such as PostgreSQL, one line names
each schema the desired schema declares nothing in and whose tables the plan
drops. A selector of `Exclude` that matched nothing on either side is one line
too, and it names the source `ExcludeSources` records for the selector, or the
`--exclude` flag where none is recorded. A nil writer discards them.

Checkpoint generation compares the captured schema with an explicitly empty
baseline. That baseline records known absence for the selected runtime's observed
feature models. This does not change the source's coverage: unreadable source
definitions still cause refusal before any checkpoint SQL is returned.

Modified table operands capture their effective desired declaration and current
observation, including owned feature objects and coverage. Preserved observed
objects reach the desired operand before it is captured. A feature-only change
keeps its table diff non-empty. Constraint-only changes retain both
`DeclaredConstraintHosts` and `ObservedConstraintHosts`, so a table rebuild
never infers current feature state from its desired declaration. Rebuilds require
complete relevant coverage, including when the captured namespace is empty.

MySQL-family readers populate the JSON-hidden execution facts
`catalog.Function.Definer` and `catalog.Database.CurrentAccount`, the second a
fact about the reading connection rather than the database. Database-aware
`schemadiff.CompareWithDatabase` entry points use them, on a target whose
capability set has `capability.RoutineReplacementResetsDefiner`, to refuse a
modified `SQL SECURITY DEFINER` routine when recreating it would change the
executing account. The capability states how Ptah's plan replaces a routine,
so the rule is not tied to a dialect. Custom readers that supply a modified
definer routine must preserve both facts; missing facts fail closed with
`ptaherr.ErrInvalidSchemaDiff`. Offline comparison has no live ownership facts
and is not the safety boundary for applying such a replacement.

The same readers populate `catalog.View.Definer`. A database-aware comparison
hands it to the planner as `difftypes.ViewDiff.PreviousDefiner`, beside
`difftypes.SchemaDiff.ConnectedAccount`. The MySQL-family planner refuses a
forward replacement of a view that runs under `SQL SECURITY DEFINER` before
and after the change when the two differ or either one is empty. The account
is compared as the server compares it: the user name exactly, the host without
ASCII case.

Only `schemadiff.CompareWithDatabase`, `schemadiff.CompareWithDatabaseInfo`
and their `ReportingUndecidedAdditions` variants set `ConnectedAccount` and run
the routine rule. `schemadiff.Compare`, `CompareWithDialect`,
`CompareWithOptions` and `CompareSchemas` leave it nil and check no definer,
even over a catalog a live read produced, so an embedder that wants either
refusal compares through one of the database-aware entry points. A
`ConnectedAccount` pointing at an empty string is refused. A diff built by
hand for a live target sets both facts.

`schemamodel.Finalize` rebuilds materialized inline, JSON, and relation fields
on every call. `Field.GeneratedFromEmbedded` identifies those derived fields so
a caller can mutate the source fields or embedded declarations and finalize the
database again without retaining stale or duplicate columns. Treat the flag as
derived metadata: source declarations should leave it false.

`Database.EmbeddedSources` retains source-only field and embedding declarations
that are needed to rebuild nested embedded fields after `Finalize` or `Merge`.
Callers normally should not modify this bookkeeping directly. A caller that
copies a finalized `Database` and expects to finalize or merge the copy again
must preserve `EmbeddedSources`; dropping it can discard the source declarations
behind materialized `GeneratedFromEmbedded` fields.

`schemamodel.Merge` rejects columns whose struct has no table, view, embedding,
or managed-data declaration in the assembled database. For a database assembled
in memory, `schemamodel.ValidateFieldHosts` applies the same check. Rendering
and comparison check this before using the declaration.

A projection that materializes embedded columns can use
`schemamodel.EmbeddedOnlyFieldOwners` to discard the source-only fields along
with the embedding definitions.

`core/platform/capability.MySQL80` was intentionally removed after `v0.1.2`.
The name implied one capability set for every MySQL 8.0 release even though
generic `DROP CONSTRAINT` support starts at MySQL 8.0.19, and MySQL 8.4 changes
the default foreign-key referenced-key policy. Pre-GA callers must select the
explicit `MySQL8016`, `MySQL8019`, or `MySQL84` preset that matches their server
instead of relying on an ambiguous compatibility alias.

`CockroachDB23` omits triggers. `CockroachDB243` enables them and keeps
transactional DDL. It shares the restrictions of `CockroachDB25` on
constraint drops and trigger replacement.
CockroachDB 25.4 refuses generic and guarded `DROP CONSTRAINT` plus
`CREATE OR REPLACE TRIGGER`; CockroachDB 26.2 accepts those statements. Use
`ResolveServerVersion` when a live banner is available so the correct arm is
selected instead of choosing a preset by its name.

`BannerPlatform` answers a narrower question than `ResolveServerVersion`: which
product does a version string name, if any. Callers holding a version a person
typed need it, because two typed values naming two different servers are a
contradiction no preset resolves. It is deliberately not the same answer as
`VersionResolution.ResolvedDialect`, which reports the ladder the capabilities
came from — a banner naming only PostgreSQL leaves an explicitly declared
CockroachDB or YugabyteDB target on its own preset, because both speak the
PostgreSQL wire protocol and may report exactly that banner.

None of these functions names an engine. Each reads the dialect descriptors of
the process registry: a descriptor names its default preset, the banner tokens
its version string carries and the ladder its versions climb, all as data. A
descriptor may also declare capability sets of its own, for an engine whose
capabilities match no shipped preset.
`Resolver` answers the same questions from a registry the caller builds with
`descriptor.NewRegistry`, which is how an engine Ptah does not ship is
described and tested. `NewResolver` refuses a descriptor it cannot read with
`descriptor.ErrInvalidDescriptor`; the package-level functions answer such a
dialect as one that states no rules, so it receives the conservative empty set.

`migration/lint` provides the compact `LintFS` findings API and the richer
`AnalyzeFS` API. Both take a context and a `lint.Runtime`, a
`lintext.Runtime` that also answers `sqlext.Runtime`, and a nil runtime is
refused: the run's target's owner splits the migrations through
`Runtime.SplitStatements`, all files in one call, and a run that names no
dialect splits with the dialect-blind scanner. The statements are read with
the runtime's SQL owners, so an owner's statement counts as the change it
makes.

`AnalyzeFS` checks for cancellation between rules, between files and
between statements of a statement rule. A canceled analysis returns an
error. `AnalyzeFS` captures each migration input once, including SQL files,
integrity metadata, and `.ptah-lint.yaml`. It returns deep-copy views of
prepared files and findings together with a read-only source snapshot.

To apply the policy, call `LoadConfigFS`,
then `Config.Options` to resolve the target and apply the full policy,
including the naming, complexity and online checks. Set `Config.Dialect`
first if only the caller knows the dialect. A caller that has resolved a
live target can use `Config.OptionsForTarget` instead. `Config.GateRules`
selects which findings can block an apply.

`lint.Rules` returns the rules a run with a runtime applies: the package's
own, then those the engine owners publish, which carry no checker because
their owner checks them. A run asks the owners for their findings through
`Runtime.CheckMigrations`, once per run, and applies one policy to every
finding. `Options.ExtraRules` adds in-process rules to one run; there is no
process-wide registry. `Options.TransactionOwner` is sent to the owners as
`CheckRequest.TransactionOwner`; a caller that lints a directory written for a
tool that opens no transaction around a file sets it. The baseline types a run is handed (`BaselineColumn`,
`BaselineIndex`, `BaselineHypertable`, `BaselineDependent`, `BaselineObject`,
`BaselineRead`) are `core/lintext`'s, because the owners read the same values.

An apply can set `Options.ReadRebuildColumnsAtStart` to read the SQLite
target's columns when a selected migration replaces a table. The analysis
follows preceding selected schema changes. The destructive rule reports a
replacement whose copy loses a column or whose original columns are unknown.

`lint.Target` is the server an analysis plans against, and every prepared
`File` and `Statement` carries it, so a rule whose verdict depends on the
server reads `Target.Capabilities` rather than comparing version strings of its
own. `ResolveTarget` maps a dialect and an operator-supplied version onto one,
with the same refusals `--server-version` carries elsewhere: a version naming
no server, a version naming another product, and a version with no dialect are
each an error rather than a silent fallback to the default. `TargetFromServer`
is the live counterpart and refuses nothing, because a banner a server wrote is
what is actually there. A run that passes no target analyzes against the
dialect default, `Analysis.Target` reports which, and `Target.Named` separates
a server that was named from a default that was assumed.

Configuration decoding rejects unknown keys and noncanonical rule selectors,
including selectors with leading or trailing whitespace. A selector may be a
rule name such as `destructive/drop-table`, or a category such as `locking`;
a name or category no rule has is refused, as is a word written as a code, and
`Finding.Rule` carries the rule's name. It also rejects
unsupported dialects and empty, malformed, or non-normalized exclusion globs
instead of silently weakening the effective policy. `LoadConfig` and
`LoadConfigFS` take the runtime, because the rules and categories a `gate`
section names are checked against its rules. `lint.ValidateOptions` checks
selectors against the runtime's rules without reading migration files; call it before a no-work return or an
execution override that can skip `LintFS` or `AnalyzeFS`.

Finding contexts identify the exact statement and affected tables or columns;
column subjects can also carry the parent table and declared data type. Each
prepared up-migration file also carries the semantic schema changes it
expresses (`File.Changes`, typed `SchemaChange`), recovered from Ptah's
dialect-aware SQL parser so one statement can map to zero, one, or several
changes. `Options.ChangeCount` selects how they are counted: the zero value
counts each statement's changes, and the Atlas counts match the community
binary's `migrate lint` summary.

`Options.BaselineRead` names the versions whose starting state the caller read,
so a version the dev database showed empty starts from an empty schema rather
than from an unread one. Each read says which kinds of `Options.BaselineObjects`
it lists in full. Only a listed kind can show an object absent, which is what
lets an `IF EXISTS` drop of a missing type, view or trigger count nothing and
report nothing; a kind left unlisted is judged as if the object were there.

`Analysis.ExtensionRequests` lists the extensions the up files create or
update, each with the decoded name, the version it names and whether it
cascades, for the rules that match what a dev database installs against
reviewed advisory data. `Analysis.ExtensionVersions` names the versions whose
files make them. A caller with a dev database answers them through
`Options.Extensions` (`ExtensionAssessments`), with `Held` saying which
extensions the database held when each of those versions started, and
analyzes again. A version `Held` does not name is judged as holding nothing.
Without answers those rules report nothing and are named in
`Analysis.UnmetInputs`. With answers, an extension statement the analysis
cannot read is reported as unassessed with the reason; a run whose statements
none could be read passes answers with no entries.

Atlas-ignored files are marked explicitly without changing version selection.
Compatibility-specific directive behavior must be selected explicitly; native
Ptah behavior is the zero-value default.

`migration/migrationfile` is the migration file-layout toolkit: what a
migration directory and its files mean, with no database and no execution.
`Discover` walks a filesystem in a `DirFormat` (`ParseDirFormat` normalizes the
CLI spelling) and returns `File` values. A directory is read whole: a SQL file
at its top level that the format does not read fails `Discover` with an
`*UnreadFilesError`, whose `Files` names each one and whose `Remedy` says how
to resolve one such file. A directory read in the Ptah format with more than
one file for one direction of one version fails it with a
`*DuplicateFileError`, whose `Files` names each of them.

`ParseFileName` and `ParseAtlasFileName` read one name; `FileName`, `CheckpointFileName`, and
`NextVersion` produce names for writers. `ParseDirectives` and `ParseTimeouts`
read the `-- +ptah` directive header, `ParseFileTxMode` and `ParseUp` resolve a
file's transaction mode across both directive families, `MisplacedDirectives`
diagnoses directive lines outside the region where they are significant,
`ParseAtlasTxtar` unpacks Atlas txtar archives, and `RenderAtlasTemplateSQL`
renders Atlas SQL templates. The migrator engine builds on this package;
linters, importers, and compatibility tooling use it without importing the
engine.

`migration/migrator.AtlasCheckpointFromSQL` checks the leading comment
block of rendered Atlas SQL for a checkpoint. File maintenance tools can use
the same rule as the migrator to protect a snapshot from being moved.

`migration/migrator` exposes `WithStatementObserver` for tools that need to
audit successful filesystem-migration execution without replacing the
interceptor, splitter, directive, or transaction path. Observers receive
structured source and statement metadata after execution but no connection
handle, so they cannot alter the migrator execution path. For SQL-backed
`no_transaction` migrations, Ptah durably checkpoints the statement before
calling the observer, including Atlas-format down execution. Process exit,
context cancellation, or deadline while execution is in flight preserves the
unknown-outcome marker. A custom `MigrationFunc` remains opaque and has no
statement-level checkpointing.

Dirty SQL-backed resumes verify the already committed source prefix before
skipping it. Native rows use the `partial:h1:` value in `Checksum`; Atlas rows
use cumulative `partial_hashes`. A failure after changing transaction mode
cannot reduce the recorded applied count below that verified prefix.
`RepairMigration` holds the session advisory lock across revision inspection,
resumed SQL, safety checks, and the final metadata write.
`Migrator.RefuseDirtyRevision` returns the `*DirtyMigrationError` a run issues
before it applies or rolls back anything, for a caller that decides from the
applied version alone whether a run has work to do: a revision a failed
rollback left is not applied, so the version reads as already rolled back over
it.

`Migrator.MigrateTo`, `MigrateDownTo` and `MigrateDownToWithPreflight` refuse a
negative target. `MigrateTo` also refuses a target above the current version
that no migration carries, as `MigrateUpWithOptions` does. `MigrateDownTo`
takes such a version as a boundary, and stops at the newest applied migration
at or below it. A rollback below an Atlas baseline that covers other migrations
fails with a `*BaselineRollbackError` before anything changes, because the one
row of the baseline is the only record of them.

Programmatic migrations use `Migration.UpTxMode` and `Migration.DownTxMode`
with `migrationfile.FileTxModeUnspecified`, `migrationfile.FileTxModeFile`, or
`migrationfile.FileTxModeNone`. `migrationfile.ParseUp` gives tools the
executable up-direction SQL, explicit mode, and source-line offset from plain
SQL or Atlas txtar content. The two directions remain independent; the
migrator resolves the up value against its global transaction mode and treats
an unspecified down value as `file`.

The `migrator.WithOwnTransactions` provider option loads a directory written
for a runner that opens no transaction around a file, as golang-migrate does,
and the migrator applies, rolls back and replays its files the way that runner
runs them. The option is off by default. With it:

- An up or down body that opens and closes its own PostgreSQL transaction runs
  outside any transaction of the migrator's. Under tx-mode file it runs in the
  transactions the body sent as one query runs in, as golang-migrate's default
  mode runs it. Under tx-mode none each statement outside its transactions
  commits on its own. Progress is recorded where a transaction commits. A
  retry of an up body resumes after the committed statements; a failed down
  body leaves its revision dirty, as every failed rollback does.
- A body of one statement runs without a transaction, unless the file names a
  transaction mode. On PostgreSQL that is any such body, as golang-migrate
  sends it on its own; on another engine only one whose statement the engine
  refuses inside a transaction.
- A body whose transaction control the migrator cannot follow, an up body that
  opens its own transaction under tx-mode all, and one with a directive asking
  for a transaction around the file, are refused before any migration of the
  run runs.
- `RepairMigration` records the end a body reached once every statement of it
  committed: a rollback's revision is removed and an apply's is recorded
  applied. It never resumes a body that opens its own transactions from a
  statement, because a resume runs the rest outside them, and it refuses a
  plain repair of an up body that stopped partway, naming the retry that
  resumes it. `Force` records the migration applied for an operator who
  finished the body by hand. Without the option, repair refuses such a body
  and names the runner that reads it. `Migrator.RevisionBodyOpensOwnTransactions`
  reports which bodies these are, for a caller that words the next step.

Atlas transaction-mode directive validation errors expose
`migrationfile.AtlasTxModeDirectiveError` through `errors.As`. The leaf error
keeps the source file and transaction-mode details in its message.

`migration/migrationfile.ParseDirectives` reads the file's directive header —
the run of blank lines and line comments before the first executable statement
— rather than the whole file. A `-- +ptah` line written below the statements it
claims to govern is not honored. Atlas transaction mode keeps the stricter
initial column-1 comment-block rule measured from Atlas CE. A directive outside
its region is reported at `WARN` by the migrator
rather than dropped in silence. Ordered `-- +ptah check` directives are
unaffected: they are position-insensitive by design and `ParseChecks` still
reads the whole file. Atlas directives retain their stricter individual header
rules; for example, `atlas:txmode` must be in the unbroken column-1 comment
block at the start of the file.

Position and value stay separate verdicts. A `-- +ptah` directive whose key is
recognized but whose value cannot be read fails `migrationfile.ParseUp`,
`Migration.Up` and `Migration.Down` wherever the line sits, and the error names the line, so a
typo is never demoted to a position warning. An unrecognized bare token and an
unknown `key=value` pair are not directives and produce neither. The `-- atlas:txmode`
spelling is reported but not refused outside its block, because Atlas CE applies
such a directory.

This pre-GA API replaces the former `UpNoTransaction` and
`DownNoTransaction` Boolean fields. `NewFSMigrationProvider` (with
`WithStatementInterceptor` when an external executor takes over statements)
loads complete `Migration` values, preserving both directions' transaction
modes, timeouts, source paths, and execution functions as one coherent value.

`MigrateUpOptions.PlanObserver` receives the plan recalculated under the
migration lock before transaction-mode validation, including empty plans. It
is a metadata-only observer and cannot abort execution. `Preflight` remains the
abort-capable hook after validation, so user-facing start output is not emitted
for a statically invalid migration.

`MigrateUpOptions.PlanGuard` receives the same plan right after the observer
and can refuse it. It runs for every selection, including an empty one, and a
non-nil error stops the run before transaction-mode validation, `Preflight`, or
any schema or revision change. It exists for a caller that approved a plan
earlier and has to know that the run executes that plan and nothing more;
`Preflight` cannot carry that check, because it is skipped for an empty plan.

`MigrateUpOptions.AllowDirty` authorizes a verified retry only when the current
provider still owns the dirty migration's exact identity and body. A dirty
exact-history row whose source file was removed remains blocking: without that
body, the migrator cannot verify or resume the committed statement prefix.

`MigrateUpOptions.DiscardRolledBackFailure` models the Atlas revision-table
compatibility surface, which treats a confirmed transactional rollback as no
recorded attempt. It has no effect with the native Ptah revision-table format.
With the Atlas format, it removes only the failed revision written by the
current invocation and only after `Rollback` succeeds. Existing dirty rows,
partial progress, rollback failure, commit failure, and unknown statement
outcomes remain dirty and block automatic retry.

`migration/migrator.WithStatementValidator` installs a pre-execution safety
gate on a filesystem provider. A run splits and validates every statement of
every migration it selected before executing its first statement, and each
migration again before its own first, so a rejected statement cannot leave an
earlier statement or migration of the run applied. Validators inspect SQL but do
not replace the migrator's execution path; use `WithStatementInterceptor` only
when an external executor must take over accepted statements.

`Migrator.WithStatementValidator` installs the same gate on a migrator instead,
so it also reads migrations no filesystem provider loaded: a migration built
with `CreateMigrationFromSQL`, or one an `AppliedHistory` carries. A run asks it
of every SQL body it selected, repeatable migrations included, in the direction
it runs the body, before the run's first statement. It is asked beside a
provider's validator, and a nil validator removes the one an earlier call
installed.

`dbschema.ReadRehearsalSchemaContext` uses a private reader and selects its
optional `catalog.RehearsalSchemaReader` service. This service can include
observed environment objects outside the reader's writable scope for baseline
comparison. Readers without it perform an ordinary schema read. Unknown state
stays unknown, and a failed read returns no partial schema. The caller must
validate the entire generated baseline against the allowed execution scope
before applying any statement. An environment observation grants no permission
to change it.

`dbschema.WithNativeConnections` freezes an exclusive selection of URL schemes
and their provider-owned connectors in a context. Every database connection made
with that context must use a registered scheme. An empty selection permits no
connections. Unregistered schemes cannot select bundled drivers, and a failed
provider connection never falls back to one. `NativeTargets` returns a private
copy of the scheme-to-engine mapping without opening a session.

`dbschema.DatabaseConnection.HistoryStore` exposes typed revision storage on a
native session or its active transaction. SQL-backed connections return no
native store and retain their SQL storage path. A native connection without a
history service refuses the operation. An executor installed by `WithExecutor`
must provide its own transaction-bound store; the connection never substitutes
the parent session's unwrapped store.

`HistoryTable` names the schema, table, and `NativeHistory` or `AtlasHistory`
representation. `HistoryRecord` preserves exact identity and stored progress,
source hashes, timestamps, and diagnostics. Native records carry stored state
and direction. Atlas records leave those fields empty; the common migrator
derives them from progress, diagnostics, and operator identity. `HistorySnapshot`
distinguishes a missing store from an empty complete one. `HistoryStore.Read`
refuses incomplete results. `Prepare` validates or creates storage without
upgrading an incompatible layout. `CompareAndSwap` atomically compares the
entire expected record before replacement or deletion; a missing expected
record means insert only if absent. Lost acknowledgments never permit replay.

The subprocess adapter shares the transaction handle with schema execution.
A dispatched history failure prevents commit. Uncertain execution, transaction,
and history results match `ptaherr.ErrOutcomeUnknown` without requiring callers
to import the provider SDK. The common migrator reads and writes these
records through its existing execution, status, progress, and identity checks.
Ordinary apply and rollback use exact record comparisons. A pending revision
records uncertainty before execution; an unconfirmed commit never overwrites
a durable applied revision.

`dbschema.HistoryTransactor` opens a `HistoryTransaction` for revision data
without requiring transactional DDL. Its handle exposes history operations,
commit, and rollback, with no schema executor. Nested transactions, dry-run
writes, and preparation inside a transaction are refused. The caller still
owns migration locking. `BeginHistoryTransaction` requires an explicit
`HistoryIsolationDefault` or `HistoryIsolationSerializable`. The provider must
establish that level or refuse it. Serializable isolation protects the complete
history read, including absent rows; the default makes no such guarantee.
Native baseline uses this transaction for its complete
revision batch and checks dirty state, existing records, and versions above
the baseline before writing. A lost commit reply remains an unknown outcome;
cleanup never authorizes replay.

Native repair uses the same direction, committed-prefix, and unknown-outcome
checks as SQL-backed repair. A forced metadata repair replaces the exact record;
a resumed rollback deletes it only after completing its down body. A resume over
a statement with an unknown outcome, or over a changed file whose row has no hash
of the statements it counts, requires force, which says that the operator
inspected the database. Checksum
reconciliation reads the history and computes the shared projection inside a
data transaction, then compares each complete prior record before replacing its
checksum. A failed batch rolls back every checksum change; a lost commit reply
retains uncertainty and never causes automatic replay.

Native provider `SetRevision` requires serializable history transactions. The
common planner selects exact removals and replacements, which compare whole
stored records within that transaction. Clean rows remain unchanged, dirty
native rows become applied while retaining diagnostics, and missing rows are
inserted without executing migration SQL. Native storage and its change summary
use numeric keys even for an Atlas source with exact identities. Setting zero
removes every native revision, including stored nonpositive keys. Failed or
uncertain operations return no successful change summary and never replay
automatically.

Atlas storage preserves exact string identities and metadata rows.
An existing Atlas row changes only its type during set; its stored diagnostics
and progress remain intact. Independent SQLite process tests cover shared
SQL/provider storage, baseline, apply and rollback, external-write conflicts,
and uncertain set commits. Atlas repair also resumes SQL-written committed
prefixes and refuses changed prefixes, and unknown statement outcomes without
force. Checksum
reconciliation retains atomic batches and uncertainty across lost commit replies.
A process-death check verifies recovery after committed DDL without its receipt.

`catalog.CancellationRollback` exposes transaction-lifetime evidence after
`Rollback` is attempted. SQL-backed writers report cancellation of the context
that began their transaction. A canceled statement or provider RPC does not
establish rollback. The common migrator requires this evidence before treating
a failed rollback as confirmed through cancellation. Explicit uncertain results
still prevent that inference.

`catalog.CommitRollback` exposes the same kind of evidence after `Commit` has
failed: a provider transaction reports true when the provider answered the
commit with `ROLLED_BACK`. The common migrator then records the migration as a
rolled-back failure that applied nothing, as it does after a failed statement,
instead of keeping a revision whose statement outcome is unknown. A
database/sql transaction does not implement it, and an uncertain cleanup result
still prevents the inference.

`BeginTx` uses the pinned session, including its restrictions on untrusted
SQL. `WithExecutor` borrows the caller's pool. Closing the copy leaves the
pool open. To support reads inside a transaction, an executor wrapper must
expose `SchemaQueryRunner() dbschema.SchemaQueryRunner` bound to that
transaction. Otherwise SQL and schema reads on the copy fail.

`migrator.ValidateReadOnlyQuery` checks a statement against the static rules
for migration assertions. Use it with `WithIsolatedQuerySession` and a
read-only transaction to guard against effects inside stored functions.

`dbschema.DatabaseConnection.WithSession` pins one physical database session
for a callback and rebinds the dialect reader, writer, and SQL runner to it.
Use it when session-local state must remain consistent across cleanup, replay,
introspection, and verification. The scoped connection must not escape the
callback. Root MySQL capability metadata remains conservative; on MySQL 8.4+
the scoped connection refines its referenced-key policy from
`restrict_fk_on_non_standard_key` on the pinned session before the callback,
so planning and execution can safely use that same effective policy.
Use `dbschema.DatabaseConnection.WithSessionOrCurrent` for reusable components
that may run inside an existing pinned callback or from a pool-backed
connection; it pins only when needed and otherwise leaves the current session
lifecycle with the caller.

`dbschema.DatabaseConnection.WithUntrustedSQLSession` pins a session that will
execute SQL the caller does not trust and applies every engine-level
restriction the dialect supports before the callback runs. Use it instead of
`WithSession` whenever the statements come from outside the operator's own
project, such as a plan file produced by another tool.

- On SQLite the engine refuses `ATTACH`, `DETACH`, and `VACUUM INTO`, so the
  callback's SQL cannot reach another database file or write a database copy
  to an arbitrary path, and extensions cannot be loaded. The restriction is
  verified to be in force before the callback runs.
- Storage-directory pragmas and `writable_schema` are not covered.
- Other dialects have no equivalent session-level control and run
  unrestricted.

Taking the session and the restrictions in one step is deliberate: the
restrictions are properties of the physical session, so applying them
separately would silently protect nothing.

`dbschema.DatabaseConnection.ResolveNamesAs` returns a pinned session whose
unqualified names resolve as they do on another connection: it sets the
server's search path to that connection's, with its current schema first, and
describes the database relative to that schema. Call it only on a session from
`WithSession` or `WithUntrustedSQLSession`, since the setting belongs to the
physical session and ends with the callback. It returns an error on any other
connection, on a connection that cannot rebind its session, on an engine that
does not resolve names along a search path, and for a connection description
that names no schema. The receiver is not replaced, but it shares
the session, so it resolves names the same way afterwards.

`dbschema.DatabaseConnection.WithRolledBackTransaction` runs a callback inside
one transaction on one throwaway physical session, rolls the transaction back
whatever the callback does, and then discards the session. It exists for
callers that must create something on the server only to read back how the
server stored it -- Ptah's own expression probes are the canonical consumer --
and it is the supported way to do that without leaving state behind.

A connection already pinned to a session runs the callback on that session only
where the driver reports the session outside any transaction, as pgx and the SQL
Server driver do; elsewhere it reports `ran` false with a nil error and never runs
the callback, because the rollback would discard the session owner's work. On
ClickHouse, whose driver keeps no transaction and closes the connection a
rollback ends, the callback runs on a throwaway session of its own, pinned or
not, and must change nothing, since the rollback undoes nothing on the server. A
provider session reports `ran` false, whatever engine name it serves, because it
exposes no `database/sql` transaction to roll back. Callers that need the
transaction must check `ran` as well as the error.

`dbschema.DatabaseConnection.WithIsolatedQuerySession` exposes a query-only
`dbschema.IsolatedQueryer` on one physical session. Transaction-capable drivers
always roll the transaction back; ClickHouse runs directly on the disposable
session because its driver does not implement transactions. Ptah discards the
physical session afterward, except for in-memory SQLite, whose only connection
owns the database lifetime and is returned to the pool after rollback. The
callback cannot control transactions or reach Ptah schema writers. Callers
remain responsible for restricting SQL to read-only queries. On a native
connection whose provider runs operator statements, the callback queries a
read-only statement handle instead: the provider runs a query only when it
proves the query changes nothing and reads only the session's database.

`dbschema.DatabaseConnection.OperatorStatements` returns the handle for
statements the operator wrote, such as a test assertion or a script step, and
the function that releases it. A `database/sql` connection returns itself. A
native connection returns a `database/sql` handle over its provider's
`sessions.statements` service, on which `sql.Result.RowsAffected` is an error
when the engine did not measure the count; a provider that runs no statement
refuses with `ptaherr.ErrUnsupportedFeature`. `dbschema.OperatorStatementProvider`
is the interface a native session implements to serve it.

On that handle an argument reaches the provider with the type its Go value
names: an `int` or `int64` as a signed 64-bit integer, a `uint` or `uint64` as
an unsigned one, a `time.Duration` as an interval, a named type as its
underlying kind, and a `driver.Valuer` as the value its `Value` method returns.
An argument the provider contract cannot carry exactly is refused with
`ptaherr.ErrUnsupportedFeature` before the statement is sent, rather than
converted: an integer narrower than 64 bits, a `float32`, a pointer, a
`database/sql` `Null` value, an array, and a slice other than a byte slice.

When the provider lists `sessions.typed-arguments`, an argument also carries
its width, whether its type admits null and whether it is a list. An `int32`
binds as a 32-bit integer, a pointer and a `database/sql` `Null` value as an
optional value or a typed null, and a slice other than a byte slice as a list
of its element's type. What that form cannot carry is refused the same way:
an array, a nested list, a second level of null, and a pointer or a list whose
type a `Value` method decides.

The contract carries arguments by position. A named argument binds where the
engine's query dialect declares the `dollar-named` placeholder style, whose Nth
parameter is `$pN`: the argument named `pN` is sent at position N, wherever the
call put it, so a statement `core/query` renders for that engine runs on the
handle. Every other named argument is refused the same way: one under another
style or none, names that do not give the positions 1 to N exactly once, and
named and positional arguments in one statement.

`migration/migrator.CheckFailedError` identifies one failed or invalid
assertion, in either phase: its `Phase` field carries `CheckPhaseBefore` or
`CheckPhaseAfter`, and the zero value is the precondition phase a directive
that names none selects. `CheckGroupFailedError` identifies an Atlas `oneof`
check file in which no assertion returned a truthy result, including an empty
group. Callers can distinguish a group-level precondition failure from an
assertion execution or result-shape failure with `errors.As`.

`migration/migrator.Check.Kind` names a class of check a run may waive with the
others of its kind. `migration/generator` writes `CheckKindRoundedValues` before
a column type change that rounds or cuts the values it converts, and
`CheckKindTimeZoneLoss` before one that removes a time zone or offset.
`Migrator.WithValueRounding` with `ValueRounding.Allowed` skips the
checks of those kinds alone and warns once for each, and `ValueRounding.Waives` is the
predicate it applies. `CheckFailedError.Kind` carries the kind of a failed check, and
its message for `CheckKindRoundedValues` names `ValueRounding.Request` when it is not
empty. `Check.Directive` writes the one-line directive `ParseChecks` reads back as the
check, and refuses a name or an assertion holding a line break.

`migration/migrator.PostMigrationCheckFailedError` wraps the check failure of a
`phase=after` assertion, and is a type of its own because the outcome it names
has no equivalent on the precondition path: the body is committed. On the up
direction the migration is recorded as applied, nothing is rolled back and
nothing is re-run; on the down direction the rollback completed and its
revision is gone. `Direction` says which, and embedders must classify this
error BEFORE `CheckFailedError`, which it unwraps to — advice to retry with
checks skipped is wrong for a migration that already applied.

`migration/migrator.ParseChecks` requires the target dialect together with the
SQL source. This intentional pre-v1 signature change prevents fail-open parsing
when PostgreSQL escape strings or MySQL/MariaDB comment rules determine whether
a later check directive is SQL code or literal/comment content.

`migration/migrator.VerifyChecks` evaluates those same checks against a database
that is already running and writes nothing to it, returning a `VerifyReport`
with one `VerifyResult` per check in the order given. Each assertion is proved
to be a single read-only `SELECT` before any query is sent and is evaluated in
its own read-only session, so one the server refuses cannot decide the outcome
of the next. The guarantee covers what Ptah sends and the session it sends it
in: a routine the assertion calls that opens a transaction of its own is not
undone with that session.

A returned error means no session, no answers, or a session that could not be
undone. An assertion that ran and did not hold, or could not run, is a status in
the report rather than an error. The report returned beside an error holds the
assertions that had finished, also one whose session alone could not be undone,
and `VerifyReport.Incomplete` is set.
`VerifyReport.Verdict` reduces a run to one word, and never reports an empty or
an incomplete run as verified.

`migration/generator.PlanMigration` performs loading, diff planning, safety
checks, and optional shadow verification without publishing files.
If the plan contains only comments, `PlanMigration` and `GenerateMigration`
return a `*generator.NotesOnlyError`. The `Notes` field holds the rendered
comments in order. A matching schema returns a nil result and nil error.
The
`MigrationPlan.WriteFiles` method publishes the validated artifacts once. The
plan records the migration-directory snapshot used during planning and refuses
publication with `generator.ErrMigrationDirectoryChanged` if that history
changed.

Unless `DiffPolicy.AllowValueRounding` is set, `PlanMigration` reads the rows of each
column whose type change rounds or cuts the values it converts and refuses while a row
would change, with an error that names each column and `DiffPolicy.ValueRoundingRequest`; the up migration then carries a `-- +ptah check` of kind
`migrator.CheckKindRoundedValues` for each such column. With the field set, it reads
no rows and writes a comment in place of each check. The down migration carries
the same check for each column whose reverse conversion changes a value that way.

On an engine an executable provider serves, the read and the check use the
rounding conditions the provider states for the engine (`engine.rounding`) and run
on its statement service; where the provider states none, such a change is refused
unless the field is set. The provider can state readings of its engine's type
names too (`engine.rounding-readings`), which say the values a name holds, such
as YDB's 32-bit `Float`, and which the classification of a change reads in place
of the name. `core/platform/descriptor.Rounding.Validate` holds conditions that
arrive apart from a descriptor to the rules a descriptor's must meet and accepts
`Rounding.Readings`, which a descriptor refuses; its error wraps
`descriptor.ErrInvalidDescriptor`.

When its URL or connection selects SQLite, `PlanMigration` validates
`PTAH_SQLITE_ALLOW_VIRTUAL_TABLE_DROP` before resolving `OutputDir`. A malformed
value therefore fails before filesystem work; non-SQLite plans do not consult
the variable.

`migration/shadow` verifies migrations against a live disposable database:
`VerifyMigration` measures a candidate before its files are written,
`VerifyBaseline` measures a replayed history against the target,
`VerifyRollback` rehearses a rollback plan, and `PlanDynamicRollback` derives
a `DynamicRollbackPlan` from the schema a version defines rather than from a
down body. Every entry point refuses a shadow database that holds anything the reset
would drop or resolves to the target's live realm, drops it clean before the replay, and
empties it again before returning. With `RefuseUnmatchedExclude` set,
`PlanDynamicRollback` refuses an exclude selector that names no object with an
error matching `shadow.ErrUnmatchedExclude` and returns no statement; the
`ptah schema apply` and `ptah migrations down --plan` refusals match the same
sentinel.

For each column the derived statements give a type that rounds or cuts its
values or keeps no time zone, `PlanDynamicRollback` reads the rows on the live database and
refuses while one would change, with an error naming each column and
`DynamicRollbackOptions.ValueRounding.Request`; `ValueRounding.Allowed` reads
no row and warns instead. `DynamicRollbackPlan.Apply` runs the statements on
the caller's connection and reads those rows again right before the statement
that converts each column, under a table lock that keeps writers out until it
has run where the engine has one; elsewhere it warns, naming each table.

Every replay into a `migration/shadow` shadow database, of the history and of a
candidate, runs through the dev replay guard `ptah migrations validate` runs.
The guard refuses a statement whose effect the reset cannot take back, such as
a write to another database or a role, and the error matches
`shadow.ErrReplayRefused` with `errors.Is`. Its realm is the one database the
URL names; a MySQL-family URL that names no database is refused when the entry
point connects. The package reads no environment variable. An embedder that
trusts the replayed SQL sets `Trusted` in the `Trust` field of the options, a
`shadow.ReplayTrust`, and names its own remedies there; the zero value trusts
nothing and its refusal names that field. The same field is
`ShadowTrust` on `migration/generator.GenerateMigrationOptions` and `Trust` on
`migration/generator.CheckpointFromShadowOptions`.

`migration/generator.GenerateCheckpointFromShadow` and
`migration/shadow.VerifyBaseline` apply the same SQLite-only validation before
connecting to or mutating a shadow database. The checkpoint path therefore
cannot drop and replay a shadow database before reporting a malformed value.
The checkpoint replay runs through the same dev replay guard as the
`migration/shadow` entry points.

`migration/generator.GenerateEmptyMigration` in Atlas format and
`migration/generator.WriteDataMigrationFiles` verify any existing sum
before writing. To supply an authorized history, set
`EmptyMigrationOptions.AuthorizedMigrationsFS` or call
`WriteDataMigrationFilesFromSnapshot`. The writer compares the directory
against that snapshot before publishing the new sum.

`migration/generator.PlanBidirectionalSchemaDiff` is the lower-level planning
boundary for callers that already hold a schema diff. Its input binds the diff,
desired and current schemas, normalized dialect capabilities, and concurrent
index policy into one result with forward and reverse diffs, AST nodes, exact
table-qualified concurrent-index references, and an independent
`RequiresNoTransaction` classification for each direction. The reverse restores
captured table removals and the surrounding current schema. Restored common
constraints retain their validation status. The EXCLUDE owner restores its
elements, predicate, timing and comment from the captured feature objects.
The entry point takes the caller's context and propagates service failures and
cancellation. `PriorSchema` retains the converted rollback target, so rendering
does not select another runtime or reconstruct the target again.

`migration/generator.SplitMigrationPlan` divides the plan into independently
reversible migrations in apply order. A layout that requires each
nontransactional index operation in its own file can request that split.

A restored table keeps the capture's knowledge of each attached kind the
runtime names through `featureplan.ParentVocabulary` as a claim of its own. A
kind no table on the target holds, such as PostgreSQL default privileges, keeps
only a claim the capture made on the table itself. A runtime without the
vocabulary keeps a claim for every captured kind, and the rollback of a removed
table that holds owned state is then refused.

`SchemaDirectionPlan.Recovery` retains owner-provided reversal assessments.
Reverse AST nodes include their strategy and every recovery limit as comments.
Named-object and table-facet projections, with accepted column, index, and CHECK changes, produce the
reverse input capture. Index additions, removals, renames, visibility, and comments
are projected using captured identifier semantics. Named CHECK creation and removal,
constraint comments, and constraint validation update the captured host, including
simultaneous column changes. Validation remains in effect during rollback.
Skipped removals preserve captured columns and indexes, including their comments.

Reverse table removals project accepted creations and their accepted child
additions. They retain feature coverage limits and do not use an edited desired
document as evidence of what the forward plan creates. A projected capture is
planning input; it does not establish that the migration executed.

Rollback restores a removed table and its captured children from the observation.
Later edits to the caller's catalog cannot replace that state. Missing captures,
mismatched identities, and children owned by another table are refused before
planning. `CurrentSchema` in the result includes these restored observations.
Their coverage applies only to the captured parents; it cannot establish
knowledge about unrelated tables.

Table captures own their nested mutable fields. The `Clone` methods on catalog
tables, columns, constraints, and indexes, and on schema model tables, fields,
constraints, indexes, enums, and triggers provide the same isolation to callers.

A table transition that lacks a complete projection is refused when reversal
needs its feature state. Key, foreign-key, and exclusion-constraint creation and
removal use the selected target's constraint projector for backing indexes and
column effects. An unavailable prediction leaves no reverse capture and refuses
feature reversal that needs it.
Index partitioning, table properties, triggers, and security transitions also
need their corresponding state projectors before such combinations can be planned.

On MySQL and MariaDB, rollback also removes a foreign-key backing index created
by the forward migration while preserving any prior or same-run index whose
leading key columns cover the foreign key. Planning refuses an ambiguous
incomplete-index shape or a plan that later removes every covering index.

`SchemaDiff.ForeignKeysRemovedWithTables` carries the local and referenced
columns needed for that ordering as supplemental metadata keyed by table and
constraint name. It does not independently represent a removal and is ignored
without a matching `ConstraintsRemoved` entry, leaving the existing comparable
`ConstraintRemovalInfo` value unchanged.

`ConcurrentIndexAutomatic` uses the native populated-table heuristic,
`ConcurrentIndexDisabled` selects ordinary index statements, and
`ConcurrentIndexAll` requires the requested forward target capability. The
reverse selects its concurrent modifier independently: it uses the matching
concurrent capability when available and an ordinary blocking statement when
the reverse-only capability is absent. An explicitly requested unsupported
forward operation still fails. This bidirectional API replaces the pre-v1
structural-only `ReverseSchemaDiff` function; no compatibility wrapper is
retained.

For generated pairs, `MigrationFilePair.NoTransaction` is true when either the
forward or reverse file requires non-transactional execution; inspect the two
directional `RequiresNoTransaction` values when a caller needs to distinguish
which side carries the requirement.

`WriteFilesContext` additionally lets an embedder cancel waiting for the
cross-process publication lock and rejects concurrent use of one plan with
`generator.ErrMigrationPlanInUse`. `GenerateMigration` remains the convenience
composition of planning and publication and propagates its context through
both phases. The returned `generator.MigrationFiles.Files` slice is the
authoritative list of generated pairs and published paths, in apply order.

With `GenerateMigrationOptions.CheckDestructive` set and `AllowDestructive`
unset, a plan holding a destructive statement is refused with a
`*generator.DestructiveStatementsError` before any file is written. Its
`Destructive` field carries the assessment of each destructive statement, in
run order, and `Summary` describes them in one line without naming an option,
so a command line reads the error with `errors.As` and names its own flag.

`MigrationPlan.Close` releases the migration directory the plan holds without
publishing anything, for an embedder that builds a plan and then decides
against it. It is a no-op on a published plan and a no-op called twice, so it
composes with `defer`. An embedder that never calls it leaves the directory
held until the plan is garbage collected, which on Windows blocks removing or
renaming that directory for as long as it takes.

`GenerateMigrationOptions.PriorMigrationsFS` carries an immutable,
already-authorized migration history into shadow verification. The same
snapshot becomes a publication precondition: `WriteFiles` returns
`generator.ErrMigrationDirectoryChanged` if the bound output directory no
longer matches it, so a refreshed integrity file cannot legitimize different
history.

`GenerateMigrationOptions.ShadowGenerated` is the desired schema shadow
verification compares with when the shadow database interprets values in
another database context than the target, such as a dev realm of it: a
provider binds a declared value to the database it names, and a bound value
cannot be bound again. Nil compares with `Generated`. `ptah migrations
generate` loads its sources a second time, bound for the shadow, exactly when
the provider resolves the two addresses to different contexts.

`migration/safety.RenderJSON` writes a `safety.Report` containing the highest
risk, destructive verdict, and rendered statement assessments. The native
`ptah migrations plan --format json` command writes that document to standard
output. `GenerateMigrationOptions.ReportFormat: "json"` instead publishes one
`.safety.json` file beside each generated migration pair.

Candidate and baseline shadow failures preserve a typed
`*shadow.VerificationError` through `PlanMigration`,
`GenerateMigration`, `shadow.VerifyBaseline`, and command wrappers. Use
`errors.As` to inspect `Result.Stage` and the structured `Result.Mismatches`;
operational failures also expose their underlying error through `Unwrap`. A
schema mismatch carries the complete, deterministically ordered mismatch list
without a wrapped execution error. Baseline failures retain the
`baseline shadow check failed:` display prefix while preserving this typed
contract. Candidate and baseline verification share stage names at common
boundaries. Baseline verification can additionally report `target-introspect`,
`reset-schemas`, and `drop-metadata`; candidate-only `round-trip-down` and
`round-trip-up` stages do not occur during baseline verification.

`migration/shadow.VerifyRollback` requires the caller's open
target `dbschema.DatabaseConnection`. It checks the target and shadow's live
dialects and selected database realms before resetting the shadow, rather than
trusting a caller-supplied dialect or URL-derived database name.

`RollbackVerifyOptions.ValueRounding` applies the target rollback's rounding
policy to the shadow replay and rollback. Its zero value evaluates the
`rounded-values` checks. Setting `Allowed` skips those checks alone and leaves
ordinary checks enabled; `Request` names the caller's opt-in in a refusal.

Atlas revision metadata is represented explicitly by `AtlasRevisionType` on
`MigrationRevision`. `SetAtlasRevision` implements Atlas's metadata-only
history transition: it preserves existing clean rows through the target, adds
missing manually-set rows, converts dirty rows to the combined applied and
manually-set type without discarding diagnostics, and removes rows above the
selected version.

In exact-identity mode, it also removes source-retired rows
that the compatibility adapter's source comparator places above the selected
target, matching Atlas CE even when their stored numeric ordering key is no
longer reconstructable. If the source format cannot order a retired identity
without missing role or walk-position context, the operation refuses before
changing metadata instead of comparing opaque identity bytes.

It returns an
`AtlasRevisionSetResult` describing every changed migration as a numeric order
key, exact revision identity, and description in `AtlasRevisionChange`.
`GetMigrationStatusSnapshot` returns status and the exact revision rows used to
derive it from one metadata query.

`migration/migrator.WithAtlasRevisionVersions` separates an Atlas revision's
opaque string identity from the numeric `Migration.Version` that governs
execution order. The map key is that numeric order key and the value is the
exact revision-table identity; a present empty string is an owned empty
identity, not a request to fall back to the file name. Compatibility adapters
may include mappings for migrations a baseline squashed out of the loaded
filesystem so existing history and the high-water mark remain interpretable.

`Migrator.WithAtlasRevisionVersionComparator` supplies the matching source
format's relationship between a retired identity and the selected target for
metadata-only set operations. The callback receives
`AtlasRevisionOrderIdentity` values carrying the exact key, Atlas row type,
operator marker, and a provider-owned repeatable bit. This lets an adapter keep
baseline, versioned, and repeatable roles distinct instead of reconstructing a
retired identity from its token. Its false result is a fail-closed ambiguity
signal, not an instruction to fall back to lexical order.

Passing a non-nil map also keeps a persisted exact identity readable after its
source file is removed: the retired row receives a history-only runtime, while
its exact key still contributes to source ordering. Only migrations that the
provider actually loads own identities and pending work. `MigrationRevision`
JSON emits `atlas_version` for a present Atlas
identity, including the exact empty identity, and omits it for an ordinary
numeric revision; unmarshaling preserves the same distinction.

`MigrationStatus` JSON likewise emits `current_version_key` for every present
exact current identity, including an empty one, and omits it for ordinary
numeric status without an exact key. Unmarshaling restores
`CurrentVersionKeySet` from the member's presence without exposing the presence
bit as a second JSON field. The presence bit is authoritative during marshaling,
so a stale key value with the bit unset stays absent.

`migration/migrator.WithAtlasRevisionTypes` carries source-format metadata that
filename conversion cannot recover. A compatibility adapter marks a surviving
Flyway baseline with the combined baseline-and-applied bits: Atlas CE writes the
ordinary applied type for both `V2` and `B2`, but the combined marker lets Ptah
distinguish an already-settled `B2` from an unsafe `V2` to `B2` replacement when
both own exact revision identity `2`. It still renders as `applied` and does not
create the implicit lower-history boundary of a pure baseline row. Missing map
entries retain the ordinary applied type. `SetAtlasRevision` adds the manually
set bit to the source marker, so a settled Flyway baseline becomes the combined
value `7`; it renders as `manually set` while retaining the baseline
discriminator for later apply.

`BaselineWithOptions` preserves the pure baseline type when it records one of
those source baselines and writes `Ptah/source-baseline` to `operator_version`.
That durable marker proves which source the boundary selected. An ordinary
mapped source migration instead keeps `Ptah/source-identity`; because it lacks
the source-baseline marker, a same-token baseline introduced later remains
ambiguous and fails closed. The source-identity marker also distinguishes an
exact numeric source token from an ordering key recorded by an older Ptah
build.

`migration/migrator.WithAtlasRepeatableVersions` preserves the repeatable role
when a compatibility adapter converts source files to numeric Atlas filenames.
It takes numeric execution-order keys, deduplicates them, and does not infer the
role from an empty revision identity: an ordinary source migration can also own
an exact empty token. Missing keys retain the repeatability parsed from the
Atlas filename.

`migration/dbtest` exposes the declarative testing engine used by
`ptah migrations test` and `ptah schema test`. Embedders can construct
`Case`/`Step`/`Assertion` values in Go or load YAML, select cases with
`FilterCases`, run against an ephemeral or explicit throwaway database, and
render text, JSON, or HTML reports. See [Declarative database
testing](testing.md).

Both `Options.Runtime` and `SchemaOptions.Runtime` require an explicitly
selected `engine.SchemaRuntime`. A missing runtime or canceled context
is refused before any database is opened. The same runtime converts and
compares the desired schema and plans convergence for every case.
`SchemaOptions.Shape` selects statement grouping for the initial schema and
each `apply_schema` step. `Case.Atlas` retains the expressions that need the
isolated database URL when a step uses `self.dev_url`. Treat it as opaque.
`dbtest.Options.IsolateEachCase` and `dbtest.SchemaOptions.IsolateEachCase`
give each serial case a separate database on the specified server. With
the zero value, serial cases share the explicit URL.

`dbtest.Step.ProfileLimits` holds a step to the limits of a profile on every run,
also on one without `Options.Profile`. A non-nil empty value sets no limit and
still has the step measured. Such a run is profiled, so the conditions of
`ProfileOptions` apply to it and `ErrProfileRefused` is its refusal. A case with
such a step gets a database of its own, and the other cases share the explicit URL
as they do without it.

`dbtest.ObservedLock.Workload` marks a lock that a session of the step's workload
held. `ProfileLimits.MaxBlocking` does not count it.

`dbtest.DatasetStep.Definition` is a dataset that a `.test.hcl` file declares.
`dbtest.ParseAtlasTestCases` sets it, and an embedder has no way to build one; name
a manifest in `DatasetStep.Manifest` instead.

`dbtest.Step.Workload` runs statements beside a `migrate_to` or `exec` step, and
`dbtest.StepResult.Workload` holds what they met. A run that carries one on an
engine other than PostgreSQL and MySQL is refused with `ErrWorkloadRefused`.

`dbtest.Options.MigrationsFS` supplies one immutable history to every
`migrate_to` step; nil retains the pathname-based fallback for embedders that
have not captured a snapshot.

`core/schemasource` executes an explicitly configured program without a shell,
bounds its runtime and captured output, cleans up descendant processes, and
parses SQL, HCL, or YAML stdout into Ptah's schema IR. Empty output is rejected
to prevent an accidentally broken provider from becoming an empty desired
schema, and displayed stderr/parser diagnostics are bounded, secret-redacted,
and terminal-safe. Embedders can use the same external desired-schema contract
as the CLI without depending on Cobra or any command-tree package.

`schemasource.Run` takes a `schemasource.Formats`, the readers of each output
format, because the SQL and HCL readers decode owner syntax and the package
links no owner. `sourceformats.New` returns the bundled readers, with YAML, SQL
and HCL read by the owners it is given. `sourceformats.NewWithNotices` returns
the same readers and also writes a warning line for each SQL name longer than
the identifier limit of a server that cuts it, such as PostgreSQL's 63 bytes.

`Formats.ReadYAML`, `ReadSQL`, and `ReadHCL` receive the caller context first.
The schema command deadline covers both execution and output interpretation.
Cancellation returns no parsed schema, even if a reader returns a result after
the context expires. `Formats.ReadHCL` then receives the document bytes,
filename, and caller dialect.
`schemasource.Command.Dialect` selects SQL grammar and the default reader of
scoped HCL blocks. `atlascompat.ParseHCLOptions.Dialect` provides the same HCL
selection to embedders.

`sourceformats.Relations`, the last argument of `sourceformats.New`, says which
table a SQL document's standalone objects are attached to, so a DROP TABLE
removes them with the table. With none, a DROP TABLE in a document whose model
holds a standalone object is refused.

`core/difftypes.SchemaDiff` stores index additions and removals as
canonical `[]IndexRef` fields. Every index reference includes its owning
table. Live comparisons also snapshot catalog identifier semantics into the
diff so comparison, destructive-change policy, forward planning, and reverse
planning use one source of truth.

The index changes a plan makes in place each have a `SchemaDiff` list:

- `IndexesRenamed`, as `IndexRename` entries naming the table and both names;
- `IndexCommentsChanged`, an index comment a plan writes apart from the
  index, as `IndexCommentChange` entries naming the table, the index, the
  name a renamed index had, and both comments. An entry is a comment that
  differs, a renamed index's comment, which moves to the new name, or a
  dropped index's comment, which its table keeps until a plan removes it.

An index renamed is in neither `IndexesAdded` nor `IndexesRemoved`. The
comparison fills these lists only on a target whose capability set holds
`index_rename` or `comment_attributes`, which no built-in preset holds and an
executable provider's session may state. A change of an index setting an owner
holds, such as a YDB global index's partitioning, is the owner's feature
change, carried by its table's `TableDiff.FeatureChanges`. Every built-in
planner refuses a diff that carries one with `ptaherr.ErrUnsupportedFeature`,
so a diff built by hand cannot reach a planner that would plan nothing for it.

On MySQL and MariaDB the server drops the index it built for a foreign key once
an addition begins with the key's columns. Each such addition names that index:
`IndexChange.Replaces` for an index, `ConstraintAdditionInfo.Replaces` for a
`UNIQUE` or `PRIMARY KEY`, and `ColumnDiff.Replaces` for the own `UNIQUE` a
column gains. The index is also in `IndexesRemoved`, and a planner drops it in
the first statement it writes for one of those additions.
`SchemaDiff.IndexesTakenOver` keys what all additions take over. The fields
stay out of the JSON shape.

A PostgreSQL extension's installation, removal, version update, move and
comment are the extension owner's changes in `SchemaDiff.FeatureChanges`
(`pgextension.Change`); the diff has no list of its own for them.

Row-level security policies are carried the same way. `RLSPoliciesAdded` and
`RLSPoliciesRemoved` are `[]RLSPolicyRef`, and `RLSPoliciesModified` is
`[]RLSPolicyDiff`; all three name the owning table alongside the policy name.
The pair is the identity, not decoration: a PostgreSQL policy name is scoped to
its table, so two tables in one schema may each carry a policy called
`tenant_isolation` and neither the comparator nor the planner can tell them
apart from the name. The table half is matched under the diff's identifier
semantics rather than as a raw string, which is what makes the desired
spelling `public.orders` and the introspected spelling `orders` one table
across the forward and reverse directions. Embedders that build these lists by
hand must fill both fields; a reference the target schema cannot resolve is
rejected with `ptaherr.ErrInvalidSchemaDiff` rather than silently omitted from
the plan.

`core/difftypes.ViewDiff` also records the view body that is in
force before the diff is applied, and whether the entry is being planned as a
rollback. Planners read the body to decide whether the target engine accepts an
in-place view replacement; PostgreSQL accepts `CREATE OR REPLACE VIEW` only when
the new query appends to the old column list over the same relations. Where that
can be neither proved nor ruled out — an unknown prior body, a `WITH` prefix, a
`SELECT *` projection, a top-level set operation — the rollback flag settles it:
a forward plan keeps the replacement, which preserves dependent objects and the
privileges on the view and fails loudly if the engine refuses it, while a
rollback drops and recreates, which always applies. Embedders that build a
`ViewDiff` by hand and leave both fields empty get the forward answer.

`core/difftypes.RLSPolicyRef` and `RLSPolicyDiff` carry a
`Desired` policy and a `TableSchema`, both off the wire. The policy is what
CREATE POLICY renders from; the schema is the one the owning table is declared
under, which SQL Server addresses a policy by and which cannot be read off the
policy itself. An added or modified entry carrying no policy is refused with
`ptaherr.ErrInvalidSchemaDiff` rather than skipped, because a plan that
silently drops an access-control operation reports success while leaving the
database unprotected. A removal carries neither: `DROP POLICY name ON table` is
written from the two names.

`SchemaDiff.TablesAdded` is `TableChanges` rather than `[]string`. Each entry
carries the table's declaration, that table's columns with embedded fields
already folded in, the enums those columns name, and the table-level
constraints it owns — everything CREATE TABLE
renders from, which otherwise lives in three flat lists keyed by the Go struct
rather than owned by the table. The constraints are there for a target that
cannot ALTER one into place: SQLite has no `ADD CONSTRAINT`, so a constraint
missing from the `CREATE` has no second chance, while every other target plans
each one as its own addition and never reads them. `Names()` gives the table
names in the spelling
the comparison produced. The `tables_added` JSON report is an array of names.

`SchemaDiff.TablesRemoved` is `TableRemovals`. Each removal carries its report
name and a `schemacapture.TableObservation` with columns, indexes, constraints,
triggers, facets, named feature children, and coverage limits. `Clone()` owns
the nested common state. `Names()` and the `tables_removed` JSON report expose
only names; that report cannot replay a plan. A missing capture does not prove
that a table has no children.

`SchemaDiff.DeclaredTables` carries every table the declaration holds, also once
and off the wire. A foreign key names the table it references, and that table is
usually one the diff does not touch — an existing parent a new child points at —
so resolving `parents` to `app.parents` needs the declared list rather than
anything a per-entry operand could carry. A `TableCreation` carries the columns
whose references become constraints and the self-references the declaration
recorded for it; this is the other half.
The PostgreSQL and MySQL planners refuse a diff that adds a column to a table
this list does not hold with `ptaherr.ErrInvalidSchemaDiff`.

`TableCreationsFor` computes dependencies once per batch. For an existing
snapshot, `TableCreationFrom` takes ownership of the supplied table declaration
and copies the dependency and self-reference lists for that table. Pass an
independent declaration for each creation.

`TableCreationFor`, `TableObservationFor`, and
`TableCreationsFor` require the
target's identifier semantics. `TableObservationFor` also requires the target
dialect so SQLite names retain their exact whitespace. Each capture selects named feature children by
structured parent identity and retains their coverage limits. A literal dot in
a table name cannot select children from a similarly spelled qualified table.
An empty capture retains unknown namespace claims; it does not prove absence.
Captured tables, fields, constraints, indexes, enums, and triggers do not share
mutable definitions with the source document. Observed captures own their nested
catalog columns, constraints, indexes, and table settings as well.

`SchemaDiff.DeclaredUserTypes` carries the declaration's type vocabulary — the
domains, composite types, ranges and enums a column may name — once for the
whole diff rather than on each entry. A column carries a type NAME and the
declaration carries the schema that type lives in, so `positive_int` renders as
`app.positive_int` only once the two are put together; and a column may name a
type nothing in the diff changes, so no per-entry operand reproduces it. A
planner resolves a created table's column types through it. `TableChanges`
keeps its columns as written until `Qualified` runs, so a caller that wants the
declaration rather than the rendering has it. An embedder building a diff by
hand fills the field with `difftypes.UserTypeVocabularyOf(desired)`; one that
omits it renders user-typed columns as the bare names the author wrote.

`SchemaDiff.DeclaredForeignKeys` carries every foreign key the schema the plan
runs against holds, once and off the wire. The MySQL family cannot `MODIFY` a
column a foreign key references, so a change of a column's type or collation
drops that column's keys and puts them back; the keys themselves are unchanged, which is why the
diff's own change lists never name them. The field is direction-dependent in a
way the other three are not read for: a rollback drops and restores what the
PRE-CHANGE database held, so the reversal fills it from the introspected schema
rather than carrying the forward value across. An embedder building a diff by
hand fills it with `difftypes.ForeignKeyDeclarationsOf(desired)`; one that omits
it gets a bare `MODIFY COLUMN`, which MySQL refuses with errno 3780 and MariaDB
with errno 1832.

`SchemaDiff.DeclaredConstraintHosts` carries the whole declaration of every
table a constraint change names — columns, enums, constraints, indexes and
triggers. A target with no `ALTER` for a constraint change rebuilds the table
around it, and a rebuild renders the table entire; such a table has no entry in
`TablesModified` at all when the constraint is its only change, so no per-table
operand carries it. It is direction-dependent for the same reason
`DeclaredForeignKeys` is: a rollback rebuilds the table the pre-change database
had. An embedder building a diff by hand fills it with
`difftypes.ConstraintHostDeclarationsOf`; one that omits it gets a refusal
naming the table rather than a rebuild from nothing.

`SchemaDiff.DeclaredTableDependencies` carries the table dependency graph of
the schema the plan runs against, keyed by qualified table name. A child must
be dropped before the parent it references. Captured removals retain their
prior constraints; this graph also describes tables that remain in the schema.
A reversal carries the pre-change database's graph, and a table that graph
does not name orders as it arrived. Reverse removals of accepted creations use
`TableCreation.DependsOn` to order those tables before this graph is applied.
An embedder building a diff by hand and omitting the graph gets its removals
in the order it wrote them.

`SchemaDiff.DeclaredFunctions` carries what putting a set of functions in
creation order needs beyond the functions themselves: the order the
author declared them in, and which function's body calls which. A body may call
another function, so a `CREATE` has to come after what it calls; the bodies
travel with the additions, but the additions are sorted by name, and neither the
edges nor the author's order is a property of any one entry. It is
direction-dependent like the carries above. Omitting it costs the ORDER and not
the statements: a routine the ordering does not name is still created, in the
order the diff stated it.

`SchemaDiff.IndexesAdded` is `IndexChanges` rather than `[]IndexRef`. An index
addition used to be a **reference** — a name and a table — with the definition
left in the declaration for a planner to look up, which is what made rendering
one `CREATE INDEX` need the whole document. Each entry carries the index and the
relation it belongs to; the owner is not written on the index, so it is resolved
once where the declaration is (a declaration may name the table, may name none
and belong to the struct it was written on, and a materialized view is an owner
too). `IndexAdditions()` still answers the references, which is what an identity
check, an ordering or a pairing is written from, and the JSON is unchanged:
`indexes_added` has always been an array of references.

An addition that describes no index is refused rather than rendered, because a
`CREATE INDEX` with neither columns nor an expression is not SQL.
`IndexesRemoved` stays `[]IndexRef`, because `DROP INDEX` is written from the
name.

`SchemaDiff.ConstraintsAdded` and `ConstraintsRemoved` are `ConstraintAdditions`
and `ConstraintRemovals` rather than `[]string`. Each direction carried two
lists — a list of names beside a list of records under
`ConstraintsAddedWithTables` — explicitly not index-aligned, so every consumer
correlated them by name, and a name with no record was a shape a planner had to
resolve against the declaration it was handed. One list per direction carries
the records; `Names()` answers the question the name list answered, including
its multiplicity: a name repeats once per host, which is what an embedded
inline-relation mixin produces and what `migration/safety` counts.

Only `SchemaDiff` carries the `constraints_added` and `constraints_removed` JSON keys.
Each record names its table, even when the table also has column changes.
Use `additions, missing := difftypes.ResolveConstraintAdditions(desired, dialect, names...)`
to build a diff by hand. Check `missing` before assigning `additions` to
`ConstraintsAdded`. Each name appears once per host, even for repeated
requests. The resolver includes field foreign keys and column checks.
It fills `Identity` using the dialect's identifier rules.
`difftypes.ConstraintAdditionsFor(desired, names...)` omits the missing list
and leaves identity normalization to the planner.

`SchemaDiff.RLSEnabledTablesAdded` and `RLSEnabledTablesRemoved` are
`RLSEnabledTableChanges` rather than `[]string`. An ADDED entry is the
declaration, which is what a target rendering a declared comment needs; a
REMOVED entry carries the table name and nothing else, because the enablement
being removed is one the database reports and no declaration describes.
`Names()` gives the table names, and the JSON is unchanged: both keys have
always been arrays of names.

`SchemaDiff.RLSPolicyIdentityConflicts` is the companion, also off the wire. It
records declared policies that resolve to one identity — something the three
lists cannot show, because a colliding pair is already one entry by the time
they exist. A planner refuses a diff that carries any. An embedder building a
diff by hand will not produce one and need not populate it; an embedder reading
a diff the comparison produced must not plan it while it is non-empty.

`core/difftypes.MaterializedViewDiff` carries one too. No engine
has an in-place replacement that keeps a materialized view's rows, so a change
to the common view is a drop and a create, and the create renders from this
field. `FeatureChanges` carries owner changes to settings attached to the view,
as `TableDiff.FeatureChanges` does for a table. `Replaces` reports whether the
entry needs the drop and the create: a common change does, and so does an owner
change value that implements `schemaext.OwnerReplacement` and reports true; an
entry holding only in-place owner changes keeps the view. The former
`RefreshChange` field and `MatViewRefreshChange` type are removed without
aliases. This changes behavior; pre-v1, so no compatibility is owed.

`MaterializedViewDiff.PreviousBody`, also off the wire, is the query the
database holds the view with before the change runs. A planner orders the
view's drop by what that query reads, not by what the declaration reads,
because the drop runs against the database and the server refuses to drop a
relation another one still reads there. An embedder that leaves it empty gets
the order the declaration gives.

`core/difftypes.TriggerRef` and `TriggerDiff` carry a `Desired`
field too, and the reference type is the one place where it means something on
one list and nothing on another: a `TriggersAdded` entry carries the declaration
CREATE TRIGGER renders from, while a `TriggersRemoved` entry carries none,
because a DROP is written from the trigger's name and its table. A rollback
therefore does more than exchange the two lists: it resolves each reversed
addition against the pre-change database, and strips the operand from each
reversed removal.

`core/difftypes.FunctionDiff` and `SequenceDiff` carry a
`Desired` field for the same reason: a function modification renders as CREATE
OR REPLACE and needs the whole body and attribute set, and an ALTER SEQUENCE
reads the option values off the declaration while the change map only names
which options moved. An empty one plans nothing for that entry. `FunctionDiff.Desired` is the declaration as
written, not the copy the comparison folds: the comparison canonicalizes case
and normalizes MySQL type spellings on both sides so that two spellings of one
function converge, and rendering from that copy would write Ptah's
normalization into the user's DDL.

`FunctionDiff.CurrentName` names the routine the database holds as the read
reports it, with its schema, where `FunctionName` spells the declaration's
name, which may leave the schema out. A rollback looks up the definition it
restores under that name, the routine's kind and `CurrentSignature`, and
creates the routine under `FunctionName`. An entry that leaves `CurrentName`
empty is looked up under `FunctionName`. Where `CurrentSchema` holds no routine
of that name, kind and signature, `PlanBidirectionalSchemaDiff` returns an
error wrapping `ptaherr.ErrInvalidSchemaDiff` rather than a rollback that keeps
the changed routine. A removed routine with nothing to restore it from is
refused the same way.

`FunctionDiff.FeatureChanges` carries the changes an owner reports for a
routine's facets, such as the options of a SQL Server routine's header. Each one
replaces the routine, so the entry's CREATE writes it from `Desired`, and a
comparison adds an entry for a routine whose facets alone changed. A
replacement of a routine that holds a facet the declaration's source has no way
to state is refused with `ptaherr.ErrUnsupportedFeature`, since the routine
would be created without it.

Routine facet coverage uses the same identity as the routine. An unqualified
name takes the connection's default schema. An explicit schema and the overload
signature stay attached to the claim. Claims that collide after binding are
refused, and coverage for an excluded routine is excluded with its owner.

Domain, composite and range changes are the type owners' changes:
`pgtype.DomainChange`, `pgtype.CompositeChange` and `pgtype.RangeChange` for
the PostgreSQL family, and `oratype.DomainChange` and `oratype.ObjectTypeChange`
for Oracle. Each carries its captured `Before` and `After` operands, which
supply both plan directions. A range replacement without a valid operand is
refused before scheduling.

`core/difftypes.RoleDiff` carries the object it renders rather
than a reference to it: a `Desired` field, off the wire, holding the declaration
the planner writes the change from. A role's `password_update_required` entry
records only that a password has to be set and never the value. An embedder
that builds the entry by hand and leaves `Desired` empty gets no statement for
it. A reversal resolves the field against the pre-change database, so a
rolled-back password change sets nothing, the database holding no password to
restore.

`core/platform/identifier` exposes the reusable value types and conservative
dialect defaults behind that contract. `identifier.FromDescriptor` reads the
defaults from a dialect descriptor, and `ForDialect` is that function over the
process dialect registry. `Semantics.DefaultSchema` is where an object named
without a schema is created, and `Semantics.SearchPath` every schema a name
written without one resolves in, in search order: on PostgreSQL the session's
`current_schemas(false)`. An empty path is not known, and a reader of
unqualified names takes one to be in any schema. `Equal` and `IsZero` compare
the path too, and `Clone` copies it.

`Semantics.TrailingSpacesIgnored` carries the descriptor's rule that trailing
ASCII spaces do not distinguish a principal name, as on SQL Server.
`StoredName` and role/grantee identity keys apply it; leading spaces and tabs
remain part of the name. The rule participates in `Equal`, `IsZero`, and JSON
snapshots (`trailing_spaces_ignored`). PostgreSQL, MariaDB and Oracle retain
the leading space that distinguishes ` public` from the `PUBLIC` grantee.
MariaDB declarations with trailing ASCII spaces are refused at validation,
because `CREATE ROLE` removes them; trailing tabs remain significant.

`core/platform/capability.ForDialect` answers the default preset a dialect's
descriptor names, which an offline command plans with. An engine no descriptor
describes has none. When an executable provider states the facts its engine is
planned with offline (`Engine.default_capabilities`, contract 25.22), the host
records them with `capability.RegisterDefaults` while the provider is selected,
and `ForDialect` answers them under the engine's names.

The facts of each release line it declares (`ReleaseLine.capabilities`) are
recorded with `capability.RegisterReleaseLines`, and
`capability.ProvidedReleaseLine` resolves a server version to the line it
equals or the longest line it starts with followed by a dot. When every
declared line is a release, the lines also form a ladder: a release that names
no line is planned with the line it falls on, or with the newest line when it
is newer than all of them, and `capability.ResolveServerVersion` answers such
an engine as it answers a built-in dialect with a ladder. A registration lasts
for the life of the process. A name a descriptor describes, or one already
registered with other facts, is refused.

`core/platform/descriptor.Dialect` is what an engine states about itself, as
data only. Beside its names and aliases, protocol family, default schema,
identifier rules and placeholder style, it carries what shared packages read
in place of a dialect's name:

- `TemporarySchema`: the schema whose objects the server makes temporary,
  `temp` on SQLite and `pg_temp` on PostgreSQL. A schema file that names an
  object in it is refused, as `CREATE TEMP TABLE` is. Empty means no schema
  name makes an object temporary. `TemporarySchemaPrefix` begins the name of
  the schema the server gives one session, `pg_temp_` on PostgreSQL, and
  `TemporaryTablePrefix` begins the name of a table the server makes
  temporary, `#` on SQL Server.
- `Identifiers.Triggers`: where the server keeps trigger names, per table or
  per schema, and how it compares them. A schema file that declares a second
  trigger under a name the namespace holds is refused.
- `Preparation`: how a declared schema is prepared for the engine: enum
  columns, rewritten types, and the names of unnamed constraints.
- `ViewColumnNames`: what the server answers to a view whose query leaves a
  column without a name or gives two columns one. A plan that creates such a
  view is refused before its first statement. `ListedApart` says that the
  catalog keeps the column list of a view apart from its query, and a plan that
  changes only those names is reported with both lists.
- `Comparison.ViewChangeDropsTriggers`: a change to a view's query requires
  recreating its triggers, including undeclared triggers the source leaves
  unmanaged.
- `Query`: how `core/query` spells what engines spell differently.
  `ModuloFunction` selects `MOD(a, b)` and `InsertRowsFromDual` selects
  `SELECT … FROM dual` with `UNION ALL` for multi-row inserts.
- `Scripts`: how a script is cut into statements, including the grammar of
  the bodies that hold statements of their own (`Bodies`) and a line that
  ends a statement and reaches no server (`TerminatorLine`).
- `Literals`: how `migration/datadiff` writes a value as a literal.
- `ManagedData`: how managed rows are compared and changed.
- `Seeds`: how `migration/seeder` runs seed files and records them. Its
  tracker statement names the table through the `TrackerTable` and
  `TrackerTableText` placeholders, which the seeder fills with the qualified
  name where the connection keeps Ptah's tables in a schema of their own.
- `DevRealm`: how Ptah names, locks, isolates and resets a dev database on
  the engine, and `SchemaIsDatabase`: whether a schema is the database the
  connection selected.
- `Conversion`: what the schema readers and converters read of the engine,
  such as its property shortcuts and how its row-level security is held.
  `TinyIntUnsigned` selects `uint8` for a bare `TINYINT` in generated Go code.
- `Names`, `IndexNaming`, `CheckNaming`, `ConstraintNaming` and
  `ForeignKeyNaming`: how the server resolves a name a schema file writes, and
  the names it gives the indexes, CHECKs, constraints and foreign keys the
  file leaves unnamed. `IndexNaming.BaseBytes` is how much of a column's name
  an index keeps before the `_2` and on it takes where the name is held.
  `ForeignKeyNameRules` refines `ForeignKeyNaming` where servers of one naming
  differ: the longest derived name CREATE TABLE keeps, and whether some
  release lines name an unnamed key by its number alone. A registry refuses
  `ForeignKeyNameRules` without a `ForeignKeyNaming`, and a `ForeignKeyNaming`
  or `CheckNamingTableNumbered` whose `IdentifierLimit` states no length in
  characters, which is what the server holds a derived name to.
- `CheckNames`: where the server keeps a CHECK name unique, how it compares the
  names, the code points beyond ASCII it folds (`CodePointRange`), and the error
  it answers.
- `Comparison.SharedObjectNamespace`: the kinds of object that share one
  namespace in a schema, as an `ObjectNamespace`. A declaration that gives two
  of them names the server may read as one is refused, and so is a plan that
  creates an object of one kind and drops one of another under such a name.
  Oracle states tables, views, materialized views, routines and sequences,
  and `RoutinesDroppedFirst`: its plan drops a routine before it creates a
  table, a view or another routine, which may take the name.
  SQL Server states tables, views, routines, sequences, constraints and
  triggers; a constraint or a trigger is in the schema of its table, two
  constraints or two triggers of two tables are compared with each other, and
  a constraint the database holds and the plan keeps is compared with each
  object the plan creates. A plan that moves a constraint to another table
  under its name is refused too, since it adds the constraint before it drops
  the old one. A synonym is in
  that namespace on SQL Server too, and the checks do not read it, since a
  feature owner holds it; a plan that names one like another object fails on
  the server.
- `Comparison.RoutineOverloads`: the server holds two routines of one kind and
  one name apart by their argument types. PostgreSQL, CockroachDB and
  YugabyteDB state it. Where it is false, a plan that creates a routine and
  drops one of its kind spelled alike is refused, because the two are one
  routine.
- `ReplaceRoutineWithoutDrop`: the routine CREATE statement replaces a
  routine of the same kind while keeping its object privileges. The shared
  routine planner emits no preceding DROP or grant restoration. Oracle states
  it; false keeps the planner's separate DROP and CREATE statements.
- `Statements` and `TableOptions`: how the server reads the role and table
  statements a schema file writes. `Statements.DoBlocks` names the procedural
  language of a DO block that declares roles, one of `DoBlockLanguages`, such
  as `DoBlocksPLpgSQL`; a registry refuses any other value, and the SQL reader
  reads the block with that language's reader. `TableOptions` are the options
  after a CREATE TABLE that set a property of the engine's own group, and no
  other group. An option's `Words` spell it, such as WITHOUT ROWID, and the
  parser reads them as the option set to true, in a file of any dialect or of
  none; an option with no `Words` is one another grammar reports, such as a
  storage parameter of a WITH clause. A registry refuses a word that is empty
  or holds whitespace.
- `URLs`: how a database URL of the engine is read and compared before
  anything is connected: the port a URL that names none reaches, the dialect
  its URLs are compared as, a grammar beyond the one `net/url` reads, and the
  schemes whose URL names a database file.
- `Atlas`: where the engine stands in the Atlas CLI contract `ptah-compat`
  implements: the docker images and drivers of a dev URL, whether any Atlas
  edition has a driver for it, and the attributes, refused blocks and column
  types an Atlas HCL schema holds for it alone.
- `CleanCheck`: how Ptah tells whether a database holds anything before
  `migrate apply` adopts it or a dev database is reset: which of the two
  checks govern the engine, the catalog query that lists its tables where its
  URL selects no schema (where it selects one, the engine's schema writer
  reads them), and how a refusal names what it found.
- `SchemaAttributesQuery`: the catalog query that reads a schema's character
  set and collation, and `QualifierRefusal`: why a schema qualifier does not
  rewrite a planned migration on the engine.
- `SystemSchemas`: the schemas a PostgreSQL-family engine owns beyond
  information_schema and the pg_ namespaces every member owns: the ones a
  realm read leaves out, the ones a schema document may not hold, and the
  ones every database holds that a migration never creates. Beside the
  names, it states the name prefixes a document may not hold, and the
  names whose spellings in another case it may not hold, where the server
  refuses to create them.
- `Migration`: whether the engine's reading decides the directives of a
  migration file whose dialect is unknown, the session settings a migration
  replay restores, and whether a value added to an existing enum type has to
  commit before a statement uses it.
- `DDLTransactions`: whether schema statements commit the file transaction.
- `Savepoint`: how the engine spells a savepoint inside a transaction.
  `migration/seeder` brackets each seed file in one, and a schema-scoped
  cleanup each drop on a server that rolls schema changes back as a unit
  (`capability.TransactionalDDL`). A registry refuses a descriptor whose cleanup is
  schema-scoped (`Cleanup.SchemaScoped`) and whose savepoint names no way to
  create one or roll back to it. A descriptor that sets
  `Cleanup.RevisionTables` must provide a catalog query in
  `Cleanup.RevisionProbe`. Provider sessions supply their own cleanup plans.
- `ScanLock`: the statement that keeps writers out of a table from the last
  read of its rows until a statement that would round or cut their values
  has run, with `ScanLockTable` standing for the table's name; where a lock
  statement releases the locks taken before it, the one statement that locks
  every table, with `ScanLockTables` standing for their entries; the statement
  that releases it where the end of a transaction does not; or why the engine
  has none, which the run's warning names. A registry refuses a lock without
  the placeholder, a statement for every table without the entry of one, a
  release without a lock, and a reason beside a lock.

A `descriptor.Registry` is an immutable, validated set of descriptors.
Both `descriptor.NewRegistry` and `platform.Register` reject undeclared
values with `descriptor.ErrInvalidDescriptor` and list the accepted values.
Use the constants in `descriptor` for revision queries, lint rules, comparison
options, schema preparation, online DDL, and identity inserts. The numeric
JSON values for `Atlas.CatalogForm`, `Atlas.ChangeWords`, and
`Atlas.CheckSpelling` each have a fixed meaning.

`core/platform` serves the process registry through `Dialects` and `Lookup`,
and `NormalizeDialect`, `DialectSpellings` and `IsPostgresFamily` read it. The
registry starts with the built-in engines, ready before any package-level
variable reads it. `platform.Register` adds an engine Ptah does not ship. It
only adds: an equal descriptor registered again changes nothing, and one that
claims a spelling, a file scheme, or a docker image or driver a different
descriptor owns fails with `descriptor.ErrConflict`, so each keeps its first
answer for the life of the process. `engine.New` registers nothing, and `engine/builtin.New` builds
providers for the built-in engines only.

A descriptor also states the planning grammars the engine has: a concurrent
index build (`ConcurrentIndexes`) and an online ALTER TABLE (`OnlineAlter`). A
capability says whether a given server takes such a grammar, and a capability
set cannot claim one the dialect lacks. A generated migration runs a
concurrent index build or drop, and the validation of a NOT VALID constraint,
outside its transaction.

A descriptor also states how the common model is lowered for the engine:

- `GeneratedTimeouts`: the lock and statement timeouts a generated migration
  states when a statement waits for a table lock;
- `GeneratedColumnDefault` specifies the persistence of a generated column
  whose declaration names none. When set, `Comparison.DefaultGeneratedKind`
  must specify the same value. An engine may supply a comparison default
  alone when the server chooses the storage.
- `Preparation.Enums` selects the column form for both rendering and comparison.
  Use `EnumColumnType` for a list of labels, `EnumNumbered` for a numbered list,
  or `EnumCheck` with `Preparation.EnumCheckType` for a column with a CHECK.
  Set `Preparation.EnumCheckQuotesColumn` to quote its column reference.
  `InlineEnum.TrailingSpacesRemoved` reports whether the engine trims labels.
- `ForeignKeysInCreateTable` and `IndexesBeforeForeignKeys`: where foreign keys
  go in a rendered schema.

A descriptor also states how the engine's text is read, and what in it reaches
outside the database:

- `Lexical`: how the shared SQL lexer tokenizes the engine's text, or the
  lexer of its own it is read with, and how a routine or view body is
  scanned. A lexer of an engine's own is a service of the engine, not a rule
  of the shared lexer: every reader of the engine's text gets that lexer's
  tokens;
- `Reach`: the constructs of the engine's grammar that reach outside the
  database a statement is sent to, which the plan and check-assertion scans
  refuse under the construct the descriptor names. Its call families, such as
  a table function that reads a URL, are refused on the engine that states
  them. `Everywhere` holds constructs whose spelling means nothing ordinary on
  any engine, such as `ATTACH` or `xp_cmdshell`. Each is a
  `descriptor.ReachConstruct`: the words a refusal prints and the parts of a
  statement that use it, such as a keyword sequence the statement starts with
  or a function it calls. The scans refuse every engine's `Everywhere`
  constructs on every engine, an engine Ptah does not ship included.

A descriptor also states, in `Grammar`, how the shared DDL parser reads the
engine's DDL: which words open an index, which clauses may follow a column
(`Columns`), a constraint (`Constraints`) or a key (`Keys`), which forms of
CREATE, ALTER and DROP INDEX (`Indexes`), ALTER TABLE clauses (`AlterTable`)
and statements (`Statements`) it has, and which routine grammar its routines,
triggers and DO blocks are written in (`Routines`). `Keys.ForeignKeyIndexName`
says that a name may follow FOREIGN KEY, and `Keys.ForeignKeyIndexNameNamesKey`
that the name is the key's own rather than its index's alone where no
CONSTRAINT symbol is written. A refusal the engine answers in its own words is
a sentence of the descriptor, which the parser writes after the position of
the construct it refuses.

`Grammar.Columns.IdentityProperty` says that IDENTITY, with or without a
(seed, increment) pair, makes a column an identity column, as T-SQL writes it.
SQL Server states it.

`Grammar.Columns.LikeNamesColumn` says that LIKE is not reserved, so an
unquoted LIKE where a column name is read names a column. SQLite and ClickHouse
state it. On every other target the parser refuses the word there, because it
copies another table's columns or is a syntax error.

`Grammar.Columns.NiladicFunctions` names the functions a default calls without
parentheses. Any other word written alone is refused where
`Grammar.Columns.BareWordRefusal` states why, kept as an expression where
`Grammar.Columns.BareWordExpressions` holds, and read as a string where
neither is set. A quoted name written alone follows the same rules, and is the
string it names where `Grammar.Columns.QuotedNameStrings` holds, as on SQLite.
`Columns.StoredDefaultFunctions` maps such a function to the spelling the
server stores, so a comparison does not plan it on every run.

`core/dataext` is the contract for what an engine does with data that its
descriptor cannot state:

- `Literals` writes a value in its column's type.
- `Columns` names the declared types that hold a moment.
- `Rows` types the rows a managed-data comparison pairs, and the rows a
  checkpoint bootstraps.
- `Writes` spells whole row writes, for an owner that writes every statement
  itself, as an executable provider does.
- `Seeds` runs a seed file, records one, and lists the tables a seed run
  guards. A service that also implements `SeedLedger` keeps the record of
  applied files in its own ledger, and a key conflict wraps `ErrKeyConflict`.

The first four link no database driver. An owner registers them on its target
as `engine.Target.Data`, and `engine.Runtime.DataServices` returns them for a
dialect: the zero `Services` when the owner registered none, and
`ptaherr.ErrUnsupportedDialect` for a target the runtime does not know. They
belong to the runtime that loaded the owner, never to the process.
`migration/datadiff.Render` and the managed-data comparison take them from the
caller; a diff whose owner spells its writes renders through
`datadiff.RenderStatementsContext`, which sends them to the owner.

A seed runs through the driver, which the rendering runtime does not link, so
`dbschema.DatabaseConnection.Seeds` hands out the seed service of the engine a
connection reaches. The descriptor says which engines need which
service (`Literals.ByOwner`, `ManagedData.TypedRows`, `Seeds.ByOwner`), and each
package refuses such an engine when it is given none, rather than write its
rows the generic way.

For built-in managed-row comparison, `ManagedData` describes how the engine
stores a `DATE` with clock fields, a decimal `FLOAT`, and canonical `JSON`.
It also declares which UUID inputs allow alternate punctuation. Comparison
uses the same rules for managed columns and row keys.

`migration/generator.GenerateCheckpointFromShadow` preserves the same live
semantics when a replayed history is rendered as a checkpoint: the render goes
through the shadow connection, so on SQL Server Ptah resolves the complete
candidate identifier set under the shadow catalog's collation rather than
under conservative offline rules.

`migration/generator.WriteAtlasCheckpointFileWithOptions` writes the Atlas
single-file checkpoint convention (and refreshes `atlas.sum`), where
`WriteCheckpointFilesWithOptions` writes the reversible Ptah pair (and
refreshes `ptah.sum`). `RenderAtlasCheckpoint` returns the same file name
and contents without touching the filesystem, so previews cannot drift from
what is written, and `AtlasCheckpointArtifact` is that function for a checkpoint
without a tag. `CheckpointWriteOptions.Tag` names an Atlas checkpoint; a word the
migration reader would not take for a tag is refused, and so is a tag for the
reversible pair; the `-- atlas:checkpoint` directive it emits is honored on any
line of the unbroken comment block that starts on the file's first line.
`ResolveAtlasCheckpointVersion` supplies the
timestamp version, bumped past any newer migration already in the directory.

`CheckpointWriteOptions.AuthorizedMigrationsFS` binds publication to the
history that produced the checkpoint body. The writer returns
`generator.ErrMigrationDirectoryChanged` before creating a checkpoint, or
withdraws the checkpoint before publishing the sum, when the rooted
destination does not match the authorized expected state. The sum is computed
from that state rather than from a newly reopened path.

`core/planext.Planner` exposes only checked planning; malformed
references, unresolved additions, and target index-namespace conflicts fail
before SQL is returned.

`migration/planner` links no concrete planner. `GenerateSchemaDiff*` takes a
runtime that selects a planner through `MigrationPlanner`. Each `engine.Target`
supplies its factory; `engine/builtin.New` assembles the bundled factories.
`Runtime.Targets` lists the selected targets. A missing target wraps
`ptaherr.ErrUnsupportedDialect`, and a target without a planner wraps
`ptaherr.ErrUnsupportedFeature`. A nil factory result is an invalid registration.

The process-wide `Register`, `GetPlanner`, `GetPlannerWithOptions`, and
`RegisteredDialects` functions are removed. Embedders pass their selection
explicitly; constructing a bundled runtime cannot affect another runtime.
This changes behavior; pre-v1, so no compatibility is owed.

### Common migration planning contracts

`core/difftypes` holds the schema changes consumed by planning. `core/planext`
holds `Planner`, `Options`, `Factory`, `Resolver`, and the destructive
`ChangeKind` vocabulary. The application selects factories on `engine.Target`.
These packages link no migration implementation or concrete engine. The
architecture gate checks their complete import graphs.

The old `migration/schemadiff/difftypes` package and the contract declarations
under `migration/planner` and `migration/diffpolicy` are removed. Callers import
the neutral contracts directly. Pre-v1, so no compatibility is owed.

Public failures from these packages should use `core/ptaherr` where the caller
can reasonably branch on the error. In particular, annotation failures should
support `errors.As(err, *ptaherr.ParseError)`, and unsupported dialect failures
should support `errors.Is(err, ptaherr.ErrUnsupportedDialect)`. Invalid schema
diffs rejected during planning support
`errors.Is(err, ptaherr.ErrInvalidSchemaDiff)`. Native operations whose durable
outcome is uncertain support `errors.Is(err, ptaherr.ErrOutcomeUnknown)`.
Inspect durable state before choosing recovery; this error never permits replay,
and its absence does not prove that an operation was never executed.

A refusal of a SQL document that states where it stopped supports the same
`errors.As(err, *ptaherr.ParseError)`, and `Line`, `Column` and `Offset` give the
place. Lines and columns count from 1, columns count characters with a tab as
one, and `Offset` is the byte offset in the text as written. An owner's SQL
parser states that place with `ptaherr.At` and `sqlext.Claim.Offset`, and writes
no position in its sentence.

### `ptah.run/docs`

This package holds Ptah's own documentation and the agent skills Ptah ships,
each as an `embed.FS`, and nothing else.
It is public because `go:embed` patterns cannot leave their package's
directory, so the only package that can carry `docs/` is one that lives in it —
the alternative is committing a generated copy of the documentation under
`internal/`, which every documentation edit would have to regenerate and which
merges as an opaque blob.

Its surface is two variables. Embedders may read from `FS`; the paths inside it are the repository's own
layout and move when the documentation is reorganized. In `Skills` the top
directory names are the skill names and stay put; the files inside a skill
change with each release.

## Documentation-Only Packages

These packages are importable and carry no compatibility guarantee at all:

- `ptah.run/examples/annotation_parser/models`
- `ptah.run/examples/migrator`
- `ptah.run/examples/viz/models`

They are sample entities and sample migration directories that documentation
reaches. `migration/migrator/example_test.go` imports
`ptah.run/examples/migrator` for the migration directory its published godoc
examples run against, and an embedder who copies that example has to be able to
import the same fixture. That is the whole reason the category exists: an
example nobody outside this module can run is not documentation.

Nothing here is designed, reviewed or versioned as an API. The contents change
whenever the documentation they serve changes, `check-public-api-released.sh`
does not compare them against a release baseline, `check-exported-docs.sh` does
not require doc comments on them, and the site's stable-packages table does not
list them. Depend on one and a documentation edit is free to break the build.

The category is enumerated rather than pattern-matched. A new package under
`examples/` fails `check-public-api.sh` until it is either listed here or moved
behind an `internal/` boundary, because "it looks like an example" is the kind
of recognition that quietly widens.

## Provisional Surface

There is no provisional public surface. A package this document does not
classify is a `main` package, a directory with no production source, or behind a
Go `internal/` boundary. Promoting another package to public API must be an
explicit design decision that updates this document in the same reviewed change.

## Compatibility Guard

CI runs four public API checks:

- `scripts/check-public-api.sh` fails when a library package is importable from
  outside this module and neither category above lists it. A library package is
  one `go list` reports with production source of its own, so a `main` package
  and a directory holding only `_test.go` files are outside the surface for a
  measured reason rather than by name. It reads both categories; every other
  check below reads the stable one alone.
- `scripts/check-public-api-released.sh` compares each stable package against
  the latest final `v0.x.y` tag with `apidiff -incompatible`. It checks both
  ledgers to catch removed or reclassified packages. CI requires a final
  release tag and at least one package comparison.
- `scripts/check-exported-docs.sh` fails when a package listed here carries an
  exported function, type, constant or variable with no comment. A comment on
  the group counts. Methods are exempt because an
  implementation of a documented interface repeats what the interface already
  says.
- `scripts/check-public-api-docs-sync.sh` fails when the package table in the
  reader-facing documentation differs from this ledger.

Ptah does not commit a generated declaration snapshot. Such a file makes every
additive change update a second copy of the source but does not decide whether
the addition is well designed. Additive changes receive normal code review;
the released-baseline check enforces the compatibility guarantee that clients
actually depend on.

## Intentional API Changes Before v1

Ptah is still pre-v1, so maintainers may intentionally approve breaking changes
to the stable embedder API. Intentional approval must be explicit in the same
reviewed change:

- update this document if packages move between stable and non-public surfaces;
- review the full report from `scripts/check-public-api-released.sh` and put
  the tag, package and SHA-256 digest from `Missing approval` in
  `docs/public_api_approvals.txt`. Update that line if the report for the
  package changes. A different set of breaks needs a new review.
- include the compatibility rationale in the PR description.

Do not weaken the CI checks, broaden exclusions, or silently remove packages
from the stable list to hide an API change.

### Routine AST and DO-block language

`ast.RoutineNode` keeps a parsed function or procedure's complete SQL and
recovered header. `Dialect` names the normalized source dialect. Its
`Grammar.Routines.Body` selects the grammar that reads the header. `Options`
keeps header clauses in source order; `RoutineOption.Read` reports that a
syntax owner consumed a clause into `Facets`. `ast.RoutineBody` carries the
body text, its delimiter, and its language where known. Renderers emit the
node's complete SQL.

`Grammar.Routines.DefaultDoBlockLanguage` states the language of a DO block
that omits `LANGUAGE`. It is valid only with the quoted-body routine grammar.
An explicit `LANGUAGE` clause takes precedence. An empty default means that
the parser assigns no language. PostgreSQL, CockroachDB and YugabyteDB state
`plpgsql`.

`Grammar.Routines.ExternalLanguages` lists the routine languages other than
SQL that the compound-statement routine grammar names in a `LANGUAGE` clause,
each one lower-case word. A registry refuses the field beside another grammar,
an entry that is not one lower-case word, `sql`, and an entry stated twice.
The MySQL-family renderer, planner and reader read it: a routine in a listed
language is rendered with its source as a string literal, and a read refuses a
language the list leaves out. MySQL states `javascript`.

`Grammar.Routines.Trigger` states how CREATE TRIGGER is written.
`descriptor.TriggerTransactSQL` is the T-SQL order, with the table before the
timing. Empty is the order the other engines share. `TriggerConditions`,
`StatementTriggerByDefault`, `TriggerStatementBody` and `TriggerNameSchema`
refine the shared order, so a
registry refuses each beside a trigger grammar. SQL Server states
`transact-sql`.

`Grammar.Routines.StatementTriggerByDefault` makes a trigger without a `FOR`
clause run once per statement in the SQL reader's model. PostgreSQL and
YugabyteDB state it.

`Grammar.Routines.TriggerNameSchema` reports that a trigger's name may carry a
schema, which is also its table's schema. The parser reads a table named
without a schema in that schema and refuses a table in another one. Without
the field, a schema on a trigger's name is refused. MySQL, MariaDB and SQLite
state it.

`Grammar.Indexes.NameSchema` reports that the name in CREATE INDEX may carry a
schema, which is also its table's schema. The parser reads a table named
without a schema in that schema and refuses a table that names one. Without
the field, a schema on an index's name is refused. SQLite states it.


### Enum column flag

`ast.ColumnNode.EnumType` reports that a column's declared type is an enum the
schema declares, an array of one, or, on the PostgreSQL family, a domain over
one. Earlier versions set it for a bare enum alone. The PostgreSQL renderer
reads it to cast a column changing type into such a type through text, `USING
s::text::status` or `USING s::text[]::status[]`, and to drop and set its
default around the TYPE clause. The flag reaches providers in the planning
column. A renderer that refuses enum columns refuses an array of an enum too,
which it could not create either.

### Provider session locks

`DatabaseConnection.SessionLocker` selects a native session's `SessionLocker`.
SQL-backed connections return nil and retain their SQL lock path. Native
connections without `SessionLockProvider`, or with a nil service, refuse.
Acquire before opening a transaction; a transaction-bound connection cannot
acquire through its parent session.

`SessionLocker.TryLock` makes one nonblocking attempt with a fresh handle. Only
`ErrSessionLockBusy` permits another attempt. An uncertain acquisition matches
`ptaherr.ErrOutcomeUnknown` and must not be retried. A successful `SessionLock`
offers `CheckOwnership` and `Release`. Checks establish current ownership; loss matches
`ErrSessionLockLost` and permanently fences further writes. Release is idempotent
and preserves loss or uncertainty while cleaning up the original handle.
Session close releases its remaining resources.

The common migrator uses this service with its existing lock name, timeout,
no-wait, cancellation, and explicit skip policy. It watches ownership and cancels
guarded work after loss. A fresh check before release prevents stale ownership
from becoming a success report. Lock loss does not establish database rollback;
combined migration and release failures retain `ptaherr.ErrOutcomeUnknown`.
A preview takes no provider lock, because the protocol does not establish
acquisition without writes. It can therefore read a schema that another run is
changing.

### Provider migration logs and tags

`DatabaseConnection.MigrationLogStore` selects durable event storage on the
native session, including when the connection has an active execution handle.
`MigrationTagsStore` selects the active handle's tag storage. An execution
handle without tag support refuses instead of writing through its parent.
SQL-backed connections return nil and retain their SQL storage paths.

`MigrationLogRecord` carries stored events. The common migrator retains event
ordering, attempt pairing, actor provenance, and best-effort logging policy.
`MigrationTagRecord` carries a movable label and its numeric version. Version
zero is valid; lookup distinguishes it from absence. Delete reports whether
its atomic mutation removed a label. Neither store retries an uncertain write.

Both stores read through `MigrationMetadataReader` snapshots. Each
`MigrationMetadataPage` has a bounded record count, fixed existence, and an
explicit completion marker. The common reader refuses repeated identities,
inconsistent pages, and empty nonterminal pages. It closes the snapshot after
success, cancellation, or failure, and discards partial results on errors.
Reads do not create storage; preparation validates ownership and layout.

These interfaces and common policies are host contracts. Experimental SDK
revision 20 defines log and tag RPCs. Host adapters bind them to the negotiated
session and transaction. A dispatched tag failure prevents commit while leaving
rollback available. Reader cleanup remains available after execution failure,
transaction finish, or session close. Cleanup errors are retained and partial
read results are discarded. Preparation inside a transaction validates existing
storage and refuses to create it.

### Provider record of repeatable migrations

`DatabaseConnection.RepeatableStore` selects the record of repeatable
migrations a provider keeps. SQL-backed connections return nil and keep the
record in their own table. A provider session that does not negotiate
`sessions.repeatable-record` for its engine refuses with
`ptaherr.ErrUnsupportedFeature`, and the error names the provider, the engine
and the feature. A store an execution handle returns writes only completions,
inside that handle's transaction; every other operation runs on the session.

`RepeatableRow` carries one identity's stored facts and `RepeatableSnapshot`
the whole record, with `Exists` false when the record has no storage yet.
Reading creates nothing; `Prepare` creates the storage or validates it.
`RepeatableClaim`, `RepeatableCompletion` and `RepeatableFailure` are the
writes the common migrator makes; each changes one row or nothing. A write that
meets another row than the one it expected returns `*RepeatableConflictError`,
which names the run that holds the row, and changed nothing. `Remove` reports
whether it deleted a row. No store retries an uncertain write: the migrator
settles it by reading the row back. `MaxBodyBytes` is the longest content a
completion carries, and the migrator refuses a longer file before anything
runs, with `migration/migrator.RepeatableBodyTooLongError`.

### Provider-owned storage reservations

`catalog.Database.ReservedNames` records positively identified operational
storage outside desired schema management. Each `catalog.ReservedName` binds
an engine, provider ID, purpose, and structured identity. A provider declares one
record for each conflicting object kind. The source and normalized components
survive observation filtering.

Schema comparison refuses desired collisions, foreign keys and discovered
feature references into reserved storage, and removal of a containing schema.
Incomplete feature reference discovery refuses comparison when reservations
exist. Operational storage is not added to the desired schema. These checks do
not intercept direct SQL execution. Experimental SDK revision 21 transports
these observations.

### Provider execution units

`dbschema.UnitExecutor` accepts ordered `renderer.Fragment` batches on a
selected session or transaction. `ValidateUnits` checks the complete batch
without writes or transaction creation. `ExecuteUnits` repeats validation
before dispatch; a local refusal sends no prefix. Native values must retain
the selected provider's captured model binding.
Dry runs validate but do not dispatch. Execution and assessment boundaries refuse
annotation fragments; callers retain positioned notes separately from units.

`renderer.Fragment.Inputs` records sorted `renderer.InputReference` values
beside the exact operation they describe. `Source` is `InputEnvironment` and
`Name` is a portable environment variable identifier. `Clone` copies the
references, and `ValidateInputReferences` rejects unknown sources, invalid
names, duplicates, and unsorted lists. A fragment with input references must
be an exact execution unit.

A provider that negotiates `units.sensitive-inputs` describes each unit's
references during rendering without reading values. Saved schema plans and
review output preserve those names; the plan digest covers them. Preflight
checks that discovery still matches. Immediately before dispatch, the host
describes the exact batch again, requires the approved set, and resolves its
values from the host environment. An absent variable refuses the batch; a
present empty value remains empty. Values enter only the execution RPC and
are cleared from its binding buffers when it returns. They never enter a
plan, unit, or provider process environment.

`dbschema.UnitInputPreparer.PrepareUnitInputs` discovers the references for
exact SQL or native bodies before approval. Returned bodies and ordering are
unchanged. Versioned migrations use this service before their plan observer,
guard, and preflight hook. `migrator.MigrationPlan.Inputs` records each
statement's digest, revision identity, and references. Execution retains that
approved set across the SQL writer interface and checks it again before
dispatch. `migrator.RunResult.Inputs` preserves the same value-free evidence.
An undeclared SQL body acquires no input approvals during execution.

Input-bearing operator statements can run through the approved execution-unit
path when the caller requests only their effect. Result-bearing, read-only,
and parameterized operator statements refuse sensitive inputs.

Callers own target verification, approval, lock acquisition, and transaction
policy. The interface does not infer approval or transaction requirements from
payloads. SQL-only executors must refuse a native batch before executing any
SQL prefix. SQL-only executors also refuse units with approved input
references. A transaction that dispatched a failed execution cannot commit;
rollback remains available.

`dbschema.UnitExecutionError` records `Applied` and `Total` for a dispatched
batch, and `Reason`, the provider's own reason for the outcome when it gave
one. The prefix is acknowledged inside the selected transaction and does not
prove commit. `Unwrap` retains cancellation and `ptaherr.ErrOutcomeUnknown`.
Unconfirmed operations may have taken effect. Neither this error nor a
confirmed prefix authorizes replay.

### Captured operation assessments

`migration/safety.AssessUnits` classifies an ordered batch of
`renderer.Fragment` values without rendering it again. SQL units use the
selected owner's SQL assessment; native units use their captured lifecycle and
access effects. The caller supplies aligned planned-node verdicts, which can
only raise severity. Invalid batches, missing provenance, and cancellation
return no assessments.

`StatementAssessment.NativeKind` identifies a native unit, whose `Statement`
field is empty. `Subject`, `Severity`, `Reason`, `Access`, and `AccessReason`
retain the captured assessment. An unassessed native effect is destructive;
an absent access assessment never becomes an unchanged-access claim.
