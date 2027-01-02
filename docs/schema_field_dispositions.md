# What every desired-schema field is for

A fact an author declares can disappear on the way to SQL, and the render still
exits 0. Five repairs for that shape landed in one week across four package
areas: `internal/deporder`, the ClickHouse renderer,
`internal/convert/dbschematogo`, and the model-to-AST lowering now in
`internal/modelast`. Each path walked the model field by field and omitted a
field it had not been taught about.

This document is the answer to "which fields could that happen to next". Every
field reachable from `core/schemamodel.Database` carries one disposition, and
the ones that reach SQL are measured rather than asserted: the census removes a
field from a fixture, renders the schema again on every release line
[`internal/capabilityprobe`](../internal/capabilityprobe) declares, and reports
where the output moved. A field whose removal changes nothing anywhere is a
field nothing reads.

The register is generated from [`internal/schemacensus`](../internal/schemacensus).
`scripts/check-docsync.sh` fails when this page and that package disagree, and
`--write` regenerates it.

## What it does not prove

It proves a field is **read**, not that what it produces is right. An ablation
that moves the output shows the renderer consulted the field; whether the SQL
that came out is correct is what the per-dialect tests answer.

The ablation measures the render path. The comparison path is the round trip's,
below. A field read only by the planner is classified as such and carries its
reason, and nothing here watches the planner run.

## The round trip

A comparison reads one side through a conversion. `ptah schema diff --from
a.hcl --to a.hcl` converts the `--from` document to the catalog shape a
database read produces (`internal/convert/goschematodb`), and every command
that turns a database back into a declaration takes the other conversion
(`internal/convert/dbschematogo`). A field either conversion drops makes a
schema differ from itself, and the plan is a migration nobody asked for.

The round trip asks this of every census fixture on every dialect whose render
accepts it, in both directions:

- **Preservation.** The fixture compared with its own conversion plans nothing:
  Diff(S, ToCatalog(S)) and Diff(FromCatalog(ToCatalog(S)), ToCatalog(S)) are
  empty.
- **Discrimination.** An empty plan proves nothing about a field both the
  conversion and the comparison drop. So each field disposed `ddl` or
  `comparison` is changed on the converted side alone (removed, perturbed, or
  set to a valid alternate), and the plan must change. A `ddl` field is required
  on each dialect whose rendered statements read it, so a dialect-specific drop
  is caught.

Each dialect runs on the declared release line with the most capabilities,
with every YDB feature flag on, through the comparison a connected command
runs. Owner models take part through their registered conversion services, so
a facet or an object an owner adds is covered the day it is.

The catalog shapes the reverse direction starts from are the ones the forward
conversion produces. A field only a database read fills is outside it.

The gate holds four registers, all generated below: the losses, the gaps, the
exemptions, and the compared fields no fixture lets the round trip ask about.
Each is exact in both directions. A new loss or gap fails the build, and so
does a repaired one until its entry is removed in the same change.

## The gate

Three properties fail the build in `internal/schemacensus`:

- a field the model has and the register does not — so adding a field to
  `schemamodel` is a decision rather than an omission;
- a field exempted from rendering with no reason written down;
- a field declared to reach SQL that no ablation can be seen through, unless it
  carries a gap naming the issue that tracks the repair.

The last one runs in both directions. A gap the census **can** now see also
fails, so repairing one of the fields below fails the build until its entry is
reclassified in the same change.

<!-- BEGIN GENERATED FIELD DISPOSITIONS -->
743 fields are reachable from the desired schema, and each one carries
exactly one disposition.

| Disposition | Fields | What it means |
| --- | --- | --- |
| `ddl` | 602 | reaches rendered SQL on at least one target |
| `comparison` | 46 | read when two schemas are compared, and written into no statement |
| `planning` | 15 | read while a change set is assembled or ordered |
| `derived` | 25 | computed from other fields rather than authored |
| `source` | 29 | identifies the source text the declaration was read from |
| `export` | 13 | what a generated document carries, or reports that it cannot |
| `data` | 13 | reference or seed rows, which are not DDL |

### Fields that should render and do not

None.

### Round trips that plan a change

2 recorded losses. Each is a fixture that, compared with its own conversion, plans a
migration nobody asked for.

| Fixtures | Dialects | Directions | Why |
| --- | --- | --- | --- |
| `grant-routine` | `postgres` | from-catalog | dbschematogo drops the EXECUTE that PUBLIC holds on a procedure, so the converted-back declaration revokes it |
| `constraint-check-not-valid` | `clickhouse`, `mariadb`, `mysql`, `oracle`, `sqlite`, `sqlserver` | from-catalog | a declaration states NOT VALID only where the target writes it, so the converted-back declaration describes the constraint validated and the plan validates it; an engine with no validation statement refuses the plan, and no reader of one reports a NOT VALID constraint |

### Compared fields a change of which plans nothing

3 known gaps, each recorded against the issue that tracks the repair. A change
of the field on the dialects named is reported as in sync.

| Field | Dialects | Directions | Issue | Why |
| --- | --- | --- | --- | --- |
| `schemamodel.Constraint.UsingMethod` | `mysql` | both | https://github.com/stokaro/ptah/issues/2834 | MySQL keeps USING HASH on a MEMORY table and builds BTREE on any other, and the comparison does not know the table's engine, so it takes whatever the server reports |
| `schemamodel.Table.Engine` | `mariadb`, `mysql` | both | https://github.com/stokaro/ptah/issues/8002 | the engine a YAML or Go declaration gives its table for every target reaches CREATE TABLE and no comparison, so another one is reported as synced; an engine stated for the target, or in a SQL file, is compared, and the run warns that it cannot plan the change |
| `schemamodel.Table.PrimaryKeyMethod` | `mysql` | both | https://github.com/stokaro/ptah/issues/2834 | MySQL keeps USING HASH on a MEMORY table and builds BTREE on any other, and the comparison does not know the table's engine, so it takes whatever the server reports |

### Compared fields that do not reach a plan by design

135 exemptions, each with the reason it is right.

| Field | Dialects | Directions | Why |
| --- | --- | --- | --- |
| `mssqlproperty.Property.Column` | `sqlserver` | both | an object is known by its reference, which carries its name, its schema and what it stands on, and the value repeats them: a source that writes another one declares another object, which the plan creates (TestRoundTrip_AnotherIdentityIsAnotherObject) |
| `mssqlproperty.Property.Name` | `sqlserver` | both | an object is known by its reference, which carries its name, its schema and what it stands on, and the value repeats them: a source that writes another one declares another object, which the plan creates (TestRoundTrip_AnotherIdentityIsAnotherObject) |
| `mssqlproperty.Property.Schema` | `sqlserver` | both | an object is known by its reference, which carries its name, its schema and what it stands on, and the value repeats them: a source that writes another one declares another object, which the plan creates (TestRoundTrip_AnotherIdentityIsAnotherObject) |
| `mssqlproperty.Property.Table` | `sqlserver` | both | an object is known by its reference, which carries its name, its schema and what it stands on, and the value repeats them: a source that writes another one declares another object, which the plan creates (TestRoundTrip_AnotherIdentityIsAnotherObject) |
| `mssqlstorage.DesiredFilegroup.Name` | `sqlserver` | both | an object is known by its reference, which carries its name, its schema and what it stands on, and the value repeats them: a source that writes another one declares another object, which the plan creates (TestRoundTrip_AnotherIdentityIsAnotherObject) |
| `mssqlstorage.DesiredFunction.Name` | `sqlserver` | both | an object is known by its reference, which carries its name, its schema and what it stands on, and the value repeats them: a source that writes another one declares another object, which the plan creates (TestRoundTrip_AnotherIdentityIsAnotherObject) |
| `mssqlstorage.DesiredScheme.Name` | `sqlserver` | both | an object is known by its reference, which carries its name, its schema and what it stands on, and the value repeats them: a source that writes another one declares another object, which the plan creates (TestRoundTrip_AnotherIdentityIsAnotherObject) |
| `synonym.Synonym.Name` | `oracle`, `sqlserver` | both | an object is known by its reference, which carries its name, its schema and what it stands on, and the value repeats them: a source that writes another one declares another object, which the plan creates (TestRoundTrip_AnotherIdentityIsAnotherObject) |
| `synonym.Synonym.Schema` | `oracle`, `sqlserver` | both | an object is known by its reference, which carries its name, its schema and what it stands on, and the value repeats them: a source that writes another one declares another object, which the plan creates (TestRoundTrip_AnotherIdentityIsAnotherObject) |
| `mysqlschema.DesiredIndexBlockSize.KeyBlockSize` | `mysql` | both | MySQL takes KEY_BLOCK_SIZE on any table and keeps it on one with ROW_FORMAT=COMPRESSED alone, so a change elsewhere would be planned on every run and never applied (mysqlcompare.TestIndexBlockSizeService_CompareFacets) |
| `schemamodel.Constraint.Facets` | `mysql` | both | MySQL takes KEY_BLOCK_SIZE on any table and keeps it on one with ROW_FORMAT=COMPRESSED alone, so a change elsewhere would be planned on every run and never applied (mysqlcompare.TestIndexBlockSizeService_CompareFacets) |
| `schemamodel.Table.PrimaryKeyFacets` | `mysql` | both | MySQL takes KEY_BLOCK_SIZE on any table and keeps it on one with ROW_FORMAT=COMPRESSED alone, so a change elsewhere would be planned on every run and never applied (mysqlcompare.TestIndexBlockSizeService_CompareFacets) |
| `mysqlschema.DesiredTable.AutoIncrement` | `mariadb`, `mysql` | both | it is the first value a new table's counter gives, and every row moves the counter, so the value a live table holds says nothing about the one declared |
| `mysqlschema.DesiredTable.Engine` | `mariadb`, `mysql` | both | the plan has no statement that moves an existing table to another storage engine, so the comparison reports the table undecided, naming the engine, rather than in sync |
| `schemamodel.Table.Overrides` | `mysql` | both | the plan has no statement that moves an existing table to another storage engine, so the comparison reports the table undecided, naming the engine, rather than in sync |
| `schemamodel.Database.Schemas` | `clickhouse`, `mariadb`, `mysql` | both | a schema of this engine is a database, and only a whole-server comparison compares databases (stokaro/ptah#3789); this comparison reads one database |
| `schemamodel.Schema.Name` | `clickhouse`, `mariadb`, `mysql` | both | a schema of this engine is a database, and only a whole-server comparison compares databases (stokaro/ptah#3789); this comparison reads one database |
| `schemamodel.Field.GeneratedExpression` | `oracle` | both | Oracle stores its own spelling of a generated column's expression, so without a server to ask, the comparison names the column and warns that its expression was not compared |
| `schemamodel.Field.TypeIsDeclaredText` | `clickhouse`, `sqlite` | both | it says whether a writer takes the type's name as it stands, and the comparison reads the type the name stands for |
| `schemamodel.Field.TypeRawSQL` | `clickhouse` | both | it says whether a writer takes the type's name as it stands, and the comparison reads the type the name stands for |
| `schemamodel.Function.Dialects` | `clickhouse`, `sqlite` | both | a declaration scoped to other targets does not describe this one, so an object of its identity is compared in neither direction, and its drop is not planned (schemadiff.TestCompare_AScopedObjectAlreadyInTheDatabaseIsNotPlannedForRemoval) |
| `schemamodel.Function.Dialects` | `cockroachdb`, `mariadb`, `mysql`, `oracle`, `postgres`, `sqlserver`, `yugabytedb` | to-catalog | a declaration scoped to other targets does not describe this one, so an object of its identity is compared in neither direction, and its drop is not planned (schemadiff.TestCompare_AScopedObjectAlreadyInTheDatabaseIsNotPlannedForRemoval) |
| `schemamodel.Grant.Dialects` | `cockroachdb`, `yugabytedb` | to-catalog | a declaration scoped to other targets does not describe this one, so an object of its identity is compared in neither direction, and its drop is not planned (schemadiff.TestCompare_AScopedObjectAlreadyInTheDatabaseIsNotPlannedForRemoval) |
| `schemamodel.MaterializedView.Dialects` | `clickhouse`, `mariadb`, `mysql`, `oracle`, `sqlite`, `sqlserver` | to-catalog | a declaration scoped to other targets does not describe this one, so an object of its identity is compared in neither direction, and its drop is not planned (schemadiff.TestCompare_AScopedObjectAlreadyInTheDatabaseIsNotPlannedForRemoval) |
| `schemamodel.Sequence.Dialects` | `cockroachdb`, `mariadb`, `oracle`, `sqlserver`, `yugabytedb` | to-catalog | a declaration scoped to other targets does not describe this one, so an object of its identity is compared in neither direction, and its drop is not planned (schemadiff.TestCompare_AScopedObjectAlreadyInTheDatabaseIsNotPlannedForRemoval) |
| `schemamodel.Trigger.Dialects` | `clickhouse` | both | a declaration scoped to other targets does not describe this one, so an object of its identity is compared in neither direction, and its drop is not planned (schemadiff.TestCompare_AScopedObjectAlreadyInTheDatabaseIsNotPlannedForRemoval) |
| `schemamodel.Trigger.Dialects` | `cockroachdb`, `mariadb`, `mysql`, `oracle`, `postgres`, `sqlite`, `sqlserver`, `yugabytedb` | to-catalog | a declaration scoped to other targets does not describe this one, so an object of its identity is compared in neither direction, and its drop is not planned (schemadiff.TestCompare_AScopedObjectAlreadyInTheDatabaseIsNotPlannedForRemoval) |
| `schemamodel.View.Dialects` | `clickhouse`, `mariadb`, `mysql`, `oracle`, `sqlite` | to-catalog | a declaration scoped to other targets does not describe this one, so an object of its identity is compared in neither direction, and its drop is not planned (schemadiff.TestCompare_AScopedObjectAlreadyInTheDatabaseIsNotPlannedForRemoval) |
| `schemamodel.Trigger.FunctionReference` | `postgres` | both | it says where and under which name a read found the function Ptah generates for a trigger, not what the function should be: the comparison plans no move or rename, and a replacement or removal reads it from the database side |
| `schemamodel.PrimaryKeyPart.Desc` | `mariadb`, `mysql`, `sqlserver` | both | no plan replaces a primary key for a prefix length or a direction, so the comparison refuses the change, naming the key the database holds |
| `schemamodel.PrimaryKeyPart.Prefix` | `mariadb`, `mysql` | both | no plan replaces a primary key for a prefix length or a direction, so the comparison refuses the change, naming the key the database holds |
| `schemamodel.Table.PrimaryKeyParts` | `mariadb`, `mysql`, `sqlserver` | both | no plan replaces a primary key for a prefix length or a direction, so the comparison refuses the change, naming the key the database holds |
| `schemamodel.PrimaryKeyPart.Name` | `clickhouse` | to-catalog | a source that names a key's columns in parts names them in PrimaryKey too, and the comparison reads them there |
| `schemamodel.PrimaryKeyPart.Name` | `cockroachdb`, `mariadb`, `mysql`, `oracle`, `postgres`, `sqlite`, `sqlserver`, `yugabytedb` | both | a source that names a key's columns in parts names them in PrimaryKey too, and the comparison reads them there |
| `schemamodel.Table.PrimaryKeyName` | `sqlite` | both | SQLite keeps the name in the text of the table alone: no pragma reports it, no error names it and no statement addresses the key by it, so a rename would rebuild the table for nothing |
| `tsschema.DesiredContinuousAggregate.Body` | `cockroachdb`, `postgres`, `yugabytedb` | both | an offline comparison leaves an aggregate's query uncompared where both sides have one, and compares it once a server has normalized the declared one |
| `schemamodel.Role.BypassRLSStated` | `postgres` | both | an omitted option and NOBYPASSRLS give a new role the same access. TestRoleBypassOptionPresence compares both with an existing role that has BYPASSRLS |
| `schemaext.FullTextCatalog.Default` | `sqlserver` | both | changing the default full-text catalog requires an explicit migration |
| `schemaext.SystemPeriod.End` | `sqlserver` | both | SQL Server requires an explicit migration to change a system period, its history or its retention |
| `schemaext.SystemPeriod.HiddenEnd` | `sqlserver` | both | SQL Server requires an explicit migration to change a system period, its history or its retention |
| `schemaext.SystemPeriod.HiddenStart` | `sqlserver` | both | SQL Server requires an explicit migration to change a system period, its history or its retention |
| `schemaext.SystemPeriod.HistorySchema` | `sqlserver` | both | SQL Server requires an explicit migration to change a system period, its history or its retention |
| `schemaext.SystemPeriod.HistoryTable` | `sqlserver` | both | SQL Server requires an explicit migration to change a system period, its history or its retention |
| `schemaext.SystemPeriod.Retention` | `sqlserver` | both | SQL Server requires an explicit migration to change a system period, its history or its retention |
| `schemaext.SystemPeriod.Start` | `sqlserver` | both | SQL Server requires an explicit migration to change a system period, its history or its retention |
| `schemaext.SystemPeriod.Unit` | `sqlserver` | both | SQL Server requires an explicit migration to change a system period, its history or its retention |
| `schemaext.SystemPeriod.Versioned` | `sqlserver` | both | SQL Server requires an explicit migration to change a system period, its history or its retention |
| `schemaext.TableMode.Graph` | `sqlserver` | both | switching a table between ordinary, node and edge storage requires a rebuild |
| `schemaext.TableMode.MemoryOptimized` | `sqlserver` | both | switching between memory-optimized and disk storage requires a rebuild |
| `schemaext.TableMode.Period` | `sqlserver` | both | SQL Server requires an explicit migration to change a system period, its history or its retention |
| `schemamodel.Table.Mode` | `sqlserver` | both | changing the storage mode or system period requires a rebuild or an explicit migration |
| `pgobjects.Definition.Class` | `postgres` | both | the object class determines its required fields, so changing only the class leaves an invalid declaration |
| `schemamodel.Table.AssumptionsStated` | any | both | only an empty declaration distinguishes omission from removal, and the catalog records ASSUME constraints without the declaration's intent |
| `schemamodel.Table.ProjectionsStated` | any | both | only an empty declaration distinguishes omission from removal, and the catalog records projections without the declaration's intent |
| `schemamodel.Grant.GrantOptionRevoked` | `cockroachdb`, `mariadb`, `mysql`, `postgres`, `sqlserver`, `yugabytedb` | both | a declared REVOKE GRANT OPTION FOR says the schema takes an option, and no catalog records who took one: a privilege held without the option converts the same with the flag and without it, so the comparison it changes is with a database that holds the option, which compare.TestGrants_TakesAGrantOptionTheSchemaRevokes measures |
| `pgtable.PartitionMember.Bound` | `postgres`, `yugabytedb` | both | a changed bound is compared once a connected server normalizes it; without one the owner leaves the change undecided |
| `chschema.DesiredWorkloadEntity.WorkloadEntity` | `clickhouse` | both | an entity is a resource or a workload, so the owner refuses one that is neither |
| `chschema.WorkloadEntity.Resource` | `clickhouse` | both | an entity is a resource or a workload, so the owner refuses a resource whose body is removed |
| `chschema.ResourceClause.Access` | `clickhouse` | both | the owner refuses an access other than READ or WRITE, so a perturbed spelling is refused rather than planned |
| `chschema.WorkloadSetting.Value` | `clickhouse` | both | the owner checks a setting value against the setting's grammar, so a perturbed value is refused rather than planned |
| `mysqlschema.DesiredPartition.Method` | `mariadb`, `mysql` | both | the owner refuses a method other than RANGE, LIST, HASH or KEY, so a perturbed spelling is refused rather than planned |
| `pgtable.DesiredPartition.Type` | `clickhouse`, `oracle`, `sqlite`, `sqlserver` | both | the target reports PostgreSQL partition declarations as omitted and does not manage their keys |
| `pgtable.DesiredPartition.Type` | `postgres`, `yugabytedb` | both | partition keys cannot change in place; the owner refuses a changed key or requests connected normalization |
| `pgtable.DesiredPartition.Parts` | `clickhouse`, `oracle`, `sqlite`, `sqlserver` | both | the target reports PostgreSQL partition declarations as omitted and does not manage their keys |
| `pgtable.DesiredPartition.Parts` | `postgres`, `yugabytedb` | both | partition keys cannot change in place; the owner refuses a changed key or requests connected normalization |
| `pgtable.PartitionPart.Name` | `clickhouse`, `oracle`, `sqlite`, `sqlserver` | both | the target reports PostgreSQL partition declarations as omitted and does not manage their keys |
| `pgtable.PartitionPart.Name` | `postgres`, `yugabytedb` | both | partition keys cannot change in place; the owner refuses a changed key or requests connected normalization |
| `pgtable.PartitionPart.Expr` | `clickhouse`, `oracle`, `sqlite`, `sqlserver` | both | the target reports PostgreSQL partition declarations as omitted and does not manage their keys |
| `pgtable.PartitionPart.Expr` | `postgres`, `yugabytedb` | both | partition keys cannot change in place; the owner refuses a changed key or requests connected normalization |
| `pgtable.PartitionPart.Collation` | `postgres`, `yugabytedb` | both | partition keys cannot change in place; the owner refuses a changed key or requests connected normalization |
| `pgtable.PartitionPart.OperatorClass` | `postgres`, `yugabytedb` | both | partition keys cannot change in place; the owner refuses a changed key or requests connected normalization |
| `chschema.GranularitySetting.State` | `clickhouse` | both | a granularity's state changes only with its value: an explicit one carries a value and no other state may, so no single change of the state is valid. The value beside it is reached |
| `chschema.RoleSelection.All` | `clickhouse` | both | TO ALL changes only with its exceptions: exceptions stand only beside TO ALL, and the fixture that sets it names one. The selection's names and exceptions are reached |
| `chschema.Setting.State` | `clickhouse` | both | a setting's state changes only with its value: an explicit one carries a value and no other state may, so no single change of the state is valid. The value beside it is reached |
| `chschema.DesiredViewStorage.PlainColumns` | `clickhouse` | both | the comparison reports both column lists and asks the operator to re-create the view because ClickHouse cannot change its column types in place |
| `chschema.DesiredViewStorage.ViewTarget` | `clickhouse` | both | a target names a table, and a view without TO carries no value of the kind: a cleared target is refused where it is rendered, which is the comparison reading it |
| `chschema.ViewTarget.Schema` | `clickhouse` | both | ClickHouse changes no materialized view's target in place (26.11 answers ALTER TABLE mv MODIFY TO dst with a syntax error), and the comparison reports a changed target undecided, naming both tables, rather than replacing the view to move its rows |
| `chschema.ViewTarget.Table` | `clickhouse` | both | ClickHouse changes no materialized view's target in place (26.11 answers ALTER TABLE mv MODIFY TO dst with a syntax error), and the comparison reports a changed target undecided, naming both tables, rather than replacing the view to move its rows |
| `chschema.DesiredViewStorage.Inner` | `clickhouse` | both | ClickHouse changes no materialized view's storage in place, and the comparison reports a changed clause undecided, naming the clause and both statements, rather than replacing the view and dropping its rows |
| `chschema.InnerStorage.Columns` | `clickhouse` | both | ClickHouse changes no materialized view's storage in place, and the comparison reports a changed clause undecided, naming the clause and both statements, rather than replacing the view and dropping its rows |
| `chschema.InnerStorage.Engine` | `clickhouse` | both | ClickHouse changes no materialized view's storage in place, and the comparison reports a changed clause undecided, naming the clause and both statements, rather than replacing the view and dropping its rows |
| `chschema.InnerStorage.OrderBy` | `clickhouse` | both | ClickHouse changes no materialized view's storage in place, and the comparison reports a changed clause undecided, naming the clause and both statements, rather than replacing the view and dropping its rows |
| `chschema.InnerStorage.PartitionBy` | `clickhouse` | both | ClickHouse changes no materialized view's storage in place, and the comparison reports a changed clause undecided, naming the clause and both statements, rather than replacing the view and dropping its rows |
| `chschema.InnerStorage.PrimaryKey` | `clickhouse` | both | ClickHouse changes no materialized view's storage in place, and the comparison reports a changed clause undecided, naming the clause and both statements, rather than replacing the view and dropping its rows |
| `chschema.InnerStorage.SampleBy` | `clickhouse` | both | ClickHouse changes no materialized view's storage in place, and the comparison reports a changed clause undecided, naming the clause and both statements, rather than replacing the view and dropping its rows |
| `chschema.InnerStorage.Settings` | `clickhouse` | both | ClickHouse changes no materialized view's storage in place, and the comparison reports a changed clause undecided, naming the clause and both statements, rather than replacing the view and dropping its rows |
| `chschema.InnerStorage.TTL` | `clickhouse` | both | ClickHouse changes no materialized view's storage in place, and the comparison reports a changed clause undecided, naming the clause and both statements, rather than replacing the view and dropping its rows |
| `pgrole.Setting.Reset` | `postgres` | both | a role setting's reset changes only with its value: a reset carries no value and a setting without one is refused, so no single change of the flag is valid. The value beside it is reached |
| `coverage.Object.Kind` | any | both | records what a description does not describe, which turns an absence on one side into no conclusion. A schema compared with its own conversion holds the same objects on both sides, so no change of it can plan something; migration/schemadiff's coverage tests compare it with a read that disagrees |
| `coverage.Object.Name` | any | both | records what a description does not describe, which turns an absence on one side into no conclusion. A schema compared with its own conversion holds the same objects on both sides, so no change of it can plan something; migration/schemadiff's coverage tests compare it with a read that disagrees |
| `coverage.Object.Provenance` | any | both | records what a description does not describe, which turns an absence on one side into no conclusion. A schema compared with its own conversion holds the same objects on both sides, so no change of it can plan something; migration/schemadiff's coverage tests compare it with a read that disagrees |
| `coverage.Object.Reason` | any | both | records what a description does not describe, which turns an absence on one side into no conclusion. A schema compared with its own conversion holds the same objects on both sides, so no change of it can plan something; migration/schemadiff's coverage tests compare it with a read that disagrees |
| `coverage.Set.Objects` | any | both | records what a description does not describe, which turns an absence on one side into no conclusion. A schema compared with its own conversion holds the same objects on both sides, so no change of it can plan something; migration/schemadiff's coverage tests compare it with a read that disagrees |
| `mssqlschema.Predicate.Type` | `sqlserver` | both | the fixture's other predicate is a BLOCK for every operation, and a second BLOCK beside it is refused, so no single change of the type is valid there. The predicate's other fields are reached |
| `mssqlschema.DesiredSecurityPolicy.ResolveSchema` | `sqlserver` | both | it says a statement reads the schema of a table, and of a policy, the declaration wrote without one when it runs; a catalog records where the objects are, not how a declaration spelled their names, so the declaration converted back from a read names the schema and a change of the flag plans nothing |
| `mssqlschema.DesiredSecurityPolicy.ResolveTableSchema` | `sqlserver` | both | it says a statement reads the schema of a table, and of a policy, the declaration wrote without one when it runs; a catalog records where the objects are, not how a declaration spelled their names, so the declaration converted back from a read names the schema and a change of the flag plans nothing |
| `pgextension.DesiredExtension.IfNotExists` | `postgres`, `yugabytedb` | both | IF NOT EXISTS says how a statement behaves when the object exists; no catalog records it |
| `schemamodel.Constraint.NotValid` | `cockroachdb`, `postgres`, `yugabytedb` | both | NOT VALID permits an unvalidated constraint and does not demand one: a validated one satisfies it, and no statement unvalidates a constraint. Without it, an unvalidated constraint plans VALIDATE CONSTRAINT |
| `schemamodel.Constraint.ServerNamed` | `sqlserver` | both | it says the server chose the CHECK's name, so a render writes the CHECK unnamed; an unnamed CHECK pairs with one the server named by its condition, whichever name either side carries |
| `schemamodel.Table.PrimaryKeyServerNamed` | `sqlserver` | both | it says the server chose the primary key's name, so a render writes the key unnamed; a key the declaration leaves unnamed takes the live key's name, whichever name either side carries |
| `schemamodel.Sequence.CachePerSession` | `cockroachdb` | both | no declaration names a sequence cache's scope, so the comparison keeps the scope the database holds and plans nothing for the scope alone: a declared cache=10 over a CockroachDB sequence created with PER SESSION CACHE 10 is in sync |
| `pgpolicy.RoleSelector.Keyword` | `cockroachdb`, `postgres`, `yugabytedb` | both | a role keyword such as CURRENT_USER has no observation until a server resolves it, and the conversion refuses it; a connected comparison reads the server's resolution from pgpolicy.NormalizedPolicy.Roles |
| `pgaggregate.Definition.Arguments` | `postgres`, `yugabytedb` | both | the types of the list are the aggregate's identity, which a change of the value alone leaves as it is, and a name one side leaves out is not compared; postgres_test.TestPlan_Aggregates plans a changed argument name |
| `pgtype.DomainCheck.Expression` | `postgres`, `yugabytedb` | both | an offline comparison leaves the text of a domain's CHECK and DEFAULT uncompared where the other side has one, and compares it only once a server has normalized it |
| `pgtype.DesiredRange.Cleared` | any | both | a cleared range attribute converts to the empty attribute an absent one converts to, so it differs only from a current range that holds the attribute; pgtypeprovider.TestCompareTypes_FindsChanges measures that |
| `oratype.DesiredDomain.Check` | `oracle` | both | Oracle stores its own spelling of a domain's CHECK and DEFAULT and no probe asks the server how it spells a declaration's, so a comparison leaves both create-only |
| `oratype.DesiredDomain.Default` | `oracle` | both | Oracle stores its own spelling of a domain's CHECK and DEFAULT and no probe asks the server how it spells a declaration's, so a comparison leaves both create-only |
| `oratype.DesiredDomain.DefaultExpr` | `oracle` | both | Oracle stores its own spelling of a domain's CHECK and DEFAULT and no probe asks the server how it spells a declaration's, so a comparison leaves both create-only |
| `schemamodel.Database.FeatureCoverage` | any | both | it is what a feature comparison may conclude from: without it the comparison refuses the objects as not inspected, which is the comparison reading it |
| `schemamodel.Database.NotDescribed` | any | both | records what a description does not describe, which turns an absence on one side into no conclusion. A schema compared with its own conversion holds the same objects on both sides, so no change of it can plan something; migration/schemadiff's coverage tests compare it with a read that disagrees |
| `schemamodel.Field.Primary` | `clickhouse` | both | every fixture's only key column is its primary one, and a ClickHouse MergeTree table without a sorting key is refused |
| `schemamodel.MaterializedView.Owner` | `cockroachdb`, `postgres`, `yugabytedb` | from-catalog | the owner a read reports is an observation, never a declaration, so the converted-back declaration leaves the owner unmanaged and a change of it plans nothing |
| `schemamodel.View.Owner` | `cockroachdb`, `postgres`, `yugabytedb` | from-catalog | the owner a read reports is an observation, never a declaration, so the converted-back declaration leaves the owner unmanaged and a change of it plans nothing |
| `pgpublication.DesiredPublication.Owner` | `postgres` | from-catalog | the owner a read reports is an observation, never a declaration, so the converted-back declaration leaves the owner unmanaged and a change of it plans nothing |
| `schemamodel.Index.Operator` | `cockroachdb` | both | CockroachDB reports no operator class: on v26.3.2 pg_index.indclass is 0 for every key and pg_opclass is empty, also for an index built with gin_trgm_ops |
| `schemamodel.Index.StorageParams` | `cockroachdb` | both | CockroachDB accepts WITH (fillfactor = 70) on CREATE INDEX and stores nothing: pg_class.reloptions stays empty on v26.3.2 |
| `schemamodel.IndexPart.Collation` | `cockroachdb` | both | no source declares one for CockroachDB: its descriptor states neither KeyClauses nor KeySharding, so a COLLATE stays in the text of an expression, and HASH and ASC on a key are not read |
| `schemamodel.IndexPart.Sharding` | `cockroachdb` | both | no source declares one for CockroachDB: its descriptor states neither KeyClauses nor KeySharding, so a COLLATE stays in the text of an expression, and HASH and ASC on a key are not read |
| `schemamodel.IndexPart.NullsOrder` | `cockroachdb` | both | CockroachDB has no NULLS FIRST or NULLS LAST in an index key (v26.3.2 answers `unimplemented: this syntax`) and orders NULLs by the key's direction, which the comparison reads |
| `schemamodel.IndexPart.Operator` | `cockroachdb` | both | CockroachDB reports no operator class: on v26.3.2 pg_index.indclass is 0 for every key and pg_opclass is empty, also for an index built with gin_trgm_ops |
| `schemamodel.Index.StorageParams` | `yugabytedb` | both | YugabyteDB 2026.1.2 refuses every index storage parameter Ptah writes: fillfactor and deduplicate_items are unrecognized, ybgin does not support fastupdate, and BRIN, which pages_per_range belongs to, is not supported |
| `schemamodel.RLSEnabledTable.Forced` | any | both | a shared row-level security declaration reaches no catalog: each target converts it to its owner's model or skips it, so only the dialect-free comparison of two declarations reads it |
| `schemamodel.RLSPolicy.Comment` | any | both | a shared row-level security declaration reaches no catalog: each target converts it to its owner's model or skips it, so only the dialect-free comparison of two declarations reads it |
| `schemamodel.Role.Dialects` | `clickhouse`, `cockroachdb`, `mariadb`, `mysql`, `oracle`, `postgres`, `sqlite`, `sqlserver`, `yugabytedb` | both | removing the selection either changes nothing, on a target the role is selected for, or puts on the converted side a role the declaration does not name, and the comparison never removes such a role (compare.TestRolesComparison) |
| `schemamodel.Role.Password` | `cockroachdb`, `postgres`, `yugabytedb` | from-catalog | a catalog holds no readable password, so a declaration converted back from one has none |
| `schemamodel.Schema.Charset` | `mariadb`, `mysql` | both | a schema of this engine is a database, and only a whole-server comparison compares databases (stokaro/ptah#3789); this comparison reads one database |
| `schemamodel.Schema.Collate` | `mariadb`, `mysql` | both | a schema of this engine is a database, and only a whole-server comparison compares databases (stokaro/ptah#3789); this comparison reads one database |
| `schemamodel.Schema.Comment` | `clickhouse` | both | no plan changes the engine or the comment of a ClickHouse database: the comparison reports that the database has another |
| `schemamodel.Schema.Engine` | `clickhouse` | both | no plan changes the engine or the comment of a ClickHouse database: the comparison reports that the database has another |
| `schemamodel.Sequence.IfNotExists` | `cockroachdb`, `mariadb`, `oracle`, `postgres`, `sqlserver`, `yugabytedb` | both | IF NOT EXISTS says how a statement behaves when the object exists; no catalog records it |
| `schemamodel.Table.CustomSQL` | `clickhouse`, `cockroachdb`, `mariadb`, `mysql`, `oracle`, `postgres`, `sqlite`, `sqlserver`, `yugabytedb` | both | statements the author appends verbatim; no catalog describes them, so a comparison has nothing to hold them against |
| `sqlitetable.DesiredVirtual.Virtual` | `sqlite` | both | the comparison refuses any change of a SQLite virtual table, because rebuilding it destroys the module's storage (stokaro/ptah#1028); the refusal names the table, which is the comparison reading it |
| `sqlitetable.Virtual.Arguments` | `sqlite` | both | the comparison refuses any change of a SQLite virtual table, because rebuilding it destroys the module's storage (stokaro/ptah#1028); the refusal names the table, which is the comparison reading it |
| `sqlitetable.Virtual.Module` | `sqlite` | both | the comparison refuses any change of a SQLite virtual table, because rebuilding it destroys the module's storage (stokaro/ptah#1028); the refusal names the table, which is the comparison reading it |
| `tsschema.DesiredHypertable.IfNotExists` | `cockroachdb`, `postgres`, `yugabytedb` | both | IF NOT EXISTS says how a statement behaves when the object exists; no catalog records it |

### Compared fields the round trip cannot ask about

33, besides the ones only a recorded loss hides.

| Field | Why |
| --- | --- |
| `pgtable.DesiredPartition.Normalized` | no census fixture declares a server's spelling; a connected comparison attaches one |
| `pgtable.DesiredPartitionMember.Normalized` | no census fixture declares a server's spelling; a connected comparison attaches one |
| `pgtable.NormalizedPartitionBound.SourceKey` | no census fixture declares a server's spelling; a connected comparison attaches one |
| `pgtable.NormalizedPartitionBound.Key` | no census fixture declares a server's spelling; a connected comparison attaches one |
| `pgtable.DesiredExclusion.Normalized` | no census fixture declares a server's spelling; a connected comparison attaches one |
| `pgtable.NormalizedExclusion.SourceKey` | no census fixture declares a server's spelling; a connected comparison attaches one |
| `pgtable.NormalizedExclusion.Elements` | no census fixture declares a server's spelling; a connected comparison attaches one |
| `pgtable.NormalizedExclusion.WhereCondition` | no census fixture declares a server's spelling; a connected comparison attaches one |
| `pgtable.NormalizedPartition.SourceKey` | no census fixture declares a server's spelling; a connected comparison attaches one |
| `pgtable.NormalizedPartition.Key` | no census fixture declares a server's spelling; a connected comparison attaches one |
| `mssqlschema.DesiredSecurityPolicy.Normalized` | no census fixture declares a server's spelling; a connected comparison attaches one |
| `pgtype.DesiredDomain.Normalized` | no census fixture declares a server's spelling; a connected comparison attaches one |
| `pgtype.NormalizedDomain.Checks` | no census fixture declares a server's spelling; a connected comparison attaches one |
| `pgtype.NormalizedDomain.Default` | no census fixture declares a server's spelling; a connected comparison attaches one |
| `pgtype.NormalizedDomain.Unanswered` | no census fixture declares a server's spelling; a connected comparison attaches one |
| `pgtype.NormalizedExpression.Refused` | no census fixture declares a server's spelling; a connected comparison attaches one |
| `pgtype.NormalizedExpression.SQL` | no census fixture declares a server's spelling; a connected comparison attaches one |
| `pgpublication.Member.Columns` | only a declaration kept from a read carries one, and a plan that would write one is refused, so no census fixture declares it |
| `pgpublication.Member.RowFilter` | only a declaration kept from a read carries one, and a plan that would write one is refused, so no census fixture declares it |
| `schemamodel.Database.Facets` | declared only by the census's unknown-facet fixture, which every target refuses |
| `schemamodel.Enum.Facets` | declared only by the census's unknown-facet fixture, which every target refuses |
| `schemamodel.Field.OwnedSequenceType` | no declaration writes it: only a schema converted from a read of PostgreSQL carries it, where the sequence a serial column owns has another type than the column |
| `schemamodel.Field.UniqueExpr` | every target refuses it: uniqueness over an expression is not implemented |
| `schemamodel.Schema.Facets` | declared only by the census's unknown-facet fixture, which every target refuses |
| `schemamodel.Sequence.Facets` | declared only by the census's unknown-facet fixture, which every target refuses |
| `tsschema.DesiredContinuousAggregate.Normalized` | no census fixture declares a server's spelling; a connected comparison attaches one |
| `tsschema.NormalizedBody.Body` | no census fixture declares a server's spelling; a connected comparison attaches one |
| `schemamodel.Grant.ObjectKind` | every built-in target refuses it by capability, so no pair is in scope; the YDB provider, which the census does not run, plans it |
| `schemamodel.Grant.OnDatabase` | every built-in target refuses it by capability, so no pair is in scope; the YDB provider, which the census does not run, plans it |
| `schemamodel.Grant.OnObject` | every built-in target refuses it by capability, so no pair is in scope; the YDB provider, which the census does not run, plans it |
| `schemamodel.Role.Group` | every built-in target refuses it by capability, so no pair is in scope; the YDB provider, which the census does not run, plans it |
| `schemamodel.Trigger.WhenUnread` | only a declaration converted from a read that could not report a WHEN condition carries it, and a plan that would write such a trigger is refused, so no census fixture declares it; the trigger comparison and planner tests measure it |
| `schemamodel.Role.MemberOfStated` | it decides only whether a membership the server holds and the declaration leaves out is revoked, and a round trip reads back no membership its fixture does not declare; the membership comparison tests measure it |

### Every field

| Field | Disposition | Why it is not rendered |
| --- | --- | --- |
| `chcollection.Desired.Items` | `ddl` | — |
| `chcollection.Desired.StructName` | `source` | the Go struct the declaration was read from; the collection's name is its identity |
| `chcollection.Item.Key` | `ddl` | — |
| `chcollection.Item.Overridable` | `ddl` | — |
| `chcollection.Item.Variable` | `ddl` | — |
| `chprofile.Definition.Inherit` | `ddl` | — |
| `chprofile.Definition.Settings` | `ddl` | — |
| `chprofile.Definition.To` | `ddl` | — |
| `chprofile.Desired.Definition` | `ddl` | — |
| `chprofile.Desired.StructName` | `source` | the Go struct the declaration was read from; the profile's name is its identity |
| `chprofile.Setting.Max` | `ddl` | — |
| `chprofile.Setting.Min` | `ddl` | — |
| `chprofile.Setting.Name` | `ddl` | — |
| `chprofile.Setting.Value` | `ddl` | — |
| `chprofile.Setting.Writability` | `ddl` | — |
| `chschema.DesiredColumn.Codec` | `ddl` | — |
| `chschema.DesiredColumn.TTL` | `ddl` | — |
| `chschema.DesiredIndex.Granularity` | `ddl` | — |
| `chschema.DesiredIndex.IndexType` | `ddl` | — |
| `chschema.DesiredRefresh.Schedule` | `ddl` | — |
| `chschema.DesiredRowPolicy.Composition` | `ddl` | — |
| `chschema.DesiredRowPolicy.Filter` | `ddl` | — |
| `chschema.DesiredRowPolicy.NormalizedFilter` | `comparison` | a connected server's spelling of the declared filter, attached before a live comparison; a statement writes the filter as declared |
| `chschema.DesiredRowPolicy.Roles` | `ddl` | — |
| `chschema.DesiredRowPolicy.StructName` | `source` | the Go struct the declaration was read from; the policy's database, table and name are its identity |
| `chschema.DesiredTable.Engine` | `ddl` | — |
| `chschema.DesiredTable.OrderBy` | `ddl` | — |
| `chschema.DesiredTable.PartitionBy` | `ddl` | — |
| `chschema.DesiredTable.PrimaryKey` | `ddl` | — |
| `chschema.DesiredTable.SampleBy` | `ddl` | — |
| `chschema.DesiredTable.Settings` | `ddl` | — |
| `chschema.DesiredTable.TTL` | `ddl` | — |
| `chschema.DesiredViewSecurity.ViewSecurity` | `ddl` | — |
| `chschema.DesiredViewStorage.Inner` | `ddl` | — |
| `chschema.DesiredViewStorage.PlainColumns` | `ddl` | — |
| `chschema.DesiredViewStorage.ViewTarget` | `ddl` | — |
| `chschema.DesiredWorkloadEntity.WorkloadEntity` | `ddl` | — |
| `chschema.GranularitySetting.State` | `ddl` | — |
| `chschema.GranularitySetting.Value` | `ddl` | — |
| `chschema.InnerStorage.Columns` | `ddl` | — |
| `chschema.InnerStorage.Engine` | `ddl` | — |
| `chschema.InnerStorage.OrderBy` | `ddl` | — |
| `chschema.InnerStorage.PartitionBy` | `ddl` | — |
| `chschema.InnerStorage.PrimaryKey` | `ddl` | — |
| `chschema.InnerStorage.SampleBy` | `ddl` | — |
| `chschema.InnerStorage.Settings` | `ddl` | — |
| `chschema.InnerStorage.TTL` | `ddl` | — |
| `chschema.Resource.Clauses` | `ddl` | — |
| `chschema.ResourceClause.Access` | `ddl` | — |
| `chschema.ResourceClause.Disk` | `ddl` | — |
| `chschema.RoleSelection.All` | `ddl` | — |
| `chschema.RoleSelection.Except` | `ddl` | — |
| `chschema.RoleSelection.Names` | `ddl` | — |
| `chschema.Schedule.Append` | `ddl` | — |
| `chschema.Schedule.DependsOn` | `ddl` | — |
| `chschema.Schedule.Interval` | `ddl` | — |
| `chschema.Schedule.Mode` | `ddl` | — |
| `chschema.Schedule.Offset` | `ddl` | — |
| `chschema.Schedule.Randomize` | `ddl` | — |
| `chschema.Setting.State` | `ddl` | — |
| `chschema.Setting.Value` | `ddl` | — |
| `chschema.ViewSecurity.Definer` | `ddl` | — |
| `chschema.ViewSecurity.Mode` | `ddl` | — |
| `chschema.ViewTarget.Schema` | `ddl` | — |
| `chschema.ViewTarget.Table` | `ddl` | — |
| `chschema.Workload.Parent` | `ddl` | — |
| `chschema.Workload.Settings` | `ddl` | — |
| `chschema.WorkloadEntity.Resource` | `ddl` | — |
| `chschema.WorkloadEntity.Workload` | `ddl` | — |
| `chschema.WorkloadSetting.Name` | `ddl` | — |
| `chschema.WorkloadSetting.Resource` | `ddl` | — |
| `chschema.WorkloadSetting.Value` | `ddl` | — |
| `coverage.Object.Kind` | `comparison` | which kind the undescribed object is |
| `coverage.Object.Name` | `comparison` | which object was not described |
| `coverage.Object.Provenance` | `comparison` | how Ptah learned the object was not described |
| `coverage.Object.Reason` | `comparison` | why it was not described |
| `coverage.Set.Objects` | `comparison` | the per-object half of that record |
| `crdbschema.DesiredRowTTL.Policy` | `ddl` | — |
| `crdbschema.Policy.DeleteBatchSize` | `ddl` | — |
| `crdbschema.Policy.DeleteRateLimit` | `ddl` | — |
| `crdbschema.Policy.DisableChangefeedReplication` | `ddl` | — |
| `crdbschema.Policy.ExpirationExpression` | `ddl` | — |
| `crdbschema.Policy.ExpireAfter` | `ddl` | — |
| `crdbschema.Policy.JobCron` | `ddl` | — |
| `crdbschema.Policy.LabelMetrics` | `ddl` | — |
| `crdbschema.Policy.Pause` | `ddl` | — |
| `crdbschema.Policy.RowStatsPollInterval` | `ddl` | — |
| `crdbschema.Policy.SelectBatchSize` | `ddl` | — |
| `crdbschema.Policy.SelectRateLimit` | `ddl` | — |
| `mssqlkey.Clustering.Layout` | `ddl` | — |
| `mssqlplacement.Desired.Placement` | `ddl` | — |
| `mssqlplacement.Placement.Column` | `ddl` | — |
| `mssqlplacement.Placement.DataSpace` | `ddl` | — |
| `mssqlproperty.DesiredProperty.Comment` | `ddl` | — |
| `mssqlproperty.DesiredProperty.Property` | `ddl` | — |
| `mssqlproperty.DesiredProperty.StructName` | `source` | the Go struct the declaration was read from; the property's address and name are its identity |
| `mssqlproperty.Property.Column` | `ddl` | — |
| `mssqlproperty.Property.Name` | `ddl` | — |
| `mssqlproperty.Property.Schema` | `ddl` | — |
| `mssqlproperty.Property.Table` | `ddl` | — |
| `mssqlproperty.Property.Value` | `ddl` | — |
| `mssqlschema.DesiredRoutineOptions.Principal` | `ddl` | — |
| `mssqlschema.DesiredRoutineOptions.Recompile` | `ddl` | — |
| `mssqlschema.DesiredRoutineOptions.ReturnsNullOnNullInput` | `ddl` | — |
| `mssqlschema.DesiredRoutineOptions.SchemaBinding` | `ddl` | — |
| `mssqlschema.DesiredSecurityPolicy.Enabled` | `ddl` | — |
| `mssqlschema.DesiredSecurityPolicy.Normalized` | `comparison` | a connected server's spelling of the declared predicates, attached before a live comparison; a statement writes the predicates as declared |
| `mssqlschema.DesiredSecurityPolicy.NotForReplication` | `ddl` | — |
| `mssqlschema.DesiredSecurityPolicy.Predicates` | `ddl` | — |
| `mssqlschema.DesiredSecurityPolicy.ResolveSchema` | `ddl` | — |
| `mssqlschema.DesiredSecurityPolicy.ResolveTableSchema` | `ddl` | — |
| `mssqlschema.DesiredSecurityPolicy.SchemaBinding` | `ddl` | — |
| `mssqlschema.DesiredSecurityPolicy.StructName` | `source` | the Go struct the declaration was read from; the policy's schema and name are its identity |
| `mssqlschema.ObjectName.Name` | `ddl` | — |
| `mssqlschema.ObjectName.Schema` | `ddl` | — |
| `mssqlschema.Predicate.Arguments` | `ddl` | — |
| `mssqlschema.Predicate.Function` | `ddl` | — |
| `mssqlschema.Predicate.Operation` | `ddl` | — |
| `mssqlschema.Predicate.Table` | `ddl` | — |
| `mssqlschema.Predicate.Type` | `ddl` | — |
| `mssqlstorage.DesiredFilegroup.Files` | `ddl` | — |
| `mssqlstorage.DesiredFilegroup.Name` | `ddl` | — |
| `mssqlstorage.DesiredFunction.Input` | `ddl` | — |
| `mssqlstorage.DesiredFunction.Name` | `ddl` | — |
| `mssqlstorage.DesiredFunction.Range` | `ddl` | — |
| `mssqlstorage.DesiredFunction.Values` | `ddl` | — |
| `mssqlstorage.DesiredScheme.Filegroups` | `ddl` | — |
| `mssqlstorage.DesiredScheme.Function` | `ddl` | — |
| `mssqlstorage.DesiredScheme.Name` | `ddl` | — |
| `mssqlstorage.File.Name` | `ddl` | — |
| `mssqlstorage.File.Path` | `ddl` | — |
| `mysqlschema.DesiredColumnSettings.Charset` | `ddl` | — |
| `mysqlschema.DesiredColumnSettings.OnUpdate` | `ddl` | — |
| `mysqlschema.DesiredIndex.Parser` | `ddl` | — |
| `mysqlschema.DesiredIndexBlockSize.KeyBlockSize` | `ddl` | — |
| `mysqlschema.DesiredPartition.Columns` | `ddl` | — |
| `mysqlschema.DesiredPartition.Count` | `ddl` | — |
| `mysqlschema.DesiredPartition.Expr` | `ddl` | — |
| `mysqlschema.DesiredPartition.Linear` | `ddl` | — |
| `mysqlschema.DesiredPartition.Method` | `ddl` | — |
| `mysqlschema.DesiredPartition.Partitions` | `ddl` | — |
| `mysqlschema.DesiredTable.AutoIncrement` | `ddl` | — |
| `mysqlschema.DesiredTable.Charset` | `ddl` | — |
| `mysqlschema.DesiredTable.Engine` | `ddl` | — |
| `mysqlschema.PartitionDefinition.Comment` | `ddl` | — |
| `mysqlschema.PartitionDefinition.Name` | `ddl` | — |
| `mysqlschema.PartitionDefinition.Values` | `ddl` | — |
| `mysqlsecondary.DesiredColumn.Excluded` | `ddl` | — |
| `mysqlsecondary.DesiredEngine.Engine` | `ddl` | — |
| `oraclephysical.Attributes.IniTrans` | `ddl` | — |
| `oraclephysical.Attributes.PctFree` | `ddl` | — |
| `oraclephysical.Desired.Attributes` | `ddl` | — |
| `oratype.Attribute.Name` | `ddl` | — |
| `oratype.Attribute.Type` | `ddl` | — |
| `oratype.DesiredDomain.BaseType` | `ddl` | — |
| `oratype.DesiredDomain.Check` | `ddl` | — |
| `oratype.DesiredDomain.Comment` | `ddl` | — |
| `oratype.DesiredDomain.Default` | `ddl` | — |
| `oratype.DesiredDomain.DefaultExpr` | `ddl` | — |
| `oratype.DesiredDomain.NotNull` | `ddl` | — |
| `oratype.DesiredDomain.StructName` | `source` | the Go struct the declaration was read from; the type's schema and name are its identity |
| `oratype.DesiredObjectType.Attributes` | `ddl` | — |
| `oratype.DesiredObjectType.Comment` | `ddl` | — |
| `oratype.DesiredObjectType.StructName` | `source` | the Go struct the declaration was read from; the type's schema and name are its identity |
| `pgaggregate.Definition.Arguments` | `ddl` | — |
| `pgaggregate.Definition.CombineFunc` | `ddl` | — |
| `pgaggregate.Definition.DeserialFunc` | `ddl` | — |
| `pgaggregate.Definition.FinalFunc` | `ddl` | — |
| `pgaggregate.Definition.FinalFuncExtra` | `ddl` | — |
| `pgaggregate.Definition.FinalFuncModify` | `ddl` | — |
| `pgaggregate.Definition.Hypothetical` | `ddl` | — |
| `pgaggregate.Definition.InitialValue` | `ddl` | — |
| `pgaggregate.Definition.MovingFinalFunc` | `ddl` | — |
| `pgaggregate.Definition.MovingFinalFuncExtra` | `ddl` | — |
| `pgaggregate.Definition.MovingFinalFuncModify` | `ddl` | — |
| `pgaggregate.Definition.MovingInitialValue` | `ddl` | — |
| `pgaggregate.Definition.MovingInverseFunc` | `ddl` | — |
| `pgaggregate.Definition.MovingStateFunc` | `ddl` | — |
| `pgaggregate.Definition.MovingStateSize` | `ddl` | — |
| `pgaggregate.Definition.MovingStateType` | `ddl` | — |
| `pgaggregate.Definition.Parallel` | `ddl` | — |
| `pgaggregate.Definition.SerialFunc` | `ddl` | — |
| `pgaggregate.Definition.SortOperator` | `ddl` | — |
| `pgaggregate.Definition.StateFunc` | `ddl` | — |
| `pgaggregate.Definition.StateSize` | `ddl` | — |
| `pgaggregate.Definition.StateType` | `ddl` | — |
| `pgaggregate.Desired.Comment` | `ddl` | — |
| `pgaggregate.Desired.Definition` | `ddl` | — |
| `pgaggregate.Desired.StructName` | `source` | the Go struct the declaration was read from; the aggregate's schema, name and argument types are its identity |
| `pgdefaultprivilege.Desired.Comment` | `ddl` | — |
| `pgdefaultprivilege.Desired.Privileges` | `ddl` | — |
| `pgdefaultprivilege.Desired.Revoked` | `ddl` | — |
| `pgdefaultprivilege.Grant.Privilege` | `ddl` | — |
| `pgdefaultprivilege.Grant.WithOption` | `ddl` | — |
| `pgextension.DesiredExtension.Comment` | `ddl` | — |
| `pgextension.DesiredExtension.IfNotExists` | `ddl` | — |
| `pgextension.DesiredExtension.Provides` | `export` | what a read reported the extension supplies; the Atlas-compatible HCL export keeps a block the document names through one, and nothing renders or compares it |
| `pgextension.DesiredExtension.Requires` | `planning` | the installed or available version's prerequisites determine the order of CREATE EXTENSION and DROP EXTENSION |
| `pgextension.DesiredExtension.Schema` | `ddl` | — |
| `pgextension.DesiredExtension.SourceOrder` | `planning` | the order of SQL declarations determines installation order when the server supplies no dependency edges |
| `pgextension.DesiredExtension.Version` | `ddl` | — |
| `pgobjects.Column.Name` | `ddl` | — |
| `pgobjects.Column.Required` | `ddl` | — |
| `pgobjects.Column.Type` | `ddl` | — |
| `pgobjects.Definition.Class` | `ddl` | — |
| `pgobjects.Definition.Columns` | `ddl` | — |
| `pgobjects.Definition.Event` | `ddl` | — |
| `pgobjects.Definition.Function` | `ddl` | — |
| `pgobjects.Definition.Method` | `ddl` | — |
| `pgobjects.Definition.Mode` | `ddl` | — |
| `pgobjects.Definition.Name` | `ddl` | — |
| `pgobjects.Definition.Options` | `ddl` | — |
| `pgobjects.Definition.Schema` | `ddl` | — |
| `pgobjects.Definition.Secret` | `planning` | the catalog reports hidden mapping options so the planner can refuse to replace a mapping it cannot reconstruct |
| `pgobjects.Definition.Server` | `ddl` | — |
| `pgobjects.Definition.Tags` | `ddl` | — |
| `pgobjects.Definition.Target` | `ddl` | — |
| `pgobjects.Definition.Wrapper` | `ddl` | — |
| `pgpolicy.DesiredPolicy.Command` | `ddl` | — |
| `pgpolicy.DesiredPolicy.Comment` | `ddl` | — |
| `pgpolicy.DesiredPolicy.Composition` | `ddl` | — |
| `pgpolicy.DesiredPolicy.Normalized` | `comparison` | a connected server's spelling of the declared roles and clauses, attached before a live comparison; a statement writes the declaration |
| `pgpolicy.DesiredPolicy.Roles` | `ddl` | — |
| `pgpolicy.DesiredPolicy.StructName` | `source` | the Go struct the declaration was read from; the policy's schema, table and name are its identity |
| `pgpolicy.DesiredPolicy.Using` | `ddl` | — |
| `pgpolicy.DesiredPolicy.WithCheck` | `ddl` | — |
| `pgpolicy.DesiredTableState.Comment` | `ddl` | — |
| `pgpolicy.DesiredTableState.Enabled` | `ddl` | — |
| `pgpolicy.DesiredTableState.Forced` | `ddl` | — |
| `pgpolicy.DesiredTableState.StructName` | `source` | the Go struct the declaration was read from; the switches belong to the table that carries them |
| `pgpolicy.NormalizedPolicy.Roles` | `comparison` | the server's resolution of the declared roles, compared with the catalog's and never rendered |
| `pgpolicy.NormalizedPolicy.Using` | `comparison` | the server's spelling of a declared USING expression, compared with the catalog's and never rendered |
| `pgpolicy.NormalizedPolicy.WithCheck` | `comparison` | the server's spelling of a declared WITH CHECK expression, compared with the catalog's and never rendered |
| `pgpolicy.RoleSelector.Keyword` | `ddl` | — |
| `pgpolicy.RoleSelector.Name` | `ddl` | — |
| `pgpublication.DesiredPublication.AllTables` | `ddl` | — |
| `pgpublication.DesiredPublication.GeneratedColumns` | `ddl` | — |
| `pgpublication.DesiredPublication.Owner` | `ddl` | — |
| `pgpublication.DesiredPublication.Publish` | `ddl` | — |
| `pgpublication.DesiredPublication.Schemas` | `ddl` | — |
| `pgpublication.DesiredPublication.Tables` | `ddl` | — |
| `pgpublication.DesiredPublication.ViaPartitionRoot` | `ddl` | — |
| `pgpublication.Member.Columns` | `comparison` | a column list a read reported, kept on a declaration made from the read so the comparison agrees with it; no source parses one and a plan that would write one is refused |
| `pgpublication.Member.RowFilter` | `comparison` | a row filter a read reported, kept on a declaration made from the read so the comparison agrees with it; no source parses one and a plan that would write one is refused |
| `pgpublication.Member.Schema` | `ddl` | — |
| `pgpublication.Member.Table` | `ddl` | — |
| `pgrole.DesiredSettings.Settings` | `ddl` | — |
| `pgrole.Setting.Name` | `ddl` | — |
| `pgrole.Setting.Reset` | `ddl` | — |
| `pgrole.Setting.Value` | `ddl` | — |
| `pgroutine.DesiredProperties.Leakproof` | `ddl` | — |
| `pgroutine.DesiredProperties.Parallel` | `ddl` | — |
| `pgroutine.DesiredProperties.Strict` | `ddl` | — |
| `pgsettings.Setting.Class` | `ddl` | — |
| `pgsettings.Setting.Index` | `ddl` | — |
| `pgsettings.Setting.Parameters` | `ddl` | — |
| `pgsettings.Setting.ReadOnly` | `planning` | the observed server version determines whether an existing table can switch access methods |
| `pgsettings.Setting.Value` | `ddl` | — |
| `pgtable.DesiredDeleteColumns.Columns` | `ddl` | — |
| `pgtable.DesiredExclusion.Exclusion` | `ddl` | — |
| `pgtable.DesiredExclusion.Normalized` | `comparison` | the connected server's expression spelling; source encoders preserve the declaration |
| `pgtable.DesiredExclusion.StructName` | `source` | the Go struct the declaration belongs to; its table and name are the object identity |
| `pgtable.DesiredPartition.Normalized` | `comparison` | the connected server's key for the declaration; source encoders preserve the declared spelling |
| `pgtable.DesiredPartition.Parts` | `ddl` | — |
| `pgtable.DesiredPartition.Type` | `ddl` | — |
| `pgtable.DesiredPartitionMember.Normalized` | `comparison` | the connected server's spelling of the bound; source encoders preserve the declaration |
| `pgtable.DesiredPartitionMember.PartitionMember` | `ddl` | — |
| `pgtable.DesiredPersistence.Unlogged` | `ddl` | — |
| `pgtable.Exclusion.Comment` | `ddl` | — |
| `pgtable.Exclusion.Deferrable` | `ddl` | — |
| `pgtable.Exclusion.Dependencies` | `export` | catalog dependencies preserve required extensions during export even when the SQL definition omits their operator classes |
| `pgtable.Exclusion.Elements` | `ddl` | — |
| `pgtable.Exclusion.Initially` | `ddl` | — |
| `pgtable.Exclusion.UsingMethod` | `ddl` | — |
| `pgtable.Exclusion.WhereCondition` | `ddl` | — |
| `pgtable.NormalizedExclusion.Elements` | `comparison` | the server's expression spelling, compared with the catalog and never rendered |
| `pgtable.NormalizedExclusion.SourceKey` | `comparison` | binds the normalized expressions to the declaration |
| `pgtable.NormalizedExclusion.WhereCondition` | `comparison` | the server's predicate spelling, compared with the catalog and never rendered |
| `pgtable.NormalizedPartition.Key` | `comparison` | the server's normalized partition key, compared with the catalog and never rendered |
| `pgtable.NormalizedPartition.SourceKey` | `comparison` | binds the normalized answer to its declaration |
| `pgtable.NormalizedPartitionBound.Key` | `comparison` | the server's spelling of the bound, compared with the catalog and never rendered |
| `pgtable.NormalizedPartitionBound.SourceKey` | `comparison` | binds the normalized bound to the declaration |
| `pgtable.PartitionMember.Bound` | `ddl` | — |
| `pgtable.PartitionMember.Parent` | `ddl` | — |
| `pgtable.PartitionMember.ParentSchema` | `ddl` | — |
| `pgtable.PartitionPart.Collation` | `ddl` | — |
| `pgtable.PartitionPart.Expr` | `ddl` | — |
| `pgtable.PartitionPart.Name` | `ddl` | — |
| `pgtable.PartitionPart.OperatorClass` | `ddl` | — |
| `pgtype.Attribute.Collate` | `ddl` | — |
| `pgtype.Attribute.Name` | `ddl` | — |
| `pgtype.Attribute.Type` | `ddl` | — |
| `pgtype.DesiredComposite.Attributes` | `ddl` | — |
| `pgtype.DesiredComposite.Comment` | `ddl` | — |
| `pgtype.DesiredComposite.StructName` | `source` | the Go struct the declaration was read from; the type's schema and name are its identity |
| `pgtype.DesiredDomain.BaseType` | `ddl` | — |
| `pgtype.DesiredDomain.Checks` | `ddl` | — |
| `pgtype.DesiredDomain.Collate` | `ddl` | — |
| `pgtype.DesiredDomain.Comment` | `ddl` | — |
| `pgtype.DesiredDomain.Default` | `ddl` | — |
| `pgtype.DesiredDomain.DefaultExpr` | `ddl` | — |
| `pgtype.DesiredDomain.Normalized` | `comparison` | a connected server's answer about the declared CHECK constraints and default, attached before a live comparison; a statement writes the declaration |
| `pgtype.DesiredDomain.NotNull` | `ddl` | — |
| `pgtype.DesiredDomain.StructName` | `source` | the Go struct the declaration was read from; the type's schema and name are its identity |
| `pgtype.DesiredRange.Canonical` | `ddl` | — |
| `pgtype.DesiredRange.Cleared` | `comparison` | names a range attribute the declaration writes empty, which a comparison tells apart from one it leaves out; a statement writes neither (stokaro/ptah#2223) |
| `pgtype.DesiredRange.Collation` | `ddl` | — |
| `pgtype.DesiredRange.Comment` | `ddl` | — |
| `pgtype.DesiredRange.MultirangeTypeName` | `ddl` | — |
| `pgtype.DesiredRange.StructName` | `source` | the Go struct the declaration was read from; the type's schema and name are its identity |
| `pgtype.DesiredRange.Subtype` | `ddl` | — |
| `pgtype.DesiredRange.SubtypeDiff` | `ddl` | — |
| `pgtype.DesiredRange.SubtypeOpClass` | `ddl` | — |
| `pgtype.DomainCheck.Expression` | `ddl` | — |
| `pgtype.DomainCheck.Name` | `ddl` | — |
| `pgtype.NormalizedDomain.Checks` | `comparison` | the server's answer about each declared domain CHECK, compared with the catalog and never rendered |
| `pgtype.NormalizedDomain.Default` | `comparison` | the server's answer about a declared domain default, compared with the catalog and never rendered |
| `pgtype.NormalizedDomain.Unanswered` | `comparison` | why the server judged none of a domain's expressions, which leaves the domain undecided; a statement writes the declaration |
| `pgtype.NormalizedExpression.Refused` | `comparison` | the server's refusal of a declared expression, which the catalog cannot hold; a statement writes the declaration |
| `pgtype.NormalizedExpression.SQL` | `comparison` | the server's spelling of a declared domain expression, compared with the catalog's and never rendered |
| `schemaext.Dictionary.Attributes` | `ddl` | — |
| `schemaext.Dictionary.Key` | `ddl` | — |
| `schemaext.Dictionary.Layout` | `ddl` | — |
| `schemaext.Dictionary.Lifetime` | `ddl` | — |
| `schemaext.Dictionary.Name` | `ddl` | — |
| `schemaext.Dictionary.Schema` | `ddl` | — |
| `schemaext.Dictionary.Source` | `ddl` | — |
| `schemaext.FullTextCatalog.Default` | `ddl` | — |
| `schemaext.FullTextCatalog.Name` | `ddl` | — |
| `schemaext.FullTextIndex.Catalog` | `ddl` | — |
| `schemaext.FullTextIndex.Columns` | `ddl` | — |
| `schemaext.FullTextIndex.Key` | `ddl` | — |
| `schemaext.FullTextIndex.Primary` | `ddl` | — |
| `schemaext.FullTextIndex.Schema` | `ddl` | — |
| `schemaext.FullTextIndex.Table` | `ddl` | — |
| `schemaext.SQLServerType.Base` | `ddl` | — |
| `schemaext.SQLServerType.Columns` | `ddl` | — |
| `schemaext.SQLServerType.MemoryOptimized` | `ddl` | — |
| `schemaext.SQLServerType.Name` | `ddl` | — |
| `schemaext.SQLServerType.Nullable` | `ddl` | — |
| `schemaext.SQLServerType.PrimaryKey` | `ddl` | — |
| `schemaext.SQLServerType.Schema` | `ddl` | — |
| `schemaext.SystemPeriod.End` | `ddl` | — |
| `schemaext.SystemPeriod.HiddenEnd` | `ddl` | — |
| `schemaext.SystemPeriod.HiddenStart` | `ddl` | — |
| `schemaext.SystemPeriod.HistorySchema` | `ddl` | — |
| `schemaext.SystemPeriod.HistoryTable` | `ddl` | — |
| `schemaext.SystemPeriod.Retention` | `ddl` | — |
| `schemaext.SystemPeriod.Start` | `ddl` | — |
| `schemaext.SystemPeriod.Unit` | `ddl` | — |
| `schemaext.SystemPeriod.Versioned` | `ddl` | — |
| `schemaext.TableAssumption.Expression` | `ddl` | — |
| `schemaext.TableAssumption.Name` | `ddl` | — |
| `schemaext.TableMode.Graph` | `ddl` | — |
| `schemaext.TableMode.MemoryOptimized` | `ddl` | — |
| `schemaext.TableMode.Period` | `ddl` | — |
| `schemaext.TableProjection.Definition` | `ddl` | — |
| `schemaext.TableProjection.Name` | `ddl` | — |
| `schemaext.TypeColumn.Name` | `ddl` | — |
| `schemaext.TypeColumn.Nullable` | `ddl` | — |
| `schemaext.TypeColumn.Type` | `ddl` | — |
| `schemamodel.Constraint.CheckExpression` | `ddl` | — |
| `schemamodel.Constraint.Columns` | `ddl` | — |
| `schemamodel.Constraint.Comment` | `ddl` | — |
| `schemamodel.Constraint.Deferrable` | `ddl` | — |
| `schemamodel.Constraint.Disabled` | `ddl` | — |
| `schemamodel.Constraint.Facets` | `ddl` | — |
| `schemamodel.Constraint.ForeignColumn` | `ddl` | — |
| `schemamodel.Constraint.ForeignColumns` | `ddl` | — |
| `schemamodel.Constraint.ForeignTable` | `ddl` | — |
| `schemamodel.Constraint.IncludeColumns` | `ddl` | — |
| `schemamodel.Constraint.Initially` | `ddl` | — |
| `schemamodel.Constraint.Match` | `ddl` | — |
| `schemamodel.Constraint.Name` | `ddl` | — |
| `schemamodel.Constraint.NameDerived` | `derived` | set where Ptah names a foreign key or a CHECK the declaration leaves unnamed, so a comparison can tell a derived name from a written one |
| `schemamodel.Constraint.NotEnforced` | `ddl` | — |
| `schemamodel.Constraint.NotValid` | `ddl` | — |
| `schemamodel.Constraint.NullsDistinct` | `ddl` | — |
| `schemamodel.Constraint.OnDelete` | `ddl` | — |
| `schemamodel.Constraint.OnUpdate` | `ddl` | — |
| `schemamodel.Constraint.Period` | `ddl` | — |
| `schemamodel.Constraint.Requires` | `planning` | the objects, such as extensions, that must exist before this constraint can be created; it orders the statements and appears in none of them |
| `schemamodel.Constraint.ServerNamed` | `ddl` | — |
| `schemamodel.Constraint.StructName` | `ddl` | — |
| `schemamodel.Constraint.Table` | `ddl` | — |
| `schemamodel.Constraint.Type` | `ddl` | — |
| `schemamodel.Constraint.UsingMethod` | `ddl` | — |
| `schemamodel.Constraint.WithoutOverlaps` | `ddl` | — |
| `schemamodel.Database.Constraints` | `ddl` | — |
| `schemamodel.Database.DefinedTypes` | `ddl` | — |
| `schemamodel.Database.DeniedGrants` | `ddl` | — |
| `schemamodel.Database.Dependencies` | `derived` | table creation order, derived by Finalize from the declared foreign keys |
| `schemamodel.Database.Dictionaries` | `ddl` | — |
| `schemamodel.Database.EmbeddedFields` | `ddl` | — |
| `schemamodel.Database.EmbeddedSources` | `ddl` | — |
| `schemamodel.Database.Enums` | `ddl` | — |
| `schemamodel.Database.Facets` | `ddl` | — |
| `schemamodel.Database.FeatureCoverage` | `comparison` | records source knowledge for exact feature models and subjects; limits which state can be compared or reconstructed |
| `schemamodel.Database.FeatureObjects` | `ddl` | — |
| `schemamodel.Database.Fields` | `ddl` | — |
| `schemamodel.Database.FullTextCatalogs` | `ddl` | — |
| `schemamodel.Database.FullTextIndexes` | `ddl` | — |
| `schemamodel.Database.FunctionDependencies` | `derived` | function creation order, derived by Finalize from the declared bodies |
| `schemamodel.Database.Functions` | `ddl` | — |
| `schemamodel.Database.Grants` | `ddl` | — |
| `schemamodel.Database.Indexes` | `ddl` | — |
| `schemamodel.Database.ManagedData` | `data` | reference and seed rows; `ptah seed` writes them and `ptah schema render` does not |
| `schemamodel.Database.MaterializedViews` | `ddl` | — |
| `schemamodel.Database.NotDescribed` | `comparison` | what the description does not claim to describe; it decides what a diff may conclude about an object nobody looked at, and reaches no statement |
| `schemamodel.Database.RLSEnabledTables` | `ddl` | — |
| `schemamodel.Database.RLSPolicies` | `ddl` | — |
| `schemamodel.Database.ReferenceKeys` | `derived` | snapshot of key declarations before filtering for foreign key validation |
| `schemamodel.Database.RevokedGrants` | `ddl` | — |
| `schemamodel.Database.Roles` | `ddl` | — |
| `schemamodel.Database.Schemas` | `ddl` | — |
| `schemamodel.Database.SelfReferencingForeignKeys` | `derived` | derived by Finalize from the declared foreign keys, so the planner can create the table before the reference to itself |
| `schemamodel.Database.Sequences` | `ddl` | — |
| `schemamodel.Database.Tables` | `ddl` | — |
| `schemamodel.Database.Triggers` | `ddl` | — |
| `schemamodel.Database.Views` | `ddl` | — |
| `schemamodel.EmbeddedField.Comment` | `ddl` | — |
| `schemamodel.EmbeddedField.EmbeddedTypeName` | `ddl` | — |
| `schemamodel.EmbeddedField.Field` | `ddl` | — |
| `schemamodel.EmbeddedField.FieldName` | `source` | the Go field that declares the embedding and identifies it in column conflicts |
| `schemamodel.EmbeddedField.Mode` | `ddl` | — |
| `schemamodel.EmbeddedField.Name` | `ddl` | — |
| `schemamodel.EmbeddedField.Nullable` | `ddl` | — |
| `schemamodel.EmbeddedField.OnDelete` | `ddl` | — |
| `schemamodel.EmbeddedField.OnUpdate` | `ddl` | — |
| `schemamodel.EmbeddedField.Overrides` | `ddl` | — |
| `schemamodel.EmbeddedField.Prefix` | `ddl` | — |
| `schemamodel.EmbeddedField.Ref` | `ddl` | — |
| `schemamodel.EmbeddedField.StructName` | `ddl` | — |
| `schemamodel.EmbeddedField.Type` | `ddl` | — |
| `schemamodel.EmbeddedSources.Definitions` | `derived` | the embedded declarations retained so materialization can run again after a merge; the columns they produce are what reaches DDL |
| `schemamodel.EmbeddedSources.Fields` | `ddl` | — |
| `schemamodel.Enum.Comment` | `ddl` | — |
| `schemamodel.Enum.Facets` | `ddl` | — |
| `schemamodel.Enum.Name` | `ddl` | — |
| `schemamodel.Enum.Schema` | `ddl` | — |
| `schemamodel.Enum.Values` | `ddl` | — |
| `schemamodel.Field.APIExpose` | `export` | whether the column reaches an exported API contract, and in which direction; Ptah emits no runtime that could enforce it |
| `schemamodel.Field.APIName` | `export` | the name an exported API document carries when it differs from the database name |
| `schemamodel.Field.APINames` | `export` | the per-format names an exported API document carries, overriding the general one |
| `schemamodel.Field.APIType` | `export` | the type an exported document should project the column as, which changes no stored value |
| `schemamodel.Field.AutoInc` | `ddl` | — |
| `schemamodel.Field.Check` | `ddl` | — |
| `schemamodel.Field.CheckName` | `ddl` | — |
| `schemamodel.Field.CheckNameDerived` | `derived` | set where Ptah names a column CHECK the declaration leaves unnamed on SQL Server, so a comparison can tell a derived name from a written one |
| `schemamodel.Field.CheckNotEnforced` | `ddl` | — |
| `schemamodel.Field.Collate` | `ddl` | — |
| `schemamodel.Field.Comment` | `ddl` | — |
| `schemamodel.Field.Default` | `ddl` | — |
| `schemamodel.Field.DefaultConstraintName` | `ddl` | — |
| `schemamodel.Field.DefaultExpr` | `ddl` | — |
| `schemamodel.Field.DefaultSet` | `ddl` | — |
| `schemamodel.Field.Deferrable` | `ddl` | — |
| `schemamodel.Field.Enum` | `ddl` | — |
| `schemamodel.Field.Facets` | `ddl` | — |
| `schemamodel.Field.FieldName` | `source` | the Go struct field the column was read from; the column's own name is its identity. The only render that moves under its ablation is the PostgreSQL-family renderer walking table options in map order |
| `schemamodel.Field.Foreign` | `ddl` | — |
| `schemamodel.Field.ForeignKeyMatch` | `ddl` | — |
| `schemamodel.Field.ForeignKeyName` | `ddl` | — |
| `schemamodel.Field.ForeignKeyNameDerived` | `derived` | set where default foreign key names are assigned, so a comparison can tell a derived name from a written one |
| `schemamodel.Field.ForeignKeyNotEnforced` | `ddl` | — |
| `schemamodel.Field.GeneratedExpression` | `ddl` | — |
| `schemamodel.Field.GeneratedFromEmbedded` | `derived` | marks a column Finalize materialized from an embedded declaration, so a later finalization can rebuild it rather than duplicate it |
| `schemamodel.Field.GeneratedKind` | `ddl` | — |
| `schemamodel.Field.IdentityGeneration` | `ddl` | — |
| `schemamodel.Field.IdentityIncrement` | `ddl` | — |
| `schemamodel.Field.IdentityOptions` | `ddl` | — |
| `schemamodel.Field.IdentityStart` | `ddl` | — |
| `schemamodel.Field.Initially` | `ddl` | — |
| `schemamodel.Field.Name` | `ddl` | — |
| `schemamodel.Field.NotNullConstraintName` | `ddl` | — |
| `schemamodel.Field.Nullable` | `ddl` | — |
| `schemamodel.Field.OnDelete` | `ddl` | — |
| `schemamodel.Field.OnUpdate` | `ddl` | — |
| `schemamodel.Field.Overrides` | `ddl` | — |
| `schemamodel.Field.OwnedSequenceType` | `comparison` | the type a read found a serial column's sequence to have, which lets a database compare equal to itself; a created column gets a sequence of its own type |
| `schemamodel.Field.Primary` | `ddl` | — |
| `schemamodel.Field.RenamedFrom` | `planning` | identifies the existing column to rename in a migration, while a fresh table uses the declared column name |
| `schemamodel.Field.StructName` | `ddl` | — |
| `schemamodel.Field.Type` | `ddl` | — |
| `schemamodel.Field.TypeIsDeclaredText` | `ddl` | — |
| `schemamodel.Field.TypeRawSQL` | `ddl` | — |
| `schemamodel.Field.Unique` | `ddl` | — |
| `schemamodel.Field.UniqueExpr` | `ddl` | — |
| `schemamodel.Function.Body` | `ddl` | — |
| `schemamodel.Function.Comment` | `ddl` | — |
| `schemamodel.Function.DataAccess` | `ddl` | — |
| `schemamodel.Function.Dialects` | `ddl` | — |
| `schemamodel.Function.Facets` | `ddl` | — |
| `schemamodel.Function.Kind` | `ddl` | — |
| `schemamodel.Function.Language` | `ddl` | — |
| `schemamodel.Function.Name` | `ddl` | — |
| `schemamodel.Function.Parameters` | `ddl` | — |
| `schemamodel.Function.Returns` | `ddl` | — |
| `schemamodel.Function.SQLMode` | `ddl` | — |
| `schemamodel.Function.Security` | `ddl` | — |
| `schemamodel.Function.Settings` | `ddl` | — |
| `schemamodel.Function.SourceDefiner` | `planning` | prevents creation under a different account from the one stated in a MySQL SQL source |
| `schemamodel.Function.StructName` | `source` | the Go struct the declaration was read from; the object's own name is its identity |
| `schemamodel.Function.Volatility` | `ddl` | — |
| `schemamodel.Grant.Columns` | `ddl` | — |
| `schemamodel.Grant.Comment` | `ddl` | — |
| `schemamodel.Grant.Dialects` | `ddl` | — |
| `schemamodel.Grant.GrantOptionRevoked` | `ddl` | — |
| `schemamodel.Grant.GrantedBy` | `export` | the grantor a catalog read observed, carried so that a generated document can report it cannot represent one; PostgreSQL accepts GRANTED BY only for the role that IS the current user, so rendering the observed grantor would fail on every apply by another role |
| `schemamodel.Grant.ObjectKind` | `ddl` | — |
| `schemamodel.Grant.OnDatabase` | `ddl` | — |
| `schemamodel.Grant.OnObject` | `ddl` | — |
| `schemamodel.Grant.OnRoutine` | `ddl` | — |
| `schemamodel.Grant.OnSchema` | `ddl` | — |
| `schemamodel.Grant.OnSequence` | `ddl` | — |
| `schemamodel.Grant.OnTable` | `ddl` | — |
| `schemamodel.Grant.Privileges` | `ddl` | — |
| `schemamodel.Grant.Role` | `ddl` | — |
| `schemamodel.Grant.RoutineArguments` | `ddl` | — |
| `schemamodel.Grant.RoutineKind` | `ddl` | — |
| `schemamodel.Grant.StructName` | `source` | the Go struct the declaration was read from; the object's own name is its identity |
| `schemamodel.Grant.WithOption` | `ddl` | — |
| `schemamodel.Index.Comment` | `ddl` | — |
| `schemamodel.Index.Concurrently` | `planning` | asks that the index be BUILT without locking when added to a live table; internal/concurrentindex owns that decision, and only a plan carries it into DDL |
| `schemamodel.Index.Condition` | `ddl` | — |
| `schemamodel.Index.Facets` | `ddl` | — |
| `schemamodel.Index.Fields` | `ddl` | — |
| `schemamodel.Index.IncludeColumns` | `ddl` | — |
| `schemamodel.Index.Invisible` | `ddl` | — |
| `schemamodel.Index.Name` | `ddl` | — |
| `schemamodel.Index.NullsDistinct` | `ddl` | — |
| `schemamodel.Index.Operator` | `ddl` | — |
| `schemamodel.Index.Overrides` | `ddl` | — |
| `schemamodel.Index.Parts` | `ddl` | — |
| `schemamodel.Index.Requires` | `planning` | the same ordering fact for an index |
| `schemamodel.Index.StorageParams` | `ddl` | — |
| `schemamodel.Index.StructName` | `ddl` | — |
| `schemamodel.Index.TableName` | `ddl` | — |
| `schemamodel.Index.Type` | `ddl` | — |
| `schemamodel.Index.Unique` | `ddl` | — |
| `schemamodel.Index.Unstated` | `source` | what the source of the index has no place for; the comparison reads it to leave a live index as it is where the source is silent |
| `schemamodel.IndexPart.Collation` | `ddl` | — |
| `schemamodel.IndexPart.Desc` | `ddl` | — |
| `schemamodel.IndexPart.Expr` | `ddl` | — |
| `schemamodel.IndexPart.Name` | `ddl` | — |
| `schemamodel.IndexPart.NullsOrder` | `ddl` | — |
| `schemamodel.IndexPart.Operator` | `ddl` | — |
| `schemamodel.IndexPart.Prefix` | `ddl` | — |
| `schemamodel.IndexPart.Sharding` | `ddl` | — |
| `schemamodel.IndexUnstated.Collations` | `source` | part of Index.Unstated |
| `schemamodel.IndexUnstated.Sharding` | `source` | part of Index.Unstated |
| `schemamodel.IndexUnstated.StorageParams` | `source` | part of Index.Unstated |
| `schemamodel.ManagedData.File` | `data` | part of the reference-row declaration; `ptah seed` reads it and no renderer does |
| `schemamodel.ManagedData.Keys` | `data` | part of the reference-row declaration; `ptah seed` reads it and no renderer does |
| `schemamodel.ManagedData.MaxRows` | `data` | bounds the number of desired and existing reference rows the data writer accepts |
| `schemamodel.ManagedData.Mode` | `data` | selects the operation the data writer applies to reference rows |
| `schemamodel.ManagedData.Rows` | `data` | the declared rows themselves, read from File; the schema artifact carries these because it cannot carry the working copy File names |
| `schemamodel.ManagedData.Schema` | `data` | part of the reference-row declaration; `ptah seed` reads it and no renderer does |
| `schemamodel.ManagedData.SourceDir` | `data` | part of the reference-row declaration; `ptah seed` reads it and no renderer does |
| `schemamodel.ManagedData.StructName` | `data` | part of the reference-row declaration; `ptah seed` reads it and no renderer does |
| `schemamodel.ManagedData.Table` | `data` | part of the reference-row declaration; `ptah seed` reads it and no renderer does |
| `schemamodel.ManagedValue.Null` | `data` | a declared cell that is null, which is not the same as a column the row never names |
| `schemamodel.ManagedValue.Tag` | `data` | the YAML tag a declared cell resolved to; it separates 007 from "007" in one column |
| `schemamodel.ManagedValue.Text` | `data` | the exact text that declared a cell, kept because resolving it to a Go value loses leading zeros, decimal scale and date spelling |
| `schemamodel.MaterializedView.Body` | `ddl` | — |
| `schemamodel.MaterializedView.Comment` | `ddl` | — |
| `schemamodel.MaterializedView.DependsOn` | `planning` | the same ordering edge, on a materialized view |
| `schemamodel.MaterializedView.Dialects` | `ddl` | — |
| `schemamodel.MaterializedView.Facets` | `ddl` | — |
| `schemamodel.MaterializedView.Name` | `ddl` | — |
| `schemamodel.MaterializedView.Options` | `ddl` | — |
| `schemamodel.MaterializedView.Owner` | `ddl` | — |
| `schemamodel.MaterializedView.StructName` | `source` | the Go struct the declaration was read from; the object's own name is its identity |
| `schemamodel.PrimaryKeyPart.Desc` | `ddl` | — |
| `schemamodel.PrimaryKeyPart.Name` | `ddl` | — |
| `schemamodel.PrimaryKeyPart.Prefix` | `ddl` | — |
| `schemamodel.RLSEnabledTable.Comment` | `export` | the comment a shared enablement carries for the HCL and Go writers; no target writes a shared enablement |
| `schemamodel.RLSEnabledTable.Dialects` | `ddl` | — |
| `schemamodel.RLSEnabledTable.Forced` | `comparison` | FORCE is PostgreSQL's, whose switches the row-security owner holds; the dialect-neutral comparison of two shared declarations still compares it |
| `schemamodel.RLSEnabledTable.StructName` | `ddl` | — |
| `schemamodel.RLSEnabledTable.Table` | `ddl` | — |
| `schemamodel.RLSPolicy.Comment` | `comparison` | no target renders a shared row-level security policy: PostgreSQL, SQL Server and ClickHouse read theirs into their owners' models, and every other target names one and skips it; the dialect-neutral comparison of two shared declarations still compares it |
| `schemamodel.RLSPolicy.Dialects` | `ddl` | — |
| `schemamodel.RLSPolicy.Name` | `ddl` | — |
| `schemamodel.RLSPolicy.PolicyFor` | `comparison` | no target renders a shared row-level security policy: PostgreSQL, SQL Server and ClickHouse read theirs into their owners' models, and every other target names one and skips it; the dialect-neutral comparison of two shared declarations still compares it |
| `schemamodel.RLSPolicy.Restrictive` | `comparison` | no target renders a shared policy; the Go and HCL writers carry AS, and the dialect-neutral comparison of two shared declarations still compares it |
| `schemamodel.RLSPolicy.StructName` | `ddl` | — |
| `schemamodel.RLSPolicy.Table` | `ddl` | — |
| `schemamodel.RLSPolicy.ToRoles` | `comparison` | no target renders a shared row-level security policy: PostgreSQL, SQL Server and ClickHouse read theirs into their owners' models, and every other target names one and skips it; the dialect-neutral comparison of two shared declarations still compares it |
| `schemamodel.RLSPolicy.UsingExpression` | `comparison` | no target renders a shared row-level security policy: PostgreSQL, SQL Server and ClickHouse read theirs into their owners' models, and every other target names one and skips it; the dialect-neutral comparison of two shared declarations still compares it |
| `schemamodel.RLSPolicy.WithCheckExpression` | `comparison` | no target renders a shared row-level security policy: PostgreSQL, SQL Server and ClickHouse read theirs into their owners' models, and every other target names one and skips it; the dialect-neutral comparison of two shared declarations still compares it |
| `schemamodel.ReferenceKeys.Constraints` | `derived` | original constraints used to recognize a referenced key hidden by a selector |
| `schemamodel.ReferenceKeys.Fields` | `derived` | original field declarations for referenced primary and unique keys |
| `schemamodel.ReferenceKeys.Indexes` | `derived` | original indexes used to recognize unique keys outside the selection |
| `schemamodel.ReferenceKeys.Tables` | `derived` | original tables used to resolve the owners of referenced keys |
| `schemamodel.Role.BypassRLS` | `ddl` | — |
| `schemamodel.Role.BypassRLSStated` | `ddl` | — |
| `schemamodel.Role.Comment` | `ddl` | — |
| `schemamodel.Role.ConnectionLimit` | `ddl` | — |
| `schemamodel.Role.CreateDB` | `ddl` | — |
| `schemamodel.Role.CreateRole` | `ddl` | — |
| `schemamodel.Role.DatabaseUser` | `ddl` | — |
| `schemamodel.Role.Dialects` | `ddl` | — |
| `schemamodel.Role.Facets` | `ddl` | — |
| `schemamodel.Role.Group` | `ddl` | — |
| `schemamodel.Role.Inherit` | `ddl` | — |
| `schemamodel.Role.Login` | `ddl` | — |
| `schemamodel.Role.LoginName` | `ddl` | — |
| `schemamodel.Role.MemberOf` | `ddl` | — |
| `schemamodel.Role.MemberOfStated` | `comparison` | decides whether a membership the server holds and the declaration leaves out is revoked; a statement names only the memberships |
| `schemamodel.Role.MemberOptions` | `ddl` | — |
| `schemamodel.Role.Name` | `ddl` | — |
| `schemamodel.Role.Password` | `ddl` | — |
| `schemamodel.Role.Replication` | `ddl` | — |
| `schemamodel.Role.StructName` | `source` | the Go struct the declaration was read from; the object's own name is its identity |
| `schemamodel.Role.Superuser` | `ddl` | — |
| `schemamodel.Role.ValidUntil` | `ddl` | — |
| `schemamodel.RoleMembershipOptions.Admin` | `derived` | part of the Role.MemberOptions entry, which the census removes whole |
| `schemamodel.RoleMembershipOptions.Inherit` | `derived` | part of the Role.MemberOptions entry, which the census removes whole |
| `schemamodel.RoleMembershipOptions.Set` | `derived` | part of the Role.MemberOptions entry, which the census removes whole |
| `schemamodel.Schema.Charset` | `ddl` | — |
| `schemamodel.Schema.Collate` | `ddl` | — |
| `schemamodel.Schema.Comment` | `ddl` | — |
| `schemamodel.Schema.Engine` | `ddl` | — |
| `schemamodel.Schema.Facets` | `ddl` | — |
| `schemamodel.Schema.Name` | `ddl` | — |
| `schemamodel.SelfReferencingFK.Deferrable` | `derived` | part of that derived record |
| `schemamodel.SelfReferencingFK.FieldName` | `derived` | part of that derived record |
| `schemamodel.SelfReferencingFK.Foreign` | `derived` | part of that derived record |
| `schemamodel.SelfReferencingFK.ForeignKeyName` | `derived` | part of that derived record |
| `schemamodel.SelfReferencingFK.Initially` | `derived` | part of that derived record |
| `schemamodel.SelfReferencingFK.Match` | `derived` | part of that derived record |
| `schemamodel.SelfReferencingFK.NotEnforced` | `derived` | part of that derived record |
| `schemamodel.SelfReferencingFK.OnDelete` | `derived` | part of that derived record |
| `schemamodel.SelfReferencingFK.OnUpdate` | `derived` | part of that derived record |
| `schemamodel.Sequence.AsType` | `ddl` | — |
| `schemamodel.Sequence.Cache` | `ddl` | — |
| `schemamodel.Sequence.CachePerSession` | `ddl` | — |
| `schemamodel.Sequence.Comment` | `ddl` | — |
| `schemamodel.Sequence.Cycle` | `ddl` | — |
| `schemamodel.Sequence.Dialects` | `ddl` | — |
| `schemamodel.Sequence.Facets` | `ddl` | — |
| `schemamodel.Sequence.IfNotExists` | `ddl` | — |
| `schemamodel.Sequence.Increment` | `ddl` | — |
| `schemamodel.Sequence.MaxValue` | `ddl` | — |
| `schemamodel.Sequence.MinValue` | `ddl` | — |
| `schemamodel.Sequence.Name` | `ddl` | — |
| `schemamodel.Sequence.OwnedBy` | `ddl` | — |
| `schemamodel.Sequence.Schema` | `ddl` | — |
| `schemamodel.Sequence.Start` | `ddl` | — |
| `schemamodel.Sequence.StructName` | `source` | the Go struct the declaration was read from; the object's own name is its identity |
| `schemamodel.Table.APIName` | `export` | the name an exported API document carries when it differs from the database name |
| `schemamodel.Table.APINames` | `export` | the per-format names an exported API document carries, overriding the general one |
| `schemamodel.Table.Assumptions` | `ddl` | — |
| `schemamodel.Table.AssumptionsStated` | `comparison` | an explicit empty set requests removal of existing ASSUME constraints while an omitted set leaves them in place |
| `schemamodel.Table.Checks` | `ddl` | — |
| `schemamodel.Table.Collate` | `ddl` | — |
| `schemamodel.Table.Comment` | `ddl` | — |
| `schemamodel.Table.CustomSQL` | `ddl` | — |
| `schemamodel.Table.DependsOn` | `planning` | an ordering edge the author declares because no foreign key states it; the CREATE TABLE it orders does not mention it |
| `schemamodel.Table.Engine` | `ddl` | — |
| `schemamodel.Table.Facets` | `ddl` | — |
| `schemamodel.Table.Mode` | `ddl` | — |
| `schemamodel.Table.Name` | `ddl` | — |
| `schemamodel.Table.Overrides` | `ddl` | — |
| `schemamodel.Table.PrimaryKey` | `ddl` | — |
| `schemamodel.Table.PrimaryKeyComment` | `ddl` | — |
| `schemamodel.Table.PrimaryKeyDeferrable` | `ddl` | — |
| `schemamodel.Table.PrimaryKeyFacets` | `ddl` | — |
| `schemamodel.Table.PrimaryKeyInclude` | `ddl` | — |
| `schemamodel.Table.PrimaryKeyInitially` | `ddl` | — |
| `schemamodel.Table.PrimaryKeyMethod` | `ddl` | — |
| `schemamodel.Table.PrimaryKeyName` | `ddl` | — |
| `schemamodel.Table.PrimaryKeyParts` | `ddl` | — |
| `schemamodel.Table.PrimaryKeyServerNamed` | `ddl` | — |
| `schemamodel.Table.PrimaryKeyWithoutOverlaps` | `ddl` | — |
| `schemamodel.Table.Projections` | `ddl` | — |
| `schemamodel.Table.ProjectionsStated` | `comparison` | an explicit empty set requests removal of existing projections while an omitted set leaves them in place |
| `schemamodel.Table.RenamedFrom` | `planning` | identifies the existing table to rename in a migration, while a fresh table uses the declared table name |
| `schemamodel.Table.Schema` | `ddl` | — |
| `schemamodel.Table.StructName` | `ddl` | — |
| `schemamodel.TargetNames.GraphQL` | `export` | the name one export format carries, overriding the general one |
| `schemamodel.TargetNames.OpenAPI` | `export` | the name one export format carries, overriding the general one |
| `schemamodel.TargetNames.Protobuf` | `export` | the name one export format carries, overriding the general one |
| `schemamodel.Trigger.Body` | `ddl` | — |
| `schemamodel.Trigger.Comment` | `ddl` | — |
| `schemamodel.Trigger.Dialects` | `ddl` | — |
| `schemamodel.Trigger.Disabled` | `ddl` | — |
| `schemamodel.Trigger.Event` | `ddl` | — |
| `schemamodel.Trigger.ExecuteFunction` | `ddl` | — |
| `schemamodel.Trigger.Facets` | `ddl` | — |
| `schemamodel.Trigger.Follows` | `ddl` | — |
| `schemamodel.Trigger.ForEach` | `ddl` | — |
| `schemamodel.Trigger.FunctionArguments` | `ddl` | — |
| `schemamodel.Trigger.FunctionReference` | `ddl` | — |
| `schemamodel.Trigger.Name` | `ddl` | — |
| `schemamodel.Trigger.NewAlias` | `ddl` | — |
| `schemamodel.Trigger.NewTable` | `ddl` | — |
| `schemamodel.Trigger.OldAlias` | `ddl` | — |
| `schemamodel.Trigger.OldTable` | `ddl` | — |
| `schemamodel.Trigger.SQLMode` | `ddl` | — |
| `schemamodel.Trigger.SourceDefiner` | `planning` | prevents creation under a different account from the one stated in a MySQL SQL source |
| `schemamodel.Trigger.StructName` | `source` | the Go struct the declaration was read from; the object's own name is its identity |
| `schemamodel.Trigger.Table` | `ddl` | — |
| `schemamodel.Trigger.Timing` | `ddl` | — |
| `schemamodel.Trigger.When` | `ddl` | — |
| `schemamodel.Trigger.WhenUnread` | `comparison` | a read that could not report the WHEN condition says so; the comparison leaves the condition uncompared and the planner refuses to write the trigger, so no statement carries it |
| `schemamodel.View.Attributes` | `ddl` | — |
| `schemamodel.View.Body` | `ddl` | — |
| `schemamodel.View.Comment` | `ddl` | — |
| `schemamodel.View.DependsOn` | `planning` | an ordering edge the author declares because the view's body does not reveal it; the CREATE VIEW it orders does not mention it |
| `schemamodel.View.Dialects` | `ddl` | — |
| `schemamodel.View.Facets` | `ddl` | — |
| `schemamodel.View.LocalCheck` | `ddl` | — |
| `schemamodel.View.Name` | `ddl` | — |
| `schemamodel.View.Options` | `ddl` | — |
| `schemamodel.View.Owner` | `ddl` | — |
| `schemamodel.View.Security` | `ddl` | — |
| `schemamodel.View.SourceDefiner` | `planning` | prevents creation under a different account from the one stated in a MySQL SQL source |
| `schemamodel.View.StructName` | `source` | the Go struct the declaration was read from; the object's own name is its identity |
| `schemamodel.View.WithCheck` | `ddl` | — |
| `sqlitetable.DesiredTable.Options` | `ddl` | — |
| `sqlitetable.DesiredVirtual.Virtual` | `ddl` | — |
| `sqlitetable.Options.Strict` | `ddl` | — |
| `sqlitetable.Options.WithoutRowID` | `ddl` | — |
| `sqlitetable.Virtual.Arguments` | `ddl` | — |
| `sqlitetable.Virtual.Module` | `ddl` | — |
| `synonym.DesiredSynonym.Comment` | `ddl` | — |
| `synonym.DesiredSynonym.StructName` | `source` | the Go struct the declaration was read from; the alias is its identity |
| `synonym.DesiredSynonym.Synonym` | `ddl` | — |
| `synonym.Synonym.Name` | `ddl` | — |
| `synonym.Synonym.Schema` | `ddl` | — |
| `synonym.Synonym.Target` | `ddl` | — |
| `tsschema.DesiredContinuousAggregate.Body` | `ddl` | — |
| `tsschema.DesiredContinuousAggregate.Comment` | `ddl` | — |
| `tsschema.DesiredContinuousAggregate.MaterializedOnly` | `ddl` | — |
| `tsschema.DesiredContinuousAggregate.Normalized` | `comparison` | a connected server's rewrite of the declared body, attached before a live comparison; a statement writes the body as declared |
| `tsschema.DesiredContinuousAggregate.StructName` | `source` | the Go struct the declaration was read from; the aggregate's schema and name are its identity |
| `tsschema.DesiredHypertable.ChunkInterval` | `ddl` | — |
| `tsschema.DesiredHypertable.Column` | `ddl` | — |
| `tsschema.DesiredHypertable.Comment` | `ddl` | — |
| `tsschema.DesiredHypertable.IfNotExists` | `ddl` | — |
| `tsschema.NormalizedBody.Body` | `comparison` | the server's spelling of a declared body, compared with the catalog definition and never rendered |
<!-- END GENERATED FIELD DISPOSITIONS -->
