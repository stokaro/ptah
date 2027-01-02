package builtin_test

import (
	"fmt"
	"reflect"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chcollection"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chprofile"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/cockroachdb/crdbast"
	"ptah.run/dialect/cockroachdb/crdbdiff"
	"ptah.run/dialect/cockroachdb/crdbschema"
	"ptah.run/dialect/mssql/mssqlast"
	"ptah.run/dialect/mssql/mssqldiff"
	"ptah.run/dialect/mssql/mssqlproperty"
	"ptah.run/dialect/mssql/mssqlschema"
	"ptah.run/dialect/mysql/mysqlast"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/dialect/mysql/mysqlsecondary"
	"ptah.run/dialect/postgres/pgrole"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/dialect/timescaledb/tsast"
	"ptah.run/dialect/timescaledb/tsdiff"
	"ptah.run/dialect/timescaledb/tsschema"
	"ptah.run/engine/builtin"
	"ptah.run/engine/builtin/internal/dialects/clickhouse"
	"ptah.run/feature/oratype"
	"ptah.run/feature/pgaggregate"
	"ptah.run/feature/pgdefaultprivilege"
	"ptah.run/feature/pgextension"
	"ptah.run/feature/pgpolicy"
	"ptah.run/feature/pgpublication"
	"ptah.run/feature/pgtype"
	"ptah.run/feature/synonym"
	"ptah.run/internal/astrouteguard"
)

type extensionFixture struct {
	payload ast.ExtensionPayload
	wantSQL string
}

func clickhouseTTLFixture() extensionFixture {
	before := &chschema.ObservedTable{Engine: "MergeTree", OrderBy: "tuple()", TTL: "created_at + INTERVAL 1 DAY"}
	after := before.Desired()
	after.TTL.Value = ""
	return extensionFixture{payload: &chast.AlterStorage{Change: chdiff.Table{Before: before, After: after}}, wantSQL: "ALTER TABLE `items` REMOVE TTL;\n"}
}

// cockroachDBRowTTLFixture drops one parameter and changes the expression, so
// the fixture lowers to both statements a row-level TTL change can need. The
// header and the closing blank line are what the PostgreSQL-family renderer
// writes around every ALTER TABLE.
func cockroachDBRowTTLFixture() extensionFixture {
	change := crdbdiff.RowTTL{
		Before: &crdbschema.ObservedRowTTL{Policy: crdbschema.Policy{ExpirationExpression: "expires_at", JobCron: "@daily"}},
		After:  &crdbschema.DesiredRowTTL{Policy: crdbschema.Policy{ExpirationExpression: "expires_at + INTERVAL '1 day'"}},
	}
	return extensionFixture{payload: &crdbast.AlterRowTTL{Change: change},
		wantSQL: "ALTER TABLE \"items\" SET (ttl_expiration_expression = 'expires_at + INTERVAL ''1 day''');\n" +
			"ALTER TABLE \"items\" RESET (ttl_job_cron);\n\n"}
}

func clickhouseIndexFixture() extensionFixture {
	return extensionFixture{payload: &chast.AddSkippingIndex{Name: "idx_c", Expression: "c"}, wantSQL: "ALTER TABLE `items` ADD INDEX `idx_c` c TYPE minmax GRANULARITY 1;\n"}
}

func clickhouseDropIndexFixture() extensionFixture {
	return extensionFixture{payload: &chast.DropSkippingIndex{Name: "idx_c"}, wantSQL: "ALTER TABLE `items` DROP INDEX `idx_c`;\n"}
}

func clickhouseRefreshFixture() extensionFixture {
	return extensionFixture{payload: &chast.ModifyRefresh{Schedule: chschema.Schedule{Mode: "EVERY", Interval: "1 HOUR"}}, wantSQL: "ALTER TABLE `items` MODIFY REFRESH EVERY 1 HOUR;\n"}
}

func clickhouseViewSecurityFixture() extensionFixture {
	return extensionFixture{payload: &chast.ModifyViewSecurity{Security: chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "bob"}}, wantSQL: "ALTER TABLE `items` MODIFY DEFINER = `bob` SQL SECURITY DEFINER;\n"}
}

func clickhouseViewSecurityProbeFixture() extensionFixture {
	return extensionFixture{payload: &chast.ProbeViewSecurity{Database: "app", Security: chschema.ViewSecurity{Mode: chschema.SecurityNone}},
		wantSQL: "CREATE VIEW IF NOT EXISTS `app`.`_ptah_view_security_probe` SQL SECURITY NONE AS SELECT 1 AS probe;\n" +
			"DROP VIEW IF EXISTS `app`.`_ptah_view_security_probe`;\n"}
}

// clickhouseColumnStorageFixture sets a codec and a TTL, and names the type
// the TTL statement needs.
func clickhouseColumnStorageFixture() extensionFixture {
	return extensionFixture{payload: &chast.ModifyColumnStorage{Column: "c", Type: "Int32", Change: chdiff.Column{
		Before: chdiff.ColumnClauses{Codec: "ZSTD(1)"}, After: chdiff.ColumnClauses{Codec: "LZ4", TTL: "d + INTERVAL 1 DAY"},
	}}, wantSQL: "ALTER TABLE `items` MODIFY COLUMN `c` CODEC(LZ4);\nALTER TABLE `items` MODIFY COLUMN `c` Int32 TTL d + INTERVAL 1 DAY;\n"}
}

func clickhouseRowPolicyFixture() extensionFixture {
	filter := "tenant = 1"
	return extensionFixture{payload: &chast.RowPolicy{Database: "app", Table: "orders", Name: "tenant", Change: *chdiff.NewRowPolicy(nil,
		&chschema.DesiredRowPolicy{Filter: &filter, Composition: chschema.Restrictive, Roles: chschema.RoleSelection{All: true, Except: []string{"admin"}}})},
		wantSQL: "CREATE ROW POLICY `tenant` ON `app`.`orders` USING (tenant = 1) AS RESTRICTIVE TO ALL EXCEPT `admin`;\n"}
}

func clickhouseRowPolicyCommandFixture() extensionFixture {
	return extensionFixture{payload: &chast.RowPolicyCommand{Action: "ALTER", Database: "app", Table: "orders", Name: "tenant",
		Values: &chschema.DesiredRowPolicy{Roles: chschema.RoleSelection{Names: []string{"reader"}}}, RolesSet: true},
		wantSQL: "ALTER ROW POLICY `tenant` ON `app`.`orders` TO `reader`;\n"}
}

func clickhouseWorkloadEntityFixture() extensionFixture {
	return extensionFixture{payload: &chast.WorkloadEntity{Name: "team", Change: chdiff.WorkloadEntity{
		Before: &chschema.ObservedWorkloadEntity{WorkloadEntity: chschema.WorkloadEntity{Workload: &chschema.Workload{Parent: "all"}}},
		After: &chschema.DesiredWorkloadEntity{WorkloadEntity: chschema.WorkloadEntity{Workload: &chschema.Workload{Parent: "all",
			Settings: []chschema.WorkloadSetting{{Name: "weight", Value: "2"}, {Name: "max_io_requests", Value: "10", Resource: "io"}}}}},
	}}, wantSQL: "CREATE OR REPLACE WORKLOAD team IN all SETTINGS weight = 2, max_io_requests = 10 FOR io;\n"}
}

func clickhouseSettingsProfileFixture() extensionFixture {
	return extensionFixture{payload: &chprofile.Operation{Name: "analyst", Change: chprofile.Change{
		Before: &chprofile.Observed{Definition: chprofile.Definition{Settings: []chprofile.Setting{{Name: "max_threads", Value: "4"}}}},
		After: &chprofile.Desired{Definition: chprofile.Definition{Inherit: []string{"default"}, To: chschema.RoleSelection{All: true, Except: []string{"admin"}},
			Settings: []chprofile.Setting{{Name: "max_threads", Value: "8", Max: "16", Writability: chprofile.Const}}}},
	}}, wantSQL: "ALTER SETTINGS PROFILE analyst SETTINGS INHERIT default, max_threads = 8 MAX 16 CONST TO ALL EXCEPT admin;\n"}
}

func clickhouseNamedCollectionFixture() extensionFixture {
	return extensionFixture{payload: &chcollection.Operation{Name: "source", Change: chcollection.Change{
		Before: &chcollection.Observed{Items: []chcollection.Held{{Key: "host"}, {Key: "port"}}}, Set: []string{"password"}, Delete: []string{"port"},
		After: &chcollection.Desired{Items: []chcollection.Item{{Key: "host"}, {Key: "password", Overridable: new(false)}}},
	}}, wantSQL: "ALTER NAMED COLLECTION source SET password = $PTAH_SECRET_COLLECTION_SOURCE_PASSWORD NOT OVERRIDABLE DELETE port;\n"}
}

// authoredCommandFixtures are the statements of a migration file that Ptah reads
// and never plans, so nothing renders them.
func authoredCommandFixtures() []extensionFixture {
	return []extensionFixture{
		{payload: &chprofile.Command{Name: "analyst", Drop: true}},
		{payload: &chcollection.Command{Name: "source", Set: []string{"host"}, Delete: []string{"port"}}},
		{payload: &pgaggregate.Command{Schema: "app", Name: "sumsq", Arguments: "float8", Drop: true}},
	}
}

func hypertableFixture() extensionFixture {
	return extensionFixture{payload: &tsast.CreateHypertable{Table: "items", Hypertable: tsschema.DesiredHypertable{Column: "ts", ChunkInterval: "1 day"}},
		wantSQL: "SELECT create_hypertable('\"items\"', by_range('ts', INTERVAL '1 day'), create_default_indexes => FALSE);\n"}
}

func continuousAggregateFixture() extensionFixture {
	return extensionFixture{payload: &tsast.ContinuousAggregate{Schema: "app", Name: "hourly",
		Change: tsdiff.ContinuousAggregate{After: &tsschema.DesiredContinuousAggregate{Body: "SELECT 1"}}},
		wantSQL: "CREATE MATERIALIZED VIEW \"app\".\"hourly\" WITH (timescaledb.continuous) AS\nSELECT 1\nWITH NO DATA\n;\n"}
}

// mysqlReplaceIndexFixture replaces an index for its block size with the
// table copy MySQL needs to store it. The MySQL-family renderer writes its
// header and closing blank line around every ALTER TABLE.
func mysqlReplaceIndexFixture() extensionFixture {
	return extensionFixture{payload: &mysqlast.ReplaceIndex{Index: mysqlast.Index{Name: "k", Parts: []mysqlast.IndexPart{{Column: "a"}}, KeyBlockSize: 8},
		TableCopy: true}, wantSQL: "ALTER TABLE `items` DROP INDEX `k`, ADD INDEX `k` (`a`) KEY_BLOCK_SIZE=8, ALGORITHM=COPY;\n\n"}
}

// mysqlAddPartitionFixture adds a RANGE partition after the last one.
func mysqlAddPartitionFixture() extensionFixture {
	partitioning := mysqlschema.Partitioning{Method: mysqlschema.PartitionRange, Expr: "id",
		Partitions: []mysqlschema.PartitionDefinition{{Name: "p0", Values: "10"}, {Name: "p1", Values: "20"}}}
	return extensionFixture{payload: &mysqlast.AlterPartitioning{Action: mysqlast.AddPartition, Partitioning: &partitioning,
		Partitions: []mysqlschema.PartitionDefinition{{Name: "p1", Values: "20"}}},
		wantSQL: "ALTER TABLE `items` ADD PARTITION (PARTITION `p1` VALUES LESS THAN (20));\n\n"}
}

// mysqlSecondaryEngineFixture names a table's secondary engine, which no
// other MySQL-family engine has.
func mysqlSecondaryEngineFixture() extensionFixture {
	return extensionFixture{payload: &mysqlsecondary.SetEngine{Engine: "RAPID"}, wantSQL: "ALTER TABLE `items` SECONDARY_ENGINE = RAPID;\n\n"}
}

// partitionMoveFixture attaches a table to a parent under the bound the
// declaration gives it, the second statement of a partition move.
func partitionMoveFixture() extensionFixture {
	return extensionFixture{payload: &pgtable.MovePartition{Step: pgtable.PartitionAttach, Change: pgtable.PartitionMemberChange{
		After: &pgtable.DesiredPartitionMember{PartitionMember: pgtable.PartitionMember{Parent: "events", Bound: "DEFAULT"}}}},
		wantSQL: "ALTER TABLE \"events\" ATTACH PARTITION \"items\" DEFAULT;\n"}
}

func allExtensionFixtures() []extensionFixture {
	return append(authoredCommandFixtures(), []extensionFixture{exclusionFixture(), {payload: &pgtable.ReplaceDeleteColumns{Name: "fk_parent", Columns: []string{"parent_id"}, ForeignTable: "parents", ForeignColumns: []string{"id"}, OnDelete: "SET NULL", DeleteColumns: []string{"parent_id"}}}, {payload: &pgtable.AlterPersistence{Change: pgtable.PersistenceChange{After: &pgtable.DesiredPersistence{Unlogged: true}}}}, partitionMoveFixture(), mysqlReplaceIndexFixture(), mysqlAddPartitionFixture(), mysqlSecondaryEngineFixture(), clickhouseTTLFixture(), clickhouseIndexFixture(), clickhouseDropIndexFixture(), clickhouseRefreshFixture(), clickhouseViewSecurityFixture(), clickhouseViewSecurityProbeFixture(), clickhouseColumnStorageFixture(), clickhouseRowPolicyFixture(), clickhouseRowPolicyCommandFixture(), clickhouseWorkloadEntityFixture(), clickhouseSettingsProfileFixture(), clickhouseNamedCollectionFixture(), cockroachDBRowTTLFixture(),
		hypertableFixture(), continuousAggregateFixture(), policyFixture(), policyCommentFixture(), tableStateFixture(), securityPolicyFixture(), extendedPropertyFixture(), synonymFixture(),
		defaultPrivilegeFixture(), pgExtensionFixture(), pgExtensionCommentFixture(), pgAggregateFixture(), pgPublicationFixture(), pgTypeCreateDomainFixture(), pgTypeAlterDomainFixture(), pgTypeCreateCompositeFixture(),
		pgTypeAlterCompositeFixture(), pgTypeCreateRangeFixture(), pgTypeDropFixture(), pgTypeCommentFixture(),
		oraTypeCreateDomainFixture(), oraTypeReplaceObjectTypeFixture(), oraTypeDropFixture(), roleSettingsFixture(),
	}...)
}

// roleSettingsFixture sets one setting of a quoted role and resets another,
// so the fixture renders both statements a role settings change can need.
func roleSettingsFixture() extensionFixture {
	return extensionFixture{payload: &pgrole.AlterSettings{Role: `App "Reader"`, Change: pgrole.SettingsChange{Settings: []pgrole.SettingChange{
		{Name: "app.tenant", Before: new("acme")},
		{Name: "statement_timeout", Before: new("1min"), After: new("'30s'")},
	}}}, wantSQL: "ALTER ROLE \"App \"\"Reader\"\"\" RESET \"app\".\"tenant\";\nALTER ROLE \"App \"\"Reader\"\"\" SET \"statement_timeout\" = '30s';\n"}
}

// oraTypeCreateDomainFixture creates an Oracle domain with every clause.
func oraTypeCreateDomainFixture() extensionFixture {
	return extensionFixture{payload: &oratype.CreateDomain{Target: oratype.Target{Kind: oratype.DomainKind, Name: "email_d"},
		BaseType: "VARCHAR2(255)", NotNull: true, Default: "it's", Check: "VALUE <> 'x'", Comment: "mail"},
		wantSQL: "-- mail\nCREATE DOMAIN IF NOT EXISTS email_d AS VARCHAR2(255) NOT NULL DEFAULT 'it''s' CHECK (VALUE <> 'x');\n"}
}

// oraTypeReplaceObjectTypeFixture replaces an Oracle object type.
func oraTypeReplaceObjectTypeFixture() extensionFixture {
	return extensionFixture{payload: &oratype.ReplaceObjectType{Target: oratype.Target{Kind: oratype.ObjectTypeKind, Schema: "app", Name: "addr_t"},
		Attributes: []oratype.Attribute{{Name: "street", Type: "VARCHAR2(80)"}, {Name: "zip", Type: "NUMBER(10,2)"}}, Replaces: true},
		wantSQL: "CREATE OR REPLACE TYPE app.addr_t AS OBJECT (street VARCHAR2(80), zip NUMBER(10,2));\n"}
}

// oraTypeDropFixture drops an Oracle domain.
func oraTypeDropFixture() extensionFixture {
	return extensionFixture{payload: &oratype.Drop{Target: oratype.Target{Kind: oratype.DomainKind, Name: "email_d"}},
		wantSQL: "DROP DOMAIN email_d;\n"}
}

// synonymFixture names a table in another schema on either target.
func synonymFixture() extensionFixture {
	return extensionFixture{payload: &synonym.Operation{Action: synonym.Create, Synonym: synonym.DesiredSynonym{
		Synonym: synonym.Synonym{Schema: "app", Name: "orders", Target: "sales.orders"},
	}}, wantSQL: "CREATE SYNONYM [app].[orders] FOR [sales].[orders];\n"}
}

// extendedPropertyFixture adds a property to a column.
func extendedPropertyFixture() extensionFixture {
	return extensionFixture{payload: &mssqlproperty.Operation{Action: mssqlproperty.Add, Property: mssqlproperty.DesiredProperty{
		Property: mssqlproperty.Property{Schema: "app", Table: "orders", Column: "id", Name: "ptah_note", Value: "key"},
	}}, wantSQL: "EXEC sp_addextendedproperty @name = N'ptah_note', @value = N'key', @level0type = N'SCHEMA', @level0name = N'app', " +
		"@level1type = N'TABLE', @level1name = N'orders', @level2type = N'COLUMN', @level2name = N'id';\n"}
}

func securityPolicyFixture() extensionFixture {
	tenant, orders := mssqlschema.ObjectName{Schema: "rls", Name: "fn_tenant"}, mssqlschema.ObjectName{Schema: "app", Name: "orders"}
	return extensionFixture{payload: &mssqlast.SecurityPolicy{Schema: "rls", Name: "tenancy", Change: mssqldiff.SecurityPolicy{
		After: &mssqlschema.DesiredSecurityPolicy{Predicates: []mssqlschema.Predicate{
			{Type: mssqlschema.Filter, Function: tenant, Arguments: []string{"tenant_id"}, Table: orders},
			{Type: mssqlschema.Block, Function: tenant, Arguments: []string{"tenant_id"}, Table: orders, Operation: mssqlschema.AfterInsert},
		}},
		Access: schemaext.AccessEffect{Access: schemaext.AccessNarrows, Reason: "the policy starts filtering reads or blocking writes on its tables"}}},
		wantSQL: "CREATE SECURITY POLICY [rls].[tenancy]\n" +
			"    ADD BLOCK PREDICATE [rls].[fn_tenant](tenant_id) ON [app].[orders] AFTER INSERT,\n" +
			"    ADD FILTER PREDICATE [rls].[fn_tenant](tenant_id) ON [app].[orders]\n" +
			"    WITH (STATE = ON, SCHEMABINDING = ON);\n"}
}

func policyFixture() extensionFixture {
	using := "tenant_id = 1"
	return extensionFixture{payload: &pgpolicy.PolicyOperation{Schema: "app", Table: "orders", Name: "tenant", Change: pgpolicy.PolicyChange{
		After: &pgpolicy.DesiredPolicy{Command: pgpolicy.CommandSelect, Roles: []pgpolicy.RoleSelector{{Name: "reader"}, {Keyword: pgpolicy.CurrentUser}},
			Using: &using, Composition: pgpolicy.Restrictive},
		Access: schemaext.AccessEffect{Access: schemaext.AccessNarrows, Reason: "a restrictive policy can hide rows from the roles it names"}}},
		wantSQL: "CREATE POLICY \"tenant\" ON \"app\".\"orders\" AS RESTRICTIVE FOR SELECT TO CURRENT_USER, \"reader\"\n    USING (tenant_id = 1)\n;\n"}
}

func policyCommentFixture() extensionFixture {
	return extensionFixture{payload: &pgpolicy.PolicyCommentOperation{Schema: "app", Table: "orders", Name: "tenant", Comment: "it's tenants"},
		wantSQL: "COMMENT ON POLICY \"tenant\" ON \"app\".\"orders\" IS 'it''s tenants';\n"}
}

func tableStateFixture() extensionFixture {
	return extensionFixture{payload: &pgpolicy.TableStateOperation{Schema: "app", Table: "orders", Change: pgpolicy.TableStateChange{
		Before: &pgpolicy.ObservedTableState{Forced: true}, After: &pgpolicy.DesiredTableState{Enabled: true},
		Access: schemaext.AccessEffect{Access: schemaext.AccessNarrows, Reason: "enabling row security hides every row no policy admits"}}},
		wantSQL: "ALTER TABLE \"app\".\"orders\" ENABLE ROW LEVEL SECURITY;\nALTER TABLE \"app\".\"orders\" NO FORCE ROW LEVEL SECURITY;\n"}
}

func pgExtensionFixture() extensionFixture {
	return extensionFixture{payload: &pgextension.Operation{Name: "postgis", Action: pgextension.Create, Version: "3.0", IfNotExists: true},
		wantSQL: "CREATE EXTENSION IF NOT EXISTS \"postgis\" VERSION '3.0';\n"}
}

func pgAggregateFixture() extensionFixture {
	return extensionFixture{payload: &pgaggregate.Operation{Action: pgaggregate.Create, Schema: "app", Name: "sumsq", Commented: true,
		Aggregate: pgaggregate.Desired{Comment: "sum of squares", Definition: pgaggregate.Definition{
			Arguments: "double precision", StateFunc: "app.add_square", StateType: "double precision", InitialValue: new("0"),
		}}},
		wantSQL: "CREATE AGGREGATE \"app\".\"sumsq\"(double precision) (\n  SFUNC = \"app\".\"add_square\",\n  STYPE = double precision,\n  INITCOND = '0'\n);\n" +
			"COMMENT ON AGGREGATE \"app\".\"sumsq\"(double precision) IS 'sum of squares';\n"}
}

func pgPublicationFixture() extensionFixture {
	return extensionFixture{payload: &pgpublication.Operation{Name: "Orders Feed", Action: pgpublication.Create,
		Tables: []pgpublication.Member{{Schema: "public", Table: "orders"}}, Publish: []string{"insert"}},
		wantSQL: "CREATE PUBLICATION \"Orders Feed\" FOR TABLE ONLY \"public\".\"orders\" WITH (publish = 'insert');\n"}
}

func pgExtensionCommentFixture() extensionFixture {
	return extensionFixture{payload: &pgextension.CommentOperation{Name: "postgis", Comment: "it's geography"},
		wantSQL: "COMMENT ON EXTENSION \"postgis\" IS 'it''s geography';\n"}
}

func pgTypeCreateDomainFixture() extensionFixture {
	return extensionFixture{payload: &pgtype.CreateDomain{Target: pgtype.Target{Kind: pgtype.DomainKind, Schema: "app", Name: "qty"},
		BaseType: "integer", NotNull: true, Default: "7", Checks: []pgtype.DomainCheck{{Expression: "VALUE > 0"}}},
		wantSQL: "CREATE DOMAIN \"app\".\"qty\" AS integer NOT NULL DEFAULT 7 CHECK (VALUE > 0);\n"}
}

func pgTypeAlterDomainFixture() extensionFixture {
	return extensionFixture{payload: &pgtype.AlterDomain{Target: pgtype.Target{Kind: pgtype.DomainKind, Schema: "app", Name: "qty"},
		DropChecks: []string{"qty_check"}, AddChecks: []pgtype.DomainCheck{{Expression: "VALUE > 1"}}},
		wantSQL: "ALTER DOMAIN \"app\".\"qty\" DROP CONSTRAINT \"qty_check\";\nALTER DOMAIN \"app\".\"qty\" ADD CHECK (VALUE > 1);\n"}
}

func pgTypeCreateCompositeFixture() extensionFixture {
	return extensionFixture{payload: &pgtype.CreateComposite{Target: pgtype.Target{Kind: pgtype.CompositeKind, Name: "addr"},
		Attributes: []pgtype.Attribute{{Name: "city", Type: "text"}}},
		wantSQL: "CREATE TYPE \"addr\" AS (\"city\" text);\n"}
}

func pgTypeAlterCompositeFixture() extensionFixture {
	return extensionFixture{payload: &pgtype.AlterComposite{Target: pgtype.Target{Kind: pgtype.CompositeKind, Name: "addr"},
		Add: []pgtype.Attribute{{Name: "zip", Type: "text"}}},
		wantSQL: "ALTER TYPE \"addr\" ADD ATTRIBUTE \"zip\" text;\n"}
}

func pgTypeCreateRangeFixture() extensionFixture {
	return extensionFixture{payload: &pgtype.CreateRange{Target: pgtype.Target{Kind: pgtype.RangeKind, Name: "fr"}, Subtype: "float8",
		SubtypeDiff: "float8mi"},
		wantSQL: "CREATE TYPE \"fr\" AS RANGE (SUBTYPE = float8, SUBTYPE_DIFF = float8mi);\n"}
}

func pgTypeDropFixture() extensionFixture {
	return extensionFixture{payload: &pgtype.Drop{Target: pgtype.Target{Kind: pgtype.DomainKind, Schema: "app", Name: "qty"}, IfExists: true, Cascade: true},
		wantSQL: "DROP DOMAIN IF EXISTS \"app\".\"qty\" CASCADE;\n"}
}

func pgTypeCommentFixture() extensionFixture {
	return extensionFixture{payload: &pgtype.Comment{Target: pgtype.Target{Kind: pgtype.RangeKind, Name: "fr"}, Comment: "it's a range"},
		wantSQL: "COMMENT ON TYPE \"fr\" IS 'it''s a range';\n"}
}

// The source inventory is independent of both owner registration and fixtures.
// Moving a concrete node out of core cannot remove its routing evidence: every
// payload a departed node kind names is in the inventory, every payload in the
// inventory has a fixture, and TestExtensionPayloads_RouteThroughTheBundledRuntime
// drives each fixture through the runtime's codecs and renderers.
func TestExtensionPayloads_CoverSourceTypes(t *testing.T) {
	c := qt.New(t)
	root, err := astrouteguard.ModuleRoot()
	c.Assert(err, qt.IsNil)
	kinds, err := astrouteguard.ExtensionKinds(root)
	c.Assert(err, qt.IsNil)
	nodes, err := astrouteguard.NodeKinds(root)
	c.Assert(err, qt.IsNil)
	var source, fixtures []string
	for _, kind := range kinds {
		source = append(source, kind.String())
	}
	for _, fixture := range allExtensionFixtures() {
		payloadType := reflect.TypeOf(fixture.payload).Elem()
		fixtures = append(fixtures, payloadType.PkgPath()+"."+payloadType.Name())
	}
	slices.Sort(fixtures)

	// A departure can merge engine-specific statements into a common AST node.
	// Check that successor against the independent core node inventory too.
	successorSources := slices.Clone(source)
	for _, node := range nodes {
		successorSources = append(successorSources, "ptah.run/core/ast."+node.Name)
	}
	for _, successor := range astrouteguard.Account(astrouteguard.Baseline(), astrouteguard.Departures(), nodes).Successors() {
		c.Assert(successorSources, qt.Contains, successor.String())
	}
	c.Assert(fixtures, qt.DeepEquals, source)
}

func TestExtensionPayloads_AllEntryPoints(t *testing.T) {
	for _, fixture := range allExtensionFixtures() {
		for _, dialect := range renderedDialects() {
			t.Run(dialect+"/"+string(fixture.payload.Kind()), func(t *testing.T) {
				c := qt.New(t)
				fragment := &ast.ExtensionAlterOperation{Payload: fixture.payload}
				parent := &ast.AlterTableNode{Name: "items", Operations: []ast.AlterOperation{fragment}}
				nodes := []ast.Node{fragment, parent, &ast.ExtensionStatement{Payload: fixture.payload}}
				for _, node := range nodes {
					visited := visitAnswer(c, dialect, node)
					c.Assert(renderAnswer(c, dialect, node), qt.DeepEquals, visited)
					c.Assert(renderSQLAnswer(dialect, node), qt.DeepEquals, visited)
				}
			})
		}
	}
}

func TestClickHouseExtensionOwnerRendersAndNonownersRefuse(t *testing.T) {
	for _, fixture := range []extensionFixture{clickhouseTTLFixture(), clickhouseIndexFixture()} {
		for _, dialect := range renderedDialects() {
			t.Run(dialect+"/"+string(fixture.payload.Kind()), func(t *testing.T) {
				c := qt.New(t)
				parent := &ast.AlterTableNode{Name: "items", Operations: []ast.AlterOperation{&ast.ExtensionAlterOperation{Payload: fixture.payload}}}
				answer := renderSQLAnswer(dialect, parent)
				c.Assert(answer, qt.DeepEquals, visitAnswer(c, dialect, parent))
				c.Assert(answer, qt.DeepEquals, renderAnswer(c, dialect, parent))
			})
		}
		c := qt.New(t)
		sql, err := builtin.RenderSQL("clickhouse", &ast.AlterTableNode{Name: "items", Operations: []ast.AlterOperation{&ast.ExtensionAlterOperation{Payload: fixture.payload}}})
		c.Assert(err, qt.IsNil)
		c.Assert(sql, qt.Equals, fixture.wantSQL)
		for _, dialect := range []string{"postgres", "mysql", "sqlite", "sqlserver", "oracle"} {
			sql, err := builtin.RenderSQL(dialect, &ast.AlterTableNode{Name: "items", Operations: []ast.AlterOperation{&ast.ExtensionAlterOperation{Payload: fixture.payload}}})
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(sql, qt.Equals, "")
		}
	}
}

// TestMySQLExtensionOwnerRendersAndNonownersRefuse renders the index
// replacement on both MySQL-family targets and refuses it, without partial
// SQL, on every other target, and on its own targets outside an ALTER TABLE.
func TestMySQLExtensionOwnerRendersAndNonownersRefuse(t *testing.T) {
	fixture := mysqlReplaceIndexFixture()
	parent := func() *ast.AlterTableNode {
		return &ast.AlterTableNode{Name: "items", Operations: []ast.AlterOperation{&ast.ExtensionAlterOperation{Payload: fixture.payload}}}
	}
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			sql, err := builtin.RenderSQL(dialect, parent())
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, fixture.wantSQL)
			sql, err = builtin.RenderSQL(dialect, &ast.ExtensionStatement{Payload: fixture.payload})
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(sql, qt.Equals, "")
		})
	}
	for _, dialect := range []string{"postgres", "cockroachdb", "yugabytedb", "sqlite", "sqlserver", "oracle", "clickhouse"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			sql, err := builtin.RenderSQL(dialect, parent())
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(fmt.Sprint(err), qt.Contains, string(mysqlast.ReplaceIndexKind))
			c.Assert(sql, qt.Equals, "")
		})
	}
}

// TestCockroachDBExtensionOwnerRendersAndNonownersRefuse renders the row-level
// TTL operation on its owner and refuses it, without partial SQL, on every
// other target, the PostgreSQL-wire ones that share its renderer included.
func TestCockroachDBExtensionOwnerRendersAndNonownersRefuse(t *testing.T) {
	fixture := cockroachDBRowTTLFixture()
	parent := func() *ast.AlterTableNode {
		return &ast.AlterTableNode{Name: "items", Operations: []ast.AlterOperation{&ast.ExtensionAlterOperation{Payload: fixture.payload}}}
	}
	t.Run("owner", func(t *testing.T) {
		c := qt.New(t)
		sql, err := builtin.RenderSQL("cockroachdb", parent())
		c.Assert(err, qt.IsNil)
		c.Assert(sql, qt.Equals, fixture.wantSQL)
	})
	for _, dialect := range []string{"postgres", "yugabytedb", "mysql", "sqlite", "sqlserver", "oracle", "clickhouse"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			sql, err := builtin.RenderSQL(dialect, parent())
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(fmt.Sprint(err), qt.Contains, string(crdbast.AlterRowTTLKind))
			c.Assert(sql, qt.Equals, "")
		})
	}
}

// TestSQLServerExtensionOwnerRendersAndNonownersRefuse renders the security
// policy operation on SQL Server and refuses it, without partial SQL, on every
// other target, and as an ALTER TABLE operation on SQL Server too, since a
// policy belongs to its schema rather than to a table.
func TestSQLServerExtensionOwnerRendersAndNonownersRefuse(t *testing.T) {
	fixture := securityPolicyFixture()
	t.Run("owner", func(t *testing.T) {
		c := qt.New(t)
		sql, err := builtin.RenderSQL("sqlserver", &ast.ExtensionStatement{Payload: fixture.payload})
		c.Assert(err, qt.IsNil)
		c.Assert(sql, qt.Equals, fixture.wantSQL)
	})
	t.Run("owner, inside ALTER TABLE", func(t *testing.T) {
		c := qt.New(t)
		sql, err := builtin.RenderSQL("sqlserver", &ast.AlterTableNode{Name: "orders",
			Operations: []ast.AlterOperation{&ast.ExtensionAlterOperation{Payload: fixture.payload}}})
		c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
		c.Assert(sql, qt.Equals, "")
	})
	for _, dialect := range []string{"postgres", "cockroachdb", "yugabytedb", "mysql", "mariadb", "sqlite", "oracle", "clickhouse"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			sql, err := builtin.RenderSQL(dialect, &ast.ExtensionStatement{Payload: fixture.payload})
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(fmt.Sprint(err), qt.Contains, string(mssqlast.SecurityPolicyKind))
			c.Assert(sql, qt.Equals, "")
		})
	}
}

// TestTimescaleExtensionOwnerRendersAndNonownersRefuse pins the composition of
// the TimescaleDB owner: every PostgreSQL-family target renders its payloads
// where the capability is present and writes the skip line where it is not,
// and every other target refuses them through the common boundary.
func TestTimescaleExtensionOwnerRendersAndNonownersRefuse(t *testing.T) {
	for _, fixture := range []extensionFixture{hypertableFixture(), continuousAggregateFixture()} {
		t.Run(string(fixture.payload.Kind()), func(t *testing.T) {
			c := qt.New(t)
			node := &ast.ExtensionStatement{Payload: fixture.payload}
			caps := capability.Postgres17().With(capability.Hypertables, true).With(capability.ContinuousAggregates, true)
			for _, dialect := range []string{"postgres", "cockroachdb", "yugabytedb"} {
				sql, err := builtin.RenderSQLWithCapabilities(dialect, caps, node)
				c.Assert(err, qt.IsNil)
				c.Assert(sql, qt.Equals, fixture.wantSQL)
			}
			sql, err := builtin.RenderSQL("postgres", node)
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Matches, `-- POSTGRES: (hypertable items|continuous aggregate hourly) is not supported by this target; skipped.\n`)
			for _, dialect := range []string{"mysql", "mariadb", "sqlite", "sqlserver", "oracle", "clickhouse"} {
				sql, err := builtin.RenderSQL(dialect, node)
				c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
				c.Assert(sql, qt.Equals, "")
			}
		})
	}
}

// TestRowSecurityExtensionOwnerRendersAndNonownersRefuse pins the composition
// of the row-security owner: every PostgreSQL-family target renders its
// payloads where the capability is present and writes the skip line where it
// is not, and every other target refuses them through the common boundary.
// CockroachDB holds policies but not their comments, so the comment payload
// writes its own skip line there.
func TestRowSecurityExtensionOwnerRendersAndNonownersRefuse(t *testing.T) {
	for _, fixture := range []extensionFixture{policyFixture(), policyCommentFixture(), tableStateFixture()} {
		t.Run(string(fixture.payload.Kind()), func(t *testing.T) {
			c := qt.New(t)
			node := &ast.ExtensionStatement{Payload: fixture.payload}
			for _, dialect := range []string{"postgres", "cockroachdb", "yugabytedb"} {
				sql, err := builtin.RenderSQLWithCapabilities(dialect, capability.Postgres17(), node)
				c.Assert(err, qt.IsNil)
				c.Assert(sql, qt.Equals, fixture.wantSQL)
			}
			withoutRowSecurity := capability.Postgres17().With(capability.RowLevelSecurity, false).With(capability.PolicyComments, false)
			sql, err := builtin.RenderSQLWithCapabilities("postgres", withoutRowSecurity, node)
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Matches, `-- POSTGRES: (policy tenant on app.orders|policy comment tenant on app.orders|row-level security on app.orders) is not supported by this target; skipped.\n`)
			for _, dialect := range []string{"mysql", "mariadb", "sqlite", "sqlserver", "oracle", "clickhouse"} {
				sql, err := builtin.RenderSQL(dialect, node)
				c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
				c.Assert(sql, qt.Equals, "")
			}
		})
	}
	c := qt.New(t)
	sql, err := builtin.RenderSQL("cockroachdb", &ast.ExtensionStatement{Payload: policyCommentFixture().payload})
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, "-- COCKROACHDB: policy comment tenant on app.orders is not supported by this target; skipped.\n")
}

// TestPostgreSQLExtensionOwnerRendersAndNonownersRefuse pins the extension
// owner's payloads on the PostgreSQL family, the comment skipped where a
// target stores none, and a refusal everywhere else.
func TestPostgreSQLExtensionOwnerRendersAndNonownersRefuse(t *testing.T) {
	for _, fixture := range []extensionFixture{pgExtensionFixture(), pgExtensionCommentFixture()} {
		t.Run(string(fixture.payload.Kind()), func(t *testing.T) {
			c := qt.New(t)
			node := &ast.ExtensionStatement{Payload: fixture.payload}
			for _, dialect := range []string{"postgres", "yugabytedb"} {
				sql, err := builtin.RenderSQL(dialect, node)
				c.Assert(err, qt.IsNil)
				c.Assert(sql, qt.Equals, fixture.wantSQL)
			}
			for _, dialect := range []string{"mysql", "mariadb", "sqlite", "sqlserver", "oracle", "clickhouse"} {
				sql, err := builtin.RenderSQL(dialect, node)
				c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
				c.Assert(sql, qt.Equals, "")
			}
		})
	}
	t.Run("a target that stores no extension comment skips it", func(t *testing.T) {
		c := qt.New(t)

		sql, err := builtin.RenderSQL("cockroachdb", &ast.ExtensionStatement{Payload: pgExtensionCommentFixture().payload})

		c.Assert(err, qt.IsNil)
		c.Assert(sql, qt.Equals, "-- COCKROACHDB: extension comment postgis is not supported by this target; skipped.\n")
	})
	t.Run("a creation without a schema renders where alterations are refused", func(t *testing.T) {
		c := qt.New(t)

		sql, err := builtin.RenderSQL("cockroachdb", &ast.ExtensionStatement{Payload: pgExtensionFixture().payload})

		c.Assert(err, qt.IsNil)
		c.Assert(sql, qt.Equals, pgExtensionFixture().wantSQL)
	})
}

// pgTypeFixtures are the user-type owner's seven payloads.
func pgTypeFixtures() []extensionFixture {
	return []extensionFixture{pgTypeCreateDomainFixture(), pgTypeAlterDomainFixture(), pgTypeCreateCompositeFixture(),
		pgTypeAlterCompositeFixture(), pgTypeCreateRangeFixture(), pgTypeDropFixture(), pgTypeCommentFixture()}
}

// TestPostgreSQLTypeOwnerRendersAndNonownersRefuse pins the user-type
// owner's payloads on the PostgreSQL family and a refusal everywhere else.
func TestPostgreSQLTypeOwnerRendersAndNonownersRefuse(t *testing.T) {
	for _, fixture := range pgTypeFixtures() {
		t.Run(string(fixture.payload.Kind()), func(t *testing.T) {
			c := qt.New(t)
			node := &ast.ExtensionStatement{Payload: fixture.payload}
			for _, dialect := range []string{"postgres", "yugabytedb"} {
				sql, err := builtin.RenderSQL(dialect, node)
				c.Assert(err, qt.IsNil)
				c.Assert(sql, qt.Equals, fixture.wantSQL)
			}
			for _, dialect := range []string{"mysql", "mariadb", "sqlite", "sqlserver", "oracle", "clickhouse"} {
				sql, err := builtin.RenderSQL(dialect, node)
				c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
				c.Assert(sql, qt.Equals, "")
			}
		})
	}
}

// TestPostgreSQLTypeOwnerSkipsWhatATargetDoesNotHold pins the skip lines a
// PostgreSQL-family target without a type's capability writes, in the words
// the common user types are skipped with, and the drop that needs no
// capability.
func TestPostgreSQLTypeOwnerSkipsWhatATargetDoesNotHold(t *testing.T) {
	cockroachDB := capability.ForDialect("cockroachdb")
	tests := []struct {
		name    string
		dialect string
		caps    capability.Capabilities
		fixture extensionFixture
		want    string
	}{
		{name: "a domain on CockroachDB", dialect: "cockroachdb", caps: cockroachDB, fixture: pgTypeCreateDomainFixture(),
			want: "-- COCKROACHDB: domain app.qty is not supported by this target; skipped.\n"},
		{name: "a range type on CockroachDB", dialect: "cockroachdb", caps: cockroachDB, fixture: pgTypeCreateRangeFixture(),
			want: "-- COCKROACHDB: range type fr is not supported by this target; skipped.\n"},
		{name: "a type comment on CockroachDB", dialect: "cockroachdb", caps: cockroachDB, fixture: pgTypeCommentFixture(),
			want: "-- COCKROACHDB: type comment fr is not supported by this target; skipped.\n"},
		{name: "a composite type on a target without composite types", dialect: "postgres",
			caps: capability.Postgres17().With(capability.CompositeTypes, false), fixture: pgTypeCreateCompositeFixture(),
			want: "-- POSTGRES: composite type addr is not supported by this target; skipped.\n"},
		{name: "control: a composite type on CockroachDB", dialect: "cockroachdb", caps: cockroachDB, fixture: pgTypeCreateCompositeFixture(),
			want: pgTypeCreateCompositeFixture().wantSQL},
		{name: "control: a drop on CockroachDB", dialect: "cockroachdb", caps: cockroachDB, fixture: pgTypeDropFixture(), want: pgTypeDropFixture().wantSQL},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			sql, err := builtin.RenderSQLWithCapabilities(test.dialect, test.caps, &ast.ExtensionStatement{Payload: test.fixture.payload})

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, test.want)
		})
	}
}

// TestRowSecurityTableFacetsFollowTheirTable pins the lowering of a new table's
// declared switches: ENABLE and FORCE follow the CREATE TABLE, after a
// hypertable call the same table carries, and a table declaring both off writes
// neither.
func TestRowSecurityTableFacetsFollowTheirTable(t *testing.T) {
	hypertable := &tsschema.DesiredHypertable{Column: "id"}
	header := "CREATE TABLE \"orders\" (\n  \"id\" INTEGER\n);\n\n"
	tests := []struct {
		name   string
		facets []schemaext.Value
		want   string
	}{
		{name: "enabled and forced", facets: []schemaext.Value{&pgpolicy.DesiredTableState{Enabled: true, Forced: true}},
			want: header + "ALTER TABLE \"orders\" ENABLE ROW LEVEL SECURITY;\nALTER TABLE \"orders\" FORCE ROW LEVEL SECURITY;\n"},
		{name: "after a hypertable", facets: []schemaext.Value{hypertable, &pgpolicy.DesiredTableState{Enabled: true}},
			want: header + "SELECT create_hypertable('\"orders\"', by_range('id'), create_default_indexes => FALSE);\nALTER TABLE \"orders\" ENABLE ROW LEVEL SECURITY;\n"},
		{name: "both off", facets: []schemaext.Value{&pgpolicy.DesiredTableState{}},
			want: header},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			table := ast.NewCreateTable("orders").AddColumn(ast.NewColumn("id", "INTEGER"))
			table.Facets = must.Must(schemaext.NewFacets(test.facets...))
			caps := capability.Postgres17().With(capability.Hypertables, true)

			sql, err := builtin.RenderSQLWithCapabilities("postgres", caps, table)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, test.want)
		})
	}
}

func TestClickHouseIndexExtensionRefusesMissingOperandsWithoutPartialSQL(t *testing.T) {
	for _, payload := range []ast.ExtensionPayload{(*chast.AddSkippingIndex)(nil), &chast.AddSkippingIndex{Name: "idx"}} {
		c := qt.New(t)
		parent := &ast.AlterTableNode{Name: "events", Operations: []ast.AlterOperation{
			&ast.AddColumnOperation{Column: ast.NewColumn("valid", "UInt64")},
			&ast.ExtensionAlterOperation{Payload: payload},
		}}
		for _, visitor := range []renderer.RenderVisitor{clickhouse.New(), mustClickHouseRenderer(c)} {
			sql, err := visitor.Render(parent)
			c.Assert(err, qt.IsNotNil)
			c.Assert(sql, qt.Equals, "")
			c.Assert(visitor.Output(), qt.Equals, "")
		}
	}
	c := qt.New(t)
	fragment := &ast.ExtensionAlterOperation{Payload: clickhouseIndexFixture().payload}
	for _, visitor := range []renderer.RenderVisitor{clickhouse.New(), mustClickHouseRenderer(c)} {
		sql, err := visitor.Render(fragment)
		c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
		c.Assert(sql, qt.Equals, "")
	}
}

func mustClickHouseRenderer(c *qt.C) renderer.RenderVisitor {
	c.Helper()
	r, err := builtin.NewRenderer("clickhouse")
	c.Assert(err, qt.IsNil)
	return r
}

// TestRowSecurityPayloadsRenderAfterTheRuntimeRoundTrip drives each
// row-security operation through the builtin runtime's codecs and renderer, the
// path a saved plan takes, and each change through the runtime's change codec.
func TestRowSecurityPayloadsRenderAfterTheRuntimeRoundTrip(t *testing.T) {
	runtime := must.Must(builtin.New())
	for _, fixture := range []extensionFixture{policyFixture(), policyCommentFixture(), tableStateFixture()} {
		t.Run(string(fixture.payload.Kind()), func(t *testing.T) {
			c := qt.New(t)
			data, err := runtime.Codecs().Marshal(c.Context(), schemaext.Operation, []schemaext.Payload{fixture.payload})
			c.Assert(err, qt.IsNil)
			values, err := runtime.Codecs().Unmarshal(c.Context(), data)
			c.Assert(err, qt.IsNil)
			node := &ast.ExtensionStatement{Payload: values[0].(ast.ExtensionPayload)}

			result, err := runtime.Render(c.Context(), renderer.Request{Target: "postgres", Capabilities: capability.Postgres17(), Nodes: []ast.Node{node}})

			c.Assert(err, qt.IsNil)
			c.Assert(must.Must(result.SQL()), qt.Equals, fixture.wantSQL)
		})
	}
	t.Run("changes", func(t *testing.T) {
		c := qt.New(t)
		changes := []schemaext.Payload{
			&policyFixture().payload.(*pgpolicy.PolicyOperation).Change,
			&tableStateFixture().payload.(*pgpolicy.TableStateOperation).Change,
		}
		data, err := runtime.Codecs().Marshal(c.Context(), schemaext.Change, changes)
		c.Assert(err, qt.IsNil)
		values, err := runtime.Codecs().Unmarshal(c.Context(), data)
		c.Assert(err, qt.IsNil)
		c.Assert(values, qt.DeepEquals, changes)
	})
}

// TestRowSecurityPolicyTransitionsRender pins the statements of a removal and
// of a command change: PostgreSQL requires DROP and CREATE to change the
// command a policy covers.
func TestRowSecurityPolicyTransitionsRender(t *testing.T) {
	observed := &pgpolicy.ObservedPolicy{Command: pgpolicy.CommandAll, Roles: []pgpolicy.RoleSelector{{Keyword: pgpolicy.Public}}, Composition: pgpolicy.Permissive}
	declared := &pgpolicy.DesiredPolicy{Command: pgpolicy.CommandInsert, WithCheck: new("owner_id = 7")}
	access := schemaext.AccessEffect{Access: schemaext.AccessUnknown, Reason: "r"}
	tests := []struct {
		name   string
		change pgpolicy.PolicyChange
		want   string
	}{
		{name: "a removal", change: pgpolicy.PolicyChange{Before: observed, Access: access},
			want: "DROP POLICY \"tenant\" ON \"orders\";\n"},
		{name: "a change", change: pgpolicy.PolicyChange{Before: observed, After: declared, Access: access},
			want: "DROP POLICY \"tenant\" ON \"orders\";\nCREATE POLICY \"tenant\" ON \"orders\" FOR INSERT\n    WITH CHECK (owner_id = 7)\n;\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			node := &ast.ExtensionStatement{Payload: &pgpolicy.PolicyOperation{Table: "orders", Name: "tenant", Change: test.change}}

			sql, err := builtin.RenderSQL("postgres", node)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, test.want)
		})
	}
}

func exclusionFixture() extensionFixture {
	return extensionFixture{payload: &pgtable.AlterExclusion{Name: "no_overlap", Change: pgtable.ExclusionChange{After: &pgtable.DesiredExclusion{Exclusion: pgtable.Exclusion{UsingMethod: "btree", Elements: "room WITH ="}}}}}
}

func defaultPrivilegeFixture() extensionFixture {
	return extensionFixture{payload: &pgdefaultprivilege.Operation{Identity: pgdefaultprivilege.Identity{Grantor: "owner", Schema: "app", ObjectType: "TABLES", Grantee: "reader"}, Action: pgdefaultprivilege.GrantRights, Privileges: []string{"SELECT"}},
		wantSQL: "ALTER DEFAULT PRIVILEGES FOR ROLE \"owner\" IN SCHEMA \"app\" GRANT SELECT ON TABLES TO \"reader\";\n"}
}
