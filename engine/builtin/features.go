package builtin

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chcollection"
	"ptah.run/dialect/clickhouse/chprofile"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/cockroachdb/crdbrender"
	"ptah.run/dialect/mssql/mssqlproperty"
	"ptah.run/dialect/mssql/mssqlschema"
	"ptah.run/dialect/mysql/mysqlrender"
	"ptah.run/dialect/postgres/pgrole"
	"ptah.run/dialect/postgres/pgroutine"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/dialect/postgres/pgtablerender"
	"ptah.run/dialect/sqlite/sqlitetable"
	"ptah.run/dialect/timescaledb/tsrender"
	"ptah.run/dialect/timescaledb/tsschema"
	"ptah.run/engine/builtin/internal/dialects/clickhouse"
	"ptah.run/feature/oratype"
	"ptah.run/feature/pgaggregate"
	"ptah.run/feature/pgdefaultprivilege"
	"ptah.run/feature/pgextension"
	"ptah.run/feature/pgpolicy"
	"ptah.run/feature/pgpolicy/policyrender"
	"ptah.run/feature/pgpublication"
	"ptah.run/feature/pgtype"
	"ptah.run/feature/synonym"
	"ptah.run/internal/mssqlkey"
	"ptah.run/internal/mssqlplacement"
	"ptah.run/internal/mssqlstorage"
	"ptah.run/internal/oraclephysical"
	"ptah.run/internal/pgobjects"
	"ptah.run/internal/pgpolicyprovider"
	"ptah.run/internal/pgpublicationprovider"
	"ptah.run/internal/pgsettings"
)

// This is built-in composition. Feature-specific shape and support decisions
// belong to the selected owner, including refusal of unrelated payload kinds.
func validateNamedFeatures(dialect string, caps capability.Capabilities, objects schemaext.Objects) error {
	if objects.IsZero() {
		return nil
	}
	if platform.IsPostgresFamily(dialect) {
		return validatePostgresFamilyObjects(dialect, objects)
	}
	if platform.NormalizeDialect(dialect) == platform.ClickHouse {
		return validateRowPolicyObjects(dialect, objects)
	}
	if platform.NormalizeDialect(dialect) == platform.SQLServer {
		return validateSecurityPolicies(dialect, objects)
	}
	if platform.NormalizeDialect(dialect) == platform.Oracle {
		return validateOracleObjects(dialect, objects)
	}
	return fmt.Errorf("%w: feature objects are not registered for target %q", ptaherr.ErrUnsupportedFeature, dialect)
}

// validateOracleObjects accepts the synonyms the synonym owner plans and the
// domains and object types the Oracle type owner plans, and refuses every
// other named object.
func validateOracleObjects(dialect string, objects schemaext.Objects) error {
	all, err := objects.All()
	if err != nil {
		return err
	}
	for _, object := range all {
		switch value := object.Value.(type) {
		case *synonym.DesiredSynonym:
			if err := synonym.ValidateDesired(value); err != nil {
				return err
			}
		case *oratype.DesiredDomain, *oratype.DesiredObjectType:
			if _, err := oratype.DesiredObject(object.Ref, value); err != nil {
				return err
			}
		default:
			return fmt.Errorf("%w: feature objects are not registered for target %q", ptaherr.ErrUnsupportedFeature, dialect)
		}
	}
	return nil
}

// validateSecurityPolicies accepts the security policies, the extended
// properties, the storage objects and the synonyms the SQL Server owners
// plan, and refuses every other named object.
func validateSecurityPolicies(dialect string, objects schemaext.Objects) error {
	all, err := objects.All()
	if err != nil {
		return err
	}
	for _, object := range all {
		switch value := object.Value.(type) {
		case *mssqlschema.DesiredSecurityPolicy:
			if _, err := mssqlschema.DesiredSecurityPolicyObject(object.Ref, *value); err != nil {
				return err
			}
		case *mssqlproperty.DesiredProperty:
			if err := mssqlproperty.ValidateDesired(value); err != nil {
				return err
			}
		case *synonym.DesiredSynonym:
			if err := synonym.ValidateDesired(value); err != nil {
				return err
			}
		case *mssqlstorage.DesiredFilegroup, *mssqlstorage.DesiredFunction, *mssqlstorage.DesiredScheme:
			if err := mssqlstorage.ValidateDesired(value); err != nil {
				return err
			}
		default:
			return fmt.Errorf("%w: feature objects are not registered for target %q", ptaherr.ErrUnsupportedFeature, dialect)
		}
	}
	return nil
}

// validateRowPolicyObjects accepts the row policies a ClickHouse table
// declares, which the renderer writes after the table's CREATE TABLE, and the
// workload entities, the settings profiles and the named collections their
// owners plan, and refuses every other named object.
func validateRowPolicyObjects(dialect string, objects schemaext.Objects) error {
	all, err := objects.All()
	if err != nil {
		return err
	}
	for _, object := range all {
		if entity, ok := object.Value.(*chschema.DesiredWorkloadEntity); ok {
			if _, err := chschema.DesiredWorkloadEntityObject(object.Ref, *entity); err != nil {
				return err
			}
			continue
		}
		if profile, ok := object.Value.(*chprofile.Desired); ok {
			if _, err := chprofile.DesiredObject(object.Ref.Name.Source, profile); err != nil {
				return err
			}
			continue
		}
		if collection, ok := object.Value.(*chcollection.Desired); ok {
			if _, err := chcollection.DesiredObject(object.Ref.Name.Source, collection); err != nil {
				return err
			}
			continue
		}
		value, ok := object.Value.(*chschema.DesiredRowPolicy)
		if !ok {
			return fmt.Errorf("%w: feature objects are not registered for target %q", ptaherr.ErrUnsupportedFeature, dialect)
		}
		if err := chschema.ValidateRowPolicyRef(object.Ref); err != nil {
			return err
		}
		if err := chschema.ValidateDesiredRowPolicy(value); err != nil {
			return err
		}
	}
	return nil
}

// validatePostgresFamilyObjects accepts the continuous aggregates a
// PostgreSQL-family target's TimescaleDB owner plans, the policies the
// row-security owner plans on a target it is registered for, and the
// extensions the extension owner plans on every target of the family, and
// refuses every other named object. Capability gating stays with rendering,
// which writes the skip line on a target without the key.
func validatePostgresFamilyObjects(dialect string, objects schemaext.Objects) error {
	all, err := objects.All()
	if err != nil {
		return err
	}
	for _, object := range all {
		if err := validatePostgresFamilyObject(dialect, object); err != nil {
			return err
		}
	}
	return nil
}

func validatePostgresFamilyObject(dialect string, object schemaext.Object) error {
	switch value := object.Value.(type) {
	case *tsschema.DesiredContinuousAggregate:
		if err := tsschema.ValidateContinuousAggregateRef(object.Ref); err != nil {
			return err
		}
		return tsschema.ValidateDesiredContinuousAggregate(value)
	case *pgtable.DesiredExclusion:
		return validateExclusionObject(dialect, object, value)
	case *pgpolicy.DesiredPolicy:
		if !slices.Contains(pgpolicyprovider.Targets(), platform.NormalizeDialect(dialect)) {
			return fmt.Errorf("%w: feature objects are not registered for target %q", ptaherr.ErrUnsupportedFeature, dialect)
		}
		if _, err := pgpolicy.DesiredPolicyObject(object.Ref, *value); err != nil {
			return err
		}
	case *pgdefaultprivilege.Desired:
		if _, err := pgdefaultprivilege.DesiredObject(object.Ref, *value); err != nil {
			return err
		}
	case *pgobjects.Definition:
		if platform.NormalizeDialect(dialect) != platform.Postgres {
			return fmt.Errorf("%w: PostgreSQL database object %q on target %q", ptaherr.ErrUnsupportedFeature, object.Ref, dialect)
		}
		if err := value.Validate(); err != nil {
			return err
		}
		if object.Ref != value.Ref() {
			return fmt.Errorf("%w: inconsistent PostgreSQL database object identity", schemaext.ErrInvalidValue)
		}
	case *pgpublication.DesiredPublication:
		if !slices.Contains(pgpublicationprovider.Targets(), platform.NormalizeDialect(dialect)) {
			return fmt.Errorf("%w: PostgreSQL publication %q on target %q: Ptah models a publication on PostgreSQL alone",
				ptaherr.ErrUnsupportedFeature, pgpublication.Name(object.Ref), dialect)
		}
		if _, err := pgpublication.DesiredObject(object.Ref, *value); err != nil {
			return err
		}
	case *pgaggregate.Desired:
		return validateAggregateObject(dialect, object.Ref, value)
	case *pgextension.DesiredExtension:
		if err := pgextension.ValidateRef(object.Ref); err != nil {
			return err
		}
		return pgextension.ValidateDesired(value)
	case *pgtype.DesiredDomain, *pgtype.DesiredComposite, *pgtype.DesiredRange:
		_, err := pgtype.DesiredObject(object.Ref, value)
		return err
	default:
		return fmt.Errorf("%w: feature objects are not registered for target %q", ptaherr.ErrUnsupportedFeature, dialect)
	}
	return nil
}

func validateAggregateObject(dialect string, ref objectidentity.ID, value *pgaggregate.Desired) error {
	if !slices.Contains(pgaggregate.Targets(), platform.NormalizeDialect(dialect)) {
		return fmt.Errorf("%w: aggregate %s on target %q: only PostgreSQL and YugabyteDB have CREATE AGGREGATE",
			ptaherr.ErrUnsupportedFeature, pgaggregate.Name(ref), dialect)
	}
	if err := pgaggregate.ValidateRef(ref); err != nil {
		return err
	}
	return pgaggregate.ValidateDesired(value)
}

func prepareFacets(dialect string, facets schemaext.Facets) (schemaext.Facets, error) {
	projected, err := projectFacets(dialect, facets)
	if err != nil {
		return schemaext.Facets{}, err
	}
	return refuseActiveFacets(dialect, projected)
}

func projectFacets(dialect string, facets schemaext.Facets) (schemaext.Facets, error) {
	if facets.IsZero() {
		return facets, nil
	}
	selected, err := resolveTargetSelection(dialect)
	if err != nil {
		return schemaext.Facets{}, err
	}
	return facets.ForTarget(selected)
}

func refuseActiveFacets(dialect string, projected schemaext.Facets) (schemaext.Facets, error) {
	if projected.Len() == 0 {
		return projected, nil
	}
	return schemaext.Facets{}, fmt.Errorf("%w: feature facet %q is not registered for target %q", ptaherr.ErrUnsupportedFeature, projected.Kinds()[0], dialect)
}

func prepareTableFacets(dialect string, facets schemaext.Facets) (schemaext.Facets, error) {
	projected, err := projectFacets(dialect, facets)
	if err != nil {
		return schemaext.Facets{}, err
	}
	projected, err = pgtablerender.PrepareTableFacets(dialect, projected)
	if err != nil {
		return schemaext.Facets{}, err
	}
	if platform.IsPostgresFamily(dialect) {
		return preparePostgresTableFacets(dialect, projected)
	}
	var validate func(schemaext.Facets) error
	switch platform.NormalizeDialect(dialect) {
	case platform.ClickHouse:
		validate = clickhouse.ValidateTableFacets
	case platform.MySQL, platform.MariaDB:
		validate = mysqlrender.ValidateTableFacets
	case platform.SQLite:
		validate = func(facets schemaext.Facets) error {
			if _, err := sqlitetable.TableOptions(facets); err != nil {
				return err
			}
			_, err := sqlitetable.VirtualDeclaration(facets)
			return err
		}
	case platform.Oracle:
		validate = oraclephysical.ValidateFacets
	case platform.SQLServer:
		validate = mssqlplacement.ValidateFacets
	default:
		return refuseActiveFacets(dialect, projected)
	}
	if err := validate(projected); err != nil {
		return schemaext.Facets{}, err
	}
	return projected, nil
}

func prepareIndexFacets(dialect string, facets schemaext.Facets) (schemaext.Facets, error) {
	projected, err := projectFacets(dialect, facets)
	if err != nil {
		return schemaext.Facets{}, err
	}
	var validate func(schemaext.Facets) error
	switch platform.NormalizeDialect(dialect) {
	case platform.ClickHouse:
		validate = clickhouse.ValidateIndexFacets
	case platform.MySQL, platform.MariaDB:
		validate = mysqlrender.ValidateIndexFacets
	case platform.Oracle:
		validate = oraclephysical.ValidateFacets
	case platform.SQLServer:
		validate = mssqlplacement.ValidateFacets
	default:
		return refuseActiveFacets(dialect, projected)
	}
	if err := validate(projected); err != nil {
		return schemaext.Facets{}, err
	}
	return projected, nil
}

// prepareConstraintFacets projects a table constraint's facets onto the
// target and asks its selected constraint owner to validate active values.
// A target without a renderer for an active value refuses it.
func prepareConstraintFacets(dialect string, facets schemaext.Facets) (schemaext.Facets, error) {
	projected, err := projectFacets(dialect, facets)
	if err != nil {
		return schemaext.Facets{}, err
	}
	if err := pgtable.ValidateDeleteTarget(dialect, projected); err != nil {
		return schemaext.Facets{}, err
	}
	switch platform.NormalizeDialect(dialect) {
	case platform.Postgres, platform.YugabyteDB:
		if err := pgtablerender.ValidateConstraintFacets(projected); err != nil {
			return schemaext.Facets{}, err
		}
		return projected, nil
	case platform.MySQL, platform.MariaDB:
		if err := mysqlrender.ValidateConstraintFacets(projected); err != nil {
			return schemaext.Facets{}, err
		}
		return projected, nil
	case platform.SQLServer:
		if err := mssqlkey.ValidateFacets(projected); err != nil {
			return schemaext.Facets{}, err
		}
		return projected, nil
	default:
		return refuseActiveFacets(dialect, projected)
	}
}

// prepareColumnFacets projects a column's facets onto the target. The MySQL
// family writes its own column settings into the column definition, and
// ClickHouse its column CODEC and TTL; every other active value, and every
// value on another target, is refused rather than rendered without it.
func prepareColumnFacets(dialect string, facets schemaext.Facets) (schemaext.Facets, error) {
	projected, err := projectFacets(dialect, facets)
	if err != nil {
		return schemaext.Facets{}, err
	}
	switch platform.NormalizeDialect(dialect) {
	case platform.MySQL, platform.MariaDB:
		if err := mysqlrender.ValidateColumnFacets(projected); err != nil {
			return schemaext.Facets{}, err
		}
		return projected, nil
	case platform.ClickHouse:
		if _, err := refuseActiveFacets(dialect, projected.Without(chschema.ColumnKind)); err != nil {
			return schemaext.Facets{}, err
		}
		return projected, nil
	default:
		return refuseActiveFacets(dialect, projected)
	}
}

// preparePostgresTableFacets accepts the TimescaleDB settings every
// PostgreSQL-family renderer writes after CREATE TABLE, the row-security
// switches it writes there on a target the row-security owner is registered
// for, and the row-level TTL a CockroachDB CREATE TABLE carries. Every other
// kind is refused: no owner composed for this family renders it.
func preparePostgresTableFacets(dialect string, projected schemaext.Facets) (schemaext.Facets, error) {
	if err := tsrender.ValidateTableFacets(projected); err != nil {
		return schemaext.Facets{}, err
	}
	rest := projected.Without(tsschema.HypertableKind).Without(pgtable.PartitionKind).Without(pgtable.PartitionMemberKind)
	if platform.NormalizeDialect(dialect) == platform.Postgres {
		_, remaining, err := pgtablerender.CreateTablePrefix(dialect, capability.Capabilities{}, "", rest)
		if err != nil {
			return schemaext.Facets{}, err
		}
		_, rest, err = pgsettings.Clause(remaining)
		if err != nil {
			return schemaext.Facets{}, err
		}
	}
	if slices.Contains(pgpolicyprovider.Targets(), platform.NormalizeDialect(dialect)) {
		if err := policyrender.ValidateTableFacets(projected); err != nil {
			return schemaext.Facets{}, err
		}
		rest = rest.Without(pgpolicy.TableStateKind)
	}
	if platform.NormalizeDialect(dialect) == platform.CockroachDB {
		if err := crdbrender.ValidateTableFacets(rest); err != nil {
			return schemaext.Facets{}, err
		}
		return projected, nil
	}
	if _, err := refuseActiveFacets(dialect, rest); err != nil {
		return schemaext.Facets{}, err
	}
	return projected, nil
}

// prepareMaterializedViewFacets projects a materialized view's facets onto the
// target. ClickHouse interprets a refresh schedule, the view's storage and whose
// rights it runs with; any other active value, and every value on another
// target, is refused rather than rendered without it.
func prepareMaterializedViewFacets(dialect string, facets schemaext.Facets) (schemaext.Facets, error) {
	projected, err := projectFacets(dialect, facets)
	if err != nil {
		return schemaext.Facets{}, err
	}
	if platform.NormalizeDialect(dialect) != platform.ClickHouse {
		return refuseActiveFacets(dialect, projected)
	}
	if err := clickhouse.ValidateMaterializedViewFacets(projected); err != nil {
		return schemaext.Facets{}, err
	}
	return projected, nil
}

// prepareViewFacets projects a plain view's facets onto the target. ClickHouse
// interprets whose rights the view runs with; any other active value, and every
// value on another target, is refused rather than rendered without it.
func prepareViewFacets(dialect string, facets schemaext.Facets) (schemaext.Facets, error) {
	projected, err := projectFacets(dialect, facets)
	if err != nil {
		return schemaext.Facets{}, err
	}
	if platform.NormalizeDialect(dialect) != platform.ClickHouse {
		return refuseActiveFacets(dialect, projected)
	}
	if err := clickhouse.ValidateViewFacets(projected); err != nil {
		return schemaext.Facets{}, err
	}
	return projected, nil
}

// prepareRoutineFacets projects a routine's facets onto the target. SQL Server
// interprets the options a routine's header writes; any other active value, and
// every value on another target, is refused rather than rendered without it.
func prepareRoutineFacets(dialect string, facets schemaext.Facets) (schemaext.Facets, error) {
	projected, err := projectFacets(dialect, facets)
	if err != nil {
		return schemaext.Facets{}, err
	}
	if platform.IsPostgresFamily(dialect) {
		if _, _, err := pgroutine.PropertiesOf(projected); err != nil {
			return schemaext.Facets{}, err
		}
		if _, err := refuseActiveFacets(dialect, projected.Without(pgroutine.PropertiesKind)); err != nil {
			return schemaext.Facets{}, err
		}
		return projected, nil
	}
	if platform.NormalizeDialect(dialect) != platform.SQLServer {
		return refuseActiveFacets(dialect, projected)
	}
	if _, _, err := mssqlschema.RoutineOptionsOf(projected); err != nil {
		return schemaext.Facets{}, err
	}
	if _, err := refuseActiveFacets(dialect, projected.Without(mssqlschema.RoutineOptionsKind)); err != nil {
		return schemaext.Facets{}, err
	}
	return projected, nil
}

// prepareRoleFacets projects a role's facets onto the target. PostgreSQL
// interprets the role's configuration settings; any other active value, and
// every value on another target, is refused rather than rendered without it.
func prepareRoleFacets(dialect string, facets schemaext.Facets) (schemaext.Facets, error) {
	projected, err := projectFacets(dialect, facets)
	if err != nil {
		return schemaext.Facets{}, err
	}
	if !pgrole.SupportsSettings(dialect) {
		return refuseActiveFacets(dialect, projected)
	}
	if _, _, err := pgrole.SettingsOf(projected); err != nil {
		return schemaext.Facets{}, err
	}
	if _, err := refuseActiveFacets(dialect, projected.Without(pgrole.SettingsKind)); err != nil {
		return schemaext.Facets{}, err
	}
	return projected, nil
}

func validateDeclaredFacets(dialect string, database *schemamodel.Database) error {
	owners := make(map[*schemaext.Facets]func(string, schemaext.Facets) (schemaext.Facets, error),
		len(database.Tables)+len(database.Indexes)+len(database.Views)+len(database.MaterializedViews))
	for i := range database.Tables {
		owners[&database.Tables[i].Facets] = prepareTableFacets
		owners[&database.Tables[i].PrimaryKeyFacets] = prepareConstraintFacets
	}
	for i := range database.Constraints {
		owners[&database.Constraints[i].Facets] = prepareConstraintFacets
	}
	for i := range database.Indexes {
		owners[&database.Indexes[i].Facets] = prepareIndexFacets
	}
	for i := range database.Views {
		owners[&database.Views[i].Facets] = prepareViewFacets
	}
	for i := range database.MaterializedViews {
		owners[&database.MaterializedViews[i].Facets] = prepareMaterializedViewFacets
	}
	for i := range database.Fields {
		owners[&database.Fields[i].Facets] = prepareColumnFacets
	}
	for i := range database.Functions {
		owners[&database.Functions[i].Facets] = prepareRoutineFacets
	}
	for i := range database.Roles {
		owners[&database.Roles[i].Facets] = prepareRoleFacets
	}
	for _, facets := range database.FacetSlots() {
		prepare := prepareFacets
		if owner, found := owners[facets]; found {
			prepare = owner
		}
		if _, err := prepare(dialect, *facets); err != nil {
			return err
		}
	}
	return nil
}

// validateDeclaredRowSecurity refuses PostgreSQL row-level security switches
// on a target the row-security owner is not registered for, before any other
// declaration is checked. The refusal names the declaration and the scope that
// keeps it to the targets that host it: switches written without one are
// offered to every target, and SQL Server's security policy and ClickHouse's
// row policy are declared with their own scope. A policy is refused the same
// way before the schema reaches this validation, by the owner's off-target
// answer ([engine.OffTargetPolicy]).
func validateDeclaredRowSecurity(dialect string, database *schemamodel.Database) error {
	if platform.IsPostgresFamily(dialect) {
		if err := refuseSharedRowSecurity(dialect, database); err != nil {
			return err
		}
	}
	if platform.NormalizeDialect(dialect) == platform.ClickHouse && len(database.RLSPolicies)+len(database.RLSEnabledTables) > 0 {
		return fmt.Errorf("%w: shared row-level security declarations on %s; a ClickHouse row policy is the ClickHouse owner's, "+
			"declared with //ptah:schema:rowpolicy in Go or as an rls_policies entry scoped to clickhouse in YAML",
			ptaherr.ErrUnsupportedFeature, platform.ClickHouse)
	}
	if slices.Contains(pgpolicyprovider.Targets(), platform.NormalizeDialect(dialect)) {
		return nil
	}
	var subject string
	for _, table := range database.Tables {
		if subject == "" && slices.Contains(table.Facets.Kinds(), pgpolicy.TableStateKind) {
			subject = fmt.Sprintf("row-level security on table %q", table.QualifiedName())
		}
	}
	if subject == "" {
		return nil
	}
	return fmt.Errorf("%w: PostgreSQL %s cannot be planned on %s; scope its declaration to the targets that host it, "+
		`as dialects="%s" does in a Go annotation`,
		ptaherr.ErrUnsupportedFeature, subject, platform.NormalizeDialect(dialect), strings.Join(pgpolicyprovider.Targets(), ","))
}

// refuseSharedRowSecurity refuses shared row-level security declarations on a
// PostgreSQL-family target. Every source hands PostgreSQL row-level security
// to the owner, so a shared declaration that reaches this family was built by
// hand; planning it would bypass the owner, and leaving it out would report a
// control applied that is not.
func refuseSharedRowSecurity(dialect string, database *schemamodel.Database) error {
	if len(database.RLSPolicies) == 0 && len(database.RLSEnabledTables) == 0 {
		return nil
	}
	return fmt.Errorf("%w: shared row-level security declarations on %s; the PostgreSQL family declares "+
		"row-level security through the row-security owner's models", ptaherr.ErrUnsupportedFeature, platform.NormalizeDialect(dialect))
}

func validateExclusionObject(target string, object schemaext.Object, value *pgtable.DesiredExclusion) error {
	if err := pgtablerender.ValidateExclusionTarget(target); err != nil {
		return err
	}
	if err := pgtable.ValidateExclusionRef(object.Ref); err != nil {
		return err
	}
	return pgtable.ValidateDesiredExclusion(value)
}
