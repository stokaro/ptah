package schemacensus

import (
	"reflect"

	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chcollection"
	"ptah.run/dialect/clickhouse/chprofile"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/cockroachdb/crdbschema"
	"ptah.run/dialect/mssql/mssqlproperty"
	"ptah.run/dialect/mssql/mssqlschema"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/dialect/mysql/mysqlsecondary"
	"ptah.run/dialect/postgres/pgrole"
	"ptah.run/dialect/postgres/pgroutine"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/dialect/sqlite/sqlitetable"
	"ptah.run/dialect/timescaledb/tsschema"
	"ptah.run/feature/oratype"
	"ptah.run/feature/pgaggregate"
	"ptah.run/feature/pgdefaultprivilege"
	"ptah.run/feature/pgextension"
	"ptah.run/feature/pgpolicy"
	"ptah.run/feature/pgpublication"
	"ptah.run/feature/pgtype"
	"ptah.run/feature/synonym"
	"ptah.run/internal/mssqlkey"
	"ptah.run/internal/mssqlplacement"
	"ptah.run/internal/mssqlstorage"
	"ptah.run/internal/oraclephysical"
	"ptah.run/internal/pgobjects"
	"ptah.run/internal/pgsettings"
)

// featureCodecs supplies the concrete models to this bundled-provider census.
// The completeness control compares this selection with the runtime's desired
// codecs, so moving a model behind an interface cannot remove it from the gate.
// This is conformance composition, not model dispatch in the schema pipeline.
func featureCodecs() []schemaext.OwnedCodec {
	var models []schemaext.OwnedCodec
	for _, provider := range []struct {
		owner  string
		codecs []schemaext.Codec
	}{
		{owner: "ptah.run/clickhouse", codecs: chschema.Codecs()},
		{owner: "ptah.run/clickhouse", codecs: chschema.ColumnCodecs()},
		{owner: "ptah.run/clickhouse", codecs: chschema.IndexCodecs()},
		{owner: "ptah.run/clickhouse", codecs: chschema.RefreshCodecs()},
		{owner: "ptah.run/clickhouse", codecs: chschema.ViewStorageCodecs()},
		{owner: "ptah.run/clickhouse", codecs: chschema.ViewSecurityCodecs()},
		{owner: "ptah.run/clickhouse", codecs: chschema.RowPolicyCodecs()},
		{owner: "ptah.run/clickhouse", codecs: chschema.WorkloadEntityCodecs()},
		{owner: chprofile.Owner, codecs: chprofile.Codecs()},
		{owner: chcollection.Owner, codecs: chcollection.Codecs()},
		{owner: crdbschema.Owner, codecs: crdbschema.Codecs()},
		{owner: mysqlschema.Owner, codecs: mysqlschema.TableCodecs()},
		{owner: mysqlschema.Owner, codecs: mysqlschema.ColumnSettingsCodecs()},
		{owner: sqlitetable.Owner, codecs: sqlitetable.TableCodecs()},
		{owner: sqlitetable.Owner, codecs: sqlitetable.VirtualCodecs()},
		{owner: mysqlschema.Owner, codecs: mysqlschema.IndexCodecs()},
		{owner: mysqlschema.Owner, codecs: mysqlschema.IndexBlockSizeCodecs()},
		{owner: mysqlschema.Owner, codecs: mysqlschema.PartitionCodecs()},
		{owner: mysqlsecondary.Owner, codecs: mysqlsecondary.Codecs()},
		{owner: mssqlschema.Owner, codecs: mssqlschema.Codecs()},
		{owner: mssqlschema.RoutineOwner, codecs: mssqlschema.RoutineOptionsCodecs()},
		{owner: mssqlproperty.Owner, codecs: mssqlproperty.Codecs()},
		{owner: mssqlstorage.Owner, codecs: mssqlstorage.Codecs()},
		{owner: mssqlkey.Owner, codecs: mssqlkey.Codecs()},
		{owner: mssqlplacement.Owner, codecs: mssqlplacement.Codecs()},
		{owner: synonym.Owner, codecs: synonym.Codecs()},
		{owner: pgpolicy.Owner, codecs: pgpolicy.Codecs()},
		{owner: pgaggregate.Owner, codecs: pgaggregate.Codecs()},
		{owner: pgpublication.Owner, codecs: pgpublication.Codecs()},
		{owner: pgdefaultprivilege.Owner, codecs: pgdefaultprivilege.Codecs()},
		{owner: pgextension.Owner, codecs: pgextension.Codecs()},
		{owner: pgtype.Owner, codecs: pgtype.Codecs()},
		{owner: oratype.Owner, codecs: oratype.Codecs()},
		{owner: oraclephysical.Owner, codecs: oraclephysical.Codecs()},
		{owner: pgroutine.PropertiesOwner, codecs: pgroutine.PropertiesCodecs()},
		{owner: pgobjects.Owner, codecs: pgobjects.Codecs()},
		{owner: pgsettings.Owner, codecs: pgsettings.Codecs()},
		{owner: pgrole.Owner, codecs: pgrole.SettingsCodecs()},
		{owner: pgtable.Owner, codecs: pgtable.PersistenceCodecs()},
		{owner: pgtable.Owner, codecs: pgtable.PartitionCodecs()},
		{owner: pgtable.Owner, codecs: pgtable.PartitionMemberCodecs()},
		{owner: pgtable.Owner, codecs: pgtable.ExclusionCodecs()},
		{owner: pgtable.Owner, codecs: pgtable.DeleteColumnsCodecs()},
		{owner: tsschema.Owner, codecs: tsschema.Codecs()},
	} {
		for _, codec := range provider.codecs {
			if codec.Representation == schemaext.Desired {
				models = append(models, schemaext.OwnedCodec{Owner: provider.owner, Codec: codec})
			}
		}
	}
	return models
}

func immutableFeatures(t reflect.Type) bool {
	return t == objectsType || t == facetsType || t == coverageType
}

// The feature container types visitFeatures recognizes, resolved once: the
// walk asks for them at every value it visits.
var (
	objectsType  = reflect.TypeFor[schemaext.Objects]()
	facetsType   = reflect.TypeFor[schemaext.Facets]()
	coverageType = reflect.TypeFor[schemaext.Coverage]()
)

// visitFeatures traverses cloned public values, then captures the changed
// collection when the walk writes. It never reaches private maps or mutates an
// interface-owned payload in its source container.
func visitFeatures(value reflect.Value, mode access, walk func(reflect.Value)) bool {
	write := mode == readWrite && value.CanSet()
	switch value.Type() {
	case objectsType:
		objects := must.Must(value.Interface().(schemaext.Objects).All())
		for i, object := range objects {
			walk(reflect.ValueOf(object.Value))
			// A database object's key includes its class, schema, name and
			// cast target. Keep the key derived from the changed declaration
			// so a rename measures the plan, not an inconsistent identity.
			if d, ok := object.Value.(*pgobjects.Definition); write && ok {
				objects[i].Ref = d.Ref()
			}
		}
		if write {
			value.Set(reflect.ValueOf(must.Must(schemaext.NewObjects(objects...))))
		}
		return true
	case facetsType:
		facets, _ := reflect.TypeAssert[schemaext.Facets](value) // The type switch above established the concrete type.
		values := must.Must(facets.Values())
		for _, feature := range values {
			kind := feature.Kind()
			walk(reflect.ValueOf(feature))
			if !write {
				continue
			}
			// Some owners use a field as the facet discriminator. Removing
			// it removes the declaration under that key. Replace requires
			// the original key, even when the changed kind is invalid.
			if feature.Kind() != kind {
				facets = facets.Without(kind)
				continue
			}
			facets = must.Must(facets.Replace(feature))
		}
		if write {
			value.Set(reflect.ValueOf(facets))
		}
		return true
	case coverageType:
		return true
	default:
		return false
	}
}
