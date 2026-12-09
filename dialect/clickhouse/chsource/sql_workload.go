package chsource

import (
	"fmt"

	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chworkload"
)

const (
	sqlCreateResource = "create-resource"
	sqlCreateWorkload = "create-workload"
)

// readWorkloadEntity reads one CREATE RESOURCE or CREATE WORKLOAD statement as
// the declaration of a workload entity. A form the model does not hold, such
// as a CPU resource or ON CLUSTER, is refused by name: accepting it as
// nothing would let a plan drop the entity the author declared.
func readWorkloadEntity(claim sqlext.Claim) (sqlext.Value, error) {
	statement, err := chworkload.Parse(claim.Text)
	if err != nil {
		return sqlext.Value{}, fmt.Errorf("%w: %w", schemaext.ErrInvalidValue, err)
	}
	object, err := chschema.DesiredWorkloadEntityObject(chschema.WorkloadEntityRef(statement.Name),
		chschema.DesiredWorkloadEntity{WorkloadEntity: statement.Entity})
	if err != nil {
		return sqlext.Value{}, err
	}
	declared := object.Value.(*chschema.DesiredWorkloadEntity)
	operation := &chast.WorkloadEntity{Name: statement.Name, Change: chdiff.WorkloadEntity{After: declared.Copy()}}
	return sqlext.Value{Statement: operation, Objects: []schemaext.Object{object}}, nil
}
