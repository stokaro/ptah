package chast

import (
	"encoding/json"
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
)

// WorkloadEntityKind identifies one workload entity statement.
const WorkloadEntityKind schemaext.Kind = "ptah.run/clickhouse/workload-entity-operation"

// WorkloadEntity creates, replaces or drops one workload entity. A nil
// Change.Before requests CREATE RESOURCE or CREATE WORKLOAD, a nil
// Change.After DROP RESOURCE or DROP WORKLOAD, and both CREATE OR REPLACE.
// Use it as an ast.ExtensionStatement: an entity belongs to the server, not
// to a database or a table.
type WorkloadEntity struct {
	Name   string                `json:"name"`
	Change chdiff.WorkloadEntity `json:"change"`
}

// Kind returns the stable operation identity.
func (*WorkloadEntity) Kind() schemaext.Kind { return WorkloadEntityKind }

// CloneExtension returns an independent operation. A nil receiver remains
// typed nil.
func (v *WorkloadEntity) CloneExtension() ast.ExtensionPayload { return v.Copy() }

// Copy is [WorkloadEntity.CloneExtension] without the interface. A nil
// receiver returns nil.
func (v *WorkloadEntity) Copy() *WorkloadEntity {
	if v == nil {
		return nil
	}
	return &WorkloadEntity{Name: v.Name, Change: *v.Change.Copy()}
}

// Subject returns the entity's identity.
func (v *WorkloadEntity) Subject() objectidentity.ID { return chschema.WorkloadEntityRef(v.Name) }

// Validate refuses an invalid identity or change.
func (v *WorkloadEntity) Validate() error {
	if v == nil {
		return fmt.Errorf("%w: ClickHouse workload entity operation is nil", schemaext.ErrInvalidValue)
	}
	if err := chschema.ValidateWorkloadEntityRef(v.Subject()); err != nil {
		return err
	}
	return chdiff.ValidateWorkloadEntity(&v.Change)
}

// Effect is the change's lifecycle effect.
func (v *WorkloadEntity) Effect() schemaext.Effect {
	if v == nil {
		return schemaext.Effect{}
	}
	return v.Change.Effect()
}

// SchemaChange reports the logical action for schema-change reports.
func (v *WorkloadEntity) SchemaChange() ast.ExtensionChange {
	switch {
	case v.Change.Before == nil:
		return ast.ExtensionChange{Action: ast.ExtensionAdd, Name: v.Name}
	case v.Change.After == nil:
		return ast.ExtensionChange{Action: ast.ExtensionDrop, Name: v.Name}
	default:
		return ast.ExtensionChange{Action: ast.ExtensionModify, Name: v.Name}
	}
}

var workloadEntityShape = schemaext.ObjectShape{Name: "ClickHouse workload entity operation",
	Allowed: []string{"name", "change"}, Required: []string{"name", "change"}}

// workloadEntityCodec is the operation codec. The change takes its own
// codec's wire form. Every refusal is a [schemaext.InvalidModelError].
func workloadEntityCodec() schemaext.Codec {
	change := chdiff.WorkloadEntityCodecs()[0]
	return schemaext.ModelCodec[*WorkloadEntity]{
		Prototype: &WorkloadEntity{}, Representation: schemaext.Operation, Version: 1,
		Definition: json.RawMessage(fmt.Sprintf(`{"name":"the entity's name, which resources and workloads share","change":%s}`, change.Definition)),
		Shape: func(data json.RawMessage) error {
			fields, err := schemaext.DecodeObject(data, workloadEntityShape)
			if err != nil {
				return err
			}
			_, err = change.Decode(fields["change"])
			return err
		},
		Validate: (*WorkloadEntity).Validate,
		Clone:    (*WorkloadEntity).Copy,
	}.Codec()
}
