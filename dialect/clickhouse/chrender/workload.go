package chrender

import (
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/internal/chworkload"
)

func validateWorkloadEntity(ctx renderer.ExtensionContext, op *chast.WorkloadEntity) error {
	if ctx.Target != platform.ClickHouse {
		return fmt.Errorf("%w: ClickHouse workload entity operation on %q", ptaherr.ErrUnsupportedDialect, ctx.Target)
	}
	return op.Validate()
}

// renderWorkloadEntity writes one statement for the transition.
//
// Measured on 24.11.5, 25.8.33 and 26.11.9: there is no ALTER WORKLOAD or
// ALTER RESOURCE, and CREATE OR REPLACE changes a workload's parent and
// settings, or a disk resource's clauses, in place, keeping every entity that
// refers to it. So a change is CREATE OR REPLACE, never a drop followed by a
// create, which the server refuses for an entity another one refers to. A
// creation is a plain CREATE, which fails if the name is taken by a resource
// or a workload, and a drop is a plain DROP, which fails while another entity
// refers to it.
func renderWorkloadEntity(_ renderer.ExtensionContext, op *chast.WorkloadEntity) ([]string, error) {
	if op.Change.After == nil {
		return []string{chworkload.Drop(op.Change.Before.Noun(), op.Name) + ";"}, nil
	}
	if op.Change.Before == nil {
		return []string{chworkload.Create(op.Name, op.Change.After.WorkloadEntity) + ";"}, nil
	}
	return []string{chworkload.Replace(op.Name, op.Change.After.WorkloadEntity) + ";"}, nil
}
