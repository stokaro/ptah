package clickhouse

import (
	"context"
	"errors"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chworkload"
	"ptah.run/internal/readscope"
)

// readWorkloadEntityState adds the server's workload entities to schema: the
// resources and workloads the model describes as feature objects, and a
// coverage record for each it cannot describe, such as a CPU resource.
//
// Both catalogs return the entity's definition only as its statement,
// measured on 24.11.5, 25.8.33 and 26.11.9: system.workloads has name, parent
// and create_query, system.resources has name, read_disks, write_disks, unit
// (26.11 only) and create_query, and a workload's settings are nowhere but in
// create_query. So the read parses create_query with the grammar a declaration
// is read with, and the server writes it in one canonical spelling: keywords
// in upper case, a name quoted only where it must be, and each setting value
// as it was written.
//
// Whether the server holds workload entities at all is the question
// [capability.WorkloadEntities] answers, and the read asks it of the
// capability ladder for the server's own version, the predicate the
// comparison reads through the key. It does not ask the reader's
// capabilities: they are what the run plans for, which --server-version can
// pin to another release, and a version the ladder cannot read resolves them
// to the dialect default, which lacks the key. A server without the key has
// no workload entities, so the read sends no query and records the kind as
// complete: the set is empty and fully read. A version the ladder cannot
// read, or none, such as a reader a test builds over a fake connection, reads
// no entity and records nothing, so the kind stays not inspected rather than
// claiming none.
//
// Where the server holds them, both catalogs exist, but system.tables lists a
// system table only to an account granted it. Measured on 24.11.5, 25.8.33
// and 26.11.9: an account granted SELECT on its own database alone counts
// neither catalog there, and both reads answer code 497. So an account that
// sees fewer than both catalogs, or is refused one, leaves the entities not
// inspected, and a declared entity is undecided rather than planned; see
// [leaveWorkloadEntitiesUninspected].
//
// The read leaves out what the server creates by itself; see
// [Reader.declaredWorkloadRows].
func (r *Reader) readWorkloadEntityState(ctx context.Context, schema *catalog.Database) error {
	server := capability.ResolveServerVersion(platform.ClickHouse, r.version)
	if !server.Recognized {
		return nil
	}
	if !server.Capabilities.Has(capability.WorkloadEntities) {
		return combineWorkloadCoverage(schema, schemaext.Knowledge{State: schemaext.Complete}, nil)
	}
	var tables uint64
	if err := r.db.QueryRowContext(ctx,
		`SELECT count() FROM system.tables WHERE database = 'system' AND name IN ('resources', 'workloads')`).Scan(&tables); err != nil {
		return fmt.Errorf("clickhouse: look up the workload entity catalogs: %w", err)
	}
	if tables < 2 {
		return leaveWorkloadEntitiesUninspected(schema, fmt.Sprintf("the account sees %d of system.resources and "+
			"system.workloads in system.tables, which lists a system table only to an account granted it", tables))
	}
	declared, err := r.declaredWorkloadRows(ctx)
	if err != nil {
		return err
	}
	var objects []schemaext.Object
	var unread []schemaext.SubjectCoverage
	for _, catalogTable := range []string{"system.resources", "system.workloads"} {
		read, refused, err := r.readWorkloadCatalog(ctx, catalogTable, declared)
		if err != nil {
			return err
		}
		if refused {
			return leaveWorkloadEntitiesUninspected(schema, "the account may not read "+catalogTable)
		}
		for _, row := range read {
			ref := chschema.WorkloadEntityRef(row.name)
			// An entity the server held before the run is the server's, not
			// the run's: the snapshot of what the run built leaves it out,
			// and the caller names it (readscope.Held).
			if readscope.LeaveOut(ctx, ref) {
				continue
			}
			statement, err := chworkload.Parse(row.createQuery)
			if err != nil || statement.Name != row.name {
				reason := fmt.Sprintf("the server defines it as %q, a form Ptah does not model", row.createQuery)
				if errors.Is(err, chworkload.ErrUnsupportedForm) {
					reason = err.Error()
				}
				unread = append(unread, schemaext.SubjectCoverage{Kind: chschema.WorkloadEntityKind, Subject: ref,
					Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: reason}})
				continue
			}
			object, err := chschema.ObservedWorkloadEntityObject(ref, chschema.ObservedWorkloadEntity{WorkloadEntity: statement.Entity})
			if err != nil {
				return fmt.Errorf("clickhouse: read workload entity %q: %w", row.name, err)
			}
			objects = append(objects, object)
		}
	}
	read, err := schemaext.NewObjects(objects...)
	if err != nil {
		return err
	}
	if schema.FeatureObjects, err = schema.FeatureObjects.Merge(read); err != nil {
		return err
	}
	return combineWorkloadCoverage(schema, schemaext.Knowledge{State: schemaext.Complete}, unread)
}

// declaredWorkloadRows returns the condition that selects, from either
// workload entity catalog, the rows somebody declared.
//
// ClickHouse 26.12 holds entities nobody declared and marks them implicit in
// the source column of both catalogs. Measured on 26.12.4: system.workloads
// always has a root workload with an empty name, which no statement can name,
// and the server settings implicit_default_workload,
// workloads_respect_server_cpu_limit and workloads_respect_server_memory_limit
// add the workload default and the resources __server_cpu__ and
// __server_memory__. Their create_query describes them and cannot be executed,
// and CREATE WORKLOAD default succeeds beside the implicit one. So an implicit
// entity is no part of a schema.
//
// The condition names source only where both catalogs show it. The question
// goes to system.columns rather than to the server's version, because the
// server lists a column there only to an account that may read it: on 26.12.4
// an account granted SELECT on name and create_query alone does not see source
// and gets code 497 for naming it. That account still sees the root workload,
// so the condition always leaves out an empty name.
func (r *Reader) declaredWorkloadRows(ctx context.Context) (string, error) {
	var sources uint64
	if err := r.db.QueryRowContext(ctx, `SELECT count() FROM system.columns `+
		`WHERE database = 'system' AND table IN ('resources', 'workloads') AND name = 'source'`).Scan(&sources); err != nil {
		return "", fmt.Errorf("clickhouse: look up the source of workload entities: %w", err)
	}
	if sources < 2 {
		return "name != ''", nil
	}
	return "name != '' AND source != 'implicit'", nil
}

type workloadRow struct{ name, createQuery string }

// readWorkloadCatalog reads the rows of one catalog that the condition
// selects. refused reports an account that may not read it.
func (r *Reader) readWorkloadCatalog(ctx context.Context, table, condition string) (rows []workloadRow, refused bool, err error) {
	result, err := r.db.QueryContext(ctx, "SELECT name, create_query FROM "+table+" WHERE "+condition+" ORDER BY name")
	if err != nil {
		if isAccessDenied(err) {
			return nil, true, nil
		}
		return nil, false, fmt.Errorf("clickhouse: read %s: %w", table, err)
	}
	defer func() { _ = result.Close() }()
	for result.Next() {
		var row workloadRow
		if err := result.Scan(&row.name, &row.createQuery); err != nil {
			return nil, false, fmt.Errorf("clickhouse: read %s: %w", table, err)
		}
		rows = append(rows, row)
	}
	if err := result.Err(); err != nil {
		return nil, false, fmt.Errorf("clickhouse: read %s: %w", table, err)
	}
	return rows, false, nil
}

// leaveWorkloadEntitiesUninspected records in schema that the account could
// not inspect the server's workload entities, for reason: the model as not
// inspected, and the [chschema.WorkloadEntityNotDescribed] record, which a
// document exported from the read carries in its header, as a refused row
// policy read carries `not-described policy`. A comparison concludes nothing
// about an entity from either. Without the header record, a document
// exported from the read says nothing about workload entities, and its reader
// cannot tell that the export left them out.
func leaveWorkloadEntitiesUninspected(schema *catalog.Database, reason string) error {
	schema.NotDescribed = schema.NotDescribed.With(coverage.Refused(chschema.WorkloadEntityNotDescribed))
	return combineWorkloadCoverage(schema, schemaext.Knowledge{State: schemaext.Uninspected, Reason: reason}, nil)
}

func combineWorkloadCoverage(schema *catalog.Database, knowledge schemaext.Knowledge, unread []schemaext.SubjectCoverage) error {
	known, err := chschema.WorkloadEntityCoverage(schemaext.Observed, knowledge, unread)
	if err != nil {
		return err
	}
	schema.FeatureCoverage, err = schema.FeatureCoverage.Combine(known)
	return err
}
