package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chworkload"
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
// A server before 24.11 has no workload entities, so the read sends no query
// and records the kind as complete: the set is empty and fully read. That is
// the release [capability.WorkloadEntities] steps at, and the comparison
// reads the key, not this record, to refuse a declared entity there.
//
// From 24.11 both catalogs exist, but system.tables lists a system table only
// to an account granted it. Measured on 24.11.5, 25.8.33 and 26.11.9: an
// account granted SELECT on its own database alone counts neither catalog
// there, and both reads answer code 497. So an account that sees fewer than
// both catalogs, or is refused one, leaves the entities not inspected, and a
// declared entity is undecided rather than planned.
func (r *Reader) readWorkloadEntityState(ctx context.Context, schema *catalog.Database) error {
	major, minor, known := releaseLine(r.version)
	if !known {
		// A reader built without the server's version, such as one a test
		// builds over a fake connection, reads no entity and records nothing.
		return nil
	}
	if major < 24 || major == 24 && minor < 11 {
		return combineWorkloadCoverage(schema, schemaext.Knowledge{State: schemaext.Complete}, nil)
	}
	var tables uint64
	if err := r.db.QueryRowContext(ctx,
		`SELECT count() FROM system.tables WHERE database = 'system' AND name IN ('resources', 'workloads')`).Scan(&tables); err != nil {
		return fmt.Errorf("clickhouse: look up the workload entity catalogs: %w", err)
	}
	if tables < 2 {
		return combineWorkloadCoverage(schema, schemaext.Knowledge{State: schemaext.Uninspected,
			Reason: fmt.Sprintf("the account sees %d of system.resources and system.workloads in system.tables, "+
				"which lists a system table only to an account granted it", tables)}, nil)
	}
	var objects []schemaext.Object
	var unread []schemaext.SubjectCoverage
	for _, catalogTable := range []string{"system.resources", "system.workloads"} {
		read, refused, err := r.readWorkloadCatalog(ctx, catalogTable)
		if err != nil {
			return err
		}
		if refused {
			return combineWorkloadCoverage(schema, schemaext.Knowledge{State: schemaext.Uninspected,
				Reason: "the account may not read " + catalogTable}, nil)
		}
		for _, row := range read {
			ref := chschema.WorkloadEntityRef(row.name)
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

type workloadRow struct{ name, createQuery string }

// releaseLine reads the year and the release of a version such as
// "26.11.9.22". known is false for any other text.
func releaseLine(version string) (major, minor int, known bool) {
	parts := strings.SplitN(version, ".", 3)
	if len(parts) < 2 {
		return 0, 0, false
	}
	major, majorErr := strconv.Atoi(parts[0])
	minor, minorErr := strconv.Atoi(parts[1])
	return major, minor, majorErr == nil && minorErr == nil
}

// readWorkloadCatalog reads every row of one catalog. refused reports an
// account that may not read it.
func (r *Reader) readWorkloadCatalog(ctx context.Context, table string) (rows []workloadRow, refused bool, err error) {
	result, err := r.db.QueryContext(ctx, "SELECT name, create_query FROM "+table+" ORDER BY name")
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

func combineWorkloadCoverage(schema *catalog.Database, knowledge schemaext.Knowledge, unread []schemaext.SubjectCoverage) error {
	known, err := chschema.WorkloadEntityCoverage(schemaext.Observed, knowledge, unread)
	if err != nil {
		return err
	}
	schema.FeatureCoverage, err = schema.FeatureCoverage.Combine(known)
	return err
}
