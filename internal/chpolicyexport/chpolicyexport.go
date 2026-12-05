// Package chpolicyexport prepares the ClickHouse row policies of a database
// read for a schema written from it: the file ptah db read, ptah schema
// inspect and ptah introspect write, and the desired schema a database or a
// replayed migration directory stands for in a comparison. A read holds two
// kinds of policy that no source can declare, and this package says what such
// a schema does with each rather than letting the writer or the comparison
// refuse the whole database.
//
// A policy whose table the read does not hold is one ClickHouse kept when the
// table was dropped: the server binds a policy to a table name, so the policy
// applies to the next table created under that name. The read holds it as an
// object, which a comparison plans for, and no source can declare it without
// its table. [Without] leaves it out of the schema and warns about it, naming
// the statement that drops it: a source describes every row policy, so
// applying the written schema drops the policy.
//
// A policy the read could not describe, such as one written ON db.* or one on
// a view, is a coverage record rather than an object, so the writer of each
// format leaves it out. A SQL export names it in a comment and an HCL export
// in its header; [ReportUndescribed] names it for a format that has no place
// for either, such as Go annotations. A comparison keeps it unless the plan
// drops its view. These export notices describe the read, not the plan.
package chpolicyexport

import (
	"context"
	"fmt"
	"io"
	"log/slog"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chrender"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chpolicysource"
	"ptah.run/internal/rundiag"
)

// Without returns schema without the ClickHouse row policies it holds for a
// table it does not hold, and warns on w about each, naming the DROP ROW
// POLICY statement that removes it. A ClickHouse read describes the tables of
// one database and names a policy's table in that database, so a policy is
// matched to a table by name. A schema holding no such policy is returned
// unchanged, and so is a nil one. The result shares nothing it changes with
// schema.
func Without(ctx context.Context, w io.Writer, schema *catalog.Database) (*catalog.Database, error) {
	outlived, err := outlivedPolicies(schema)
	if err != nil || len(outlived) == 0 {
		return schema, err
	}
	left := make(map[objectidentity.Key]bool, len(outlived))
	for _, policy := range outlived {
		left[policy.ref.Key()] = true
		named := policy.String()
		line := fmt.Sprintf("%s is left out: the database holds it for a table it does not hold, and applies it to the next table "+
			"created under that name; no schema can declare it, so applying a schema written from this read drops it with %s", named, policy.Drop)
		_ = rundiag.Warn(ctx, w, rundiag.LeftOutRowPolicies, rundiag.Record{Key: line, Line: line,
			Attrs: []slog.Attr{slog.String("object", named), slog.String("statement", policy.Drop)}})
	}
	result := *schema
	result.FeatureObjects = schema.FeatureObjects.Select(func(ref objectidentity.ID) bool { return !left[ref.Key()] })
	return &result, nil
}

// OutlivedPolicy is a ClickHouse row policy a schema holds for a table it does
// not hold: one the server kept when the table was dropped.
type OutlivedPolicy struct {
	// Name is the policy's name, and Table the name of the table it is for.
	Name, Table string
	// Drop is the DROP ROW POLICY statement that removes the policy, as a plan
	// renders it.
	Drop string
	ref  objectidentity.ID
}

// String names the policy as a diagnostic does.
func (p OutlivedPolicy) String() string {
	return fmt.Sprintf("ClickHouse row policy %q on table %q", p.Name, p.Table)
}

// Outlived returns the ClickHouse row policies schema holds for a table it
// does not hold, in the order schema holds them: the policies [Without] leaves
// out, so a schema written from the read, or a dev database built from it,
// never holds them. A nil schema holds none.
func Outlived(schema *catalog.Database) ([]OutlivedPolicy, error) {
	return outlivedPolicies(schema)
}

func outlivedPolicies(schema *catalog.Database) ([]OutlivedPolicy, error) {
	if schema == nil {
		return nil, nil
	}
	held := make(map[string]bool, len(schema.Tables))
	for _, table := range schema.Tables {
		held[table.Name] = true
	}
	objects, err := schema.FeatureObjects.All()
	if err != nil {
		return nil, err
	}
	var outlived []OutlivedPolicy
	for _, object := range objects {
		if object.Ref.Kind != objectidentity.Kind(chschema.RowPolicyKind) || held[object.Ref.Parent.Source] {
			continue
		}
		statement, err := dropStatement(object)
		if err != nil {
			return nil, err
		}
		outlived = append(outlived, OutlivedPolicy{
			Name: object.Ref.Name.Source, Table: object.Ref.Parent.Source, Drop: statement, ref: object.Ref,
		})
	}
	return outlived, nil
}

// Declarable returns schema as a source can declare it, for a comparison
// that reaches the database read: without the policies [Without] leaves out,
// and without the records of the policies the read could not describe, such
// as one written ON db.*, each named on w as [ReportUndescribed] names it. A
// desired side holds no table such a record could sit below, so the
// comparison has nothing to compare it beside; without the record, the kind's
// own knowledge says the policy is not declared, and a current side that
// holds it keeps it as a policy its own read could not describe, unless the
// plan drops its view. A schema holding neither is returned unchanged, and so
// is a nil one. The result shares nothing it changes with schema.
func Declarable(ctx context.Context, w io.Writer, schema *catalog.Database) (*catalog.Database, error) {
	result, err := Without(ctx, w, schema)
	if err != nil || result == nil {
		return result, err
	}
	undescribed := chpolicysource.Undescribed(result.FeatureCoverage)
	if len(undescribed) == 0 {
		return result, nil
	}
	ReportUndescribed(ctx, w, result.FeatureCoverage)
	left := make(map[objectidentity.Key]bool, len(undescribed))
	for _, record := range undescribed {
		left[record.Subject.Key()] = true
	}
	declarable := *result
	declarable.FeatureCoverage = result.FeatureCoverage.SelectSubjects(func(subject objectidentity.ID) bool { return !left[subject.Key()] })
	return &declarable, nil
}

// databaseWide is the table name a ClickHouse read records a policy written
// ON db.* under (see [chschema.ValidateRowPolicyRef]).
const databaseWide = "*"

// ReportUndescribed warns on w about each row policy coverage records as met
// and not described: the policies an export to a format with no comment of
// its own leaves out.
func ReportUndescribed(ctx context.Context, w io.Writer, coverage schemaext.Coverage) {
	for _, record := range chpolicysource.Undescribed(coverage) {
		named := fmt.Sprintf("ClickHouse row policy %q on %q", record.Subject.Name.Source, record.Subject.Parent.Source)
		if record.Subject.Parent.Source == databaseWide {
			named = fmt.Sprintf("ClickHouse row policy %q on every table of the database", record.Subject.Name.Source)
		}
		line := fmt.Sprintf("%s is left out: %s", named, record.Knowledge.Reason)
		_ = rundiag.Warn(ctx, w, rundiag.LeftOutRowPolicies, rundiag.Record{Key: line, Line: line,
			Attrs: []slog.Attr{slog.String("object", named), slog.String("cause", string(record.Knowledge.Reason))}})
	}
}

// dropStatement is the statement that drops the policy object holds.
func dropStatement(object schemaext.Object) (string, error) {
	observed, ok := object.Value.(*chschema.ObservedRowPolicy)
	if !ok {
		return "", fmt.Errorf("%w: ClickHouse row policy %s is %T, not an observation", schemaext.ErrInvalidValue, object.Ref, object.Value)
	}
	registry, err := chrender.Registry()
	if err != nil {
		return "", err
	}
	operation := &chast.RowPolicy{Database: chschema.RowPolicyDatabase(object.Ref), Table: object.Ref.Parent.Source,
		Name: object.Ref.Name.Source, Change: *chdiff.NewRowPolicy(observed, nil)}
	statements, err := registry.Render(renderer.ExtensionContext{Target: platform.ClickHouse,
		Capabilities: capability.Capabilities{}.With(capability.RowLevelSecurity, true)}, ast.StatementExtension, operation)
	if err != nil {
		return "", err
	}
	if len(statements) != 1 {
		return "", fmt.Errorf("%w: dropping ClickHouse row policy %s rendered %d statements", schemaext.ErrInvalidValue, object.Ref, len(statements))
	}
	return statements[0], nil
}
