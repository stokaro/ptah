// Package genexprprobe turns a desired schema into the probes that ask a dev
// database how it spells each declared generated expression.
//
// It exists as its own package because the two halves it joins may not import
// each other: [ptah.run/internal/dbexprprobe] must stay free of the
// renderer, and the renderer knows nothing about connections. What is left
// over is this — a pure function from a declaration to a list of statements.
package genexprprobe

import (
	"context"
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/dbexprprobe"
	"ptah.run/internal/modelast"
)

// For returns one probe per declared table that carries a generated column, and
// nothing for a target that stores the expression it was given.
//
// Expressions can refer to sibling columns. Keep their types and collations
// but leave out constraints. Referenced tables may be missing in an empty dev
// database, and constraint names can collide in one that holds the schema.
//
// All probe tables are rendered in one selected batch. Missing output, reported
// omissions, refusal, service failure, or cancellation returns no probes.
func For(ctx context.Context, service renderer.Service, dialect string, caps capability.Capabilities, declared *schemamodel.Database) ([]dbexprprobe.GeneratedExpressionProbe, error) {
	if err := schemaext.RequireRuntime(ctx, service); err != nil {
		return nil, err
	}
	if declared == nil || !rewritesStoredExpressions(dialect) {
		return nil, nil
	}

	var probes []dbexprprobe.GeneratedExpressionProbe
	var nodes []ast.Node
	for _, table := range declared.Tables {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		fields := fieldsForTable(declared, table)
		desired := generatedColumnNames(fields)
		if len(desired) == 0 {
			continue
		}
		probeTable := dbexprprobe.GeneratedExpressionProbeTable(len(probes))
		node := modelast.FromTable(table, fields, declared.Enums, dialect)
		if node == nil {
			continue
		}
		probe := ast.NewCreateTable(probeTable)
		for _, col := range node.Columns {
			probe.AddColumn(&ast.ColumnNode{
				Name: col.Name, Type: col.Type, TypeRawSQL: col.TypeRawSQL, TypeIsDeclaredText: col.TypeIsDeclaredText,
				EnumType: col.EnumType, Nullable: true, Collate: col.Collate,
				GeneratedExpression: col.GeneratedExpression, GeneratedKind: col.GeneratedKind,
			})
		}
		nodes = append(nodes, probe)
		probes = append(probes, dbexprprobe.GeneratedExpressionProbe{
			Schema:     table.Schema,
			Table:      table.Name,
			ProbeTable: probeTable,
			Generated:  desired,
		})
	}
	if len(probes) == 0 {
		return nil, nil
	}
	result, err := renderer.Render(ctx, service, renderer.Request{Target: dialect, Capabilities: caps, Nodes: nodes})
	if err != nil {
		return nil, fmt.Errorf("render generated-expression probes: %w", err)
	}
	if len(result.Omissions) != 0 {
		return nil, fmt.Errorf("%w: generated-expression probe rendering omitted declarations", ptaherr.ErrUnsupportedFeature)
	}
	fragments, err := result.SQLFragments()
	if err != nil {
		return nil, err
	}
	for index, fragment := range fragments {
		// Oracle's driver refuses a terminator on a single statement.
		statement := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(fragment), ";"))
		if statement == "" {
			return nil, fmt.Errorf("%w: generated-expression probe %s produced no SQL", renderer.ErrInvalidResult, probes[index].ProbeTable)
		}
		probes[index].Create = statement
	}
	return probes, nil
}

// rewritesStoredExpressions reports that the target stores a rewrite of a
// generated column's expression rather than the text it was given, which is the
// only case a probe is worth its round trip. It reads the descriptor field the
// comparison reads, so an engine that sets it gets its probes as well.
func rewritesStoredExpressions(dialect string) bool {
	described, _ := platform.Lookup(dialect)
	return described.Comparison.RewritesGeneratedExpressions
}

func fieldsForTable(declared *schemamodel.Database, table schemamodel.Table) []schemamodel.Field {
	var fields []schemamodel.Field
	for _, field := range declared.Fields {
		if field.StructName == table.StructName {
			fields = append(fields, field)
		}
	}
	return fields
}

func generatedColumnNames(fields []schemamodel.Field) []string {
	var names []string
	for _, field := range fields {
		if strings.TrimSpace(field.GeneratedExpression) != "" {
			names = append(names, field.Name)
		}
	}
	return names
}
