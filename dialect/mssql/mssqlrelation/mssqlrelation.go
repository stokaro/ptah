// Package mssqlrelation describes the objects a captured SQL Server security
// policy depends on. It reads captured values only: no database, no source
// file.
package mssqlrelation

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mssql/mssqlschema"
)

// Service reports the tables, argument columns and functions a policy's
// predicates bind. Its zero value is ready for concurrent use.
//
// A policy belongs to its schema and has no table parent, so every table it
// binds is a dependency, and so is every column an argument names and every
// predicate function. SQL Server refuses to drop any of them while the policy
// binds it, measured on SQL Server 2025 (Msg 3729, 5074). The record is
// exhaustive only when every argument is a single column or literal: an
// argument expression may call functions of its own, which are not parsed
// out of it.
type Service struct{}

// DescribeRelations returns one record per value, in input order, with each
// dependency once: tables, then argument columns, then functions.
func (Service) DescribeRelations(ctx context.Context, request schemaext.RelationRequest) (schemaext.RelationResult, error) {
	if ctx == nil {
		return schemaext.RelationResult{}, fmt.Errorf("%w: relation discovery requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return schemaext.RelationResult{}, err
	}
	if platform.NormalizeDialect(request.Target) != platform.SQLServer {
		return schemaext.RelationResult{}, fmt.Errorf("%w: SQL Server security policy relation discovery on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	builder := objectidentity.NewBuilder(request.Identifiers)
	result := schemaext.RelationResult{Complete: true, Values: make([]schemaext.ValueRelations, 0, len(request.Values))}
	for _, value := range request.Values {
		if err := ctx.Err(); err != nil {
			return schemaext.RelationResult{}, err
		}
		var predicates []mssqlschema.Predicate
		switch typed := value.Value.(type) {
		case *mssqlschema.DesiredSecurityPolicy:
			predicates = typed.Predicates
			if typed.ResolveTableSchema {
				predicates = onUnwrittenSchema(predicates)
			}
		case *mssqlschema.ObservedSecurityPolicy:
			predicates = typed.Predicates
		default:
			return schemaext.RelationResult{}, fmt.Errorf("%w: unexpected security policy relation value %T", schemaext.ErrInvalidValue, value.Value)
		}
		result.Values = append(result.Values, describe(builder, value.Subject, predicates))
	}
	return result, ctx.Err()
}

// onUnwrittenSchema returns predicates with no schema on their tables, as a
// declaration that writes none has them. The identity of the table then says so
// and takes the default schema of the request. Named in dbo, a selection of app
// would leave the policy out of the declaration and keep the held one, and the
// plan drops the filter.
func onUnwrittenSchema(predicates []mssqlschema.Predicate) []mssqlschema.Predicate {
	written := slices.Clone(predicates)
	for index := range written {
		written[index].Table.Schema = ""
	}
	return written
}

// describe lists what predicates bind.
func describe(builder objectidentity.Builder, subject schemaext.RelationSubject, predicates []mssqlschema.Predicate) schemaext.ValueRelations {
	record := schemaext.ValueRelations{Subject: subject, Complete: true}
	var tables, columns, functions []objectidentity.ID
	seen := make(map[objectidentity.Key]bool)
	add := func(list *[]objectidentity.ID, ref objectidentity.ID) {
		if !seen[ref.Key()] {
			seen[ref.Key()] = true
			*list = append(*list, ref)
		}
	}
	for _, predicate := range mssqlschema.SortedPredicates(predicates) {
		table := builder.TableParts(predicate.Table.Schema, predicate.Table.Name)
		add(&tables, table)
		function := builder.TableParts(predicate.Function.Schema, predicate.Function.Name)
		function.Kind = objectidentity.KindFunction
		add(&functions, function)
		for _, argument := range predicate.Arguments {
			if column, ok := mssqlschema.ArgumentColumn(argument); ok {
				add(&columns, builder.ColumnParts(predicate.Table.Schema, predicate.Table.Name, column))
			}
			if record.Complete && !mssqlschema.SimpleArgument(argument) {
				record.Complete = false
				record.Reason = fmt.Sprintf("the argument %s of the predicate on %s is an expression, "+
					"and the functions an expression calls are not parsed out of it", argument,
					mssqlschema.ObjectName{Schema: table.Schema.Source, Name: predicate.Table.Name})
			}
		}
	}
	record.Dependencies = slices.Concat(tables, columns, functions)
	return record
}
