// Package pgeffects describes what a common statement does to the relations,
// columns, constraints, routines and roles it names: which ones it creates,
// changes or drops, and which declared types it uses. Feature owners order
// their operations against these effects, both in a migration plan and in a
// whole-schema render. The PostgreSQL-family
// hosts and the SQL Server host read it, since the nodes it reads are the
// common ones both plan. A statement it does not know keeps an unknown
// footprint; nothing here is invented.
package pgeffects

import (
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/schemaext"
	"ptah.run/internal/routineargs"
	"ptah.run/internal/typeorder"
)

// Sequence returns the effects of each statement in order. A statement can
// name an object an earlier one created -- CREATE OR REPLACE of a view the
// sequence created, an ALTER after a CREATE -- which a reading of one
// statement cannot tell; the object's history in the sequence can, so a
// second creation reads as a change. A write after a drop that is not a
// creation keeps an unknown footprint rather than an invented one.
func Sequence(builder objectidentity.Builder, nodes []ast.Node) [][]plangraph.Effect {
	writes := make(map[objectidentity.Key]plangraph.Action)
	result := make([][]plangraph.Effect, len(nodes))
	for i, node := range nodes {
		result[i] = lifecycle(writes, Statement(builder, node))
	}
	return result
}

// Statement describes the objects one statement creates, changes or drops,
// read on its own: tables, the columns and named constraints an ALTER TABLE adds
// or drops, views and materialized views, functions and procedures, roles, and
// the schema a CREATE SCHEMA creates. Any other statement
// keeps an unknown footprint, and the result is nil; so does an object with no
// name, which names nothing an owner could order itself against.
//
// A routine's identity carries its input argument types, the list that tells
// PostgreSQL's overloads apart: parameter names, modes, defaults and OUT
// arguments are not part of it, and a type modifier is not either, so a
// creation and a drop of one routine name one identity whichever way each
// spells its arguments. CREATE OR REPLACE changes a routine that exists. A
// routine dropped by name alone names whichever overload the server resolves,
// so the statement keeps an unknown footprint rather than claiming the
// zero-argument one.
func Statement(builder objectidentity.Builder, node ast.Node) []plangraph.Effect {
	effects := statement(builder, node)
	if slices.ContainsFunc(effects, func(effect plangraph.Effect) bool { return effect.Subject.Name.Normalized == "" }) {
		return nil
	}
	return effects
}

func statement(builder objectidentity.Builder, node ast.Node) []plangraph.Effect {
	switch typed := node.(type) {
	case *ast.CreateTableNode:
		return []plangraph.Effect{{Subject: builder.Table(typed.Name), Action: plangraph.Create}}
	case *ast.DropTableNode:
		names := typed.Names
		if len(names) == 0 {
			names = []string{typed.Name}
		}
		var effects []plangraph.Effect
		for _, name := range names {
			effects = append(effects, plangraph.Effect{Subject: builder.Table(name), Action: plangraph.Drop})
		}
		return dedupe(effects)
	case *ast.AlterTableNode:
		return alterTableEffects(builder, typed)
	case *ast.CreateFunctionNode:
		action := plangraph.Create
		if typed.Replace {
			action = plangraph.Alter
		}
		return []plangraph.Effect{{Subject: routine(builder, typed, typed.Name, typed.Parameters), Action: action}}
	case *ast.DropFunctionNode:
		var effects []plangraph.Effect
		for _, target := range typed.Targets() {
			if target.Parameters == nil {
				return nil
			}
			effects = append(effects, plangraph.Effect{Subject: routine(builder, typed, target.Name, *target.Parameters), Action: plangraph.Drop})
		}
		return effects
	case *ast.CreateRoleNode:
		return []plangraph.Effect{{Subject: builder.Role(typed.Name), Action: plangraph.Create}}
	case *ast.AlterRoleNode:
		return []plangraph.Effect{{Subject: builder.Role(typed.Name), Action: plangraph.Alter}}
	case *ast.DropRoleNode:
		return []plangraph.Effect{{Subject: builder.Role(typed.Name), Action: plangraph.Drop}}
	case *ast.CreateViewNode:
		action := plangraph.Create
		if typed.Replace {
			action = plangraph.Alter
		}
		return []plangraph.Effect{{Subject: relation(builder, objectidentity.KindView, typed.Name), Action: action}}
	case *ast.CreateMaterializedViewNode:
		return []plangraph.Effect{{Subject: relation(builder, objectidentity.KindMatView, typed.Name), Action: plangraph.Create}}
	case *ast.CreateSchemaNode:
		return []plangraph.Effect{{Subject: Schema(builder, typed.Name), Action: plangraph.Create}}
	default:
		return nil
	}
}

// Schema is the identity of the schema name, compared as the engine compares
// the schema part of a table's name. An owner that reads a schema, such as a
// publication of every table in it, reads this identity, so that the read
// matches the CREATE SCHEMA [Statement] describes.
func Schema(builder objectidentity.Builder, name string) objectidentity.ID {
	return objectidentity.ID{Kind: objectidentity.KindSchema, Name: builder.TableParts("", name).Name}
}

// TypeReads returns a read of each of types that a statement uses as it
// creates or changes an object: the type of each column a CREATE TABLE
// declares, of a column an ALTER TABLE adds or gives another type, and of a
// routine's arguments and result. A feature owner that creates one of those
// types orders it before the statement through these reads. Any other
// statement reads none, and a type outside types is not read: a common enum,
// a built-in type and a type the plan does not know order nothing.
func TypeReads(node ast.Node, types []schemaext.DefinedType) []plangraph.Effect {
	return typeorder.Reads(TypeSpellings(node), types)
}

// TypeSpellings returns the types [TypeReads] resolves, so a walk over
// several statements can resolve their references against one type index.
func TypeSpellings(node ast.Node) []string {
	var spellings []string
	switch typed := node.(type) {
	case *ast.CreateTableNode:
		for _, column := range typed.Columns {
			if column != nil {
				spellings = append(spellings, column.Type)
			}
		}
	case *ast.AlterTableNode:
		for _, operation := range typed.Operations {
			switch column := operation.(type) {
			case *ast.AddColumnOperation:
				if column.Column != nil {
					spellings = append(spellings, column.Column.Type)
				}
			case *ast.ModifyColumnOperation:
				if column.Column != nil {
					spellings = append(spellings, column.Column.Type)
				}
			case *ast.AlterColumnOperation:
				if column.Action == ast.AlterColumnSetType {
					spellings = append(spellings, column.Type)
				}
			}
		}
	case *ast.CreateFunctionNode:
		spellings = append(routineargs.ArgumentTypes(typed.Parameters), routineargs.ResultTypes(typed.Returns)...)
	}
	return spellings
}

// CreatesView reports a statement that creates a view or a materialized view,
// the relations that may read a feature object.
func CreatesView(effects []plangraph.Effect) bool {
	return slices.ContainsFunc(effects, func(effect plangraph.Effect) bool {
		return effect.Action == plangraph.Create && (effect.Subject.Kind == objectidentity.KindView || effect.Subject.Kind == objectidentity.KindMatView)
	})
}

func lifecycle(writes map[objectidentity.Key]plangraph.Action, effects []plangraph.Effect) []plangraph.Effect {
	if effects == nil {
		return nil
	}
	result := make([]plangraph.Effect, 0, len(effects))
	for _, effect := range effects {
		key := effect.Subject.Key()
		previous := writes[key]
		switch {
		case previous == plangraph.Drop && effect.Action != plangraph.Create:
			continue
		case effect.Action == plangraph.Create && previous != "" && previous != plangraph.Drop:
			effect.Action = plangraph.Alter
		}
		writes[key] = effect.Action
		result = append(result, effect)
	}
	return result
}

// routine is the identity of the function or the procedure a statement names,
// by its input argument types.
func routine(builder objectidentity.Builder, node interface{ IsProcedure() bool }, name, arguments string) objectidentity.ID {
	ref := builder.Function(name, routineargs.InputTypes(arguments))
	if node.IsProcedure() {
		ref.Kind = objectidentity.KindProcedure
	}
	return ref
}

func relation(builder objectidentity.Builder, kind objectidentity.Kind, name string) objectidentity.ID {
	table := builder.Table(name)
	table.Kind = kind
	return table
}

func dedupe(effects []plangraph.Effect) []plangraph.Effect {
	seen := make(map[objectidentity.Key]bool, len(effects))
	return slices.DeleteFunc(effects, func(effect plangraph.Effect) bool {
		key := effect.Subject.Key()
		if seen[key] {
			return true
		}
		seen[key] = true
		return false
	})
}

func alterTableEffects(builder objectidentity.Builder, node *ast.AlterTableNode) []plangraph.Effect {
	effects := []plangraph.Effect{{Subject: builder.Table(node.Name), Action: plangraph.Alter}}
	for _, operation := range node.Operations {
		switch column := operation.(type) {
		case *ast.AddColumnOperation:
			if column.Column != nil {
				effects = append(effects, plangraph.Effect{Subject: builder.Column(node.Name, column.Column.Name), Action: plangraph.Create})
			}
		case *ast.DropColumnOperation:
			effects = append(effects, plangraph.Effect{Subject: builder.Column(node.Name, column.ColumnName), Action: plangraph.Drop})
		case *ast.AddConstraintOperation:
			if column.Constraint != nil && column.Constraint.Name != "" {
				effects = append(effects, plangraph.Effect{Subject: builder.Constraint(node.Name, column.Constraint.Name), Action: plangraph.Create})
			}
		case *ast.DropConstraintOperation:
			if column.ConstraintName != "" {
				effects = append(effects, plangraph.Effect{Subject: builder.Constraint(node.Name, column.ConstraintName), Action: plangraph.Drop})
			}
		}
	}
	return dedupe(effects)
}
