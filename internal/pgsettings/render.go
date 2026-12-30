package pgsettings

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/internal/sqlident"
)

func quote(identifier string) string { return sqlident.Quote(platform.Postgres, identifier) }

// Clause leaves unrelated facets for their owners. A replica identity
// needs a separate statement even when the table is new.
func Clause(facets schemaext.Facets) (storage, replica string, rest schemaext.Facets, err error) {
	rest = facets
	for _, class := range []string{Access, Storage, Replica} {
		s, ok, readErr := schemaext.FacetAs[*Setting](facets, Kind(class))
		if readErr != nil {
			return "", "", rest, readErr
		}
		if !ok {
			continue
		}
		if err = s.Validate(); err != nil {
			return "", "", rest, err
		}
		rest = rest.Without(s.Kind())
		switch class {
		case Access:
			storage += " USING " + quote(s.Value)
		case Storage:
			if len(s.Parameters) > 0 {
				storage += " WITH (" + strings.Join(s.Parameters, ", ") + ")"
			}
		case Replica:
			replica = s.replicaClause()
		}
	}
	return storage, replica, rest, nil
}

func (s *Setting) replicaClause() string {
	clause := " REPLICA IDENTITY " + s.Value
	if s.Index != "" {
		clause += " " + quote(s.Index)
	}
	return clause
}

func Handlers() []renderer.ExtensionHandler {
	var result []renderer.ExtensionHandler
	for _, class := range Classes() {
		prototype := &Operation{Change{After: Setting{Class: class}}}
		result = append(result, renderer.TypedHandler(prototype, ast.AlterExtension, func(ctx renderer.ExtensionContext, op *Operation) error {
			if platform.NormalizeDialect(ctx.Target) != platform.Postgres || op.After.Class != class {
				return renderer.UnsupportedExtension(ctx.Target, op.Kind(), ast.AlterExtension)
			}
			return op.Change.Validate()
		}, func(ctx renderer.ExtensionContext, op *Operation) ([]string, error) {
			return op.statements(sqlident.QuotePostgresQualified(ctx.Parent.Name))
		}))
	}
	return result
}

func (op *Operation) statements(table string) ([]string, error) {
	alter := "ALTER TABLE " + table
	switch op.After.Class {
	case Replica:
		return []string{alter + op.After.replicaClause() + ";"}, nil
	case Access:
		return []string{alter + " SET ACCESS METHOD " + quote(op.After.Value) + ";"}, nil
	case Storage:
		before := map[string]string{}
		for _, entry := range op.Before.Parameters {
			k, v, _ := strings.Cut(entry, "=")
			before[k] = v
		}
		var set, reset, statements []string
		for _, entry := range op.After.Parameters {
			k, v, _ := strings.Cut(entry, "=")
			if before[k] != v {
				set = append(set, entry)
			}
			delete(before, k)
		}
		for _, entry := range op.Before.Parameters {
			k, _, _ := strings.Cut(entry, "=")
			if _, ok := before[k]; ok {
				reset = append(reset, k)
			}
		}
		if len(set) > 0 {
			statements = append(statements, alter+" SET ("+strings.Join(set, ", ")+");")
		}
		if len(reset) > 0 {
			statements = append(statements, alter+" RESET ("+strings.Join(reset, ", ")+");")
		}
		return statements, nil
	default:
		return nil, fmt.Errorf("unknown PostgreSQL table setting %q", op.After.Class)
	}
}
