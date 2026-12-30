package pgobjects

import (
	"cmp"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
)

// Preview records declarations that would change the behavior of later
// statements or reach outside the dev database. A foreign table has an
// empty ordinary table in its place so that PostgreSQL still checks views.
type Preview struct {
	schema      string
	definitions map[string]*Definition
}

func NewPreview(info catalog.ServerInfo) *Preview {
	if platform.NormalizeDialect(info.Dialect) != platform.Postgres {
		return nil
	}
	return &Preview{schema: cmp.Or(info.Schema, info.IdentifierSemantics.DefaultSchema, "public"), definitions: make(map[string]*Definition)}
}

// Inspect returns the same SQL as Rewrite without recording the result.
func (p *Preview) Inspect(stmt string) string {
	if p == nil {
		return stmt
	}
	view := &Preview{schema: p.schema}
	return view.Rewrite(stmt)
}

// Rewrite substitutes a local statement and records the database object.
// Unrecognized statements always face the original guard.
func (p *Preview) Rewrite(stmt string) string {
	if p == nil {
		return stmt
	}
	upper := strings.ToUpper(stmt)
	if !strings.Contains(upper, "FOREIGN") && !strings.Contains(upper, "SERVER") && !strings.Contains(upper, "EVENT") && !strings.Contains(upper, "CAST") {
		return stmt
	}
	d, err := ParseCreate(stmt)
	if err != nil {
		return p.rewriteChange(stmt)
	}
	if d.Class == Collation {
		return stmt
	}
	sql := "SELECT 1"
	if d.Class == Foreign {
		sql = "CREATE TABLE " + qualified(d.Schema, d.Name) + d.columnList()
		d.Schema = cmp.Or(d.Schema, p.schema)
	}
	if p.definitions != nil {
		p.definitions[d.Ref().Name.Normalized] = d
	}
	return sql
}

func (p *Preview) rewriteChange(stmt string) string {
	parser := scanStatement(stmt)
	alter := parser.take("ALTER")
	if !alter && !parser.take("DROP") {
		return stmt
	}
	d := parser.changeTarget()
	if d == nil {
		return stmt
	}
	if alter && d.Class == Server {
		return p.alterServer(stmt, &parser, d)
	}
	if alter {
		if d.Class != Trigger {
			return stmt
		}
		switch {
		case parser.take("DISABLE"):
			d.Mode = "DISABLE"
		case parser.take("ENABLE"):
			if parser.take("ALWAYS") {
				d.Mode = "ENABLE ALWAYS"
			} else if parser.take("REPLICA") {
				d.Mode = "ENABLE REPLICA"
			}
		default:
			return stmt
		}
	}
	parser.take(";")
	if parser.err != nil || len(parser.tokens) != 0 {
		return stmt
	}
	sql := "SELECT 1"
	if d.Class == Foreign {
		sql = "DROP TABLE " + qualified(d.Schema, d.Name)
		d.Schema = cmp.Or(d.Schema, p.schema)
	}
	key := d.Ref().Name.Normalized
	if p.definitions != nil {
		if alter {
			if known := p.definitions[key]; known != nil {
				known.Mode = d.Mode
			}
		} else {
			delete(p.definitions, key)
		}
	}
	return sql
}

// Restore replaces only this run's stand-ins with the original declarations
// before schema comparison. Cleanup sees the actual, ordinary tables.
func (p *Preview) Restore(db *catalog.Database) error {
	if p == nil || db == nil || len(p.definitions) == 0 {
		return nil
	}
	for _, d := range p.definitions {
		if d.Class == Foreign {
			// A scoped read can exclude the stand-in. Restoring that table
			// would bring a relation outside the selection back into the plan.
			before := len(db.Tables)
			db.Tables = slices.DeleteFunc(db.Tables, func(t catalog.Table) bool {
				return d.Name == t.Name && d.Schema == cmp.Or(t.Schema, p.schema)
			})
			if len(db.Tables) == before {
				continue
			}
		}
		o, err := d.Object()
		if err != nil {
			return err
		}
		db.FeatureObjects, err = db.FeatureObjects.With(o)
		if err != nil {
			return err
		}
	}
	return nil
}

func (scan *parser) changeTarget() *Definition {
	d := &Definition{}
	switch {
	case scan.take("EVENT"):
		d.Class = Trigger
		scan.expect("TRIGGER")
		d.Name = scan.name()
	case scan.take("SERVER"):
		d.Class = Server
		d.Name = scan.name()
	case scan.take("FOREIGN"):
		d.Class = Foreign
		scan.expect("TABLE")
		d.Schema, d.Name = scan.pair()
	case scan.take("USER"):
		scan.mapping(d)
	case scan.take("CAST"):
		d.Class = Cast
		scan.expect("(")
		d.Name = castType(scan.typeName())
		scan.expect("AS")
		d.Target = castType(scan.typeName())
		scan.expect(")")
	default:
		return nil
	}

	return d
}
