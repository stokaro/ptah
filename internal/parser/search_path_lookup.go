package parser

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/sqlident"
)

// A search path of several schemas is followed by looking each name of one
// part up along it, the way the server does, over what the document itself
// declares. A name a statement creates goes into the first schema of the path
// that exists, and a name a statement finds is the object of the first schema
// along the path that holds one. The reader knows only the document: a schema
// exists where the document creates it, declares an object in it, or it is
// the target's default schema, and a schema holds an object where the
// document declares the object there. A name either answer leaves open is
// refused with what the reader does not know, and a statement whose names
// this file does not look up is refused as after any path the reader does not
// follow.
//
// Measured on PostgreSQL 19.0 with psql, after `CREATE SCHEMA app; CREATE
// TABLE public.u (id int PRIMARY KEY); SET search_path TO app, public`:
// CREATE TABLE t, CREATE DOMAIN d, CREATE SEQUENCE s, CREATE VIEW v and
// CREATE FUNCTION f create app.t, app.d, app.s, app.v and app.f; `CREATE
// TABLE c (u_id int REFERENCES u)` references public.u, and once app.u is
// declared the same key references app.u, the view reads app.u, `CREATE
// INDEX i ON u (id)` creates app.i, and the defaults f() and nextval('s') keep
// app.f() and app.s. With no CREATE SCHEMA app, `SET search_path TO app,
// public; CREATE TABLE t (id int)` creates public.t on a database that has no
// app, and so does `SET search_path TO public, app` on one that has.
// CockroachDB v26.4.2 answers the same for the tables, the keys, the view, the
// defaults and an enum, measured with SHOW CREATE TABLE.

// The kinds of a pathObject the lookup reads. A relation is a table, a view,
// a materialized view, a sequence or an index, which share one namespace on
// the server.
const (
	pathRelation  = "relation"
	pathProcedure = "procedure"
)

// followPath records a search path of several schemas, statement as written,
// for [Parser.createdOnPath] and [Parser.foundOnPath]. Every other name of
// one part after it is refused, as after a path the reader does not follow.
func (p *Parser) followPath(statement string, schemas []pathElement) {
	p.unfollow(statement + " names more than one schema, so a name of one part after it may be created " +
		"in one and found in another, which the reader does not follow for this statement; qualify the name, " +
		"or set a path of one schema")
	p.path, p.pathStatement = schemas, statement
}

// declareSchema records the schema a CREATE SCHEMA creates, on a target whose
// SET search_path selects a schema.
func (p *Parser) declareSchema(stmt ast.Node) {
	schema, ok := stmt.(*ast.CreateSchemaNode)
	if !ok || !p.target.grammar.Statements.SearchPath {
		return
	}
	p.markSchema(p.pathName(schema.Name))
}

// markSchema records that the schema the server stores as name exists.
func (p *Parser) markSchema(name string) {
	if p.schemas == nil {
		p.schemas = make(map[string]bool)
	}
	p.schemas[name] = true
}

// declareIndex records the index CREATE INDEX names on table, a name the
// parser has resolved: the server keeps an index in its table's schema.
func (p *Parser) declareIndex(table, index string) {
	if index == "" {
		return
	}
	parts := sqlident.SplitQualified(table)
	if len(parts) == 2 {
		index = parts[0] + "." + index
	}
	p.declarePathObject(pathRelation, index)
}

// parseCreatedName reads the name of an object a statement creates, kind its
// kind on the path; see [Parser.createdOnPath].
func (p *Parser) parseCreatedName(label, kind string) (string, error) {
	start := p.current.Start
	parts, err := p.parseIdentifierParts(label)
	if err != nil {
		return "", err
	}
	if parts, err = p.createdOnPath(start, parts, kind); err != nil {
		return "", err
	}
	return strings.Join(parts, "."), nil
}

// parseFoundName reads the name of an object a statement finds, kind its kind
// on the path; see [Parser.foundOnPath].
func (p *Parser) parseFoundName(label, kind string) (string, error) {
	start := p.current.Start
	parts, err := p.parseIdentifierParts(label)
	if err != nil {
		return "", err
	}
	if parts, err = p.foundOnPath(start, parts, kind); err != nil {
		return "", err
	}
	return strings.Join(parts, "."), nil
}

// createdOnPath is [Parser.onPath] for the name of an object a statement
// creates, kind its kind on the path. After a path of several schemas a name
// of one part takes the schema [Parser.creationSchema] answers, and is
// refused where the document does not show that schema to exist: the server
// may hold it or not. The object is recorded in its schema for a later name
// of one part to find, a name with no schema outside any path in the target's
// default schema.
func (p *Parser) createdOnPath(start int, parts []string, kind string) ([]string, error) {
	if len(parts) == 1 && p.path != nil {
		schema, exists := p.creationSchema()
		if !exists {
			return nil, ptaherr.At(start, fmt.Errorf("%w: %s is created in the first schema of the path %s sets that "+
				"exists; the file does not create %s before this statement, so the reader does not know whether the "+
				"server holds it; create the schema in the file first, or qualify the name",
				ptaherr.ErrUnsupportedFeature, parts[0], p.pathStatement, schema))
		}
		parts = []string{schema, parts[0]}
	} else {
		var err error
		if parts, err = p.onPath(start, parts); err != nil {
			return nil, err
		}
	}
	p.declarePathObject(kind, strings.Join(parts, "."))
	return parts, nil
}

// creationSchema is the first schema of a path of several schemas, as the
// path writes it, and whether the document shows it to exist. The server
// creates a name of one part in the first schema of the path that exists, and
// the reader cannot show a schema not to exist, so that is the first schema
// where it exists, and unknown where it may not.
func (p *Parser) creationSchema() (string, bool) {
	first := p.path[0]
	return first.written, p.schemas[first.name] || first.name == p.target.defaultSchema
}

// foundOnPath is [Parser.onPath] for the name of an object a statement finds,
// kind its kind on the path. After a path of several schemas a name of one
// part takes the schema [Parser.foundSchema] answers.
func (p *Parser) foundOnPath(start int, parts []string, kind string) ([]string, error) {
	if len(parts) != 1 || p.path == nil {
		return p.onPath(start, parts)
	}
	schema, err := p.foundSchema(kind, parts[0])
	if err != nil {
		return nil, ptaherr.At(start, err)
	}
	return []string{schema, parts[0]}, nil
}

// foundSchema is the schema, as the path writes it, of the object of kind
// written names after a path of several schemas: the first schema along the
// path in which the document declares one. A name the document declares in
// no schema of the path is refused, since another schema of the path may hold
// it on the server.
func (p *Parser) foundSchema(kind, written string) (string, error) {
	name := p.pathName(written)
	for _, element := range p.path {
		if p.pathObjects[pathObject{kind, element.name, name}] != "" {
			return element.written, nil
		}
	}
	return "", fmt.Errorf("%w: %s is found along the path %s sets, and the file declares no %s of that name in any "+
		"schema of it; the server takes the first schema of the path that holds one, which the reader does not know; "+
		"qualify the name", ptaherr.ErrUnsupportedFeature, written, p.pathStatement, kind)
}

// foundIn is [Parser.foundSchema] as a predicate: whether the object of kind
// written names is found in schema, as the path writes it. A name it refuses
// is recorded in refusal, the first one kept.
func (p *Parser) foundIn(kind, schema string, refusal *error) func(string) bool {
	return func(written string) bool {
		found, err := p.foundSchema(kind, written)
		if err != nil && *refusal == nil {
			*refusal = err
		}
		return err == nil && found == schema
	}
}
