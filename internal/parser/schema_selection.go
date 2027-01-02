package parser

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlqualifier"
)

// selectSchema makes schema the one a name of one part is qualified with, and
// clears a selection the parser could not follow. searchPath reports that SET
// search_path made it; an empty schema selects the default again.
func (p *Parser) selectSchema(schema string, searchPath bool) {
	p.usedDatabase, p.searchPath, p.unfollowed, p.path = schema, searchPath, nil, nil
}

// unfollow records a selection the parser cannot follow: a name of one part
// after it is refused with reason, which names the statement.
func (p *Parser) unfollow(reason string) {
	p.usedDatabase, p.searchPath, p.path = "", true, nil
	p.unfollowed = fmt.Errorf("%w: %s", ptaherr.ErrUnsupportedFeature, reason)
}

// parseSwitchingUse reads a USE on a dialect whose USE switches the database
// the objects after it are in, as SQL Server's does, where the schema holds
// one database.
//
// A USE before the document declares anything selects the database the whole
// document is in, which the schema does not record, and reads as nothing. So
// does a USE of the database an earlier USE selected; SQL Server compares the
// names without case under its default collation. Any other USE moves the
// objects after it into another database: it is recorded, and the next
// statement that declares an object is refused with it (see
// [Parser.declareAfterUse]). A USE that no declaration follows changes
// nothing the schema holds, as a script that ends with `USE [master]` does.
//
// Measured on SQL Server 2025 under SQL_Latin1_General_CP1_CI_AS: after
// `CREATE TABLE t (id int)` in srb_b_main, `USE SRB_B_OTHER` changes the
// database context to srb_b_other, and `CREATE VIEW t AS SELECT 1 AS x`
// creates the view there, beside the table in srb_b_main.
//
// The statement ends with its name: a T-SQL batch needs no semicolon, and a
// USE read to the next semicolon takes every statement of the batches after it
// with it.
func (p *Parser) parseSwitchingUse() error {
	start := p.current.Start
	p.advance()
	p.skipWhitespace()
	name, err := p.expectIdentifier()
	if err != nil {
		return fmt.Errorf("expected database name after USE: %w", err)
	}
	database := unquotedDatabaseName(name)
	switch {
	case !p.declaredObject:
		p.switchedDatabase, p.switchedAway = database, nil
	case strings.EqualFold(database, p.switchedDatabase):
		p.switchedAway = nil
	default:
		p.switchedAway = ptaherr.At(start, fmt.Errorf("%w: USE %s moves the objects after it into database %q, "+
			"which the schema of one database does not hold; write the objects of each database in a file of its own",
			ptaherr.ErrUnsupportedFeature, name, database))
	}
	return p.endStatement("USE")
}

// declareAfterUse records that the document read stmt, and refuses it when it
// declares an object after a USE moved the session into another database; see
// [Parser.parseSwitchingUse]. On such a dialect a database is not the
// schema's, so CREATE DATABASE declares nothing the schema holds: a script
// that creates a database and then selects it, `USE [master]; CREATE DATABASE
// [app]; USE [app]; CREATE TABLE t ...`, puts t in the database the schema is.
func (p *Parser) declareAfterUse(stmt ast.Node) error {
	if stmt == nil || !p.target.grammar.Statements.UseSwitchesDatabase {
		return nil
	}
	if _, database := stmt.(*ast.CreateDatabaseNode); database {
		return nil
	}
	if p.switchedAway != nil {
		return p.switchedAway
	}
	p.declaredObject = true
	return nil
}

// unquotedDatabaseName is a database name as written, without the brackets or
// the double quotes around it.
func unquotedDatabaseName(name string) string {
	switch {
	case len(name) >= 2 && name[0] == '[' && name[len(name)-1] == ']':
		return strings.ReplaceAll(name[1:len(name)-1], "]]", "]")
	case len(name) >= 2 && name[0] == '"' && name[len(name)-1] == '"':
		return strings.ReplaceAll(name[1:len(name)-1], `""`, `"`)
	default:
		return name
	}
}

// parseRenamedTableName reads the new name ALTER TABLE ... RENAME TO gives a
// table. A MySQL-family USE puts its database in front of a name of one part,
// since the rename moves the table there. PostgreSQL keeps a renamed table in
// its schema whatever the search path says, so the name stays as written.
func (p *Parser) parseRenamedTableName() (string, error) {
	if !p.searchPath {
		return p.parseTableName("new table name")
	}
	return p.parseQualifiedIdentifier("new table name")
}

// parseReferencedTableName reads the table a REFERENCES clause names. After a
// SET search_path the server finds it along the path, as it finds every other
// relation, so a name of one part takes the selected schema. After a
// MySQL-family USE it stays as written; see [Parser.parseTableName].
//
// Measured on PostgreSQL 19: after `SET search_path TO srb_b_b, srb_b_a`,
// `CREATE TABLE t6 (id int REFERENCES t1 (id))` references srb_b_a.t1, the
// first table of that name along the path.
func (p *Parser) parseReferencedTableName() (string, error) {
	if !p.searchPath {
		return p.parseQualifiedIdentifier("table name in REFERENCES")
	}
	return p.parseFoundName("table name in REFERENCES", pathRelation)
}

// parseCreatedTypeName reads the name CREATE TYPE gives a type. After a SET
// search_path the server creates it in the selected schema, as it creates a
// table, so a name of one part takes that schema. A column's type is found
// along the path, where pg_catalog comes first, and stays as written.
func (p *Parser) parseCreatedTypeName() (string, error) {
	if !p.searchPath {
		return p.parseQualifiedIdentifier("type name")
	}
	return p.parseCreatedName("type name", pathType)
}

// parseGrantObjectName reads the object a GRANT or REVOKE names. After a SET
// search_path the server finds a table, a sequence or a routine of one name
// part along the path, as it finds the table a key references, so the name
// takes the path's schema. A schema's name is in no schema and stays as
// written. Measured on PostgreSQL 19: with public.t and srb_b_g.t declared,
// `SET search_path TO srb_b_g; GRANT SELECT ON t TO r` grants on srb_b_g.t.
func (p *Parser) parseGrantObjectName(statement, objectType string) (string, error) {
	if !p.searchPath || objectType == "SCHEMA" {
		return p.parseQualifiedIdentifier(statement + " object name")
	}
	kind, ok := grantPathKinds[objectType]
	if !ok {
		return p.parseTableName(statement + " object name")
	}
	return p.parseFoundName(statement+" object name", kind)
}

// grantPathKinds is the kind of object along a search path each object type
// of a GRANT names, where the reader looks one up; see [Parser.foundOnPath].
// An empty type is a table's. A routine is a function or a procedure, which
// the lookup does not tell apart, so ON ROUTINE is left out.
var grantPathKinds = map[string]string{
	"": pathRelation, "TABLE": pathRelation, "SEQUENCE": pathRelation,
	"FUNCTION": pathFunction, "PROCEDURE": pathProcedure, "TYPE": pathType,
}

// bodyOnPath is the query of a view or a materialized view as the server
// binds it after a SET search_path, start where the query begins. PostgreSQL
// binds each relation the query reads when it creates the view and keeps the
// relation, not its name, so a relation of one name part is the one the path
// finds. The plan creates the view in a session that set no path, so each such
// name is written with the path's schema here, as the server reads it.
//
// pg_catalog comes first on every path, and each of its relations begins with
// pg_, so such a name stays as written and the server finds it there in both
// sessions. After a path the parser cannot follow, a query that reads a
// relation of one name part is refused. A query with no such name, the shape
// pg_dump writes after its empty path, is kept whole.
//
// Measured on PostgreSQL 19 with psql: with public.t2 and app.t2 declared,
// `SET search_path TO app; CREATE VIEW v AS SELECT id FROM t2` creates app.v
// reading app.t2; created in a session with the default path, the same text
// reads public.t2, and with no public.t2 it fails with 42P01.
func (p *Parser) bodyOnPath(start int, body string) (string, error) {
	if !p.target.grammar.Statements.SearchPath || !p.searchPath {
		return body, nil
	}
	if offset, unread := sqlqualifier.UnreadViewSource(body, p.dialect); unread {
		return "", ptaherr.At(start+offset, fmt.Errorf("%w: cannot resolve a view source after SET search_path", ptaherr.ErrUnsupportedFeature))
	}
	body, err := p.expressionOnPath(body)
	if err != nil {
		return "", ptaherr.At(start, err)
	}
	onPath := func(name string) bool { return !strings.HasPrefix(strings.ToLower(name), "pg_") }
	if !slices.ContainsFunc(sqlqualifier.BareRelations(body, p.dialect), onPath) {
		return body, nil
	}
	if p.path != nil {
		return p.relationsAlongPath(start, body, sqlqualifier.QualifiedViewBodyWhere)
	}
	if p.unfollowed != nil {
		return "", ptaherr.At(start, p.unfollowed)
	}
	if p.usedDatabase == "" {
		return body, nil
	}
	return sqlqualifier.QualifiedViewBodyWhere(body, p.dialect, sqlident.StoredName(p.dialect, p.usedDatabase), p.notInCatalog), nil
}

// notInCatalog reports whether the relation written, as a query writes it,
// is not one of pg_catalog, where every relation's name begins with pg_.
func (p *Parser) notInCatalog(written string) bool {
	return !strings.HasPrefix(p.pathName(written), "pg_")
}

// relationsAlongPath writes in front of each relation body reads by a name of
// one part, through qualify, the schema [Parser.foundSchema] finds it in
// after a path of several schemas, start where body begins. A relation
// pg_catalog holds, one whose name begins with pg_, stays as written, and a
// relation the document declares in no schema of the path is refused.
func (p *Parser) relationsAlongPath(start int, body string, qualify func(body, dialect, database string, qualifies func(string) bool) string) (string, error) {
	var refusal error
	for _, element := range p.path {
		found := p.foundIn(pathRelation, element.written, &refusal)
		body = qualify(body, p.dialect, sqlident.StoredName(p.dialect, element.written), func(written string) bool {
			return p.notInCatalog(written) && found(written)
		})
	}
	if refusal != nil {
		return "", ptaherr.At(start, refusal)
	}
	return body, nil
}

// pathObject is a relation, an enum or a routine the document declared, by
// the schema and the name the server stores.
type pathObject struct{ kind, schema, name string }

// The kinds of a pathObject.
const (
	pathType     = "type"
	pathFunction = "function"
)

// declarePathObject records the object of kind written names, a name the
// parser has resolved, on a target whose SET search_path selects a schema: in
// the schema it names, and a name of one part outside any path in the
// target's default schema. The schema is recorded as one that exists.
func (p *Parser) declarePathObject(kind, written string) {
	p.recordPathObject(p.pathKey(kind, written), kind)
}

// DeclareRelation records a relation from an earlier file of the same
// document. Its stored name already has the dialect's case folding. A table
// or sequence can hide a view later on the search path.
func (p *Parser) DeclareRelation(schema, name, kind string) {
	if !p.target.grammar.Statements.SearchPath {
		return
	}
	p.recordPathObject(pathObject{pathRelation, cmp.Or(schema, p.target.defaultSchema), name}, kind)
}

func (p *Parser) recordPathObject(key pathObject, kind string) {
	if key.kind == "" {
		return
	}
	if p.pathObjects == nil {
		p.pathObjects = make(map[pathObject]string)
	}
	p.pathObjects[key] = kind
	p.markSchema(key.schema)
}

func (p *Parser) pathKey(kind, written string) pathObject {
	if !p.target.grammar.Statements.SearchPath {
		return pathObject{}
	}
	parts := sqlident.SplitQualified(strings.TrimSpace(written))
	switch {
	case len(parts) == 2:
		return pathObject{kind, p.pathName(parts[0]), p.pathName(parts[1])}
	case len(parts) == 1 && p.usedDatabase == "" && p.unfollowed == nil && p.target.defaultSchema != "":
		return pathObject{kind, p.target.defaultSchema, p.pathName(parts[0])}
	default:
		return pathObject{}
	}
}

// Tables and views share a namespace. Retain the view kind so an ALTER TABLE
// that assigns its owner carries the same declaration as ALTER VIEW.
func (p *Parser) followPathRelations(statements []ast.Node) {
	if p.pathObjects == nil {
		return
	}
	forget := func(name string) { delete(p.pathObjects, p.pathKey(pathRelation, name)) }
	for _, stmt := range statements {
		switch n := stmt.(type) {
		case *ast.CreateViewNode:
			p.pathObjects[p.pathKey(pathRelation, n.Name)] = descriptor.OwnerKindView
		case *ast.CreateMaterializedViewNode:
			p.pathObjects[p.pathKey(pathRelation, n.Name)] = descriptor.OwnerKindMaterializedView
		case *ast.DropViewNode:
			forget(n.Name)
		case *ast.DropMaterializedViewNode:
			forget(n.Name)
		case *ast.DropTableNode:
			for _, name := range n.TableNames() {
				forget(name)
			}
		case *ast.DropIndexNode:
			if n.Table == "" {
				forget(n.Name)
			}
		}
	}
}

func (p *Parser) declareFunction(node ast.Node, err error) (ast.Node, error) {
	if function, ok := node.(*ast.CreateFunctionNode); ok && err == nil && !function.IsProcedure() {
		p.declarePathObject(pathFunction, function.Name)
	}
	return node, err
}

// pathName is the name the server stores for a name part written as
// written: a quoted part without its quotes, and a bare part folded to lower
// case where the target folds it so
// ([descriptor.Comparison.QuotedNamesKeepCase]).
func (p *Parser) pathName(written string) string {
	if unquoted := sqlident.UnquoteDoubleQuoted(written); unquoted != written || !p.target.quotedNamesKeepCase {
		return unquoted
	}
	return identifier.FoldLower.Apply(written)
}

// expressionOnPath writes the schema a SET search_path selected in front of
// each function an expression calls, and each type it casts to, by a name of
// one part, where the document declared that function or that enum in the
// schema. PostgreSQL binds both when it creates the default, the check, the
// index or the view that holds the expression, and keeps them rather than
// their names; the plan creates it in a session that set no path. Every
// other name stays as written: a built-in function or type is found in
// pg_catalog in both sessions, and nothing in the text tells a function the
// document does not declare from a built-in one. A type name that is a
// built-in type's stays as written too, because pg_catalog comes first on the
// path.
//
// A call of a function the document declares in the schema under the name of
// a function pg_catalog holds is refused, whatever arguments either takes.
// pg_catalog comes first on a path that does not name it, so of two functions
// with the same argument types the built-in binds; of two with different
// ones, the types of the call's arguments decide, and the reader does not know
// them. Neither the call as written nor the call qualified gives what the
// server binds for every call.
//
// Measured on PostgreSQL 19 with psql: after `SET search_path TO app`, with
// app.lower(text) and app.lower(integer) declared, a default lower('X'::text)
// and a default lower('X') keep pg_catalog.lower, and a default lower(1)
// keeps app.lower(1). After `SET search_path TO app, pg_catalog`, both keep
// app.lower.
//
// Measured on PostgreSQL 19 with psql, and with SHOW CREATE TABLE on
// CockroachDB v26.4.2 and pg_get_expr on YugabyteDB 2026.1.2.0: after `SET
// search_path TO app`, a column type mood, a default `'x'::mood`, a default
// `f(1)`, a check, an index and a view that call f keep app.mood and app.f.
// Created as written in a session with the default path, the column type
// fails with 42704 and the default with 42883.
//
// After a path of several schemas each such name takes the first schema of
// the path in which the document declares it, as [Parser.foundOnPath] finds a
// relation, and a name the document declares in none stays as written, as it
// does after a path of one schema.
func (p *Parser) expressionOnPath(expression string) (string, error) {
	if !p.target.grammar.Statements.SearchPath || !p.searchPath || (p.usedDatabase == "" && p.path == nil) ||
		len(p.pathObjects) == 0 {
		return expression, nil
	}
	path, selected, declaredIn := p.path, p.pathStatement, " in "
	if path == nil {
		path, selected, declaredIn = []pathElement{{written: p.usedDatabase, name: p.pathName(p.usedDatabase)}}, "the search path selected "+p.usedDatabase, ""
	}
	shadowed, shadowedIn := "", ""
	schemaOf := func(kind string) func(string) string {
		return func(written string) string {
			if kind == pathType && schemaprep.NamesBuiltInType(p.dialect, written) {
				return ""
			}
			name := p.pathName(written)
			index := slices.IndexFunc(path, func(element pathElement) bool { return p.pathObjects[pathObject{kind, element.name, name}] != "" })
			switch {
			case index < 0:
				return ""
			case kind == pathFunction && schemaprep.NamesBuiltInFunction(p.dialect, name):
				shadowed, shadowedIn = cmp.Or(shadowed, written), cmp.Or(shadowedIn, path[index].written)
				return ""
			default:
				return path[index].written
			}
		}
	}
	qualified := sqlqualifier.QualifiedPathNames(expression, p.dialect, schemaOf(pathFunction), schemaOf(pathType))
	if shadowed != "" {
		if declaredIn != "" {
			declaredIn += shadowedIn
		}
		return "", fmt.Errorf("%w: %s is called by one name part after %s, where the file declares a "+
			"function of that name%s, and pg_catalog holds one too; the server searches pg_catalog first, and the types of "+
			"the call's arguments decide which one binds, which the reader does not follow; write %s.%s or pg_catalog.%s",
			ptaherr.ErrUnsupportedFeature, shadowed, selected, declaredIn, shadowedIn, shadowed, shadowed)
	}
	return qualified, nil
}

// columnTypeOnPath is a column's type as [Parser.expressionOnPath] reads a
// cast to it: an enum the document declared in the schema a SET search_path
// selected, named by one part, is written with that schema.
func (p *Parser) columnTypeOnPath(columnType string) (string, error) {
	const cast = "NULL::"
	qualified, err := p.expressionOnPath(cast + columnType)
	return strings.TrimPrefix(qualified, cast), err
}

// parseCheckExpressionOnPath is [Parser.parseCheckExpression] with the calls
// and the casts of the expression read along the search path; see
// [Parser.expressionOnPath].
func (p *Parser) parseCheckExpressionOnPath() (string, error) {
	expression, err := p.parseCheckExpression()
	if err != nil {
		return expression, err
	}
	return p.expressionOnPath(expression)
}

// routineBodyOnPath is the body of a routine on an engine whose routines
// bind their bodies, as the server binds it after a SET search_path, start
// where the statement stands: each relation the body reads or writes by a
// name of one part is written with the path's schema, as [Parser.bodyOnPath]
// writes a view's query. After a path the parser cannot follow, a body that
// names such a relation is refused.
//
// Measured on CockroachDB v26.4.2: after `SET search_path TO app`, a LANGUAGE
// SQL function that reads t2, a LANGUAGE plpgsql function that reads it and a
// procedure that inserts into it are kept with app.t2, and a call from a
// session with the default path reads app.t2 while public.t2 exists.
func (p *Parser) routineBodyOnPath(start int, body string) (string, error) {
	if !p.target.grammar.Statements.SearchPath || !p.searchPath {
		return body, nil
	}
	onPath := func(name string) bool { return !strings.HasPrefix(strings.ToLower(name), "pg_") }
	if !slices.ContainsFunc(sqlqualifier.BareRoutineRelations(body, p.dialect), onPath) {
		return body, nil
	}
	if p.path != nil {
		return p.relationsAlongPath(start, body, sqlqualifier.QualifiedRoutineBodyWhere)
	}
	if p.unfollowed != nil {
		return "", ptaherr.At(start, p.unfollowed)
	}
	if p.usedDatabase == "" {
		return body, nil
	}
	return sqlqualifier.QualifiedRoutineBodyWhere(body, p.dialect, sqlident.StoredName(p.dialect, p.usedDatabase), p.notInCatalog), nil
}

// commentTargetOnPath is the object a COMMENT ON names, target as written,
// with the schema a SET search_path selected in front of a name the server
// finds along the path. That is the name of a table, view, materialized view,
// sequence, index, type, domain, function or procedure written with one part,
// the table of a column written with two, and the table a trigger, constraint,
// policy or rule is named ON. Any other target stays as written. After a path
// the parser cannot follow, such a name is refused, as every other name of one
// part is; start is where target begins.
//
// Measured on PostgreSQL 19, with srb_ct declared in public and in srb_c:
// after `SET search_path TO srb_c`, `COMMENT ON TABLE srb_ct`, `COMMENT ON
// COLUMN srb_ct.body` and `COMMENT ON INDEX srb_ci` comment on the objects of
// srb_c, and public.srb_ct keeps no comment.
//
// After a path of several schemas the name takes the first schema of the path
// in which the document declares an object of its kind; see
// [Parser.foundOnPath].
func (p *Parser) commentTargetOnPath(start int, target string) (string, error) {
	if !p.searchPath || (p.usedDatabase == "" && p.unfollowed == nil) {
		return target, nil
	}
	sub := NewParser(target)
	parts := 1
	objectKind := sub.commentObjectKind()
	kind := commentPathKinds[objectKind]
	switch objectKind {
	case "TABLE", "VIEW", "MATERIALIZED VIEW", "SEQUENCE", "INDEX", "TYPE", "DOMAIN", "FUNCTION", "PROCEDURE":
	case "COLUMN":
		parts = 2
	case "TRIGGER", "CONSTRAINT", "POLICY", "RULE":
		onDomain, ok := sub.skipToCommentTable()
		if !ok {
			return target, nil
		}
		if onDomain {
			kind = pathType
		}
	default:
		return target, nil
	}
	at := sub.current.Start
	name, err := sub.parseIdentifierParts("object name")
	if err != nil || len(name) != parts {
		return target, nil
	}
	if p.path != nil {
		schema, err := p.foundSchema(kind, name[0])
		if err != nil {
			return "", ptaherr.At(start+at, err)
		}
		return target[:at] + schema + "." + target[at:], nil
	}
	if p.unfollowed != nil {
		return "", ptaherr.At(start+at, p.unfollowed)
	}
	return target[:at] + p.usedDatabase + "." + target[at:], nil
}

// commentPathKinds is the kind of object along a search path each COMMENT ON
// target names by its name or by the name of what holds it.
var commentPathKinds = map[string]string{
	"TABLE": pathRelation, "VIEW": pathRelation, "MATERIALIZED VIEW": pathRelation, "SEQUENCE": pathRelation,
	"INDEX": pathRelation, "COLUMN": pathRelation, "TRIGGER": pathRelation, "CONSTRAINT": pathRelation,
	"POLICY": pathRelation, "RULE": pathRelation, "TYPE": pathType, "DOMAIN": pathType,
	"FUNCTION": pathFunction, "PROCEDURE": pathProcedure, "AGGREGATE": pathFunction,
}

// commentObjectKind reads the words that open a COMMENT ON target and answers
// them in upper case, MATERIALIZED VIEW as two words, and "" where the target
// opens with no word.
func (p *Parser) commentObjectKind() string {
	p.skipWhitespace()
	if p.current.Type != lexer.TokenIdentifier {
		return ""
	}
	kind := strings.ToUpper(p.current.Value)
	p.advance()
	p.skipWhitespace()
	if kind == "MATERIALIZED" && p.current.MatchIdentifierValue("VIEW") {
		kind = "MATERIALIZED VIEW"
		p.advance()
		p.skipWhitespace()
	}
	return kind
}

// skipToCommentTable steps over the name of a trigger, constraint, policy or
// rule and the ON after it, and the DOMAIN a domain's constraint is named ON,
// and reports whether it stepped over DOMAIN, and whether the target goes on
// with the name of what holds it.
func (p *Parser) skipToCommentTable() (onDomain, ok bool) {
	if _, err := p.expectIdentifier(); err != nil {
		return false, false
	}
	p.skipWhitespace()
	if !p.current.MatchIdentifierValue("ON") {
		return false, false
	}
	p.advance()
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("DOMAIN") {
		onDomain = true
		p.advance()
		p.skipWhitespace()
	}
	return onDomain, !p.isAtEnd()
}

// parseSearchPathStatement reads a statement that sets the search path, on a
// dialect whose SET search_path selects a schema: SET [SESSION | LOCAL]
// search_path, RESET search_path, RESET ALL, and SELECT [pg_catalog.]
// set_config('search_path', ...). read reports whether keyword opened one;
// every other statement is the caller's.
func (p *Parser) parseSearchPathStatement(keyword string) (read bool, err error) {
	if !p.target.grammar.Statements.SearchPath {
		return false, nil
	}
	switch keyword {
	case "SET":
		return p.parseSetSearchPath()
	case "RESET":
		return p.parseResetSearchPath()
	default:
		return p.parseSetConfigSearchPath()
	}
}

// parseSetSearchPath reads SET [SESSION | LOCAL] search_path {TO | =} value.
// Any other SET is the caller's.
//
// SET LOCAL lasts until its transaction ends, which the parser does not
// follow, so a name of one part after it is refused. Measured on PostgreSQL
// 19: SET LOCAL outside a transaction block answers `WARNING: SET LOCAL can
// only be used in transaction blocks` and changes nothing, and inside BEGIN
// ... COMMIT it holds until the COMMIT.
func (p *Parser) parseSetSearchPath() (bool, error) {
	start := p.current.Start
	scan := p.words(4)
	local := false
	switch {
	case len(scan) > 1 && strings.EqualFold(scan[1], "SESSION"):
		scan = scan[1:]
	case len(scan) > 1 && strings.EqualFold(scan[1], "LOCAL"):
		scan, local = scan[1:], true
	}
	if len(scan) < 2 || !strings.EqualFold(scan[1], "search_path") {
		return false, nil
	}
	values, err := p.readSetValues(start)
	if err != nil {
		return true, err
	}
	statement := p.rawStatementFragment(start, p.previous.End)
	if local {
		p.unfollow(statement + " lasts until its transaction ends, which the reader does not follow; " +
			"qualify the name, or use SET search_path")
		return true, p.endStatement("SET")
	}
	p.applySearchPath(start, statement, values)
	return true, p.endStatement("SET")
}

// pathElement is one schema a search path names, as written.
type pathElement struct {
	// written is the element as a name part: a bare name as written, which the
	// reader folds, or a quoted name in double quotes.
	written string
	// name is the schema it names on the server.
	name string
}

// readSetValues reads the value list of a SET search_path after its name: TO
// or =, then DEFAULT, or names and string constants separated by commas. A
// nil list is DEFAULT.
//
// Measured on PostgreSQL 19: `SET search_path = SRB_B_A` names srb_b_a, a
// quoted name keeps its case, and a string constant is one schema named
// exactly as written, so `SET search_path = 'srb_b_a, srb_b_b'` names one
// schema, "srb_b_a, srb_b_b", and `'SRB_B_A'` names SRB_B_A.
func (p *Parser) readSetValues(start int) ([]pathElement, error) {
	p.advance() // SET
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("SESSION") || p.current.MatchIdentifierValue("LOCAL") {
		p.advance()
		p.skipWhitespace()
	}
	p.advance() // search_path
	p.skipWhitespace()
	if !p.current.MatchIdentifierValue("TO") && !p.current.MatchOperatorValue("=") {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected TO or = after SET search_path, got %s", p.current.Value))
	}
	p.advance()
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("DEFAULT") {
		p.advance()
		return nil, nil
	}
	values := make([]pathElement, 0, 1)
	for {
		element, err := p.readPathElement(start)
		if err != nil {
			return nil, err
		}
		values = append(values, element)
		p.skipWhitespace()
		if !p.current.MatchOperatorValue(",") {
			return values, nil
		}
		p.advance()
		p.skipWhitespace()
	}
}

// readPathElement reads one element of a SET search_path value list.
func (p *Parser) readPathElement(start int) (pathElement, error) {
	token := p.current
	switch {
	case token.Type == lexer.TokenIdentifier:
		p.advance()
		return pathElement{written: token.Value, name: strings.ToLower(token.Value)}, nil
	case token.Type == lexer.TokenString && isQuotedWith(token.Value, `"`):
		p.advance()
		name := strings.ReplaceAll(token.Value[1:len(token.Value)-1], `""`, `"`)
		return pathElement{written: token.Value, name: name}, nil
	case token.Type == lexer.TokenString && isQuotedWith(token.Value, "'"):
		p.advance()
		name := strings.ReplaceAll(token.Value[1:len(token.Value)-1], "''", "'")
		return pathElement{written: `"` + strings.ReplaceAll(name, `"`, `""`) + `"`, name: name}, nil
	default:
		return pathElement{}, ptaherr.At(token.Start, fmt.Errorf("unsupported SET search_path value in %s: %s",
			p.rawStatementFragment(start, token.End), token.Value))
	}
}

// isQuotedWith reports whether text opens with quote and closes with it. The
// lexer also returns a token for a quote that the document never closes: the
// quote alone, or a text whose last quote is the second half of a doubled one.
func isQuotedWith(text, quote string) bool {
	if len(text) < 2*len(quote) || !strings.HasPrefix(text, quote) || !strings.HasSuffix(text, quote) {
		return false
	}
	return !strings.Contains(strings.ReplaceAll(text[len(quote):len(text)-len(quote)], quote+quote, ""), quote)
}

// parseResetSearchPath reads RESET search_path and RESET ALL, which select
// the default path again, measured on PostgreSQL 19. Any other RESET is the
// caller's.
func (p *Parser) parseResetSearchPath() (bool, error) {
	scan := p.words(2)
	if len(scan) < 2 || (!strings.EqualFold(scan[1], "search_path") && !strings.EqualFold(scan[1], "ALL")) {
		return false, nil
	}
	p.advance()
	p.skipWhitespace()
	p.advance()
	p.selectSchema("", false)
	return true, p.endStatement("RESET")
}

// parseSetConfigSearchPath reads SELECT [pg_catalog.]set_config('search_path',
// value, is_local), where both arguments are constants, as pg_dump writes it
// at the top of a dump. Any other SELECT is the caller's, and so is a
// set_config of any other setting. A set_config of search_path written in any
// other form, such as one computing its value, is read as a selection the
// parser cannot follow.
//
// Measured on PostgreSQL 19: the value is read as a list of names, so
// 'srb_b_b, srb_b_a' names two schemas and 'SRB_B_A' names srb_b_a, and an
// is_local of true lasts until the transaction ends, as SET LOCAL does.
func (p *Parser) parseSetConfigSearchPath() (bool, error) {
	start := p.current.Start
	tokens := p.significantTokens(16)
	call := tokens[1:]
	if len(call) > 2 && strings.EqualFold(call[0].Value, "pg_catalog") && call[1].Value == "." {
		call = call[2:]
	}
	if len(call) < 3 || !strings.EqualFold(call[0].Value, "set_config") || call[1].Value != "(" ||
		!strings.EqualFold(call[2].Value, "'search_path'") {
		return false, nil
	}
	p.skipSchemaNeutralStatement()
	statement := p.rawStatementFragment(start, p.previous.Start)
	readable := len(call) >= 9 && call[3].Value == "," &&
		call[4].Type == lexer.TokenString && strings.HasPrefix(call[4].Value, "'") &&
		call[5].Value == "," && call[7].Value == ")" &&
		(call[8].Type == lexer.TokenSemicolon || call[8].Type == lexer.TokenEOF)
	switch {
	case !readable:
		p.unfollow(statement + " sets the search path in a form the reader does not read; " +
			"qualify the name, or use SET search_path")
	case strings.EqualFold(call[6].Value, "false"):
		p.applySearchPath(start, statement, splitPathValue(call[4].Value[1:len(call[4].Value)-1]))
	default:
		p.unfollow(statement + " lasts until its transaction ends, which the reader does not follow; " +
			"qualify the name, or use SET search_path")
	}
	return true, nil
}

// splitPathValue reads the value set_config gives search_path as the server
// reads it: names separated by commas, a bare one folded to lower case and a
// quoted one kept.
func splitPathValue(value string) []pathElement {
	value = strings.ReplaceAll(value, "''", "'")
	var elements []pathElement
	var current strings.Builder
	quoted := false
	flush := func() {
		written := strings.TrimSpace(current.String())
		current.Reset()
		if written == "" {
			return
		}
		name := strings.ToLower(written)
		if strings.HasPrefix(written, `"`) && strings.HasSuffix(written, `"`) && len(written) >= 2 {
			name = strings.ReplaceAll(written[1:len(written)-1], `""`, `"`)
		}
		elements = append(elements, pathElement{written: written, name: name})
	}
	for _, character := range value {
		switch {
		case character == '"':
			quoted = !quoted
			current.WriteRune(character)
		case character == ',' && !quoted:
			flush()
		default:
			current.WriteRune(character)
		}
	}
	flush()
	if elements == nil {
		return make([]pathElement, 0)
	}
	return elements
}

// applySearchPath selects the schema a name of one part is in after a search
// path statement, or records why the parser cannot follow it. A nil path is
// the default.
//
// The server creates an object of one name part in the first schema of the
// path that exists, and finds a name of one part in the first schema along the
// path that holds it. Measured on PostgreSQL 19:
//
//   - An empty name names no schema.
//   - "$user" names the schema of the role's name when one exists, which a
//     document does not state. After `SET search_path TO "$user", srb_b_a`,
//     CREATE TABLE t1 creates srb_b_u.t1 for the role srb_b_u that owns a
//     schema of its name, and srb_b_a.t5 for a role with none. "$user",
//     public is the server's default path, which the connection resolves as
//     it resolves a run with no SET; any other path naming "$user" is not
//     followed.
//   - pg_catalog after the schema changes nothing a document creates, so
//     `SET search_path = public, pg_catalog`, which pg_dump wrote before
//     version 10.3, selects public.
//   - pg_catalog first makes the server refuse the CREATE: `permission denied
//     to create "pg_catalog.t10"`. pg_temp first creates a temporary table,
//     which the schema does not hold.
//   - An empty path makes the server refuse it: `no schema has been selected
//     to create in`.
//
// A path of one schema is followed, the default schema too: the server
// creates in it whatever schema the connection would resolve. A path of two
// or more is followed by looking each name up along it, over what the
// document declares; see [Parser.followPath].
func (p *Parser) applySearchPath(start int, statement string, path []pathElement) {
	if path == nil {
		p.selectSchema("", false)
		return
	}
	var first *pathElement
	var schemas []pathElement
	user := false
	for i := range path {
		element := path[i]
		if element.name == "" {
			continue
		}
		if first == nil {
			first = &path[i]
		}
		if element.name == "pg_catalog" || isTemporarySchema(element.name) {
			continue
		}
		user = user || element.name == "$user"
		schemas = append(schemas, element)
	}
	switch {
	case first == nil:
		p.unfollow(statement + " selects no schema, and the server refuses to create an object of one name " +
			"part after it: no schema has been selected to create in")
	case first.name == "pg_catalog" || isTemporarySchema(first.name):
		p.unfollow(fmt.Sprintf("%s creates an object of one name part in %s, which the server refuses "+
			"or makes temporary; qualify the name", statement, first.name))
	case len(schemas) == 2 && schemas[0].name == "$user" && schemas[1].name == p.target.defaultSchema:
		p.selectSchema("", false)
		p.searchPath = true
	case user:
		p.unfollow(statement + ` names "$user", the schema named after the role that runs the file when one ` +
			"exists, which the reader does not know; qualify the name, or set a path of one schema")
	case len(schemas) > 1:
		p.followPath(statement, schemas)
	default:
		p.selectSchema(schemas[0].written, true)
	}
}

// isTemporarySchema reports whether name is the session's temporary schema,
// pg_temp or one of its pg_temp_N spellings.
func isTemporarySchema(name string) bool {
	return name == "pg_temp" || strings.HasPrefix(name, "pg_temp_")
}

// words returns the first n words of the statement at the cursor, without
// moving it: identifiers and operators as written, whitespace and comments
// left out.
func (p *Parser) words(n int) []string {
	tokens := p.significantTokens(n)
	words := make([]string, 0, len(tokens))
	for _, token := range tokens {
		words = append(words, token.Value)
	}
	return words
}

// significantTokens returns up to n tokens of the statement at the cursor,
// the current one first, without moving it, and stops after a semicolon or the
// end of the input.
func (p *Parser) significantTokens(n int) []lexer.Token {
	tokens := []lexer.Token{p.current}
	scan := *p.lexer
	for len(tokens) < n {
		last := tokens[len(tokens)-1]
		if last.Type == lexer.TokenSemicolon || last.Type == lexer.TokenEOF {
			break
		}
		tokens = append(tokens, nextSignificantToken(&scan))
	}
	return tokens
}
