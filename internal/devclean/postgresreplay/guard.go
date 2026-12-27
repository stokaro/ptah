package postgresreplay

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/pgsystemschema"
	"ptah.run/internal/pgtypeaccess"
	"ptah.run/internal/sqlreach"
)

// nameGrammar is what PostgreSQL, and the engines that take its grammar, write
// before the name of an object; the readers of [replay] read with it.
var nameGrammar = replay.NameGrammar{Only: true, Concurrently: true}

// validatePostgresReplayStatement refuses a statement whose effects scope
// cannot confine ([protection.refuseReplayStatement]).
func validatePostgresReplayStatement(dialect string, names sessionNames, tokens []lexer.Token, scope replay.Scope) error {
	if len(tokens) == 0 {
		return nil
	}
	return names.protection(dialect, scope).withScope(scope).refuseReplayStatement(tokens, scope)
}

// withScope is p reading under what scope trusts and keeps.
func (p protection) withScope(scope replay.Scope) protection {
	p.trustedSQL = scope.TrustedSQL
	p.publications = scope.Publications
	return p
}

// judge is the refusal of stmt, whose tokens are tokens, or nil: a statement
// that a server the run owns, or trust, lifts answers to the protected
// namespaces alone ([protection.refuseServerWideStatement]), and any other to
// [protection.refuseReplayStatement].
//
// A block that gives a type back is read for the statements inside it, each
// judged as if it stood alone; see [pgtypeaccess.Read].
func (p protection) judge(stmt string, tokens []lexer.Token, scope replay.Scope) error {
	if statements, ok := pgtypeaccess.Read(tokens); ok {
		for _, statement := range statements {
			if err := p.judge(statement, replay.Tokens(statement, dialectlexer.Options(p.dialect)), scope); err != nil {
				return err
			}
		}
		return nil
	}
	if scope.Server && postgresServerWideOperation(stmt, tokens, scope) != "" ||
		scope.TrustedSQL && postgresUnconfinedOperation(stmt, tokens) != "" {
		return p.refuseServerWideStatement(tokens)
	}
	if len(tokens) == 0 {
		return nil
	}
	return p.refuseReplayStatement(tokens, scope)
}

// protection is how p reads a statement of dialect in scope, recording the
// first unqualified name and the object a refusal names.
func (n sessionNames) protection(dialect string, scope replay.Scope) protection {
	return protection{
		dialect:       dialect,
		database:      n.database,
		sessionTables: scope.Session && dialect == platform.Postgres,
		catalog:       n.catalog,
		path:          n.path,
		graph:         n.graph,
		unqualified:   new(string),
		through:       new(string),
	}
}

// refuseReplayStatement is the refusal of a statement, at least one token
// long, whose effects scope cannot confine, or nil.
func (p protection) refuseReplayStatement(tokens []lexer.Token, scope replay.Scope) error {
	dialect := p.dialect
	first := replay.NormalizedIdentifier(tokens[0])
	if first == "DO" {
		return replay.Refuse(dialect, "DO sublanguage")
	}
	if first == "CALL" {
		return replay.Refuse(dialect, "CALL sublanguage")
	}
	if definesPostgresRoutine(tokens) {
		return replay.Refuse(dialect, first+" routine definition")
	}
	if namespace := p.protectedPostgresMutationNamespace(tokens); namespace != "" {
		return refuseProtectedNamespace(dialect, fmt.Sprintf("protected namespace %q mutation", namespace),
			*p.unqualified, *p.through)
	}
	// It reads a remote server's catalog into foreign tables of the dev
	// database, which the cleanup drops; only the read reaches past the server.
	if first == "IMPORT" && replay.ContainsTokenSequence(tokens, "FOREIGN", "SCHEMA") && !scope.TrustedSQL {
		return replay.Refuse(dialect, "IMPORT FOREIGN SCHEMA")
	}
	if operation := postgresGlobalDCLOrMetadata(tokens); operation != "" &&
		!postgresSchemaStateReturned(tokens, scope) && !p.commentOnDroppedObject(tokens, scope.Survivors) {
		return replay.Refuse(dialect, operation)
	}
	if operation := postgresRoleOrAuthorizationChange(tokens); operation != "" {
		return replay.Refuse(dialect, operation)
	}
	if operation := postgresDialectGlobalOperation(dialect, tokens); operation != "" {
		return replay.Refuse(dialect, operation)
	}
	if first == "LOCK" {
		if operation := p.transactionScopedLockRefusal(tokens); operation != "" {
			return refuseProtectedNamespace(dialect, operation, *p.unqualified, "")
		}
	} else if operation := postgresSessionOrControlOperation(tokens); operation != "" {
		return replay.Refuse(dialect, operation)
	}
	if selectsIntoPostgresTemporaryObject(tokens) {
		return replay.Refuse(dialect, "TEMP object")
	}
	if operation := refusedFunctionReach(tokens, scope); operation != "" {
		return replay.Refuse(dialect, operation)
	}
	if err := p.sqlTextRefusal(tokens, scope); err != nil {
		return err
	}
	if name := p.crossDatabaseName(tokens); name != "" {
		return replay.Refuse(dialect, fmt.Sprintf("name %q of another database", name))
	}
	return p.validateBase(tokens)
}

// refusedFunctionReach names a refused function the statement reaches, or ""
// when it reaches none: one it calls, one a trigger's argument calls when the
// trigger fires, or one it names for an operator, an aggregate or a type to
// call later. [functionReach] answers for each.
func refusedFunctionReach(tokens []lexer.Token, scope replay.Scope) string {
	if operation := dangerousPostgresFunctionCall(tokens, scope); operation != "" {
		return operation
	}
	if operation := triggerArgumentCall(tokens, scope); operation != "" {
		return operation
	}
	return referencedFunctionReach(tokens, scope)
}

// protection reads the namespaces a replayed statement must not change on one
// member of the PostgreSQL family: the ones its server owns.
type protection struct {
	dialect string
	// database is the name of the dev database, which may stand in front of
	// a schema, or "" when the guard read no session; see
	// [protection.qualifierNamespace].
	database      string
	sessionTables bool
	// trustedSQL is [replay.Scope.TrustedSQL]: it lifts an external COPY, whose
	// only reason to be refused is that it reaches past the server.
	trustedSQL bool
	// textDepth counts the SQL texts inside one another the statement read is
	// in; see [protection.textRefusal].
	textDepth int
	// publications is [replay.Scope.Publications]; see confinedPublicationDDL.
	publications replay.PublicationScope
	// catalog is what an unqualified name reaches in the namespaces the server
	// owns, as the dev session's catalog names it; see
	// [protection.unqualifiedNamespace].
	catalog catalogNames
	// path is the schemas the dev session can create an object in when a
	// CREATE writes its name without one; see [protection.creationNamespace].
	path []string
	// graph is the relations the guard knows and what a write to each
	// reaches; see [relationGraph]. Nil holds none.
	graph *relationGraph
	// unqualified receives the first name written without a schema that
	// reached a namespace the server owns, so the refusal can say to qualify
	// it. Every reader returns its first protected namespace at once, so the
	// name is the one that refusal names. Nil records none.
	unqualified *string
	// through receives what carried a change to a namespace the server owns
	// when the statement names another object, such as `the relation "v"`;
	// see [refuseProtectedNamespace]. Nil records none.
	through *string
}

func (p protection) protectedPostgresMutationNamespace(tokens []lexer.Token) string {
	if namespace := p.protectedPostgresSelectIntoNamespace(tokens); namespace != "" {
		return namespace
	}
	class := mutationTargetClass(tokens)
	writes := writesRows(tokens)
	for _, target := range nameGrammar.MutationTargets(tokens) {
		var namespace string
		if writes {
			namespace = p.writeTargetNamespace(target)
		} else {
			namespace = p.protectedNamespaceFromMutationTarget(tokens, target, class)
		}
		if namespace != "" {
			return namespace
		}
	}
	if namespace := p.createdTargetNamespace(tokens); namespace != "" {
		return namespace
	}
	if namespace := p.embeddedWriteNamespace(tokens[1:]); namespace != "" {
		return namespace
	}
	if namespace := p.graphWriteNamespace(tokens); namespace != "" {
		return namespace
	}
	if namespace := p.parentTableNamespace(tokens); namespace != "" {
		return namespace
	}
	if namespace := p.protectedPostgresMutationListNamespace(tokens); namespace != "" {
		return namespace
	}
	if namespace := p.protectedPostgresSpecialMutationNamespace(tokens); namespace != "" {
		return namespace
	}
	if namespace := p.triggerArgumentNamespace(tokens); namespace != "" {
		return namespace
	}

	switch replay.NormalizedIdentifier(tokens[0]) {
	case "ALTER":
		if replay.TokenSequenceAt(tokens, 1, "DEFAULT", "PRIVILEGES") {
			return p.protectedPostgresSchemaClause(tokens)
		}
		return p.protectedNewSchema(tokens)
	case "COPY":
		return p.copyTargetNamespace(tokens)
	case "COMMENT", "SECURITY":
		return p.protectedPostgresObjectTarget(tokens)
	case "GRANT", "REVOKE":
		if namespace := p.protectedPostgresSchemaClause(tokens); namespace != "" {
			return namespace
		}
		return p.protectedPostgresObjectTarget(tokens)
	}
	return ""
}

func (p protection) protectedPostgresSelectIntoNamespace(tokens []lexer.Token) string {
	tokens = replay.LeadingCTEExecutableTokens(tokens)
	if replay.NormalizedIdentifier(tokens[0]) != "SELECT" {
		return ""
	}
	for index := 1; index < len(tokens); index++ {
		if replay.NormalizedIdentifier(tokens[index]) != "INTO" {
			continue
		}
		targetIndex := index + 1
		for targetIndex < len(tokens) {
			switch replay.NormalizedIdentifier(tokens[targetIndex]) {
			case "GLOBAL", "LOCAL", "TEMP", "TEMPORARY", "UNLOGGED", "TABLE":
				targetIndex++
			default:
				return p.createdNameAt(tokens, targetIndex)
			}
		}
		return ""
	}
	return ""
}

// mutationTargetClass returns the class of the existing objects
// [replay.NameGrammar.MutationTargets] reads off a statement: the table a DML
// statement writes, the object of the kind an ALTER or DROP names, and the
// table a CREATE INDEX indexes. It is "" for a statement whose targets are no object
// of a namespace, a trigger's name among them, and for every other CREATE:
// its target is the object it creates, which no lookup finds, and
// [protection.createdTargetNamespace] reads it.
func mutationTargetClass(tokens []lexer.Token) catalogClass {
	switch replay.NormalizedIdentifier(tokens[0]) {
	case "DELETE", "INSERT", "MERGE", "TRUNCATE", "UPDATE":
		return classRelation
	case "ALTER", "DROP":
		kindIndex := replay.StatementObjectKindIndex(tokens)
		if kindIndex == replay.MutationTargetNotFound {
			return ""
		}
		if class, ok := objectKindClass(tokens, kindIndex); ok {
			return class
		}
	case "CREATE":
		if createsIndex(tokens) {
			return classRelation
		}
	}
	return ""
}

// createsIndex reports CREATE INDEX and CREATE UNIQUE INDEX. Their mutation
// target is the table after ON, which exists: the index is created in that
// table's schema, whatever its own name.
func createsIndex(tokens []lexer.Token) bool {
	kindIndex := replay.StatementObjectKindIndex(tokens)
	return kindIndex != replay.MutationTargetNotFound &&
		(replay.TokenSequenceAt(tokens, kindIndex, "INDEX") ||
			replay.TokenSequenceAt(tokens, kindIndex, "UNIQUE", "INDEX"))
}

// createdTargetNamespace returns the namespace the server owns that a CREATE
// creates its object in when the object's name is written without a schema,
// as [protection.createdNameAt] answers, or "". A name written with a schema
// is read by [protection.protectedNamespaceFromMutationTarget]. The kinds read
// here are the ones [replay.NameGrammar.MutationTargets] finds the created name
// of; the others are read by
// [protection.protectedPostgresNamedSpecialDDLNamespace].
func (p protection) createdTargetNamespace(tokens []lexer.Token) string {
	if replay.NormalizedIdentifier(tokens[0]) != "CREATE" || createsIndex(tokens) {
		return ""
	}
	kindIndex := replay.StatementObjectKindIndex(tokens)
	if kindIndex == replay.MutationTargetNotFound {
		return ""
	}
	if _, ok := objectKindClass(tokens, kindIndex); !ok {
		return ""
	}
	for _, target := range nameGrammar.MutationTargets(tokens) {
		if len(target) != 1 {
			continue
		}
		if namespace := p.creationNamespace(target[0]); namespace != "" {
			return namespace
		}
	}
	return ""
}

// protectedNamespaceFromMutationTarget returns the namespace the server owns
// that target is in: the one a qualifier of it names ([protection.qualifierNamespace]),
// or for a name of class written without a schema, the one the server finds
// it in. A class of "" reads no name without a schema.
func (p protection) protectedNamespaceFromMutationTarget(
	tokens []lexer.Token,
	target []string,
	class catalogClass,
) string {
	if namespace := p.qualifierNamespace(target); namespace != "" {
		return namespace
	}
	if len(target) == 0 {
		return ""
	}
	if class != "" && len(target) == 1 {
		if namespace := p.unqualifiedNamespace(class, target[0]); namespace != "" {
			return namespace
		}
	}

	kindIndex := replay.StatementObjectKindIndex(tokens)
	if kindIndex != replay.MutationTargetNotFound &&
		replay.NormalizedIdentifier(tokens[kindIndex]) == "SCHEMA" &&
		p.isProtectedPostgresNamespace(target[0]) {
		return target[0]
	}
	return ""
}

// protectedNewSchema returns the namespace the server owns that an ALTER moves
// its object into with SET SCHEMA, or "". PostgreSQL lets a superuser move a
// table, a view, a type and the rest into pg_catalog or information_schema,
// and the cleanup empties neither.
func (p protection) protectedNewSchema(tokens []lexer.Token) string {
	depth := 0
	for index := 1; index+1 < len(tokens); index++ {
		switch {
		case tokens[index].MatchOperatorValue("("):
			depth++
		case tokens[index].MatchOperatorValue(")"):
			depth--
		case depth == 0 && wordAt(tokens, index) == "SET" && wordAt(tokens, index+1) == "SCHEMA":
			if parts, _ := foldedNameAt(tokens, index+2); len(parts) > 0 && p.isProtectedPostgresNamespace(parts[len(parts)-1]) {
				return parts[len(parts)-1]
			}
		}
	}
	return ""
}

func (p protection) protectedPostgresSchemaClause(tokens []lexer.Token) string {
	for index := 0; index+1 < len(tokens); index++ {
		if replay.NormalizedIdentifier(tokens[index]) != "SCHEMA" {
			continue
		}
		if index > 0 {
			previous := replay.NormalizedIdentifier(tokens[index-1])
			if previous != "IN" && previous != "ON" {
				continue
			}
		}
		if namespace := p.protectedPostgresObjectListNamespace(
			tokens,
			index+1,
			postgresPrivilegeRecipientKeyword(tokens),
			p.protectedPostgresNamespaceObjectAt,
		); namespace != "" {
			return namespace
		}
	}
	return ""
}

func (p protection) protectedPostgresMutationListNamespace(tokens []lexer.Token) string {
	first := replay.NormalizedIdentifier(tokens[0])
	switch first {
	case "DROP":
		const kindIndex = 1
		if kindIndex >= len(tokens) {
			return ""
		}
		kind := replay.NormalizedIdentifier(tokens[kindIndex])
		if !postgresDropSupportsObjectList(tokens, kindIndex, kind) {
			return ""
		}
		targetAt := p.protectedPostgresQualifiedNamespaceAt
		if class, ok := objectKindClass(tokens, kindIndex); ok {
			targetAt = p.protectedNameAt(class)
		}
		if kind == "SCHEMA" {
			targetAt = p.protectedPostgresNamespaceObjectAt
		}
		return p.protectedPostgresObjectListNamespace(
			tokens,
			nameGrammar.ObjectNameIndex(tokens, kindIndex),
			"",
			targetAt,
		)
	case "TRUNCATE":
		index := 1
		if replay.TokenSequenceAt(tokens, index, "TABLE") {
			index++
		}
		return p.protectedPostgresObjectListNamespace(
			tokens,
			index,
			"",
			p.protectedNameAt(classRelation),
		)
	default:
		return ""
	}
}

func postgresDropSupportsObjectList(tokens []lexer.Token, kindIndex int, kind string) bool {
	switch kind {
	case "AGGREGATE", "COLLATION", "CONVERSION", "DOMAIN", "FUNCTION", "INDEX",
		"OPERATOR", "PROCEDURE", "ROUTINE", "SCHEMA", "SEQUENCE", "STATISTICS",
		"TABLE", "TYPE", "VIEW":
		return true
	case "FOREIGN":
		return replay.TokenSequenceAt(tokens, kindIndex, "FOREIGN", "TABLE")
	case "MATERIALIZED":
		return replay.TokenSequenceAt(tokens, kindIndex, "MATERIALIZED", "VIEW")
	default:
		return false
	}
}

func (p protection) protectedPostgresSpecialMutationNamespace(tokens []lexer.Token) string {
	first := replay.NormalizedIdentifier(tokens[0])
	switch first {
	case "ALTER", "CREATE", "DROP":
		return p.protectedPostgresSpecialDDLNamespace(tokens)
	case "IMPORT":
		if replay.ContainsTokenSequence(tokens, "FOREIGN", "SCHEMA") {
			return p.protectedPostgresNamespaceAfterKeyword(
				tokens,
				"INTO",
				1,
				p.protectedPostgresNamespaceObjectAt,
			)
		}
	case "REFRESH":
		if replay.TokenSequenceAt(tokens, 1, "MATERIALIZED", "VIEW") {
			index := 3
			if replay.TokenSequenceAt(tokens, index, "CONCURRENTLY") {
				index++
			}
			return p.protectedNameAt(classRelation)(tokens, index)
		}
	case "REINDEX":
		return p.protectedPostgresReindexNamespace(tokens)
	}
	return ""
}

func (p protection) protectedPostgresSpecialDDLNamespace(tokens []lexer.Token) string {
	kindIndex := postgresSpecialDDLKindIndex(tokens)
	if kindIndex >= len(tokens) {
		return ""
	}
	kind := replay.NormalizedIdentifier(tokens[kindIndex])
	switch kind {
	case "AGGREGATE", "COLLATION", "CONVERSION", "OPERATOR", "STATISTICS":
		return p.protectedPostgresNamedSpecialDDLNamespace(tokens, kindIndex, kind)
	case "INDEX":
		// CREATE INDEX names the table after ON, which the mutation targets
		// read; ALTER INDEX names the index itself.
		if replay.NormalizedIdentifier(tokens[0]) != "ALTER" {
			return ""
		}
		return p.protectedNameAt(classRelation)(tokens, nameGrammar.ObjectNameIndex(tokens, kindIndex))
	case "EXTENSION":
		return p.protectedPostgresNamespaceAfterKeyword(
			tokens,
			"SCHEMA",
			kindIndex+1,
			p.protectedPostgresNamespaceObjectAt,
		)
	case "POLICY", "TRIGGER":
		return p.protectedPostgresNamespaceAfterKeyword(
			tokens,
			"ON",
			kindIndex+1,
			p.protectedNameAt(classRelation),
		)
	case "CONSTRAINT":
		if !replay.TokenSequenceAt(tokens, kindIndex, "CONSTRAINT", "TRIGGER") {
			return ""
		}
		return p.protectedPostgresNamespaceAfterKeyword(
			tokens,
			"ON",
			kindIndex+2,
			p.protectedNameAt(classRelation),
		)
	case "RULE":
		keyword := "ON"
		if replay.NormalizedIdentifier(tokens[0]) == "CREATE" {
			keyword = "TO"
		}
		return p.protectedPostgresNamespaceAfterKeyword(
			tokens,
			keyword,
			kindIndex+1,
			p.protectedNameAt(classRelation),
		)
	default:
		return ""
	}
}

func postgresSpecialDDLKindIndex(tokens []lexer.Token) int {
	index := 1
	if replay.NormalizedIdentifier(tokens[0]) == "CREATE" &&
		replay.TokenSequenceAt(tokens, index, "OR", "REPLACE") {
		index += 2
	}
	return index
}

func (p protection) protectedPostgresNamedSpecialDDLNamespace(
	tokens []lexer.Token,
	kindIndex int,
	kind string,
) string {
	nameIndex := kindIndex + 1
	if kind == "OPERATOR" &&
		(replay.TokenSequenceAt(tokens, nameIndex, "CLASS") ||
			replay.TokenSequenceAt(tokens, nameIndex, "FAMILY")) {
		nameIndex++
	}
	nameIndex = nameGrammar.SkipNameModifiers(tokens, nameIndex)
	class, _ := objectKindClass(tokens, kindIndex)
	nameAt := p.protectedNameAt(class)
	if replay.NormalizedIdentifier(tokens[0]) == "CREATE" {
		nameAt = p.createdNameAt
	}
	if namespace := p.protectedPostgresObjectListNamespace(
		tokens,
		nameIndex,
		"",
		nameAt,
	); namespace != "" {
		return namespace
	}
	if kind == "STATISTICS" {
		return p.protectedPostgresNamespaceAfterKeyword(
			tokens,
			"FROM",
			nameIndex,
			p.protectedNameAt(classRelation),
		)
	}
	return ""
}

func (p protection) protectedPostgresReindexNamespace(tokens []lexer.Token) string {
	for index := 1; index < len(tokens); index++ {
		switch replay.NormalizedIdentifier(tokens[index]) {
		case "DATABASE", "SYSTEM":
			return ""
		case "INDEX", "TABLE":
			targetIndex := nameGrammar.SkipNameModifiers(tokens, index+1)
			return p.protectedNameAt(classRelation)(tokens, targetIndex)
		case "SCHEMA":
			targetIndex := nameGrammar.SkipNameModifiers(tokens, index+1)
			return p.protectedPostgresNamespaceObjectAt(tokens, targetIndex)
		}
	}
	return ""
}

func (p protection) protectedPostgresNamespaceAfterKeyword(
	tokens []lexer.Token,
	keyword string,
	start int,
	targetAt func([]lexer.Token, int) string,
) string {
	index := findPostgresKeyword(tokens, keyword, start)
	if index == replay.MutationTargetNotFound {
		return ""
	}
	// CREATE STATISTICS may write ONLY before the table it reads after FROM.
	if wordAt(tokens, index+1) == "ONLY" {
		index++
	}
	return targetAt(tokens, index+1)
}

func (p protection) protectedPostgresObjectTarget(tokens []lexer.Token) string {
	onIndex := findPostgresKeyword(tokens, "ON", 1)
	if onIndex == replay.MutationTargetNotFound || onIndex+1 >= len(tokens) {
		return ""
	}

	targetIndex := onIndex + 1
	classWidth := postgresObjectClassWidth(tokens, targetIndex)
	targetIndex += classWidth
	targetAt := p.protectedPostgresQualifiedNamespaceAt
	switch class, ok := objectKindClass(tokens, onIndex+1); {
	case classWidth == 0:
		targetAt = p.protectedNameAt(classRelation)
	case classWidth == 1 && replay.NormalizedIdentifier(tokens[onIndex+1]) == "SCHEMA":
		targetAt = p.protectedPostgresNamespaceObjectAt
	case classWidth == 1 && replay.NormalizedIdentifier(tokens[onIndex+1]) == "COLUMN":
		targetAt = p.protectedColumnAt
	case ok:
		targetAt = p.protectedNameAt(class)
	}
	if namespace := p.protectedPostgresObjectListNamespace(
		tokens,
		targetIndex,
		postgresPrivilegeRecipientKeyword(tokens),
		targetAt,
	); namespace != "" {
		return namespace
	}

	kind := replay.NormalizedIdentifier(tokens[onIndex+1])
	if kind != "CONSTRAINT" && kind != "POLICY" && kind != "RULE" && kind != "TRIGGER" {
		return ""
	}
	relationOnIndex := findPostgresKeyword(tokens, "ON", targetIndex+1)
	if relationOnIndex == replay.MutationTargetNotFound {
		return ""
	}
	return p.protectedNameAt(classRelation)(tokens, relationOnIndex+1)
}

// protectedColumnAt reads the column a COMMENT or a SECURITY LABEL names:
// schema.table.column, whose first part is a namespace, or table.column,
// whose first part is a table written without a schema.
func (p protection) protectedColumnAt(tokens []lexer.Token, index int) string {
	parts, _ := replay.QualifiedIdentifierAt(tokens, index)
	switch len(parts) {
	case 0, 1:
		return ""
	case 2:
		return p.unqualifiedNamespace(classRelation, parts[0])
	}
	return p.protectedPostgresQualifiedNamespaceAt(tokens, index)
}

func (p protection) protectedPostgresObjectListNamespace(
	tokens []lexer.Token,
	start int,
	stopKeyword string,
	targetAt func([]lexer.Token, int) string,
) string {
	expectTarget := true
	depth := 0
	for index := start; index < len(tokens); index++ {
		if depth == 0 && stopKeyword != "" && postgresKeywordAt(tokens[index], stopKeyword) {
			return ""
		}
		if tokens[index].MatchOperatorValue("(") {
			depth++
			continue
		}
		if tokens[index].MatchOperatorValue(")") {
			depth = max(depth-1, 0)
			continue
		}
		if depth != 0 {
			continue
		}
		if tokens[index].MatchOperatorValue(",") {
			expectTarget = true
			continue
		}
		// Each item of a list of relations may begin with ONLY, which is a
		// reserved word and so never the item itself.
		if !expectTarget || wordAt(tokens, index) == "ONLY" {
			continue
		}
		if namespace := targetAt(tokens, index); namespace != "" {
			return namespace
		}
		parts, next := replay.QualifiedIdentifierAt(tokens, index)
		if len(parts) == 0 {
			continue
		}
		expectTarget = false
		index = next - 1
	}
	return ""
}

func (p protection) protectedPostgresNamespaceObjectAt(tokens []lexer.Token, index int) string {
	if index < 0 || index >= len(tokens) {
		return ""
	}
	name := replay.IdentifierValue(tokens[index])
	if !p.isProtectedPostgresNamespace(name) {
		return ""
	}
	return name
}

// protectedPostgresQualifiedNamespaceAt returns the namespace the server owns
// that a qualifier of the dotted name beginning at index names, as
// [protection.qualifierNamespace] reads it, or "". An operator's symbol is no
// identifier, so in `pg_catalog.===` every identifier read is a qualifier.
func (p protection) protectedPostgresQualifiedNamespaceAt(tokens []lexer.Token, index int) string {
	if index < 0 || index >= len(tokens) || index > 0 && tokens[index-1].MatchOperatorValue(".") {
		return ""
	}
	parts, next := replay.QualifiedIdentifierAt(tokens, index)
	if next < len(tokens) && tokens[next].MatchOperatorValue(".") {
		parts = append(parts, "")
	}
	return p.qualifierNamespace(parts)
}

// qualifierNamespace returns the namespace the server owns that the schema of
// the dotted name parts names, or "". The schema is the first part, or the
// second when the first names the dev database: PostgreSQL accepts the name
// of the current database in front of a schema, so
// `ptah_dev.pg_catalog.pg_authid` is pg_catalog.pg_authid, measured on
// PostgreSQL 18, and refuses any other with "cross-database references are not
// implemented". A guard that read no session knows no database, and reads
// the second part of three as a schema too. The session's own pg_temp is not one where the guard
// accepts session tables.
func (p protection) qualifierNamespace(parts []string) string {
	if len(parts) < 2 {
		return ""
	}
	schemas := parts[:1]
	if len(parts) >= 3 && (p.database == "" || strings.EqualFold(parts[0], p.database)) {
		schemas = parts[:2]
	}
	for _, part := range schemas {
		if !p.isProtectedPostgresNamespace(part) || p.sessionTables && part == "pg_temp" {
			continue
		}
		return part
	}
	return ""
}

// isProtectedPostgresNamespace reports whether namespace is one the server of
// the dialect owns ([pgsystemschema.IsPostgresFamilySystemSchema]). The name
// is folded to lower case first, so a quoted lookalike in another case is
// refused as well: a replay refuses where it cannot tell.
func (p protection) isProtectedPostgresNamespace(namespace string) bool {
	return pgsystemschema.IsPostgresFamilySystemSchema(p.dialect, strings.ToLower(strings.TrimSpace(namespace)))
}

func postgresGlobalDCLOrMetadata(tokens []lexer.Token) string {
	first := replay.NormalizedIdentifier(tokens[0])
	switch first {
	case "ALTER":
		return postgresGlobalAlterOperation(tokens)
	case "COMMENT", "SECURITY":
		return postgresGlobalMetadataOperation(tokens)
	case "CREATE":
		if replay.TokenSequenceAt(tokens, 1, "GROUP") {
			return "CREATE GROUP"
		}
	case "DROP":
		if replay.TokenSequenceAt(tokens, 1, "GROUP") {
			return "DROP GROUP"
		}
		if replay.TokenSequenceAt(tokens, 1, "OWNED") {
			return "DROP OWNED"
		}
	case "GRANT", "REVOKE":
		return postgresGlobalPrivilegeOperation(tokens)
	case "REASSIGN":
		if replay.TokenSequenceAt(tokens, 1, "OWNED") {
			return "REASSIGN OWNED"
		}
	}
	return ""
}

// postgresGlobalAlterOperation names an ALTER whose effect outlives the realm
// cleanup, or "" for any other.
//
// ALTER DEFAULT PRIVILEGES without IN SCHEMA is not one of them: it sets a
// global default, which pg_default_acl records per database, and the realm
// cleanup returns every global default of a named role to the built-in one
// (stokaro/ptah#3772). CockroachDB's FOR ALL ROLES without IN SCHEMA is: no
// read can say what it holds apart from the built-in default, so the cleanup
// cannot reset it.
func postgresGlobalAlterOperation(tokens []lexer.Token) string {
	switch {
	case isGlobalAllRolesDefaultPrivileges(tokens):
		return "ALTER DEFAULT PRIVILEGES FOR ALL ROLES without IN SCHEMA"
	case replay.TokenSequenceAt(tokens, 1, "GROUP"):
		return "ALTER GROUP"
	case replay.TokenSequenceAt(tokens, 1, "LARGE", "OBJECT"):
		return "ALTER LARGE OBJECT"
	case replay.TokenSequenceAt(tokens, 1, "EXTENSION"):
		return "ALTER EXTENSION"
	case replay.TokenSequenceAt(tokens, 1, "SCHEMA"):
		return "ALTER SCHEMA metadata"
	default:
		return ""
	}
}

// isGlobalAllRolesDefaultPrivileges reports ALTER DEFAULT PRIVILEGES FOR ALL
// ROLES without IN SCHEMA.
func isGlobalAllRolesDefaultPrivileges(tokens []lexer.Token) bool {
	return replay.TokenSequenceAt(tokens, 1, "DEFAULT", "PRIVILEGES", "FOR", "ALL", "ROLES") &&
		!replay.ContainsTokenSequence(tokens, "IN", "SCHEMA")
}

func postgresGlobalPrivilegeOperation(tokens []lexer.Token) string {
	first := replay.NormalizedIdentifier(tokens[0])
	recipientKeyword := postgresPrivilegeRecipientKeyword(tokens)
	onIndex := findPostgresKeyword(tokens, "ON", 1)
	recipientIndex := findPostgresKeyword(tokens, recipientKeyword, 1)
	if onIndex == replay.MutationTargetNotFound ||
		(recipientIndex != replay.MutationTargetNotFound && onIndex > recipientIndex) {
		return first + " role membership"
	}
	if onIndex+1 >= len(tokens) {
		return first + " global privilege"
	}

	classIndex := onIndex + 1
	if replay.NormalizedIdentifier(tokens[classIndex]) == "ALL" {
		classIndex++
	}
	if classIndex >= len(tokens) {
		return first + " global privilege"
	}
	switch replay.NormalizedIdentifier(tokens[classIndex]) {
	case "DATABASE", "LANGUAGE", "PARAMETER", "ROLE", "SCHEMA", "TABLEGROUP", "TABLESPACE":
		return first + " database or global privilege"
	case "FOREIGN":
		return first + " foreign server privilege"
	case "LARGE":
		if replay.TokenSequenceAt(tokens, classIndex, "LARGE", "OBJECT") ||
			replay.TokenSequenceAt(tokens, classIndex, "LARGE", "OBJECTS") {
			return first + " large object privilege"
		}
	case "SERVER":
		return first + " server privilege"
	}
	return ""
}

// postgresSchemaStateReturned reports a statement whose effect the scope's reset
// undoes: a schema's comment and its privileges in a plan rehearsal, and its
// comment alone in a migration replay.
func postgresSchemaStateReturned(tokens []lexer.Token, scope replay.Scope) bool {
	if !postgresSchemaStateStatement(tokens) {
		return false
	}
	return scope.SchemaStateReturned ||
		(scope.SchemaCommentReturned && replay.NormalizedIdentifier(tokens[0]) == "COMMENT")
}

// postgresSchemaStateStatement reports a comment on a schema, or a privilege
// granted or revoked on one: what a reset that returns a schema's state undoes;
// see [replay.Scope.SchemaStateReturned]. A security label is not one, because
// no reset reads it.
func postgresSchemaStateStatement(tokens []lexer.Token) bool {
	onIndex := findPostgresKeyword(tokens, "ON", 1)
	if onIndex == replay.MutationTargetNotFound || replay.NormalizedIdentifier(replay.TokenAt(tokens, onIndex+1)) != "SCHEMA" {
		return false
	}
	switch replay.NormalizedIdentifier(tokens[0]) {
	case "COMMENT", "GRANT", "REVOKE":
		return true
	}
	return false
}

// commentOnDroppedObject reports a comment on an extension or a schema that
// every cleanup of the run drops: COMMENT ON EXTENSION or COMMENT ON SCHEMA,
// a single name and IS, on a run whose survivors were recorded, naming an
// extension or a schema they do not name. The run created it, and the comment
// is dropped with it; see [replay.CleanupSurvivors]. pg_dump writes one for
// every extension it dumps, and Ptah renders one for an extension or a schema
// that declares a comment.
//
// The name is compared as the server stores it ([storedName]). A Unicode
// escape reaches it decoded, as the quoted identifier it spells
// ([decodedUnicodeIdentifiers]), and a schema the server owns is refused
// whatever the claim found: the server creates pg_temp and
// pg_toast_temp schemas as sessions need them and keeps them afterwards, so
// one the run's own session created is missing from the claim and outlives
// the run.
func (p protection) commentOnDroppedObject(tokens []lexer.Token, survivors replay.CleanupSurvivors) bool {
	if !survivors.Recorded || len(tokens) != 6 ||
		!replay.TokenSequenceAt(tokens, 0, "COMMENT", "ON") || !replay.TokenSequenceAt(tokens, 4, "IS") {
		return false
	}
	name := tokens[3]
	if name.Type != lexer.TokenIdentifier && !quotedIdentifier(name) {
		return false
	}
	stored := storedName(name)
	switch replay.NormalizedIdentifier(tokens[2]) {
	case "EXTENSION":
		return !slices.Contains(survivors.Extensions, stored)
	case "SCHEMA":
		return !p.isProtectedPostgresNamespace(stored) && !slices.Contains(survivors.Schemas, stored)
	}
	return false
}

func postgresGlobalMetadataOperation(tokens []lexer.Token) string {
	onIndex := findPostgresKeyword(tokens, "ON", 1)
	if onIndex == replay.MutationTargetNotFound || onIndex+1 >= len(tokens) {
		return ""
	}
	switch replay.NormalizedIdentifier(tokens[onIndex+1]) {
	case "ACCESS", "CAST", "DATABASE", "EVENT", "EXTENSION", "LANGUAGE", "PUBLICATION",
		"ROLE", "SCHEMA", "SERVER", "SUBSCRIPTION", "TABLEGROUP", "TABLESPACE", "TRANSFORM":
		return replay.NormalizedIdentifier(tokens[0]) + " ON global metadata"
	case "FOREIGN":
		return replay.NormalizedIdentifier(tokens[0]) + " ON foreign server metadata"
	case "LARGE":
		if replay.TokenSequenceAt(tokens, onIndex+1, "LARGE", "OBJECT") {
			return replay.NormalizedIdentifier(tokens[0]) + " ON large object metadata"
		}
	}
	return ""
}

func postgresRoleOrAuthorizationChange(tokens []lexer.Token) string {
	if replay.NormalizedIdentifier(tokens[0]) != "SET" {
		return ""
	}

	if replay.TokenSequenceAt(tokens, 1, "ROLE") ||
		replay.TokenSequenceAt(tokens, 1, "LOCAL", "ROLE") ||
		replay.TokenSequenceAt(tokens, 1, "SESSION", "ROLE") {
		return "SET ROLE"
	}
	if replay.TokenSequenceAt(tokens, 1, "SESSION", "AUTHORIZATION") ||
		replay.TokenSequenceAt(tokens, 1, "LOCAL", "SESSION", "AUTHORIZATION") ||
		replay.TokenSequenceAt(tokens, 1, "SESSION", "SESSION", "AUTHORIZATION") {
		return "SET SESSION AUTHORIZATION"
	}
	return ""
}

func postgresDialectGlobalOperation(dialect string, tokens []lexer.Token) string {
	switch platform.NormalizeDialect(dialect) {
	case platform.CockroachDB:
		return cockroachGlobalOperation(tokens)
	case platform.YugabyteDB:
		return yugabyteGlobalOperation(tokens)
	default:
		return ""
	}
}

func cockroachGlobalOperation(tokens []lexer.Token) string {
	if operation := cockroachClusterSettingOperation(tokens); operation != "" {
		return operation
	}
	if operation := cockroachGlobalDDLOperation(tokens); operation != "" {
		return operation
	}
	return cockroachJobOrIOOperation(tokens)
}

func cockroachClusterSettingOperation(tokens []lexer.Token) string {
	first := replay.NormalizedIdentifier(tokens[0])
	switch {
	case first == "SET" && replay.TokenSequenceAt(tokens, 1, "CLUSTER", "SETTING"):
		return "SET CLUSTER SETTING"
	case first == "RESET" && replay.TokenSequenceAt(tokens, 1, "CLUSTER", "SETTING"):
		return "RESET CLUSTER SETTING"
	default:
		return ""
	}
}

func cockroachGlobalDDLOperation(tokens []lexer.Token) string {
	first := replay.NormalizedIdentifier(tokens[0])
	switch {
	case (first == "CREATE" || first == "ALTER" || first == "DROP") &&
		replay.TokenSequenceAt(tokens, 1, "CHANGEFEED"):
		return first + " CHANGEFEED"
	case (first == "CREATE" || first == "ALTER" || first == "DROP") &&
		replay.TokenSequenceAt(tokens, 1, "EXTERNAL", "CONNECTION"):
		return first + " EXTERNAL CONNECTION"
	case (first == "CREATE" || first == "ALTER" || first == "DROP") &&
		replay.TokenSequenceAt(tokens, 1, "TENANT"):
		return first + " TENANT"
	case (first == "CREATE" || first == "ALTER" || first == "DROP") &&
		replay.TokenSequenceAt(tokens, 1, "SCHEDULE"):
		return first + " SCHEDULE"
	case first == "ALTER" && replay.TokenSequenceAt(tokens, 1, "RANGE"):
		return "ALTER RANGE"
	default:
		return ""
	}
}

func cockroachJobOrIOOperation(tokens []lexer.Token) string {
	first := replay.NormalizedIdentifier(tokens[0])
	switch first {
	case "BACKUP", "EXPORT", "IMPORT", "RESTORE":
		return first
	case "CANCEL", "PAUSE", "RESUME":
		if replay.TokenSequenceAt(tokens, 1, "JOB") ||
			replay.TokenSequenceAt(tokens, 1, "JOBS") ||
			replay.TokenSequenceAt(tokens, 1, "SCHEDULE") ||
			replay.TokenSequenceAt(tokens, 1, "SCHEDULES") {
			return first + " cluster job"
		}
	default:
		return ""
	}
	return ""
}

func yugabyteGlobalOperation(tokens []lexer.Token) string {
	first := replay.NormalizedIdentifier(tokens[0])
	if (first == "CREATE" || first == "ALTER" || first == "DROP") &&
		replay.TokenSequenceAt(tokens, 1, "TABLEGROUP") {
		return first + " TABLEGROUP"
	}
	return ""
}

func postgresSessionOrControlOperation(tokens []lexer.Token) string {
	first := replay.NormalizedIdentifier(tokens[0])
	if first == "REINDEX" &&
		(replay.ContainsIdentifier(tokens, "DATABASE") || replay.ContainsIdentifier(tokens, "SYSTEM")) {
		return "REINDEX database or system"
	}
	if first == "SET" || first == "RESET" {
		return postgresSettingOperation(first, tokens)
	}
	switch first {
	case "ABORT", "BEGIN", "CHECKPOINT", "COMMIT", "DEALLOCATE", "DECLARE",
		"DISCARD", "END", "EXECUTE", "FETCH", "LISTEN", "LOAD", "LOCK", "MOVE",
		"NOTIFY", "PREPARE", "RELEASE", "ROLLBACK", "SAVEPOINT", "START", "UNLISTEN":
		return first + " session or transaction state"
	default:
		return ""
	}
}

// postgresCallArguments splits the arguments of the call whose opening
// parenthesis is at open into their tokens, at the commas outside any nested
// parentheses. It returns nil when the call is not closed.
func postgresCallArguments(tokens []lexer.Token, open int) [][]lexer.Token {
	if open >= len(tokens) || !tokens[open].MatchOperatorValue("(") {
		return nil
	}
	var arguments [][]lexer.Token
	var current []lexer.Token
	depth := 0
	for index := open + 1; index < len(tokens); index++ {
		token := tokens[index]
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")") && depth == 0:
			return append(arguments, current)
		case token.MatchOperatorValue(")"):
			depth--
		case token.MatchOperatorValue(",") && depth == 0:
			arguments = append(arguments, current)
			current = nil
			continue
		}
		current = append(current, token)
	}
	return nil
}

func selectsIntoPostgresTemporaryObject(tokens []lexer.Token) bool {
	for index := 0; index+1 < len(tokens); index++ {
		if replay.NormalizedIdentifier(tokens[index]) != "INTO" {
			continue
		}
		targetIndex := index + 1
		if replay.TokenSequenceAt(tokens, targetIndex, "GLOBAL") ||
			replay.TokenSequenceAt(tokens, targetIndex, "LOCAL") {
			targetIndex++
		}
		if replay.TokenSequenceAt(tokens, targetIndex, "TEMP") ||
			replay.TokenSequenceAt(tokens, targetIndex, "TEMPORARY") {
			return true
		}
	}
	return false
}

// dangerousPostgresFunctionCall names the first call the replay refuses, as
// [functionReach] answers for the function called.
func dangerousPostgresFunctionCall(tokens []lexer.Token, scope replay.Scope) string {
	if definesPostgresRoutine(tokens) || replay.NormalizedIdentifier(tokens[0]) == "CALL" {
		return ""
	}
	operation, _ := refusedPostgresCall(tokens, scope)
	return operation
}

// refusedPostgresCall returns what the first call in tokens that the guard
// refuses does ([functionReach]) and the function's name, or "". A call of
// set_config whose setting the guard accepts as a SET is not one.
func refusedPostgresCall(tokens []lexer.Token, scope replay.Scope) (operation, name string) {
	for index := 0; index+1 < len(tokens); index++ {
		if !tokens[index+1].MatchOperatorValue("(") {
			continue
		}
		called := replay.NormalizedIdentifier(tokens[index])
		// The SQL such a function runs is judged from its arguments; see
		// [protection.sqlTextRefusal].
		if sqlreach.RunsSQLText(called) {
			continue
		}
		// A call spells its arguments, so the setting a set_config call makes
		// can be read and judged as SET is. A function only named, as by an
		// operator or an aggregate, cannot; see [referencedFunctionReach].
		if called == "SET_CONFIG" {
			if setting, ok := postgresSetConfig(tokens, index+1); ok && setting.accepted() {
				continue
			}
		}
		if operation := functionReach(called, scope); operation != "" {
			return operation, replay.IdentifierValue(tokens[index])
		}
	}
	return "", ""
}

// functionReach names what running the function name, folded to upper case,
// does that the realm cannot hold, or is "" for a function the guard lets a
// statement run. It is the one answer for a function a statement calls
// ([dangerousPostgresFunctionCall]) and for one it names for the server to
// call later ([referencedFunctionReach]), so a function refused as a call is
// refused as an operator's or an aggregate's as well. A function that runs SQL
// text is refused where it is named, since the text the server passes it is
// not written there; a call of one is judged by [protection.sqlTextRefusal].
// Trust, and a server the run owns, lift that, as they lift a DO block. Under
// [replay.Scope.TrustedSQL] a dblink function is not one, and neither is a
// function of [serverFileFunctions]: each reaches past the database and
// changes nothing in it that the cleanup misses. The control, replication,
// large object, collation import and advisory lock functions are refused
// either way, because they act on the server the run uses, on state the
// realm cleanup cannot remove, or on the replay's session.
func functionReach(name string, scope replay.Scope) string {
	// The control and replication functions are the ones the PostgreSQL
	// descriptor states, which the plan and check-assertion scans of
	// internal/sqlreach refuse too. The check-assertion validator refuses the
	// same set in a predicate it is about to send to a live database. The rest
	// below are this guard's own: they answer what a dev-clean run may
	// execute, which is a wider question.
	described, _ := platform.Lookup(platform.Postgres)
	if slices.Contains(described.Reach.ControlFunctions.Names, name) {
		return "cluster control function"
	}
	if slices.Contains(described.Reach.ReplicationFunctions.Names, name) {
		return "replication state operation"
	}
	if operation, ok := serverFileFunctions[name]; ok {
		if scope.TrustedSQL {
			return ""
		}
		return operation
	}
	if sqlreach.RunsSQLText(name) {
		if scope.TrustedSQL || scope.Server {
			return ""
		}
		return "SQL text function"
	}
	switch name {
	case "DBLINK", "DBLINK_CANCEL_QUERY", "DBLINK_CLOSE", "DBLINK_CONNECT",
		"DBLINK_CONNECT_U", "DBLINK_DISCONNECT", "DBLINK_EXEC", "DBLINK_FETCH",
		"DBLINK_GET_RESULT", "DBLINK_OPEN", "DBLINK_SEND_QUERY":
		if !scope.TrustedSQL {
			return "external dblink operation"
		}
	case "LO_CLOSE", "LO_CREATE", "LO_EXPORT", "LO_FROM_BYTEA", "LO_IMPORT",
		"LO_LSEEK", "LO_LSEEK64", "LO_OPEN", "LO_PUT", "LO_TRUNCATE",
		"LO_TRUNCATE64", "LO_UNLINK", "LOWRITE":
		return "large object operation"
	case "PG_ADVISORY_LOCK", "PG_ADVISORY_LOCK_SHARED", "PG_TRY_ADVISORY_LOCK",
		"PG_TRY_ADVISORY_LOCK_SHARED":
		return "session advisory lock"
	case "PG_IMPORT_SYSTEM_COLLATIONS":
		// It adds a collation for each locale of the server's host to the
		// schema its argument names, a regnamespace the guard cannot read:
		// 'pg_catalog' adds them to the catalog.
		return "collation import"
	}
	return ""
}

// serverFileFunctions are the functions that read, list or change the files
// of the server's host, by what the refusal says each does. The realm is the
// dev database: a file a function writes, renames or removes outlives the
// cleanup, and what one reads or lists leaves the database for the run's
// output. They are refused as an external COPY is, which reads and writes the
// same files, and trust lifts them as it lifts that COPY. The large object
// functions lo_import and lo_export, which read and write a file on the host
// too, stay refused in every scope with the rest of the large object
// functions ([functionReach]). pg_file_write and the other adminpack
// functions exist on servers older than PostgreSQL 17.
var serverFileFunctions = map[string]string{
	"PG_READ_FILE":            "server file read",
	"PG_READ_BINARY_FILE":     "server file read",
	"PG_STAT_FILE":            "server file status read",
	"PG_LS_DIR":               "server directory listing",
	"PG_LS_LOGDIR":            "server directory listing",
	"PG_LS_WALDIR":            "server directory listing",
	"PG_LS_TMPDIR":            "server directory listing",
	"PG_LS_ARCHIVE_STATUSDIR": "server directory listing",
	"PG_LS_LOGICALSNAPDIR":    "server directory listing",
	"PG_LS_LOGICALMAPDIR":     "server directory listing",
	"PG_LS_REPLSLOTDIR":       "server directory listing",
	"PG_FILE_WRITE":           "server file write",
	"PG_FILE_RENAME":          "server file write",
	"PG_FILE_UNLINK":          "server file write",
	"PG_FILE_SYNC":            "server file write",
}

func definesPostgresRoutine(tokens []lexer.Token) bool {
	if len(tokens) == 0 {
		return false
	}
	first := replay.NormalizedIdentifier(tokens[0])
	if first != "CREATE" && first != "ALTER" {
		return false
	}
	index := 1
	if first == "CREATE" && replay.TokenSequenceAt(tokens, index, "OR", "REPLACE") {
		index += 2
	}
	return replay.TokenSequenceAt(tokens, index, "FUNCTION") ||
		replay.TokenSequenceAt(tokens, index, "PROCEDURE") ||
		first == "ALTER" && replay.TokenSequenceAt(tokens, index, "ROUTINE")
}

func postgresObjectClassWidth(tokens []lexer.Token, index int) int {
	switch replay.NormalizedIdentifier(tokens[index]) {
	case "ACCESS", "EVENT", "LARGE", "MATERIALIZED":
		return 2
	case "FOREIGN":
		if replay.TokenSequenceAt(tokens, index, "FOREIGN", "DATA", "WRAPPER") {
			return 3
		}
		return 2
	case "OPERATOR":
		if replay.TokenSequenceAt(tokens, index, "OPERATOR", "CLASS") ||
			replay.TokenSequenceAt(tokens, index, "OPERATOR", "FAMILY") {
			return 2
		}
		return 1
	case "TEXT":
		if replay.TokenSequenceAt(tokens, index, "TEXT", "SEARCH") {
			return min(3, len(tokens)-index)
		}
		return 1
	case "AGGREGATE", "CAST", "COLLATION", "COLUMN", "CONSTRAINT", "CONVERSION",
		"DATABASE", "DOMAIN", "EXTENSION", "FUNCTION", "INDEX", "LANGUAGE",
		"PARAMETER", "POLICY", "PROCEDURE", "PUBLICATION", "ROLE", "ROUTINE",
		"RULE", "SCHEMA", "SEQUENCE", "SERVER", "STATISTICS", "SUBSCRIPTION",
		"TABLE", "TABLEGROUP", "TABLESPACE", "TRANSFORM", "TRIGGER", "TYPE", "VIEW":
		return 1
	default:
		return 0
	}
}

func postgresPrivilegeRecipientKeyword(tokens []lexer.Token) string {
	if len(tokens) > 0 && replay.NormalizedIdentifier(tokens[0]) == "REVOKE" {
		return "FROM"
	}
	return "TO"
}

func findPostgresKeyword(tokens []lexer.Token, value string, start int) int {
	for index := max(start, 0); index < len(tokens); index++ {
		if postgresKeywordAt(tokens[index], value) {
			return index
		}
	}
	return replay.MutationTargetNotFound
}

func postgresKeywordAt(token lexer.Token, value string) bool {
	return token.Type == lexer.TokenIdentifier && strings.EqualFold(token.Value, value)
}
