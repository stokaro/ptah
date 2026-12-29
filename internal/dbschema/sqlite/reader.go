package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/sqlite/sqlitetable"
	"ptah.run/internal/builtindialects"
	"ptah.run/internal/collatedkey"
	"ptah.run/internal/defaultlit"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/indexkey"
	"ptah.run/internal/lexer"
	"ptah.run/internal/parser"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlrunner"
	"ptah.run/internal/viewcolumns"
)

// sqliteName is one name as SQLite's tokenizer reads it: in double quotes, in
// backticks, in brackets, or bare, and qualified by its schema where the
// statement wrote one.
const sqliteName = `(?:"(?:[^"]|"")*"|` + "`(?:[^`]|``)*`" + `|\[[^\]]*\]|[^\s.,"` + "`" + `\[;()]+)`

// triggerHeaderPattern reads the head of the CREATE TRIGGER text SQLite
// stores. SQLite stores the text as written, so the table after ON may be
// qualified and quoted: sqlite3 3.54.0 stores `ON main."my t"` and `ON
// [main].[T2]` as written, and drops the schema of the trigger's own name
// alone. The table is read from tbl_name instead, which SQLite stores without
// the schema and the quotes.
var triggerHeaderPattern = regexp.MustCompile(
	`(?is)\ACREATE\s+(?:TEMP(?:ORARY)?\s+)?TRIGGER\s+(?:IF\s+NOT\s+EXISTS\s+)?` +
		sqliteName + `(?:\s*\.\s*` + sqliteName + `)?\s+(?:(BEFORE|AFTER|INSTEAD\s+OF)\s+)?` +
		`(INSERT|UPDATE|DELETE)(?:\s+OF\s+(` + sqliteName + `(?:\s*,\s*` + sqliteName + `)*))?\s+` +
		`ON\s+` + sqliteName + `(?:\s*\.\s*` + sqliteName + `)?(?:\s+FOR\s+EACH\s+(ROW|STATEMENT))?\s+`,
)

// Reader reads schema information from SQLite databases.
type Reader struct {
	db     sqlrunner.Runner
	schema string
}

type tableColumnKey struct {
	table  string
	column string
}

// NewSQLiteReader creates a SQLite schema reader.
func NewSQLiteReader(db sqlrunner.Runner, schema string) *Reader {
	if schema == "" {
		schema = "main"
	}
	return &Reader{db: db, schema: schema}
}

// ReadSchema is [Reader.ReadSchemaContext] under context.Background(), the
// context-free half of the pair [catalog.SchemaReader] declares. Prefer the
// Context form: only it can be told to stop.
func (r *Reader) ReadSchema() (*catalog.Database, error) {
	return r.ReadSchemaContext(context.Background())
}

// ReadSchemaContext reads user tables, indexes, constraints, views, and
// triggers.
func (r *Reader) ReadSchemaContext(ctx context.Context) (*catalog.Database, error) {
	sqliteCatalog, err := r.readSchemaCatalog(ctx)
	if err != nil {
		return nil, err
	}

	// Virtual tables and their shadow tables are excluded from every per-table
	// PRAGMA. A virtual table has no column list of its own to read, and
	// asking for one is not merely useless: pragma_table_xinfo has to load the
	// module to answer, so a single virtual table whose module this build does
	// not register fails the whole batch with `no such module: <name>` and
	// takes the rest of the schema down with it.
	skipped := sqliteCatalog.nonOrdinaryTableNames()

	columnsByTable, err := r.readColumnsByTable(ctx, skipped)
	if err != nil {
		return nil, err
	}

	indexesByTable, uniqueConstraintsByTable, err := r.readIndexesByTable(ctx,
		sqliteCatalog.indexDDLByName, sqliteCatalog.tableDDLByName, skipped,
	)
	if err != nil {
		return nil, err
	}

	foreignKeysByTable, err := r.readForeignKeysByTable(ctx, sqliteCatalog.tableDDLByName, columnsByTable, skipped)
	if err != nil {
		return nil, err
	}

	var schema catalog.Database
	blocked := make(map[string]bool)
	for _, tableName := range sqliteCatalog.tableNames {
		if spec, ok := sqliteCatalog.virtualTables[tableName]; ok {
			table, err := r.readVirtualTable(tableName, spec)
			if err != nil {
				return nil, err
			}
			schema.Tables = append(schema.Tables, table)
			continue
		}

		ddl := sqliteCatalog.tableDDLByName[tableName]
		if clause := unsupportedKeyClause(ddl); clause != "" {
			blocked[tableName] = true
			schema.UnreadTables = append(schema.UnreadTables, r.unreadTable(tableName, clause))
			continue
		}
		table, err := r.readTable(tableName, columnsByTable[tableName], ddl)
		if err != nil {
			return nil, err
		}
		schema.Tables = append(schema.Tables, table)

		schema.Indexes = append(schema.Indexes, indexesByTable[tableName]...)
		schema.Constraints = append(schema.Constraints, uniqueConstraintsByTable[tableName]...)

		constraints := r.readTableConstraints(tableName, table.Columns, ddl, foreignKeysByTable[tableName])
		schema.Constraints = append(schema.Constraints, constraints...)
	}

	schema.Views, schema.UnmodeledObjects = sqliteCatalog.views(r.schema, r.outputSchema())
	triggers, err := sqliteCatalog.triggers(r.outputSchema())
	if err != nil {
		return nil, err
	}
	schema.Triggers = slices.DeleteFunc(triggers, func(trigger catalog.Trigger) bool {
		return blocked[trigger.Table] || revisiontable.IsNative(trigger.Table)
	})
	reconcileColumnUniqueness(&schema)

	// Recorded last, on the schema rather than on any table, because it is a
	// statement about what this read could not classify. Where the module is
	// missing, the tables above include that module's private storage described
	// as ordinary tables, and nothing on those rows can say so -- SQLite did not
	// mark them, which is the whole condition. See stokaro/ptah#1028.
	unregistered, err := r.readUnregisteredVirtualTables(sqliteCatalog.virtualTables)
	if err != nil {
		return nil, err
	}
	schema.UnregisteredVirtualTables = unregistered

	// The read looked at every ordinary table's options, so a table it found
	// none on was created with neither, and at what every table is, so a table
	// it found no module on is an ordinary table.
	known, err := sqlitetable.TableCoverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil)
	if err != nil {
		return nil, err
	}
	kinds, err := sqlitetable.VirtualCoverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil)
	if err != nil {
		return nil, err
	}
	if schema.FeatureCoverage, err = schema.FeatureCoverage.Combine(known); err != nil {
		return nil, err
	}
	if schema.FeatureCoverage, err = schema.FeatureCoverage.Combine(kinds); err != nil {
		return nil, err
	}

	return &schema, nil
}

func (r *Reader) unreadTable(name, clause string) catalog.UnreadTable {
	builder := objectidentity.NewBuilder(identifier.ForDialect(platform.SQLite))
	return catalog.UnreadTable{
		Identity: builder.TablePartsVerbatim(r.outputSchema(), name),
		Reason:   "SQLite table declares " + clause + ", which Ptah cannot preserve when rebuilding the table",
	}
}

// unsupportedKeyClause identifies syntax that cannot be reproduced from the
// column and constraint models. A SQLite rebuild would silently remove it.
func unsupportedKeyClause(ddl string) string {
	for _, part := range splitTopLevelComma(tableBody(ddl)) {
		if start, _ := findDDLKeywords(part, "ON", "CONFLICT"); start >= 0 {
			return "ON CONFLICT"
		}
		_, body := optionalConstraintName(part)
		if collatedConstraintKey(body) {
			return "a COLLATE clause on a PRIMARY KEY or UNIQUE key part"
		}
		if start, _ := findDDLKeywords(body, "PRIMARY", "KEY", "DESC"); start >= 0 {
			return "inline PRIMARY KEY DESC"
		}
	}
	return ""
}

func collatedConstraintKey(part string) bool {
	scanner := ddlScanner{text: part}
	if !scanner.keyword("UNIQUE") && (!scanner.keyword("PRIMARY") || !scanner.keyword("KEY")) {
		return false
	}
	return indexKeyword(balancedParenthesized(part[scanner.pos:]), "COLLATE") >= 0
}

type sqliteSchemaCatalog struct {
	tableNames     []string
	tableDDLByName map[string]string
	indexDDLByName map[string]string
	viewObjects    []sqliteSchemaObject
	triggerObjects []sqliteSchemaObject
	// virtualTables holds the module declaration of every name in tableNames
	// that a CREATE VIRTUAL TABLE statement created. Ordinary tables are
	// absent from it.
	virtualTables map[string]virtualTableSpec
	// shadowTableNames holds the tables a virtual table's module maintains.
	// They are never reported as schema objects; the field exists so the
	// per-table PRAGMA batches can skip them too.
	shadowTableNames []string
}

// nonOrdinaryTableNames lists the tables no per-table PRAGMA should be asked
// about: the virtual tables and the shadow tables their modules maintain.
func (c sqliteSchemaCatalog) nonOrdinaryTableNames() []string {
	names := make([]string, 0, len(c.virtualTables)+len(c.shadowTableNames))
	for name := range c.virtualTables {
		names = append(names, name)
	}
	names = append(names, c.shadowTableNames...)
	sort.Strings(names)
	return names
}

// excludeTablesFilter renders a WHERE fragment that removes the named tables
// from a query over sqlite_schema aliased as m, together with its arguments.
//
// The names are bound as parameters rather than interpolated: they come from
// the catalog of a database Ptah did not create, and a table name is allowed
// to contain a quote.
func excludeTablesFilter(names []string) (string, []any) {
	if len(names) == 0 {
		return "", nil
	}
	arguments := make([]any, 0, len(names))
	for _, name := range names {
		arguments = append(arguments, name)
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?, ", len(names)), ", ")
	return "\n\t\t  AND m.name NOT IN (" + placeholders + ")", arguments
}

type sqliteSchemaObject struct {
	name      string
	tableName string
	ddl       string
}

// views are the views of the schema, each with the query its CREATE VIEW ends in
// and the names of its column list written there. unnamed notes each view
// whose list the query cannot take, such as one over a star.
func (c sqliteSchemaCatalog) views(schema, readSchema string) (views []catalog.View, unnamed []catalog.UnmodeledObject) {
	views = make([]catalog.View, 0, len(c.viewObjects))
	for _, object := range c.viewObjects {
		body := storedViewQuery(object.ddl)
		if definition, err := parser.ReadViewDefinition(object.ddl, platform.SQLite); err != nil {
			unnamed = append(unnamed, viewcolumns.Unnamed(schema, object.name, err))
		} else {
			body = definition.Body
		}
		views = append(views, catalog.View{Name: object.name, Schema: readSchema, Body: body, CheckOption: "NONE"})
	}
	return views, unnamed
}

// storedViewQuery is what follows the AS of a stored CREATE VIEW, read as
// tokens: a name in quotes or a comment before it can hold the word.
func storedViewQuery(ddl string) string {
	scanner := lexer.NewLexerWithOptions(ddl, dialectlexer.Options(platform.SQLite))
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		if token.MatchIdentifierValue("AS") {
			return strings.TrimSpace(ddl[token.End:])
		}
	}
	return ""
}

func (c sqliteSchemaCatalog) triggers(schema string) ([]catalog.Trigger, error) {
	triggers := make([]catalog.Trigger, 0, len(c.triggerObjects))
	for _, object := range c.triggerObjects {
		trigger, err := parseTriggerDDL(object.name, object.tableName, schema, object.ddl)
		if err != nil {
			return nil, err
		}
		triggers = append(triggers, trigger)
	}
	return triggers, nil
}

func (r *Reader) readSchemaCatalog(ctx context.Context) (sqliteSchemaCatalog, error) {
	kinds, err := r.readTableKinds(ctx)
	if err != nil {
		return sqliteSchemaCatalog{}, err
	}

	query := fmt.Sprintf(`
		SELECT type, name, tbl_name, sql
		FROM %s
		WHERE type IN ('table', 'index', 'view', 'trigger')
		  AND (type != 'table' OR `+builtindialects.SQLiteUserName+`)
		  AND NOT (type IN ('table', 'view') AND name IN (`+revisiontable.NativeSQLNames+`))
		ORDER BY type, tbl_name, name
	`, r.schemaObject("sqlite_schema"))
	rows, err := r.db.QueryContext(ctx, query)
	if err != nil {
		return sqliteSchemaCatalog{}, fmt.Errorf("sqlite: read schema catalog: %w", err)
	}
	defer rows.Close()

	sqliteCatalog := sqliteSchemaCatalog{
		tableDDLByName: make(map[string]string),
		indexDDLByName: make(map[string]string),
		virtualTables:  make(map[string]virtualTableSpec),
	}
	for rows.Next() {
		var objectType, name, tableName string
		var ddl sql.NullString
		if err := rows.Scan(&objectType, &name, &tableName, &ddl); err != nil {
			return sqliteSchemaCatalog{}, fmt.Errorf("sqlite: scan schema catalog: %w", err)
		}
		switch objectType {
		case "table":
			spec, virtual := parseVirtualTableDDL(ddl.String)
			switch {
			case kinds[name] == tableKindShadow:
				// A module's own bookkeeping table. Reporting it would put a
				// CREATE TABLE in front of an operator for an object SQLite
				// creates itself, which then collides with the virtual table
				// that owns it. See stokaro/ptah#1028.
				sqliteCatalog.shadowTableNames = append(sqliteCatalog.shadowTableNames, name)
				continue
			case virtual:
				sqliteCatalog.virtualTables[name] = spec
			case kinds[name] == tableKindVirtual:
				// SQLite says this is a virtual table but its own recorded
				// statement does not parse as one. Ptah cannot say which
				// module owns it, and describing it as an ordinary table would
				// emit a statement that never created it.
				return sqliteSchemaCatalog{}, fmt.Errorf(
					"sqlite: %q is a virtual table whose CREATE VIRTUAL TABLE statement Ptah cannot read: %q",
					name, ddl.String,
				)
			}
			sqliteCatalog.tableNames = append(sqliteCatalog.tableNames, name)
			sqliteCatalog.tableDDLByName[name] = ddl.String
		case "index":
			if kinds[tableName] == tableKindShadow && ddl.Valid {
				return sqliteSchemaCatalog{}, fmt.Errorf(
					"sqlite: index %q targets virtual-table shadow table %q; "+
						"Ptah omits module-owned shadow tables and cannot replay the index without misrepresenting its owner",
					name,
					tableName,
				)
			}
			sqliteCatalog.indexDDLByName[name] = ddl.String
		case "view":
			sqliteCatalog.viewObjects = append(sqliteCatalog.viewObjects, sqliteSchemaObject{
				name:      name,
				tableName: tableName,
				ddl:       ddl.String,
			})
		case "trigger":
			sqliteCatalog.triggerObjects = append(sqliteCatalog.triggerObjects, sqliteSchemaObject{
				name:      name,
				tableName: tableName,
				ddl:       ddl.String,
			})
		}
	}
	if err := rows.Err(); err != nil {
		return sqliteSchemaCatalog{}, fmt.Errorf("sqlite: iterate schema catalog: %w", err)
	}
	sort.Strings(sqliteCatalog.tableNames)
	sort.Slice(sqliteCatalog.viewObjects, func(i, j int) bool {
		return sqliteCatalog.viewObjects[i].name < sqliteCatalog.viewObjects[j].name
	})
	sort.Slice(sqliteCatalog.triggerObjects, func(i, j int) bool {
		if sqliteCatalog.triggerObjects[i].tableName != sqliteCatalog.triggerObjects[j].tableName {
			return sqliteCatalog.triggerObjects[i].tableName < sqliteCatalog.triggerObjects[j].tableName
		}
		return sqliteCatalog.triggerObjects[i].name < sqliteCatalog.triggerObjects[j].name
	})
	return sqliteCatalog, nil
}

// readTable describes an ordinary table. Its STRICT and WITHOUT ROWID options
// are the SQLite owner's, observed on the table's facets; a table created with
// neither carries no facet.
func (r *Reader) readTable(name string, columns []catalog.Column, ddl string) (catalog.Table, error) {
	table := catalog.Table{
		Name:    name,
		Schema:  r.outputSchema(),
		Type:    "TABLE",
		Columns: columns,
	}
	strict, withoutRowID := sqliteTableOptions(ddl)
	if !strict && !withoutRowID {
		return table, nil
	}
	facets, err := table.Facets.With(&sqlitetable.ObservedTable{Options: sqlitetable.Options{Strict: strict, WithoutRowID: withoutRowID}})
	if err != nil {
		return catalog.Table{}, fmt.Errorf("sqlite: table %s options: %w", name, err)
	}
	table.Facets = facets
	return table, nil
}

// readVirtualTable describes a virtual table by the module declaration that
// created it.
//
// It carries no columns. A virtual table's columns are the module's answer to
// xConnect, not a column list an operator wrote, and CREATE VIRTUAL TABLE has
// nowhere to put them: the module arguments are what recreate the object. When
// the module is not registered in this build, SQLite cannot report the columns
// at all, so a description built from them would be empty for exactly the
// databases that need it most.
//
// The declaration is the SQLite owner's observed facet: it is what the table
// is, so the common comparison compares no columns of it.
func (r *Reader) readVirtualTable(name string, spec virtualTableSpec) (catalog.Table, error) {
	table := catalog.Table{Name: name, Schema: r.outputSchema(), Type: "TABLE"}
	facets, err := table.Facets.With(&sqlitetable.ObservedVirtual{Virtual: sqlitetable.Virtual{Module: spec.Module, Arguments: spec.Arguments}})
	if err != nil {
		return catalog.Table{}, fmt.Errorf("sqlite: virtual table %s: %w", name, err)
	}
	table.Facets = facets
	return table, nil
}

func sqliteTableOptions(ddl string) (strict, withoutRowID bool) {
	_, end := ddlBodyBounds(ddl)
	if end < 0 {
		return false, false
	}
	tail := ddl[end+1:]
	without, _ := findDDLKeywords(tail, "WITHOUT", "ROWID")
	return indexKeyword(tail, "STRICT") >= 0, without >= 0
}

func (r *Reader) outputSchema() string {
	if r.schema == "main" {
		return ""
	}
	return r.schema
}

func (r *Reader) schemaObject(name string) string {
	schema := r.schema
	if schema == "" {
		schema = "main"
	}
	return sqlident.Qualified("sqlite", schema, name)
}

func (r *Reader) readColumnsByTable(ctx context.Context, skipped []string) (map[string][]catalog.Column, error) {
	exclusion, exclusionArguments := excludeTablesFilter(skipped)
	query := fmt.Sprintf(`
		SELECT m.name, x.cid, x.name, x.type, x."notnull", x.dflt_value, x.pk, x.hidden, m.sql
		FROM %s AS m
		JOIN pragma_table_xinfo(m.name, ?) AS x
		WHERE m.type = 'table'
		  AND `+builtindialects.SQLiteUserTable+`
		  AND m.name NOT IN (`+revisiontable.NativeSQLNames+`)%s
		ORDER BY m.name, x.cid
	`, r.schemaObject("sqlite_schema"), exclusion)
	rows, err := r.db.QueryContext(ctx, query, append([]any{r.schema}, exclusionArguments...)...)
	if err != nil {
		return nil, fmt.Errorf("sqlite: read columns: %w", err)
	}
	defer rows.Close()

	type tableDDLMetadata struct {
		autoIncrementColumn  string
		generatedExpressions map[string]string
		collations           map[string]string
	}
	ddlMetadataByTable := make(map[string]tableDDLMetadata)
	columnsByTable := make(map[string][]catalog.Column)
	for rows.Next() {
		var (
			tableName  string
			cid        int
			name       string
			dataType   string
			notNull    int
			defaultVal sql.NullString
			pkOrdinal  int
			hidden     int
			ddl        sql.NullString
		)
		if err := rows.Scan(&tableName, &cid, &name, &dataType, &notNull, &defaultVal, &pkOrdinal, &hidden, &ddl); err != nil {
			return nil, fmt.Errorf("sqlite: scan column: %w", err)
		}
		if hidden == 1 {
			continue
		}
		ddlMetadata := ddlMetadataByTable[tableName]
		if ddlMetadata.generatedExpressions == nil {
			ddlMetadata = tableDDLMetadata{
				autoIncrementColumn:  autoincrementColumn(ddl.String),
				generatedExpressions: extractGeneratedExpressions(ddl.String),
				collations:           extractColumnCollations(ddl.String),
			}
			ddlMetadataByTable[tableName] = ddlMetadata
		}
		column := catalog.Column{
			Name:                name,
			DataType:            normalizeSQLiteType(dataType),
			TypeIsDeclaredText:  true,
			ColumnType:          dataType,
			IsNullable:          sqliteNullable(notNull),
			OrdinalPosition:     cid + 1,
			IsPrimaryKey:        pkOrdinal > 0,
			IsAutoIncrement:     strings.EqualFold(name, ddlMetadata.autoIncrementColumn),
			GeneratedKind:       sqliteGeneratedKind(hidden),
			GeneratedExpression: nil,
			Collate:             ddlMetadata.collations[name],
			EffectiveCollate:    ddlMetadata.collations[name],
		}
		// PRAGMA table_xinfo is the authority on WHETHER a column is generated;
		// the DDL only supplies the text. Asking the DDL both questions is what
		// a default holding the characters `as (` would answer wrongly, and the
		// pragma cannot be fooled that way.
		if column.GeneratedKind != "" {
			if expression := ddlMetadata.generatedExpressions[name]; expression != "" {
				column.GeneratedExpression = &expression
			}
		}
		if defaultVal.Valid {
			// SQLite keeps a default such as "new" as written and reads it as
			// the string 'new', so the column reports the string.
			value := defaultVal.String
			if literal, ok := defaultlit.SQLiteString(value); ok {
				value = literal
			}
			column.ColumnDefault = &value
		}
		columnsByTable[tableName] = append(columnsByTable[tableName], column)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: iterate columns: %w", err)
	}
	return columnsByTable, nil
}

// sqliteNullable reports the column's nullability as SQLite itself reports it,
// from `pragma table_info.notnull` alone.
//
// Primary-key membership is deliberately not consulted. SQLite does not imply
// NOT NULL from PRIMARY KEY on a rowid table: `id INTEGER PRIMARY KEY` is a
// rowid alias with `notnull` 0 that accepts an explicit NULL insert and assigns
// a rowid for it. Measured on the pinned Atlas community v1.3.0 binary,
// `schema inspect --format '{{ json . }}'` over such a column reports
// `"null": true`, and it is the only column in the fixture whose flag Ptah
// disagreed about. Reading the flag from the key instead of from the catalog
// inverted it. See stokaro/ptah#1235 finding 6.3.
func sqliteNullable(notNull int) string {
	if notNull != 0 {
		return "NO"
	}
	return "YES"
}

func sqliteGeneratedKind(hidden int) string {
	switch hidden {
	case 2:
		return "VIRTUAL"
	case 3:
		return "STORED"
	default:
		return ""
	}
}

func normalizeSQLiteType(dataType string) string {
	dataType = strings.TrimSpace(dataType)
	if dataType == "" {
		return "BLOB"
	}
	return strings.ToUpper(dataType)
}

func autoincrementColumn(ddl string) string {
	parts := splitTopLevelComma(tableBody(ddl))
	for _, part := range parts {
		if indexKeyword(part, "AUTOINCREMENT") < 0 {
			continue
		}
		name, ok := leadingIdentifier(part)
		if ok {
			return name
		}
	}
	return ""
}

func (r *Reader) readIndexesByTable(ctx context.Context,
	indexDDLByName,
	tableDDLByName map[string]string,
	skipped []string,
) (
	map[string][]catalog.Index,
	map[string][]catalog.Constraint,
	error,
) {
	entriesByTable, err := r.readIndexEntriesByTable(ctx, skipped)
	if err != nil {
		return nil, nil, err
	}

	columnsByIndex, err := r.readIndexColumnsByIndex(ctx, skipped)
	if err != nil {
		return nil, nil, err
	}

	indexesByTable := make(map[string][]catalog.Index, len(entriesByTable))
	constraintsByTable := make(map[string][]catalog.Constraint, len(entriesByTable))
	for tableName, entries := range entriesByTable {
		indexes, constraints := r.buildIndexesForTable(tableName, entries, indexDDLByName, tableDDLByName, columnsByIndex)
		indexesByTable[tableName] = indexes
		constraintsByTable[tableName] = constraints
	}
	return indexesByTable, constraintsByTable, nil
}

func (r *Reader) readIndexEntriesByTable(ctx context.Context, skipped []string) (map[string][]sqliteIndexEntry, error) {
	exclusion, exclusionArguments := excludeTablesFilter(skipped)
	query := fmt.Sprintf(`
		SELECT m.name, il.seq, il.name, il."unique", il.origin, il.partial
		FROM %s AS m
		JOIN pragma_index_list(m.name, ?) AS il
		WHERE m.type = 'table'
		  AND `+builtindialects.SQLiteUserTable+`
		  AND m.name NOT IN (`+revisiontable.NativeSQLNames+`)%s
		ORDER BY m.name, il.seq
	`, r.schemaObject("sqlite_schema"), exclusion)
	rows, err := r.db.QueryContext(ctx, query, append([]any{r.schema}, exclusionArguments...)...)
	if err != nil {
		return nil, fmt.Errorf("sqlite: read indexes: %w", err)
	}
	defer rows.Close()

	entriesByTable := make(map[string][]sqliteIndexEntry)
	for rows.Next() {
		var tableName string
		var entry sqliteIndexEntry
		if err := rows.Scan(&tableName, &entry.seq, &entry.name, &entry.unique, &entry.origin, &entry.partial); err != nil {
			return nil, fmt.Errorf("sqlite: scan index: %w", err)
		}
		entriesByTable[tableName] = append(entriesByTable[tableName], entry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: iterate indexes: %w", err)
	}
	return entriesByTable, nil
}

func (r *Reader) buildIndexesForTable(
	tableName string,
	entries []sqliteIndexEntry,
	indexDDLByName,
	tableDDLByName map[string]string,
	columnsByIndex map[string]sqliteIndexColumns,
) ([]catalog.Index, []catalog.Constraint) {
	ddl := tableDDLByName[tableName]
	var indexes []catalog.Index
	var constraints []catalog.Constraint
	uniqueDefs := extractUniqueDefinitions(ddl)
	uniqueDefsByColumns := uniqueDefinitionsByColumns(uniqueDefs)
	uniqueOrdinal := 0
	for _, entry := range entries {
		definition := indexDDLByName[entry.name]
		indexColumns := columnsByIndex[entry.name]
		columns := indexColumns.names
		if indexColumns.needsDDLParsing || len(columns) == 0 || slices.ContainsFunc(extractIndexColumns(definition), keyCollates) {
			columns = extractIndexColumns(definition)
		}
		if entry.origin == "u" && len(columns) == 0 && uniqueOrdinal < len(uniqueDefs) {
			columns = uniqueDefs[uniqueOrdinal].columns
		}
		index := catalog.Index{
			Name:       entry.name,
			TableName:  tableName,
			Schema:     r.outputSchema(),
			Columns:    columns,
			Parts:      sqliteIndexParts(indexColumns.keys, columns),
			IsUnique:   entry.unique != 0,
			IsPrimary:  entry.origin == "pk",
			Definition: definition,
		}
		if entry.partial != 0 {
			index.Condition = extractIndexCondition(definition)
		}
		indexes = append(indexes, index)
		if entry.origin == "u" {
			uniqueOrdinal++
			constraintName := entry.name
			uniqueDef, declared := uniqueDefsByColumns[uniqueColumnsKey(columns)]
			if uniqueDef.name != "" {
				constraintName = uniqueDef.name
			}
			// An unnamed UNIQUE is reported under its backing index name.
			// Preserve that identity for selection and let comparison pair it
			// with an unnamed declaration by its columns.
			constraints = append(constraints, catalog.Constraint{
				Name:          constraintName,
				TableName:     tableName,
				Schema:        r.outputSchema(),
				Type:          "UNIQUE",
				ColumnName:    first(columns),
				ColumnNames:   columns,
				GeneratedName: declared && uniqueDef.name == "",
			})
		}
	}
	return indexes, constraints
}

func uniqueDefinitionsByColumns(definitions []uniqueDefinition) map[string]uniqueDefinition {
	out := make(map[string]uniqueDefinition, len(definitions))
	for _, definition := range definitions {
		out[uniqueColumnsKey(definition.columns)] = definition
	}
	return out
}

// uniqueColumnsKey keys a UNIQUE by its columns, folded as SQLite compares
// them: the DDL may write them in another case than the catalog reports.
func uniqueColumnsKey(columns []string) string {
	return identifier.ComparisonASCIIInsensitive.IdentityKey(strings.Join(columns, ","))
}

type sqliteIndexColumns struct {
	names           []string
	needsDDLParsing bool
	// keys is every key of the index in key order, including the ones that are
	// expressions rather than columns. names holds the columns alone, which is
	// what the legacy columns-only representation wants; keys is what says
	// which position was which.
	keys []sqliteIndexKey
}

// sqliteIndexKey is one key of an index, and whether the catalog named a column
// for it.
//
// PRAGMA index_xinfo answers with a NULL name and a negative cid for a key that
// is an expression, which is the only place the distinction is recorded: the
// index's DDL carries the text of every key and says nothing about which kind
// each one is.
type sqliteIndexKey struct {
	name       string
	expression bool
	// desc is the key's own direction, which lives nowhere else: sqlite_schema
	// carries the CREATE INDEX text and index_list says nothing about ordering,
	// so a key read without this column is indistinguishable from an ascending
	// one (stokaro/ptah#2197).
	desc bool
}

func (r *Reader) readIndexColumnsByIndex(ctx context.Context, skipped []string) (map[string]sqliteIndexColumns, error) {
	exclusion, exclusionArguments := excludeTablesFilter(skipped)
	query := fmt.Sprintf(`
		SELECT il.name, ix.seqno, ix.cid, ix.name, ix.desc, ix.key
		FROM %s AS m
		JOIN pragma_index_list(m.name, ?) AS il
		JOIN pragma_index_xinfo(il.name, ?) AS ix
		WHERE m.type = 'table'
		  AND `+builtindialects.SQLiteUserTable+`
		  AND m.name NOT IN (`+revisiontable.NativeSQLNames+`)%s
		ORDER BY il.name, ix.seqno
	`, r.schemaObject("sqlite_schema"), exclusion)
	rows, err := r.db.QueryContext(ctx, query, append([]any{r.schema, r.schema}, exclusionArguments...)...)
	if err != nil {
		return nil, fmt.Errorf("sqlite: read index columns: %w", err)
	}
	defer rows.Close()

	type indexColumn struct {
		seqno      int
		name       string
		expression bool
		desc       bool
	}
	columns := make(map[string][]indexColumn)
	needsDDLParsing := make(map[string]bool)
	for rows.Next() {
		var (
			indexName  string
			seqno      int
			cid        int
			name       sql.NullString
			descending int
			keyColumn  int
		)
		if err := rows.Scan(&indexName, &seqno, &cid, &name, &descending, &keyColumn); err != nil {
			return nil, fmt.Errorf("sqlite: scan index column: %w", err)
		}
		if keyColumn == 0 {
			continue
		}
		if cid < 0 || !name.Valid || name.String == "" {
			needsDDLParsing[indexName] = true
			columns[indexName] = append(columns[indexName],
				indexColumn{seqno: seqno, expression: true, desc: descending != 0})
			continue
		}
		columns[indexName] = append(columns[indexName],
			indexColumn{seqno: seqno, name: name.String, desc: descending != 0})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: iterate index columns: %w", err)
	}

	out := make(map[string]sqliteIndexColumns, len(columns)+len(needsDDLParsing))
	for indexName, indexColumns := range columns {
		sort.Slice(indexColumns, func(i, j int) bool { return indexColumns[i].seqno < indexColumns[j].seqno })
		names := make([]string, 0, len(indexColumns))
		keys := make([]sqliteIndexKey, len(indexColumns))
		for i, column := range indexColumns {
			keys[i] = sqliteIndexKey{name: column.name, expression: column.expression, desc: column.desc}
			if !column.expression {
				names = append(names, column.name)
			}
		}
		out[indexName] = sqliteIndexColumns{
			names:           names,
			needsDDLParsing: needsDDLParsing[indexName],
			keys:            keys,
		}
	}
	for indexName := range needsDDLParsing {
		if _, ok := out[indexName]; !ok {
			out[indexName] = sqliteIndexColumns{needsDDLParsing: true}
		}
	}
	return out, nil
}

// sqliteIndexParts pairs the key texts the DDL carries with the kinds the
// catalog reported, so an expression key is recorded as an expression rather
// than as a column nothing will find.
//
// It answers nil unless every key lines up, which leaves Index.Parts empty
// and keeps the columns-only representation rather than guessing -- the same
// rule the PostgreSQL reader follows when its attnum list does not match.
//
// Without it an expression key reached the HCL renderer as a column name, and
// the document said `columns = [column["(lower(email))"]]`: a reference to a
// column that does not exist. The pinned Atlas community binary refuses that
// document outright, and Ptah replaying its own copy of it built an index over
// the STRING `"(lower(email))"` -- silently, because SQLite reads a
// double-quoted name that matches no column as a string literal. An index over
// a constant is the same value for every row (stokaro/ptah#2088).
func sqliteIndexParts(keys []sqliteIndexKey, keyTexts []string) []catalog.IndexPart {
	if len(keys) == 0 || len(keys) != len(keyTexts) {
		return nil
	}
	parts := make([]catalog.IndexPart, len(keys))
	for position, key := range keys {
		if keyCollates(keyTexts[position]) {
			// splitIndexColumnList has spelled the key without its direction,
			// so the direction is the catalog's.
			parts[position] = catalog.IndexPart{Expr: keyTexts[position], Desc: key.desc}
			continue
		}
		if key.expression {
			parts[position] = expressionIndexPart(keyTexts[position])
			continue
		}
		parts[position] = catalog.IndexPart{Name: keyTexts[position], Desc: key.desc}
	}
	return parts
}

// expressionIndexPart reads the text of an expression key. The text comes from
// the DDL rather than from the catalog, and the DDL spells the direction inside
// it: the text for `lower(c) DESC` IS "lower(c) DESC", and with Desc set as
// well the key renders as `lower(c) DESC DESC`, which SQLite refuses. Read the
// expression and direction with the same grammar as a SQL file.
func expressionIndexPart(text string) catalog.IndexPart {
	if keys, _, ok := indexkey.Read(text, platform.SQLite); ok && len(keys) == 1 && keys[0].Expr != "" {
		return catalog.IndexPart{Expr: keys[0].Expr, Desc: keys[0].Desc}
	}
	return catalog.IndexPart{Expr: text}
}

func extractIndexCondition(definition string) string {
	whereIdx := indexKeyword(definition, "WHERE")
	if whereIdx == -1 {
		return ""
	}
	return strings.TrimSpace(definition[whereIdx+len("WHERE"):])
}

type sqliteIndexEntry struct {
	seq     int
	name    string
	unique  int
	origin  string
	partial int
}

func (r *Reader) readTableConstraints(
	tableName string,
	columns []catalog.Column,
	ddl string,
	foreignKeys []catalog.Constraint,
) []catalog.Constraint {
	var constraints []catalog.Constraint
	if primary := primaryKeyConstraint(tableName, r.outputSchema(), columns, ddl); primary != nil {
		constraints = append(constraints, *primary)
	}
	checks := extractCheckConstraints(tableName, r.outputSchema(), ddl)
	constraints = append(constraints, checks...)
	constraints = append(constraints, foreignKeys...)
	uniqueGeneratedConstraintNames(constraints)
	return constraints
}

// uniqueGeneratedConstraintNames gives separate identities to unnamed SQLite
// constraints while leaving names that appear in the DDL alone.
func uniqueGeneratedConstraintNames(constraints []catalog.Constraint) {
	used := make(map[string]bool, len(constraints))
	fold := identifier.ComparisonASCIIInsensitive.IdentityKey
	for _, constraint := range constraints {
		if !constraint.GeneratedName {
			used[fold(constraint.Name)] = true
		}
	}
	for i := range constraints {
		constraint := &constraints[i]
		if constraint.GeneratedName {
			base := constraint.Name
			for n := 2; used[fold(constraint.Name)]; n++ {
				constraint.Name = base + "_" + strconv.Itoa(n)
			}
			used[fold(constraint.Name)] = true
		}
	}
}

func primaryKeyConstraint(tableName, schema string, columns []catalog.Column, ddl string) *catalog.Constraint {
	if name, names := extractPrimaryKeyDefinition(ddl); len(names) > 0 {
		if name == "" {
			name = tableName + "_pkey"
		}
		return &catalog.Constraint{
			Name:        name,
			TableName:   tableName,
			Schema:      schema,
			Type:        "PRIMARY KEY",
			ColumnName:  first(names),
			ColumnNames: names,
		}
	}

	type pkColumn struct {
		name string
		pos  int
	}
	var pk []pkColumn
	for _, column := range columns {
		if column.IsPrimaryKey {
			pk = append(pk, pkColumn{name: column.Name, pos: column.OrdinalPosition})
		}
	}
	if len(pk) == 0 {
		return nil
	}
	sort.Slice(pk, func(i, j int) bool { return pk[i].pos < pk[j].pos })
	names := make([]string, len(pk))
	for i, column := range pk {
		names[i] = column.name
	}
	return &catalog.Constraint{
		Name:        tableName + "_pkey",
		TableName:   tableName,
		Schema:      schema,
		Type:        "PRIMARY KEY",
		ColumnName:  first(names),
		ColumnNames: names,
	}
}

func (r *Reader) readForeignKeysByTable(ctx context.Context,
	tableDDLByName map[string]string,
	columnsByTable map[string][]catalog.Column,
	skipped []string,
) (map[string][]catalog.Constraint, error) {
	exclusion, exclusionArguments := excludeTablesFilter(skipped)
	query := fmt.Sprintf(`
		SELECT m.name, fk.id, fk.seq, fk."table", fk."from", fk."to", fk.on_update, fk.on_delete, fk.match
		FROM %s AS m
		JOIN pragma_foreign_key_list(m.name, ?) AS fk
		WHERE m.type = 'table'
		  AND `+builtindialects.SQLiteUserTable+`
		  AND m.name NOT IN (`+revisiontable.NativeSQLNames+`)%s
		ORDER BY m.name, fk.id, fk.seq
	`, r.schemaObject("sqlite_schema"), exclusion)
	rows, err := r.db.QueryContext(ctx, query, append([]any{r.schema}, exclusionArguments...)...)
	if err != nil {
		return nil, fmt.Errorf("sqlite: read foreign keys: %w", err)
	}
	defer rows.Close()

	// The pragma returns the spelling in REFERENCES. Resolve it to the
	// stored names before linking the constraint to its parent.
	names := storedNames(columnsByTable)
	groupsByTable := make(map[string]map[int]*catalog.Constraint)
	for rows.Next() {
		var (
			tableName string
			id        int
			seq       int
			refTable  string
			from      string
			to        sql.NullString
			onUpdate  string
			onDelete  string
			match     string
		)
		if err := rows.Scan(&tableName, &id, &seq, &refTable, &from, &to, &onUpdate, &onDelete, &match); err != nil {
			return nil, fmt.Errorf("sqlite: scan foreign key: %w", err)
		}
		refTable = names.table(refTable)
		from = names.column(tableName, from)
		to.String = names.column(refTable, to.String)
		groups := groupsByTable[tableName]
		if groups == nil {
			groups = make(map[int]*catalog.Constraint)
			groupsByTable[tableName] = groups
		}
		constraint := groups[id]
		if constraint == nil {
			refTableCopy := refTable
			deleteRule := normalizeSQLiteAction(onDelete)
			updateRule := normalizeSQLiteAction(onUpdate)
			constraint = &catalog.Constraint{
				TableName:    tableName,
				Schema:       r.outputSchema(),
				Type:         "FOREIGN KEY",
				ForeignTable: &refTableCopy,
				DeleteRule:   &deleteRule,
				UpdateRule:   &updateRule,
			}
			groups[id] = constraint
		}
		constraint.ColumnNames = append(constraint.ColumnNames, from)
		if to.Valid && to.String != "" {
			constraint.ForeignColumns = append(constraint.ForeignColumns, to.String)
		}
		constraint.ColumnName = first(constraint.ColumnNames)
		if len(constraint.ForeignColumns) > 0 {
			foreignColumn := constraint.ForeignColumns[0]
			constraint.ForeignColumn = &foreignColumn
		}
		_ = seq
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: iterate foreign keys: %w", err)
	}

	out := make(map[string][]catalog.Constraint, len(groupsByTable))
	for tableName, groups := range groupsByTable {
		details := extractForeignKeyDetails(tableDDLByName[tableName])
		ids := make([]int, 0, len(groups))
		for id := range groups {
			ids = append(ids, id)
		}
		sort.Ints(ids)
		constraints := make([]catalog.Constraint, 0, len(ids))
		for _, id := range ids {
			constraint := groups[id]
			if !applyForeignKeyDetail(constraint, details) {
				return nil, fmt.Errorf("sqlite: cannot match foreign key on %q (%s) to its CREATE TABLE clause", tableName, strings.Join(constraint.ColumnNames, ", "))
			}
			if constraint.Name == "" {
				constraint.Name = schemaprep.GenerateForeignKeyName(tableName, strings.Join(constraint.ColumnNames, "_"))
				constraint.GeneratedName = true
			}
			constraints = append(constraints, *constraint)
		}
		out[tableName] = constraints
	}
	return out, nil
}

// applyForeignKeyDetail copies onto one read foreign key what only its own DDL
// says: the name the author gave it, and the deferral SQLite's catalog does not
// report at all (stokaro/ptah#2202).
func applyForeignKeyDetail(
	constraint *catalog.Constraint,
	details map[foreignKeySignature]foreignKeyDetail,
) bool {
	if constraint.ForeignTable == nil {
		return false
	}
	detail, found := details[foreignKeySignature{
		columns:        strings.Join(constraint.ColumnNames, ","),
		foreignTable:   *constraint.ForeignTable,
		foreignColumns: strings.Join(constraint.ForeignColumns, ","),
	}.folded()]
	if !found {
		return false
	}
	if detail.name != "" {
		constraint.Name = detail.name
	}
	constraint.Deferrable = detail.deferrable
	constraint.Initially = detail.initially
	return true
}

func normalizeSQLiteAction(action string) string {
	action = strings.ToUpper(strings.TrimSpace(action))
	if action == "" {
		return "NO ACTION"
	}
	return action
}

func first(values []string) string {
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

// reconcileColumnUniqueness marks a column UNIQUE when the table declares a
// single-column UNIQUE **constraint** over it.
//
// The distinction is the whole point. SQLite's `pragma index_list` reports an
// `origin` for every index: `u` for the implicit index behind a declared UNIQUE
// constraint, and `c` for one an author created with `CREATE UNIQUE INDEX`.
// Only the first is part of the column's declaration; the reader turns those
// into [catalog.Constraint] rows of type UNIQUE, which is the signal used here.
//
// Keying off `schema.Indexes` instead folded a standalone `CREATE UNIQUE INDEX`
// into the column while leaving the index itself in the schema, so rendering the
// result emitted both the inline UNIQUE and the index. Measured against the
// pinned Atlas community v1.3.0 binary, replaying
// `schema inspect --format '{{ sql . }}'` over a table whose only uniqueness on
// a column came from a named index produced four indexes where the source had
// three: the extra one was a phantom `sqlite_autoindex` the source never had.
// See stokaro/ptah#1235 finding 5.2.
func reconcileColumnUniqueness(schema *catalog.Database) {
	uniqueColumns := make(map[tableColumnKey]struct{})
	for _, constraint := range schema.Constraints {
		if constraint.Type != "UNIQUE" {
			continue
		}
		columns := constraint.ColumnNamesOrDefault()
		if len(columns) != 1 {
			continue
		}
		uniqueColumns[tableColumnKey{table: constraint.QualifiedTableName(), column: columns[0]}] = struct{}{}
	}
	for tableIdx := range schema.Tables {
		table := &schema.Tables[tableIdx]
		for columnIdx := range table.Columns {
			column := &table.Columns[columnIdx]
			_, unique := uniqueColumns[tableColumnKey{table: table.QualifiedName(), column: column.Name}]
			column.IsUnique = unique
		}
	}
}

// tableBody is the text between the parentheses of a CREATE TABLE. A quoted
// name, a string and a comment are skipped whole, so a parenthesis inside
// one neither opens nor closes the body.
func tableBody(ddl string) string {
	start, end := ddlBodyBounds(ddl)
	if end < 0 {
		return ""
	}
	return ddl[start+1 : end]
}

func ddlBodyBounds(ddl string) (start, end int) {
	for i := 0; i < len(ddl); i++ {
		if ddl[i] == '(' {
			scanner := ddlScanner{text: ddl, pos: i}
			if _, ok := scanner.parenthesizedGroup(); ok {
				return i, scanner.pos
			}
			break
		}
		if next := skipQuotedOrComment(ddl, i); next != i {
			i = next - 1
		}
	}
	return -1, -1
}

// splitTopLevelComma splits value at each comma outside parentheses, quoted
// names, strings and comments, so `"code,part" TEXT` stays one part.
func splitTopLevelComma(value string) []string {
	var parts []string
	start := 0
	depth := 0
	for i := 0; i < len(value); i++ {
		if next := skipQuotedOrComment(value, i); next != i {
			i = next - 1
			continue
		}
		switch value[i] {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				parts = append(parts, strings.TrimSpace(value[start:i]))
				start = i + 1
			}
		}
	}
	if tail := strings.TrimSpace(value[start:]); tail != "" {
		parts = append(parts, tail)
	}
	return parts
}

// skipQuotedOrComment returns the offset just past the quoted run or the
// comment that starts at offset i of value, and i where none starts there.
// The quotes are SQLite's: a string in single quotes, a name in double
// quotes, backquotes or square brackets, each but the last escaping its
// closing character by doubling it. A run left open ends at the end of
// value.
func skipQuotedOrComment(value string, i int) int {
	switch value[i] {
	case '\'', '"', '`':
		quote := value[i]
		for j := i + 1; j < len(value); j++ {
			if value[j] != quote {
				continue
			}
			if j+1 < len(value) && value[j+1] == quote {
				j++
				continue
			}
			return j + 1
		}
		return len(value)
	case '[':
		// Outside a string, a quoted name and a comment, SQLite's tokenizer
		// reads `[` only as the start of a bracketed name, which runs to the
		// first `]` with no escape: the language has no subscript or other
		// operator spelled with a bracket, so no expression in a column or
		// table definition holds one.
		if end := strings.IndexByte(value[i+1:], ']'); end >= 0 {
			return i + end + 2
		}
		return len(value)
	case '-':
		if strings.HasPrefix(value[i:], "--") {
			if end := strings.IndexByte(value[i:], '\n'); end >= 0 {
				return i + end + 1
			}
			return len(value)
		}
	case '/':
		if strings.HasPrefix(value[i:], "/*") {
			if end := strings.Index(value[i+2:], "*/"); end >= 0 {
				return i + end + 4
			}
			return len(value)
		}
	}
	return i
}

// trimLeadingComments drops the white space and the comments value starts
// with, which a part of a table body keeps when the author commented the
// line it begins on.
func trimLeadingComments(value string) string {
	for {
		value = strings.TrimLeft(value, " \t\r\n")
		if !strings.HasPrefix(value, "--") && !strings.HasPrefix(value, "/*") {
			return value
		}
		value = value[skipQuotedOrComment(value, 0):]
	}
}

func extractCheckConstraints(tableName, schema, ddl string) []catalog.Constraint {
	var constraints []catalog.Constraint
	for _, part := range splitTopLevelComma(tableBody(ddl)) {
		for part != "" {
			start, end := findDDLKeywords(part, "CHECK")
			if start < 0 {
				break
			}
			name := constraintNameBefore(part[:start])
			scanner := ddlScanner{text: part, pos: end}
			if !scanner.punctuation('(') {
				part = part[end:]
				continue
			}
			scanner.pos--
			group, ok := scanner.parenthesizedGroup()
			if !ok {
				break
			}
			expr := strings.TrimSpace(group)
			generated := name == ""
			if generated {
				name = inferCheckName(tableName, expr, len(constraints)+1)
			}
			constraints = append(constraints, catalog.Constraint{
				Name:          name,
				GeneratedName: generated,
				TableName:     tableName,
				Schema:        schema,
				Type:          "CHECK",
				CheckClause:   &expr,
			})
			part = part[scanner.pos+1:]
		}
	}
	return constraints
}

// constraintNameBefore looks for CONSTRAINT followed by a name and nothing
// else. It only associates a name with the clause it immediately qualifies.
func constraintNameBefore(prefix string) string {
	for prefix != "" {
		_, end := findDDLKeywords(prefix, "CONSTRAINT")
		if end < 0 {
			return ""
		}
		scanner := ddlScanner{text: prefix, pos: end}
		name, ok := scanner.identifier()
		scanner.skipTrivia()
		if ok && scanner.pos == len(prefix) {
			return name
		}
		prefix = prefix[end:]
	}
	return ""
}

type uniqueDefinition struct {
	name    string
	columns []string
}

func extractUniqueDefinitions(ddl string) []uniqueDefinition {
	var definitions []uniqueDefinition
	for _, part := range splitTopLevelComma(tableBody(ddl)) {
		name, rest := optionalConstraintName(part)
		if columns := tableUniqueColumns(rest); len(columns) > 0 {
			definitions = append(definitions, uniqueDefinition{name: name, columns: columns})
			continue
		}
		if column, idx, ok := columnUnique(part); ok {
			name := constraintNameBefore(part[:idx])
			definitions = append(definitions, uniqueDefinition{name: name, columns: []string{column}})
		}
	}
	return definitions
}

func extractGeneratedExpressions(ddl string) map[string]string {
	out := make(map[string]string)
	for _, part := range splitTopLevelComma(tableBody(ddl)) {
		column, ok := leadingIdentifier(part)
		if !ok {
			continue
		}
		// The GENERATED ALWAYS prefix is OPTIONAL in SQLite's grammar:
		// `scaled REAL AS (raw * 100) VIRTUAL` declares the same column as the
		// spelling that carries it, and it is what the pinned Atlas community
		// binary writes. Gating on the keyword left the short form marked
		// generated -- PRAGMA table_xinfo's hidden value says so, and the reader
		// reads it -- with no expression, and a column that is generated with no
		// expression is rendered as a plain one. Replaying such a schema built a
		// column that holds NULL where the original computed a value
		// (stokaro/ptah#2090).
		//
		// No gate replaces it: generatedExpression requires AS followed by a
		// parenthesized expression, which a plain column does not have.
		expression := generatedExpression(part)
		if expression != "" {
			out[column] = expression
		}
	}
	return out
}

// extractColumnCollations maps each column of a CREATE TABLE to the collation
// it declares. No pragma reports a column's collation: pragma_index_xinfo
// does for an index key, and only the table's text says it for a column.
// BINARY is what a column that declares nothing takes, so a column declaring
// it is one that inherits and is left out, as a restated default is on every
// other engine.
func extractColumnCollations(ddl string) map[string]string {
	out := make(map[string]string)
	for _, part := range splitTopLevelComma(tableBody(ddl)) {
		column, ok := leadingIdentifier(part)
		if !ok {
			continue
		}
		collation, declared := collatedkey.ColumnCollation(platform.SQLite, part)
		if declared && !strings.EqualFold(collation, "BINARY") {
			out[column] = collation
		}
	}
	return out
}

func generatedExpression(value string) string {
	idx := indexKeyword(value, "AS")
	if idx < 0 {
		return ""
	}
	after := trimLeadingComments(value[idx+len("AS"):])
	if !strings.HasPrefix(after, "(") {
		return ""
	}
	return balancedParenthesized(after)
}

func extractPrimaryKeyDefinition(ddl string) (string, []string) {
	for _, part := range splitTopLevelComma(tableBody(ddl)) {
		name, rest := optionalConstraintName(part)
		if columns := tablePrimaryKeyColumns(rest); len(columns) > 0 {
			return name, columns
		}
	}
	return "", nil
}

func tablePrimaryKeyColumns(value string) []string {
	scanner := ddlScanner{text: value}
	if !scanner.keyword("PRIMARY") || !scanner.keyword("KEY") {
		return nil
	}
	return splitIdentifierList(balancedParenthesized(value[scanner.pos:]))
}

func tableUniqueColumns(value string) []string {
	scanner := ddlScanner{text: value}
	if !scanner.keyword("UNIQUE") {
		return nil
	}
	return splitIdentifierList(balancedParenthesized(value[scanner.pos:]))
}

func columnUnique(value string) (name string, offset int, ok bool) {
	name, ok = leadingIdentifier(value)
	if !ok {
		return "", 0, false
	}
	offset = indexKeyword(value, "UNIQUE")
	return name, offset, offset > 0
}

func extractIndexColumns(definition string) []string {
	idx := indexKeyword(definition, "ON")
	if idx < 0 {
		return nil
	}
	scanner := ddlScanner{text: definition, pos: idx + len("ON")}
	if _, ok := scanner.identifier(); !ok {
		return nil
	}
	if scanner.punctuation('.') {
		if _, ok := scanner.identifier(); !ok {
			return nil
		}
	}
	return splitIndexColumnList(balancedParenthesized(definition[scanner.pos:]))
}

func splitIndexColumnList(value string) []string {
	parts := splitTopLevelComma(value)
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if key, ok := collatedkey.Read(platform.SQLite, part); ok {
			out = append(out, key.Text)
			continue
		}
		if name, ok := simpleIndexColumnName(part); ok {
			out = append(out, name)
			continue
		}
		out = append(out, part)
	}
	return out
}

func simpleIndexColumnName(value string) (string, bool) {
	name, ok := leadingIdentifier(value)
	if !ok {
		return "", false
	}
	rest := strings.TrimSpace(value[len(consumedIdentifierPrefix(value)):])
	if rest == "" {
		return name, true
	}
	fields := strings.Fields(strings.ToUpper(rest))
	if len(fields) == 0 {
		return name, true
	}
	switch fields[0] {
	case "ASC", "DESC":
		return name, true
	default:
		return "", false
	}
}

// keyCollates reports that an index key is a column with a COLLATE of its
// own, `code COLLATE NOCASE`. The key is kept as its text, in the spelling
// collatedkey gives it, which is the spelling the SQL frontend gives the same
// key in a document, so a database and a document with that index compare
// equal however either quotes, spaces or comments it. PRAGMA index_xinfo names
// the column and reports the collation in coll, but it cannot tell `code
// COLLATE BINARY` from `code`, and the frontend keeps the first as text too. A
// key that takes its column's collation carries no COLLATE and stays a column.
// Read as the column alone, the key compares equal to the column without the
// collation: a diff sees no change to it, and the referenced-key rule takes the
// index as a foreign key's parent key, which SQLite refuses with "foreign key
// mismatch" where the collation is not the column's.
func keyCollates(key string) bool {
	_, ok := collatedkey.Read(platform.SQLite, key)
	return ok
}

func inferCheckName(tableName, expr string, fallback int) string {
	column := leadingCheckColumn(expr)
	if column != "" {
		return tableName + "_" + column + "_check"
	}
	return tableName + "_check_" + strconv.Itoa(fallback)
}

func leadingCheckColumn(expr string) string {
	expr = strings.TrimSpace(expr)
	name, ok := leadingIdentifier(expr)
	if ok {
		return name
	}
	return ""
}

type foreignKeySignature struct {
	columns        string
	foreignTable   string
	foreignColumns string
}

// folded is the signature with its names folded as SQLite compares them, so
// that `FOREIGN KEY (X)` in the DDL finds the key the catalog reports over x.
func (s foreignKeySignature) folded() foreignKeySignature {
	fold := identifier.ComparisonASCIIInsensitive.IdentityKey
	return foreignKeySignature{
		columns:        fold(s.columns),
		foreignTable:   fold(s.foreignTable),
		foreignColumns: fold(s.foreignColumns),
	}
}

// foreignKeyDetail is what one foreign key's own DDL says that the catalog does
// not. The name has always been here; the deferral is here for the same reason
// (stokaro/ptah#2202).
type foreignKeyDetail struct {
	name       string
	deferrable bool
	initially  string
}

// extractForeignKeyDetails reads each foreign key's name and deferral out of the
// table's DDL, keyed by the signature PRAGMA foreign_key_list reports.
//
// An UNNAMED key gets an entry too. It carries no name, and it can still carry a
// deferral -- recording only the named ones is how `REFERENCES parent(id)
// DEFERRABLE INITIALLY DEFERRED` came back immediate.
func extractForeignKeyDetails(ddl string) map[foreignKeySignature]foreignKeyDetail {
	out := make(map[foreignKeySignature]foreignKeyDetail)
	for _, part := range splitTopLevelComma(tableBody(ddl)) {
		deferrable, initially := foreignKeyDeferral(part)
		if name, signature, ok := inlineForeignKey(part); ok {
			out[signature.folded()] = foreignKeyDetail{name: name, deferrable: deferrable, initially: initially}
			continue
		}
		name, rest := optionalConstraintName(part)
		if indexKeyword(rest, "FOREIGN") < 0 {
			continue
		}
		columns := foreignKeyColumns(rest)
		table := foreignKeyTable(rest)
		foreignColumns := foreignKeyReferencedColumns(rest)
		if len(columns) == 0 || table == "" {
			continue
		}
		out[foreignKeySignature{
			columns:        strings.Join(columns, ","),
			foreignTable:   table,
			foreignColumns: strings.Join(foreignColumns, ","),
		}.folded()] = foreignKeyDetail{name: name, deferrable: deferrable, initially: initially}
	}
	return out
}

// foreignKeyDeferral reads the deferral off one constraint's text.
//
// SQLite has no catalog for it. PRAGMA foreign_key_list reports the columns, the
// referenced table, the actions and the match clause, and says nothing about
// DEFERRABLE, so the CREATE TABLE text is the only place the property exists --
// which is why the reader had nothing to read and reported every key as
// immediate.
//
// `NOT DEFERRABLE INITIALLY DEFERRED` is accepted by SQLite and behaves
// immediately. It is reported as not deferrable with no timing rather than as a
// deferral that would never happen: replaying the reported form behaves the way
// the source does, which is what a description is for.
func foreignKeyDeferral(value string) (deferrable bool, initially string) {
	if not, _ := findDDLKeywords(value, "NOT", "DEFERRABLE"); not >= 0 {
		return false, ""
	}
	if indexKeyword(value, "DEFERRABLE") < 0 {
		return false, ""
	}
	if timing, _ := findDDLKeywords(value, "INITIALLY", "DEFERRED"); timing >= 0 {
		return true, "DEFERRED"
	}
	if timing, _ := findDDLKeywords(value, "INITIALLY", "IMMEDIATE"); timing >= 0 {
		return true, "IMMEDIATE"
	}
	return true, ""
}

// inlineForeignKey reports a column-level REFERENCES clause: its signature, and
// its constraint name when it has one.
//
// The name is optional and the signature is not. An unnamed inline key is still
// a key whose DDL may say something the catalog does not, so this answers ok for
// it and leaves the name empty (stokaro/ptah#2202).
func inlineForeignKey(value string) (name string, signature foreignKeySignature, ok bool) {
	column, ok := leadingIdentifier(value)
	if !ok || indexKeyword(value, "FOREIGN") >= 0 {
		return "", foreignKeySignature{}, false
	}
	if indexKeyword(value, "REFERENCES") < 0 {
		return "", foreignKeySignature{}, false
	}
	foreignTable := foreignKeyTable(value)
	if foreignTable == "" {
		return "", foreignKeySignature{}, false
	}
	signature = foreignKeySignature{
		columns:        column,
		foreignTable:   foreignTable,
		foreignColumns: strings.Join(foreignKeyReferencedColumns(value), ","),
	}

	referencesIdx := indexKeyword(value, "REFERENCES")
	return constraintNameBefore(value[:referencesIdx]), signature, true
}

func foreignKeyColumns(value string) []string {
	_, end := findDDLKeywords(value, "FOREIGN", "KEY")
	if end < 0 {
		return nil
	}
	return splitIdentifierList(balancedParenthesized(value[end:]))
}

func foreignKeyTable(value string) string {
	idx := indexKeyword(value, "REFERENCES")
	if idx < 0 {
		return ""
	}
	after := trimLeadingComments(value[idx+len("REFERENCES"):])
	name, ok := leadingIdentifier(after)
	if !ok {
		return ""
	}
	return name
}

func foreignKeyReferencedColumns(value string) []string {
	idx := indexKeyword(value, "REFERENCES")
	if idx < 0 {
		return nil
	}
	after := trimLeadingComments(value[idx+len("REFERENCES"):])
	tablePrefix := consumedIdentifierPrefix(after)
	if tablePrefix == "" {
		return nil
	}
	return splitIdentifierList(balancedParenthesized(after[len(tablePrefix):]))
}

func splitIdentifierList(value string) []string {
	parts := splitTopLevelComma(value)
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if name, ok := leadingIdentifier(part); ok {
			out = append(out, name)
		}
	}
	return out
}

func optionalConstraintName(value string) (name, rest string) {
	scanner := ddlScanner{text: value}
	if scanner.keyword("CONSTRAINT") {
		if name, ok := scanner.identifier(); ok {
			return name, trimLeadingComments(value[scanner.pos:])
		}
	}
	return "", trimLeadingComments(value)
}

func leadingIdentifier(value string) (string, bool) {
	scanner := ddlScanner{text: value}
	return scanner.identifier()
}

// consumedIdentifierPrefix is the text of value up to the end of the name
// [leadingIdentifier] reads from it, including leading trivia.
func consumedIdentifierPrefix(value string) string {
	scanner := ddlScanner{text: value}
	if _, ok := scanner.identifier(); !ok {
		return ""
	}
	return value[:scanner.pos]
}

func balancedParenthesized(value string) string {
	scanner := ddlScanner{text: value}
	group, ok := scanner.parenthesizedGroup()
	if !ok {
		return ""
	}
	return strings.TrimSpace(group)
}

func indexKeyword(value, keyword string) int {
	start, _ := findDDLKeywords(value, keyword)
	return start
}

// findDDLKeywords finds consecutive, unquoted words outside parentheses,
// returning offsets in the original SQL. Comments can separate the words.
func findDDLKeywords(value, first string, rest ...string) (start, end int) {
	for i, depth := 0, 0; i < len(value); {
		if next := skipQuotedOrComment(value, i); next != i {
			i = next
			continue
		}
		switch value[i] {
		case '(':
			depth++
		case ')':
			depth--
		default:
			if isDDLIdentifierByte(value[i]) {
				word := i
				i++
				for i < len(value) && isDDLIdentifierByte(value[i]) {
					i++
				}
				if depth == 0 && len(value[word:i]) == len(first) && strings.EqualFold(value[word:i], first) {
					scanner := ddlScanner{text: value, pos: i}
					scanner.optionalKeywords(rest...)
					if len(rest) == 0 || scanner.pos != i {
						return word, scanner.pos
					}
				}
				continue
			}
		}
		i++
	}
	return -1, -1
}

// Mask comments without moving byte offsets so the body keeps its SQL.
func triggerHeaderText(ddl string) string {
	text := []byte(ddl)
	for i := 0; i < len(ddl); {
		end := skipQuotedOrComment(ddl, i)
		if end == i {
			i++
			continue
		}
		if ddl[i] == '/' || ddl[i] == '-' {
			for j := i; j < end; j++ {
				text[j] = ' '
			}
		}
		i = end
	}
	return string(text)
}

func parseTriggerDDL(name, table, schema, ddl string) (catalog.Trigger, error) {
	trigger := catalog.Trigger{
		Name:       name,
		Schema:     schema,
		Table:      table,
		ForEach:    "ROW",
		Body:       strings.TrimSpace(ddl),
		Definition: strings.TrimSpace(ddl),
	}
	header := triggerHeaderText(ddl)
	matches := triggerHeaderPattern.FindStringSubmatchIndex(header)
	if len(matches) == 0 {
		return catalog.Trigger{}, fmt.Errorf("sqlite: cannot read header of trigger %q", name)
	}
	trigger.Body = strings.TrimSpace(ddl[matches[1]:])
	trigger.Timing = "BEFORE"
	if matches[2] >= 0 {
		trigger.Timing = strings.ToUpper(strings.Join(strings.Fields(header[matches[2]:matches[3]]), " "))
	}
	trigger.Event = strings.ToUpper(ddl[matches[4]:matches[5]])
	if matches[6] >= 0 {
		trigger.Event += " OF " + header[matches[6]:matches[7]]
	}
	if matches[8] >= 0 {
		trigger.ForEach = strings.ToUpper(ddl[matches[8]:matches[9]])
	}
	return trigger, nil
}

// SQLite reports the spelling in REFERENCES even when the catalog uses
// different ASCII case. Keep names outside the inspected scope verbatim.
type foreignKeyNames struct {
	tables  map[string]string
	columns map[tableColumnKey]string
}

func storedNames(columnsByTable map[string][]catalog.Column) foreignKeyNames {
	fold := identifier.ComparisonASCIIInsensitive.IdentityKey
	tables := make(map[string]string, len(columnsByTable))
	columns := make(map[tableColumnKey]string)
	for name, list := range columnsByTable {
		tables[fold(name)] = name
		for _, col := range list {
			columns[tableColumnKey{name, fold(col.Name)}] = col.Name
		}
	}

	return foreignKeyNames{tables: tables, columns: columns}
}

func (n foreignKeyNames) table(raw string) string {
	if name, ok := n.tables[identifier.ComparisonASCIIInsensitive.IdentityKey(raw)]; ok {
		return name
	}
	return raw
}

func (n foreignKeyNames) column(table, raw string) string {
	if name, ok := n.columns[tableColumnKey{table, identifier.ComparisonASCIIInsensitive.IdentityKey(raw)}]; ok {
		return name
	}
	return raw
}
