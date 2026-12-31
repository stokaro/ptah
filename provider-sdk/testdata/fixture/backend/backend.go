// Package backend implements a deliberately small SQLite-backed test engine.
// It depends on the public SDK and its own driver, never the Ptah host module.
//
// The package uses only what contract 25.0 has. The SDK's mixed-version tests
// build the programs provider, lint and contract-host, which import it,
// against provider-sdk v0.2.0, so an addition of a later minor belongs in a
// package of its own.
package backend

import (
	"context"
	"crypto/rand"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"
	// The fixture owns its database driver; the SDK and host transport do not.
	_ "modernc.org/sqlite"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// Provider owns isolated session pools for the fixture engine.
type Provider struct {
	// Engine is the engine the provider serves and the URL scheme of the
	// addresses it opens. Empty is fixture. A program that serves the fixture
	// under the identity of an official provider names that provider's engine.
	Engine string
	// ViewsElsewhere leaves the views of a database to the program that
	// reports them: Inspect neither refuses nor reports one.
	ViewsElsewhere bool

	mu       sync.Mutex
	sessions map[string]*session
}

// engine returns the engine the provider serves.
func (p *Provider) engine() string {
	if p.Engine == "" {
		return "fixture"
	}
	return p.Engine
}

type session struct {
	mu              sync.Mutex
	closed          bool
	transactions    map[string]*transaction
	locks           map[string]*sessionLock
	metadataReaders map[string]*metadataSnapshot
	logDB           *sql.DB
	lockLost        bool
	active          string
	db              *sql.DB
	path            string
	fault           string
}

// version is the release version the fixture declares. A test that needs two
// releases of one provider replaces it at link time:
// -ldflags=-X=example.com/ptah-fixture-provider/backend.version=<version>.
var version = "0.0.1"

// Description declares the fixture's intentionally narrow service contract.
func Description() *protocol.Description {
	return &protocol.Description{Revision: provider.Revision, ProviderId: "example.org/fixture", Version: version, SemanticIdentity: "fixture-schema-10",
		Engines: []*protocol.Engine{{Id: "fixture", DefaultSchema: "main", Features: []string{provider.CommonTableIdentityFeature},
			Identifiers: identifierRules(), ValueModels: valueModels(), YamlSourceKeys: yamlSourceKeys(), GoSourceDirectives: goSourceDirectives()}},
		Features: []string{provider.InspectFeature, provider.RenderFeature, provider.ExecuteFeature, provider.AnalyzeSQLFeature, provider.NormalizeValuesFeature, provider.DecodeSourceFeature, provider.ConvertValuesFeature}}
}

func identifierRules() *protocol.IdentifierRules {
	return &protocol.IdentifierRules{TableNames: protocol.IdentifierRules_ASCII_CASE_INSENSITIVE,
		ColumnNames: protocol.IdentifierRules_ASCII_CASE_INSENSITIVE, IndexNames: protocol.IdentifierRules_ASCII_CASE_INSENSITIVE,
		IndexNamespace: protocol.IdentifierRules_SCHEMA}
}

// Open creates an independent connection pool without changing the schema.
func (p *Provider) Open(ctx context.Context, request *protocol.OpenRequest) (*protocol.Session, error) {
	if os.Getenv("PTAH_FIXTURE_HOST_SECRET") != "" {
		return nil, fmt.Errorf("host secret leaked into provider")
	}
	u, err := url.Parse(request.GetAddress())
	if err != nil {
		return nil, fmt.Errorf("invalid fixture address")
	}
	path := filepath.FromSlash(u.Path)
	if runtime.GOOS == "windows" && len(path) > 3 && path[0] == '\\' && path[2] == ':' {
		path = path[1:]
	}
	if u.Scheme != p.engine() || u.Host != "" || !filepath.IsAbs(path) {
		return nil, fmt.Errorf("fixture requires an absolute database file")
	}
	database, err := sql.Open("sqlite", dataSource(path))
	if err != nil {
		return nil, fmt.Errorf("open fixture database")
	}
	database.SetMaxOpenConns(1)
	if err := database.PingContext(ctx); err != nil {
		_ = database.Close()
		return nil, fmt.Errorf("connect fixture database")
	}
	id := rand.Text()
	if u.Query().Get("fault") == "serve-stale" {
		id = fmt.Sprintf("stale-%d-%s", os.Getpid(), id)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sessions == nil {
		p.sessions = make(map[string]*session)
	}
	p.sessions[id] = &session{db: database, path: path, fault: u.Query().Get("fault")}
	return &protocol.Session{Id: id, Engine: p.engine(), Database: path, ServerVersion: "fixture-1", DefaultSchema: "main", Identifiers: identifierRules()}, nil
}

// dataSource is the SQLite address of path. FIXTURE_FOREIGN_KEYS=on has the
// session enforce foreign keys, so the database refuses a statement order
// that breaks one, such as dropping a table another table still references.
func dataSource(path string) string {
	if os.Getenv("FIXTURE_FOREIGN_KEYS") == "on" {
		return path + "?_pragma=foreign_keys(1)"
	}
	return path
}

func (p *Provider) lookup(id string) (*session, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	found := p.sessions[id]
	if found == nil {
		return nil, fmt.Errorf("unknown or closed fixture session")
	}
	return found, nil
}

// Close releases one session. Repeated closes are harmless.
func (p *Provider) Close(_ context.Context, request *protocol.CloseRequest) error {
	p.mu.Lock()
	found := p.sessions[request.GetSessionId()]
	delete(p.sessions, request.GetSessionId())
	p.mu.Unlock()
	if found == nil {
		return nil
	}
	return found.close()
}

// Inspect reads table and column metadata from the actual database file.
func (p *Provider) Inspect(ctx context.Context, request *protocol.InspectRequest) (*protocol.Schema, error) {
	// This fault accepts a handle from another process but still refuses
	// a closed session in the process that opened it.
	if id := request.GetSessionId(); strings.HasPrefix(id, "stale-") && !strings.HasPrefix(id, fmt.Sprintf("stale-%d-", os.Getpid())) {
		return &protocol.Schema{Complete: true, Engine: p.engine(), Coverage: &protocol.ModelCoverage{Representation: protocol.ValueInput_OBSERVED}}, nil
	}
	s, err := p.lookup(request.GetSessionId())
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.active != "" {
		return nil, fmt.Errorf("fixture session is closed or has an active transaction")
	}
	if s.fault == "incomplete" {
		return &protocol.Schema{}, nil
	}
	if s.fault == "slow-inspect" {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return p.inspectCatalog(ctx, s, request)
}

// The caller holds the session lock throughout the catalog read.
func (p *Provider) inspectCatalog(ctx context.Context, s *session, request *protocol.InspectRequest) (*protocol.Schema, error) {
	for _, schema := range request.GetSchemas() {
		if schema != "main" {
			return nil, fmt.Errorf("fixture supports only the main schema")
		}
	}
	refused := "'view', 'trigger', 'index'"
	if p.ViewsElsewhere {
		refused = "'trigger', 'index'"
	}
	var unsupported int
	if err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_schema WHERE type IN ("+refused+") AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\'").Scan(&unsupported); err != nil {
		return nil, err
	}
	if unsupported != 0 {
		return nil, fmt.Errorf("fixture cannot inspect views, triggers, or indexes")
	}
	names, err := tableNames(ctx, s.db)
	if err != nil {
		return nil, err
	}
	result := &protocol.Schema{Complete: true, Engine: p.engine(), Coverage: &protocol.ModelCoverage{Representation: protocol.ValueInput_OBSERVED}}
	for _, name := range names {
		identity := &protocol.Reference{Engine: p.engine(), Database: s.path, Kind: "table", Name: name, DisplayName: name}
		var stored string
		if err := s.db.QueryRowContext(ctx, "SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = ?", name).Scan(&stored); err != nil {
			return nil, err
		}
		// The migration log and the tag table are the provider's own storage,
		// in a layout the fixture renders no CREATE TABLE for, so a read
		// reports them as reserved rather than refuse the database.
		if purpose, ok := metadataStorage(name, stored); ok {
			normalized := proto.CloneOf(identity)
			normalized.Name = NormalizeCommonIdentifier(name)
			result.ReservedObjects = append(result.ReservedObjects, &protocol.ReservedObject{Object: identity, NormalizedObject: normalized,
				Purpose: purpose, ConflictKinds: []string{"table"}})
			continue
		}
		columns, err := tableColumns(ctx, s.db, name)
		if err != nil {
			return nil, err
		}
		table := &protocol.Table{Identity: identity, Columns: columns}
		canonical, err := renderChange(&protocol.Change{Object: table.Identity, Operation: &protocol.Change_CreateTable{CreateTable: table}})
		if err != nil {
			return nil, err
		}
		// This fixture accepts only definitions it can reconstruct exactly. CHECK,
		// foreign keys, generated columns, collations, and table options must not
		// disappear behind a complete table/column snapshot.
		if strings.TrimSuffix(strings.TrimSpace(stored), ";") != strings.TrimSuffix(canonical, ";") {
			return nil, fmt.Errorf("fixture cannot inspect this table definition completely")
		}
		result.Tables = append(result.Tables, table)
	}

	for _, table := range result.Tables {
		table.NormalizedIdentity = proto.CloneOf(table.Identity)
		table.NormalizedIdentity.Name = NormalizeCommonIdentifier(table.Identity.Name)
	}
	for _, selector := range request.GetSchemas() {
		result.ScopeBindings = append(result.ScopeBindings, &protocol.InspectionScopeBinding{Selector: selector, Namespaces: []*protocol.ModelNamespace{{
			Database: &protocol.NamespaceComponent{Source: s.path, Normalized: s.path}, Catalog: &protocol.NamespaceComponent{}, Schema: &protocol.NamespaceComponent{},
		}}})
	}
	return result, nil
}

func tableNames(ctx context.Context, db *sql.DB) ([]string, error) {
	rows, err := db.QueryContext(ctx, "SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY name")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, rows.Err()
}

func tableColumns(ctx context.Context, db *sql.DB, name string) ([]*protocol.Column, error) {
	rows, err := db.QueryContext(ctx, "PRAGMA table_info("+quote(name)+")")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var columns []*protocol.Column
	for rows.Next() {
		var id, notNull, primary int
		var name, kind string
		var defaultValue sql.NullString
		if err := rows.Scan(&id, &name, &kind, &notNull, &defaultValue, &primary); err != nil {
			return nil, err
		}
		column := &protocol.Column{Name: name, Type: kind, Nullable: notNull == 0 && primary == 0, PrimaryKey: primary != 0}
		if defaultValue.Valid {
			column.DefaultExpression = &defaultValue.String
		}
		columns = append(columns, column)
	}
	return columns, rows.Err()
}

// Render produces one SQL unit per typed common change, in request order.
func (*Provider) Render(_ context.Context, request *protocol.RenderRequest) (*protocol.RenderResult, error) {
	result := &protocol.RenderResult{Complete: true}
	for _, change := range request.GetChanges() {
		text, err := renderChange(change)
		if err != nil {
			return nil, err
		}
		result.Units = append(result.Units, &protocol.Unit{ChangeId: change.GetId(), Body: &protocol.Unit_Sql{Sql: text}})
	}
	return result, nil
}

func renderChange(change *protocol.Change) (string, error) {
	if change.GetObject().GetName() == "" || change.GetObject().GetSchema() != "" {
		return "", fmt.Errorf("fixture requires an unqualified table name")
	}
	name := quote(change.GetObject().GetName())
	switch operation := change.GetOperation().(type) {
	case *protocol.Change_CreateTable:
		if operation.CreateTable == nil || len(operation.CreateTable.GetColumns()) == 0 || len(operation.CreateTable.GetFacets()) != 0 {
			return "", fmt.Errorf("unsupported fixture table")
		}
		var columns []string
		for _, column := range operation.CreateTable.GetColumns() {
			text, err := renderColumn(column)
			if err != nil {
				return "", err
			}
			columns = append(columns, text)
		}
		return "CREATE TABLE " + name + " (" + strings.Join(columns, ", ") + ");", nil
	case *protocol.Change_DropTable:
		return "DROP TABLE " + name + ";", nil
	case *protocol.Change_AddColumn:
		if operation.AddColumn.GetPrimaryKey() {
			return "", fmt.Errorf("fixture cannot add a primary key column")
		}
		text, err := renderColumn(operation.AddColumn)
		if err != nil {
			return "", err
		}
		return "ALTER TABLE " + name + " ADD COLUMN " + text + ";", nil
	case *protocol.Change_DropColumn:
		if operation.DropColumn == "" {
			return "", fmt.Errorf("column name is required")
		}
		return "ALTER TABLE " + name + " DROP COLUMN " + quote(operation.DropColumn) + ";", nil
	default:
		return "", fmt.Errorf("fixture does not implement this change")
	}
}

func renderColumn(column *protocol.Column) (string, error) {
	if column.GetName() == "" || len(column.GetFacets()) != 0 || column.DefaultExpression != nil {
		return "", fmt.Errorf("unsupported fixture column")
	}
	if column.GetPrimaryKey() && column.GetNullable() {
		return "", fmt.Errorf("fixture requires an explicitly non-null primary key")
	}
	kind := strings.ToUpper(column.GetType())
	switch kind {
	// DOUBLE is the float a host with no descriptor of the engine reads as 53
	// bits, so a change of it to INTEGER cuts digits; the rounding fixture's
	// table holds one. NUMERIC is a plain decimal whose size no descriptor
	// states, which the rounding fixture changes to BIGINT. FLOAT, INT32,
	// UTF8 and JSON are names YDB spells its types with, which the rounding
	// fixture's readings say what values they hold.
	case "INTEGER", "TEXT", "REAL", "BLOB", "DOUBLE", "NUMERIC", "BIGINT", "FLOAT", "INT32", "UTF8", "JSON":
	default:
		return "", fmt.Errorf("unsupported fixture column type")
	}
	text := quote(column.GetName()) + " " + kind
	if !column.GetNullable() {
		text += " NOT NULL"
	}
	if column.GetPrimaryKey() {
		text += " PRIMARY KEY"
	}
	return text, nil
}

func quote(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

// Execute runs the exact submitted units. Fault modes exercise a lost reply
// after a real write; they do not simulate a successful database operation.
func (p *Provider) Execute(ctx context.Context, request *protocol.ExecuteRequest) (*protocol.Execution, error) {
	s, err := p.lookup(request.GetSessionId())
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, fmt.Errorf("fixture session is closed")
	}
	executor, err := s.executor(request.GetTransactionId())
	if err != nil {
		return &protocol.Execution{Outcome: protocol.Execution_NOT_STARTED}, nil
	}
	return s.executeUnits(ctx, executor, request)
}

func (s *session) executeUnits(ctx context.Context, executor executor, request *protocol.ExecuteRequest) (*protocol.Execution, error) {
	if s.fault == "reject" {
		return &protocol.Execution{Outcome: protocol.Execution_NOT_STARTED, DiagnosticCode: "fixture.refused"}, nil
	}
	var applied uint32
	for _, unit := range request.GetUnits() {
		if err := s.guardLocks(ctx); err != nil {
			return nil, err
		}
		sqlText, ok := unit.GetBody().(*protocol.Unit_Sql)
		if !ok {
			return nil, fmt.Errorf("fixture accepts SQL units only")
		}
		if s.fault == "reject-rollback" && sqlText.Sql == "DROP TABLE refused;" {
			return &protocol.Execution{Outcome: protocol.Execution_NOT_STARTED}, nil
		}
		if _, err := executor.ExecContext(ctx, sqlText.Sql); err != nil {
			return &protocol.Execution{Outcome: protocol.Execution_UNKNOWN, AppliedCount: applied}, nil
		}
		if s.fault == "crash-after" {
			os.Exit(23) //revive:disable-line:deep-exit this fixture tests a provider crash after a committed write
		}
		if s.fault == "delay-after" {
			if err := os.WriteFile(s.path+".applied", []byte("applied"), 0o600); err != nil {
				return nil, err
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		applied++
		if s.fault == "partial" && int(applied) < len(request.GetUnits()) {
			return &protocol.Execution{Outcome: protocol.Execution_PARTIAL, AppliedCount: applied}, nil
		}
	}
	return &protocol.Execution{Outcome: protocol.Execution_APPLIED, AppliedCount: applied}, nil
}
