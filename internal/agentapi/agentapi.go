// Package agentapi is the versioned, read-only operation contract that both AI
// surfaces consume: the MCP server for external clients, and Ptah Assist.
//
// It exists so neither surface reimplements schema semantics. Every operation
// here names the package that already owns the work and adds none of its own,
// which is the invariant stokaro/ptah#1483 states and the thing this package
// makes checkable: an operation that cannot name an owner is new behavior and
// does not belong in an adapter.
//
// # What is here, and what is deliberately not
//
// This is the read-only MVP frozen by ADR 0002. Every operation reads and
// writes nothing -- not the database, not the migration directory, not a file.
//
// The three reading verbs Ptah has that need a scratch database -- schema
// inspect, schema diff and migrations lint -- are absent on purpose. Each takes
// a --dev-url the CLI resets destructively, so exposing them would put a
// destructive capability behind a read-only name on the surface most likely to
// be driven without a person reading the flag documentation. They return when a
// later phase can supply that database out of band, never from the caller.
//
// # Names
//
// Operations are named for what they answer rather than for the CLI verb that
// answers it today. A verb name carries flag history and CLI-shaped defaults an
// API should not inherit, and tying the two would make every CLI rename a
// breaking change here.
package agentapi

import (
	"context"
	"errors"

	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/renderer"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemavalidation"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/agentdiag"
	"ptah.run/internal/agenttarget"
	"ptah.run/internal/connector"
	"ptah.run/internal/docsembed"
	"ptah.run/internal/errorkind"
	"ptah.run/internal/readscope"
	"ptah.run/internal/schemalineage"
	"ptah.run/internal/schemaload"
	"ptah.run/internal/schemavalidate"
)

// Version is the contract version. A caller reads it to know what it is talking
// to; a change to the shape of any request or response below changes it, and so
// does adding an operation.
//
// 2026-08-23 added the artifact operations: describe_session, read_artifact,
// preview_patch and apply_patch. They live on a [Session] rather than beside the
// four read operations below, because an artifact operation is meaningless
// without knowing which directory it means and that must not come from the
// caller.
//
// 2026-08-24 made the policy the boundary it was reported to be. Every operation
// now runs on a [Session] and asks the capability broker first; the four read
// operations had been callable beside it, which made every verdict published
// about them decorative -- database.inspect resolved to deny and read_database
// connected anyway.
//
// Three externally visible consequences. read_database no longer takes a
// connection URL: it names one of the databases the operator configured, so a
// caller cannot choose the resource its own authorization is decided about, and
// cannot hand Ptah a credential. describe_workspace became describe_session: it
// works without a workspace and reports what policy permits separately from
// what this process can reach. A declared schema is read only from directories
// the operator configured, and a source that would be fetched rather than
// opened is refused -- schema loading was otherwise a route around
// network.arbitrary, which no layer may grant.
// 2026-08-24 also gave every failure a code from
// [ptah.run/internal/agentdiag], and made apply_patch answer with both an
// error and a response when verification undid the patch. A client that read
// only the message text still works; one that branches on the code no longer
// has to parse prose.
// 2026-08-24 also added search_docs, which answers a question about Ptah from
// the documentation the binary carries, and a `documentation` section on
// describe_session reporting how much of it is loaded. Both are additions: a
// client that does not call the tool and ignores the new section is unaffected,
// which is why the date does not move.
//
// 2026-08-25 put the untrusted-content notice on the three schema reads --
// validate_schema, render_schema and schema_lineage. A declared schema is
// repository content the model picks paths into, and its text reached the
// answer verbatim while only the artifact operations said so. The date does not
// move for the same reason as above: a client that ignores the new field is
// unaffected (stokaro/ptah#1490). read_database carries the same notice, by the
// same rule: its answer holds object names verbatim.
//
// 2026-09-02 renamed one response key. `inference status` carried its progress
// object as `Progress` -- a Go field name in a document whose every other key
// is snake_case, from a struct field that was the only one of twenty without a
// tag (stokaro/ptah#2741). The date moves because this is a RENAME rather than
// an addition: a client keying on `Progress` finds nothing, which is exactly
// the case the additions above did not have.
//
// In 2026-12-28 read_artifact returns entries only for a listing. Each
// artifact in describe_session can report a listing_error independently.
// In 2026-12-29 only an unanswered database connection is retryable.
// In 2026-12-30 apply_patch can keep a Go schema repair and report
// previously hidden errors in revealed. Check verification.ok separately.
// In 2026-12-31 preview_patch refuses a migration name the directory cannot hold
// and a file in a new directory as invalid_patch, and a new name Windows does not
// allow as unsafe_path. Such a patch had a preview and a write_failed apply.
// In 2027-01-01 the progress of inference_status holds no retry_count, because
// Ptah retries no batch.
const Version = "2027-01-01"

// SchemaSource names where a declared schema is read from.
//
// It is one type rather than a parameter on each operation, because every
// operation that reads a declared schema reads it the same way, and a caller
// that learned one has learned all of them.
type SchemaSource struct {
	// RootDirs are directories scanned for Go annotations.
	RootDirs []string `json:"root_dirs,omitempty" jsonschema:"directories to scan for Ptah Go annotations"`
	// SchemaFiles are HCL, YAML or SQL schema files.
	SchemaFiles []string `json:"schema_files,omitempty" jsonschema:"schema files describing the desired schema"`
}

// empty reports whether a source names nothing, which is a caller error rather
// than an empty schema.
func (s SchemaSource) empty() bool {
	return len(s.RootDirs) == 0 && len(s.SchemaFiles) == 0
}

func (s SchemaSource) load(ctx context.Context, dialect string) (*schemamodel.Database, error) {
	if s.empty() {
		return nil, agentdiag.Errorf(agentdiag.CodeInvalidRequest,
			"no schema source: name at least one root_dirs entry or schema_files entry")
	}
	owners, err := builtin.Bundled()
	if err != nil {
		return nil, agentdiag.Wrap(agentdiag.CodeSchemaSourceUnreadable, err)
	}
	database, err := schemaload.LoadContext(ctx, schemaload.Options{
		RootDirs:    s.RootDirs,
		Owners:      owners,
		SchemaFiles: s.SchemaFiles,
		Dialect:     dialect,
	})
	// The loader's failures are coded here rather than at each call site,
	// because every operation reads a source the same way and a code assigned
	// per caller is a code that eventually differs per caller.
	return database, agentdiag.Wrap(agentdiag.CodeSchemaSourceUnreadable, err)
}

// normalizedDialect resolves a requested dialect, refusing an unknown one by
// name.
//
// The refusal matters more here than on the command line: a caller that cannot
// see a flag's documentation will guess, and a guess silently treated as
// PostgreSQL produces an answer about a database the caller did not ask about.
func normalizedDialect(requested string) (string, error) {
	if requested == "" {
		return "", agentdiag.Errorf(agentdiag.CodeInvalidRequest,
			"dialect is required: a declaration valid for one target can be invalid for another")
	}
	dialect := platform.NormalizeDialect(requested)
	if dialect == "" {
		return "", agentdiag.Errorf(agentdiag.CodeInvalidRequest, "unknown dialect %q", requested)
	}
	return dialect, nil
}

// ValidateSchemaRequest asks whether a declared schema is structurally sound
// for one target.
type ValidateSchemaRequest struct {
	Source  SchemaSource `json:"source"`
	Dialect string       `json:"dialect" jsonschema:"the target dialect, such as postgres or mysql"`
}

// Problem is one structural fault.
type Problem struct {
	Dialect string `json:"dialect"`
	Kind    string `json:"kind"`
	Object  string `json:"object,omitempty"`
	Message string `json:"message"`
}

// ValidateSchemaResponse is what validation found.
type ValidateSchemaResponse struct {
	ServerVersion string    `json:"server_version"`
	Dialect       string    `json:"dialect"`
	Problems      []Problem `json:"problems"`
	// Notice says the content below is repository data rather than
	// instructions. See [UntrustedContentNotice].
	//
	// A declared schema is repository content, and the model chooses which
	// paths under the configured roots to read: a table comment, a column name
	// or a check expression written by whoever authored the schema arrives in
	// this answer verbatim. The artifact operations have said so since the
	// surface existed; these three did not, which made the boundary visible on
	// one channel and invisible on the other (stokaro/ptah#1490).
	Notice string `json:"notice"`

	// Valid is stated rather than left to be inferred from an empty list,
	// because a caller that mishandles the list should not read silence as
	// success.
	Valid bool `json:"valid"`
}

// validateSchema reports structural problems without a database.
//
// Owner: internal/schemavalidate.
func (s *Session) validateSchema(ctx context.Context, req ValidateSchemaRequest) (*ValidateSchemaResponse, error) {
	dialect, err := normalizedDialect(req.Dialect)
	if err != nil {
		return nil, err
	}
	caps, version := s.gates.SchemaTarget(dialect)
	database, err := req.Source.load(ctx, dialect)
	if err != nil {
		// A source that will not load is a validation result rather than a
		// transport failure: the caller asked whether the schema is sound, and
		// "it does not parse for this target" answers that.
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return &ValidateSchemaResponse{
			ServerVersion: version,
			Dialect:       dialect,
			Notice:        UntrustedContentNotice,
			Problems: []Problem{{
				Dialect: dialect,
				Kind:    "source",
				Message: err.Error(),
			}},
		}, nil
	}
	runtime, err := builtin.New()
	if err != nil {
		return nil, err
	}
	found, err := schemavalidate.CollectWithCapabilities(ctx, runtime, database, dialect, caps)
	if err != nil {
		return nil, err
	}
	response := &ValidateSchemaResponse{
		ServerVersion: version,
		Dialect:       dialect,
		Notice:        UntrustedContentNotice,
		Valid:         len(found) == 0,
		Problems:      make([]Problem, 0, len(found)),
	}
	for _, problem := range found {
		response.Problems = append(response.Problems, Problem{
			Dialect: problem.Dialect,
			Kind:    problem.Kind,
			Object:  problem.Object,
			Message: problem.Message,
		})
	}
	return response, nil
}

// RenderSchemaRequest asks what DDL a declared schema becomes.
type RenderSchemaRequest struct {
	Source  SchemaSource `json:"source"`
	Dialect string       `json:"dialect" jsonschema:"the target dialect the DDL is rendered for"`
}

// RenderSchemaResponse carries the statements in the order they must run.
type RenderSchemaResponse struct {
	ServerVersion string   `json:"server_version"`
	Dialect       string   `json:"dialect"`
	Statements    []string `json:"statements"`
	// Notice says the content below is repository data rather than
	// instructions. See [UntrustedContentNotice].
	//
	// A declared schema is repository content, and the model chooses which
	// paths under the configured roots to read: a table comment, a column name
	// or a check expression written by whoever authored the schema arrives in
	// this answer verbatim. The artifact operations have said so since the
	// surface existed; these three did not, which made the boundary visible on
	// one channel and invisible on the other (stokaro/ptah#1490).
	Notice string `json:"notice"`
}

// renderSchema returns the DDL a declared schema renders to, in dependency
// order.
//
// Owner: engine/builtin.
func (s *Session) renderSchema(ctx context.Context, req RenderSchemaRequest) (*RenderSchemaResponse, error) {
	dialect, err := normalizedDialect(req.Dialect)
	if err != nil {
		return nil, err
	}
	caps, version := s.gates.SchemaTarget(dialect)
	database, err := req.Source.load(ctx, dialect)
	if err != nil {
		return nil, err
	}
	runtime, err := builtin.New()
	if err != nil {
		return nil, err
	}
	semantics := identifier.ForDialect(dialect)
	// The source is a declaration, so it is validated before it is rendered,
	// as `ptah schema render` validates it: the render alone also describes
	// what a server holds, and leaves the rules about what an author writes
	// to validation.
	validated, err := schemavalidation.Validate(ctx, runtime, schemavalidation.Request{
		Target: dialect, Schema: database, Capabilities: caps, Identifiers: semantics,
	})
	if err == nil {
		err = validated.Err(dialect)
	}
	if err == nil {
		err = schemavalidate.RefuseColumnReferences(runtime, database, dialect)
	}
	if err != nil {
		return nil, agentdiag.Errorf(agentdiag.CodeRenderFailed, "render %s: %w", dialect, err)
	}
	rendered, err := renderer.RenderSchema(ctx, runtime, renderer.SchemaRequest{
		Target: dialect, Schema: database, Capabilities: caps, Identifiers: semantics,
	})
	if err != nil {
		return nil, agentdiag.Errorf(agentdiag.CodeRenderFailed, "render %s: %w", dialect, err)
	}
	return &RenderSchemaResponse{
		ServerVersion: version,
		Dialect:       dialect,
		Statements:    rendered.Statements,
		Notice:        UntrustedContentNotice,
	}, nil
}

// SchemaLineageRequest asks where each view column's value comes from.
type SchemaLineageRequest struct {
	Source  SchemaSource `json:"source"`
	Dialect string       `json:"dialect" jsonschema:"the target dialect the schema is read for"`
}

// LineageEdge is one column-to-column dependency.
type LineageEdge struct {
	FromTable  string `json:"from_table"`
	FromColumn string `json:"from_column"`
	ToView     string `json:"to_view"`
	ToColumn   string `json:"to_column"`
}

// LineageViewRead is one source column read by a view outside its select list.
type LineageViewRead struct {
	Table        string `json:"table"`
	Column       string `json:"column"`
	ByView       string `json:"by_view"`
	Materialized bool   `json:"materialized,omitempty"`
}

// LineageUndecided names a view whose column sources could not be established.
//
// It carries the view rather than a column, because the owning derivation
// reports at view granularity: a body it cannot model yields no columns to name.
type LineageUndecided struct {
	View   string `json:"view"`
	Reason string `json:"reason"`
}

// LineageRoutineEdge is one base column a routine reads.
//
// Its own type rather than [LineageEdge] with a widened meaning: ToView names a
// view, and a routine arriving in that field would be a lie in the field name
// of an answer a model parses.
type LineageRoutineEdge struct {
	FromTable  string `json:"from_table"`
	FromColumn string `json:"from_column"`
	ToRoutine  string `json:"to_routine"`
	Kind       string `json:"kind"`
}

// LineageRoutineUndecided is a routine body the analysis could not resolve.
//
// It names the routine for the reason [LineageUndecided] names a view: the
// whole body went unresolved, so there are no columns to name.
type LineageRoutineUndecided struct {
	Routine string `json:"routine"`
	Reason  string `json:"reason"`
	Kind    string `json:"kind"`
}

// LineageRoutineWrite is one table or column a routine writes.
//
// Column is empty where the statement named the table and no column, which is
// the whole table rather than an unknown column.
type LineageRoutineWrite struct {
	Table     string `json:"table"`
	Column    string `json:"column"`
	ByRoutine string `json:"by_routine"`
	Kind      string `json:"kind"`
	Statement string `json:"statement"`
}

// LineageRoutineRead is one column a routine body reads.
type LineageRoutineRead struct {
	Table     string `json:"table"`
	Column    string `json:"column"`
	ByRoutine string `json:"by_routine"`
	Kind      string `json:"kind"`
	Statement string `json:"statement"`
}

// LineageRoutines is the routine half of a lineage answer.
type LineageRoutines struct {
	Edges     []LineageRoutineEdge      `json:"edges"`
	Reads     []LineageRoutineRead      `json:"reads"`
	Writes    []LineageRoutineWrite     `json:"writes"`
	Undecided []LineageRoutineUndecided `json:"undecided"`
}

// SchemaLineageResponse carries both halves.
//
// Undecided is not omitted when empty in the caller's reading of it: a lineage
// answer that reported only what resolved would let a caller conclude a column
// depends on nothing when the truth is that nothing looked.
type SchemaLineageResponse struct {
	Edges     []LineageEdge      `json:"edges"`
	Reads     []LineageViewRead  `json:"reads"`
	Undecided []LineageUndecided `json:"undecided"`
	// Routines carries the same two halves for routine bodies, under its own
	// key: a caller parsing Edges keeps parsing the view edges it always
	// parsed, and gains routines by asking for them.
	Routines LineageRoutines `json:"routines"`
	// Notice says the content below is repository data rather than
	// instructions. See [UntrustedContentNotice].
	//
	// A declared schema is repository content, and the model chooses which
	// paths under the configured roots to read: a table comment, a column name
	// or a check expression written by whoever authored the schema arrives in
	// this answer verbatim. The artifact operations have said so since the
	// surface existed; these three did not, which made the boundary visible on
	// one channel and invisible on the other (stokaro/ptah#1490).
	Notice string `json:"notice"`
}

// schemaLineage traces which base columns feed each view column.
//
// Owner: internal/schemalineage.
func schemaLineage(ctx context.Context, req SchemaLineageRequest) (*SchemaLineageResponse, error) {
	dialect, err := normalizedDialect(req.Dialect)
	if err != nil {
		return nil, err
	}
	database, err := req.Source.load(ctx, dialect)
	if err != nil {
		return nil, err
	}
	owners, err := builtin.Bundled()
	if err != nil {
		return nil, agentdiag.Wrap(agentdiag.CodeSchemaSourceUnreadable, err)
	}
	derived := schemalineage.DeriveForDialect(database, dialect)
	derivedRoutines, err := schemalineage.DeriveRoutines(ctx, owners, database, dialect)
	if err != nil {
		return nil, agentdiag.Wrap(agentdiag.CodeSchemaSourceUnreadable, err)
	}
	// Both lists start non-nil so the encoded answer carries [] rather than
	// null. A caller reading null as "no lineage" and [] as "no lineage" would
	// be right by accident; one reading null as an absent field would not.
	response := &SchemaLineageResponse{
		Notice:    UntrustedContentNotice,
		Edges:     make([]LineageEdge, 0, len(derived.Edges)),
		Reads:     make([]LineageViewRead, 0, len(derived.Reads)),
		Undecided: make([]LineageUndecided, 0, len(derived.Undecided)),
		Routines: LineageRoutines{
			Edges:     make([]LineageRoutineEdge, 0, len(derivedRoutines.Edges)),
			Reads:     make([]LineageRoutineRead, 0, len(derivedRoutines.Reads)),
			Writes:    make([]LineageRoutineWrite, 0, len(derivedRoutines.Writes)),
			Undecided: make([]LineageRoutineUndecided, 0, len(derivedRoutines.Undecided)),
		},
	}
	for _, edge := range derived.Edges {
		response.Edges = append(response.Edges, LineageEdge{
			FromTable: edge.FromTable, FromColumn: edge.FromColumn,
			ToView: edge.ToView, ToColumn: edge.ToColumn,
		})
	}
	for _, read := range derived.Reads {
		response.Reads = append(response.Reads, LineageViewRead(read))
	}
	for _, undecided := range derived.Undecided {
		response.Undecided = append(response.Undecided, LineageUndecided{
			View: undecided.View, Reason: undecided.Reason,
		})
	}
	for _, edge := range derivedRoutines.Edges {
		response.Routines.Edges = append(response.Routines.Edges, LineageRoutineEdge{
			FromTable: edge.FromTable, FromColumn: edge.FromColumn,
			ToRoutine: edge.ToRoutine, Kind: edge.Kind,
		})
	}
	for _, read := range derivedRoutines.Reads {
		response.Routines.Reads = append(response.Routines.Reads, LineageRoutineRead{
			Table: read.Table, Column: read.Column, ByRoutine: read.ByRoutine,
			Kind: read.Kind, Statement: read.Statement,
		})
	}
	for _, write := range derivedRoutines.Writes {
		response.Routines.Writes = append(response.Routines.Writes, LineageRoutineWrite{
			Table: write.Table, Column: write.Column, ByRoutine: write.ByRoutine,
			Kind: write.Kind, Statement: write.Statement,
		})
	}
	for _, undecided := range derivedRoutines.Undecided {
		response.Routines.Undecided = append(response.Routines.Undecided, LineageRoutineUndecided{
			Routine: undecided.Routine, Reason: undecided.Reason, Kind: undecided.Kind,
		})
	}
	return response, nil
}

// SearchDocsRequest asks a question about Ptah itself.
//
// It reads Ptah's own documentation, carried in the binary. Nothing about the
// operator's project, database or filesystem is involved, and no network is
// reached (stokaro/ptah#2123).
type SearchDocsRequest struct {
	// Query is the question, in the words it would be asked in. It is matched
	// against the documentation's own words, so naming a flag or a command
	// finds more than describing one.
	Query string `json:"query" jsonschema:"a question about Ptah's behavior, flags, commands or concepts"`
	// Limit caps how many passages come back. Zero takes the default.
	Limit int `json:"limit,omitempty" jsonschema:"maximum passages to return (capped at 50, default 5)"`
}

// DocPassage is one answer: what the documentation says, and where it says it.
//
// The text and its location together, because they answer to different
// readers. A model needs the passage; a person checking the model needs the
// file and the section, and a passage with no provenance is a claim the
// documentation cannot be held to.
type DocPassage struct {
	// Path is the document, relative to the repository root.
	Path string `json:"path"`
	// Heading is the trail of headings the passage sits under, joined with
	// " > ". It is empty for text above the first heading.
	Heading string `json:"heading"`
	// Text is the passage.
	Text string `json:"text"`
}

// SearchDocsResponse carries the passages that answer the question.
type SearchDocsResponse struct {
	// Passages are the answers, best first. An empty list means the
	// documentation does not answer the question -- which is a result, not a
	// failure, and is the answer this operation is built to be able to give.
	Passages []DocPassage `json:"passages"`
	// Documents is how many documents were searched, so a caller can tell an
	// unanswered question from an empty index.
	Documents int `json:"documents"`
	// Documentation names which documentation answered. An answer from
	// documentation that does not describe the binary being driven is worse
	// than no answer, because it is indistinguishable from a right one -- so
	// every answer says which build it came from, and describe_session reports
	// the same one.
	Documentation docsembed.Documentation `json:"documentation"`
}

// defaultDocsLimit is how many passages come back when a caller names no limit.
//
// Five rather than one: a question about a flag is often answered by the
// reference entry and the guide that explains when to reach for it, and a
// single passage would make the caller ask again to find out.
const defaultDocsLimit = 5

// searchDocs answers a question from Ptah's own documentation.
//
// Owner: internal/docsembed.
func searchDocs(_ context.Context, req SearchDocsRequest) (*SearchDocsResponse, error) {
	const maximumPassages = 50
	limit := min(req.Limit, maximumPassages)
	if limit <= 0 {
		limit = defaultDocsLimit
	}
	index := docsembed.Index()
	response := &SearchDocsResponse{
		Passages:      make([]DocPassage, 0, limit),
		Documents:     index.DocumentCount(),
		Documentation: docsembed.Version(),
	}
	for _, result := range index.Search(req.Query, limit) {
		response.Passages = append(response.Passages, DocPassage{
			Path:    result.Path,
			Heading: result.Heading,
			Text:    result.Text,
		})
	}
	return response, nil
}

// ReadDatabaseRequest asks what a live database holds.
type ReadDatabaseRequest struct {
	// Target names one of the databases the operator configured. Empty selects
	// the only one when a process has exactly one.
	//
	// A name, not a URL. A caller that could supply the connection string would
	// be choosing the resource its own authorization is decided about, and
	// would be handing Ptah a credential besides. What may be named here is
	// what the operator already named.
	Target string `json:"target,omitempty" jsonschema:"name of a configured database target; omit when the process has exactly one"`
	// Schemas narrows the read. It carries no authority: it selects among
	// what the authorized connection can already see.
	Schemas []string `json:"schemas,omitempty" jsonschema:"schemas to read; empty reads the connection default"`
}

// DatabaseObject is one object the read returned.
type DatabaseObject struct {
	Kind    string `json:"kind"`
	Schema  string `json:"schema,omitempty"`
	Name    string `json:"name"`
	Columns int    `json:"columns,omitempty"`
}

// ReadDatabaseResponse summarizes the live schema.
type ReadDatabaseResponse struct {
	// Notice says the content below is data rather than instructions. An object
	// name arrives in this answer verbatim. See [UntrustedContentNotice].
	Notice  string           `json:"notice"`
	Dialect string           `json:"dialect"`
	Version string           `json:"version,omitempty"`
	Objects []DatabaseObject `json:"objects"`
	// Coverage states the limits of this summary even for an empty database.
	Coverage string `json:"coverage"`
}

// readDatabase reads a live database's schema.
//
// Owner: dbschema. It opens a connection and closes it; it runs no DDL.
func readDatabase(
	ctx context.Context,
	target *agenttarget.Target,
	req ReadDatabaseRequest,
) (*ReadDatabaseResponse, error) {
	address, err := target.URL()
	if err != nil {
		return nil, agentdiag.Errorf(agentdiag.CodeInvalidDatabaseURL, "connect: %w", err)
	}
	conn, err := dbschema.ConnectToDatabase(ctx, address)
	if err != nil {
		return nil, connectionError(err)
	}
	defer dbschema.CloseAndWarn(conn)

	// Ask only for the object kinds the response describes.
	live, err := dbschema.ReadSchemaWithSchemasContext(
		readscope.Without(readscope.Report(ctx), readscope.Constraints, readscope.Triggers, readscope.Routines, readscope.Events),
		conn, req.Schemas,
	)
	if err != nil {
		return nil, agentdiag.Errorf(agentdiag.CodeDatabaseReadFailed, "read schema: %w", err)
	}
	info := conn.Info()
	response := &ReadDatabaseResponse{
		Notice:   UntrustedContentNotice,
		Dialect:  info.Dialect,
		Version:  info.Version,
		Objects:  make([]DatabaseObject, 0, len(live.Tables)+len(live.Views)+len(live.MatViews)),
		Coverage: "Only tables, views and materialized views are listed. Enums, sequences, routines and other object kinds are omitted.",
	}
	for _, table := range live.Tables {
		response.Objects = append(response.Objects, DatabaseObject{
			Kind: "table", Schema: table.Schema, Name: table.Name,
			Columns: len(table.Columns),
		})
	}
	for _, view := range live.Views {
		response.Objects = append(response.Objects, DatabaseObject{
			Kind: "view", Schema: view.Schema, Name: view.Name,
		})
	}
	for _, view := range live.MatViews {
		response.Objects = append(response.Objects, DatabaseObject{
			Kind: "materialized_view", Schema: view.Schema, Name: view.Name,
		})
	}
	return response, nil
}

// Only advise a retry when the connection failed before a server answered.
// The same target backs every call in this session, and its credentials change
// only when the operator gave a reference to them.
func connectionError(err error) error {
	code := agentdiag.CodeConnectionFailed
	switch errorkind.Classify(errorkind.TargetConnection(err)) {
	case errorkind.DatabaseUnreachable:
		code = agentdiag.CodeDatabaseUnreachable
	case errorkind.AuthenticationFailed:
		code = agentdiag.CodeAuthenticationFailed
	case errorkind.DatabaseNotFound:
		code = agentdiag.CodeDatabaseNotFound
	case errorkind.PermissionDenied:
		code = agentdiag.CodePermissionDenied
	case errorkind.TLSFailed:
		code = agentdiag.CodeTLSFailed
	default:
		if _, ok := errors.AsType[*connector.InvalidURLError](err); ok {
			code = agentdiag.CodeInvalidDatabaseURL
		}
	}
	return agentdiag.Errorf(code, "connect: %w", err)
}
