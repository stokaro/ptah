package atlasschema

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"strings"
	"time"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/backslashmode"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/devclean"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/devlock"
	"ptah.run/internal/devreach"
	"ptah.run/internal/offlinenames"
	"ptah.run/internal/providerurl"
	"ptah.run/internal/readscope"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/schemacompare"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/servertarget"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/internal/sqlschema"
	"ptah.run/internal/urlname"
	"ptah.run/migration/schemadiff"
)

type DiffOptions struct {
	// Runtime selects feature services and codecs for this operation. It is required.
	Runtime engine.SchemaRuntime
	// ChangeComments writes the comment that names each statement's change, the
	// Atlas contract of this verb: `-- Create "users" table`. See
	// [ptah.run/internal/atlaschange].
	ChangeComments bool
	// DevCheckSpelling writes each CHECK the plan adds in the form the dev
	// database reports, where the dev server's descriptor says the pinned
	// community binary does ([descriptor.Atlas.CheckSpelling]) and --to is a
	// declaration. The tables that declare a CHECK are created on the dev
	// database once the comparison is made, so a run that sets it and names a
	// dev URL resets that database once more. The comparison is the same either
	// way; see [atlascheckform].
	DevCheckSpelling bool
	// Shape is the statement shape of the plan; see [planext.Options.Shape].
	Shape    planext.StatementShape
	FromURLs []string
	ToURLs   []string
	DevURL   string
	// SkipUnusedDevURL leaves DevURL unopened when the comparison needs
	// nothing from the dev database, where by default it is opened and one
	// nothing answers on fails the run, as on the Atlas CLI; see
	// [ptah.run/internal/devreach]. A native command sets it for a URL taken
	// from the project file rather than given for the run. Two documents
	// compared as written still ask such a URL for its server version, within
	// [devVersionTimeout], and plan for the dialect default when it does not
	// answer. On a dialect whose names only a server compares, such as SQL
	// Server, two documents need the dev server's answer about their names,
	// so the URL is opened as though it were given for the run, beside a
	// ServerVersion too, and one that does not answer fails the run.
	SkipUnusedDevURL bool
	Exclude          []string
	// ExcludeSources names where the run read each Exclude selector, for the
	// diagnostic about one that matched nothing; see
	// [atlasfilter.ExcludeSources]. Nil names every selector as --exclude's.
	ExcludeSources atlasfilter.ExcludeSources
	// HistoryTables names the migration history tables the run knows of beside
	// the Atlas one, as [revisiontable.ConfiguredIn] lists them. A database side
	// is compared without the ones the other side does not declare; see
	// [atlasfilter.HistoryTables].
	HistoryTables revisiontable.Tables
	// RefuseUnmatchedExclude returns an [atlasfilter.UnmatchedExcludeError]
	// for the Exclude selectors that matched nothing in either state, instead
	// of the warning on Diagnostics. A caller that executes the plan sets it,
	// as `schema apply` refuses such a selector: it protects nothing, so the
	// plan is free to change the object it was written for. The caller words
	// the refusal; see [UnmatchedExcludeRefusal].
	RefuseUnmatchedExclude bool
	// Schemas restricts both comparison sides to the named schema scopes.
	Schemas []string
	// Include restricts both comparison sides to resources matched by
	// Atlas-style include selectors.
	Include []string
	// IncludeSource names where Include was written; see
	// [atlasfilter.Scope.IncludeSource].
	IncludeSource string
	Policy        DiffPolicy
	// ProjectEnv expands env:// desired-state references in FromURLs and
	// ToURLs.
	ProjectEnv atlassource.ProjectEnv
	// ConnectTimeout bounds opening database-backed sources (including the
	// dev database) and reading their initial connection metadata. A zero
	// value leaves the caller's context deadline unchanged.
	ConnectTimeout time.Duration
	// FromHeld and ToHeld are connections the caller holds to the databases
	// FromURLs and ToURLs name. A side whose database lives in its held
	// connection's one session, as an in-memory SQLite database does, is read
	// on that connection, which stays open; see [atlassource.Set.ReadOn]. Each
	// is bound to its side, so two private in-memory databases opened with one
	// URL are read as the two databases they are.
	FromHeld, ToHeld *dbschema.DatabaseConnection
	// ShowRefusedChanges writes a change the planner refuses as a comment that
	// gives the refusal, beside the statements of every other change. A caller
	// that prints the diff sets it, and one that runs the statements does not.
	ShowRefusedChanges bool
	// Diagnostics receives non-fatal notices, such as unmatched --exclude
	// selectors and undecidable additions. It never receives plan output, so
	// the bytes on standard output stay unchanged.
	Diagnostics io.Writer
	// ReportDenies lets a rollback name the target version that leaves a
	// DENY in place. A schema comparison names the desired schema by default.
	ReportDenies func(io.Writer, []difftypes.GrantRef)
	// NoteOneSchemaReads writes a note to Diagnostics for each database side
	// read at one schema of a database that may hold others; see
	// [oneSchemaReads]. The native surface sets it. The compatibility surface
	// leaves it off: the community binary reads a SQL Server URL at the same
	// schema and says nothing, and its flag that names more schemas is
	// spelled differently.
	NoteOneSchemaReads bool
	// ServerVersion pins the server the plan targets, as `--server-version`
	// spells it. Empty plans for the server a connection or the dev database
	// answers with, and for the dialect's default preset where none answers;
	// see [diffCapabilities].
	//
	// The string is resolved here rather than by the caller because the
	// dialect is not known until the sources are classified: `schema diff`
	// takes its dialect from --dev-url or from a source URL, not from a flag.
	ServerVersion string
	// ServerVersionFlag is how the caller's surface spells [ServerVersion],
	// such as `--server-version`, and empty on a surface that has no such
	// flag. A comparison that holds no connection and names no version, and
	// is refused for a capability its target lacks, names the flag as the
	// way to plan for another server.
	ServerVersionFlag string
	// Vars supplies values for HCL schema-file `variable` blocks, as `--var`
	// spells them; see [ptah.run/internal/schemafile.Options].
	Vars []string
	// IgnoreUnknownHCLNames is the Atlas-compatible surface's unknown-name
	// policy; see [ptah.run/internal/atlassource.ResolveOptions].
	IgnoreUnknownHCLNames bool
	// SQLTypeNames is what the column types of a SQL schema file mean on
	// an engine whose renderer maps portable type names; see
	// [ptah.run/internal/schemafile.Options.SQLTypeNames].
	SQLTypeNames sqlschema.TypeNames
	// UnrequestedSchemas is what an HCL desired state's `schema` block outside
	// Schemas does; see [ptah.run/internal/schemafile.UnrequestedSchemaPolicy].
	UnrequestedSchemas schemafile.UnrequestedSchemaPolicy
	// OmitNullBackfill plans SET NOT NULL without filling the column's NULL
	// rows from its declared default first; see
	// [ptah.run/core/planext.Options]. The caller selects it from its
	// compatibility policy.
	OmitNullBackfill bool
	// ValidateSchema applies a caller-selected policy to both fully resolved
	// authored states before comparison. Nil accepts every modeled object.
	ValidateSchema func(*schemamodel.Database) error
	// ValidateInspectedSchema replaces ValidateSchema for live database and
	// replayed migration-directory states.
	ValidateInspectedSchema func(*schemamodel.Database) error
	// ValidateLiveObject applies a caller-selected policy to supplemental
	// catalog objects in live database and replayed migration-directory sources.
	// Nil performs no supplemental catalog reads.
	ValidateLiveObject func(LiveSchemaObject) error
	// ValidateMigrationSource applies a caller-selected policy to each stable
	// migration-directory snapshot before dev-database replay.
	ValidateMigrationSource func(fs.FS) error
	// ValidateLocalSchemaSource applies a caller-selected policy to each local
	// schema path before parsing or dev-database work.
	ValidateLocalSchemaSource func(string) error

	// DevServerDisposable is the operator's declaration that the server
	// DevURL names is the run's own; see
	// [ptah.run/internal/migrationreplay.Options.DevServerDisposable].
	DevServerDisposable bool

	// CheckDevDatabase, when set, judges the dev database once both sides are
	// classified and every local source has passed validation, and before any
	// database is opened or any source resolved. An error from it ends the
	// diff. It receives both sides because whether a diff uses the dev
	// database at all depends on what they are.
	CheckDevDatabase func(ctx context.Context, from, to atlassource.Set) error

	// ToReplaysMigrations says the database ToURLs names holds a migration
	// directory the caller replayed there, as a derived rollback replays one
	// on its dev database. Its grants are the ones the migrations make, so it
	// is compared as a --to migration directory is: a grant only the --from
	// database holds is removed only from a role the replay manages. Read as
	// a whole answer, every grant of the --from database the replay does not
	// make reads as a removal, such as the grants a YDB database root gives
	// its built-in groups, which no dev realm holds. It is read as a database
	// the caller built ([atlassource.Set.BuiltByCaller]), so a MySQL routine
	// holding the replay session's sql_mode states none.
	ToReplaysMigrations bool
}

// DiffReportingChanges computes the Atlas schema diff between two
// desired-state sources, returning both the rendered statements and the
// structural comparison they were planned from.
//
// Either side accepts local schema files, one database URL, one migration
// directory (replayed on --dev-url), or one env:// reference. The SQL dialect
// is pinned by --dev-url first, then by --from and --to database sources;
// local files alone still require --dev-url.
//
// The structural value is the comparison AFTER the caller's DiffPolicy has been
// applied, which is the one the statements were generated from. Returning the
// comparison from before it would describe a change the statements do not make.
func DiffReportingChanges(ctx context.Context, opts DiffOptions) (atlasreport.SchemaDiff, *difftypes.SchemaDiff, error) {
	ctx = opts.Policy.PlanningContext(ctx, opts.Diagnostics)
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return atlasreport.SchemaDiff{}, nil, err
	}
	// A database a realm-scoped URL names is read with the schema of every
	// object, so the plan names it, as `schema apply` writes it; see
	// [readscope.Qualified].
	ctx = readscope.Qualified(atlasfilter.ReadScope(ctx, opts.Runtime.Selections(), opts.Exclude, opts.Include))
	prepared, err := prepareDiffSources(ctx, opts)
	if err != nil {
		return atlasreport.SchemaDiff{}, nil, err
	}
	fromSet := prepared.from
	toSet := prepared.to
	dialect := prepared.dialect

	// The first thing after the dialect is known, and deliberately ahead of
	// source resolution. Everything below can return before the comparison is
	// reached -- a source that will not load, a selection matching neither
	// side -- and resolution is not free: a migration-directory source replays
	// into the dev database. A malformed drop toggle must not survive any of
	// that unreported, nor let that work start. See stokaro/ptah#1028.
	if err := sqlitevirtual.ValidateToggle(dialect); err != nil {
		return atlasreport.SchemaDiff{}, nil, err
	}

	// Resolved here for the same reason, and equally early: a version naming
	// no server is the caller's typo, and refusing it before a
	// migration-directory source is replayed into the dev database is the
	// difference between a fast diagnostic and one that arrives after the
	// expensive part.
	target, err := servertarget.Resolve(dialect, opts.ServerVersion)
	if err != nil {
		// The flag name is the caller's to add: this package is reached from a
		// native verb and an Atlas-shaped one, which spell it differently.
		return atlasreport.SchemaDiff{}, nil, fmt.Errorf("invalid server version: %w", err)
	}
	if target.Note != "" && opts.Diagnostics != nil {
		fmt.Fprintf(opts.Diagnostics, "Warning: %s.\n", target.Note)
	}

	if opts.CheckDevDatabase != nil {
		if err := opts.CheckDevDatabase(ctx, fromSet, toSet); err != nil {
			return atlasreport.SchemaDiff{}, nil, err
		}
	}

	// Both sides are desired states here, so --dev-url is the only URL that can
	// limit the run to one schema.
	schemaScope, schemaScopeFlag := schemafile.ScopeFromURLs(opts.DevURL, "", "")
	resolveOpts := atlassource.ResolveOptions{
		Runtime:       opts.Runtime,
		DatabaseURL:   sourceDatabaseURL(opts.DevURL, fromSet, toSet),
		Dialect:       dialect,
		DialectSource: prepared.dialectSource,
		DevURL:        opts.DevURL,
		DevSource:     opts.devURLSource(),
		// A database on either side is compared live with the dev database
		// before the dev database is reset for the other side.
		Protected:           append(fromSet.DevProtected(), toSet.DevProtected()...),
		DevServerDisposable: opts.DevServerDisposable,
		SchemaScope:         schemaScope,
		SchemaScopeFlag:     schemaScopeFlag,
		RequestedSchemas:    opts.Schemas,
		UnrequestedSchemas:  opts.UnrequestedSchemas,
		// Both sides introspect exactly the schemas --schema asked for. Without
		// this the read is scoped to the connection default and the scope
		// projection below filters a universe that never contained the
		// requested schema, so the diff answers "synced" for a database it
		// never looked at.
		Schemas: opts.Schemas,
		// A database side refuses the views its read holds no definition of
		// as it becomes a desired schema, and one the run leaves out is not
		// the run's to refuse.
		Include: opts.Include,
		Exclude: opts.Exclude,
		// Two databases are compared as they are, a MySQL-family server as
		// the whole server, and so is a database beside a dev server, which
		// compares whole servers too (stokaro/ptah#3885). Beside a dev
		// database, a file or a directory is one database, and so is the
		// database side. With no dev URL at all, a --from server beside a file
		// is the whole server, as `schema compare` reads it: the comparison
		// runs on that server's connection, which compares its databases.
		ServerScope: (fromSet.Kind == atlassource.KindDatabase && toSet.Kind == atlassource.KindDatabase) ||
			isDevServer(opts.DevURL) || readsFromServerWithoutDev(opts.DevURL, fromSet),
		ConnectTimeout:            opts.ConnectTimeout,
		IgnoreUnknownHCLNames:     opts.IgnoreUnknownHCLNames,
		SQLTypeNames:              opts.SQLTypeNames,
		ReportIgnored:             opts.Diagnostics,
		Vars:                      opts.Vars,
		ValidateSchema:            opts.ValidateSchema,
		ValidateInspectedSchema:   opts.ValidateInspectedSchema,
		ValidateInspectedDatabase: LiveDatabaseValidator(opts.ValidateLiveObject),
		ValidateMigrationSource:   opts.ValidateMigrationSource,
		ValidateLocalSchemaSource: opts.ValidateLocalSchemaSource,
	}
	var compared schemacompare.Result
	err = withResolvedDiffSources(ctx, opts.Runtime, fromSet, toSet, resolveOpts,
		func(fromState, toState atlassource.State, conn *dbschema.DatabaseConnection) error {
			// The dev database is opened on every run that names one, unless
			// the caller set SkipUnusedDevURL, whether or not the comparison
			// needed it, so a --dev-url nothing answers on fails the run as it
			// does on the pinned community binary; see [devreach]. It is opened
			// once the sources are read and the refusals decided from them
			// alone are made, so those come first. Two documents compared as
			// written hold no other connection, so the server behind it also
			// answers what they are planned for, the character set defaults a
			// --from document's tables take there, and how it compares the
			// names the two documents hold; see [documentIdentifiers].
			server := func(ctx context.Context, desired *schemamodel.Database, current *catalog.Database) (schemacompare.Server, error) {
				document, err := documentServer(ctx, opts, dialect, fromSet, toSet,
					documentIdentifiers(dialect, toSet, desired, current, opts.Runtime))
				if err != nil {
					return schemacompare.Server{}, err
				}
				identifiers := document.IdentifierSemantics
				if conn == nil {
					if identifiers, err = databaseIdentifiers(ctx, dialect, toSet, resolveOpts, desired, current, opts.Runtime, identifiers); err != nil {
						return schemacompare.Server{}, err
					}
				}
				return schemacompare.Server{
					Capabilities: diffCapabilities(target, opts.ServerVersion, conn, document.Capabilities),
					PlannedFor:   offlinePlannedFor(opts.ServerVersion, conn, document.Capabilities),
					Facts: goschematodb.ServerFacts{
						CharsetDefaultCollations: document.CharsetDefaultCollations, CharsetAliases: document.CharsetAliases,
					},
					Identifiers: identifiers,
				}, nil
			}
			var diffErr error
			compared, diffErr = schemacompare.Compare(ctx, conn, fromState, toState, dialect,
				server, devServerSidesOf(opts.DevURL, fromSet, toSet), opts.comparison())
			return diffErr
		})
	if err != nil {
		return atlasreport.SchemaDiff{}, nil, err
	}
	// The plan is made once every source is released, so the dev database a
	// --from directory was replayed on is free to answer for the CHECKs the
	// plan writes.
	spellings, err := diffCheckSpellings(ctx, opts, dialect, toSet.Kind, compared.Desired, compared.Compared,
		resolveOpts.Protected)
	if err != nil {
		return atlasreport.SchemaDiff{}, nil, err
	}
	report, diff, err := compared.Plan(ctx, opts.comparison(), dialect, spellings)
	return report, diff, err
}

// diffCapabilities is the capability set a schema diff plans with.
//
// A --server-version pins it. Without one, a diff that holds a connection --
// the --from or --to database, or the dev database a file or directory is
// replayed on -- plans for that server, as schema apply and migrate diff plan
// for the server they connect to. Measured on PostgreSQL 18.6, planning for
// the dialect default refused a NOT ENFORCED CHECK as unavailable on the
// server that holds it, and reported a NOT NULL rename as unavailable too
// (stokaro/ptah#3910, stokaro/ptah#3936). Only a diff with no connection at
// all keeps the dialect default. Two documents compared as written hold no
// connection, and plan for the dev server instead; see
// [devreach.Server], which answers documentCaps.
//
// The statements a diff prints are run later, on a session the diff cannot
// name, so the set never holds the session's NO_BACKSLASH_ESCAPES; see
// [backslashmode.ForLater].
func diffCapabilities(
	target servertarget.Target,
	version string,
	conn *dbschema.DatabaseConnection,
	documentCaps capability.Capabilities,
) capability.Capabilities {
	switch {
	case version != "":
		return target.Capabilities
	case conn != nil:
		return backslashmode.ForLater(conn.Info().Capabilities)
	case documentCaps.Len() != 0:
		return backslashmode.ForLater(documentCaps)
	default:
		return target.Capabilities
	}
}

// offlinePlannedFor names the server a comparison that holds no connection
// and names no version plans for, as the remedy of a capability refusal says
// it: the server the dev database answered with where documentCaps holds its
// answer, and the default release line of the dialect otherwise. A run that
// names a version or holds a connection plans for that server, and the answer
// is empty.
func offlinePlannedFor(version string, conn *dbschema.DatabaseConnection, documentCaps capability.Capabilities) string {
	switch {
	case version != "" || conn != nil:
		return ""
	case documentCaps.Len() != 0:
		return "the server the dev database answered with"
	default:
		return "the default release line of its dialect"
	}
}

// documentIdentifiers asks a dev server how it compares the names a
// comparison of desired with current meets, on a dialect whose offline rules
// leave every name to the catalog ([offlinenames.Unanswered]), and is nil on
// every other dialect and where --to is a database, whose server answers
// ([databaseIdentifiers]).
//
// Two documents compared as written are compared offline, and on SQL Server
// the offline rules know nothing of the collation the documents are created
// under: `MixedCase` and `MIXEDCASE` may be one name, and a name with a
// non-ASCII rune may be any other. The dev server those documents are
// planned for answers that from its database collation, as a connected
// comparison asks its own server. Another dialect states rules that answer
// offline, and a dev server read there would also hand the comparison its
// default schema and search path, which a comparison of two documents does
// not take from a dev database.
func documentIdentifiers(
	dialect string,
	toSet atlassource.Set,
	desired *schemamodel.Database,
	current *catalog.Database,
	runtime schemaext.TargetResolver,
) devreach.Resolve {
	if !offlinenames.Unanswered(identifier.ForDialect(dialect)) || toSet.Kind == atlassource.KindDatabase {
		return nil
	}
	return func(ctx context.Context, conn *dbschema.DatabaseConnection) (identifier.Semantics, error) {
		return schemadiff.ResolveIdentifierSemantics(ctx, conn, desired, current, runtime)
	}
}

// documentServer opens the dev URL of a diff, unless
// [DiffOptions.SkipUnusedDevURL] is set, and answers, when the two sides are
// documents compared as written, which are planned for it, what the dev
// server can do, its session's character set facts and, where resolve is not
// nil, how it compares names. Otherwise it answers none. A --server-version
// pins the capabilities, not the facts.
//
// Where resolve is not nil, two documents are compared only under the names
// a connected server compares: the dev URL is opened even where
// SkipUnusedDevURL is set or a --server-version is given, and a URL that does
// not answer, or that names no database Ptah connects to, is the error. The
// rules the dialect states offline are an assumption about a collation
// nothing asked, and under a collation with contractions they pair names
// wrongly without a refusal: Hungarian_CI_AS reads `ccs` as `cscs`, so a
// plan that creates one routine and drops the other leaves neither.
func documentServer(
	ctx context.Context,
	opts DiffOptions,
	dialect string,
	fromSet, toSet atlassource.Set,
	resolve devreach.Resolve,
) (devreach.Facts, error) {
	documents := !materializesFrom(fromSet, toSet, opts.DevURL) && !holdsServerForComparison(fromSet, toSet)
	asksDevServer := opts.ServerVersion == "" && documents
	switch {
	case documents && resolve != nil:
		facts, err := devreach.ServerFacts(ctx, dialect, opts.urlNames(), opts.DevURL, opts.ConnectTimeout, resolve)
		if err != nil {
			return devreach.Facts{}, devAnswersNamesError(dialect, err)
		}
		if facts.IdentifierSemantics == nil {
			return devreach.Facts{}, devAnswersNamesError(dialect, fmt.Errorf(
				"Ptah connects to no database for %s when it compares two schema files", opts.devURLSource()))
		}
		if !asksDevServer {
			facts.Capabilities = capability.Capabilities{}
		}
		return facts, nil
	case !opts.SkipUnusedDevURL && documents:
		facts, err := devreach.ServerFacts(ctx, dialect, opts.urlNames(), opts.DevURL, opts.ConnectTimeout, resolve)
		if err != nil {
			return devreach.Facts{}, err
		}
		if !asksDevServer {
			facts.Capabilities = capability.Capabilities{}
		}
		return facts, nil
	case !opts.SkipUnusedDevURL:
		_, err := devreach.Server(ctx, dialect, opts.urlNames(), opts.DevURL, opts.ConnectTimeout)
		return devreach.Facts{}, err
	case asksDevServer:
		return devServerVersion(ctx, dialect, opts.urlNames(), opts.DevURL, opts.ConnectTimeout, opts.Diagnostics, resolve), nil
	}
	return devreach.Facts{}, nil
}

// devURLSource names [DiffOptions.DevURL] in an error the way the operator
// gave it: the dev database named in the project file where a native command
// took it from there ([DiffOptions.SkipUnusedDevURL]), and --dev-url, the
// flag or its variable, otherwise.
func (opts DiffOptions) devURLSource() urlname.Source {
	if opts.SkipUnusedDevURL {
		return urlname.ProjectDev()
	}
	return urlname.Flag("--dev-url")
}

// urlNames names the dev URL of a diff as [DiffOptions.devURLSource] does. A
// diff has no target URL, so its target keeps the default name.
func (opts DiffOptions) urlNames() urlname.Names {
	return urlname.Names{Dev: opts.devURLSource()}
}

// devAnswersNamesError says that two documents planned for dialect are
// compared only under the names a connected dev server compares. err names
// where the dev URL came from, as [DiffOptions.devURLSource] does, so this
// clause does not name it again.
func devAnswersNamesError(dialect string, err error) error {
	return fmt.Errorf("two schema files planned for %s are compared only under the names a connected server compares: %w",
		dialect, err)
}

// devServerVersion answers what the server behind devURL can do, its
// character set facts and, where resolve is not nil, how it compares names,
// for a diff of two documents whose dev URL is not checked
// ([DiffOptions.SkipUnusedDevURL]), or none where the dialect default and the
// descriptor's static facts stand. A URL that cannot be opened within
// devVersionTimeout answers nil, so the comparison runs as it does with no dev
// database, and a declaration the default cannot plan is refused by name
// there. That fallback is noted on diagnostics, when it is not nil, so an
// operator whose project-wide dev server is down learns the plan was not made
// for it; the run's outcome does not change. A dialect whose names only a
// server compares never falls back: [documentServer] opens its dev URL as one
// given for the run.
func devServerVersion(
	ctx context.Context,
	dialect string,
	names urlname.Names,
	devURL string,
	timeout time.Duration,
	diagnostics io.Writer,
	resolve devreach.Resolve,
) devreach.Facts {
	if timeout <= 0 || timeout > devVersionTimeout {
		timeout = devVersionTimeout
	}
	facts, err := devreach.ServerFacts(ctx, dialect, names, devURL, timeout, resolve)
	if err != nil {
		slog.Debug("could not open the dev URL for its server version; planning for the dialect default",
			"dialect", dialect, "error", err)
		if diagnostics != nil {
			fmt.Fprintf(diagnostics,
				"note: the dev database named in the project file did not answer; planning for the %s default capabilities\n",
				dialect)
		}
		return devreach.Facts{}
	}
	return facts
}

// devVersionTimeout bounds the one connection a diff of two documents makes to
// learn the version of a dev server it does not check, which nothing else in
// that diff waits for. A dev URL that is checked takes the run's connect
// timeout instead, as every other connection does, since a server slower than
// this to answer is no reason to refuse the run.
const devVersionTimeout = 5 * time.Second

// ErrDevURLRequired is returned by a diff whose sources are all local files and
// that has no dev database to load them into, so no source names the dialect.
var ErrDevURLRequired = errors.New("--dev-url is required for local schema file diffing")

// oneSchemaRead is a database side of a diff read at one schema of a database
// that may hold others: side is its flag, schema the schema it was read at,

// databaseIdentifiers asks the --to database how it compares every name both
// sides of a comparison of desired with current hold, where --to is a
// database, the diff holds no connection of its own and the dialect's offline
// rules leave every name to the catalog ([offlinenames.Unanswered]). Any other
// diff answers resolved, the dev server's answer where one was asked.
//
// The --to database is read on a connection the diff has released by then,
// and a SQL Server read records rules that cover none of its names, so it is
// opened again to answer for both sides: a --from document's names are ones
// the database does not hold. The plan turns the --from state into the --to
// one, and a schema file or a migration directory carries no collation, so
// the --to database's collation is the one that pairs the names.
func databaseIdentifiers(
	ctx context.Context,
	dialect string,
	toSet atlassource.Set,
	opts atlassource.ResolveOptions,
	desired *schemamodel.Database,
	current *catalog.Database,
	runtime schemaext.TargetResolver,
	resolved *identifier.Semantics,
) (*identifier.Semantics, error) {
	if toSet.Kind != atlassource.KindDatabase || !offlinenames.Unanswered(identifier.ForDialect(dialect)) {
		return resolved, nil
	}
	conn, release, err := toSet.Connect(ctx, opts)
	if err != nil {
		return nil, fmt.Errorf("load %s schema: %w", toSet.Flag, err)
	}
	defer release()
	semantics, err := schemadiff.ResolveIdentifierSemantics(ctx, conn, desired, current, runtime)
	if err != nil {
		return nil, fmt.Errorf("resolve identifiers on the %s database: %w", toSet.Flag, err)
	}
	return &semantics, nil
}

// Diff is DiffReportingChanges for the callers that render statements and
// nothing else.
//
// The two are one implementation on purpose. The rendered statements and the
// structural comparison are two readings of a single run, and a second
// comparison to produce the second reading is a second answer that can disagree
// with the first (stokaro/ptah#1229).
func Diff(ctx context.Context, opts DiffOptions) (atlasreport.SchemaDiff, error) {
	report, _, err := DiffReportingChanges(ctx, opts)
	return report, err
}

// withResolvedDiffSources resolves both sides and calls use with them. When
// the comparison has a server to ask, use runs while that server's connection
// is still open, and receives it.
//
// That is when --from is a database or a migration directory and --to is
// neither. The --from state is then what the server stored, and --to is what
// an author wrote, so the two spell a rewritten expression differently. The
// connection is the one --from was read on: its own database, or the session
// the directory was replayed on, before the replay's cleanup drops the schema.
// A docker:// dev server the replay provisioned serves the comparison too,
// because the comparison runs inside the replay.
//
// It is also when both sides are databases. Each then holds a server's
// spelling, but not necessarily the same one: PostgreSQL does not print a
// CHECK back in a form that reads back to itself. A history that wrote
// `x::text = ANY ((ARRAY['a'::varchar])::text[])`, which is how the server
// prints `x IN ('a')`, stores `x::text = ANY (ARRAY[('a'::varchar)::text])`,
// so the database the history built and the one the declaration built
// disagree as text about one constraint. Asked on the --from server, the --to
// spelling is rewritten the way the --from one was, which is what schema
// apply already does for the same two databases.
//
// --to is resolved inside that scope, after --from, which is the order
// [resolveDiffSources] keeps. It cannot need the held server: a --to
// directory takes the other branch, and so does a --from directory, whose
// replay resets the dev database a --to database may name. When --from is a
// file, there is no server behind it to ask (stokaro/ptah#3658).
func withResolvedDiffSources(
	ctx context.Context,
	service renderer.SchemaService,
	fromSet, toSet atlassource.Set,
	opts atlassource.ResolveOptions,
	use func(fromState, toState atlassource.State, conn *dbschema.DatabaseConnection) error,
) error {
	if materializesFrom(fromSet, toSet, opts.DevURL) {
		return withMaterializedFromSource(ctx, service, fromSet, toSet, opts, use)
	}
	if !holdsServerForComparison(fromSet, toSet) {
		fromState, toState, err := resolveDiffSources(ctx, fromSet, toSet, opts)
		if err != nil {
			return err
		}
		return use(fromState, toState, nil)
	}
	var useErr error
	err := fromSet.ResolveHolding(ctx, opts, func(fromState atlassource.State, conn *dbschema.DatabaseConnection) error {
		toState, err := resolveDiffSource(ctx, toSet, schemacompare.ComparedWith(opts, fromState))
		if err == nil {
			err = schemacompare.RefuseHiddenNames(fromState, toState)
		}
		if err != nil {
			useErr = err
			return nil
		}
		useErr = use(fromState, toState, conn)
		return nil
	})
	if err != nil {
		return fmt.Errorf("load %s schema: %w", fromSet.Flag, err)
	}
	return useErr
}

// materializesFrom reports whether a --from declaration -- a schema file, an
// external schema program or a remote schema -- is created on the dev database
// and read back before it is compared: when --to is a database or a migration
// directory, and a dev database is given.
//
// Read as written, such a --from is the author's text on the current side of
// the comparison, and a --to read from a server holds the server's spelling of
// every expression it rewrites. A file compared with the database its own SQL
// built planned its defaults, CHECKs and policies again (stokaro/ptah#3658).
// Materialized, the --from side is what the server holds too, and the two
// compare like with like. Atlas CE materializes a --from that is not a
// database the same way.
//
// A --to declaration keeps the --from declaration as written: two documents
// spell an expression the same way when they declare the same schema, and the
// comparison already folds key columns on both. Without a dev database there
// is nowhere to create the --from side, and it is compared as written.
func materializesFrom(fromSet, toSet atlassource.Set, devURL string) bool {
	return !readsServer(fromSet.Kind) && readsServer(toSet.Kind) && strings.TrimSpace(devURL) != ""
}

// withMaterializedFromSource is [withResolvedDiffSources] for a --from that
// [materializesFrom] creates on the dev database.
//
// The declaration is loaded and validated before the dev database is touched,
// so a source that does not load fails without a reset. What the dev database
// holds after the materialization is read back as the --from state, and the
// dev database is released before --to is resolved: a --to directory replays
// on the same dev database.
//
// The read-back keeps the document's coverage record. A document that records
// `ptah:not-described` for a kind makes no claim about it, and a catalog read
// would turn the dev database's answer for that kind into one.
func withMaterializedFromSource(
	ctx context.Context,
	service renderer.SchemaService,
	fromSet, toSet atlassource.Set,
	opts atlassource.ResolveOptions,
	use func(fromState, toState atlassource.State, conn *dbschema.DatabaseConnection) error,
) error {
	declared, err := resolveDiffSource(ctx, fromSet, opts)
	if err != nil {
		return err
	}
	// The strict live-catalog validation of a --to database finishes before the
	// dev database is reset, as [resolveDiffSources] keeps it for a replay.
	toState, toResolved, err := preResolveLiveDiffSource(ctx, toSet, opts)
	if err != nil {
		return err
	}
	fromState, err := materializedState(ctx, service, fromSet, declared, schemacompare.ComparedWith(opts, toState))
	if err != nil {
		return fmt.Errorf("load %s schema: %w", fromSet.Flag, err)
	}
	if !toResolved {
		toState, err = resolveDiffSource(ctx, toSet, schemacompare.ComparedWith(opts, fromState))
		if err != nil {
			return err
		}
	}
	if err := schemacompare.RefuseHiddenNames(fromState, toState); err != nil {
		return err
	}
	return use(fromState, toState, nil)
}

// materializedState creates a declared state on the dev database, reads it
// back and returns what was read, with the declaration's coverage record. A
// declaration loaded for another dialect than the dev server's is loaded
// again for the server's ([LoadedForAnotherDialect]).
func materializedState(
	ctx context.Context,
	service renderer.SchemaService,
	set atlassource.Set,
	declared atlassource.State,
	opts atlassource.ResolveOptions,
) (atlassource.State, error) {
	devURL, releaseDev, err := devdocker.Resolve(ctx, opts.DevURL, devdocker.Options{
		DeclaredDisposable: opts.DevServerDisposable,
	})
	if err != nil {
		return atlassource.State{}, err
	}
	defer releaseDev()
	// A dev server takes the declaration database by database, and the state
	// read back from it is the whole server.
	devConn, err := connectInspectSource(ctx, devURL, opts.ConnectTimeout, dbschema.ConnectToServer)
	if err != nil {
		return atlassource.State{}, fmt.Errorf("connect to %s: %w", opts.DevURLName(), err)
	}
	defer dbschema.CloseAndWarn(devConn)
	// The materialization resets the dev database before it creates the
	// declaration there.
	if err := devlock.EnsureDistinct(ctx, devConn, opts.Protected...); err != nil {
		return atlassource.State{}, err
	}
	if server := devConn.Info().Dialect; LoadedForAnotherDialect(opts.Dialect, server) {
		reload := opts
		reload.Dialect = server
		declared, err = resolveDiffSource(ctx, set, reload)
		if err != nil {
			return atlassource.State{}, err
		}
	}

	var state atlassource.State
	err = withMaterializedDevSchema(ctx, service, devConn, declared.Schema, opts.ReportIgnored,
		func(materialized *dbschema.DatabaseConnection, baseline devclean.Baseline) error {
			read, err := set.DevState(ctx, materialized, opts, baseline)
			if err != nil {
				return err
			}
			read.Environment = baseline.Environment()
			read.EnvironmentState = baseline.StartingPoint()
			read.DB.NotDescribed = declared.Schema.NotDescribed
			read.Schema.NotDescribed = declared.Schema.NotDescribed
			if opts.ValidateInspectedSchema != nil {
				if err := opts.ValidateInspectedSchema(read.Schema); err != nil {
					return err
				}
			}
			state = read
			return nil
		})
	if err != nil {
		return atlassource.State{}, err
	}
	return state, nil
}

// resetsDevDatabase reports whether a diff resets the dev database: it
// replays a migration directory there, or materializes a --from declaration
// there. Only then can a source that aliases the dev database lose its state.
func resetsDevDatabase(fromSet, toSet atlassource.Set, devURL string) bool {
	if strings.TrimSpace(devURL) == "" {
		return false
	}
	return fromSet.Kind == atlassource.KindMigrationDir ||
		toSet.Kind == atlassource.KindMigrationDir ||
		materializesFrom(fromSet, toSet, devURL)
}

// holdsServerForComparison reports whether --from has a server behind it and
// --to does not, or whether both sides are databases; see
// [withResolvedDiffSources].
func holdsServerForComparison(fromSet, toSet atlassource.Set) bool {
	if fromSet.Kind == atlassource.KindDatabase && toSet.Kind == atlassource.KindDatabase {
		return true
	}
	return readsServer(fromSet.Kind) && !readsServer(toSet.Kind)
}

// readsServer reports whether a source kind's state is read from a server,
// and therefore carries the server's spelling of what it holds.
func readsServer(kind atlassource.Kind) bool {
	return kind == atlassource.KindDatabase || kind == atlassource.KindMigrationDir
}

func resolveDiffSources(
	ctx context.Context,
	fromSet, toSet atlassource.Set,
	opts atlassource.ResolveOptions,
) (fromState, toState atlassource.State, err error) {
	// Strict live-catalog validation must finish before either side can replay
	// and reset the dev database. Full/default mode supplies a nil callback and
	// retains the established left-to-right resolution order.
	fromState, fromResolved, err := preResolveLiveDiffSource(ctx, fromSet, opts)
	if err != nil {
		return atlassource.State{}, atlassource.State{}, err
	}
	toState, toResolved, err := preResolveLiveDiffSource(ctx, toSet, schemacompare.ComparedWith(opts, fromState))
	if err != nil {
		return atlassource.State{}, atlassource.State{}, err
	}

	if !fromResolved {
		fromState, err = resolveDiffSource(ctx, fromSet, schemacompare.ComparedWith(opts, toState))
		if err != nil {
			return atlassource.State{}, atlassource.State{}, err
		}
	}
	if !toResolved {
		toState, err = resolveDiffSource(ctx, toSet, schemacompare.ComparedWith(opts, fromState))
		if err != nil {
			return atlassource.State{}, atlassource.State{}, err
		}
	}
	if err := schemacompare.RefuseHiddenNames(fromState, toState); err != nil {
		return atlassource.State{}, atlassource.State{}, err
	}
	return fromState, toState, nil
}

func preResolveLiveDiffSource(
	ctx context.Context,
	set atlassource.Set,
	opts atlassource.ResolveOptions,
) (atlassource.State, bool, error) {
	if opts.ValidateInspectedDatabase == nil || set.Kind != atlassource.KindDatabase {
		return atlassource.State{}, false, nil
	}
	state, err := resolveDiffSource(ctx, set, opts)
	return state, true, err
}

func resolveDiffSource(
	ctx context.Context,
	set atlassource.Set,
	opts atlassource.ResolveOptions,
) (atlassource.State, error) {
	state, err := set.Resolve(ctx, opts)
	if err != nil {
		return atlassource.State{}, fmt.Errorf("load %s schema: %w", set.Flag, err)
	}
	return state, nil
}

type preparedDiffSources struct {
	from          atlassource.Set
	to            atlassource.Set
	dialect       string
	dialectSource urlname.Source
}

func prepareDiffSources(ctx context.Context, opts DiffOptions) (preparedDiffSources, error) {
	fromSet, err := atlassource.ClassifySet("--from", opts.FromURLs, opts.ProjectEnv, dbschema.NativeSources(ctx))
	if err != nil {
		return preparedDiffSources{}, err
	}
	toSet, err := atlassource.ClassifySet("--to", opts.ToURLs, opts.ProjectEnv, dbschema.NativeSources(ctx))
	if err != nil {
		return preparedDiffSources{}, err
	}
	fromSet, toSet = fromSet.ReadOn(opts.FromHeld), toSet.ReadOn(opts.ToHeld)
	if opts.ToReplaysMigrations {
		toSet = toSet.BuiltByCaller()
	}
	if err := fromSet.EnsureDevDatabase(opts.DevURL); err != nil {
		return preparedDiffSources{}, err
	}
	if err := toSet.EnsureDevDatabase(opts.DevURL); err != nil {
		return preparedDiffSources{}, err
	}
	// A diff that resets the dev database refuses a database source the dev
	// URL also names, before anything is opened. Measured on master with
	// `--from file://migrations --to $DB --dev-url $DB`: the replay's reset
	// dropped every table in the --to database, and the diff then planned to
	// create them again. Atlas CE refuses the same argv with `connected
	// database is not clean`.
	if resetsDevDatabase(fromSet, toSet, opts.DevURL) {
		if err := fromSet.EnsureDevIsolation(ctx, opts.DevURL); err != nil {
			return preparedDiffSources{}, err
		}
		if err := toSet.EnsureDevIsolation(ctx, opts.DevURL); err != nil {
			return preparedDiffSources{}, err
		}
	}
	// Validate both local sides before resolving either one. In particular, a
	// refused --to must not be preceded by opening a database-backed --from.
	if err := fromSet.ValidateLocalSchemaSources(opts.ValidateLocalSchemaSource); err != nil {
		return preparedDiffSources{}, fmt.Errorf("load --from schema: %w", err)
	}
	if err := toSet.ValidateLocalSchemaSources(opts.ValidateLocalSchemaSource); err != nil {
		return preparedDiffSources{}, fmt.Errorf("load --to schema: %w", err)
	}
	fromSet, err = fromSet.PrepareMigrationSource(opts.ValidateMigrationSource)
	if err != nil {
		return preparedDiffSources{}, fmt.Errorf("load --from schema: %w", err)
	}
	toSet, err = toSet.PrepareMigrationSource(opts.ValidateMigrationSource)
	if err != nil {
		return preparedDiffSources{}, fmt.Errorf("load --to schema: %w", err)
	}
	if opts.SkipUnusedDevURL {
		// A dev URL given for the run is refused in the pinned community
		// binary's words, which name no source; one the project file names
		// says so, since the operator did not type it.
		if _, err := providerurl.Dialect(ctx, opts.DevURL); err != nil {
			return preparedDiffSources{}, fmt.Errorf("%s: %w", opts.devURLSource(), err)
		}
	}
	dialect, dialectSource, err := atlassource.PinDialect(ctx, opts.DevURL, opts.devURLSource(), fromSet, toSet)
	if err != nil {
		return preparedDiffSources{}, err
	}
	if dialect == "" {
		return preparedDiffSources{}, ErrDevURLRequired
	}
	return preparedDiffSources{
		from:          fromSet,
		to:            toSet,
		dialect:       dialect,
		dialectSource: dialectSource,
	}, nil
}

// readsFromServerWithoutDev reports a --from database with no dev URL beside
// it, which a MySQL-family URL naming no database reaches as the whole server.
//
// A --to server beside a --from file is left out. The comparison is driven by
// the --from side, and a file there is compared as text rather than read on a
// server, so its databases would not be compared with the server's: measured
// on MySQL 8.4, such a diff dropped the tables of a database the server lacks
// and kept the database. A dev server is what reads that file as a server.
func readsFromServerWithoutDev(devURL string, from atlassource.Set) bool {
	return strings.TrimSpace(devURL) == "" && from.Kind == atlassource.KindDatabase
}

// A live side identifies the database the other side describes. When both
// sides are files, only an explicit dev URL supplies that context.
func sourceDatabaseURL(devURL string, sets ...atlassource.Set) string {
	for _, set := range sets {
		if set.Kind == atlassource.KindDatabase && len(set.Sources) == 1 {
			return set.Sources[0].Raw
		}
	}
	return devURL
}

func (opts DiffOptions) comparison() schemacompare.Options {
	return schemacompare.Options{
		DevSource:              opts.devURLSource().String(),
		Runtime:                opts.Runtime,
		ChangeComments:         opts.ChangeComments,
		Shape:                  opts.Shape,
		DevURL:                 opts.DevURL,
		Exclude:                opts.Exclude,
		ExcludeSources:         opts.ExcludeSources,
		HistoryTables:          opts.HistoryTables,
		RefuseUnmatchedExclude: opts.RefuseUnmatchedExclude,
		Schemas:                opts.Schemas,
		Include:                opts.Include,
		IncludeSource:          opts.IncludeSource,
		Policy:                 opts.Policy,
		ShowRefusedChanges:     opts.ShowRefusedChanges,
		Diagnostics:            opts.Diagnostics,
		ReportDenies:           opts.ReportDenies,
		NoteOneSchemaReads:     opts.NoteOneSchemaReads,
		ServerVersionFlag:      opts.ServerVersionFlag,
		OmitNullBackfill:       opts.OmitNullBackfill,
		ToReplaysMigrations:    opts.ToReplaysMigrations,
	}
}
