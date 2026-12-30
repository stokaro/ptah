package atlasschema

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"ptah.run/internal/schemastate"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemavalidation"
	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/feature/pgextension"
	"ptah.run/internal/atlaschange"
	"ptah.run/internal/atlascheckform"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/backslashmode"
	"ptah.run/internal/clickhouserbac"
	"ptah.run/internal/concurrentindex"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/definer"
	"ptah.run/internal/devclean"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/devlock"
	"ptah.run/internal/devreach"
	"ptah.run/internal/enumrebuild"
	"ptah.run/internal/invalidindex"
	"ptah.run/internal/offlinenames"
	"ptah.run/internal/omissionnote"
	"ptah.run/internal/pgsystemschema"
	"ptah.run/internal/planstyle"
	"ptah.run/internal/providerurl"
	"ptah.run/internal/readscope"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/routineloss"
	"ptah.run/internal/rundiag"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/schemamode"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/schemaremoval"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/schemaselection"
	"ptah.run/internal/schemavalidate"
	"ptah.run/internal/servertarget"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/internal/sqlschema"
	"ptah.run/internal/tablelookup"
	"ptah.run/internal/undecidednote"
	"ptah.run/internal/unmodelednote"
	"ptah.run/internal/unreadtables"
	"ptah.run/internal/urlname"
	"ptah.run/internal/valuecontext"
	"ptah.run/internal/viewrename"
	"ptah.run/migration/planner"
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
	var compared comparedDiff
	err = withResolvedDiffSources(ctx, opts.Runtime, fromSet, toSet, resolveOpts,
		func(fromState, toState atlassource.State, conn *dbschema.DatabaseConnection) error {
			// A side read from the dev database holds that database's own
			// extensions and publications, which neither source declared,
			// and the starting point a docker block gave it.
			fromState, toState = fromState.WithoutEnvironment(toState.Holds()),
				toState.WithoutEnvironment(fromState.Holds())
			originalFrom := fromState
			var err error
			fromState, err = fromState.WithoutStartingPoint(ctx, toState, dialect, opts.Runtime)
			if err != nil {
				return err
			}
			toState, err = toState.WithoutStartingPoint(ctx, originalFrom, dialect, opts.Runtime)
			if err != nil {
				return err
			}
			fromState, toState, err = moveToFromContext(ctx, opts.Runtime, dialect, fromState, toState)
			if err != nil {
				return err
			}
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
			server := func(ctx context.Context, desired *schemamodel.Database, current *catalog.Database) (diffServer, error) {
				document, err := documentServer(ctx, opts, dialect, fromSet, toSet,
					documentIdentifiers(dialect, toSet, desired, current, opts.Runtime))
				if err != nil {
					return diffServer{}, err
				}
				identifiers := document.IdentifierSemantics
				if conn == nil {
					if identifiers, err = databaseIdentifiers(ctx, dialect, toSet, resolveOpts, desired, current, opts.Runtime, identifiers); err != nil {
						return diffServer{}, err
					}
				}
				return diffServer{
					capabilities: diffCapabilities(target, opts.ServerVersion, conn, document.Capabilities),
					plannedFor:   offlinePlannedFor(opts.ServerVersion, conn, document.Capabilities),
					facts: goschematodb.ServerFacts{
						CharsetDefaultCollations: document.CharsetDefaultCollations, CharsetAliases: document.CharsetAliases,
					},
					identifiers: identifiers,
				}, nil
			}
			var diffErr error
			compared, diffErr = diffResolvedStates(ctx, conn, fromState, toState, dialect,
				server, devServerSidesOf(opts.DevURL, fromSet, toSet), opts)
			return diffErr
		})
	if err != nil {
		return atlasreport.SchemaDiff{}, nil, err
	}
	// The plan is made once every source is released, so the dev database a
	// --from directory was replayed on is free to answer for the CHECKs the
	// plan writes.
	spellings, err := diffCheckSpellings(ctx, opts, dialect, toSet.Kind, compared.desired, compared.compared,
		resolveOpts.Protected)
	if err != nil {
		return atlasreport.SchemaDiff{}, nil, err
	}
	report, diff, err := compared.plan(ctx, opts, dialect, spellings)
	return report, diff, err
}

// moveToFromContext moves the desired values of a --to side read from a
// database to the context of the database the --from side was read from: the
// --from database, or the dev database a --from file or directory was created
// on. An executable provider binds every value it reads to the database it
// read (ADR 0046), and refuses a comparison that holds values bound to two
// databases. The values move as a rehearsal moves the target's (ADR 0086);
// where [valuecontext.Move] moves nothing, or either side is no read, the
// states come back as they are. A --to file is bound to the database the diff
// names already; see [sourceDatabaseURL]. The --to state is the diff's own, so
// its values are replaced in place.
//
// When a side that moved was read in a dev realm, both sides leave out the
// permissions on the database root, as a rehearsal's baseline does; see
// [devclean.WithoutDatabaseGrants].
func moveToFromContext(
	ctx context.Context, runtime engine.SchemaRuntime, dialect string, fromState, toState atlassource.State,
) (from, to atlassource.State, err error) {
	if fromState.Address == "" || toState.Address == "" || toState.Schema == nil {
		return fromState, toState, nil
	}
	moved, err := valuecontext.Move(ctx, runtime, dialect, toState.Address, fromState.Address, toState.Schema)
	if err != nil {
		return fromState, toState, fmt.Errorf("bind the --to schema to the --from database: %w", err)
	}
	if !moved {
		return fromState, toState, nil
	}
	realm, err := readsADevRealm(ctx, runtime, dialect, fromState.Address, toState.Address)
	if err != nil {
		return fromState, toState, err
	}
	if realm {
		fromState.DB, toState.Schema = devclean.WithoutDatabaseGrants(fromState.DB, toState.Schema)
	}
	return fromState, toState, nil
}

// readsADevRealm reports whether any of addresses names a dev realm: a context
// whose database is not the root its authored references are read against, as
// [namesDevRealm] reads a connection's.
func readsADevRealm(ctx context.Context, contexts schemaext.DatabaseContextResolver, dialect string, addresses ...string) (bool, error) {
	for _, address := range addresses {
		bound, err := contexts.ResolveDatabaseContext(ctx, schemaext.DatabaseContextRequest{Target: dialect, Address: address})
		if err != nil {
			return false, err
		}
		if !bound.IsZero() && bound.Database != bound.SourceDatabase {
			return true, nil
		}
	}
	return false, nil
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

// diffServer is what a schema diff plans for: the capability set, the
// character set facts a --from document is projected with, and how the dev
// server compares the names of two documents, nil where it was not asked.
// plannedFor names the server the set describes where the run names no
// version and holds no connection, as [offlinePlannedFor] says it, and is
// empty otherwise.
type diffServer struct {
	capabilities capability.Capabilities
	plannedFor   string
	facts        goschematodb.ServerFacts
	identifiers  *identifier.Semantics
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

// offlineCapabilityRefusal adds to err, a comparison's failure, the way to
// plan for another server, where err refuses a declaration for a capability
// the target lacks and the run could have named that server: plannedFor names
// the server it planned for (see [offlinePlannedFor]), and its surface has a
// flag for a version. Every other error comes back as it is. The refusal
// stays reachable through errors.Is and errors.As.
func offlineCapabilityRefusal(err error, opts DiffOptions, plannedFor string) error {
	capErr, refused := errors.AsType[*ptaherr.CapabilityError](err)
	if !refused || plannedFor == "" || opts.ServerVersionFlag == "" ||
		!slices.Contains(capability.All(), capability.Capability(capErr.Feature)) {
		return err
	}
	return fmt.Errorf("%w; the run plans for %s, and %s names the version of another server to plan for",
		err, plannedFor, opts.ServerVersionFlag)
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

// checkDiffSelections settles what the selectors of a comparison matched,
// once both sides are scoped and before the dev database root is set or
// anything is compared.
//
// One empty side is how a create or a drop looks. An --include selection that
// matched neither side cannot answer the requested comparison, so it fails
// instead of reporting a false synced result to CI.
//
// An exclude selector that matched nothing on either side gets the same
// split: diff previews rather than executes, so it keeps its exit status and
// says on Diagnostics that the selector protected nothing, while a caller that
// executes the plan sets [DiffOptions.RefuseUnmatchedExclude] and receives the
// [atlasfilter.UnmatchedExcludeError] instead.
func checkDiffSelections(fromErr, toErr error, fromReport, toReport atlasfilter.ExcludeReport, opts DiffOptions) error {
	if emptySelection(fromErr) && emptySelection(toErr) {
		return fromErr
	}
	unmatched := opts.ExcludeSources.Written(atlasfilter.UnmatchedAcrossStates(fromReport, toReport))
	stored := atlasfilter.StoredSpellings(fromReport, toReport)
	if opts.RefuseUnmatchedExclude && len(unmatched) > 0 {
		return &atlasfilter.UnmatchedExcludeError{Selectors: unmatched, Sources: opts.ExcludeSources, Stored: stored}
	}
	reportUnmatchedExclude(opts.Diagnostics, unmatched, opts.ExcludeSources, stored)
	return nil
}

// replaysCurrent reports whether the --from side of a comparison through
// conn is a migration directory replayed on the dev database rather than a
// read of a database. Its account and definers are the replay's, not those of
// the database a plan is applied to.
func replaysCurrent(conn *dbschema.DatabaseConnection, fromState atlassource.State) bool {
	return conn != nil && fromState.Kind != atlassource.KindDatabase
}

// scopedDiffSides prepares the two resolved sides for scoping: both are
// narrowed on a dev server, the one-database rule reads the narrowed sides, the
// documents' unqualified names are placed, and the constraint owners and
// indexes of each document are checked before selection can hide them.
func scopedDiffSides(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	resolver schemaext.TargetResolver,
	fromState, toState atlassource.State,
	dialect string,
	sides devServerSides,
	devSource, devURL string,
) (from, to atlassource.State, err error) {
	// The dev-server scope comes first: it refuses what CE refuses on a dev
	// server, in CE's words, and narrows a one-schema document to the one
	// database. The one-database rule then reads the narrowed sides.
	fromState, toState, err = scopeOnDevServer(fromState, toState, sides)
	if err != nil {
		return atlassource.State{}, atlassource.State{}, err
	}
	if err := validateResolvedDiffScope(fromState, toState, dialect); err != nil {
		return atlassource.State{}, atlassource.State{}, err
	}
	toState, err = placeToScope(fromState, toState, dialect)
	if err != nil {
		return atlassource.State{}, atlassource.State{}, err
	}
	fromState, toState, err = placeDiffDocuments(ctx, conn, fromState, toState, dialect, devSource, devURL)
	if err != nil {
		return atlassource.State{}, atlassource.State{}, err
	}
	defaultSchema, _ := diffPatternScope(dialect, fromState, toState)
	if fromState.DB == nil && toState.DB == nil {
		if pinnedSchema, pinned := schemaselection.URLScope(devURL); pinned {
			defaultSchema = pinnedSchema
		}
	}
	names := tablelookup.ScopeOf(dialect, defaultSchema)
	for _, read := range []atlassource.State{toState, fromState} {
		if read.IdentifierSemantics != nil {
			names = tablelookup.SessionScopeOf(dialect, *read.IdentifierSemantics).In(defaultSchema)
		}
	}
	for _, state := range []*atlassource.State{&fromState, &toState} {
		if state.DB != nil {
			continue
		}
		state.Schema, err = schemaprep.PrepareTableReferences(state.Schema, names)
		if err != nil {
			return atlassource.State{}, atlassource.State{}, fmt.Errorf("compare schemas: %w", err)
		}
	}
	if err := refuseDocumentColumnReferenceProblems(resolver, dialect, fromState, toState); err != nil {
		return atlassource.State{}, atlassource.State{}, err
	}
	return fromState, toState, nil
}

// refuseDocumentColumnReferenceProblems checks declared indexes and keys on
// each file side, before selection. Database and replay sources have already
// been checked by the server.
func refuseDocumentColumnReferenceProblems(resolver schemaext.TargetResolver, dialect string, sides ...atlassource.State) error {
	for _, side := range sides {
		if side.DB != nil {
			continue
		}
		problems, err := schemavalidate.CollectTargetColumnReferenceProblems(resolver, side.Schema, dialect)
		if err != nil {
			return err
		}
		if len(problems) != 0 {
			return errors.New(problems[0].String())
		}
	}
	return nil
}

// diffNameFolding is how the servers of a diff's sides compare database and
// table names, for its selectors to meet names by; see
// [atlasfilter.Scope.NameFolding]. A side read from a database or replayed on
// a dev database states its server's folding. The sides fold names when one
// of them folds and every other such side does too; a side read from a
// document says nothing, and a server that keeps names apart by case keeps
// the selectors exact on both sides.
func diffNameFolding(sides ...atlassource.State) catalog.NameFolding {
	folding := catalog.NameFoldingUnknown
	for _, side := range sides {
		switch side.NameFolding {
		case catalog.NameFoldingFolds:
			folding = catalog.NameFoldingFolds
		case catalog.NameFoldingExact:
			return catalog.NameFoldingExact
		}
	}
	return folding
}

// requireDiffDatabases is [requireServerDatabases] for a diff whose --from side
// is a whole server.
func requireDiffDatabases(fromState, toState atlassource.State, scope atlasfilter.Scope) error {
	if !fromState.WholeServer {
		return nil
	}
	return requireServerDatabases(toState.Schema, scope)
}

// selectionOfDiff is the scope both sides of a diff are filtered by, captured
// over the two of them.
func selectionOfDiff(ctx context.Context, sides diffSides, dialect string, opts DiffOptions) (atlasfilter.Scope, error) {
	from, to := sides.from, sides.to
	scope := atlasfilter.Scope{
		Schemas:        sides.schemas,
		Include:        opts.Include,
		IncludeSource:  opts.IncludeSource,
		Exclude:        opts.Exclude,
		ExcludeSources: opts.ExcludeSources,
		Selections:     opts.Runtime.Selections(),
		Dialect:        dialect,
		NameFolding:    diffNameFolding(from, to),
	}
	scope.DefaultSchema, scope.RealmRelativePatterns = diffPatternScope(dialect, from, to)
	scope.DevSchema = diffDevSchema(from, to)
	var err error
	scope.Bindings, err = scopeBindings(ctx, opts.Runtime, dialect, sides.identifiers, scope, generatedSide(from.Schema), databaseSide(from.DB),
		generatedSide(to.Schema), databaseSide(to.DB))
	if err != nil {
		return atlasfilter.Scope{}, err
	}
	if scope.ForeignKeyIndexes, err = scopeForeignKeyIndexes(opts.Runtime, dialect); err != nil {
		return atlasfilter.Scope{}, err
	}
	return scope, requireDiffDatabases(from, to, scope)
}

// diffResolvedStates is the part of a schema diff that runs once both sides
// are resolved: scoping, the refusals, the comparison and the plan.
//
// conn is the connection the --from side was read on, while it is still open,
// or nil when the --from side is not a database or a replayed migration
// directory. With it, the comparison asks that server how it spells each
// expression the --to side declares; without it, the two are compared as
// text. See [withResolvedDiffSources] for when it is held.
func diffResolvedStates(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	fromState, toState atlassource.State,
	dialect string,
	resolveServer func(context.Context, *schemamodel.Database, *catalog.Database) (diffServer, error),
	sides devServerSides,
	opts DiffOptions,
) (comparedDiff, error) {
	opts.Policy = opts.Policy.ForDialect(dialect)
	prepared, err := preparedDiffSides(ctx, conn, fromState, toState, dialect, sides, opts)
	if err != nil {
		return comparedDiff{}, err
	}
	fromState, toState = prepared.from, prepared.to

	scope, err := selectionOfDiff(ctx, prepared, dialect, opts)
	if err != nil {
		return comparedDiff{}, err
	}
	fromSide, toSide := scopeDiffStates(ctx, fromState, toState, scope, dialect, opts.Runtime)
	if err := cmp.Or(fromSide.err, toSide.err); err != nil {
		return comparedDiff{}, err
	}
	fromSide, toSide, err = withoutDiffHistory(fromState, toState, fromSide, toSide, dialect, opts)
	if err != nil {
		return comparedDiff{}, err
	}
	from, fromReport, fromErr := fromSide.schema, fromSide.report, fromSide.selectionErr
	to, toReport, toErr := toSide.schema, toSide.report, toSide.selectionErr
	applyExtensionSupportCoverage(to, fromSide.selection, toSide.selection)
	fromSide, baselineErr := withDocumentBaseline(fromState, fromSide, dialect)
	if baselineErr != nil {
		return comparedDiff{}, baselineErr
	}
	if err := checkDiffSelections(fromErr, toErr, fromReport, toReport, opts); err != nil {
		return comparedDiff{}, err
	}

	if err := setDiffRoot(ctx, dialect, opts.DevURL, fromSide.database, opts.Runtime); err != nil {
		return comparedDiff{}, err
	}
	// A comparison on a held connection runs the SQLite virtual-table guard
	// itself, and the guard reads the drop policy from here; see
	// [DiffPolicy.CompareOptions]. schema apply sets the same fields.
	compareOpts := opts.Policy.CompareOptions()
	if err := opts.Policy.RequestReorder(compareOpts); err != nil {
		return comparedDiff{}, err
	}
	compareOpts.Dialect = dialect
	// Two whole MySQL-family servers are compared database by database too,
	// as the pinned community binary v1.3.0 compares them: measured on MySQL
	// 8.4.11 and MariaDB 11.8.9, `schema diff` between two servers plans
	// CREATE DATABASE and DROP DATABASE (stokaro/ptah#3789).
	compareOpts.ServerSchemas = comparesTwoServers(fromState, toState)
	compareOpts.DesiredGrantsComplete = desiredGrantsComplete(toState, opts)
	compareOpts.DesiredOrigin, compareOpts.CurrentOrigin = stateOrigin(toState), stateOrigin(fromState)
	compareOpts.DesiredReadGrants = desiredReadGrants(toState, opts)

	// Offline comparisons have no live target metadata, so this adapter applies
	// the target validation that the connected comparison performs.
	// A SQLite virtual table on the --from side is an object --to cannot
	// declare, so comparing them plans a DROP nobody asked for
	// (stokaro/ptah#1028).
	//
	// It gets the same diff policy that filters the diff below, because the
	// refusal is a claim about a statement and a skipped drop deletes that
	// statement before it is rendered.
	virtualPolicy := opts.Policy.virtualTablePolicy()
	if err := sqlitevirtual.ValidateComparison(dialect, to, fromSide.database, virtualPolicy); err != nil {
		return comparedDiff{}, err
	}

	if err := validateClickHouseRBAC(dialect, to, fromSide.database); err != nil {
		return comparedDiff{}, err
	}
	server, fromSide, err := plannedServer(ctx, resolveServer, to, fromSide, fromState, dialect, opts.Runtime)
	if err != nil {
		return comparedDiff{}, err
	}
	capabilities := server.capabilities
	unvalidated, err := validateDiffDeclarations(
		ctx, conn, opts.Runtime, fromState, toState, to, fromSide.database, dialect, capabilities, server.identifiers,
	)
	if err != nil {
		return comparedDiff{}, err
	}

	// Both documents and live reads may carry knowledge limits. Preserve them
	// beside the established changes; silence cannot establish agreement.
	withSecretRotation(compareOpts, opts.Policy)
	if conn == nil {
		compareOpts.IdentifierSemantics = offlineDiffSemantics(toState, server.identifiers)
	}
	compareOpts.ReplayedCurrent = replaysCurrent(conn, fromState)
	// The comparison plans for the server validation and rendering plan for;
	// see [diffCapabilities]. A comparison on conn reads the connection's
	// capabilities instead.
	compared, undecided, err := compareDiffSides(ctx, conn, to, fromSide.database, compareOpts, capabilities, opts.Runtime)
	if err != nil {
		return comparedDiff{}, offlineCapabilityRefusal(err, opts, server.plannedFor)
	}
	// A held connection's comparison records the check it went without
	// itself; see [schemadiff.ValidateDesiredSchema].
	if unvalidated != "" {
		compared.UnvalidatedTarget = unvalidated
	}
	// A database the diff policy keeps has no drop for the selection to block.
	planned, _ := ApplyDiffPolicy(compared, opts.Policy, dialect)
	if err := reportDiffNotes(ctx, opts.Diagnostics, undecided, planned); err != nil {
		return comparedDiff{}, err
	}
	if compareOpts.ReplayedCurrent {
		definer.WarnUnnamedViews(opts.Diagnostics, compared, dialect)
	}
	// Neither side's objects of a kind Ptah does not model reach the comparison,
	// so a report that the two match says nothing about them. Each side is the
	// scoped one, so an object the selection left out is not named.
	unmodelednote.Report(ctx, opts.Diagnostics, "--from", fromSide.database)
	unmodelednote.Report(ctx, opts.Diagnostics, "--to", toSide.database)
	// A feature object --from holds that --to does not manage gets no
	// statement either, and is named for the same reason.
	reportSkipped(opts.Diagnostics, compared.SkippedFeatures)
	reportUnmanaged(opts.Diagnostics, compared, opts.ReportDenies)
	invalidindex.ReportReplaced(opts.Diagnostics, compared.InvalidIndexesReplaced)
	ReportUnvalidated(opts.Diagnostics, compared.UnvalidatedTarget)
	ReportUndecidedExpressions(opts.Diagnostics, compared.UndecidedExpressions)
	unreadtables.ReportDeclared(opts.Diagnostics, compared.KeptTablesDeclared)
	viewrename.Report(opts.Diagnostics, compared, dialect)
	routineloss.Report(opts.Diagnostics, compared, dialect)
	diff, err := reviewedDiff(opts, dialect, compared, to, fromSide.database, virtualPolicy, capabilities, fromState, toState)
	if err != nil {
		return comparedDiff{}, err
	}
	concurrency := concurrentindex.Policy{Create: opts.Policy.ConcurrentIndexCreate, Drop: opts.Policy.ConcurrentIndexDrop}
	drops, policyErr := concurrency.ResolveForTarget(diff, to, fromSide.database, dialect, capabilities)
	if policyErr != nil {
		return comparedDiff{}, policyErr
	}
	return comparedDiff{
		compared: compared,
		diff:     diff,
		desired:  to,
		planOptions: planext.Options{
			Capabilities:         capabilities,
			ConcurrentIndexes:    opts.Policy.ConcurrentIndexCreate,
			OnlineAlter:          opts.Policy.OnlineAlter,
			NotNullLockSafe:      opts.Policy.NotNullLockSafe,
			MaterializedLockSafe: opts.Policy.MaterializedLockSafe,
			Clauses:              opts.Policy.Clauses,

			ConcurrentIndexDropRefs: drops,
			ConcurrentIndexRefs: declaredConcurrentIndexRefs(
				opts.Policy, diff, to, fromSide.database, dialect, capabilities,
			),
			OmitNullBackfill:    opts.OmitNullBackfill,
			AllowTableRebuild:   opts.Policy.AllowsTableRebuild(dialect),
			TableRebuildRequest: opts.Policy.TableRebuildRequest,
			RecreateMovedTables: opts.Policy.RecreateMovedTables,
			MovedTablesRequest:  opts.Policy.MovedTablesRequest,
			SkipCheckScan:       opts.Policy.SkipCheckScan,
			SkipChangeKinds:     opts.Policy.SkipChangeKinds,
			Statements:          planstyle.Statements,
			Shape:               opts.Shape,
		},
		report: atlasreport.SchemaDiffOptions{
			Dialect: dialect, From: from, To: to,
			Limits: diffComparisonLimits(fromState, toState, fromSide.database, toSide.database),
		},
	}, nil
}

// comparedDiff is a schema diff compared and not yet planned: the comparison,
// the comparison with the diff policy applied, the --to declaration it was
// made against, and what the plan and the report are made with.
type comparedDiff struct {
	compared, diff *difftypes.SchemaDiff
	desired        *schemamodel.Database
	planOptions    planext.Options
	report         atlasreport.SchemaDiffOptions
}

// plan plans the diff, each CHECK it adds written as spellings say, and
// returns the report with the diff the policy left.
func (d comparedDiff) plan(
	ctx context.Context,
	opts DiffOptions,
	dialect string,
	spellings atlascheckform.Spellings,
) (atlasreport.SchemaDiff, *difftypes.SchemaDiff, error) {
	respelled := *d.compared
	spellings.Respell(&respelled)
	changes, explaining, err := plannedDiffChanges(ctx, opts, &respelled, d.diff, dialect, d.planOptions)
	if err != nil {
		return atlasreport.SchemaDiff{}, nil, err
	}
	report := d.report
	report.Changes, report.ExplainingLines = changes, explaining
	return atlasreport.NewSchemaDiff(report), d.diff, nil
}

// diffComparisonLimits names the source coverage a SQL diff cannot infer from
// an empty plan. A whole-server MySQL-family read sees the databases visible
// to its account; a refused role read cannot compare grants even when neither
// side declares a role. Neither limitation is a schema change.
func diffComparisonLimits(fromState, toState atlassource.State, from, to *catalog.Database) []atlasreport.SchemaDiffLimit {
	var limits []atlasreport.SchemaDiffLimit
	for _, side := range []struct {
		name  string
		state atlassource.State
		read  *catalog.Database
	}{
		{name: "--from", state: fromState, read: from},
		{name: "--to", state: toState, read: to},
	} {
		if side.state.DB == nil || side.read == nil {
			continue
		}
		if _, limited := side.read.NotDescribed.Limit(coverage.Role); limited {
			limits = append(limits, atlasreport.SchemaDiffLimit{
				Side: side.name, Kind: "roles and grants", Reason: "the source did not describe this kind",
			})
		}
		if side.state.WholeServer {
			limits = append(limits, atlasreport.SchemaDiffLimit{
				Side: side.name, Kind: "database list", Reason: "only databases visible to the connected account were read",
			})
		}
	}
	return limits
}

// oneSchemaRead is a database side of a diff read at one schema of a database
// that may hold others: side is its flag, schema the schema it was read at,

// reviewedDiff checks compared, the comparison of the desired state with
// current, before it is planned, and returns it with opts.Policy applied.
//
// The planned-change half of target validation applies to offline
// comparisons as well: a table both sides name and describe differently is
// rebuilt by the SQLite planner, which destroys a module's storage as surely
// as a drop (stokaro/ptah#1028). A database side read at one schema is noted,
// and refused where a key leaves that schema
// ([refuseReferencesBeyondOneSchemaReads]). The drops a schema mode leaves
// undecided are refused as well ([schemamode.RefuseDrops]).
func reviewedDiff(
	opts DiffOptions,
	dialect string,
	compared *difftypes.SchemaDiff,
	desired *schemamodel.Database,
	current *catalog.Database,
	virtualPolicy sqlitevirtual.Policy,
	capabilities capability.Capabilities,
	fromState, toState atlassource.State,
) (*difftypes.SchemaDiff, error) {
	if err := sqlitevirtual.ValidatePlannedChanges(dialect, current, compared, virtualPolicy); err != nil {
		return nil, err
	}
	if err := opts.Policy.ReviewOtherDialects(opts.Diagnostics, compared, dialect, capabilities); err != nil {
		return nil, err
	}
	diff, omitted := ApplyDiffPolicy(compared, opts.Policy, dialect)
	if !diff.HasChanges() {
		ReportOmitted(opts.Diagnostics, omitted)
	}
	noteOneSchemaReads(opts, dialect, fromState, toState)
	if err := refuseReferencesBeyondOneSchemaReads(oneSchemaReads(dialect, opts.Schemas, fromState, toState)); err != nil {
		return nil, err
	}
	if err := schemamode.RefuseDrops(opts.Runtime, opts.Policy.UndecidedSchemaObjects, diff, desired); err != nil {
		return nil, err
	}
	return diff, nil
}

// and beyond the schemas the other side, other, names that it was not read at.
type oneSchemaRead struct {
	side, other, schema string
	beyond              []string
	// declared is the other side's desired state, and references is how the
	// database side's server reads a reference written without a schema
	// ([refuseReferencesBeyondOneSchemaReads]).
	declared   *schemamodel.Database
	references tablelookup.Scope
}

// oneSchemaReads names each database side of a diff read at one schema of a
// database that holds others, on an engine whose desired state declares
// schemas ([descriptor.Comparison.DeclaredSchemas]) but reads one schema by
// default. A URL that selects the whole database sets RealmScoped and needs
// no warning. A side whose read found no other schema
// ([catalog.Database.SchemasOutOfScope] empty) is left out: the note would
// send the operator to schemas the database does not have, and every object
// the other side declares elsewhere is absent from it indeed. A read that did
// not list them keeps the note. SQL Server in schema mode reads the
// schema its schema parameter names, or else at the default schema of the
// connection's user, and the other schemas of the database are not compared.
// Measured on SQL Server 2025, a --from database holding app.t1 beside a --to
// file declaring app.t1 plans CREATE TABLE [app].[t1], which fails on that
// database.
func oneSchemaReads(dialect string, requested []string, fromState, toState atlassource.State) []oneSchemaRead {
	described, ok := platform.Lookup(dialect)
	if !ok || len(requested) > 0 || !described.Comparison.DeclaredSchemas {
		return nil
	}
	if selection := described.Schemas.Selection; selection != "" && selection != descriptor.SchemaSelectionMode {
		return nil
	}
	var reads []oneSchemaRead
	for _, side := range []struct {
		name, otherName string
		state, other    atlassource.State
	}{
		{name: "--from", otherName: "--to", state: fromState, other: toState},
		{name: "--to", otherName: "--from", state: toState, other: fromState},
	} {
		state := side.state
		if state.Kind != atlassource.KindDatabase || state.RealmScoped || state.WholeServer || state.DefaultSchema == "" {
			continue
		}
		if state.DB != nil && state.DB.SchemasOutOfScope != nil && len(state.DB.SchemasOutOfScope) == 0 {
			continue
		}
		read := oneSchemaRead{
			side: side.name, other: side.otherName, schema: state.DefaultSchema,
			declared: side.other.Schema, references: tablelookup.ScopeOf(dialect, state.DefaultSchema),
		}
		if state.IdentifierSemantics != nil {
			read.references = tablelookup.SessionScopeOf(dialect, *state.IdentifierSemantics)
		}
		// Two databases read at one schema each are compared as one schema
		// ([placeToScope]), so the schema the other side was read at is not
		// beyond this one.
		paired := ""
		if readAtOneSchema(state) && readAtOneSchema(side.other) {
			paired = side.other.DefaultSchema
		}
		// A declaration DeclaredSchemaNames cannot read names no schema here;
		// the comparison that follows refuses it.
		declared, _ := schemascope.DeclaredSchemaNames(side.other.Schema)
		for _, name := range declared {
			if !strings.EqualFold(name, state.DefaultSchema) && !strings.EqualFold(name, paired) {
				read.beyond = append(read.beyond, name)
			}
		}
		reads = append(reads, read)
	}
	return reads
}

// noteOneSchemaReads reports the database sides of a diff read at one schema
// ([oneSchemaReads]) to opts.Diagnostics where opts.NoteOneSchemaReads asks
// for it.
func noteOneSchemaReads(opts DiffOptions, dialect string, fromState, toState atlassource.State) {
	if opts.NoteOneSchemaReads {
		reportOneSchemaReads(opts.Diagnostics, oneSchemaReads(dialect, opts.Schemas, fromState, toState))
	}
}

// reportOneSchemaReads writes a note to diagnostics, which may be nil, for
// each of reads: the schema it was read at, and the schemas the other side
// declares beyond it, whose objects the plan reads as absent.
func reportOneSchemaReads(diagnostics io.Writer, reads []oneSchemaRead) {
	if diagnostics == nil {
		return
	}
	for _, read := range reads {
		note := fmt.Sprintf("Note: the %s database was read at schema %q alone; pass --schemas to compare others",
			read.side, read.schema)
		if len(read.beyond) > 0 {
			quoted := make([]string, 0, len(read.beyond))
			for _, name := range read.beyond {
				quoted = append(quoted, strconv.Quote(name))
			}
			note += fmt.Sprintf(". %s declares objects in %s, which this diff compares as absent from the database",
				read.other, strings.Join(quoted, ", "))
		}
		fmt.Fprintln(diagnostics, note+".")
	}
}

// plannedDiffChanges is the statements of diff's plan, each carrying the comment
// that names its change where the verb writes one.
func plannedDiffChanges(
	ctx context.Context,
	opts DiffOptions,
	compared, diff *difftypes.SchemaDiff,
	dialect string,
	planOptions planext.Options,
) ([]atlasreport.SchemaChange, []int, error) {
	if !enumrebuild.Plans(diff) {
		return nil, nil, nil
	}
	// diff is compared with the diff policy applied, and says whether there is
	// anything to plan. The plan is made from compared with the kinds the
	// policy skips, as schema apply makes it: the planner removes the same
	// changes again, and the statements open with a comment for each.
	var changes []atlasreport.SchemaChange
	planned := func(diff *difftypes.SchemaDiff) (plan planner.RenderedPlan, err error) {
		changes, plan, err = planChanges(ctx, opts.Runtime, diff, dialect, planOptions)
		return plan, err
	}
	var plan planner.RenderedPlan
	var refused []*enumrebuild.RefusedError
	var err error
	if opts.ShowRefusedChanges {
		plan, refused, err = enumrebuild.Shown(compared, planned)
	} else {
		plan, err = planned(compared)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("generate schema diff SQL: %w", err)
	}
	var explaining []int
	if opts.ChangeComments {
		if explaining, err = nameDiffChanges(changes, plan, dialect); err != nil {
			return nil, nil, fmt.Errorf("generate schema diff SQL: %w", err)
		}
		explaining = append(explaining, make([]int, len(refused))...)
	}
	for _, change := range refused {
		changes = append(changes, atlasreport.SchemaChange{Cmd: "-- NOT PLANNED: " + strings.ReplaceAll(change.Reason, "\n", " ")})
	}
	return changes, explaining, nil
}

// planChanges plans compared and returns its statements, with the plan that
// rendered them for [nameDiffChanges].
func planChanges(
	ctx context.Context,
	runtime planner.Runtime,
	compared *difftypes.SchemaDiff,
	dialect string,
	planOptions planext.Options,
) ([]atlasreport.SchemaChange, planner.RenderedPlan, error) {
	plan, err := planner.GenerateSchemaDiffTextPlan(ctx, runtime, compared, dialect, planOptions)
	if err != nil {
		return nil, planner.RenderedPlan{}, err
	}
	omissionnote.Report(ctx, rundiag.Stream(ctx), plan.Result.Omissions)
	statements, err := plan.Statements()
	if err != nil {
		return nil, planner.RenderedPlan{}, err
	}
	changes := make([]atlasreport.SchemaChange, 0, len(statements))
	for _, statement := range statements {
		changes = append(changes, atlasreport.SchemaChange{Cmd: statement})
	}
	return changes, plan, nil
}

// nameDiffChanges writes the comment that names each change on the first statement
// its node renders, as a migration file does. It returns, at the index of each
// change, how many of the comment lines the change's statement opens with
// explain it, which go below that comment; see [atlaschange.Explanation].
func nameDiffChanges(changes []atlasreport.SchemaChange, plan planner.RenderedPlan, dialect string) ([]int, error) {
	planned, err := plan.PlannedStatements()
	if err != nil {
		return nil, err
	}
	fragments, err := plan.Result.SQLFragments()
	if err != nil {
		return nil, err
	}
	names := atlaschange.For(dialect).Forward(plan.Request.Nodes)
	explaining := make([]int, len(changes))
	heading := -1
	at := 0
	for _, piece := range planned {
		if strings.TrimSpace(sqlutil.StripCommentsForDialect(piece.SQL, dialect)) == "" {
			continue
		}
		if at < len(changes) && piece.Node >= 0 && piece.Node != heading {
			changes[at].Comment = names[piece.Node]
			_, explaining[at] = atlaschange.Explanation(plan.Request.Nodes, fragments, heading+1, piece.Node)
			heading = piece.Node
		}
		at++
	}
	return explaining, nil
}

// compareDiffSides runs the comparison on conn when there is one, and offline
// otherwise.
//
// Without a connection, an expression the server rewrites -- a CHECK, a policy
// clause, an index predicate, a column default -- is compared as the text each
// side carries, and a --from database or replayed directory holds the server's
// text while a --to file holds the author's. Compared offline, a diff between a
// migration directory and the schema file it was written from drops and
// re-creates every one of them (stokaro/ptah#3651).
//
// caps are what an offline comparison plans for, and the zero set takes the
// dialect's default preset. A comparison on conn plans for the connection's
// server and ignores them.
func compareDiffSides(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	desired *schemamodel.Database,
	current *catalog.Database,
	opts *config.CompareOptions,
	caps capability.Capabilities,
	runtime schemadiff.DatabaseRuntime,
) (*difftypes.SchemaDiff, schemadiff.Diagnostics, error) {
	if conn == nil {
		return schemadiff.CompareReportingUndecidedAdditionsFor(ctx, desired, current, opts, caps, runtime)
	}
	compared, undecided, err := schemadiff.CompareWithDatabaseReportingUndecidedAdditions(ctx, conn, desired, current, opts, runtime)
	if err != nil {
		return nil, schemadiff.Diagnostics{}, fmt.Errorf("compare schemas: %w", err)
	}
	return compared, undecided, nil
}

// offlineDiffSemantics is the identifier rules a diff without a held
// connection pairs names by: those a server answered for the names of both
// sides (resolved, nil where none was asked; see [documentIdentifiers] and
// [databaseIdentifiers]), those of the server the --to database was read
// from, and the dialect's offline rules otherwise.
//
// A --to database is read on a connection the diff does not hold for the
// comparison, and a URL that pins a schema -- a MySQL database, a PostgreSQL
// search_path -- reports its objects without that schema. Paired by the
// offline rules, which know nothing of the pinned schema, a --from file naming
// `f3a.t1` and the database's `t1` were two tables: measured on MySQL 8.4,
// MariaDB 11.4 and PostgreSQL 18, `schema diff --from <file> --to <database>`
// planned CREATE TABLE `t1` and DROP TABLE `f3a`.`t1` for a table both sides
// hold.
//
// A server is asked only on a dialect whose offline rules leave every name to
// the catalog, and there the rules a --to database was read with cover none
// of its names: preferred to the answer for both sides, they made every
// SQL Server `schema diff --from <file> --to <database>` fail with an invalid
// identifier semantics snapshot (stokaro/ptah#6749).
func offlineDiffSemantics(to atlassource.State, resolved *identifier.Semantics) *identifier.Semantics {
	switch {
	case resolved != nil:
		return new(resolved.Clone())
	case to.IdentifierSemantics != nil:
		return new(to.IdentifierSemantics.Clone())
	}
	return nil
}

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

// validateDesiredDiffComparison checks the target declaration before the
// document comparator, which does not otherwise validate target capabilities.
// It returns the target's name when the target's engine offers no validation
// service, which the comparison goes on without and the diff reports; see
// [difftypes.SchemaDiff.UnvalidatedTarget].
func validateDesiredDiffComparison(
	ctx context.Context,
	service schemavalidation.Runtime,
	desired *schemamodel.Database,
	current *catalog.Database,
	dialect string,
	capabilities capability.Capabilities,
	identifiers *identifier.Semantics,
) (string, error) {
	info := catalog.ServerInfo{Dialect: dialect, Capabilities: capabilities}
	if identifiers != nil {
		info.IdentifierSemantics = identifiers.Clone()
	}
	validated := schemadiff.ValidateDesiredSchema(ctx, service, desired, info)
	if validated != nil && !errors.Is(validated, schemavalidation.ErrNoService) {
		return "", validated
	}
	selected, err := service.ResolveTarget(dialect)
	if err != nil {
		return "", err
	}
	unvalidated := ""
	if validated != nil {
		unvalidated = selected.Name()
	}
	return unvalidated, schemadiff.ValidateRolePasswordComparison(desired, current, selected)
}

// validateDiffDeclarations runs the target validation of both sides before
// the declarations reach planning: the referenced-key rule of every side read
// from a document first, see [refuseDocumentReferenceProblems], then the --to
// declaration.
//
// Without a held connection, the --to declaration is validated here using the
// selected target's offline facts (stokaro/ptah#2315), or the identifier
// rules the dev server answered for two documents where it was asked
// (identifiers; see [documentIdentifiers]). A held connection
// validates the same schema with the identifier semantics that server
// resolves. Run here instead, the validation would use the offline rules, and
// on SQL Server those keep no two names apart: every table with two columns
// would be refused (stokaro/ptah#4122). A --from read from a document has no
// held connection, since conn is the connection the --from side was read on.
func validateDiffDeclarations(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	service schemavalidation.Runtime,
	fromState, toState atlassource.State,
	to *schemamodel.Database,
	current *catalog.Database,
	dialect string,
	capabilities capability.Capabilities,
	identifiers *identifier.Semantics,
) (string, error) {
	if err := refuseDocumentReferenceProblems(service, dialect, capabilities, fromState, toState); err != nil {
		return "", err
	}
	if conn != nil {
		return "", nil
	}
	return validateDesiredDiffComparison(ctx, service, to, current, dialect, capabilities, identifiers)
}

// refuseDocumentReferenceProblems refuses a side read from a document that
// holds a foreign key its engine's server refuses to create, as the community
// binary refuses it: that binary creates each document whole on its dev
// database, and measured with v1.3.0 on PostgreSQL, a --from or a --to that
// references a column no unique key covers exits 1 with the server's 42830,
// whatever --exclude selects. So the check reads the placed document whole,
// as [refuseDocumentColumnReferenceProblems] does, not the tables a run selects: a key
// whose referenced table is excluded is still checked. A --from refusal
// names the side, `load --from schema: ...`, as a --from that does not load
// is named; a --to refusal is the line the --to declaration's validation
// writes.
//
// Only the referenced-key rule is checked
// ([schemavalidate.CollectTargetForeignKeyReferenceProblems]), and only on an
// engine whose server applies it at CREATE TABLE
// ([ptah.run/core/platform/descriptor.Dialect.ForeignKeyReferencesCheckedAtCreate]).
// A --from document describes the state a plan starts from, and a server that
// takes a table the rule refuses, as SQLite does, can hold that state: a diff
// from it to a document that adds the key is the repair. The other target
// rules are left to the --to side for the same reason.
//
// A side read from a database or replayed from a migration directory holds
// only what its server accepted, and is not checked.
func refuseDocumentReferenceProblems(
	resolver schemaext.TargetResolver,
	dialect string,
	capabilities capability.Capabilities,
	fromState, toState atlassource.State,
) error {
	if !described(dialect).ForeignKeyReferencesCheckedAtCreate {
		return nil
	}
	for _, side := range []struct {
		state  atlassource.State
		prefix string
	}{
		{state: fromState, prefix: "load --from schema: "},
		{state: toState},
	} {
		if side.state.DB != nil {
			continue
		}
		problems, err := schemavalidate.CollectTargetForeignKeyReferenceProblems(resolver, side.state.Schema, dialect, capabilities)
		if err != nil {
			return err
		}
		if len(problems) != 0 {
			return fmt.Errorf("%s%w", side.prefix, problems[0])
		}
	}
	return nil
}

func validateDiffSystemSchemaStates(
	fromState, toState atlassource.State,
	dialect string,
) error {
	if err := validateDiffSystemSchemaState(fromState, dialect, "--from"); err != nil {
		return err
	}
	if err := validateDiffSystemSchemaState(toState, dialect, "--to"); err != nil {
		return err
	}
	return nil
}

func validateDiffSystemSchemaState(state atlassource.State, dialect, flag string) error {
	// Database and migration-directory states are introspected snapshots. Their
	// schema lists describe server namespaces; a migration directory's authored
	// SQL has already been executed and validated by replay before this point.
	if state.DB != nil {
		for _, schema := range state.DB.Schemas {
			if !pgsystemschema.IsPostgresFamilySystemSchema(dialect, schema.Name) {
				continue
			}
			return fmt.Errorf("validate %s database schema: %w", flag, &ptaherr.PlanError{
				Err: ptaherr.ErrInvalidSchemaDiff,
				Message: fmt.Sprintf(
					"observed server-owned PostgreSQL schema %q cannot be compared safely; its catalog objects are not migration-managed state",
					schema.Name,
				),
			})
		}
		return nil
	}
	if err := pgsystemschema.ValidateDeclaredPostgresSystemSchemas(
		dialect,
		state.Schema.Schemas,
	); err != nil {
		return fmt.Errorf("validate %s schema: %w", flag, err)
	}
	return nil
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
		toState, err := resolveDiffSource(ctx, toSet, comparedWith(opts, fromState))
		if err == nil {
			err = refuseHiddenNames(fromState, toState)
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
	fromState, err := materializedState(ctx, service, fromSet, declared, comparedWith(opts, toState))
	if err != nil {
		return fmt.Errorf("load %s schema: %w", fromSet.Flag, err)
	}
	if !toResolved {
		toState, err = resolveDiffSource(ctx, toSet, comparedWith(opts, fromState))
		if err != nil {
			return err
		}
	}
	if err := refuseHiddenNames(fromState, toState); err != nil {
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
	toState, toResolved, err := preResolveLiveDiffSource(ctx, toSet, comparedWith(opts, fromState))
	if err != nil {
		return atlassource.State{}, atlassource.State{}, err
	}

	if !fromResolved {
		fromState, err = resolveDiffSource(ctx, fromSet, comparedWith(opts, toState))
		if err != nil {
			return atlassource.State{}, atlassource.State{}, err
		}
	}
	if !toResolved {
		toState, err = resolveDiffSource(ctx, toSet, comparedWith(opts, fromState))
		if err != nil {
			return atlassource.State{}, atlassource.State{}, err
		}
	}
	if err := refuseHiddenNames(fromState, toState); err != nil {
		return atlassource.State{}, atlassource.State{}, err
	}
	return fromState, toState, nil
}

// refuseHiddenNames is [schemastate.RefuseHiddenNames] for a diff, whose plan
// brings the database of fromState to toState. One side at most was read as the
// server of the other resolves names.
func refuseHiddenNames(fromState, toState atlassource.State) error {
	return errors.Join(
		schemastate.RefuseHiddenNames(toState.NamesThere, fromState.Names),
		schemastate.RefuseHiddenNames(toState.Names, fromState.NamesThere),
	)
}

// comparedWith is opts for the side of a diff that is resolved after first and
// compared with it. The later side is read as the server of the first resolves
// names, whichever side that is, since a diff has no target of its own: read
// under two search paths, the texts of two equal objects differ. A side no
// server was read for leaves opts as it is.
func comparedWith(opts atlassource.ResolveOptions, first atlassource.State) atlassource.ResolveOptions {
	opts.CurrentServer = first.Server
	if first.Names != nil {
		opts.CurrentPath = func(context.Context) ([]string, error) { return first.Names.Path(), nil }
	}
	return opts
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

type scopedDiffState struct {
	schema       *schemamodel.Database
	database     *catalog.Database
	report       atlasfilter.ExcludeReport
	selection    atlasfilter.SelectionReport
	selectionErr error
	err          error
}

// scopeDiffStates projects both original comparison sides and repeats both
// projections in extension-support mode when either side matched a
// non-extension resource, and with the --to side's requirements when either
// side kept an object for a requirement alone (see [requirementScope]). The
// second pass is deliberately pair-wide: a match can exist on only one side
// while an unselected extension already exists on both, and filtering the
// other side would manufacture a change.
func scopeDiffStates(
	ctx context.Context,
	fromState, toState atlassource.State,
	scope atlasfilter.Scope,
	dialect string,
	runtime atlassource.StateRuntime,
) (fromSide, toSide scopedDiffState) {
	fromSide = scopeDiffState(ctx, fromState, withLiveKeys(scope, fromState, toState), "--from schema", dialect, runtime)
	toSide = scopeDiffState(ctx, toState, withLiveKeys(scope, toState, fromState), "--to schema", dialect, runtime)
	if fromSide.err != nil || toSide.err != nil {
		return fromSide, toSide
	}
	supportScope, supportChanged := extensionSupportScope(scope, fromSide.selection, toSide.selection)
	pairScope, requirementsChanged := requirementScope(supportScope, toSide.selection, fromSide.selection)
	if supportChanged || requirementsChanged {
		fromSide = scopeDiffState(ctx, fromState, withLiveKeys(pairScope, fromState, toState), "--from schema", dialect, runtime)
		toSide = scopeDiffState(ctx, toState, withLiveKeys(pairScope, toState, fromState), "--to schema", dialect, runtime)
	}
	if fromSide.err != nil || toSide.err != nil {
		return fromSide, toSide
	}
	return pairDiffSchemas(fromState, toState, fromSide, toSide)
}

// reportDiffNotes names on diagnostics what a diff leaves out of the SQL it
// prints: the declared objects the comparison could not decide, and each drop
// the selection blocked. A diff prints SQL and runs none, so neither stops it;
// a caller with nowhere to name them is refused instead.
func reportDiffNotes(ctx context.Context, diagnostics io.Writer, undecided schemadiff.Diagnostics, diff *difftypes.SchemaDiff) error {
	if diagnostics == nil {
		return cmp.Or(undecided.Err(), schemaremoval.RefuseBlocked(diff))
	}
	undecidednote.Report(ctx, diagnostics, undecided, "--from", "--to")
	schemaremoval.Report(diagnostics, diff)
	return nil
}

// pairDiffSchemas keeps a schema on both projected sides of a diff wherever
// one side's projection kept it and the other side has it; see
// [atlasfilter.PairSchemas]. The --from side is compared through its catalog
// and the --to side through its model, so those are the lists each side's
// kept names come from, and both representations of a side are restored.
func pairDiffSchemas(fromState, toState atlassource.State, fromSide, toSide scopedDiffState) (from, to scopedDiffState) {
	if fromSide.database == nil || toSide.schema == nil {
		return fromSide, toSide
	}
	fromKept, toKept := catalogSchemaNames(fromSide.database), modelSchemaNames(schemaprep.ServerDatabases(toSide.schema))
	return restoreDiffSchemas(fromState, fromSide, toKept), restoreDiffSchemas(toState, toSide, fromKept)
}

// restoreDiffSchemas restores on side, as [atlasfilter.PairSchemas] does, the
// schemas of state that other names, without changing a value side shares
// with state.
func restoreDiffSchemas(state atlassource.State, side scopedDiffState, other []string) scopedDiffState {
	if side.schema != nil && state.Schema != nil {
		if paired := atlasfilter.PairSchemas(schemaprep.ServerDatabases(state.Schema), side.schema.Schemas, other, modelSchemaName); len(paired) != len(side.schema.Schemas) {
			schema := *side.schema
			schema.Schemas = paired
			side.schema = &schema
		}
	}
	if side.database != nil {
		held := state.DB
		var all []catalog.Schema
		switch {
		case held != nil:
			all = held.Schemas
		case state.Schema != nil:
			all = goschematodb.SchemaEntries(schemaprep.ServerDatabases(state.Schema))
		}
		if paired := atlasfilter.PairSchemas(all, side.database.Schemas, other, catalogSchemaName); len(paired) != len(side.database.Schemas) {
			database := *side.database
			database.Schemas = paired
			side.database = &database
		}
	}
	return side
}

// diffSides is the two sides of a schema diff once they are scoped and
// paired, with the --schemas names the selection takes.
type diffSides struct {
	from, to atlassource.State
	schemas  []string
	// identifiers are the rules the pairing compared names under, which the
	// scope's bindings are captured under; see [schemascope.Pairing.Identifiers].
	identifiers identifier.Semantics
}

// preparedDiffSides scopes the two sides, see [scopedDiffSides], and then
// pairs them, see [pairedDiffSides].
func preparedDiffSides(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	from, to atlassource.State,
	dialect string,
	sides devServerSides,
	opts DiffOptions,
) (diffSides, error) {
	from, to, err := scopedDiffSides(ctx, conn, opts.Runtime, from, to, dialect, sides, opts.devURLSource().String(), opts.DevURL)
	if err != nil {
		return diffSides{}, err
	}
	return pairedDiffSides(ctx, conn, from, to, dialect, opts)
}

// pairedDiffSides spells the --schemas names, and every schema and relation
// name the document side declares, as the database side holds them, so that
// each selector meets one spelling of a name the target reads as one on both
// sides; see [schemascope.Pairing].
//
// The database side is paired on conn, the connection the diff holds to it,
// and otherwise by what its read recorded: the folding of a MySQL or MariaDB
// server, and for SQL Server nothing, so a name that differs from one on the
// other side only in case is refused there. Two documents are paired as the
// target compares names with no connection to say how: a name of the --to
// document that matches one of the --from document only in case is refused.
// Two databases, a run with no selector, and a target that compares names as
// bytes are returned as they came.
//
// Without it, `schema diff --from <server> --to <file> --schemas sales`
// against a server started with lower_case_table_names=1 keeps the held
// sales.t, leaves out the declared Sales.t, and plans DROP DATABASE `sales`
// (stokaro/ptah#6785).
func pairedDiffSides(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	from, to atlassource.State,
	dialect string,
	opts DiffOptions,
) (diffSides, error) {
	unpaired := diffSides{from: from, to: to, schemas: opts.Schemas, identifiers: identifier.ForDialect(dialect)}
	if len(opts.Schemas) == 0 && len(opts.Include) == 0 && len(opts.Exclude) == 0 ||
		from.DB != nil && to.DB != nil {
		return unpaired, nil
	}
	held, document := from, &to
	if from.DB == nil && to.DB != nil {
		held, document = to, &from
	}
	target := schemascope.Target{Info: catalog.ServerInfo{
		Dialect: dialect, Schema: held.DefaultSchema, NameFolding: held.NameFolding,
	}}
	if conn != nil && held.DB != nil {
		target = schemascope.Target{Info: conn.Info(), Names: conn}
	}
	pairing, err := target.Pairing(ctx, opts.Schemas, document.Schema, held.DB)
	if err != nil {
		return diffSides{}, fmt.Errorf("apply the selection: %w", err)
	}
	if pairing.Exact() {
		unpaired.identifiers = pairing.Identifiers()
		return unpaired, nil
	}
	var schemas []string
	var respelled *schemamodel.Database
	if held.DB != nil {
		schemas, respelled, err = pairing.Selection(opts.Schemas, document.Schema, held.DB)
	} else {
		schemas, respelled, err = pairing.DocumentSelection(opts.Schemas, document.Schema, held.Schema)
	}
	if err != nil {
		return diffSides{}, fmt.Errorf("apply the selection: %w", err)
	}
	document.Schema = respelled
	return diffSides{from: from, to: to, schemas: schemas, identifiers: pairing.Identifiers()}, nil
}

// withLiveKeys returns scope naming a declared key of side by the key the
// database holds: side's own read where side is a database, and otherwise
// the read of the other side, the database a document is compared with. Two
// documents name a key by the name each predicts.
func withLiveKeys(scope atlasfilter.Scope, side, other atlassource.State) atlasfilter.Scope {
	read := side.DB
	if read == nil {
		read = other.DB
	}
	scope.LiveKeys = atlasfilter.KeysOf(read)
	return scope
}

// withDocumentBaseline returns the --from side with what a server gives every
// database it builds, when that side is a document: the current side stands
// for the database a server builds from the document, default schema
// included. See [goschematodb.WithDefaultSchemaBaseline]. A side read from a
// server already holds it.
//
// The extensions the server installs in every database are part of that
// baseline too (see [pgextension.WithServerInstalled]), added here rather than
// in goschematodb because a neutral package links the conversion and may not
// link an owner.
func withDocumentBaseline(state atlassource.State, side scopedDiffState, dialect string) (scopedDiffState, error) {
	if state.DB != nil {
		return side, nil
	}
	side.database = goschematodb.WithDefaultSchemaBaseline(side.database, side.schema, dialect)
	described, _ := platform.Lookup(dialect)
	if side.database == nil || len(described.Conversion.ServerExtensions) == 0 {
		return side, nil
	}
	objects, err := pgextension.WithServerInstalled(side.database.FeatureObjects, described.Conversion.ServerExtensions)
	if err != nil {
		return scopedDiffState{}, fmt.Errorf("add the extensions the server installs: %w", err)
	}
	database := *side.database
	database.FeatureObjects = objects
	side.database = &database
	return side, nil
}

// plannedServer resolves the server a diff of desired with the --from side
// plans for, and projects a --from document again from its character set
// facts; see [withDevCharsetFacts]. It returns the server and the --from
// side.
func plannedServer(
	ctx context.Context,
	resolveServer func(context.Context, *schemamodel.Database, *catalog.Database) (diffServer, error),
	desired *schemamodel.Database,
	fromSide scopedDiffState,
	fromState atlassource.State,
	dialect string,
	runtime atlassource.StateRuntime,
) (diffServer, scopedDiffState, error) {
	server, err := resolveServer(ctx, desired, fromSide.database)
	if err != nil {
		return diffServer{}, fromSide, err
	}
	fromSide, err = withDevCharsetFacts(ctx, fromSide, fromState, dialect, runtime, server.facts)
	return server, fromSide, err
}

// withDevCharsetFacts projects a --from document again from the character set
// facts the dev server answered, in place of the target descriptor's static
// table, so its tables hold the defaults that server gives them. The first
// projection runs before the dev server is opened, since the refusals decided
// from the sources alone come first; see [DiffReportingChanges]. A side read
// from a server, or facts that name no defaults, leave side as it is.
func withDevCharsetFacts(
	ctx context.Context,
	side scopedDiffState,
	state atlassource.State,
	dialect string,
	runtime atlassource.StateRuntime,
	facts goschematodb.ServerFacts,
) (scopedDiffState, error) {
	if state.DB != nil || side.database == nil || facts.CharsetDefaultCollations == nil {
		return side, nil
	}
	database, err := goschematodb.ToDBSchemaOn(ctx, side.schema, dialect, runtime, facts)
	if err != nil {
		return side, err
	}
	database.DatabasePath = side.database.DatabasePath
	side.database = database
	return withDocumentBaseline(state, side, dialect)
}

// scopeDiffState projects one resolved comparison side without asking either
// of its representations to answer questions it cannot answer. Generated
// schema owns desired SQL and cross-scope dependency validation. For a
// database-backed source, catalog state owns selector match truth, exclusion
// reporting, and the current-side comparison. The generated projection keeps
// the desired dependency closure and every selectable identity.
func scopeDiffState(
	ctx context.Context,
	state atlassource.State,
	scope atlasfilter.Scope,
	side,
	dialect string,
	runtime atlassource.StateRuntime,
) scopedDiffState {
	desired, generatedReports, generatedErr := scopeGeneratedSide(state.Schema, scope, side)
	if generatedErr != nil && !emptySelection(generatedErr) {
		return scopedDiffState{report: generatedReports.Exclude, err: generatedErr}
	}
	if state.DB == nil {
		database, err := goschematodb.ToDBSchema(ctx, desired, dialect, runtime)
		if err != nil {
			return scopedDiffState{err: err}
		}
		return scopedDiffState{
			schema:       desired,
			database:     database,
			report:       generatedReports.Exclude,
			selection:    generatedReports.Selection,
			selectionErr: generatedErr,
		}
	}

	filteredDatabase, databaseReports, databaseErr := scopeDatabaseSide(state.DB, scope, side)
	if databaseErr != nil && !emptySelection(databaseErr) {
		return scopedDiffState{report: databaseReports.Exclude, err: databaseErr}
	}
	if !scope.Positive() {
		return scopedDiffState{
			schema:       desired,
			database:     filteredDatabase,
			report:       databaseReports.Exclude,
			selection:    databaseReports.Selection,
			selectionErr: databaseErr,
		}
	}

	// An authoritative miss must not be turned back into a match by a lossy
	// conversion. Positive matches need no catalog compensation because every
	// independently selectable identity survives conversion.
	if emptySelection(databaseErr) {
		var err error
		desired, err = schemastate.DesiredFromRead(ctx, filteredDatabase, dialect, runtime)
		if err != nil {
			return scopedDiffState{err: err}
		}
	}

	return scopedDiffState{
		schema:       desired,
		database:     filteredDatabase,
		report:       databaseReports.Exclude,
		selection:    databaseReports.Selection,
		selectionErr: databaseErr,
	}
}

// placeDiffDocuments places the names a document side writes without a schema.
//
// Beside a --from database, conn is the connection it was read on, and the --to
// document's names are placed where `schema apply` places them against that
// database; see [namingFor]. A --to database is read with its own names and is
// left as it is.
//
// When both sides are documents, conn is nil and both are placed where the dev
// database resolves a name, since the community binary creates each document
// there and reads it back. On a realm-scoped dev URL it then writes every name
// with its schema: measured with v1.3.0 on PostgreSQL 18, `schema diff --from
// file://a.sql --to file://b.sql` against a dev URL without search_path writes
// `DROP INDEX "public"."i"` and `CREATE TABLE "public"."u"`, and with
// `search_path=public` it writes the bare names. A --from document compared
// with a --to database is created on the dev database and read back, so it
// reaches this function as a database and holds its names already.
func placeDiffDocuments(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	fromState, toState atlassource.State,
	dialect, devSource, devURL string,
) (from, to atlassource.State, err error) {
	if toState.DB != nil || toState.Schema == nil {
		return fromState, toState, nil
	}
	if conn != nil {
		naming, err := resolveDesiredNaming(ctx, conn.Info(), devSource, devURL)
		if err != nil {
			return atlassource.State{}, atlassource.State{}, err
		}
		toState.Schema, err = naming.place(toState.Schema, conn.Info().Dialect)
		if err != nil {
			return atlassource.State{}, atlassource.State{}, err
		}
		return fromState, toState, nil
	}
	if fromState.DB != nil || fromState.Schema == nil {
		return fromState, toState, nil
	}
	naming, err := resolveDevNaming(ctx, dialect, devSource, devURL)
	if err != nil {
		return atlassource.State{}, atlassource.State{}, err
	}
	if fromState.Schema, err = naming.place(fromState.Schema, dialect); err != nil {
		return atlassource.State{}, atlassource.State{}, err
	}
	if toState.Schema, err = naming.place(toState.Schema, dialect); err != nil {
		return atlassource.State{}, atlassource.State{}, err
	}
	// The --from document stands for what the dev database holds once it is
	// created there, and that database holds the schema it resolves names to.
	// Without it, a table the plan creates there also creates its schema.
	fromState.Schema = naming.held(fromState.Schema)
	return fromState, toState, nil
}

// diffPatternScope resolves both halves of an exclude pattern's scope for one
// diff: the schema that owns unqualified objects, and whether the run describes
// a whole realm.
//
// Both sides must share one default, so a database-backed side pins it
// (--from first), and local-file-only diffs fall back to the dialect default.
// The realm answer comes from the SAME side, deliberately: a diff that counted
// a pattern against one state's schema while taking the other state's idea of
// what the run describes would refuse a pattern for a scope neither side has.
func diffPatternScope(dialect string, fromState, toState atlassource.State) (defaultSchema string, realmRelative bool) {
	if fromState.DefaultSchema != "" {
		return fromState.DefaultSchema, fromState.RealmScoped
	}
	if toState.DefaultSchema != "" {
		return toState.DefaultSchema, toState.RealmScoped
	}
	// Neither side connected to anything, so nothing named a scope. The
	// dialect's own default owns unqualified objects, and a pattern stays
	// relative to it -- which is what a run over two local files has always
	// done.
	return dialectDefaultSchema(dialect), false
}

// diffDevSchema is the default schema of [diffPatternScope] where it is the name
// of the dev database: a document or a directory was created there, and the side
// that pins the default is no database of the user's.
func diffDevSchema(fromState, toState atlassource.State) string {
	for _, state := range []atlassource.State{fromState, toState} {
		if state.DefaultSchema == "" {
			continue
		}
		if state.Kind == atlassource.KindDatabase {
			return ""
		}
		return state.DefaultSchema
	}
	return ""
}

// validateClickHouseRBAC applies the ClickHouse role and grant refusals to a
// `schema diff`, and returns nil for every other dialect.
//
// It is here for the reason sqlitevirtual.ValidateComparison is: this surface
// reaches the comparator through the variant that returns no error, so a
// refusal this seam does not make is one nothing makes. Rendering the diff's
// SQL does reach internal/clickhouserbac, which covers a diff that plans
// something — but a diff that plans nothing renders nothing, and without this
// call `ptah-compat schema diff` answered exit 0 with no changes for a
// declaration every other surface refuses (stokaro/ptah#1025).
//
// The empty default database matches the native seam's, so one set of
// declarations cannot be accepted by one surface and refused by the other.
func validateClickHouseRBAC(dialect string, to *schemamodel.Database, from *catalog.Database) error {
	if to == nil {
		return nil
	}
	if err := clickhouserbac.ValidateDeclared(dialect, to.Roles, to.Grants, ""); err != nil {
		return err
	}
	return clickhouserbac.ValidateLive(dialect, to, from)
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

// comparesTwoServers reports whether both sides of a diff were read from a
// whole MySQL or MariaDB server, a connection that selected no database.
func comparesTwoServers(fromState, toState atlassource.State) bool {
	return fromState.WholeServer && toState.WholeServer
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

// Two file sources carry no live catalog root. The explicit dev URL still
// supplies the path needed to render database permissions; retain it only
// as comparison context, never as part of the portable desired schema.
//
// The engines this applies to name objects by absolute paths under a database
// root, and the root is the one their root reader reads from the dev URL; see
// [schemafile.RootReader]. A dev URL that names none is refused in the
// reader's words. An engine an executable provider serves has no root reader:
// its provider interprets the dev URL (schemaext.DatabaseContext), and the root
// is the one authored references are read against, SourceDatabase.
func setDiffRoot(ctx context.Context, dialect, devURL string, current *catalog.Database, contexts schemaext.DatabaseContextResolver) error {
	if current.DatabasePath != "" || devURL == "" {
		return nil
	}
	reader, err := schemafile.RootReader(dialect)
	if err != nil {
		return err
	}
	if reader == nil {
		if contexts == nil || platform.NormalizeDialect(dialect) != "" {
			return nil
		}
		bound, err := contexts.ResolveDatabaseContext(ctx, schemaext.DatabaseContextRequest{Target: dialect, Address: devURL})
		if err != nil {
			return err
		}
		current.DatabasePath = bound.SourceDatabase
		return nil
	}
	root, err := schemafile.SourceRoot(dialect, devURL)
	if err != nil {
		return reader.DiffRefusal()
	}
	current.DatabasePath = root
	return nil
}

// desiredGrantsComplete reports whether the --to side of a diff holds every
// grant on what it describes. A --to database is a whole answer: a grant it
// does not hold is one it does not have. Read as a declaration, a grant to a
// role --to does not name, or to PUBLIC, reads as synced in this direction
// and as a GRANT in the other. A database the caller filled by replaying a
// migration directory is not one; see [DiffOptions.ToReplaysMigrations].
func desiredGrantsComplete(toState atlassource.State, opts DiffOptions) bool {
	return toState.Kind == atlassource.KindDatabase && !opts.ToReplaysMigrations
}

// stateOrigin is where a comparison side was read from: a database, which
// includes a migration directory replayed on the dev database, or a schema
// document, which carries no read ([atlassource.State.DB] is nil, as
// [withDocumentBaseline] reads it).
func stateOrigin(state atlassource.State) schemaext.Origin {
	if state.DB != nil {
		return schemaext.OriginRead
	}
	return schemaext.OriginDocument
}

// desiredReadGrants is the grants of the read behind a desired state that holds
// every grant on what it describes.
func desiredReadGrants(toState atlassource.State, opts DiffOptions) []catalog.Grant {
	if !desiredGrantsComplete(toState, opts) {
		return nil
	}
	return toState.DB.Grants
}

// validateResolvedDiffScope applies scope refusals after dev-server projection.
func validateResolvedDiffScope(fromState, toState atlassource.State, dialect string) error {
	if err := refuseOutsideComparedDatabase(dialect, fromState, toState); err != nil {
		return err
	}
	if err := refuseServerScopeMismatch(stateSide(fromState), stateSide(toState)); err != nil {
		return err
	}
	if err := validateDiffSystemSchemaStates(fromState, toState, dialect); err != nil {
		return err
	}

	return nil
}
