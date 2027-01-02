package atlassource

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"strconv"
	"strings"
	"time"

	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemasource"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasmigrateimport"
	"ptah.run/internal/atlasregistry"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/devclean"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/devlock"
	"ptah.run/internal/featureselect"
	"ptah.run/internal/migratesum"
	"ptah.run/internal/migrationreplay"
	"ptah.run/internal/ociartifact"
	"ptah.run/internal/providerurl"
	"ptah.run/internal/schemaartifact"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/schemastate"
	"ptah.run/internal/sourcereaders"
	"ptah.run/internal/sqlschema"
	"ptah.run/internal/valuecontext"
	"ptah.run/migration/migrationfile"
)

// Runtime is the service set a schema read needs.
type Runtime = schemastate.Runtime

// ResolveOptions selects the target, scope and validation of a source read.
type ResolveOptions = schemastate.ResolveOptions

// State is the result of reading a source.
type State = schemastate.State

// StateRuntime supplies the services that compare a replay with its baseline.
type StateRuntime = schemastate.StateRuntime

// Resolve materializes the set's desired state. Local schema files load
// exactly as before this resolver existed; database URLs are introspected
// live; migration directories are replayed on the dev database and the result
// is introspected; external schema programs run without a shell and their
// standard output is parsed as the desired schema.
func (s Set) Resolve(ctx context.Context, opts ResolveOptions) (State, error) {
	var resolved State
	err := s.ResolveHolding(ctx, opts, func(state State, _ *dbschema.DatabaseConnection) error {
		resolved = state
		return nil
	})
	if err != nil {
		return State{}, err
	}
	return resolved, nil
}

// HoldFunc receives a resolved state together with the connection that
// produced it, while that connection is still open.
//
// The connection is the source database's own for [KindDatabase], and the
// session the migration directory was replayed on for [KindMigrationDir],
// with the replayed schema still in place. Every other kind has no server
// behind it, and the connection is nil. It must not escape the call. A
// connection the resolution opened is closed, and a replayed dev database is
// cleaned, when the call returns. The connection a set reads on
// ([Set.ReadOn]) stays open after the call, and its caller closes it.
type HoldFunc func(state State, conn *dbschema.DatabaseConnection) error

// ResolveHolding resolves the set as [Set.Resolve] does, validation
// included, and hands the state to hold before the connection that produced
// it is closed.
//
// It exists for a comparison that has to ask the server that stored a state
// how that server spells what the other side declares. After [Set.Resolve]
// returns, the database it read is out of reach, and a replayed directory's
// schema has been dropped from the dev database.
//
// An error hold returns is returned as it is, without the resolution context
// a resolution error carries; a resolution error is returned before hold runs.
func (s Set) ResolveHolding(ctx context.Context, opts ResolveOptions, hold HoldFunc) error {
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return err
	}
	if err := s.ValidateLocalSchemaSources(opts.ValidateLocalSchemaSource); err != nil {
		return err
	}
	var holdErr error
	// The set is read under one collector of `ptah:allow-not-valid`
	// directives, applied once every part of a composite source is merged, so
	// a directive can reach the constraint another part declares.
	ctx, allowances := sqlschema.WithNotValidAllowances(ctx)
	err := s.resolve(ctx, opts, func(state State, conn *dbschema.DatabaseConnection) error {
		if state.DB == nil {
			if err := valuecontext.BindSource(ctx, opts.Runtime, opts.Dialect, opts.DatabaseURL, state.Schema); err != nil {
				return err
			}
		}
		if err := allowances.Apply(state.Schema); err != nil {
			return err
		}
		if state.DB == nil {
			schemafile.ReportFunctionCycles(ctx, opts.ReportIgnored, state.Schema)
		}
		validateSchema := opts.ValidateSchema
		if state.DB != nil && opts.ValidateInspectedSchema != nil {
			validateSchema = opts.ValidateInspectedSchema
		}
		if validateSchema != nil {
			if err := validateSchema(state.Schema); err != nil {
				return err
			}
		}
		// Kept apart from the resolution error: a replay wraps whatever its
		// callback returns with the source's name, and the caller's own
		// failure is not a failure to read the source.
		holdErr = hold(state, conn)
		return nil
	})
	if err != nil {
		return err
	}
	return holdErr
}

func (s Set) resolve(ctx context.Context, opts ResolveOptions, finish HoldFunc) error {
	switch s.Kind {
	case KindLocalFile:
		schema, err := schemafile.LoadSources(ctx, s.SchemaFileSources(), schemafile.Options{
			Contexts:              opts.Runtime,
			DatabaseURL:           opts.DatabaseURL,
			Dialect:               opts.Dialect,
			NameFolding:           opts.NameFolding,
			YAML:                  opts.Runtime.YAML(),
			SQL:                   opts.Runtime.SQL(),
			HCL:                   opts.Runtime.HCL(),
			CoverageVocabulary:    opts.Runtime.CoverageVocabulary(),
			Relations:             featureselect.RelationsOf(opts.Runtime),
			IgnoreUnknownHCLNames: opts.IgnoreUnknownHCLNames,
			SQLTypeNames:          opts.SQLTypeNames,
			Notices:               opts.ReportIgnored,
			ReportIgnored:         opts.ReportIgnored,
			SchemaScope:           opts.SchemaScope,
			SchemaScopeFlag:       opts.SchemaScopeFlag,
			RequestedSchemas:      opts.RequestedSchemas,
			UnrequestedSchemas:    opts.UnrequestedSchemas,
			Vars:                  opts.Vars,
		})
		if err != nil {
			return err
		}
		return finish(State{Kind: s.Kind, Schema: schema}, nil)
	case KindDatabase:
		return s.resolveDatabase(ctx, opts, finish)
	case KindMigrationDir:
		return s.resolveMigrationDir(ctx, opts, finish)
	case KindExternalSchema:
		state, err := s.resolveExternalSchema(ctx, opts)
		if err != nil {
			return err
		}
		return finish(state, nil)
	case KindRemoteSchema:
		state, err := s.resolveRemoteSchema(ctx, opts)
		if err != nil {
			return err
		}
		return finish(state, nil)
	case KindCompositeSchema:
		state, err := s.resolveCompositeSchema(ctx, opts)
		if err != nil {
			return err
		}
		return finish(state, nil)
	default:
		return fmt.Errorf("%s: unresolved %s desired-state source", s.Flag, s.Kind)
	}
}

// resolveRemoteSchema pulls the schema artifact a `data "remote_schema"` block
// names and returns the schema it carries.
//
// The artifact records the schema IR itself, so there is nothing to
// materialize: no temporary file, no re-parse, and no dialect guess. Ptah
// pushes these with `schema push`, so this is the read half of a capability the
// repository already had -- distributing a desired state through an ordinary
// registry, with tags, digests and ordinary registry auth, and with no hosted
// service in the path (stokaro/ptah#1210).
func (s Set) resolveRemoteSchema(ctx context.Context, opts ResolveOptions) (State, error) {
	reference := s.Sources[0].OCIReference
	plainHTTP, err := atlasregistry.PlainHTTP.Resolve()
	if err != nil {
		return State{}, fmt.Errorf("%s %q: reading the registry transport setting: %w",
			s.Flag, reference, err)
	}
	client, err := ociartifact.NewClient(ociartifact.ClientOptions{PlainHTTP: plainHTTP, Backups: s.Sources[0].Backups})
	if err != nil {
		return State{}, fmt.Errorf("%s %q: opening the registry client: %w", s.Flag, reference, err)
	}
	// Pull validates the artifact type, the format annotation and the single
	// expected file, and parses the schema, so it returns either a schema or an
	// error.
	artifact, err := schemaartifact.Pull(ctx, client, reference, opts.Runtime.CoverageVocabulary(), opts.Runtime.HCL())
	if err != nil {
		return State{}, fmt.Errorf("%s %q: %w", s.Flag, reference, err)
	}
	return State{Kind: s.Kind, Schema: artifact.Database}, nil
}

// resolveExternalSchema runs the classified external schema program and parses
// its standard output into the desired schema IR. The classification gate has
// already been passed; execution itself delegates to the same schemasource
// runner the native external_schema path uses (no shell, bounded output,
// stderr surfaced on failure).
func (s Set) resolveExternalSchema(ctx context.Context, opts ResolveOptions) (State, error) {
	command := s.Sources[0].Command
	command.Dialect = opts.Dialect
	// The program's SQL is a schema file under another name, so it is read
	// with the type names a schema file is ([ResolveOptions.SQLTypeNames]).
	formats := sourcereaders.New(sourcereaders.Config{
		YAML: opts.Runtime.YAML(), SQL: opts.Runtime.SQL(), HCL: opts.Runtime.HCL(),
		Vocabulary: opts.Runtime.CoverageVocabulary(), Relations: featureselect.RelationsOf(opts.Runtime),
		Notices: opts.ReportIgnored, Source: s.Flag + " " + strconv.Quote(s.Sources[0].Raw),
		TypeNames: opts.SQLTypeNames,
	})
	schema, err := schemasource.Run(ctx, formats, command)
	if err != nil {
		return State{}, fmt.Errorf("%s %q: %w", s.Flag, s.Sources[0].Raw, err)
	}
	return State{Kind: s.Kind, Schema: schema}, nil
}

// SchemaFileSources carries each classified local-file source into the loader
// together with its own variable scope, so a file selected by an atlas.hcl
// `data "hcl_schema"` block sees that block's `vars` and nothing else.
//
// Exported because [Set.Resolve] is not the only loader of a classified set:
// `schema inspect` materializes its sources on the dev database itself, and
// reading the URLs out of the set would drop the scope on the way.
func (s Set) SchemaFileSources() []schemafile.Source {
	if s.files != nil {
		return s.files
	}
	sources := make([]schemafile.Source, 0, len(s.Sources))
	for _, source := range s.Sources {
		sources = append(sources, source.schemaFile())
	}
	return sources
}

// schemaFile is the source as the schema file loader takes it.
func (s Source) schemaFile() schemafile.Source {
	return schemafile.Source{URL: s.Raw, VarValues: s.VarValues, VarsScoped: s.VarsScoped, ProjectVars: s.projectVars}
}

// Connect opens the one database source of s as a resolution reads it, for a
// caller that asks its server something the read does not answer, and returns
// what releases the connection. A set that is not one database source is the
// error, and so is a connection that fails, wrapped as `connect to <flag>
// database: ...`.
func (s Set) Connect(ctx context.Context, opts ResolveOptions) (*dbschema.DatabaseConnection, func(), error) {
	if s.Kind != KindDatabase || len(s.Sources) != 1 {
		return nil, nil, fmt.Errorf("%s names no one database to connect to", s.Flag)
	}
	conn, release, err := s.connectDatabase(ctx, opts)
	if err != nil {
		return nil, nil, fmt.Errorf("connect to %s database: %w", s.Flag, err)
	}
	return conn, release, nil
}

// connectDatabase returns the connection a database source is read on, and
// what releases it: the connection the caller holds ([Set.ReadOn]), which
// stays open, or a connection opened from the URL, which is closed.
func (s Set) connectDatabase(ctx context.Context, opts ResolveOptions) (*dbschema.DatabaseConnection, func(), error) {
	if s.held != nil {
		return s.held, func() {}, nil
	}
	connect := dbschema.ConnectToDatabase
	if opts.ServerScope {
		connect = dbschema.ConnectToServer
	}
	conn, err := connectWith(ctx, s.Sources[0].Raw, opts.ConnectTimeout, connect)
	if err != nil {
		return nil, nil, err
	}
	return conn, func() { dbschema.CloseAndWarn(conn) }, nil
}

// ensureDialect rejects database sources whose URL scheme cannot name a
// server of the pinned dialect, before any connection is opened. The
// comparison is atlasurl.SchemeDialectMatches's: a MySQL-family scheme does
// not say whether the server is MySQL or MariaDB.
func (s Set) ensureDialect(opts ResolveOptions) error {
	implied := s.ImpliedDialect()
	pinned := platform.NormalizeDialect(opts.Dialect)
	if pinned == "" {
		pinned = opts.Dialect
	}
	if implied == "" || pinned == "" || atlasurl.SchemeDialectMatches(implied, pinned) {
		return nil
	}
	return fmt.Errorf("%s database dialect %q does not match %s", s.Flag, implied, opts.DialectSource.Attribute("dialect", pinned))
}

// ensureServerDialect holds a connected database source to a dialect read from
// a server, which is when two servers are compared. The pinned community
// binary v1.3.0 refuses a MySQL dev database for a MariaDB `--to` database and
// the reverse on `migrate diff`, whatever the spelling: measured, its plan for
// the pair changes the schema's collation, which a plan scoped to one schema
// may not do. Accepting the pair because both schemes are in one family would
// be looser than it (stokaro/ptah#3756).
func (s Set) ensureServerDialect(conn *dbschema.DatabaseConnection, opts ResolveOptions) error {
	if !opts.DialectFromServer {
		return nil
	}
	server := platform.NormalizeDialect(conn.Info().Dialect)
	pinned := platform.NormalizeDialect(opts.Dialect)
	if server == "" || pinned == "" || server == pinned {
		return nil
	}
	return fmt.Errorf("%s database dialect %q does not match %s", s.Flag, server, opts.DialectSource.Attribute("dialect", pinned))
}

func (s Set) resolveMigrationDir(ctx context.Context, opts ResolveOptions, finish HoldFunc) error {
	source := s.Sources[0]
	devURL := strings.TrimSpace(opts.DevURL)
	if err := s.EnsureDevDatabase(devURL); err != nil {
		return err
	}
	// The dialect check runs on the URL AS WRITTEN, before any container is
	// started: `docker://postgres/16/dev` names its dialect in the text, so a
	// mismatch with the pinned dialect is answerable without provisioning, and
	// answering it first keeps a refused run from paying for a container it
	// would immediately throw away.
	if err := s.ensureDevDialect(ctx, devURL, opts); err != nil {
		return err
	}
	// The operator's spelling decides whether this is a docker URL at all; the
	// normalization above is this path's, and it applies to the answer. See
	// [devdocker.Parse]: a leading space is not a docker URL with whitespace on
	// it, it is a value the pinned binary cannot parse.
	resolved, releaseDev, err := devdocker.Resolve(ctx, opts.DevURL, devdocker.Options{
		DeclaredDisposable: opts.DevServerDisposable,
	})
	if err != nil {
		return err
	}
	defer releaseDev()
	devURL = strings.TrimSpace(resolved)
	snapshot := s.migrationSnapshot
	if snapshot == nil {
		snapshot, err = s.CaptureMigrationSource(opts.ValidateMigrationSource)
		if err != nil {
			return err
		}
	}

	// A dev URL naming no MySQL-family database is a whole dev server, which
	// the replay claims, confines and resets database by database.
	conn, err := connectWith(ctx, devURL, opts.ConnectTimeout, dbschema.ConnectToServer)
	if err != nil {
		return fmt.Errorf("connect to %s: %w", opts.DevURLName(), err)
	}
	defer dbschema.CloseAndWarn(conn)
	// The replay resets the dev database before its first migration.
	if err := devlock.EnsureDistinct(ctx, conn, opts.Protected...); err != nil {
		return err
	}

	var finishErr error
	replay := migrationreplay.WithReplayedSnapshot
	if opts.DevLockHeld {
		replay = migrationreplay.WithReplayedSnapshotLocked
	}
	if err := replay(
		ctx,
		conn,
		snapshot,
		migrationfile.DirFormatAtlas,
		func(replayConn *dbschema.DatabaseConnection, baseline devclean.Baseline) error {
			state, err := s.DevState(ctx, replayConn, opts, baseline)
			if err != nil {
				return err
			}
			state.Environment = baseline.Environment()
			state.EnvironmentState = baseline.StartingPoint()
			// Finished here rather than after the replay returns, because the
			// replay's cleanup drops the schema this session holds, and a
			// caller holding the state may need to ask the server about it.
			finishErr = finish(state, replayConn)
			return nil
		},
		append(source.ReplayOptions(), migrationreplay.LockTimeout(opts.DevLockTimeout), migrationreplay.AtlasEnv(s.atlasEnv))...,
	); err != nil {
		return errors.Join(finishErr, fmt.Errorf("%s %q: %w", s.Flag, source.Raw, err))
	}
	if finishErr != nil {
		return finishErr
	}
	return ctx.Err()
}

func (s Set) ensureDevDialect(ctx context.Context, devURL string, opts ResolveOptions) error {
	devDialect, err := providerurl.Dialect(ctx, devURL)
	if err != nil {
		return err
	}
	pinned := platform.NormalizeDialect(opts.Dialect)
	if devDialect == "" || pinned == "" || atlasurl.SchemeDialectMatches(devDialect, pinned) {
		return nil
	}
	return fmt.Errorf("%s does not match %s", opts.DevURLName().Attribute("dialect", devDialect), opts.DialectSource.Attribute("dialect", pinned))
}

// connectWith opens rawURL with connect, bounding the connection attempt by
// timeout when there is one.
func connectWith(
	ctx context.Context,
	rawURL string,
	timeout time.Duration,
	connect func(context.Context, string) (*dbschema.DatabaseConnection, error),
) (*dbschema.DatabaseConnection, error) {
	if timeout <= 0 {
		return connect(ctx, rawURL)
	}
	connectCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return connect(connectCtx, rawURL)
}

// LayoutReplayOptions are how the migrations of a directory in layout are
// replayed on a dev database. A golang-migrate directory replays the way a
// migrate apply of it runs, because its runner opens no transaction around a
// file.
func LayoutReplayOptions(layout atlasmigrateimport.Format) []migrationreplay.SnapshotOption {
	if layout.TransactionOwner() == lintext.TransactionOwnerFile {
		return []migrationreplay.SnapshotOption{migrationreplay.OwnTransactions()}
	}
	return nil
}

// CaptureVerifiedMigrationFS returns one stable snapshot of the migrations in
// fsys, which follow layout, after applying the checksum policy `atlas migrate
// diff` applies: a missing atlas.sum is tolerated, an invalid one fails before
// replay. Callers that inspect policy and then replay the directory use the
// returned filesystem so both operations see the same bytes. display names the
// directory in a refusal.
//
// atlas.sum covers the files of the declared layout, so it is checked before
// they are converted. The snapshot then holds the migrations `migrate apply`
// runs for the same directory, which for a tool that keeps up and down
// statements in one file are the up statements alone. An empty layout is the
// Atlas one, and its files are returned as they are.
//
// A directory with no file in it holds no migrations, and neither does one that
// holds a README alone. A directory whose SQL files the layout reads none of is
// refused, and so is one with a file of another tool whose rollback would run;
// see [refuseUnreadMigrations] and [refuseForeignRollbacks].
//
// fsys may read lazily: a `migration.dir` naming a registry reference is
// fetched by the first read this capture performs (stokaro/ptah#1215).
func CaptureVerifiedMigrationFS(fsys fs.FS, display string, layout atlasmigrateimport.Format) (fs.FS, error) {
	layout = cmp.Or(layout, atlasmigrateimport.FormatAtlas)
	snapshot, err := atlasmigrateimport.CaptureFS(fsys, layout)
	if err != nil {
		return nil, fmt.Errorf("capture migration directory: %w", err)
	}
	if err := verifyMigrationFS(snapshot, layout); err != nil {
		return nil, err
	}
	if err := refuseUnreadMigrations(fsys, snapshot, display, layout); err != nil {
		return nil, err
	}
	if layout == atlasmigrateimport.FormatAtlas {
		if err := refuseForeignRollbacks(snapshot, nil, display, layout); err != nil {
			return nil, err
		}
		return snapshot, nil
	}
	loaded, err := atlasmigrateimport.LoadFS(snapshot, display, layout)
	if err != nil {
		return nil, fmt.Errorf("read migration directory as %s: %w", layout, err)
	}
	migrations := loaded.FS()
	if err := refuseForeignRollbacks(migrations, loaded.RenamedSources(), display, layout); err != nil {
		return nil, err
	}
	return migrations, nil
}

// refuseForeignRollbacks refuses migrations, the files the replay runs, when
// one of them undoes itself; see [atlasmigrateimport.CheckForeignRollbacks]. As
// the desired state of an apply, the empty schema that is left would drop every
// table of the target. A Goose directory whose project states no
// migration.format is one.
func refuseForeignRollbacks(
	migrations fs.FS,
	renamed map[string]string,
	display string,
	layout atlasmigrateimport.Format,
) error {
	err := atlasmigrateimport.CheckForeignRollbacks(migrations, renamed, layout)
	if foreign, ok := errors.AsType[*atlasmigrateimport.ForeignRollbackError](err); ok {
		return fmt.Errorf(
			"%q: %w; an empty desired state would drop every table, so set migration.format to %s "+
				"and name the directory as env://migration.dir",
			display, foreign, foreign.Tool)
	}
	return err
}

// refuseUnreadMigrations refuses a directory that holds SQL files when layout
// reads none of them. snapshot is what was captured of directory. The replay of such a directory builds an empty
// schema, and as the desired state of an apply that schema drops every table of
// the target. A directory of Atlas files declared as golang-migrate is one, since
// that layout reads *.up.sql files alone, and so is a directory whose files sit
// in a subdirectory, which Flyway alone reads.
//
// Files a layout leaves out beside the ones it reads are its own rule, and are
// accepted, as the tool of that layout accepts them.
func refuseUnreadMigrations(directory, snapshot fs.FS, display string, layout atlasmigrateimport.Format) error {
	read, err := atlasmigrateimport.SumFileNames(snapshot, layout)
	if err != nil || len(read) > 0 {
		return err
	}
	unread, err := sqlFiles(directory)
	if err != nil || len(unread) == 0 {
		return err
	}
	return fmt.Errorf(
		"migration directory %q holds SQL files, and the %s layout reads none of them: %s; "+
			"an empty desired state would drop every table, so state the layout the directory has as migration.format",
		display, layout, strings.Join(unread, ", "))
}

// sqlFiles is the path of each SQL file under fsys, in lexical order.
func sqlFiles(fsys fs.FS) ([]string, error) {
	var names []string
	err := fs.WalkDir(fsys, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() && strings.EqualFold(path.Ext(name), ".sql") {
			names = append(names, name)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("list migration directory: %w", err)
	}
	return names, nil
}

func verifyMigrationFS(fsys fs.FS, layout atlasmigrateimport.Format) error {
	result, err := verifyLayoutSum(fsys, layout)
	if errors.Is(err, migratesum.ErrSumFileMissing) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("migration directory checksum verification failed: %w", err)
	}
	if !result.OK() {
		return fmt.Errorf("migration directory checksum verification failed:\n%s", result.Describe())
	}
	return nil
}

// verifyLayoutSum compares atlas.sum with the files it covers in layout.
func verifyLayoutSum(fsys fs.FS, layout atlasmigrateimport.Format) (*migratesum.Result, error) {
	if layout == atlasmigrateimport.FormatAtlas {
		return migratesum.VerifyWithFormat(fsys, migrationfile.DirFormatAtlas)
	}
	names, err := atlasmigrateimport.SumFileNames(fsys, layout)
	if err != nil {
		return nil, err
	}
	return migratesum.VerifyAtlasFiles(fsys, names)
}

// ReplayOptions includes the selected version for every reader of a
// migration directory, including schema inspect's dedicated dev session.
func (s Source) ReplayOptions() []migrationreplay.SnapshotOption {
	return append(LayoutReplayOptions(s.Layout), migrationreplay.ThroughVersion(s.Version))
}

func (s Set) resolveDatabase(ctx context.Context, opts ResolveOptions, finish HoldFunc) error {
	if err := s.ensureDialect(opts); err != nil {
		return err
	}
	conn, release, err := s.connectDatabase(ctx, opts)
	if err != nil {
		return fmt.Errorf("connect to %s database: %w", s.Flag, err)
	}
	defer release()
	if err := s.ensureServerDialect(conn, opts); err != nil {
		return err
	}
	opts.BuiltByCaller = s.built
	state, err := opts.ReadDatabase(ctx, conn, s.Flag)
	if err != nil {
		return err
	}
	return finish(state, conn)
}

// DevState reads a replay on the connection that owns its schema.
func (s Set) DevState(ctx context.Context, conn *dbschema.DatabaseConnection, opts ResolveOptions, baseline devclean.Baseline) (State, error) {
	return opts.DevState(ctx, conn, s.Kind, baseline)
}
