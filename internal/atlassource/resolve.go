package atlassource

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/hclext"
	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemaprojection"
	"ptah.run/core/schemasource"
	"ptah.run/core/selectext"
	"ptah.run/core/sqlext"
	"ptah.run/core/yamlext"
	"ptah.run/dbschema"
	"ptah.run/feature/pgextension"
	"ptah.run/feature/pgpublication"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasmigrateimport"
	"ptah.run/internal/atlasregistry"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/chpolicyexport"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/devclean"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/devlock"
	"ptah.run/internal/featureselect"
	"ptah.run/internal/migratesum"
	"ptah.run/internal/migrationreplay"
	"ptah.run/internal/ociartifact"
	"ptah.run/internal/providerurl"
	"ptah.run/internal/readscope"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/rundiag"
	"ptah.run/internal/schemaartifact"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/schemaselection"
	"ptah.run/internal/searchednames"
	"ptah.run/internal/sourcereaders"
	"ptah.run/internal/sqlschema"
	"ptah.run/internal/urlname"
	"ptah.run/internal/valuecontext"
	"ptah.run/migration/migrationfile"
)

// Runtime is what a resolution needs of the selected providers.
// *ptah.run/engine.Runtime implements it.
type Runtime interface {
	schemaext.ValueContextRuntime
	schemaext.TargetResolver
	schemaext.ConversionRuntime
	schemacomparison.Runtime
	yamlext.Runtime
	sqlext.Runtime
	hclext.Runtime
	coverage.Runtime
	selectext.Runtime
	schemaprojection.ReadBackRuntime
}

// ResolveOptions configures resolution of one classified desired-state set.
type ResolveOptions struct {
	// Runtime selects feature conversion services and codecs for this
	// resolution, and the owners a YAML source or a schema command's output
	// may declare. It is required, including for a source with no feature
	// declarations.
	Runtime Runtime
	// DatabaseURL supplies the target address for context binding and absolute
	// source references. The URL is never stored in the desired model or
	// included in source errors.
	DatabaseURL string

	// Dialect pins the SQL dialect used to parse local schema files and to
	// validate database-backed sources.
	Dialect string
	// NameFolding is how the server a local schema file is applied to
	// compares database and table names, from that connection's
	// [catalog.ServerInfo.NameFolding]; see
	// [ptah.run/internal/schemafile.Options.NameFolding]. The zero value is a
	// file read with no such connection.
	NameFolding catalog.NameFolding
	// DialectSource names what pinned Dialect (--url for schema apply;
	// --dev-url, --from, or --to for schema diff, or the dev database a
	// project file names). It is used in dialect-mismatch errors.
	DialectSource urlname.Source
	// DialectFromServer says Dialect was read from a connected server rather
	// than from a URL scheme. A database source is then held to it once the
	// source is connected, because only then are two servers being compared:
	// a MySQL-family scheme cannot tell MySQL from MariaDB, and a server can.
	// With a Dialect read from a scheme, the source is compared by its scheme
	// alone.
	DialectFromServer bool
	// ServerScope reads a database source whose MySQL-family URL names no
	// database as the whole server, every user database under its own name
	// (stokaro/ptah#3789). Without it such a URL is refused, as it is by a
	// caller written for one database. It never reaches the dev database,
	// which is reset.
	ServerScope bool
	// DevURL is the dev database URL used to replay migration-directory
	// sources.
	DevURL string
	// DevSource names DevURL in an error the way the operator gave it, and
	// --dev-url where it is the zero value: a native command that took the
	// URL from its project file names the project file.
	DevSource urlname.Source
	// Protected are the databases the dev database must not be: the target a
	// plan is computed for, and a database read as the other side of a
	// comparison. A dev database that replays a migration directory or holds
	// a materialized declaration is reset first, so each is compared live with
	// the dev database after it is connected and before it is reset; see
	// [devlock.EnsureDistinct]. A URL comparison of the same pair runs earlier
	// and cannot see an alias a connection pooler serves under another name.
	Protected []devlock.Protected
	// DevServerDisposable is the operator's declaration that the server
	// DevURL names is the run's own, as
	// [ptah.run/internal/devdocker.DisposableServerDeclared] resolved it. A
	// migration-directory replay then runs the statements whose effect reaches
	// past the dev database.
	DevServerDisposable bool
	// SchemaScope and SchemaScopeFlag limit an HCL desired state to one schema;
	// see [ptah.run/internal/schemafile.Options]. They are passed in
	// rather than derived from DevURL here because a verb with a target URL --
	// `schema apply` -- is limited by either one, and the caller is the only
	// layer that knows which flags it has.
	SchemaScope     string
	SchemaScopeFlag string
	// RequestedSchemas and UnrequestedSchemas hold an HCL desired state to a
	// selection; see [ptah.run/internal/schemafile.Options.RequestedSchemas].
	// A database source whose URL reads one schema is read at RequestedSchemas
	// instead where they name a schema it holds; see
	// [ResolveOptions.readSource].
	RequestedSchemas   []string
	UnrequestedSchemas schemafile.UnrequestedSchemaPolicy
	// RequestedSchemasOnly reads a database source at RequestedSchemas where
	// its URL pins no search_path too. Unset, such a source is read at every
	// schema, for a caller whose selection refuses an object that needs one of a
	// schema the run does not name. A caller that has no such refusal sets it,
	// and a sequence or a type of another schema is then no part of the desired
	// state.
	RequestedSchemasOnly bool
	// CurrentSchema is the one schema the URL of the current side reads, and
	// empty where that side is read across the realm or there is none. A run
	// that requests this schema alone compares it with the one schema of a
	// database source, whatever that one is called.
	CurrentSchema string
	// CurrentServer is what the connection the current side is read on says of
	// its server, and nil where a source is compared with no such read. The
	// statements of the plan run there, or are written for it. A database
	// source read at RequestedSchemas on an engine that resolves names along a
	// search path is read as that connection resolves them, so that an object
	// both sides hold has one text on both, and the text names on the target
	// the object it names in the source; see
	// [dbschema.DatabaseConnection.ReadSchemaNamedAs].
	CurrentServer *catalog.ServerInfo
	// CurrentPath reads the search path the session of CurrentServer searches. It
	// is asked only where such a source is read. A nil function, and an empty
	// path, leave the path to what CurrentServer says of it.
	CurrentPath func(context.Context) ([]string, error)
	// ConnectTimeout bounds opening a database-backed source and reading its
	// initial connection metadata. A zero value leaves the caller's context
	// deadline unchanged.
	ConnectTimeout time.Duration
	// DevLockHeld tells migration-directory resolution that the caller already
	// holds the dev database realm lock across a larger operation.
	DevLockHeld bool
	// DevLockTimeout bounds waiting for a replay to acquire the dev database.
	DevLockTimeout time.Duration
	// Schemas restricts introspection of database-backed sources (live database
	// URLs and replayed migration directories) to the named schema scopes.
	// Repeated and comma-separated values union deterministically; empty reads
	// the connection's default scope.
	//
	// Resolution must read what the caller asked for: a post-hoc filter over a
	// universe that was never introspected selects nothing, and nothing is
	// indistinguishable from an empty database.
	Schemas []string
	// Include and Exclude are the run's include and exclude selectors. A
	// database source, and a source replayed on the dev database, applies them
	// to the views its read holds no definition of before the read becomes the
	// desired schema (see [atlasfilter.UnreadViewsKept]), because that
	// conversion refuses every such view the read still holds, and a view the
	// run leaves out is not the run's to refuse. The rest of the selection is
	// the caller's, on [State.DB] and [State.Schema]. Empty keeps every such
	// view, so a caller that passes no selection refuses too much rather than
	// losing a view.
	Include, Exclude []string
	// IgnoreUnknownHCLNames accepts and drops schema-HCL names Ptah does not
	// model instead of refusing the file. Off by default: it belongs to the
	// Atlas-compatible command tree, which reads files written for another
	// tool, and not to Ptah's own commands, where an unmodeled name is a typo
	// worth naming. See [ptah.run/internal/schemafile.Options].
	IgnoreUnknownHCLNames bool
	// SQLTypeNames is what the column types of a SQL schema file mean on an
	// engine whose renderer maps portable type names. The zero value reads
	// them as portable names, as Ptah's own commands do; the Atlas-compatible
	// command tree reads them in the engine's own types. See
	// [ptah.run/internal/schemafile.Options.SQLTypeNames].
	SQLTypeNames sqlschema.TypeNames
	// ReportIgnored receives a warning line per name dropped under
	// IgnoreUnknownHCLNames. See
	// [ptah.run/internal/schemafile.Options.ReportIgnored]: the tolerance
	// and the reporting travel together, because matching a documented
	// tolerance in silence is the part stokaro/ptah#1709 named.
	ReportIgnored io.Writer
	// Vars supplies values for the `variable` blocks of an HCL schema file, as
	// `--var` spells them. See [ptah.run/internal/schemafile.Options].
	Vars []string
	// ValidateSchema applies a caller-selected policy after any source kind is
	// fully materialized and before the resolved state is returned. Nil accepts
	// every schema. The callback is interface-neutral: compatibility adapters
	// select policy without making this shared resolver depend on a CLI layer.
	ValidateSchema func(*schemamodel.Database) error
	// ValidateInspectedSchema replaces ValidateSchema for database-backed and
	// replayed migration-directory states. It lets an adapter distinguish
	// authored desired content from objects supplied by the target server.
	ValidateInspectedSchema func(*schemamodel.Database) error
	// ValidateInspectedDatabase applies a caller-selected policy while a live
	// database source or replayed migration-directory dev database is still
	// open. The schema list is the exact scope introspected into the returned
	// state. Nil performs no supplemental catalog work.
	ValidateInspectedDatabase func(*dbschema.DatabaseConnection, []string) error
	// ValidateMigrationSource applies a caller-selected policy to the stable,
	// checksum-verified snapshot of a migration-directory source before the dev
	// database is connected to or reset. Nil accepts every migration body.
	ValidateMigrationSource func(fs.FS) error
	// ValidateLocalSchemaSource applies a caller-selected policy to each local
	// schema path before it is parsed or a dev database is opened. Nil accepts
	// every source format supported by schemafile.
	ValidateLocalSchemaSource func(string) error
}

// State is one resolved desired-state. Resolution closes every connection it
// opens, so a State is pure data.
type State struct {
	// Kind is the concrete source kind the state was resolved from.
	Kind Kind
	// Schema is the desired-state schema IR.
	Schema *schemamodel.Database
	// DB is the introspected database state backing Schema for database and
	// migration-directory sources; nil for local schema files.
	DB *catalog.Database
	// DefaultSchema is the schema that owns unqualified objects for database
	// and migration-directory sources ("public" for PostgreSQL, the database
	// name for MySQL-family targets, "main" for SQLite); empty for local
	// schema files. Schema-scope filtering uses it to resolve unqualified
	// object names.
	DefaultSchema string
	// RealmScoped reports that a database source described the whole realm
	// rather than the one schema its URL named. It travels with DefaultSchema
	// because the two answer one question between them: which schema owns an
	// unqualified object, and whether an exclude pattern's leading segment is
	// that schema or an object in it (stokaro/ptah#1703). False for a local
	// schema file, which names no URL to be scoped by.
	RealmScoped bool
	// WholeServer reports that a database source is a whole MySQL or MariaDB
	// server; see [catalog.ServerInfo.WholeServer].
	WholeServer bool
	// AtRequestedSchemas reports that the source was read at the schemas the
	// run named, or at every schema of a database that resolves names along a
	// search path its URL does not pin, not at the one its URL selects. An
	// object read from DefaultSchema is then in DefaultSchema, beside the
	// objects of the other schemas, and stands for no object of another default
	// schema.
	AtRequestedSchemas bool
	// PlacedIn is the schema of the current side the objects of a source read at
	// one schema were placed in, where the two schemas differ
	// ([ptah.run/internal/atlasschema.PlaceInCurrentScope]). Empty where each
	// object keeps its schema.
	PlacedIn string
	// IdentifierSemantics is the identifier rules the server of a database
	// source resolved, among them the schema its unqualified names are in,
	// and nil for every other source. A comparison that holds no connection
	// to that server pairs names by these rather than by the dialect's
	// offline ones.
	IdentifierSemantics *identifier.Semantics
	// NameFolding is how the MySQL or MariaDB server of a database source, or
	// of the dev database a directory was replayed on, compares database and
	// table names, and [catalog.NameFoldingUnknown] for every other source; see
	// [catalog.ServerInfo.NameFolding]. A selection that holds no connection to
	// that server pairs the names it meets on both sides by it.
	NameFolding catalog.NameFolding
	// Environment is what the dev database held of its extensions and
	// publications before a migration directory was replayed there or a
	// declaration was created there, and empty for every other source. It is
	// the dev database's, not the source's: a comparison leaves it out with
	// [State.WithoutEnvironment].
	Environment devclean.Environment
	// EnvironmentState is the starting point of a dev database an atlas.hcl
	// docker block provisioned, when the state was read from one, and nil
	// otherwise. Like the extensions, it is the dev database's and not the
	// source's: a comparison leaves it out with [State.WithoutStartingPoint].
	EnvironmentState *catalog.Database
	// Server is what the connection the state was read on says of its server,
	// and nil for a state no database read produced. Its default schema and
	// search path are those the names of the read are written for, which are
	// the current side's where the read was made as [ResolveOptions.CurrentServer]
	// resolves names.
	Server *catalog.ServerInfo
	// Names is what the session the state was read on finds along its search
	// path. It is nil on an engine that searches none, and where the run named no
	// schemas.
	Names *searchednames.Names
	// NamesThere is what the database of the state holds along the search path of
	// [ResolveOptions.CurrentServer], where the read was made as that server
	// resolves names, and nil otherwise. The caller compares it with what that
	// server finds; see [RefuseHiddenNames].
	NamesThere *searchednames.Names
	// Address is the connection address of the database the state was read
	// from, a dev realm's own when it was read in one, and empty for a state
	// no database read produced. An executable provider binds every value it
	// reads to that database, so a comparison of two reads moves one side's
	// values to the other's context by it; see [valuecontext.Move]. It may
	// hold credentials and is never printed.
	Address string
}

// Holds is what the state holds of a dev database's environment: its
// extensions and publications, in the read and in the declaration.
func (s State) Holds() devclean.Environment {
	return devclean.ReadEnvironment(s.DB).Union(devclean.DeclaredEnvironment(s.Schema))
}

// HistoryTables is the rule for the migration history tables of the server a
// database state was read from, where configured names the ones the run knows
// of beside the Atlas table; see [atlasfilter.NewHistoryTables].
func (s State) HistoryTables(selections selectext.Set, dialect string, configured revisiontable.Tables) atlasfilter.HistoryTables {
	info := catalog.ServerInfo{
		Dialect: dialect, Schema: s.DefaultSchema, NameFolding: s.NameFolding,
		IdentifierSemantics: identifier.ForDialect(dialect),
	}
	if s.IdentifierSemantics != nil {
		info.IdentifierSemantics = *s.IdentifierSemantics
	}
	return atlasfilter.NewHistoryTables(selections, info, configured)
}

// WithoutHistoryTables returns the state without the migration history tables
// a database source holds: they record what was applied to that database, and
// a schema taken from it does not ask for them. A state read from any other
// source comes back as it is.
func (s State) WithoutHistoryTables(selections selectext.Set, dialect string) (State, error) {
	if s.Kind != KindDatabase {
		return s, nil
	}
	rule := s.HistoryTables(selections, dialect, revisiontable.Tables{})
	selectors, err := rule.In(s.DB, nil)
	if err != nil {
		return State{}, err
	}
	if s.DB, err = rule.Observed(s.DB, selectors); err != nil {
		return State{}, err
	}
	if s.Schema, err = rule.Desired(s.Schema, selectors); err != nil {
		return State{}, err
	}
	return s, nil
}

// StateRuntime converts a state in both directions for [State.WithoutStartingPoint]:
// a declaration into a catalog, and the filtered catalog back into a
// declaration with its target's comparison rules.
type StateRuntime interface {
	selectext.Runtime
	goschematodb.Runtime
	schemacomparison.Runtime
}

// WithoutStartingPoint returns the state without the objects of its dev
// database's starting point that other does not hold, so a comparison with
// other reads what the source built rather than what the dev database started
// from. A state read from no such dev database comes back as it is. See
// [devclean.Baseline.WithoutStartingPoint].
func (s State) WithoutStartingPoint(ctx context.Context, other State, dialect string, runtime StateRuntime) (State, error) {
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return State{}, err
	}
	if s.EnvironmentState == nil || s.DB == nil {
		return s, nil
	}
	declared := other.DB
	if declared == nil && other.Schema != nil {
		var err error
		declared, err = goschematodb.ToDBSchema(ctx, other.Schema, dialect, runtime)
		if err != nil {
			return State{}, err
		}
	}
	defaultSchema := cmp.Or(s.DefaultSchema, schemaselection.DialectDefault(dialect))
	filtered, err := devclean.WithoutKeptState(ctx, s.DB, s.EnvironmentState, declared, defaultSchema, runtime.Selections())
	if err != nil {
		return State{}, err
	}
	s.DB = filtered
	if s.Schema != nil {
		notDescribed := s.Schema.NotDescribed
		var err error
		s.Schema, err = DesiredFromRead(ctx, filtered, dialect, runtime)
		if err != nil {
			return State{}, err
		}
		s.Schema.NotDescribed = notDescribed
	}
	return s, nil
}

// WithoutEnvironment returns the state with its dev database's environment
// left out of what a comparison reads: the part of [State.Environment] the
// other side of the comparison does not hold, which declared names. A state
// read from no dev database comes back as it is. See
// [devclean.Baseline.WithoutEnvironment].
func (s State) WithoutEnvironment(declared devclean.Environment) State {
	filtered := devclean.WithoutKept(s.DB, s.Environment, declared)
	if filtered == s.DB {
		return s
	}
	s.DB = filtered
	if s.Schema != nil {
		kept := devclean.ReadEnvironment(filtered)
		schema := *s.Schema
		schema.FeatureObjects = pgextension.Select(s.Schema.FeatureObjects, func(name string) bool { return slices.Contains(kept.Extensions, name) })
		schema.FeatureObjects = pgpublication.Select(schema.FeatureObjects, func(name string) bool { return slices.Contains(kept.Publications, name) })
		s.Schema = &schema
	}
	return s
}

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
	return schemafile.Source{URL: s.Raw, VarValues: s.VarValues, VarsScoped: s.VarsScoped}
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

	// Which schemas this read covers is [schemascope.ReadNames]'s decision, not
	// this function's. Deriving it here is what made a database URL describe the
	// connected schema alone while `schema inspect` described the whole realm,
	// and the comparator -- which cannot tell a schema nobody read from a schema
	// nobody wants -- planned `DROP TABLE "extra"."b" CASCADE` off the
	// difference (stokaro/ptah#1276).
	readCtx := ctx
	if s.built {
		readCtx = readscope.Built(ctx)
	}
	read, err := opts.readSource(readCtx, conn)
	if err != nil {
		return fmt.Errorf("read %s database schema: %w", s.Flag, err)
	}
	schema := read.schema
	if opts.ValidateInspectedDatabase != nil {
		if err := opts.ValidateInspectedDatabase(conn, read.names); err != nil {
			return err
		}
	}
	convertible, err := opts.convertibleRead(schema, read.info)
	if err != nil {
		return fmt.Errorf("select %s database schema: %w", s.Flag, err)
	}
	desired, err := DesiredFromRead(ctx, convertible, conn.Info().Dialect, opts.Runtime)
	if err != nil {
		return fmt.Errorf("convert %s database schema: %w", s.Flag, err)
	}
	searched, err := opts.namesUsed(ctx, conn, &read)
	if err != nil {
		return fmt.Errorf("read %s database schema: %w", s.Flag, err)
	}
	return finish(State{
		Kind:                s.Kind,
		Names:               searched,
		NamesThere:          read.namesThere,
		Schema:              desired,
		DB:                  schema,
		DefaultSchema:       read.info.Schema,
		RealmScoped:         read.realmScoped(),
		WholeServer:         conn.Info().WholeServer,
		AtRequestedSchemas:  read.requested,
		IdentifierSemantics: new(read.info.IdentifierSemantics.Clone()),
		Server:              &read.info,
		NameFolding:         conn.Info().NameFolding,
		Address:             conn.Info().URL,
	}, conn)
}

// DevURLName is [ResolveOptions.DevSource], or --dev-url where it is the zero
// value.
func (o ResolveOptions) DevURLName() urlname.Source {
	return o.DevSource.Or(urlname.Flag("--dev-url"))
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
			state, err := s.DevState(ctx, replayConn, opts)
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
		append(LayoutReplayOptions(source.Layout), migrationreplay.LockTimeout(opts.DevLockTimeout))...,
	); err != nil {
		return errors.Join(finishErr, fmt.Errorf("%s %q: %w", s.Flag, source.Raw, err))
	}
	if finishErr != nil {
		return finishErr
	}
	return ctx.Err()
}

// DevState reads what a dev database session holds after the set's source
// was replayed or materialized on it, as the state of that source.
//
// The read covers the schemas [schemascope.ReadNames] selects rather than the
// dev connection's own schema alone: a directory or a schema file that creates
// a second schema describes it, and a read scoped to the connection's schema
// would report it as having created nothing there (stokaro/ptah#1276). The
// revision table is left out, and opts.ValidateInspectedDatabase runs on the
// session. opts.ValidateInspectedSchema does not; the caller runs it.
func (s Set) DevState(ctx context.Context, conn *dbschema.DatabaseConnection, opts ResolveOptions) (State, error) {
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return State{}, err
	}
	read, err := opts.readSource(readscope.Authored(ctx), conn)
	if err != nil {
		return State{}, fmt.Errorf("read dev database schema: %w", err)
	}
	schema := WithoutRevisionTable(read.schema, conn.Info())
	if opts.ValidateInspectedDatabase != nil {
		if err := opts.ValidateInspectedDatabase(conn, read.names); err != nil {
			return State{}, err
		}
	}
	convertible, err := opts.convertibleRead(schema, read.info)
	if err != nil {
		return State{}, fmt.Errorf("select dev database schema: %w", err)
	}
	desired, err := DesiredFromRead(ctx, convertible, conn.Info().Dialect, opts.Runtime)
	if err != nil {
		return State{}, fmt.Errorf("convert dev database schema: %w", err)
	}
	searched, err := opts.namesUsed(ctx, conn, &read)
	if err != nil {
		return State{}, fmt.Errorf("read dev database schema: %w", err)
	}
	return State{
		Kind:               s.Kind,
		Names:              searched,
		NamesThere:         read.namesThere,
		Schema:             desired,
		DB:                 schema,
		DefaultSchema:      read.info.Schema,
		RealmScoped:        read.realmScoped(),
		AtRequestedSchemas: read.requested,
		Server:             &read.info,
		NameFolding:        conn.Info().NameFolding,
		Address:            conn.Info().URL,
	}, nil
}

// sourceRead is one database read for a desired state.
type sourceRead struct {
	schema *catalog.Database
	// names are the schemas the read covers, and requested says the run named
	// them.
	names     []string
	requested bool
	// namesThere is [State.NamesThere].
	namesThere *searchednames.Names
	// info is what the read says of the server, with the default schema and
	// the search path the names of the read are written for.
	info catalog.ServerInfo
}

// realmScoped reports whether the read describes the whole realm rather than
// one schema.
func (r sourceRead) realmScoped() bool {
	return schemaselection.Realm(r.info.Dialect, r.info.URL, r.info.Schema)
}

// readSource reads the database conn is connected to as a desired state.
//
// The read covers o.Schemas, or else what the URL selects
// ([schemascope.ReadNames]). Where the URL selects one schema, it covers
// o.RequestedSchemas instead when the database holds one of them. The current
// side of the comparison is read at the requested schemas. Read at its default
// schema dbo alone, the desired database of `schema apply --schemas app` on
// SQL Server holds no object of app, and the plan drops every table the target
// holds there, while the two databases are equal.
//
// Requested schemas the database does not hold leave the read as it is: the
// run then compares the one schema of the source with the one schema of the
// target ([ptah.run/internal/atlasschema.PlaceInCurrentScope]). So does
// o.CurrentSchema, unless the read reports the database to hold it:
// `--url ...?search_path=a --to ...?search_path=b --schemas a` asks for the b
// of the source in the a of the target.
//
// A database whose URL pins no search_path is read at every schema then too,
// unless o.RequestedSchemasOnly is set. The selection leaves the others out,
// and it is what finds that a selected view reads a table of a schema the run
// does not name.
//
// Where the run names schemas, a read that covers them is made as
// o.CurrentServer resolves names; see [ResolveOptions.readInOwnSchemas].
func (o ResolveOptions) readSource(ctx context.Context, conn *dbschema.DatabaseConnection) (sourceRead, error) {
	info := conn.Info()
	names, err := schemascope.ReadNames(ctx, info, o.Schemas, conn)
	if err != nil {
		return sourceRead{}, err
	}
	if len(schemascope.UniqueNames(o.Schemas)) > 0 {
		return o.readInOwnSchemas(ctx, conn, names)
	}
	requested := schemascope.UniqueNames(o.RequestedSchemas)
	realm := schemaselection.Realm(info.Dialect, info.URL, info.Schema)
	if realm && len(requested) > 0 && schemaselection.SelectsThroughSearchPath(info.Dialect) {
		if o.RequestedSchemasOnly {
			names = requested
		}
		return o.readInOwnSchemas(ctx, conn, names)
	}
	schema, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, names)
	if err != nil {
		return sourceRead{}, err
	}
	read := sourceRead{schema: schema, names: names, info: info}
	if realm || len(requested) == 0 || info.Schema == "" {
		return read, nil
	}
	held := append([]string{info.Schema}, schema.SchemasOutOfScope...)
	requested, err = schemascope.Target{Info: info, Names: conn}.SpellAsHeld(ctx, requested, held)
	if err != nil {
		return sourceRead{}, err
	}
	known := slices.ContainsFunc(requested, func(name string) bool { return slices.Contains(held, name) })
	if !known && slices.Equal(requested, []string{o.CurrentSchema}) {
		return read, nil
	}
	at, err := o.readInOwnSchemas(ctx, conn, requested)
	if err != nil {
		return sourceRead{}, err
	}
	if !known && !slices.ContainsFunc(at.schema.Schemas, func(found catalog.Schema) bool { return found.Name != o.CurrentSchema }) {
		return read, nil
	}
	return at, nil
}

// NamesSearchedBy reads what the session of conn finds along its search path,
// and returns nil where [SearchedPath] says of none.
func NamesSearchedBy(ctx context.Context, conn *dbschema.DatabaseConnection) (*searchednames.Names, error) {
	searched, err := SearchedPath(ctx, conn)
	if err != nil || len(searched) == 0 {
		return nil, err
	}
	return searchednames.On(ctx, conn, searched)
}

// SearchedPath reads the search path of the session of conn. It is empty on an
// engine that searches none, and on a server that did not say what it searches
// when the connection was opened.
func SearchedPath(ctx context.Context, conn *dbschema.DatabaseConnection) ([]string, error) {
	info := conn.Info()
	if !schemaselection.SelectsThroughSearchPath(info.Dialect) || len(info.IdentifierSemantics.SearchPath) == 0 {
		return nil, nil
	}
	return searchednames.PathOf(ctx, conn)
}

// namesUsed reads what the session of conn finds along its search path, and
// what the definitions of the schemas the run names use of it. read.namesThere
// has the latter too then. A run that names no schemas is compared by none.
func (o ResolveOptions) namesUsed(ctx context.Context, conn *dbschema.DatabaseConnection, read *sourceRead) (*searchednames.Names, error) {
	schemas := schemascope.UniqueNames(slices.Concat(o.Schemas, o.RequestedSchemas))
	if len(schemas) == 0 {
		return nil, nil
	}
	names, err := NamesSearchedBy(ctx, conn)
	if err != nil || !names.Hiding() && !read.namesThere.Hiding() {
		return names, err
	}
	used, err := searchednames.UsedIn(ctx, conn, schemas)
	if err != nil {
		return nil, err
	}
	created := o.createdBy(read, schemas)
	if read.namesThere != nil {
		read.namesThere = read.namesThere.Using(used, created)
	}
	if names != nil {
		names = names.Using(used, created)
	}
	return names, nil
}

// createdBy reports whether a plan for schemas creates an object of read that
// the target lacks: one of a kind the read describes, in one of the schemas,
// that the selection of the run keeps. A selection the filter refuses keeps
// nothing here, and the comparison reports the refusal.
func (o ResolveOptions) createdBy(read *sourceRead, schemas []string) func(searchednames.Object) bool {
	kept := sync.OnceValue(func() *catalog.Database {
		selected, err := atlasfilter.ScopeDatabase(read.schema, atlasfilter.Scope{
			Schemas:               schemas,
			Include:               o.Include,
			Exclude:               o.Exclude,
			DefaultSchema:         read.info.Schema,
			RealmRelativePatterns: read.realmScoped(),
			Dialect:               read.info.Dialect,
			NameFolding:           read.info.NameFolding,
			Selections:            o.Runtime.Selections(),
		})
		if err != nil {
			return &catalog.Database{}
		}
		return selected
	})
	return func(object searchednames.Object) bool { return describes(kept(), read.info.Schema, object) }
}

// describes reports whether database holds object. defaultSchema is the schema
// of an object it holds without one.
func describes(database *catalog.Database, defaultSchema string, object searchednames.Object) bool {
	is := func(schema, name string) bool {
		return cmp.Or(schema, defaultSchema) == object.Schema && name == object.Name
	}
	table := func(held catalog.Table) bool { return is(held.Schema, held.Name) }
	switch object.Kind {
	case searchednames.Relation:
		return slices.ContainsFunc(database.Tables, table) ||
			slices.ContainsFunc(database.Views, func(held catalog.View) bool { return is(held.Schema, held.Name) }) ||
			slices.ContainsFunc(database.MatViews, func(held catalog.MaterializedView) bool { return is(held.Schema, held.Name) }) ||
			slices.ContainsFunc(database.Sequences, func(held catalog.Sequence) bool { return is(held.Schema, held.Name) })
	case searchednames.Function:
		return !object.Aggregate && slices.ContainsFunc(database.Functions, func(held catalog.Function) bool { return is(held.Schema, held.Name) })
	}
	if slices.ContainsFunc(database.Enums, func(held catalog.Enum) bool { return is(held.Schema, held.Name) }) || slices.ContainsFunc(database.Tables, table) {
		return true
	}
	features, err := database.FeatureObjects.All()
	return err == nil && slices.ContainsFunc(features, func(held schemaext.Object) bool {
		return held.Ref.Parent.Empty() && is(held.Ref.Schema.Source, held.Ref.Name.Source)
	})
}

// readInOwnSchemas reads the schemas names on conn, for a run that names the
// schemas it compares.
//
// Each object is then compared with the one of its schema in the current side,
// whose server may resolve an unqualified name in other schemas: a URL that
// pins search_path to b prints the default nextval('b.sq') of b.t as
// nextval('sq'), and one that pins a prints it whole. Compared as each session
// prints it, the default of two equal databases differs, and the plan writes
// nextval('sq') to a session that reads it as a.sq. The read is made as
// o.CurrentServer resolves names instead, and is refused where the connection
// cannot read them so.
//
// Where the two sessions search the same schemas already, the read is made as
// the connection stands: each side prints one text for one object then.
func (o ResolveOptions) readInOwnSchemas(ctx context.Context, conn *dbschema.DatabaseConnection, names []string) (sourceRead, error) {
	info := conn.Info()
	current, apart, err := o.resolvesNamesApart(ctx, conn)
	if err != nil {
		return sourceRead{}, err
	}
	if !apart {
		schema, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, names)
		return sourceRead{schema: schema, names: names, requested: true, info: info}, err
	}
	schema, named, err := conn.ReadSchemaNamedAs(ctx, current, names)
	if errors.Is(err, dbschema.ErrNamesNotMoved) {
		return sourceRead{}, fmt.Errorf("it is read with search_path %s and compared with a database read with %s, "+
			"so a name written without a schema could mean two objects; give both URLs the same search_path: %w",
			searchPathText(info), searchPathText(current), err)
	}
	if err != nil {
		return sourceRead{}, err
	}
	there, err := searchednames.On(ctx, conn, current.IdentifierSemantics.SearchPath)
	return sourceRead{schema: schema, names: names, requested: true, info: named, namesThere: there}, err
}

// resolvesNamesApart reports whether the session of conn and the one of
// o.CurrentServer print the name of one object in two ways: they resolve an
// unqualified name along two search paths, or one describes every schema of its
// database and names the schema of each object. It returns o.CurrentServer with
// the search path its session searches.
func (o ResolveOptions) resolvesNamesApart(ctx context.Context, conn *dbschema.DatabaseConnection) (catalog.ServerInfo, bool, error) {
	info := conn.Info()
	if o.CurrentServer == nil || !schemaselection.SelectsThroughSearchPath(info.Dialect) {
		return catalog.ServerInfo{}, false, nil
	}
	current := *o.CurrentServer
	if o.CurrentPath != nil {
		searched, err := o.CurrentPath(ctx)
		if err != nil {
			return catalog.ServerInfo{}, false, err
		}
		if len(searched) > 0 {
			current.IdentifierSemantics = current.IdentifierSemantics.Clone()
			current.IdentifierSemantics.SearchPath = searched
		}
	}
	own, err := SearchedPath(ctx, conn)
	if err != nil {
		return catalog.ServerInfo{}, false, err
	}
	apart := info.Schema != current.Schema ||
		!slices.Equal(own, current.IdentifierSemantics.SearchPath) ||
		schemaselection.Realm(info.Dialect, info.URL, info.Schema) != schemaselection.Realm(current.Dialect, current.URL, current.Schema)
	return current, apart, nil
}

// RefuseHiddenNames refuses a comparison of two databases where the text of a
// definition means one object in the source and another one in the target.
// source is what the desired state found along the search path both were read
// with, and target is what the database its definitions run on finds there. The
// text names no schema then: nextval('sq'), printed for public.sq, draws from
// a.sq where the target has one before it on the path. Nil on either side, which
// is a source read as its own session prints it, refuses nothing.
func RefuseHiddenNames(source, target *searchednames.Names) error {
	if source == nil || target == nil {
		return nil
	}
	conflict, found := source.Conflict(target)
	if !found {
		return nil
	}
	return fmt.Errorf("with search_path %s, a definition of the source that uses the %s %s of schema %s "+
		"would use the one of schema %s in the target; give the URL of the target a search_path of one schema",
		strconv.Quote(strings.Join(target.Path(), ",")), conflict.Source.Kind, strconv.Quote(conflict.Source.Name),
		strconv.Quote(conflict.Source.Schema), strconv.Quote(conflict.Target.Schema))
}

// searchPathText is the search path of the session info describes, as an error
// prints it.
func searchPathText(info catalog.ServerInfo) string {
	searched := info.IdentifierSemantics.SearchPath
	if len(searched) == 0 {
		searched = []string{info.Schema}
	}
	return strconv.Quote(strings.Join(searched, ","))
}

// convertibleRead is the read a database-backed source turns into its desired
// schema: read itself, with only the views it holds no definition of that the
// run's selection keeps. The conversion refuses every such view left;
// [State.DB] keeps them all, for the caller's selection. No source opts out of
// the refusal: a desired schema is something made from the read, and a read
// that only reports does not resolve a source.
func (o ResolveOptions) convertibleRead(read *catalog.Database, info catalog.ServerInfo) (*catalog.Database, error) {
	if read == nil || len(read.UnreadViews) == 0 {
		return read, nil
	}
	if len(o.Include) == 0 && len(o.Exclude) == 0 {
		return read, nil
	}
	kept, err := atlasfilter.UnreadViewsKept(read, atlasfilter.Scope{
		Include:       o.Include,
		Exclude:       o.Exclude,
		DefaultSchema: cmp.Or(info.Schema, schemaselection.DialectDefault(info.Dialect)),
		Dialect:       info.Dialect,
		NameFolding:   info.NameFolding,
		Selections:    o.Runtime.Selections(),
	})
	if err != nil {
		return nil, err
	}
	selected := *read
	selected.UnreadViews = kept
	return &selected, nil
}

// DesiredFromRead is the desired form of a database read: the schema a
// comparison reaches when the database, or a migration directory replayed on
// it, is the side to reach. What no source can declare is left out of it, with
// a warning on the run's stream, as a schema written from the read leaves it
// out (see [chpolicyexport.Declarable]): a ClickHouse row policy whose table
// is gone, and one the read could not describe. The read itself keeps both,
// so a comparison that takes the database as the current side still plans the
// removal of the first and keeps the second unless it drops the policy's
// view. Every conversion of a read into the side to reach goes through it, so
// the two sides of a comparison agree
// on what the read holds whichever path built them.
func DesiredFromRead(ctx context.Context, schema *catalog.Database, dialect string, runtime dbschematogo.Runtime) (*schemamodel.Database, error) {
	declarable, err := chpolicyexport.Declarable(ctx, rundiag.Stream(ctx), schema)
	if err != nil {
		return nil, err
	}
	return dbschematogo.ConvertDBSchemaToGoSchema(ctx, declarable, dialect, runtime)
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

// WithoutRevisionTable returns a copy of schema with the Atlas revision table
// and its indexes, constraints, and feature state removed, so replayed
// dev-database state only exposes the migrations' own objects. info is the
// server schema was read from, whose table name rules decide whether a table
// that differs from the revision table only in case is the revision table
// ([revisiontable.WithoutOn]).
func WithoutRevisionTable(schema *catalog.Database, info catalog.ServerInfo) *catalog.Database {
	return revisiontable.WithoutOn(schema, []string{revisiontable.Atlas}, info)
}
