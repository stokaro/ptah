package atlasschema

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"strings"
	"time"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/devclean"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/devlock"
	"ptah.run/internal/featureselect"
	"ptah.run/internal/migrationreplay"
	"ptah.run/internal/readscope"
	"ptah.run/internal/rolepassword"
	"ptah.run/internal/rolescope"
	"ptah.run/internal/schemacompare"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/schemastate"
	"ptah.run/internal/serverwide"
	"ptah.run/internal/sqlschema"
	"ptah.run/internal/urlname"
	"ptah.run/migration/migrationfile"
)

// InspectSourceOptions configures URL-driven Atlas schema inspection.
type InspectSourceOptions struct {
	// Runtime selects required feature conversion and reporting services.
	Runtime InspectRuntime
	// URLs are the raw inspection sources: a database URL, a local schema file,
	// a migration directory, or an env:// reference. Several local schema files
	// merge into one composite desired schema, the way every other verb that
	// takes repeated sources does; a database URL, a migration directory and an
	// env:// reference each have to stand alone, which ClassifySet enforces.
	URLs []string
	// URLFlag names the flag these values came from, so a refusal quotes the
	// flag the operator typed. Empty means --url, which is the Atlas-compatible
	// surface's spelling.
	URLFlag string
	// DevURL is the dev database used to evaluate non-database sources. The
	// dev database is reset destructively before the source is materialized
	// on it.
	DevURL string
	// DevSource names DevURL in an error the way the operator gave it. The
	// zero value is --dev-url; a native command that took the URL from its
	// project file passes [urlname.ProjectDev].
	DevSource urlname.Source
	// DevServerDisposable is the operator's declaration that the server
	// DevURL names is the run's own; see
	// [ptah.run/internal/migrationreplay.Options.DevServerDisposable].
	DevServerDisposable bool
	// Schemas restricts inspection to the named schema scopes.
	Schemas []string
	// Include positively selects the top-level resources inspection keeps,
	// with Atlas-style selectors. Empty keeps every inspected resource.
	Include []string
	// IncludeSource names where Include was written; see
	// [atlasfilter.Scope.IncludeSource].
	IncludeSource string
	// Exclude filters inspected resources with Atlas-style selectors.
	Exclude []string
	// ExcludeSources names where the run read each Exclude selector, for the
	// diagnostic about one that matched nothing; see
	// [atlasfilter.ExcludeSources]. Nil names every selector as --exclude's.
	ExcludeSources atlasfilter.ExcludeSources
	// Format is the Atlas --format value or Go template.
	Format string
	// NativeJSON preserves the scoped desired model through its feature codecs
	// for the named json format. Atlas templates retain their report shape.
	NativeJSON bool
	// Diagnostics receives non-fatal rendering diagnostics.
	Diagnostics io.Writer
	// SuppressRoleCoverageNote omits the Ptah-only role coverage note while
	// preserving every other selector and safety diagnostic.
	SuppressRoleCoverageNote bool
	// ProjectEnv expands env:// references through the evaluated atlas.hcl
	// environment.
	ProjectEnv atlassource.ProjectEnv
	// ConnectTimeout bounds the initial database connection attempts. Zero
	// disables the bound.
	ConnectTimeout time.Duration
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
	// ValidateDesiredSchema applies a caller-selected policy to authored local
	// schema sources before the dev database is reset. Live database and
	// migration-directory inspection are descriptions, not authored desired
	// schema documents, and do not use this hook.
	ValidateDesiredSchema func(*schemamodel.Database) error
	// ValidateRenderedVirtualTables applies to the SQLite virtual tables whose
	// module declaration the chosen rendering dropped.
	ValidateRenderedVirtualTables func(names []string) error
	// ValidateInspectedSchema applies after live or dev-database introspection,
	// before output or file exports.
	ValidateInspectedSchema func(*schemamodel.Database) error
	// PrepareInspectedSchema normalizes and validates the exact introspected
	// database snapshot that rendering and file exports consume.
	PrepareInspectedSchema func(context.Context, *catalog.Database, catalog.ServerInfo) (*catalog.Database, error)
	// ValidateLiveObject applies to catalog-only live or dev-database objects
	// before output or file exports. Nil avoids supplemental catalog reads.
	ValidateLiveObject func(LiveSchemaObject) error
	// ValidateMigrationSource applies to the stable migration-directory
	// snapshot before the dev database is connected to or reset.
	ValidateMigrationSource func(fs.FS) error
	// ValidateLocalSchemaSource applies to each local schema path before parsing
	// or dev-database work.
	ValidateLocalSchemaSource func(string) error
	// OmitAtlasRefusedBlocks is the Atlas-compatible surface's block-type
	// policy for rendered HCL; see [InspectOptions].
	OmitAtlasRefusedBlocks bool
	// CompatibilityHCLFraming is the Atlas-compatible surface's independent
	// single-document HCL framing policy; see [InspectOptions].
	CompatibilityHCLFraming bool
	// SQLCreationPlan is the Atlas-compatible surface's `sql` helper policy;
	// see [InspectOptions].
	SQLCreationPlan CreationPlanRuntime
	// DevURLDiagnostic lets the Atlas-compatible surface answer a --dev-url in
	// its own words before the shared resolution reaches it, and is nil on
	// every native path. It receives the value as written and the source that
	// needs the dev database, and it answers an absent value too: a nil return
	// lets the inspection go on, so a surface that sets it owns every verdict
	// on the value. Without it, a blank value is refused with
	// `--dev-url cannot be empty` and anything else goes on.
	//
	// It exists because the two surfaces owe different sentences for the same
	// value: the community binary reports a driver problem, and native Ptah
	// names the flag and quotes what the operator actually typed. For an absent
	// value the community binary's sentence depends on the source's format,
	// which is why the source travels with the value. Consulted here rather
	// than at the caller because only this function knows the source turned out
	// to need a dev database at all -- a database --url never reaches it, which
	// is the scope the community binary was measured to use.
	DevURLDiagnostic func(devURL string, source atlassource.Set) error
}

// ValidateInspectOptions runs every check [InspectSource] performs before it
// looks at the source at all: the output format, then the --exclude selectors,
// then the --include ones, in that order.
//
// It is exported so a caller that must do work BEFORE handing the source over
// can run these first and keep the argument error the operator would otherwise
// have got. `ptah schema inspect` is that caller: an `oci://` --schema-file is
// pulled from a registry before the source can be classified, and without this
// an invalid --format or a missing --dev-url would be reported as a registry
// dial failure after an authenticated network round trip — or after a timeout,
// on a registry that is merely slow. Local argument errors should not depend on
// a network.
//
// The order is part of the contract, not an implementation detail: it decides
// which message an invocation wrong in two ways receives, and the compat
// surface is measured against the pinned binary on exactly that.
func ValidateInspectOptions(opts InspectSourceOptions) error {
	if _, err := NormalizeInspectFormat(opts.Format); err != nil {
		return err
	}
	var selections selectext.Set
	if opts.Runtime != nil {
		selections = opts.Runtime.Selections()
	}
	if err := atlasfilter.ValidateExcludeSelectors(opts.Exclude, selections); err != nil {
		return err
	}
	// Malformed or unsupported --include selectors fail before any database is
	// contacted and before the dev database is reset.
	return atlasfilter.ValidateIncludeSelectors(opts.Include, selections)
}

// sourceFlag is the flag name a refusal quotes. The Atlas-compatible surface
// reads its source from --url and says so; the native command reads repeated
// --schema-file values and has to name that flag instead, or the operator is
// told to fix a flag their command does not have.
func (o InspectSourceOptions) sourceFlag() string {
	if o.URLFlag == "" {
		return "--url"
	}
	return o.URLFlag
}

// urlNames names the inspected URL and the dev URL in an error, as
// [InspectSourceOptions.sourceFlag] and [InspectSourceOptions.DevSource] do.
func (o InspectSourceOptions) urlNames() urlname.Names {
	return urlname.Names{Target: urlname.Flag(o.sourceFlag()), Dev: o.DevSource}
}

// ValidateNonDatabaseInspectPreconditions is [ValidateInspectOptions] plus the
// dev-database requirement, for a source already known not to be a database
// URL.
//
// A non-database source is materialized on --dev-url, so an absent one is an
// argument error rather than something to discover later. Callers that must
// fetch the source before it can be classified use this to answer that error
// without fetching anything. [InspectSource] reaches the same predicate through
// its own path, so the two cannot disagree about the message.
func ValidateNonDatabaseInspectPreconditions(ctx context.Context, opts InspectSourceOptions) error {
	if err := ValidateInspectOptions(opts); err != nil {
		return err
	}
	// The source is not classified yet on this path, so the surface is handed
	// an empty set; every caller of this function is native and sets no
	// surface diagnostic.
	if err := refuseInspectDevURL(opts.DevURL, atlassource.Set{}, opts.DevURLDiagnostic); err != nil {
		return err
	}
	return refuseInspectDevURLForm(ctx, opts.DevURL)
}

// refuseInspectDevURLForm answers every dev database URL verdict that is
// decidable from the URL text alone.
//
// It exists because stokaro/ptah#1468 turned `docker://` from a value this
// inspection refused into one it PROVISIONS, and the provisioning happens deep
// inside [inspectOnDev] -- after the source has been fetched. That moved a whole
// family of purely local argument errors back behind the registry, which is the
// defect stokaro/ptah#1496 fixed for --format, --include and --connect-timeout.
// Measured on a build of that merge: `--dev-url docker://nosuchengine/16/dev`
// with a local --schema-file answers `unsupported docker --dev-url engine
// "nosuchengine"`, and the same mistake with an oci:// --schema-file answered a
// registry dial failure instead. The rerouting-parameter refusal -- the one that
// stops a dev URL pointing the connection at a database the run then resets --
// was behind the registry too.
//
// The two checks are the two the run reaches anyway, in the order it reaches
// them: [atlassource.PinDialect] pins the dialect off --dev-url before any
// source is loaded, and [devdocker.Parse] is the first thing
// [devdocker.Provision] does. They are CALLED here rather than restated, so the
// message an operator sees is the same one either spelling of the invocation
// produces, and a verdict either function learns later is answered in front of
// the registry without this function being edited. That is the same reason
// resolveInspectLocals exists on the calling command: a hand-maintained list of
// the checks somebody remembered drifts, and has drifted, twice.
//
// It is separate from [refuseInspectDevURL] because that one owns the verdicts
// the two surfaces word differently; these are text facts both surfaces share.
//
// The value is NOT trimmed here. It is normalized once, by the command, so that
// every consumer judges the same bytes; trimming again would let the next
// caller reintroduce the disagreement that normalization removed.
func refuseInspectDevURLForm(ctx context.Context, devURL string) error {
	// No sets are passed: a caller reaching this has a source that is not a
	// database URL, so it contributes no dialect, and this computes exactly the
	// --dev-url half inspectOnDev computes from the same value.
	if _, _, err := atlassource.PinDialect(ctx, devURL, urlname.Source{}); err != nil {
		return err
	}
	if !devdocker.IsURL(devURL) {
		return nil
	}
	// A docker URL of an engine a provider provisions is the provider's to
	// read: the host's parser knows the images of the built-in engines only.
	if _, provided := devdocker.ExternalEngine(ctx, devURL); provided {
		return nil
	}
	_, err := devdocker.Parse(devURL)
	return err
}

// InspectSource classifies the --url inspection source and renders it with
// Atlas-compatible formatting. Database URLs are introspected directly. Local
// schema files and migration directories are evaluated on the --dev-url dev
// database, mirroring Atlas: the dev database is reset, the source is
// materialized on it (schema files executed, migration directories replayed),
// and the result is introspected so the output is normalized by a real
// database of the target dialect.
func InspectSource(ctx context.Context, opts InspectSourceOptions) (InspectResult, error) {
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return InspectResult{}, err
	}
	if err := ValidateInspectOptions(opts); err != nil {
		return InspectResult{}, err
	}
	ctx = atlasfilter.ReadScope(ctx, opts.Runtime.Selections(), opts.Exclude, opts.Include)
	set, err := atlassource.ClassifySet(opts.sourceFlag(), opts.URLs, opts.ProjectEnv, dbschema.NativeSources(ctx))
	if err != nil {
		return InspectResult{}, err
	}

	inspectOpts := InspectOptions{
		Runtime:                  opts.Runtime,
		DevURL:                   opts.DevURL,
		Names:                    opts.urlNames(),
		Schemas:                  opts.Schemas,
		Include:                  opts.Include,
		IncludeSource:            opts.IncludeSource,
		Exclude:                  opts.Exclude,
		ExcludeSources:           opts.ExcludeSources,
		Format:                   opts.Format,
		NativeJSON:               opts.NativeJSON,
		Diagnostics:              opts.Diagnostics,
		SuppressRoleCoverageNote: opts.SuppressRoleCoverageNote,
		OmitAtlasRefusedBlocks:   opts.OmitAtlasRefusedBlocks,
		CompatibilityHCLFraming:  opts.CompatibilityHCLFraming,
		SQLCreationPlan:          opts.SQLCreationPlan,
		PrepareSchema:            opts.PrepareInspectedSchema,
		ValidateSchema:           opts.ValidateInspectedSchema,
		ValidateLiveObject:       opts.ValidateLiveObject,

		ValidateRenderedVirtualTables: opts.ValidateRenderedVirtualTables,
	}
	if set.Kind == atlassource.KindDatabase {
		// The database is the source, so a MySQL-family URL naming none is
		// the whole server, as the pinned community binary reads it
		// (stokaro/ptah#3789).
		conn, err := connectInspectSource(ctx, set.Sources[0].Raw, opts.ConnectTimeout, dbschema.ConnectToServer)
		if err != nil {
			return InspectResult{}, fmt.Errorf("connect to %s: %w", opts.sourceFlag(), err)
		}
		defer dbschema.CloseAndWarn(conn)
		return Inspect(ctx, conn, inspectOpts)
	}
	return inspectOnDev(ctx, set, opts, inspectOpts)
}

// refuseInspectDevURL answers a dev database URL this inspection cannot use.
//
// A calling surface that supplies [InspectSourceOptions.DevURLDiagnostic] owns
// every verdict on the value, because the two surfaces owe different sentences
// for it. The Atlas-compatible surface answers a value made of spaces as a
// value the client layer cannot open, and an empty one with the community
// binary's sentence for the source's format. A surface that supplies none gets
// `--dev-url cannot be empty` for a blank value.
//
// A `docker://` value is not refused here outright: it is provisioned instead,
// by [devdocker.Resolve] further down, and the verdicts that remain for one are
// read from the URL text by [refuseInspectDevURLForm] and by [devdocker.Parse]
// itself, in the pinned binary's own words.
//
// The value is normalized here for the blank verdict only. What must NOT be
// normalized is the value handed to the provisioner: see [devdocker.Parse] for
// the leading space that is not whitespace around a docker URL but a value with
// no scheme at all.
func refuseInspectDevURL(
	devURL string,
	source atlassource.Set,
	surfaceDiagnostic func(string, atlassource.Set) error,
) error {
	if surfaceDiagnostic != nil {
		return surfaceDiagnostic(devURL, source)
	}
	if strings.TrimSpace(devURL) == "" {
		return errors.New("--dev-url cannot be empty")
	}
	return nil
}

// inspectOnDev evaluates a local-file or migration-directory inspection
// source on the dev database and renders the introspected result.
func inspectOnDev(
	ctx context.Context,
	set atlassource.Set,
	opts InspectSourceOptions,
	inspectOpts InspectOptions,
) (InspectResult, error) {
	if err := refuseInspectDevURL(opts.DevURL, set, opts.DevURLDiagnostic); err != nil {
		return InspectResult{}, err
	}
	devURL := strings.TrimSpace(opts.DevURL)
	// Pinned from the value as written: atlasurl trims any other URL itself,
	// and reads a docker URL as written, as the provisioner does.
	dialect, _, err := atlassource.PinDialect(ctx, opts.DevURL, opts.DevSource, set)
	if err != nil {
		return InspectResult{}, err
	}

	// Load and verify the source before the dev database is touched, so bad
	// sources fail without a destructive reset.
	var desired *schemamodel.Database
	var migrationSnapshot fs.FS
	switch set.Kind {
	case atlassource.KindLocalFile, atlassource.KindExternalSchema, atlassource.KindRemoteSchema, atlassource.KindCompositeSchema:
		desired, err = loadInspectDeclaration(ctx, set, opts, devURL, dialect)
		if err != nil {
			return InspectResult{}, err
		}
	case atlassource.KindMigrationDir:
		migrationSnapshot, err = set.CaptureMigrationSource(opts.ValidateMigrationSource)
		if err != nil {
			return InspectResult{}, err
		}
	default:
		return InspectResult{}, fmt.Errorf("%s: unresolved %s inspection source", opts.sourceFlag(), set.Kind)
	}
	if err := validateInspectDesiredSchema(desired, opts.ValidateDesiredSchema); err != nil {
		return InspectResult{}, err
	}
	declaredURL := devURL

	// The container is started here and not at the top of the function: every
	// refusal above is answerable from the URL text and the sources alone, and
	// paying two seconds of container start for a run that fails on a bad
	// schema file would be a worse answer to the same question.
	//
	// The value handed over is the operator's, not the trimmed copy above. A
	// leading space is not whitespace around a docker URL, it is a value with no
	// scheme at all, and the pinned binary answers it `parse open url: first
	// path segment in URL cannot contain colon` at exit 1. Normalizing first
	// promoted exactly that into a started container and an exit 0 -- the one
	// direction compatibility policy (a) forbids. The normalization this path
	// wants still happens; it happens to the answer.
	resolved, releaseDev, err := devdocker.Resolve(ctx, opts.DevURL, devdocker.Options{
		DeclaredDisposable: opts.DevServerDisposable,
	})
	if err != nil {
		return InspectResult{}, err
	}
	defer releaseDev()
	devURL = strings.TrimSpace(resolved)

	// A MySQL-family dev URL naming no database is a whole dev server, as the
	// pinned community binary v1.3.0 takes one here: measured on MySQL 8.4.11
	// and MariaDB 11.8.9, it creates the databases a schema file or directory
	// declares, reads them back, and leaves the dev server empty
	// (stokaro/ptah#3885). The claim below refuses a dev server that holds a
	// user database, so the reset drops only what this run created.
	devConn, err := connectInspectSource(ctx, devURL, opts.ConnectTimeout, dbschema.ConnectToServer)
	if err != nil {
		return InspectResult{}, fmt.Errorf("connect to %s: %w", opts.urlNames().DevSource(), err)
	}
	defer dbschema.CloseAndWarn(devConn)
	devConn.SchemaWriter().SetDryRun(false)
	desired, err = inspectDeclarationForServer(ctx, set, opts, declaredURL, dialect, devConn.Info().Dialect, desired)
	if err != nil {
		return InspectResult{}, err
	}

	switch set.Kind {
	case atlassource.KindMigrationDir:
		var rendered InspectResult
		err := migrationreplay.WithReplayedSnapshot(
			ctx,
			devConn,
			migrationSnapshot,
			migrationfile.DirFormatAtlas,
			func(replayConn *dbschema.DatabaseConnection, baseline devclean.Baseline) error {
				schema, validatedOpts, err := readValidatedInspectDevSchema(ctx, replayConn, inspectDevReadOptions{
					baseline:        baseline,
					inspect:         inspectOpts,
					withoutRevision: true,
				})
				if err != nil {
					return err
				}
				// A directory cannot say which extensions it means, since one
				// it creates IF NOT EXISTS is a no-op beside a kept one, so the
				// dev database's own are left out of what the directory built.
				schema = baseline.WithoutEnvironment(schema, devclean.Environment{})
				validatedOpts.identifiers = replayConn
				rendered, err = renderInspectStartingPoint(ctx, schema, nil, replayConn.Info(), baseline, validatedOpts)
				return err
			},
			append(set.Sources[0].ReplayOptions(), migrationreplay.AtlasEnv(opts.ProjectEnv.Config.EnvName))...,
		)
		if err != nil {
			return InspectResult{}, fmt.Errorf("%s %q: %w", opts.sourceFlag(), set.Sources[0].Raw, err)
		}
		return rendered, nil
	case atlassource.KindLocalFile, atlassource.KindExternalSchema, atlassource.KindRemoteSchema,
		atlassource.KindCompositeSchema:
		var rendered InspectResult
		err := withMaterializedDevSchema(
			ctx, opts.Runtime,
			devConn,
			desired,
			opts.Diagnostics,
			func(materializedConn *dbschema.DatabaseConnection, baseline devclean.Baseline) error {
				schema, validatedOpts, err := readValidatedInspectDevSchema(ctx, materializedConn, inspectDevReadOptions{
					baseline: baseline,
					inspect:  inspectOpts,
				})
				if err != nil {
					return err
				}
				schema = baseline.WithoutEnvironment(schema, devclean.DeclaredEnvironment(desired))
				// The document is made from the source as much as from the
				// dev read, so it keeps the source's account of itself: a
				// kind the file's `ptah:not-described` header leaves out is
				// one the dev database holds nothing of because the file
				// made no claim about it, and the read alone would render
				// that silence as a claim.
				schema.NotDescribed = schema.NotDescribed.Merge(desired.NotDescribed)
				if schema.FeatureCoverage, err = withSourceRangeLimits(schema.FeatureCoverage, desired.FeatureCoverage); err != nil {
					return err
				}
				declared, err := goschematodb.ToDBSchema(ctx, desired, materializedConn.Info().Dialect, opts.Runtime)
				if err != nil {
					return err
				}
				validatedOpts.identifiers = materializedConn
				rendered, err = renderInspectStartingPoint(ctx, schema, declared, materializedConn.Info(), baseline, validatedOpts)
				return err
			},
		)
		if err != nil {
			return InspectResult{}, err
		}
		return rendered, nil
	}
	return InspectResult{}, fmt.Errorf("%s: unresolved %s inspection source", opts.sourceFlag(), set.Kind)
}

// loadInspectDeclaration loads a local-file, external, remote or composite
// inspection source for dialect. [inspectOnDev] loads it for the dialect the
// dev URL's scheme names before the dev database is touched, and again for
// the dev server's where the two differ ([LoadedForAnotherDialect]).
func loadInspectDeclaration(
	ctx context.Context,
	set atlassource.Set,
	opts InspectSourceOptions,
	devURL, dialect string,
) (*schemamodel.Database, error) {
	if set.Kind == atlassource.KindLocalFile {
		if err := validateInspectLocalSources(set, opts.ValidateLocalSchemaSource); err != nil {
			return nil, err
		}
		// The source URL is the file itself, so --dev-url is the only URL that
		// can limit this run to a schema.
		schemaScope, schemaScopeFlag := schemafile.ScopeFromURLs(devURL, "", "")
		// LoadSources rather than the URL list: a source that came from an
		// atlas.hcl `data "hcl_schema"` block carries that block's `vars`, and
		// reading the raw URLs back out of the set would drop them. Measured on
		// the pinned Atlas community binary v1.3.0, `schema inspect --env local
		// --url env://src` against a file with a required variable the block
		// supplies is exit 0 there and was exit 1 here, `missing value for
		// required variable "tenant"`.
		schema, err := schemafile.LoadSources(ctx, set.SchemaFileSources(), schemafile.Options{
			Contexts:              opts.Runtime,
			YAML:                  opts.Runtime.YAML(),
			SQL:                   opts.Runtime.SQL(),
			HCL:                   opts.Runtime.HCL(),
			CoverageVocabulary:    opts.Runtime.CoverageVocabulary(),
			Relations:             featureselect.RelationsOf(opts.Runtime),
			DatabaseURL:           devURL,
			Dialect:               dialect,
			IgnoreUnknownHCLNames: opts.IgnoreUnknownHCLNames,
			SQLTypeNames:          opts.SQLTypeNames,
			ReportIgnored:         opts.Diagnostics,
			SchemaScope:           schemaScope,
			SchemaScopeFlag:       schemaScopeFlag,
			RequestedSchemas:      opts.Schemas,
			UnrequestedSchemas:    opts.UnrequestedSchemas,
			Vars:                  opts.Vars,
		})
		if err != nil {
			return nil, err
		}
		schemafile.ReportFunctionCycles(ctx, opts.Diagnostics, schema)
		return schema, nil
	}
	// Each resolves to a schema IR rather than to files: an external program
	// prints one, a registry artifact records one, and a composition merges
	// its parts into one. None has a single local path for the file loader
	// above to read. The file options reach a composition's local parts,
	// which load as the file arm above loads them; the other two kinds read
	// none of them.
	schemaScope, schemaScopeFlag := schemafile.ScopeFromURLs(devURL, "", "")
	state, err := set.Resolve(ctx, atlassource.ResolveOptions{
		Runtime:                   opts.Runtime,
		DatabaseURL:               devURL,
		Dialect:                   dialect,
		DialectSource:             opts.urlNames().DevSource(),
		ValidateLocalSchemaSource: opts.ValidateLocalSchemaSource,
		IgnoreUnknownHCLNames:     opts.IgnoreUnknownHCLNames,
		SQLTypeNames:              opts.SQLTypeNames,
		ReportIgnored:             opts.Diagnostics,
		SchemaScope:               schemaScope,
		SchemaScopeFlag:           schemaScopeFlag,
		RequestedSchemas:          opts.Schemas,
		UnrequestedSchemas:        opts.UnrequestedSchemas,
		Vars:                      opts.Vars,
	})
	if err != nil {
		return nil, err
	}
	return state.Schema, nil
}

// inspectDeclarationForServer returns desired, loaded for dialect, or the
// source loaded again for server where the dev server's dialect differs
// ([LoadedForAnotherDialect]). A migration directory loads no declaration, and
// desired is nil.
func inspectDeclarationForServer(
	ctx context.Context,
	set atlassource.Set,
	opts InspectSourceOptions,
	devURL, dialect, server string,
	desired *schemamodel.Database,
) (*schemamodel.Database, error) {
	if desired == nil || !LoadedForAnotherDialect(dialect, server) {
		return desired, nil
	}
	reloaded, err := loadInspectDeclaration(ctx, set, opts, devURL, server)
	if err != nil {
		return nil, err
	}
	if err := validateInspectDesiredSchema(reloaded, opts.ValidateDesiredSchema); err != nil {
		return nil, err
	}
	return reloaded, nil
}

func validateInspectLocalSources(set atlassource.Set, validate func(string) error) error {
	if validate == nil {
		return nil
	}
	for _, source := range set.Sources {
		if err := validate(source.Path); err != nil {
			return err
		}
	}
	return nil
}

func validateInspectDesiredSchema(desired *schemamodel.Database, validate func(*schemamodel.Database) error) error {
	if desired == nil || validate == nil {
		return nil
	}
	return validate(desired)
}

func withMaterializedDevSchema(
	ctx context.Context,
	service renderer.SchemaService,
	devConn *dbschema.DatabaseConnection,
	desired *schemamodel.Database,
	diag io.Writer,
	consume migrationreplay.Consumer,
) (resultErr error) {
	if err := schemaext.RequireRuntime(ctx, service); err != nil {
		return err
	}
	lock, err := devlock.Acquire(ctx, devConn, 0)
	if err != nil {
		return fmt.Errorf("acquire schema inspection dev database lock: %w", err)
	}
	defer func() {
		if releaseErr := lock.Release(); releaseErr != nil {
			resultErr = errors.Join(
				resultErr,
				fmt.Errorf("release schema inspection dev database lock: %w", releaseErr),
			)
		}
	}()

	ctx, settle := lock.Guard(ctx)
	return settle(materializeOnLockedDev(ctx, service, devConn, desired, diag, consume))
}

// materializeOnLockedDev is [withMaterializedDevSchema] for a caller that
// holds the dev database's lock already: `migrate diff` holds it across the
// whole run, and a second acquisition would wait for the first.
func materializeOnLockedDev(
	ctx context.Context,
	service renderer.SchemaService,
	devConn *dbschema.DatabaseConnection,
	desired *schemamodel.Database,
	diag io.Writer,
	consume migrationreplay.Consumer,
) error {
	return devConn.WithSession(ctx, func(materializedConn *dbschema.DatabaseConnection) (resultErr error) {
		baseline, err := devclean.Claim(ctx, materializedConn)
		if err != nil {
			return err
		}
		statements, err := renderMaterializedSchema(ctx, service, materializedConn, desired, diag)
		if err != nil {
			return err
		}
		// The statements name a variable in place of a secret the document
		// states, such as the password of a role.
		secrets, err := rolepassword.Declared(desired)
		if err != nil {
			return err
		}
		// Scoped before the reset, so a document that reaches outside the dev
		// database is refused with nothing on the dev database touched.
		statements, err = scopeMaterializationToDev(statements, materializedConn.Info())
		if err != nil {
			return fmt.Errorf("materialize schema on dev database: %w", err)
		}
		// Rendering completes before reset and before cleanup is armed. A failed
		// provider call must not trigger a dev-realm mutation on the way out.
		defer func() {
			if !devlock.MayClean(ctx) {
				// The realm's lock was lost, and another run may hold the
				// realm; settle says what was left. See devlock.MayClean.
				return
			}
			cleanupCtx, release := devclean.CleanupContext(ctx, devclean.CleanupGrace)
			defer release()
			if cleanupErr := devclean.DatabaseRealmKeeping(cleanupCtx, materializedConn, baseline); cleanupErr != nil {
				resultErr = errors.Join(
					resultErr,
					fmt.Errorf("clean dev database after schema inspection: %w", cleanupErr),
				)
			}
		}()
		if err := devclean.DatabaseRealmKeeping(ctx, materializedConn, baseline); err != nil {
			return fmt.Errorf("reset dev database: %w", err)
		}
		if err := executeApplyStatements(rolepassword.With(ctx, secrets), materializedConn.Writer(), statements); err != nil {
			return fmt.Errorf("materialize schema on dev database: %w", err)
		}
		run, err := serverwide.Of(materializedConn.Info().Dialect, statements).Declaring(desired.FeatureObjects)
		if err != nil {
			return err
		}
		return consume(materializedConn, baseline.WithRun(run))
	})
}

// LoadedForAnotherDialect reports whether a declaration loaded for the dialect
// a URL scheme names has to be loaded again for server, the dialect of the dev
// server it is created on. A MySQL-family scheme cannot tell MySQL from
// MariaDB, and the connection names the server. A SQL document keeps the table
// options it states, such as a default collation, among the properties of the
// dialect it is read for, so a document read for one and rendered for the
// other creates its tables without them: a schema file compared with the
// database built from it plans a change for every column that takes the
// table's collation. `schema apply` and `migrate diff` load a declaration for
// the server's dialect from the start; `schema test` reads its schema files
// again where this answers true.
func LoadedForAnotherDialect(loaded, server string) bool {
	return platform.NormalizeDialect(loaded) != platform.NormalizeDialect(server)
}

// renderMaterializedSchema prepares a complete render before resetting the
// dev database, excluding roles its server already owns.
func renderMaterializedSchema(
	ctx context.Context,
	service renderer.SchemaService,
	devConn *dbschema.DatabaseConnection,
	desired *schemamodel.Database,
	diag io.Writer,
) ([]string, error) {
	info := devConn.Info()
	desired, err := devMaterializableSchema(ctx, devConn, desired, diag)
	if err != nil {
		return nil, err
	}
	rendered, err := renderer.RenderSchema(ctx, service, renderer.SchemaRequest{
		Target: info.Dialect, Schema: desired, Capabilities: info.Capabilities, Identifiers: info.IdentifierSemantics,
	})
	if err != nil {
		return nil, fmt.Errorf("render schema DDL for dev database: %w", err)
	}
	return rendered.Statements, nil
}

// devMaterializableSchema returns the desired state with the roles the dev
// database's server already has taken out of it, and reports which ones on
// diag.
//
// The reset that precedes materialization empties the dev DATABASE, and a role
// is not in it -- roles are server-scoped, so a role any database on that
// server ever created is still there afterwards and `CREATE ROLE` for it fails
// at SQLSTATE 42710. That is what made Ptah's own inspect output unreplayable
// against a clean sibling database in the same cluster (stokaro/ptah#1267);
// see [rolescope.RolesToCreateOnDev] for the measurement and for why the role
// is skipped rather than refused or altered.
//
// The extra read is why this is guarded on the desired state declaring a role
// at all: a document with no role block is the common case, and it pays
// nothing. The read is the dev database's default scope rather than the
// caller's --schema selection on purpose. Only the ROLE lists are consulted,
// and their union is the set of roles the server has whatever schemas are in
// scope: what the selection moves is which of them are described, not which of
// them exist. See [catalog.Database.RolesOutOfScope].
//
// A role the server does not hold is created there only on a server the run
// owns or whose SQL it trusts; on any other server the materialization is
// refused before the dev database is reset, by the rule
// [devclean.RefuseUnconfinedRoles] holds, since nothing would drop the role.
//
// The other objects of the server a document declares, such as a ClickHouse
// settings profile or workload, take the same path, by
// [devclean.RefuseUnconfinedObjects]. Without it a file of a named collection,
// read through a dev database, would leave its credentials on that server.
//
// The desired state is copied rather than edited. Which roles one dev database
// happened to have is a fact about that database, not about the document, and
// the value belongs to a caller that may still use it -- retry against another
// dev database, or report what the source declared.
func devMaterializableSchema(ctx context.Context,
	devConn *dbschema.DatabaseConnection,
	desired *schemamodel.Database,
	diag io.Writer,
) (*schemamodel.Database, error) {
	if desired == nil {
		return desired, nil
	}
	serverObjects, err := serverObjectsOf(desired)
	if err != nil || len(desired.Roles) == 0 && len(serverObjects) == 0 {
		return desired, err
	}
	devSchema, err := dbschema.ReadSchemaWithSchemasContext(readscope.Authored(ctx), devConn, nil)
	if err != nil {
		return nil, fmt.Errorf("read dev database roles: %w", err)
	}
	create, alreadyOnServer := rolescope.RolesToCreateOnDev(
		desired.Roles,
		slices.Concat(devSchema.Roles, devSchema.RolesOutOfScope),
	)
	if err := devclean.RefuseUnconfinedRoles(ctx, devConn.Info(), roleNames(create)); err != nil {
		return nil, fmt.Errorf("materialize schema on dev database: %w", err)
	}
	held := make(map[objectidentity.Key]bool)
	var missing []string
	for _, object := range serverObjects {
		name := fmt.Sprintf("%s %q", object.Value.(schemaext.ServerObject).ServerObjectLabel(), object.Ref.Name.Source)
		if !devSchema.FeatureObjects.Has(object.Ref) {
			missing = append(missing, name)
			continue
		}
		held[object.Ref.Key()] = true
		if diag != nil {
			_, _ = fmt.Fprintf(diag, "note: the server hosting the dev database already holds the %s the schema declares, so it is not created there; "+
				"the inspected result describes it as the server has it.\n", name)
		}
	}
	if err := devclean.RefuseUnconfinedObjects(ctx, devConn.Info(), missing); err != nil {
		return nil, fmt.Errorf("materialize schema on dev database: %w", err)
	}
	if len(alreadyOnServer) == 0 && len(held) == 0 {
		return desired, nil
	}
	rolescope.ReportNotCreatedOnDev(diag, alreadyOnServer)
	materializable := *desired
	materializable.Roles = create
	materializable.FeatureObjects = desired.FeatureObjects.Select(func(ref objectidentity.ID) bool { return !held[ref.Key()] })
	return &materializable, nil
}

// serverObjectsOf returns the declared objects that belong to the whole server.
func serverObjectsOf(desired *schemamodel.Database) ([]schemaext.Object, error) {
	objects, err := desired.FeatureObjects.All()
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(objects, func(object schemaext.Object) bool {
		_, server := object.Value.(schemaext.ServerObject)
		return !server
	}), nil
}

// roleNames returns the names of roles, in order.
func roleNames(roles []schemamodel.Role) []string {
	names := make([]string, 0, len(roles))
	for _, role := range roles {
		names = append(names, role.Name)
	}
	return names
}

// inspectDevReadOptions says how a source that was materialized on the dev
// database is read back.
type inspectDevReadOptions struct {
	baseline        devclean.Baseline
	inspect         InspectOptions
	withoutRevision bool
}

// readValidatedInspectDevSchema reads back a source that was materialized on
// the dev database. It resolves scope exactly the way a database source does,
// so `schema inspect -u file://…` describes the same set of schemas the same
// URL would describe as a target.
func readValidatedInspectDevSchema(
	ctx context.Context,
	devConn *dbschema.DatabaseConnection,
	opts inspectDevReadOptions,
) (*catalog.Database, InspectOptions, error) {
	kinds := opts.inspect.Runtime.Codecs().ServerObjectKinds()
	schema, names, err := readInspectSchemaWithNames(opts.baseline.ReadContext(readscope.Authored(ctx), kinds), devConn, opts.inspect.Schemas)
	if err != nil {
		return nil, InspectOptions{}, fmt.Errorf("read dev database schema: %w", err)
	}
	if err := opts.baseline.RefuseUnread(schema, kinds); err != nil {
		return nil, InspectOptions{}, fmt.Errorf("read dev database schema: %w", err)
	}
	if err := opts.baseline.RestorePreview(schema); err != nil {
		return nil, InspectOptions{}, fmt.Errorf("restore replayed objects: %w", err)
	}
	if opts.withoutRevision {
		schema = schemastate.WithoutRevisionTable(schema, devConn.Info())
	}
	schema, err = prepareInspectSchema(ctx, schema, devConn.Info(), opts.inspect.PrepareSchema)
	if err != nil {
		return nil, InspectOptions{}, err
	}
	if err := validateInspectSchema(ctx, schema, devConn.Info().Dialect, opts.inspect); err != nil {
		return nil, InspectOptions{}, err
	}
	if err := ValidateLiveObjects(devConn, names, opts.inspect.ValidateLiveObject); err != nil {
		return nil, InspectOptions{}, err
	}
	validatedOpts := opts.inspect
	validatedOpts.PrepareSchema = nil
	validatedOpts.ValidateSchema = nil
	return schema, validatedOpts, nil
}

// connectInspectSource opens one connection with connect, bounding only the
// initial connection attempt by timeout: the connectors use their context for
// the verification ping and metadata queries, not for the returned
// connection's lifetime.
func connectInspectSource(
	ctx context.Context,
	url string,
	timeout time.Duration,
	connect func(context.Context, string) (*dbschema.DatabaseConnection, error),
) (*dbschema.DatabaseConnection, error) {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	return connect(ctx, url)
}

// renderInspectStartingPoint applies owner baseline selection before export.
func renderInspectStartingPoint(ctx context.Context, current, declared *catalog.Database, info catalog.ServerInfo, baseline devclean.Baseline, opts InspectOptions) (InspectResult, error) {
	filtered, err := baseline.WithoutStartingPoint(ctx, current, declared, schemacompare.DefaultSchemaOf(info), opts.Runtime.Selections())
	if err != nil {
		return InspectResult{}, err
	}
	return renderInspectSchema(ctx, filtered, info, opts)
}
