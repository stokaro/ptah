// Package atlassource classifies and resolves Atlas desired-state source URLs.
// One typed resolver keeps `--to` and `--from` handling identical across
// `schema apply`, `schema diff`, and `migrate diff`: local schema files,
// migration directories replayed on a dev database, directly connectable
// database URLs, and env:// references into the evaluated atlas.hcl
// environment.
//
// Classification and set rules are deterministic and documented:
//
//   - Every URL of one flag must classify as the same source kind.
//   - An env:// reference must be the flag's only value; it expands to the
//     selected env's configured sources, which are then re-classified under
//     the same rules.
//   - Database-URL, migration-directory, and external-schema sources accept
//     exactly one URL per flag; local schema files accept many.
//   - An env whose desired state is a declared atlas.hcl data.external_schema
//     source selects a program. Like Atlas, ptah-compat runs it without a
//     prompt. Native commands require --allow-config-exec or PTAH_ALLOW_CONFIG_EXEC=1.
//   - A local file:// or plain-path directory that contains an atlas.sum file
//     is a migration directory; any other directory keeps the pre-resolver
//     local-file behavior.
//   - An env whose desired state is a declared atlas.hcl data.composite_schema
//     source expands to one composite source whose parts are classified by
//     these rules; a part is a schema file or directory, an external schema
//     program, or a registry artifact.
//   - An atlas:// reference resolves against the OCI namespace
//     PTAH_ATLAS_REGISTRY names, and is refused when that variable is unset.
//   - Unsupported schemes (docker://-as-state and anything else) fail during
//     classification, before any target database is contacted.
package atlassource

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/zclconf/go-cty/cty"

	"ptah.run/config/projectconfig"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemasource"
	"ptah.run/dbschema"
	"ptah.run/internal/artifactstore"
	"ptah.run/internal/atlasmigrateimport"
	"ptah.run/internal/atlasprojectpath"
	"ptah.run/internal/atlasregistry"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/devlock"
	"ptah.run/internal/execpolicy"
	"ptah.run/internal/fileurl"
	"ptah.run/internal/pathguard"
	"ptah.run/internal/providerurl"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/schemaroot"
	"ptah.run/internal/urlname"
)

// Kind classifies one desired-state source URL. The values read naturally in
// error messages ("%q is a %s").
type Kind string

const (
	// KindLocalFile is a local schema file (.hcl, .yaml, .yml, or .sql) given
	// as a plain path or file:// URL.
	KindLocalFile Kind = "local schema file"
	// KindDatabase is a directly connectable database URL whose live schema is
	// introspected as the desired state.
	KindDatabase Kind = "database URL"
	// KindMigrationDir is a local migration directory (marked by atlas.sum)
	// that is replayed on a dev database to produce the desired state.
	KindMigrationDir Kind = "migration directory"
	// KindEnv is an env://<attribute> reference into the evaluated atlas.hcl
	// environment. ClassifySet expands it, so resolved sets never carry it.
	KindEnv Kind = "env reference"
	// KindRemoteSchema is an atlas.hcl `data "remote_schema"` block whose
	// artifact lives in an ordinary OCI registry. The schema is pulled and read
	// as the desired state, which is what lets one be distributed without a
	// hosted service (stokaro/ptah#1210).
	KindRemoteSchema Kind = "remote schema artifact"
	// KindExternalSchema is an atlas.hcl data.external_schema program whose
	// standard output is the desired state. It only ever appears through env
	// expansion of a selected env whose desired-state source is a declared
	// external schema data source.
	KindExternalSchema Kind = "external schema program"
	// KindCompositeSchema is an atlas.hcl `data "composite_schema"` block: an
	// ordered list of parts, each a desired state of its own, merged into one.
	// Like the external-schema kind it only appears through env expansion of
	// a selected env whose desired-state source names the block.
	KindCompositeSchema Kind = "composite schema"
)

// Source is one classified desired-state URL.
type Source struct {
	projectVars map[string]cty.Value
	// Raw is the URL as given (or as expanded from atlas.hcl).
	Raw string
	// Kind is the classified source kind.
	Kind Kind
	// Dialect is the normalized database dialect for database URL sources and
	// empty for every other source kind.
	Dialect string
	// Path is the resolved local filesystem path for local-file and
	// migration-directory sources, when it could be resolved.
	Path string
	// EnvAttr is the referenced attribute for env:// sources.
	EnvAttr string
	// OCIReference is the reference a [KindRemoteSchema] source pulls: an
	// oci://, s3://, gs:// or azureblob:// location, as every Ptah artifact
	// API accepts.
	OCIReference string
	// Backups are the repositories that mirror OCIReference, read when its
	// store is unavailable, as the atlas.hcl `schema.repo` block declares.
	Backups []string
	// FileSystem is the directory a project file already registered, and is
	// nil for every source that has a local path instead.
	//
	// A `migration.dir` naming a registry reference has NO local path: the
	// project loader registers a lazily-pulled read-only filesystem and leaves
	// an in-memory URL in its place. Resolving that URL as a path is what made
	// such a project answer "only local file:// migration directories are
	// supported" for a reference it was entitled to write (stokaro/ptah#1215).
	FileSystem fs.FS
	// Layout is the migration tool whose layout the files of a migration
	// directory follow, as the project declares it. The zero value is the
	// Atlas layout.
	Layout atlasmigrateimport.Format
	// Version is the inclusive Atlas revision key for a migration source.
	Version string
	// Command is the resolved external schema program for external-schema
	// sources; zero for every other kind. Its dialect hint is filled during
	// resolution.
	Command schemasource.Command
	// VarValues and VarsScoped carry the variable scope an atlas.hcl
	// `data "hcl_schema"` block puts around the files it selects. See
	// [ptah.run/internal/schemafile.Source].
	VarValues  map[string]string
	VarsScoped bool
	// Composite holds the parts of a [KindCompositeSchema] source, in the
	// order the block declares them, and is nil for every other kind.
	Composite []CompositePart
}

// ProjectEnv carries the evaluated atlas.hcl environment used to expand env://
// desired-state references.
type ProjectEnv struct {
	// Loaded reports whether an atlas.hcl environment was evaluated.
	Loaded bool
	// Config is the evaluated project configuration.
	Config projectconfig.Config
	// BaseDir is the atlas.hcl directory; relative env paths resolve against
	// it.
	BaseDir string
	// ProjectSourceURLs records, per desired-state flag, the URLs this run took
	// FROM the project's own schema sources rather than from the operator's
	// flag value. Only those URLs carry an atlas.hcl `data "hcl_schema"`
	// variable scope; see [ProjectEnv.SuppliedSource].
	//
	// The command is the only layer that knows the difference: by the time a
	// URL reaches classification it is a string like any other, and the same
	// file can be named both ways in one run.
	ProjectSourceURLs map[string][]string
	// Programs decides whether a program the project file names may run. It
	// is the policy of the binary that loaded the file, taken from its
	// command context; classification asks it before any database is
	// contacted, and the run asks the same policy again where the program
	// starts. The zero value refuses.
	Programs execpolicy.Policy
}

// RowFileRoots bounds the row files a desired state may make a command read, as
// [schemaroot.Of] does for rootDirs, and adds BaseDir where a schema file is an
// env:// reference: the rows beside the project's own schema are part of the
// project, as ptah-compat reads them.
func (e ProjectEnv) RowFileRoots(rootDirs, schemaFiles []string) []string {
	roots := schemaroot.Of(rootDirs)
	named := slices.ContainsFunc(schemaFiles, func(file string) bool {
		return strings.HasPrefix(strings.ToLower(strings.TrimSpace(file)), "env://")
	})
	if !e.Loaded || !named {
		return roots
	}
	return append(roots, schemaroot.Of([]string{e.BaseDir})...)
}

// SuppliedSource reports whether this run took rawURL for flag from the
// project's schema sources.
//
// The distinction is measured, not stylistic. With
// `data "hcl_schema" "app" { paths = ["s.hcl"] vars = { tenant = "acme" } }`
// and `env "local" { src = data.hcl_schema.app.url }`, on the pinned Atlas
// community binary and exit codes read from unpiped invocations:
//
//	schema apply --env local --dry-run                        -> 0, DEFAULT 'acme'
//	schema apply --env local --to file://s.hcl --dry-run       -> 1, missing value for required variable "tenant"
//	schema apply --env local --to file://s.hcl --var tenant=zzz --dry-run -> 0, DEFAULT 'zzz'
//
// So a file named by the flag keeps flag-variable precedence even when a data
// source in the loaded env selects the very same file. Attaching the block's
// vars to it made this binary exit 0 where that one exits 1, which is the
// violation AGENTS.md rule (a) names, and silently planned from the wrong
// values when --var was passed.
func (e ProjectEnv) SuppliedSource(flag, rawURL string) bool {
	trimmed := strings.TrimSpace(rawURL)
	return slices.ContainsFunc(e.ProjectSourceURLs[flag], func(candidate string) bool {
		return strings.TrimSpace(candidate) == trimmed
	})
}

// Set is the classified value of one desired-state flag (--from or --to).
// All sources of a set share one concrete kind; env:// references are already
// expanded.
type Set struct {
	atlasEnv string
	// Flag is the CLI flag the URLs came from, used in error messages.
	Flag string
	// Kind is the shared source kind of the set.
	Kind Kind
	// Sources are the classified URLs.
	Sources []Source
	// migrationSnapshot is the checksum-verified directory image captured by
	// PrepareMigrationSource. Keeping it on the immutable classified value lets
	// a command validate before unrelated database or lock work and then replay
	// those exact bytes instead of reopening the pathname.
	migrationSnapshot fs.FS
	// files are the schema file sources of a set that is one part of a
	// composite schema, holding the names of the other parts' `schema` blocks;
	// see [compositeFiles]. Nil reads Sources.
	files []schemafile.Source
	// held is the connection the caller holds that the database source is
	// read on; see [Set.ReadOn]. Nil opens the source from its URL.
	held *dbschema.DatabaseConnection
	// built says the caller built the database source from another source;
	// see [Set.BuiltByCaller].
	built bool
}

// ReadOn returns the set with its database read on conn, a connection the
// caller holds, which the resolution leaves open and the caller closes. It
// applies when the set is one database source, conn was opened with the
// source's URL, and conn's database lives in its one session
// ([dbschema.DatabaseConnection.SingleSession]): opened again by its URL, a
// private in-memory database is a new, empty one, and a comparison with it
// plans to drop everything the other side holds.
//
// Every other set, and a nil conn, returns the set as it is. A database a URL
// reaches from any connection is opened again, so the read gets a fresh
// session and the scope its own connection resolves.
//
// The connection is bound to this set rather than looked up by URL, since
// two private in-memory databases may be opened with one URL, and a lookup by
// URL would read one of them for both sides of a comparison.
func (s Set) ReadOn(conn *dbschema.DatabaseConnection) Set {
	if s.Kind != KindDatabase || len(s.Sources) != 1 || !conn.SingleSession() || conn.Info().URL != s.Sources[0].Raw {
		return s
	}
	s.held = conn
	return s
}

// BuiltByCaller returns the set with its database read as one the caller
// built from another source, as a derived rollback replays a migration
// directory on its dev database before it compares it ([readscope.Built]).
// It changes nothing for a set that is not a database.
func (s Set) BuiltByCaller() Set {
	s.built = s.Kind == KindDatabase
	return s
}

// PrepareMigrationSource captures and validates a migration-directory source
// before a caller starts unrelated database or lock work. The returned Set
// retains the stable snapshot for Resolve. Nil validators and non-migration
// sources are no-ops, preserving the full compatibility policy's behavior.
func (s Set) PrepareMigrationSource(validate func(fs.FS) error) (Set, error) {
	if s.Kind != KindMigrationDir || validate == nil {
		return s, nil
	}
	snapshot, err := s.CaptureMigrationSource(validate)
	if err != nil {
		return Set{}, err
	}
	s.migrationSnapshot = snapshot
	return s, nil
}

// CaptureMigrationSource returns the migrations of a set that holds one
// migration directory, as one stable snapshot in the Atlas layout, after
// validate has accepted it. A nil validate accepts every snapshot.
//
// The directory is read whichever way it arrived, a local path or a filesystem
// the project loader registered, and in the layout the project declares for it.
func (s Set) CaptureMigrationSource(validate func(fs.FS) error) (fs.FS, error) {
	source := s.Sources[0]
	fsys := source.FileSystem
	if fsys == nil {
		fsys = os.DirFS(source.Path)
	}
	snapshot, err := CaptureVerifiedMigrationFS(fsys, source.Raw, source.Layout)
	if err != nil {
		return nil, err
	}
	if validate != nil {
		if err := validate(snapshot); err != nil {
			return nil, err
		}
	}
	return snapshot, nil
}

// ValidateLocalSchemaSources applies validate to every local schema source in
// the already-classified set. It is deliberately separate from Resolve so a
// caller can enforce a source policy before opening an unrelated database or
// acquiring a lock. Nil and non-local sets are no-ops.
//
// The local-file parts of a composite schema are local sources too, and meet
// the same policy.
func (s Set) ValidateLocalSchemaSources(validate func(string) error) error {
	if validate == nil {
		return nil
	}
	for _, source := range s.Sources {
		switch source.Kind {
		case KindLocalFile:
			if err := validate(source.Path); err != nil {
				return err
			}
		case KindCompositeSchema:
			for _, part := range source.Composite {
				if part.Source.Kind != KindLocalFile {
					continue
				}
				if err := validate(part.Source.Path); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// fileDialects names each dialect that keeps its databases in files, which
// it does when its descriptor states a file scheme
// (descriptor.URLs.FileSchemes), and is empty for every other dialect.
var fileDialects = descriptortable.New(func(described descriptor.Dialect) string {
	if len(described.URLs.FileSchemes) == 0 {
		return ""
	}
	return described.Name
})

type sourceSchemeRole uint8

const (
	unreservedSourceScheme sourceSchemeRole = iota
	fileSourceScheme
	envSourceScheme
	atlasSourceScheme
	remoteSourceScheme
	compositeSourceScheme
	externalSourceScheme
)

// The same reservation drives source classification and explicit provider
// selection. A provider must not reinterpret a source protocol as a database.
var sourceSchemeRoles = map[string]sourceSchemeRole{
	"file":                                 fileSourceScheme,
	"env":                                  envSourceScheme,
	"atlas":                                atlasSourceScheme,
	projectconfig.RemoteSchemaMarkerScheme: remoteSourceScheme,
	projectconfig.CompositeSchemaMarkerScheme: compositeSourceScheme,
	"ptah-external-schema":                    externalSourceScheme,
}

// IsReservedScheme reports a source or dev-database protocol that cannot be
// assigned to a provider's database connector.
func IsReservedScheme(scheme string) bool {
	return sourceSchemeRoles[strings.ToLower(scheme)] != unreservedSourceScheme || atlasurl.IsDockerScheme(strings.ToLower(scheme))
}

// Classify determines the source kind of one desired-state URL. env://
// references are returned unexpanded; use ClassifySet to expand them against
// an evaluated atlas.hcl environment.
func Classify(rawURL string, databaseTargets map[string]string) (Source, error) {
	return classifyIn(rawURL, databaseTargets, atlasregistry.Storage{})
}

// opaqueFileDialect identifies a file-based database URL without "//".
// SQLite drive paths use this form so a drive letter cannot be read as
// a URL host. Both flag and environment sources must recognize it.
func opaqueFileDialect(base string) string {
	scheme, _, found := strings.Cut(base, ":")
	if !found {
		return ""
	}
	return fileDialects.Get(scheme)
}

// classifyIn is [Classify] with the storage an `atlas://` reference resolves
// beneath: the selected env's `schema.repo` block, or none.
func classifyIn(rawURL string, databaseTargets map[string]string, storage atlasregistry.Storage) (Source, error) {
	trimmed := strings.TrimSpace(rawURL)
	// Query parameters are cut before scheme detection so malformed values
	// keep the schema-file loader's error messages.
	base, _, hasQuery := strings.Cut(trimmed, "?")
	scheme, rest, hasScheme := strings.Cut(base, "://")
	if !hasScheme {
		if dialect := opaqueFileDialect(base); dialect != "" {
			return Source{Raw: trimmed, Kind: KindDatabase, Dialect: dialect}, nil
		}
		return classifyLocal(trimmed)
	}
	scheme = strings.ToLower(scheme)
	role := sourceSchemeRoles[scheme]
	switch {
	case role == fileSourceScheme:
		return classifyLocal(trimmed)
	case role == envSourceScheme:
		if hasQuery {
			return Source{}, errors.New("env:// desired-state references do not accept query parameters")
		}
		attr := strings.TrimSpace(rest)
		if attr == "" {
			return Source{}, errors.New("env:// desired-state reference is missing the env attribute (for example env://src)")
		}
		return Source{Raw: trimmed, Kind: KindEnv, EnvAttr: attr}, nil
	case databaseTargets[scheme] != "" && !IsReservedScheme(scheme):
		return Source{Raw: trimmed, Kind: KindDatabase, Dialect: databaseTargets[scheme]}, nil
	case platform.NormalizeDialect(scheme) != "":
		return Source{Raw: trimmed, Kind: KindDatabase, Dialect: platform.NormalizeDialect(scheme)}, nil
	case atlasurl.IsDockerScheme(scheme):
		return Source{}, fmt.Errorf("%s:// URLs provision Atlas dev databases and cannot be used as a desired-state source; pass a directly connectable database URL", scheme)
	case role == atlasSourceScheme:
		return classifyAtlasReference(trimmed, storage)
	case role == remoteSourceScheme:
		// Reserved for the same reason ptah-external-schema is, and refused for
		// a sharper one: `oci://` is deliberately NOT a desired-state scheme on
		// this surface, because the pinned community binary answers it with
		// `unknown driver "oci"` at exit 1 and AGENTS.md rule (a) forbids
		// exiting 0 where it exits 1. Only a declared data source mints this
		// marker, so the capability is reachable through the project file
		// without making the registry spelling acceptable on a flag.
		return Source{}, errors.New(
			projectconfig.RemoteSchemaMarkerScheme + ":// is a reserved internal marker scheme; " +
				"reference data.remote_schema.<name>.url from an atlas.hcl env src instead")
	case role == compositeSourceScheme:
		// Reserved like the other two markers: only a declared data source
		// mints it, and only a project file's own sources may carry it.
		return Source{}, errors.New(
			projectconfig.CompositeSchemaMarkerScheme + ":// is a reserved internal marker scheme; " +
				"reference data.composite_schema.<name>.url from an atlas.hcl env src instead")
	case role == externalSourceScheme:
		// The marker is minted internally when an atlas.hcl env src selects a
		// data "external_schema" source; spelled directly it must never reach
		// classification, so reject it here rather than relying on the
		// generic unknown-scheme default below staying strict.
		return Source{}, errors.New("ptah-external-schema:// is a reserved internal marker scheme; reference data.external_schema.<name>.url from an atlas.hcl env src instead")
	default:
		return Source{}, &UnsupportedSchemeError{Scheme: scheme}
	}
}

// UnsupportedSchemeError reports a desired-state URL whose scheme names no
// source kind this build resolves. It is the generic default of [Classify]:
// docker://, atlas:// and the reserved internal marker are refused by named
// branches above it and never produce this error.
//
// The type exists so a caller can recognize that verdict without matching the
// message, and it carries the scheme so a caller that words the refusal
// differently does not have to re-parse the URL. The Atlas-compatible surface
// is the caller that needs both: the pinned community binary answers an
// unknown scheme on `schema inspect --url` from its client layer rather than
// from a desired-state resolver, so internal/cli/atlas re-words exactly this verdict
// and leaves every other classification failure alone. Its Error text is the
// message this branch has always produced, so native Ptah is unchanged.
type UnsupportedSchemeError struct {
	// Scheme is the lowercased scheme that named no source kind.
	Scheme string
}

func (e *UnsupportedSchemeError) Error() string {
	if e.Scheme == "ent" {
		return `unsupported desired-state URL scheme "ent": use data.external_schema with the Go loader in examples/orm-loaders/ent`
	}
	return fmt.Sprintf(
		"unsupported desired-state URL scheme %q: supported sources are local schema files,"+
			" migration directories, database URLs, and env:// references",
		e.Scheme,
	)
}

// displayed is rawURL for an error. An atlas:// reference names an artifact, and
// every other source an address or a path.
func displayed(rawURL string) string {
	if atlasregistry.IsReference(strings.TrimSpace(rawURL)) {
		return artifactstore.RedactReference(rawURL)
	}
	return dburldisplay.Format(rawURL)
}

// ClassifySet classifies all URLs of one flag, expands env:// references
// through env, and enforces the one-kind-per-flag and multiplicity rules.
func ClassifySet(flag string, rawURLs []string, env ProjectEnv, databaseTargets map[string]string) (Set, error) {
	set := Set{Flag: flag, Kind: KindLocalFile, atlasEnv: env.Config.EnvName}
	for _, rawURL := range rawURLs {
		source, err := classifyIn(rawURL, databaseTargets, env.schemaStorage())
		if err != nil {
			return Set{}, fmt.Errorf("%s %q: %w", flag, displayed(rawURL), err)
		}
		if source.Kind != KindEnv {
			set.Sources = append(set.Sources, withProjectVarScope(source, env, flag))
			continue
		}
		if len(rawURLs) > 1 {
			return Set{}, fmt.Errorf("%s %q: an env:// desired-state reference must be the only %s value", flag, dburldisplay.Format(rawURL), flag)
		}
		expanded, err := expandEnv(source, env, databaseTargets)
		if err != nil {
			return Set{}, fmt.Errorf("%s %q: %w", flag, dburldisplay.Format(rawURL), err)
		}
		set.Sources = append(set.Sources, expanded...)
	}
	if err := set.validate(); err != nil {
		return Set{}, err
	}
	return set, nil
}

// withProjectVarScope attaches the variable scope an atlas.hcl
// `data "hcl_schema"` block puts around the file this source names.
//
// It runs for URLs that arrive already classified rather than through env://
// expansion, because that is how most of the compatibility tree reaches a
// project's schema sources: `schema apply`, `schema diff` and `migrate diff`
// resolve `projectCfg.SchemaSources` against the atlas.hcl directory and pass
// the resulting file:// URLs as --to. Only the external-schema shape reaches
// [expandEnvSchemaSources], which attaches the same scope on its own path.
//
// A URL the operator passed on the flag is left alone even when it names the
// very file a referenced data source selects: that fact reaches this layer as
// [ProjectEnv.ProjectSourceURLs], recorded by the command where it substitutes
// the project's sources, and [ProjectEnv.SuppliedSource] carries the measured
// reason. An empty record scopes nothing, so a command that never substitutes
// project sources -- and native Ptah, which passes a zero ProjectEnv -- keeps
// flag-variable precedence by construction.
func withProjectVarScope(source Source, env ProjectEnv, flag string) Source {
	if !env.Loaded || source.Kind != KindLocalFile {
		return source
	}
	source.projectVars = env.Config.SchemaVariables()
	if !env.SuppliedSource(flag, source.Raw) {
		return source
	}
	values, scoped := env.Config.SchemaSourceVars(source.Raw)
	if !scoped {
		return source
	}
	source.VarValues = values
	source.VarsScoped = true
	return source
}

func (s *Set) validate() error {
	for i, source := range s.Sources {
		if i == 0 {
			s.Kind = source.Kind
			continue
		}
		if source.Kind != s.Kind {
			first := s.Sources[0]
			return fmt.Errorf("%s mixes desired-state source kinds: %q is a %s, but %q is a %s; use one source kind per flag",
				s.Flag, displayed(first.Raw), first.Kind, displayed(source.Raw), source.Kind)
		}
	}
	if s.Kind != KindLocalFile && len(s.Sources) > 1 {
		return fmt.Errorf("%s accepts one %s desired-state source, got %d", s.Flag, s.Kind, len(s.Sources))
	}
	return nil
}

// DeclarativeLocalFiles reports whether every source in the set is a local
// schema file already written as a schema definition -- HCL or YAML -- rather
// than SQL a dev database has to replay to become one.
//
// It exists because "local file" is not one answer to "does this need a dev
// database". Measured against the pinned community binary with no --dev-url,
// which separates the two on every verb: `schema apply` accepts one and refuses
// the other, and `schema inspect` and `schema diff` refuse both in two different
// sentences (See: stands for the link the binary appends):
//
//	verb              file://x.hcl                file://x.sql
//	schema apply      applies                     --dev-url cannot be empty. See: …
//	schema inspect    --dev-url cannot be empty   --dev-url cannot be empty. See: …
//	schema diff       --dev-url cannot be empty   --dev-url cannot be empty. See: …
//
// The set must be declarative in FULL. A set mixing the two needs the dev
// database its SQL half needs -- and the community binary refuses that mixture
// earlier still, with `ambiguous schema: both SQL and HCL files found`
// (stokaro/ptah#1334).
//
// A schema directory is judged by what it holds, with the loader's own
// [schemafile.IsHCLSchemaDir]: a directory of .hcl files is declarative and a
// directory of .sql files is not. Judged by its name, a directory has no
// extension and reads as SQL, while the same binary applies
// `schema apply --to file://hcldir` with no dev database (stokaro/ptah#3676).
//
// YAML is Ptah's own spelling of the same declarative document and is treated
// with HCL for the reason AGENTS.md gives: compatibility never removes a
// capability. There is no community-binary answer to match for it, because that
// binary has no YAML source at all.
func (s Set) DeclarativeLocalFiles() bool {
	if s.Kind != KindLocalFile || len(s.Sources) == 0 {
		return false
	}
	for _, source := range s.Sources {
		if !declarativeLocalFile(source.Path) {
			return false
		}
	}
	return true
}

// declarativeLocalFile reports whether path is one local schema source already
// written as a schema definition. See [Set.DeclarativeLocalFiles].
func declarativeLocalFile(path string) bool {
	if info, err := os.Stat(path); err == nil && info.IsDir() {
		return schemafile.IsHCLSchemaDir(path)
	}
	switch strings.ToLower(filepath.Ext(path)) {
	case ".hcl", ".yaml", ".yml":
		return true
	default:
		return false
	}
}

// EnsureDevDatabase verifies that sources requiring a dev-database replay have
// one configured. The returned error is deterministic and reported before any
// target database is contacted.
func (s Set) EnsureDevDatabase(devURL string) error {
	if s.Kind != KindMigrationDir || strings.TrimSpace(devURL) != "" {
		return nil
	}
	return fmt.Errorf("%s %q is a migration directory; --dev-url is required to replay it on a dev database", s.Flag, s.Sources[0].Raw)
}

// EnsureDevIsolation rejects a database desired-state source that identifies
// the same database as devURL. Destructive dev workflows must snapshot the
// desired state before resetting the dev database, and an aliased source would
// still destroy the user's desired state after that snapshot. PostgreSQL
// endpoints with the same database name are compared live before reset.
//
// A `docker://` devURL names a container that does not exist yet, so it cannot
// be the source, and the question is not asked of it. Skipping is not a
// convenience: [atlasurl.MayAddressSameDatabase] cannot parse a docker URL and
// returns an error, so before this guard existed a database `--to` with a
// docker dev database failed `compare --to database identity with --dev-url:
// unsupported database URL dialect` and never reached the provisioner at all --
// measured, where the pinned community binary v1.3.0 exits 0 on the same argv.
//
// Teaching that comparison to parse docker URLs instead would be the wrong fix
// and a dangerous one. It fails CLOSED -- an identity whose database name it
// cannot read returns "may be the same" -- so a docker URL carrying no
// recognizable database name would come back true and refuse every legitimate
// run with a sentence about an alias that does not exist.
//
// A devURL whose provider in ctx creates dev realms is not asked either: its
// dev database is a realm the run creates, which is not the database the URL
// names (see [devdocker.ResolvedPerRun]). Every caller hands [Set.DevProtected]
// to the reset, which compares the connections.
func (s Set) EnsureDevIsolation(ctx context.Context, devURL string) error {
	if s.Kind != KindDatabase || len(s.Sources) == 0 || strings.TrimSpace(devURL) == "" {
		return nil
	}
	if devdocker.ResolvedPerRun(ctx, devURL) {
		return nil
	}
	// A URL naming no MySQL-family database is a whole server, and every
	// such URL "may" address the same database as any other, so this
	// comparison would refuse every server pair. The pair is compared live
	// instead, by server identity, through [Set.DevProtected], which every
	// caller that resets the dev database hands to the reset.
	if namesAWholeMySQLServer(s.Sources[0].Raw) || namesAWholeMySQLServer(devURL) {
		return nil
	}
	same, err := atlasurl.MayAddressSameDatabaseBeforeLiveCheck(s.Sources[0].Raw, devURL)
	if err != nil {
		return fmt.Errorf("compare %s database identity with --dev-url: %w", s.Flag, err)
	}
	if same {
		return s.devIsolationError()
	}
	return nil
}

// namesAWholeMySQLServer reports whether rawURL is a MySQL-family URL that
// names no database.
func namesAWholeMySQLServer(rawURL string) bool {
	parsed, err := atlasurl.ParseMySQLURL(rawURL)
	return err == nil && parsed.Database() == ""
}

// DevProtected is the database this set reads, as the dev database must not
// be it: a [devlock.Protected] carrying the refusal EnsureDevIsolation gives.
// It is empty for a set that reads no database.
//
// EnsureDevIsolation compares URLs, before anything is connected, and cannot
// see every alias. A caller that resets the dev database hands these to
// [ResolveOptions.Protected], or to [devlock.EnsureDistinct] itself, so the
// same pair is compared live before the reset.
func (s Set) DevProtected() []devlock.Protected {
	if s.Kind != KindDatabase || len(s.Sources) == 0 {
		return nil
	}
	return []devlock.Protected{{URL: s.Sources[0].Raw, Refusal: s.devIsolationError()}}
}

// devIsolationError is the refusal of a dev database that is this set's
// database, by URL or by what the server answers.
func (s Set) devIsolationError() error {
	return fmt.Errorf("%s database must differ from --dev-url because the dev database is reset during planning", s.Flag)
}

// ImpliedDialect returns the dialect implied by a database-URL set. Local-file
// and migration-directory sets imply no dialect.
func (s Set) ImpliedDialect() string {
	if s.Kind != KindDatabase || len(s.Sources) == 0 {
		return ""
	}
	return s.Sources[0].Dialect
}

// PinDialect determines the SQL dialect shared by the dev database and all
// database desired-state sources. Precedence is deterministic: the dev URL
// pins first, then each set in argument order. Every later database source
// must match the pinned dialect as atlasurl.SchemeDialectMatches compares
// them, since every dialect here is read from a URL scheme. dev names the dev
// URL, --dev-url where it is the zero value, and the returned source names
// the pinning source for error messages; the dialect is empty when nothing
// pins one. A dev URL of an
// engine only a provider serves pins the provider's target, as the selection
// on ctx names it.
func PinDialect(ctx context.Context, devURL string, dev urlname.Source, sets ...Set) (dialect string, pinnedBy urlname.Source, err error) {
	dialect, err = providerurl.Dialect(ctx, devURL)
	if err != nil {
		return "", urlname.Source{}, err
	}
	pinnedBy = dev.Or(urlname.Flag("--dev-url"))
	for _, set := range sets {
		implied := set.ImpliedDialect()
		if implied == "" {
			continue
		}
		if dialect == "" {
			dialect, pinnedBy = implied, urlname.Flag(set.Flag)
			continue
		}
		if !atlasurl.SchemeDialectMatches(implied, dialect) {
			return "", urlname.Source{}, fmt.Errorf("%s database dialect %q does not match %s", set.Flag, implied, pinnedBy.Attribute("dialect", dialect))
		}
	}
	return dialect, pinnedBy, nil
}

// classifyLocal keeps the pre-resolver local-file behavior byte-identical:
// path extraction (and its errors) delegate to the schema-file loader, and
// only an existing directory that contains an atlas.sum file becomes a
// migration directory.
func classifyLocal(rawURL string) (Source, error) {
	base, rawQuery, _ := strings.Cut(rawURL, "?")
	path, err := schemafile.LocalFilePath(base)
	if err != nil {
		return Source{}, err
	}
	resolved, err := pathguard.ResolveCLIPath(path)
	if rawQuery != "" && (err != nil || !atlasprojectpath.IsMigrationDirectory(resolved)) {
		_, err := schemafile.LocalFilePath(rawURL)
		return Source{}, err
	}
	if err != nil {
		// The schema-file loader reports unresolvable paths itself; classify
		// as a local file so its error message is preserved.
		return Source{Raw: rawURL, Kind: KindLocalFile, Path: path}, nil
	}
	info, err := os.Stat(resolved)
	if err != nil || !info.IsDir() {
		return Source{Raw: rawURL, Kind: KindLocalFile, Path: resolved}, nil
	}
	if atlasprojectpath.IsMigrationDirectory(resolved) {
		query, err := url.ParseQuery(rawQuery)
		if err != nil {
			return Source{}, fmt.Errorf("parse migration source query: %w", err)
		}
		layout, err := migrationDirLayout("", query)
		if err != nil {
			return Source{}, err
		}
		return Source{Raw: rawURL, Kind: KindMigrationDir, Path: resolved, Layout: layout, Version: query.Get("version")}, nil
	}
	return Source{Raw: rawURL, Kind: KindLocalFile, Path: resolved}, nil
}

// EnvAttrs are the env:// attributes an env reference may name, in the order
// they are listed to the user. It is the single source of truth for both the
// expansion switch below and the native binary's refusal, so a surface that
// grows an attribute cannot leave the other advertising the old list.
var EnvAttrs = []string{"src", "schema.src", "url", "dev", "migration", "migration.dir"}

// ValidateEnvAttr reports whether attr names a supported env:// attribute,
// returning the shared diagnostic when it does not.
func ValidateEnvAttr(attr string) error {
	if slices.Contains(EnvAttrs, attr) {
		return nil
	}
	return fmt.Errorf(
		"unsupported env:// attribute %q: supported attributes are %s",
		attr,
		joinEnvAttrs(),
	)
}

// joinEnvAttrs renders the attribute list as prose: "a, b, and c".
func joinEnvAttrs() string {
	if len(EnvAttrs) < 2 {
		return strings.Join(EnvAttrs, "")
	}
	return strings.Join(EnvAttrs[:len(EnvAttrs)-1], ", ") + ", and " + EnvAttrs[len(EnvAttrs)-1]
}

func expandEnv(source Source, env ProjectEnv, databaseTargets map[string]string) ([]Source, error) {
	if !env.Loaded {
		return nil, errors.New("env:// desired-state references require an evaluated atlas.hcl project configuration; pass --config and --env to select one")
	}
	switch source.EnvAttr {
	case "src", "schema.src":
		return expandEnvSchemaSources(source, env, databaseTargets)
	case "url":
		return expandEnvDatabaseURL(source.EnvAttr, env.Config.DatabaseURL, databaseTargets)
	case "dev":
		return expandEnvDatabaseURL(source.EnvAttr, env.Config.DevURL, databaseTargets)
	case "migration", "migration.dir":
		return expandEnvMigrationDir(env)
	default:
		value, found := env.Config.SchemaEnvAttribute(source.EnvAttr)
		if !found {
			return nil, ValidateEnvAttr(source.EnvAttr)
		}
		if value.Type() != cty.String || value.IsNull() || !value.IsKnown() {
			return nil, fmt.Errorf("env://%s must resolve to a string", source.EnvAttr)
		}
		expanded, err := classifyEnvValue(value.AsString(), env.BaseDir, databaseTargets, env.schemaStorage())
		if err != nil {
			return nil, err
		}
		expanded.projectVars = env.Config.SchemaVariables()
		return []Source{expanded}, nil
	}
}

func expandEnvSchemaSources(source Source, env ProjectEnv, databaseTargets map[string]string) ([]Source, error) {
	if len(env.Config.SchemaSources) == 0 {
		if envSelectsExternalSchema(env) {
			return expandEnvExternalSchema(source, env)
		}
		return nil, errors.New("the selected atlas.hcl env does not define schema sources (env.src or env.schema.src)")
	}
	sources := make([]Source, 0, len(env.Config.SchemaSources))
	for _, value := range env.Config.SchemaSources {
		if composite, ok := env.Config.CompositeSchema(value); ok {
			source, err := classifyCompositeSchema(value, composite, env, databaseTargets)
			if err != nil {
				return nil, fmt.Errorf("atlas.hcl schema source: %w", err)
			}
			sources = append(sources, source)
			continue
		}
		source, err := classifyEnvValue(value, env.BaseDir, databaseTargets, env.schemaStorage())
		if err != nil {
			return nil, fmt.Errorf("atlas.hcl schema source %q: %w", value, err)
		}
		// The scope is attached to the URL the project file minted, not to the
		// resolved path, because the project file is the only layer that knows
		// which data source produced which entry.
		source.VarValues, source.VarsScoped = env.Config.SchemaSourceVars(value)
		source.projectVars = env.Config.SchemaVariables()
		sources = append(sources, source)
	}
	return sources, nil
}

// externalSchemaOrigin names an atlas.hcl external schema program for the
// program policy and for its refusal.
const externalSchemaOrigin = `atlas.hcl data "external_schema"`

// expandEnvExternalSchema turns the selected env's external schema program
// into a desired-state source. The program is repository-controlled code
// reached through a project file, so the binary's program policy is asked here,
// during classification, before any database is contacted; the run asks it
// again where the program starts.
func expandEnvExternalSchema(source Source, env ProjectEnv) ([]Source, error) {
	external := env.Config.ExternalSchema
	if err := env.Programs.Authorize(externalSchemaOrigin, external.Program); err != nil {
		return nil, err
	}
	return []Source{{
		Raw:  source.Raw,
		Kind: KindExternalSchema,
		Command: schemasource.Command{
			Origin:  externalSchemaOrigin,
			Args:    slices.Clone(external.Program),
			Format:  external.Format,
			Dir:     external.WorkingDir,
			Timeout: external.Timeout,
			Env:     slices.Clone(external.Env),
			Secrets: slices.Clone(external.Secrets),
		},
	}}, nil
}

// envSelectsExternalSchema reports whether the selected env's desired state is
// the declared external schema program rather than ordinary schema sources.
//
// The gate above and the expansion below both ask this, and they have to agree:
// a gate testing a different condition would either refuse an env that runs no
// program or let one run unguarded.
func envSelectsExternalSchema(env ProjectEnv) bool {
	return len(env.Config.SchemaSources) == 0 && len(env.Config.ExternalSchema.Program) > 0
}

// classifyEnvValue classifies one env-provided source value. Relative local
// paths resolve against the atlas.hcl directory; non-file URLs classify under
// the standard rules.
// classifyAtlasReference decides what an `atlas://` desired state means here.
//
// The vendor spelling names a repository in a hosted namespace. Ptah has no
// hosted namespace, so the reference means nothing until an operator says which
// registry it stands for -- which is exactly what PTAH_ATLAS_REGISTRY is, and
// what `data "remote_schema"` already resolves through.
//
// # Why the variable decides it rather than the scheme
//
// Refusing outright cost a capability the repository already had: the artifact
// is an ordinary OCI one, `schema push` writes it, and `data "remote_schema"`
// reads it. Accepting outright would break the other half -- the community
// binary answers this spelling from an account nobody here has, and rule 1 of
// docs/conformance.md is that nothing may succeed on Ptah which that binary
// refuses.
//
// The variable settles both. Unset, the refusal is what it always was, and a
// compatibility run behaves as before. Set, the operator has stated the
// namespace, so the reference resolves against a registry they chose and no
// hosted service is in the path -- the same shape AGENTS.md's compatibility
// policy describes for every capability that reaches past the pinned surface
// (stokaro/ptah#1210).
//
// storage is what the selected env's `schema.repo` block declares. Its url and
// PTAH_ATLAS_REGISTRY together are refused by the resolver.
func classifyAtlasReference(trimmed string, storage atlasregistry.Storage) (Source, error) {
	// Asked before resolving, so an unconfigured run keeps the refusal it has
	// always given rather than a message about a namespace it never set.
	if _, err := atlasregistry.Namespace(); err != nil && strings.TrimSpace(storage.URL) == "" {
		return Source{}, fmt.Errorf(
			"atlas:// registry URLs name a hosted namespace; set %s to the OCI namespace they "+
				"stand for, declare the storage in the env's schema.repo url, or use oci:// with "+
				"a native Ptah command, a local schema file, a migration directory, a database "+
				"URL, or an env:// reference",
			atlasregistry.NamespaceEnvVar)
	}
	reference, err := atlasregistry.ResolveIn(trimmed, storage)
	if err != nil {
		return Source{}, err
	}
	return Source{Raw: trimmed, Kind: KindRemoteSchema, OCIReference: reference.Location, Backups: reference.Backups}, nil
}

// schemaStorage is the storage the env's `schema.repo` block declares, and
// none when no env was evaluated or the block declares none.
func (e ProjectEnv) schemaStorage() atlasregistry.Storage {
	repo := e.Config.Schema.Repo.Storage
	if !e.Loaded || repo == nil {
		return atlasregistry.Storage{}
	}
	return atlasregistry.Storage{URL: repo.URL, Backups: slices.Clone(repo.Backups)}
}

// EnvSourceIsLocal reports whether value, one of the desired-state sources an
// atlas.hcl env names, is a local path -- a plain path or a file:// URL,
// resolved against the atlas.hcl directory -- rather than a URL whose scheme
// [Classify] reads, or a marker a data source minted.
//
// It is the branch env://src expansion takes for each value, and the
// commands that substitute an env's sources for an omitted --to ask it too: a
// value it answers false for reaches them through env://src, the one place
// that classifies every other kind. One predicate, because two lists would
// agree when the second was written and disagree from the next source kind
// on, and a value the second missed would be read as a local file and refused
// as one (stokaro/ptah#4061).
func EnvSourceIsLocal(value string) bool {
	base, _, _ := strings.Cut(strings.TrimSpace(value), "?")
	if !strings.Contains(base, "://") {
		return opaqueFileDialect(base) == ""
	}
	return fileurl.Is(base)
}

func classifyEnvValue(value, baseDir string, databaseTargets map[string]string, storage atlasregistry.Storage) (Source, error) {
	trimmed := strings.TrimSpace(value)
	// A remote-schema marker is recognized HERE and nowhere else: this function
	// reads values the project file minted, while [Classify] reads values a
	// human typed on a flag. That split is what keeps the registry capability
	// available through `data "remote_schema"` while `--to oci://...` goes on
	// being refused (stokaro/ptah#1210).
	if reference, ok := strings.CutPrefix(trimmed, projectconfig.RemoteSchemaMarkerScheme+"://"); ok {
		if strings.TrimSpace(reference) == "" {
			return Source{}, errors.New("remote schema marker carries no artifact reference")
		}
		source, err := classifyAtlasReference(reference, storage)
		if err != nil {
			return Source{}, err
		}
		source.Raw = trimmed
		return source, nil
	}
	if !EnvSourceIsLocal(trimmed) {
		source, err := classifyIn(trimmed, databaseTargets, storage)
		if err != nil {
			return Source{}, err
		}
		if source.Kind == KindEnv {
			return Source{}, errors.New("nested env:// references are not supported")
		}
		return source, nil
	}
	resolved, err := atlasprojectpath.SchemaFileURL(trimmed, baseDir)
	if err != nil {
		return Source{}, err
	}
	return Classify(resolved, databaseTargets)
}

func expandEnvDatabaseURL(attr, value string, databaseTargets map[string]string) ([]Source, error) {
	if strings.TrimSpace(value) == "" {
		return nil, fmt.Errorf("the selected atlas.hcl env does not define %s", attr)
	}
	// The configured value may embed credentials, so wrapping errors must not
	// echo it.
	source, err := Classify(value, databaseTargets)
	if err != nil {
		return nil, fmt.Errorf("atlas.hcl env %s: %w", attr, err)
	}
	if source.Kind == KindEnv {
		return nil, errors.New("nested env:// references are not supported")
	}
	if source.Kind != KindDatabase {
		return nil, fmt.Errorf("env://%s must resolve to a database URL, got a %s", attr, source.Kind)
	}
	return []Source{source}, nil
}

func expandEnvMigrationDir(env ProjectEnv) ([]Source, error) {
	value := strings.TrimSpace(env.Config.Migration.Dir)
	if value == "" {
		return nil, errors.New("the selected atlas.hcl env does not define migration.dir")
	}
	// A directory the loader registered is taken as the filesystem it is. The
	// Raw value is the reference the PROJECT wrote rather than the in-memory
	// URL standing in for it, so a diagnostic sends the reader to the line they
	// can edit.
	if registered, ok := env.Config.MigrationDirectorySource(value); ok {
		return []Source{{
			Raw:        registered.Path,
			Kind:       KindMigrationDir,
			FileSystem: registered.FileSystem,
			Layout:     atlasmigrateimport.Format(env.Config.Migration.Format),
		}}, nil
	}
	path, query, err := atlasprojectpath.LocalDirWithQuery(value, env.BaseDir)
	if err != nil {
		return nil, fmt.Errorf("atlas.hcl migration.dir: %w", err)
	}
	layout, err := migrationDirLayout(env.Config.Migration.Format, query)
	if err != nil {
		return nil, fmt.Errorf("atlas.hcl migration.dir: %w", err)
	}
	return []Source{{Raw: value, Kind: KindMigrationDir, Path: path, Layout: layout, Version: query.Get("version")}}, nil
}

// migrationDirLayout is the layout a project states for its local migration
// directory: configured is `migration.format`, and a `format` in the URL of
// the directory comes before it, also when it is empty. It is the choice
// `migrate apply` makes for the same project, so one directory does not hold
// two sets of migrations. The capture of the directory refuses a layout that
// no reader has.
func migrationDirLayout(configured string, query url.Values) (atlasmigrateimport.Format, error) {
	const layoutKey = "format"
	if err := atlasprojectpath.ValidateMigrationQuery(query); err != nil {
		return "", err
	}
	if query.Has(layoutKey) {
		configured = query.Get(layoutKey)
	}
	return atlasmigrateimport.Format(configured), nil
}
