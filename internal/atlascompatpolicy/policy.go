// Package atlascompatpolicy owns the process-wide policy that selects the
// complete ptah-compat surface or the Atlas Community Edition compatibility
// subset.
package atlascompatpolicy

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"iter"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/config/projectconfig"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/feature/pgaggregate"
	"ptah.run/feature/pgdefaultprivilege"
	"ptah.run/feature/pgextension"
	"ptah.run/feature/pgpolicy"
	"ptah.run/feature/pgpublication"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/envbool"
	"ptah.run/internal/fileurl"
	"ptah.run/internal/mssqlstorage"
	"ptah.run/internal/providercatalog"
	"ptah.run/internal/ptahdirective"
	"ptah.run/internal/schemaselection"
	"ptah.run/internal/unreadviews"
	migrationlint "ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// StrictCompatEnvVar enables the Atlas CE-only compatibility policy for the
// ptah-compat process. It intentionally has no CLI flag: strict mode must not
// change the Atlas command surface it is measuring.
const StrictCompatEnvVar = "PTAH_ATLAS_STRICT_COMPAT"

// Policy is the immutable compatibility choice resolved by the ptah-compat
// process before it constructs the command tree.
type Policy struct {
	strictCE bool
}

// It is [envbool.Selector]: it is the variable that chooses the policy, so it
// is parsed by the same rule as every other declared boolean and never refused
// by the policy it selects.
var strictCompat = envbool.New(StrictCompatEnvVar, false, envbool.Selector)

// Full returns the default policy. It retains every Atlas Pro-like and
// best-effort capability Ptah exposes on the compatibility surface.
func Full() Policy {
	return Policy{}
}

// StrictCE returns the opt-in Atlas Community Edition compatibility policy.
func StrictCE() Policy {
	return Policy{strictCE: true}
}

// IsStrictCE reports whether the policy limits compatibility-only extensions
// to the pinned Atlas CE surface.
func (p Policy) IsStrictCE() bool {
	return p.strictCE
}

// IgnoreUnknownHCLNames reports whether Atlas-authored HCL names outside
// Ptah's schema model may be ignored. Full compatibility keeps the existing
// best-effort reader; strict CE mode refuses unknown authored content instead
// of silently dropping it from the parity oracle.
func (p Policy) IgnoreUnknownHCLNames() bool {
	return !p.strictCE
}

// FillsNullRowsWithDefault reports whether a plan that makes a column NOT NULL
// first fills the column's NULL rows from its declared default.
//
// Full compatibility keeps the fill Ptah plans on PostgreSQL: the value is the
// author's own declaration and the UPDATE is in the plan for review. Strict CE
// mode plans what Atlas CE plans, which is SET NOT NULL alone, so the
// statement fails on a NULL row there as it does on the pinned binary.
func (p Policy) FillsNullRowsWithDefault() bool {
	return !p.strictCE
}

// LintChangeCount is how `migrate lint` counts the schema changes its summary
// and its `.TotalChanges` report.
//
// Both policies count the way the community binary does, a large first file
// included. Full compatibility counts every kind of object Ptah models, a view
// or a trigger among them, where strict CE mode counts only the kinds Atlas CE
// reads off the dev database, so the number is the pinned binary's.
func (p Policy) LintChangeCount() migrationlint.ChangeCount {
	if p.strictCE {
		return migrationlint.ChangeCountAtlasCommunity
	}
	return migrationlint.ChangeCountAtlas
}

// ValidateDesiredSchema refuses desired-schema object kinds that Atlas CE
// cannot represent when strict mode is selected. Full compatibility remains a
// no-op so every Pro-like and best-effort capability stays reachable by
// default on the same compatibility surface.
func (p Policy) ValidateDesiredSchema(database *schemamodel.Database) error {
	return p.validateSchemaObjects(database, "desired")
}

// ValidateInspectedSchema refuses object kinds the pinned Community Edition
// inspector does not describe. It closes live-database and migration-replay
// paths that do not pass through desired-schema loading, while full mode keeps
// Ptah's richer inspection output unchanged.
//
// In strict mode it also leaves the publications out of database, which is
// the run's own read of a database or a replayed directory. The pinned
// inspector describes none, so a live database or a migration directory on
// the desired side plans no publication, as the community binary plans none.
func (p Policy) ValidateInspectedSchema(database *schemamodel.Database) error {
	if !p.strictCE || database == nil {
		return nil
	}
	database.FeatureObjects = withoutInspectedPublications(database.FeatureObjects)
	// plpgsql is installed by PostgreSQL itself in pg_catalog. The live reader
	// reports every database extension, but that system extension is not user
	// schema content and the pinned Community Edition inspector does not expose
	// it. Keep authored extensions strict through ValidateDesiredSchema while
	// avoiding a false refusal on every ordinary PostgreSQL database.
	inspected := schemaWithoutInspectedPostgresBaselines(database)
	return p.validateSchemaObjects(&inspected, "inspected")
}

// PrepareInspectedSchema removes PostgreSQL server baselines that the pinned
// Community Edition inspector does not expose, then validates the exact state
// that downstream inspection renders. Full mode returns the original snapshot
// unchanged so its richer round-trip remains available by default.
func (p Policy) PrepareInspectedSchema(ctx context.Context, current *catalog.Database, dialect string, runtime dbschematogo.Runtime) (*catalog.Database, error) {
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return nil, err
	}
	if !p.strictCE || current == nil {
		return current, nil
	}
	inspected := dbSchemaWithoutInspectedPostgresBaselines(current)
	// Inspection notes the views the read holds no definition of after its
	// selection; this validation passes over them.
	model, err := dbschematogo.ConvertDBSchemaToGoSchema(ctx, unreadviews.Reported(nil, inspected), dialect, runtime)
	if err != nil {
		return nil, err
	}
	if err := p.validateSchemaObjects(model, "inspected"); err != nil {
		return nil, err
	}
	return inspected, nil
}

// isPLpgSQL reports the procedural language every PostgreSQL database
// installs, which an inspection reads and no author declared.
func isPLpgSQL(name string) bool {
	return strings.EqualFold(strings.TrimSpace(name), "plpgsql")
}

func dbSchemaWithoutInspectedPostgresBaselines(current *catalog.Database) *catalog.Database {
	inspected := *current
	inspected.FeatureObjects = withoutInspectedPublications(
		pgextension.Select(current.FeatureObjects, func(name string) bool { return !isPLpgSQL(name) }),
	)
	// The schema keeps its bytes, as in [isPostgresPublicBaseline].
	inspected.Grants = slices.DeleteFunc(
		slices.Clone(current.Grants),
		func(grant catalog.Grant) bool {
			return strings.EqualFold(strings.TrimSpace(grant.ObjectType), "SCHEMA") &&
				!grant.WithOption && postgresPublicBaseline(grant.Role, grant.ObjectName, grant.Privilege)
		},
	)
	// Default privileges get no carve-out here, and must not be given one by
	// analogy with the two above: a stock PostgreSQL database has no
	// pg_default_acl rows at all, measured on PostgreSQL 17, so every row that
	// reaches this function is a statement an author issued. Dropping one would
	// hide authored content from the strict refusal.
	return &inspected
}

func schemaWithoutInspectedPostgresBaselines(database *schemamodel.Database) schemamodel.Database {
	inspected := *database
	inspected.FeatureObjects = withoutInspectedPublications(
		pgextension.Select(database.FeatureObjects, func(name string) bool { return !isPLpgSQL(name) }),
	)
	// Full inspection preserves the server grants. Strict inspection skips
	// the defaults a server can retain across a PostgreSQL upgrade.
	inspected.Grants = slices.DeleteFunc(
		slices.Clone(database.Grants),
		isPostgresPublicBaseline,
	)
	// Default privileges get no carve-out here, and must not be given one by
	// analogy with the two above. A stock PostgreSQL database has no
	// pg_default_acl rows at all, measured on PostgreSQL 17, and the reader's
	// inner join to pg_namespace drops the cluster-wide rows that carry an
	// owner's implicit rights. Every default privilege that reaches this
	// function is therefore a statement an author issued, and dropping one
	// would hide authored content from the strict refusal.
	return inspected
}

// withoutInspectedPublications leaves out the publications an inspection read.
// The pinned Community Edition inspector reads a PostgreSQL database that
// holds a publication and describes none, measured on v1.3.0 against
// PostgreSQL 18, so strict mode inspects the same database rather than
// refusing it. A Supabase dev image ships supabase_realtime, and Debezium
// creates its own publication, so a refusal here would reject the databases
// those tools run on. A declared publication stays refused through
// [Policy.ValidateDesiredSchema], since CE plans nothing for it.
func withoutInspectedPublications(objects schemaext.Objects) schemaext.Objects {
	return pgpublication.Select(objects, func(string) bool { return false })
}

func isPostgresPublicBaseline(grant schemamodel.Grant) bool {
	return grant.OnTable == "" && grant.OnSequence == "" && grant.OnObject == "" && grant.OnRoutine == "" && !grant.OnDatabase &&
		!grant.WithOption && postgresPublicBaseline(grant.Role, grant.OnSchema, grant.Privileges...)
}

// PUBLIC has USAGE on public. A database created on PostgreSQL 14 or
// earlier can also grant CREATE, even after an upgrade.
func postgresPublicBaseline(role, schema string, privileges ...string) bool {
	if !strings.EqualFold(role, "PUBLIC") || schema != "public" || len(privileges) == 0 {
		return false
	}
	for _, privilege := range privileges {
		switch strings.ToUpper(strings.TrimSpace(privilege)) {
		case "USAGE", "CREATE":
		default:
			return false
		}
	}
	return true
}

func (p Policy) validateSchemaObjects(database *schemamodel.Database, source string) error {
	if !p.strictCE || database == nil {
		return nil
	}
	for _, object := range strictCEUnsupportedDesiredObjects(database) {
		if object.present {
			return fmt.Errorf(
				"Atlas Community Edition strict compatibility does not support %s schema %s",
				source,
				object.name,
			)
		}
	}
	// A source-owned object can bind itself to an engine. Validate that
	// binding before a dev database of another dialect can filter it out.
	objects, err := database.FeatureObjects.All()
	if err != nil {
		return err
	}
	for _, object := range objects {
		for _, target := range object.Targets {
			if err := p.ValidateDialect(target); err != nil {
				return fmt.Errorf("%s schema object %s: %w", source, object.Ref, err)
			}
		}
	}
	// A facet binds itself to an engine the same way, as a ClickHouse
	// column's codec in an HCL column block does, and a dev database of
	// another dialect would leave it out just as silently.
	for _, facets := range database.FacetSlots() {
		for _, kind := range facets.DeclaredKinds() {
			for _, target := range facets.TargetScope(kind) {
				if err := p.ValidateDialect(target); err != nil {
					return fmt.Errorf("%s schema facet %s: %w", source, kind, err)
				}
			}
		}
	}
	return nil
}

// ValidateRenderedVirtualTables refuses an inspection whose rendering dropped a
// SQLite virtual table's module declaration.
//
// The rendered HCL and JSON have no virtual-table construct, so a virtual table
// becomes `table "docs" { schema = schema.main }` -- an empty block that names
// an ordinary table which, replayed, is not a full-text index. That is what the
// pinned community binary emits too, and outside strict mode Ptah matches it
// and says so on the diagnostics stream. Strict mode owns the process output
// contract, so it refuses rather than handing a pipeline a lossy document that
// looks complete.
//
// It is format-specific by construction: the caller only asks when the module
// declaration is actually missing from the output, so `--format '{{ sql . }}'`,
// which renders CREATE VIRTUAL TABLE, is never refused.
func (p Policy) ValidateRenderedVirtualTables(names []string) error {
	if !p.strictCE || len(names) == 0 {
		return nil
	}
	return fmt.Errorf(
		"Atlas Community Edition strict compatibility does not support rendering SQLite virtual %s %s"+
			" in a format that cannot carry the module declaration;"+
			" use --format '{{ sql . }}', or exclude the %s from the inspection",
		strictVirtualNoun(len(names)),
		strings.Join(names, ", "),
		strictVirtualNoun(len(names)),
	)
}

func strictVirtualNoun(count int) string {
	if count == 1 {
		return "table"
	}
	return "tables"
}

// LiveSchemaObject describes the live catalog identity relevant to Atlas
// compatibility policy. ImplicitSequence distinguishes a sequence owned by a
// table column from a standalone sequence the Community Edition surface does
// not model.
type LiveSchemaObject struct {
	Kind             string
	Name             string
	ImplicitSequence bool
}

// ValidateSchemaCleanObject refuses live object kinds that Atlas Community
// Edition does not model for schema cleanup. The refusal happens after catalog
// inspection but before confirmation or SQL execution: strict mode must not
// turn an OSS-parity run into a destructive Pro-like cleanup. Full mode keeps
// Ptah's complete cleanup coverage unchanged.
func (p Policy) ValidateSchemaCleanObject(object LiveSchemaObject) error {
	if !p.strictCE || strictCEAcceptsLiveSchemaObject(object) {
		return nil
	}
	return fmt.Errorf(
		"Atlas Community Edition strict compatibility does not support cleaning live schema %s %q",
		object.Kind,
		object.Name,
	)
}

func strictCEAcceptsLiveSchemaObject(object LiveSchemaObject) bool {
	switch object.Kind {
	case "table", "foreign_key", "enum":
		return true
	case "sequence":
		return object.ImplicitSequence
	default:
		return false
	}
}

// ValidateLiveSchemaObject refuses live catalog objects that Atlas Community
// Edition does not model during inspection, planning, or comparison. The
// ordinary schema reader cannot represent every catalog kind, so callers apply
// this check to the supplemental read-only inventory before publishing output
// or acting on an incomplete state. Full mode remains a no-op and keeps Ptah's
// best-effort behavior.
func (p Policy) ValidateLiveSchemaObject(object LiveSchemaObject) error {
	if !p.strictCE || strictCEAcceptsLiveSchemaObject(object) {
		return nil
	}
	return fmt.Errorf(
		"Atlas Community Edition strict compatibility does not support inspecting live schema %s %q",
		object.Kind,
		object.Name,
	)
}

// ValidateSchemaCleanSnapshot refuses Pro-only objects that a cleanup plan
// intentionally does not list as separate changes. Named cleanup objects are
// checked by [Policy.ValidateSchemaCleanObject]; this check closes collateral
// deletion and omission paths for dependent catalog state such as triggers and
// row-level security policies.
func (p Policy) ValidateSchemaCleanSnapshot(database *schemamodel.Database) error {
	if !p.strictCE || database == nil {
		return nil
	}
	inspected := schemaWithoutInspectedPostgresBaselines(database)
	for _, object := range strictCEUnsupportedCleanupSnapshotObjects(&inspected) {
		if object.present {
			return fmt.Errorf(
				"Atlas Community Edition strict compatibility does not support cleaning live schema %s",
				object.name,
			)
		}
	}
	return nil
}

// ValidateSchemaInspectFormat refuses Pro-only schema-inspect template
// helpers in strict CE mode. The default policy remains a no-op so the same
// ptah-compat binary retains the complete helper set unless strict mode is
// explicitly selected.
func (p Policy) ValidateSchemaInspectFormat(format string) error {
	if !p.strictCE {
		return nil
	}
	functions, err := atlasreport.SchemaInspectTemplateFunctions(format)
	if err != nil {
		return err
	}
	for _, name := range []string{"hcl", "split", "write"} {
		if slices.Contains(functions, name) {
			return fmt.Errorf("Atlas Community Edition strict compatibility does not support schema inspect template function %q", name)
		}
	}
	return nil
}

// ValidateProjectConfig rejects atlas.hcl constructs that the compatibility
// parser accepted without applying, and the pre-apply drift check. Full mode
// reports the no-ops and runs the drift check; strict mode cannot use a
// silently ignored construct as CE-parity evidence, and the pinned binary has
// no drift check to run.
func (p Policy) ValidateProjectConfig(config projectconfig.Config) error {
	if !p.strictCE {
		return nil
	}
	if len(config.IgnoredConstructs) > 0 {
		ignored := config.IgnoredConstructs[0]
		return fmt.Errorf(
			"Atlas Community Edition strict compatibility refuses ignored atlas.hcl %s %q at %s:%d",
			ignored.Kind,
			ignored.Name,
			ignored.Filename,
			ignored.Line,
		)
	}
	// The pinned community binary copies env.include into --include and then
	// refuses to run schema apply with that filter, so strict mode refuses the
	// attribute on every verb rather than honor it.
	if len(config.Include) > 0 {
		return fmt.Errorf(
			"Atlas Community Edition strict compatibility refuses the env include in %s",
			cmp.Or(config.IncludeOrigin, "the project config"),
		)
	}
	if drift := config.PreApplyDrift; drift != nil {
		return fmt.Errorf(
			"Atlas Community Edition strict compatibility refuses %s: "+
				"the pre-apply drift check is a capability Community Edition lacks",
			drift.Origin(),
		)
	}
	env := "the project file"
	if config.EnvName != "" {
		env = fmt.Sprintf("env %q", config.EnvName)
	}
	sources := []struct{ label, rawURL string }{
		{label: "the url of " + env, rawURL: config.DatabaseURL},
		{label: "the dev url of " + env, rawURL: config.DevURL},
	}
	for _, rawURL := range config.SchemaSources {
		sources = append(sources, struct{ label, rawURL string }{label: "a schema src of " + env, rawURL: rawURL})
	}
	for _, source := range sources {
		if err := p.ValidateURL(source.rawURL); err != nil {
			return err
		}
		if err := p.ValidateSearchPath(source.label, source.rawURL); err != nil {
			return err
		}
		if err := p.ValidateLocalSchemaSource(source.rawURL); err != nil {
			return err
		}
	}
	return nil
}

// ValidateSchemaApplyConfig refuses an authored lint policy that strict mode
// cannot enforce on schema apply. The pinned CE binary parses the policy but
// skips the apply-time lint pass; copying that behavior would silently discard
// a safety contract the operator wrote. Migrate lint still accepts and enforces
// the same analyzer configuration under strict mode.
func (p Policy) ValidateSchemaApplyConfig(config projectconfig.Config) error {
	if !p.strictCE ||
		(len(config.Lint.RuleConfigs) == 0 && len(config.Lint.DisabledRules) == 0) {
		return nil
	}
	return fmt.Errorf(
		"Atlas Community Edition strict compatibility cannot enforce atlas.hcl lint policy during schema apply",
	)
}

// ValidateLocalSchemaSource refuses Ptah-owned local schema formats that the
// pinned Community Edition does not recognize. SQL and HCL remain valid; full
// compatibility keeps YAML reachable on the same ptah-compat surface.
func (p Policy) ValidateLocalSchemaSource(source string) error {
	if !p.strictCE {
		return nil
	}
	cleaned := strings.TrimSpace(source)
	if localPath, ok := fileurl.Cut(cleaned); ok {
		cleaned = localPath
		if end := strings.IndexAny(cleaned, "?#"); end >= 0 {
			cleaned = cleaned[:end]
		}
	} else if parsed, err := atlasurl.Parse(cleaned); err == nil && parsed.Scheme != "" {
		if parsed.Scheme != "file" {
			return nil
		}
		cleaned = parsed.Path
	}
	switch strings.ToLower(filepath.Ext(cleaned)) {
	case ".yaml", ".yml":
		return fmt.Errorf(
			"Atlas Community Edition strict compatibility does not support YAML schema source %q",
			filepath.Base(cleaned),
		)
	default:
		return nil
	}
}

// ValidateURL refuses database dialects absent from the pinned CE binary while
// leaving non-database source URLs and malformed values to their owning
// command's existing validation. Full mode never narrows Ptah's dialect set.
//
// A MySQL-family URL with an ssl-ca parameter, in any spelling, is refused
// too. The pinned binary v1.3.0 does not apply the parameter, measured against
// a server whose certificate a private CA signed. Without tls the driver sends
// it to the server as a session variable, and the server answers Error 1064.
// With tls=true the handshake fails with "x509: certificate signed by unknown
// authority" whichever file the parameter names, the signing CA included.
//
// The binary v1.4.0 gives ssl-mode no meaning either. It sends the parameter to
// the server, which answers Error 1064.
func (p Policy) ValidateURL(rawURL string) error {
	if !p.strictCE {
		return nil
	}
	if atlasurl.NamesMySQLCABundle(strings.TrimSpace(rawURL)) {
		return errors.New("Atlas Community Edition strict compatibility does not support the ssl-ca URL parameter")
	}
	if atlasurl.NamesMySQLClientCertificate(strings.TrimSpace(rawURL)) {
		return errors.New("Atlas Community Edition strict compatibility does not support ssl-cert and ssl-key")
	}
	if atlasurl.NamesMySQLTLSMode(strings.TrimSpace(rawURL)) {
		return errors.New("Atlas Community Edition strict compatibility does not support the ssl-mode URL parameter")
	}
	parsed, err := atlasurl.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return nil
	}
	if atlasurl.IsDockerScheme(parsed.Scheme) {
		// An engine Ptah starts and the pinned binary does not is refused in
		// that binary's words: measured on v1.3.0, `docker://ydb/...`
		// answers `unsupported docker image "ydb"`. It is asked before the
		// dialect, which reads "ydb" here and would answer as a ydb:// URL
		// does.
		if parsed.Scheme == "docker" && (atlasurl.DockerEngineIsExtension(parsed.Host) || providerOnly(parsed.Host)) {
			return fmt.Errorf("unsupported docker image %q", parsed.Host)
		}
		dialect, err := atlasurl.DialectFromURL(rawURL)
		if err != nil {
			return nil
		}
		return p.ValidateDialect(dialect)
	}
	if noAtlasDriver(parsed.Scheme) {
		return strictUnknownDriver(parsed.Scheme)
	}
	return p.ValidateDialect(parsed.Scheme)
}

// ValidateSearchPath refuses, under strict mode, a PostgreSQL-family URL whose
// search_path the pinned community binary and the server read as different
// schemas; see [schemaselection.LiteralReadingDiffers]. source names where the
// URL came from, such as `--url` or `the url of env "local"`, so the message
// says which value to change. The full surface reads the server's grammar and
// accepts every value.
//
// The refusal is stricter than the binary, deliberately. Measured on v1.4.0
// against PostgreSQL 18, the binary selects " a" for `search_path=%20a`, "a "
// for `a%20` and "A" for `A`, each of which the server reads as `a`, and reads
// `a,b` as the one schema a,b, which the server reads as two. Following the
// binary would make a schema with white space or a capital letter the current
// one, where every reader of a connection takes its name from the server;
// following the server would select a schema the binary does not.
func (p Policy) ValidateSearchPath(source, rawURL string) error {
	if !p.strictCE {
		return nil
	}
	value, differs := schemaselection.LiteralReadingDiffers(rawURL)
	if !differs {
		return nil
	}
	return fmt.Errorf("Atlas Community Edition strict compatibility refuses search_path=%s in %s: "+
		"the community binary reads the value as one schema name, byte for byte, and the server's "+
		"search_path grammar reads another; name a schema other than $user, in lower case, at most 63 "+
		"bytes, without white space, quotes, commas or a plus sign, or unset PTAH_ATLAS_STRICT_COMPAT "+
		"to read the value as the server does", value, source)
}

// noAtlasDriver reports whether name is an engine no Atlas edition has a
// driver for, so the pinned binary refuses its URL as an unknown driver and its
// docker image as unsupported, as it does every scheme and image it registers
// none for: a built-in dialect whose descriptor says so
// (descriptor.Atlas.Extension), or an official engine only an executable
// provider serves, which no descriptor describes.
func noAtlasDriver(name string) bool {
	if described, found := platform.Lookup(name); found {
		return described.Atlas.Extension
	}
	return providerOnly(name)
}

// providerOnly reports whether name, an engine ID, an alias or a URL scheme,
// names an official engine only an executable provider serves.
func providerOnly(name string) bool {
	spelled := strings.ToLower(strings.TrimSpace(name))
	entry, found := providercatalog.ProviderOnly(spelled)
	return found && (spelled == entry.EngineID || slices.Contains(entry.Aliases, spelled) || slices.Contains(entry.URLSchemes, spelled))
}

// ValidateDialect applies the pinned CE database-family inventory. Empty and
// unknown dialects remain the owning command's validation responsibility.
//
// An engine no Atlas edition has a driver for, YDB and every engine only a
// provider serves, is refused in the pinned binary's own words, because a
// script that meets the refusal should read what that binary prints. The other
// dialects keep the sentence that names the policy.
func (p Policy) ValidateDialect(dialect string) error {
	if !p.strictCE {
		return nil
	}
	normalized := platform.NormalizeDialect(dialect)
	if noAtlasDriver(dialect) {
		return strictUnknownDriver(cmp.Or(normalized, strings.ToLower(strings.TrimSpace(dialect))))
	}
	switch normalized {
	case "", platform.Postgres, platform.MySQL, platform.MariaDB, platform.SQLite:
		return nil
	default:
		return fmt.Errorf(
			"Atlas Community Edition strict compatibility does not support database dialect %q",
			normalized,
		)
	}
}

// strictUnknownDriver is the pinned community binary's answer to a URL whose
// scheme names no driver it has, with the scheme as the URL spells it.
// Measured on v1.3.0: `ydb://` answers `sql/sqlclient: unknown driver "ydb".
// See: https://atlasgo.io/url`, and `ydbs://` the same with "ydbs".
func strictUnknownDriver(scheme string) error {
	return fmt.Errorf("sql/sqlclient: unknown driver %q. See: https://atlasgo.io/url", scheme)
}

// ValidateMigrationSource refuses authored migration formats and directives
// whose execution semantics are outside Atlas CE. It validates the captured
// source before conversion or database work: strict mode must neither execute
// Ptah's richer meaning nor copy CE's behavior of treating the authored
// metadata as ordinary SQL or an inert comment.
func (p Policy) ValidateMigrationSource(fsys fs.FS) error {
	return p.ValidateMigrationSourceForDialect(fsys, "")
}

// MigrationSourceValidator returns a strict stable-snapshot callback bound to
// the target database URL. Full mode returns nil so shared source preparation
// does not capture, checksum, or reorder errors for migration directories that
// the default compatibility surface would otherwise resolve later.
//
// URL parsing is deliberately best-effort here: the owning command retains its
// established URL diagnostic and ordering, while a URL whose dialect is not
// yet available falls back to conservative scanning.
func (p Policy) MigrationSourceValidator(databaseURL string) func(fs.FS) error {
	if !p.strictCE {
		return nil
	}
	dialect, _ := atlasurl.DialectFromURL(databaseURL)
	return func(fsys fs.FS) error {
		return p.ValidateMigrationSourceForDialect(fsys, dialect)
	}
}

// ValidateMigrationSourceForURL applies the target-aware migration policy at
// command boundaries that already hold a captured source. Full mode is a
// no-op; strict mode uses the same callback as stable-snapshot preflight.
func (p Policy) ValidateMigrationSourceForURL(fsys fs.FS, databaseURL string) error {
	validate := p.MigrationSourceValidator(databaseURL)
	if validate == nil {
		return nil
	}
	return validate(fsys)
}

// ValidateMigrationSourceForDialect applies the strict migration-content gate
// with the target engine's lexical rules. An empty dialect uses the
// conservative cross-dialect intersection for commands such as import that do
// not yet have a target, avoiding both false extension markers and silent
// acceptance of an unambiguous marker.
func (p Policy) ValidateMigrationSourceForDialect(fsys fs.FS, dialect string) error {
	if !p.strictCE {
		return nil
	}
	return fs.WalkDir(fsys, ".", func(name string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || strings.ToLower(path.Ext(name)) != ".sql" {
			return nil
		}
		contents, err := fs.ReadFile(fsys, name)
		if err != nil {
			return fmt.Errorf("read migration %s for Atlas CE strict compatibility: %w", name, err)
		}
		// The gate reads the text the loader executes: a byte order mark in
		// front of a construct must not hide it from the refusal while the
		// loader removes the mark and runs the construct.
		source := migrationfile.SQLText(string(contents))
		if firstNonemptyLine(source) == "-- atlas:txtar" {
			return fmt.Errorf("Atlas Community Edition strict compatibility does not support Atlas txtar migration %s", name)
		}
		hasCheck, hasOtherDirective, err := migrationDirectiveKinds(source, dialect)
		if err != nil {
			return fmt.Errorf("inspect migration %s for Atlas CE strict compatibility: %w", name, err)
		}
		if hasCheck {
			return fmt.Errorf("Atlas Community Edition strict compatibility does not support Ptah pre-migration checks in %s", name)
		}
		if hasOtherDirective {
			return fmt.Errorf("Atlas Community Edition strict compatibility does not support Ptah migration directives in %s", name)
		}
		if migrationfile.LooksAtlasTemplateSQL(source) {
			return fmt.Errorf("Atlas Community Edition strict compatibility does not support SQL template migration %s", name)
		}
		return nil
	})
}

func migrationDirectiveKinds(source, dialect string) (hasCheck, hasOther bool, err error) {
	if strings.TrimSpace(dialect) == "" {
		hasCheck, hasOther = classifyPtahDirectiveBodies(ptahdirective.ConservativeBodies(source))
		return hasCheck, hasOther, nil
	}
	hasCheck, hasOther = classifyPtahDirectiveBodies(
		ptahdirective.Bodies(source, dialectlexer.Options(dialect)),
	)
	if hasCheck {
		if _, err := migrator.ParseChecks(source, dialect); err != nil {
			return false, false, err
		}
	}
	return hasCheck, hasOther, nil
}

func classifyPtahDirectiveBodies(bodies iter.Seq[string]) (hasCheck, hasOther bool) {
	for body := range bodies {
		body = strings.TrimSpace(body)
		after, check := strings.CutPrefix(body, "check")
		if check && (after == "" || after[0] == ' ' || after[0] == '\t') {
			hasCheck = true
			continue
		}
		hasOther = true
	}
	return hasCheck, hasOther
}

func firstNonemptyLine(source string) string {
	for line := range strings.SplitSeq(source, "\n") {
		if line = strings.TrimSpace(line); line != "" {
			return line
		}
	}
	return ""
}

// containsFunction reports whether the collection holds a routine that returns
// a value.
func containsFunction(routines []schemamodel.Function) bool {
	for _, routine := range routines {
		if !routine.IsProcedure() {
			return true
		}
	}
	return false
}

// containsProcedure reports whether the collection holds a routine that returns
// nothing.
func containsProcedure(routines []schemamodel.Function) bool {
	for _, routine := range routines {
		if routine.IsProcedure() {
			return true
		}
	}
	return false
}

type strictCEDesiredObject struct {
	name    string
	present bool
}

func strictCEUnsupportedDesiredObjects(database *schemamodel.Database) []strictCEDesiredObject {
	return []strictCEDesiredObject{
		{name: "extensions", present: hasExtensions(database)},
		// The two routine kinds are named apart. They share one collection --
		// a procedure is a function with its return type removed -- and a
		// refusal that called a procedure a function would send an operator
		// looking for a function that is not there (stokaro/ptah#1722).
		{name: "functions", present: containsFunction(database.Functions)},
		{name: "procedures", present: containsProcedure(database.Functions)},
		{name: "aggregates", present: holdsKind(database, pgaggregate.Kind)},
		{name: "standalone sequences", present: len(database.Sequences) > 0},
		{name: "domains", present: definesType(database, objectidentity.KindDomain)},
		{name: "composite types", present: definesType(database, objectidentity.KindComposite)},
		{name: "range types", present: definesType(database, objectidentity.KindRange)},
		{name: "views", present: len(database.Views) > 0},
		{name: "materialized views", present: len(database.MaterializedViews) > 0},
		{name: "triggers", present: len(database.Triggers) > 0},
		{name: "row-level security policies", present: hasRowSecurityPolicies(database)},
		{name: "row-level security settings", present: hasRowSecuritySettings(database)},
		{name: "roles", present: len(database.Roles) > 0},
		{name: "grants", present: len(database.Grants) > 0},
		{name: "revoked grants", present: len(database.RevokedGrants) > 0},
		{name: "denied grants", present: len(database.DeniedGrants) > 0},
		{name: "default privileges", present: hasDefaultPrivileges(database)},
		// Measured on v1.3.0 against PostgreSQL 18: a desired SQL file's
		// CREATE PUBLICATION plans nothing and stays on the dev database, and
		// an inspection describes no publication.
		{name: "publications", present: len(pgpublication.Names(database.FeatureObjects)) > 0},
		{name: "managed data", present: len(database.ManagedData) > 0},
		// These attributes are Ptah HCL extensions. The default compatibility
		// profile keeps them so an Atlas Pro migration path does not discard a
		// contract, while strict CE must refuse the extension rather than accept
		// syntax the pinned Community Edition does not recognize.
		{name: "API export metadata", present: len(schemamodel.ExportMetadataIn(database)) > 0},
		{name: "table partitioning", present: hasTablePartitioning(database)},
		{name: "platform overrides", present: hasPlatformOverrides(database)},
		// An enum is a type the Community Edition models, and its comment is
		// not. Measured on v1.3.0 against PostgreSQL 18: it accepts `comment`
		// on an `enum` block and renders CREATE TYPE without a COMMENT ON,
		// and its inspection of a commented enum type leaves the comment out.
		// Strict mode refuses the comment rather than dropping it too.
		{name: "enum comments", present: hasEnumComments(database)},
		// Measured on v1.4.0 against PostgreSQL 18.6: it accepts
		// without_overlaps on a primary_key or unique block and period on a
		// foreign_key block and plans plain keys, refuses `type = GIST` on a
		// key as an unknown variable, inspects a WITHOUT OVERLAPS key as
		// `PRIMARY KEY USING gist` with the clause left out, and fails to
		// inspect a database whose foreign key uses PERIOD. Strict mode refuses
		// the keys rather than plan or describe them without their clause
		// (stokaro/ptah#6330).
		{name: "temporal keys", present: hasTemporalKeys(database)},
		// `disabled` on a check or foreign_key block declares a SQL Server
		// NOCHECK CONSTRAINT. The pinned Community Edition has no SQL Server
		// driver and no such attribute. The default compatibility profile
		// reads it as the native binary does; strict CE refuses it by name.
		{name: "disabled constraints", present: slices.ContainsFunc(database.Constraints, func(constraint schemamodel.Constraint) bool {
			return constraint.Disabled
		})},
		// Atlas documents its partition_function and partition_scheme blocks
		// as part of its paid SQL Server support, and the pinned Community
		// Edition has no SQL Server driver. The default compatibility profile
		// reads the documented blocks; strict CE refuses them by name before
		// the SQL Server binding of the objects is reached.
		{name: "filegroups", present: holdsKind(database, mssqlstorage.FilegroupKind)},
		{name: "partition functions", present: holdsKind(database, mssqlstorage.FunctionKind)},
		{name: "partition schemes", present: holdsKind(database, mssqlstorage.SchemeKind)},
	}
}

// holdsKind reports an owner's object of kind.
func holdsKind(database *schemamodel.Database, kind schemaext.Kind) bool {
	return slices.ContainsFunc(database.FeatureObjects.Refs(), func(ref objectidentity.ID) bool {
		return ref.Kind == objectidentity.Kind(kind)
	})
}

// hasTemporalKeys reports a WITHOUT OVERLAPS primary key or constraint, or a
// PERIOD foreign key.
func hasTemporalKeys(database *schemamodel.Database) bool {
	return slices.ContainsFunc(database.Tables, func(table schemamodel.Table) bool {
		return table.PrimaryKeyWithoutOverlaps
	}) || slices.ContainsFunc(database.Constraints, func(constraint schemamodel.Constraint) bool {
		return constraint.WithoutOverlaps || constraint.Period
	})
}

func hasDefaultPrivileges(database *schemamodel.Database) bool {
	return slices.ContainsFunc(database.FeatureObjects.Refs(), func(ref objectidentity.ID) bool {
		return ref.Kind == objectidentity.Kind(pgdefaultprivilege.DefaultPrivilegeKind)
	})
}

// hasExtensions reports an extension of the PostgreSQL extension owner.
func hasExtensions(database *schemamodel.Database) bool {
	return len(pgextension.Names(database.FeatureObjects)) > 0
}

// definesType reports an owner's object that defines a type of the common
// kind, such as a domain the PostgreSQL type owner declares; see
// [schemaext.TypeDefiner].
func definesType(database *schemamodel.Database, kind objectidentity.Kind) bool {
	return slices.ContainsFunc(schemaext.DefinedTypes(database.FeatureObjects), func(defined schemaext.DefinedType) bool {
		return defined.ID.Kind == kind
	})
}

// hasRowSecurityPolicies reports a policy in the common model or of the
// PostgreSQL row-security owner.
func hasRowSecurityPolicies(database *schemamodel.Database) bool {
	return len(database.RLSPolicies) > 0 || slices.ContainsFunc(database.FeatureObjects.Refs(), func(ref objectidentity.ID) bool {
		return ref.Kind == objectidentity.Kind(pgpolicy.PolicyKind)
	})
}

// hasRowSecuritySettings reports a table's row-level security switches in the
// common model or as the row-security owner's facet.
func hasRowSecuritySettings(database *schemamodel.Database) bool {
	return len(database.RLSEnabledTables) > 0 || slices.ContainsFunc(database.Tables, func(table schemamodel.Table) bool {
		return slices.Contains(table.Facets.DeclaredKinds(), pgpolicy.TableStateKind)
	})
}

func hasEnumComments(database *schemamodel.Database) bool {
	return slices.ContainsFunc(database.Enums, func(enum schemamodel.Enum) bool {
		return enum.Comment != ""
	})
}

func strictCEUnsupportedCleanupSnapshotObjects(database *schemamodel.Database) []strictCEDesiredObject {
	return []strictCEDesiredObject{
		{name: "extensions", present: hasExtensions(database)},
		{name: "triggers", present: len(database.Triggers) > 0},
		{name: "row-level security policies", present: hasRowSecurityPolicies(database)},
		{name: "row-level security settings", present: hasRowSecuritySettings(database)},
		{name: "roles", present: len(database.Roles) > 0},
		{name: "grants", present: len(database.Grants) > 0},
		{name: "revoked grants", present: len(database.RevokedGrants) > 0},
		{name: "denied grants", present: len(database.DeniedGrants) > 0},
		// A default privilege is not one of the named objects a cleanup plan
		// lists, so without this entry strict `schema clean` would destroy an
		// object the desired-schema list above claims strict mode does not
		// model.
		{name: "default privileges", present: hasDefaultPrivileges(database)},
		{name: "managed data", present: len(database.ManagedData) > 0},
		{name: "table partitioning", present: hasTablePartitioning(database)},
	}
}

func hasTablePartitioning(database *schemamodel.Database) bool {
	return slices.ContainsFunc(database.Tables, func(table schemamodel.Table) bool {
		kinds := table.Facets.DeclaredKinds()
		return slices.Contains(kinds, pgtable.PartitionKind) || slices.Contains(kinds, pgtable.PartitionMemberKind)
	})
}

func hasPlatformOverrides(database *schemamodel.Database) bool {
	return slices.ContainsFunc(database.Tables, func(table schemamodel.Table) bool {
		return len(table.Overrides) > 0
	}) || slices.ContainsFunc(database.Fields, func(field schemamodel.Field) bool {
		return len(field.Overrides) > 0
	})
}

// Resolve reads the strict-mode selector once at the ptah-compat process
// boundary. When strict mode is selected, it also refuses extension toggles
// that would otherwise silently restore behavior outside the CE surface.
func Resolve() (Policy, error) {
	strict, err := strictCompat.Resolve()
	if err != nil {
		return Policy{}, err
	}
	if !strict {
		return Full(), nil
	}
	if err := validateStrictEnvironment(); err != nil {
		return Policy{}, err
	}
	return StrictCE(), nil
}

// gatedPresenceEnvVars select Ptah-only adapter behavior outside the generic
// flag binding. Their presence changes the process contract, so strict mode
// rejects them even when the raw value is empty.
//
// This list stays hand-written because it names variables that are NOT
// booleans, and [envbool] governs booleans only: there is no registry to derive
// it from. internal/cli/internal/envboolguard is what keeps it honest -- a `PTAH_*` name
// the tree mentions has to be either a declared boolean or a written-down
// non-boolean, and a name in both classifications fails there.
var gatedPresenceEnvVars = []string{
	// The community binary has no selection of managed ClickHouse settings.
	"PTAH_RETAIN_CLICKHOUSE_PROFILE_SETTING",
	"PTAH_LOG_FORMAT",
	// Sets the level of the default logger, which lists the objects a run's
	// aggregated warnings count. The community binary has no such setting.
	"PTAH_LOG_LEVEL",
	// Names the OCI namespace `atlas://` references resolve against. The
	// community binary has no such setting, so a strict run that consumed it
	// would fetch from a backend the oracle never reaches.
	"PTAH_ATLAS_REGISTRY",
	// Names the storage engine the revision table is created with. The
	// community binary has no such setting, so a strict run that consumed it
	// would create metadata the pinned oracle never would
	// (stokaro/ptah#2234).
	"PTAH_MIGRATIONS_ENGINE",
	// Names the manifest an executable provider is selected from. The
	// community binary has no provider concept, so a strict run that consumed
	// it would reach an engine the oracle never reaches. The variable
	// identifies a file and authorizes nothing by itself; strict mode refuses
	// it by name and never starts a provider.
	"PTAH_PROVIDER_CONFIG",
	// Selects the runner a directory is applied, rolled back and linted by,
	// the environment twin of native --runner. With golang-migrate, a file runs
	// in the transactions it opens itself, where the community binary wraps
	// every file in one of its own and has no runner to select. Of the
	// compatibility commands only `migrate down` reads it, and strict mode
	// leaves that command out; the variable is refused by name all the same,
	// so a command that comes to read it cannot carry it into a strict run.
	"PTAH_RUNNER",
	// Names the objects `migrate diff` keeps out of both sides of the
	// comparison, the spelling of the --exclude flag that command does not
	// register. The pinned community binary has no such flag on `migrate diff`
	// and no such variable; it selects the same objects only through the
	// env's `exclude` list, which strict mode keeps. It is refused by name, so
	// the PTAH_EXCLUDE twin of the CE --exclude flag on the schema commands is
	// a different variable and keeps its own rule.
	"PTAH_ATLAS_MIGRATE_DIFF_EXCLUDE",
	// Names the objects `migrate diff` keeps on both sides of the comparison,
	// a positive selection with the meaning of `schema apply --include`. The
	// pinned community binary has no --include on `migrate diff`, no such
	// variable, and no atlas.hcl list that selects the same objects there.
	"PTAH_ATLAS_MIGRATE_DIFF_INCLUDE",
}

// validateStrictEnvironment applies the strict rule to every boolean `PTAH_*`
// variable the process declares, DERIVED from [envbool.Registered] rather than
// listed here.
//
// The lists this replaced were maintained by hand next to a registry that
// already knew the answer, so the two could drift and the drift was silent: a
// variable declared correctly, and therefore invisible to internal/cli/internal/envboolguard,
// could still be missing from the strict lists, and a malformed value for it was
// ignored under strict mode instead of refused. Deriving from the registry means
// a variable is validated by the act of declaring it. See [envbool.Class] for
// where each variable states which side it is on.
//
// Every present value is parsed, whatever its class. That is deliberate and it
// is the half a "gated variables only" reading would drop: a malformed value on
// a retained variable would otherwise lie dormant until the run that happens to
// reach the behavior it controls.
func validateStrictEnvironment() error {
	for _, variable := range envbool.Registered() {
		if err := validateStrictBooleanEnvironment(variable); err != nil {
			return err
		}
	}
	for _, name := range gatedPresenceEnvVars {
		if _, present := os.LookupEnv(name); present {
			return strictEnvironmentError(name)
		}
	}
	return nil
}

// validateStrictBooleanEnvironment applies the rule to one declared variable.
func validateStrictBooleanEnvironment(variable envbool.Var) error {
	name := variable.Name()
	value, present := os.LookupEnv(name)
	if !present {
		return nil
	}
	enabled, err := envbool.Parse(name, value)
	if err != nil {
		return err
	}
	if enabled && strictRefusesEnabled(variable.Class()) {
		return strictEnvironmentError(name)
	}
	return nil
}

// strictRefusesEnabled reports whether an enabled value is refused.
//
// The default is refusal, and only [envbool.Retained] and [envbool.Selector]
// opt out of it. A variable whose declaration states nothing therefore fails
// CLOSED: it is refused loudly, on the first run that sets it, naming itself.
// The other default would be the silent one -- a gated variable somebody forgot
// to classify would be honored under strict mode, which is exactly the defect
// this derivation exists to close.
func strictRefusesEnabled(class envbool.Class) bool {
	return class != envbool.Retained && class != envbool.Selector
}

// ValidateFlagEnvironment rejects a Ptah flag environment twin that strict CE
// command construction deliberately omits. False boolean values are harmless:
// they select the same disabled state as an absent extension. Arbitrary
// PTAH-prefixed values that are not product bindings remain available to
// atlas.hcl getenv expressions.
func (p Policy) ValidateFlagEnvironment(name, value, valueType string) error {
	if !p.strictCE {
		return nil
	}
	if valueType == "bool" {
		enabled, err := envbool.Parse(name, value)
		if err != nil {
			return err
		}
		if !enabled {
			return nil
		}
	}
	return strictEnvironmentError(name)
}

func strictEnvironmentError(name string) error {
	return fmt.Errorf("%s does not allow %s", StrictCompatEnvVar, name)
}
