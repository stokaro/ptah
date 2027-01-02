// Package projectconfig loads Ptah project-level configuration from Ptah and
// Atlas project config files into one typed IR, [Config].
//
// [Load] and [LoadCollection] are the entry points for the common case: each
// reads the ptah.yaml and atlas.hcl named by its options (or the conventional
// files when a path is empty) and merges them with the documented precedence.
// An explicit path takes precedence over a conventional file, and atlas.hcl
// takes precedence when neither path was supplied. The Parse functions read a
// single format from bytes, and [Merge] gives precedence to its second config.
//
// An atlas.hcl env whose for_each expands over several values selects several
// independent config instances. The collection functions -- [LoadCollection],
// [ParseAtlasCollectionWithOptions], [ParseAtlasFSCollectionWithOptions],
// [LoadAtlasFileCollectionWithOptions] -- return all of them; the singular
// functions require exactly one selected instance and return an error rather
// than discarding the others.
package projectconfig

import (
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/zclconf/go-cty/cty"

	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/internal/atlasregistry"
	"ptah.run/internal/projectpolicy"
	"ptah.run/internal/rowpolicy"
)

const (
	// PtahFileName is the conventional Ptah project config file.
	PtahFileName = "ptah.yaml"
	// AtlasFileName is the conventional Atlas project config file.
	AtlasFileName = "atlas.hcl"
)

// Canonical online-DDL tool names accepted in project configuration.
const (
	// OnlineDDLToolGhost routes ALTERs through GitHub's gh-ost.
	OnlineDDLToolGhost = "ghost"
	// OnlineDDLToolPTOSC routes ALTERs through Percona's
	// pt-online-schema-change.
	OnlineDDLToolPTOSC = "pt-osc"
)

// Canonical online-DDL fallback policies accepted in project configuration.
const (
	// OnlineDDLFallbackError aborts instead of degrading to a plain ALTER
	// TABLE.
	OnlineDDLFallbackError = "error"
	// OnlineDDLFallbackPlain lets the migrator execute the plain ALTER TABLE.
	OnlineDDLFallbackPlain = "plain"
)

// Config is Ptah's project-level configuration IR. Loaders translate supported
// file formats into this shape; command code should consume this type instead
// of branching on the original file format.
type Config struct {
	dataPolicy rowpolicy.Policy
	// TestCases holds the selected test block by kind. An env replaces all global entries.
	TestCases map[string]AtlasTests
	// ScriptSources holds script sources from the selected env: local paths and
	// file:// URLs, and references to published scripts.
	ScriptSources []string
	// ScriptRepo is the repository the `repo` block of the selected env's
	// `script` block names, or nil when it has none.
	ScriptRepo *ScriptRepo
	// sourceFile is the path of a single parsed file, including an empty one.
	sourceFile string
	// schemaVariables holds extra attributes of the selected Atlas env.
	schemaVariables map[string]cty.Value
	// IgnoredConstructs lists the atlas.hcl names that were accepted and not
	// acted on, under Atlas CE's unknown-name policy.
	//
	// Atlas CE reports nothing for these names. Ptah records them so callers can
	// make the no-op visible; the Ptah CLIs warn on stderr while preserving the
	// command's stdout and exit code.
	IgnoredConstructs []IgnoredAtlasConstruct
	// ExporterName is the exporter an env selects, as its `exporter`
	// attribute names it. Empty means the env selects none, which is what
	// makes `--export` refusable rather than silently a no-op.
	ExporterName string
	// exporters holds atlas.hcl `exporter` block templates by name. It is
	// unexported because a caller selects one by name through Exporter rather
	// than reaching into the map, which is what lets an unknown name be
	// reported instead of silently missing (stokaro/ptah#1620).
	exporters map[string]string
	// EnvName is the selected project env name, when the source had one.
	EnvName string
	// EnvInstance is the position, from 1, of this config in the for_each
	// expansion of the atlas.hcl env block it came from, counted over every
	// element the block's for_each iterates whether or not its name was
	// selected. It is 0 when the env block has no for_each, when no env was
	// selected, and for a ptah.yaml env. A caller that runs once per instance
	// of a collection reads it to name the instance; a non-zero value says
	// the config is one instance of a collection, even when the collection
	// selected only one.
	EnvInstance int
	// DeclaredEnvs lists the env blocks the loaded files declare, whether or
	// not one was selected. A load selects an env only by name, so a caller
	// that lacks a value and selected none reads this to say which envs could
	// have supplied it.
	DeclaredEnvs []DeclaredEnv
	// DatabaseURL is the target database URL used by migration commands.
	DatabaseURL string
	// DevURL is the disposable dev/shadow database URL.
	DevURL string
	// SchemaSources are desired schema source URLs.
	SchemaSources []string
	// Schemas restricts database introspection to selected schemas.
	Schemas []string
	// Exclude lists the exclude selectors of the project config: the
	// top-level or selected env `exclude` of ptah.yaml, or the selected env's
	// `exclude` in atlas.hcl. The native comparison verbs leave the objects it
	// selects out of every state they compare, beside the selectors of their
	// own --exclude.
	Exclude []string
	// ExcludeOrigin names the config file that supplied Exclude, as the
	// caller spelled its path, or is empty when no file set the list. A
	// diagnostic about a selector in the list uses it to point at the file
	// that holds it.
	ExcludeOrigin string
	// MigrationExclude lists the selectors from Atlas migration.exclude for
	// versioned migration comparisons.
	MigrationExclude []string
	// Include lists the include selectors of the selected atlas.hcl env, the
	// default of --include: the comparison verbs keep the objects it selects on
	// both sides, and an --include value replaces it. Empty selects everything.
	Include []string
	// IncludeOrigin names the config file that supplied Include, as
	// ExcludeOrigin does for Exclude.
	IncludeOrigin string
	// PreApplyDrift is the drift check the selected atlas.hcl env declares
	// with `check "migrate_apply" { drift {} }`, or nil when it declares none.
	// `migrate apply` and `ptah migrations up` run it before any pending
	// migration.
	PreApplyDrift *PreApplyDrift
	// SecurityScan holds the settings the `security` blocks of atlas.hcl give
	// the vulnerability scan, or nil when the file has none.
	SecurityScan *SecurityScan
	// Transaction holds SQL to execute in each migration file transaction.
	Transaction *TransactionSQL
	applyRules  []applyRule
	// IgnoredExtensions names database extensions the comparison must leave
	// alone. It appends to Ptah's own default list rather than replacing it,
	// so plpgsql stays ignored whatever a project writes here.
	IgnoredExtensions []string
	// Schema holds Atlas declarative schema settings.
	Schema SchemaConfig
	// Migration holds migration-directory and runtime settings.
	Migration MigrationConfig
	// SchemaApply holds the settings of `ptah schema apply`.
	SchemaApply SchemaApplyConfig
	// OnlineDDL configures automatic online-DDL routing.
	OnlineDDL OnlineDDLConfig
	// Lint holds migration-lint settings.
	Lint LintConfig
	// Format holds Atlas-compatible output templates.
	Format FormatConfig
	// Diff holds Atlas-compatible schema diff policy.
	Diff DiffConfig
	// ExternalSchema configures an external program that emits the desired
	// schema to stdout.
	ExternalSchema ExternalSchemaConfig

	presence configPresence
	// schemaSourceVars maps a SchemaSources entry to the variable values the
	// atlas.hcl `data "hcl_schema"` block that minted it scopes to its files.
	// Read through [Config.SchemaSourceVars]; see there for the rule it carries.
	schemaSourceVars     map[string]map[string]cty.Value
	migrationDirectories map[string]MigrationDirectorySource
	// compositeSchemas holds the evaluated atlas.hcl `data "composite_schema"`
	// blocks by name. Read through [Config.CompositeSchema].
	compositeSchemas map[string]CompositeSchema
}

// SchemaVariables returns a copy of the input variables the selected Atlas
// environment supplies to unscoped HCL schema files.
func (c Config) SchemaVariables() map[string]cty.Value {
	return maps.Clone(c.schemaVariables)
}

// SchemaEnvAttribute reads one extra Atlas environment attribute.
func (c Config) SchemaEnvAttribute(name string) (cty.Value, bool) {
	value, found := c.schemaVariables[name]
	return value, found
}

// DeclaredSettings returns the effective project settings supplied by files.
// Inferred values and selection metadata are omitted. Related diff, output,
// and lint-rule settings are reported under their common setting name.
func (c Config) DeclaredSettings() []string {
	settings := make(map[string]bool, len(c.presence))
	for field := range c.presence {
		name := string(field)
		switch {
		case field == fieldEnvName || strings.HasPrefix(name, "default:"):
			continue
		case field == fieldDiffSkip:
			name = "diff"
		case strings.HasPrefix(name, "format."):
			name = "format"
		case strings.HasPrefix(name, lintRuleConfigFieldPrefix):
			name = "lint.rules"
		}
		settings[name] = true
	}
	mode := c.Schema.Mode
	for name, declared := range map[string]bool{
		"check.migrate_apply.drift": c.PreApplyDrift != nil,
		"diff": c.Diff.Skip != (DiffSkipConfig{}) || c.Diff.ConcurrentIndex != (DiffConcurrentIndexConfig{}) || c.Diff.OnlineAlter.Set ||
			c.Diff.Guards != (GuardDiff{}) || c.Diff.Postgres != (PostgresDiff{}) || len(c.Diff.AllowRecreate)+len(c.Diff.Dialects) != 0,
		"exporter":         c.ExporterName != "" || len(c.exporters) != 0,
		"migration.log":    c.Migration.Log.Set,
		"migration.repo":   c.Migration.Repo != nil,
		"schema.mode":      len(mode.ExcludePatterns())+len(mode.Engines) != 0,
		"schema.repo":      c.Schema.Repo.Storage != nil,
		"script.repo":      c.ScriptRepo != nil,
		"schema.variables": len(c.schemaVariables) != 0,
		"schema_apply.log": c.SchemaApply.Log.Set,
		"security":         c.SecurityScan != nil,
	} {
		if declared {
			settings[name] = true
		}
	}
	return slices.Sorted(maps.Keys(settings))
}

// SchemaSourceVars reports the variable values scoped to one desired-state
// schema source, and whether that source came from an atlas.hcl
// `data "hcl_schema"` block at all.
//
// The bool is the load-bearing half. A data source that declares NO `vars`
// still closes the boundary, so `ok` cannot be derived from a non-empty map.
// Measured on the pinned Atlas community binary v1.3.0 with
// `schema apply --env local --dry-run` against a schema file declaring
// `variable "tenant" { type = string }` with no default, exit codes read
// directly from unpiped invocations:
//
//	src = data.hcl_schema.app.url, vars = { tenant = "acme" }   -> 0
//	src = data.hcl_schema.app.url, no vars                      -> 1  missing value
//	                                                                  for required
//	                                                                  variable "tenant"
//	  ... the same run with --var tenant=acme                   -> 1  (the leak probe:
//	                                                                  the flag does not
//	                                                                  cross the boundary)
//	src = "file://s.hcl" with --var tenant=acme                 -> 0  (the control:
//	                                                                  --var DOES reach a
//	                                                                  file that no data
//	                                                                  source selected)
//
// The control is what separates "the boundary is closed" from "this binary has
// no --var": the same flag, the same file, the same command, and only the way
// the env names the source differs.
//
// A string, a number and a bool are string values, for the variable's declared
// type to convert. A list, a set and a map keep the type the project file gave
// them. The map is a copy.
func (c Config) SchemaSourceVars(rawURL string) (map[string]cty.Value, bool) {
	values, ok := c.schemaSourceVars[rawURL]
	if !ok {
		return nil, false
	}
	return maps.Clone(values), true
}

// DeclaredEnv is one env block a project file declares.
type DeclaredEnv struct {
	// File is the path of the declaring file as the loader was given it.
	File string
	// Name is the env's name. It is empty for an atlas.hcl env block with no
	// label, whose name comes from its `name` attribute.
	Name string
}

// MigrationDirectorySource is the rendered filesystem and source path behind
// one data.template_dir URL. FileSystem is the immutable view commands read;
// Path is relative to the atlas.hcl root and is where writing migration verbs
// synchronize newly created files.
type MigrationDirectorySource struct {
	FileSystem fs.FS
	Path       string
	// ReadOnly marks a source with no local directory behind it, so a writing
	// verb is refused rather than given a path to create.
	//
	// A rendered template directory has a real path under the project root and
	// a writer synchronizes into it. A directory fetched from a registry does
	// not: giving the writer an OCI reference to join to the root would create
	// a literal `oci:/registry/repo:tag` directory and report success while the
	// registry stayed unchanged (stokaro/ptah#1210).
	ReadOnly bool
	// Refusal, when not nil, is why no verb may use the directory: every read
	// of FileSystem fails with it, and a writing verb returns it in place of
	// the read-only refusal. The strict compatibility policy sets it for a
	// directory the community binary does not read.
	Refusal error
	// reference is the `atlas://` reference a `data "remote_dir"` block
	// names, read through the selected env's repo block once it is parsed.
	reference string
}

// MigrationDirectoryFS returns the immutable filesystem produced for a
// data.template_dir URL. The boolean is false for ordinary file:// and remote
// migration directories.
func (c Config) MigrationDirectoryFS(rawURL string) (fs.FS, bool) {
	source, ok := c.migrationDirectories[rawURL]
	return source.FileSystem, ok
}

// MigrationDirectorySource returns the rendered filesystem and sandboxed
// backing path produced for a data.template_dir URL. The boolean is false for
// ordinary file:// and remote migration directories.
func (c Config) MigrationDirectorySource(rawURL string) (MigrationDirectorySource, bool) {
	source, ok := c.migrationDirectories[rawURL]
	return source, ok
}

func cloneMigrationDirectories(
	source map[string]MigrationDirectorySource,
) map[string]MigrationDirectorySource {
	if len(source) == 0 {
		return nil
	}
	return maps.Clone(source)
}

// Value carries a project-config value together with whether a source or
// programmatic override supplied it. Command defaults must apply only when
// Present is false.
type Value[T any] struct {
	Value   T
	Present bool
}

// StringField identifies one string-valued Config field for presence-aware
// command-default resolution.
type StringField uint8

// String-valued project-config fields.
const (
	StringEnvName StringField = iota
	StringDatabaseURL
	StringDevURL
	StringMigrationDir
	StringMigrationFormat
	StringMigrationRevisionsSchema
	StringMigrationRevisionsTable
	StringMigrationRevisionFormat
	StringMigrationLockTimeout
	StringMigrationStatementTimeout
	StringMigrationConnectTimeout
	StringMigrationMigrationLockTimeout
	StringMigrationExecOrder
	StringMigrationTxMode
	StringMigrationPreUpHook
	StringMigrationPreDownHook
	StringMigrationPostgresDumpTo
	StringMigrationMySQLDumpTo
	StringMigrationWebhook
	StringOnlineDDLTool
	StringOnlineDDLFallback
	StringLintDialect
	StringLintGitBase
	StringLintGitDir
	StringFormatMigrateApply
	StringFormatMigrateDiff
	StringFormatMigrateLint
	StringFormatMigrateStatus
	StringFormatSchemaApply
	StringFormatSchemaClean
	StringFormatSchemaDiff
	StringFormatSchemaInspect
	StringExternalSchemaFormat
	StringExternalSchemaWorkingDir
	// StringMigrationBaseline is appended rather than filed next to the other
	// migration names on purpose: StringField is an exported iota enum, and
	// inserting into the middle would renumber every constant after it.
	StringMigrationBaseline
	// StringMigrationRunner is appended for the same reason.
	StringMigrationRunner
	// StringMigrationMigrationLockName is appended for the same reason.
	StringMigrationMigrationLockName
	// StringMigrationToVersion identifies the configured migration apply bound.
	StringMigrationToVersion
	// StringFormatMigrateDrift selects the template for drift reports.
	StringFormatMigrateDrift
	// StringFormatMigrateDown selects the template for rollback reports.
	StringFormatMigrateDown
	stringFieldCount
)

type configField string

const (
	fieldEnvName                   configField = "env.name"
	fieldDatabaseURL               configField = "database.url"
	fieldDevURL                    configField = "database.dev_url"
	fieldSchemaSources             configField = "schema.sources"
	fieldSchemas                   configField = "database.schemas"
	fieldExclude                   configField = "database.exclude"
	fieldInclude                   configField = "database.include"
	fieldIgnoredExtensions         configField = "database.ignore_extensions"
	fieldMigrationDir              configField = "migration.dir"
	fieldMigrationFormat           configField = "migration.format"
	fieldMigrationRevisionsSchema  configField = "migration.revisions_schema"
	fieldMigrationRevisionsTable   configField = "migration.revisions_table"
	fieldMigrationRevisionFormat   configField = "migration.revision_format"
	fieldMigrationLockTimeout      configField = "migration.lock_timeout"
	fieldMigrationStatementTimeout configField = "migration.statement_timeout"
	fieldMigrationConnectTimeout   configField = "migration.connect_timeout"
	fieldMigrationMigrationLock    configField = "migration.migration_lock_timeout"
	fieldMigrationLockName         configField = "migration.migration_lock_name"
	fieldMigrationExecOrder        configField = "migration.exec_order"
	fieldMigrationTxMode           configField = "migration.tx_mode"
	fieldMigrationPreUpHook        configField = "migration.pre_up_hook"
	fieldMigrationPreDownHook      configField = "migration.pre_down_hook"
	fieldMigrationPostgresDumpTo   configField = "migration.pg_dump_to"
	fieldMigrationMySQLDumpTo      configField = "migration.mysqldump_to"
	fieldMigrationWebhook          configField = "migration.webhook"
	fieldMigrationBaseline         configField = "migration.baseline"
	fieldMigrationToVersion        configField = "migration.to_version"
	fieldMigrationExclude          configField = "migration.exclude"
	fieldMigrationRunner           configField = "migration.runner"
	fieldOnlineDDLTool             configField = "online_ddl.tool"
	fieldOnlineDDLThresholdRows    configField = "online_ddl.threshold_rows"
	fieldOnlineDDLArgs             configField = "online_ddl.args"
	fieldOnlineDDLFallback         configField = "online_ddl.fallback"
	fieldLintDialect               configField = "lint.dialect"
	fieldLintDisabledRules         configField = "lint.disabled_rules"
	fieldLintRuleConfigs           configField = "lint.rules"
	fieldLintAnalyzers             configField = "lint.analyzers"
	fieldLintReview                configField = "lint.review"
	fieldLintNaming                configField = "lint.naming"
	fieldLintLatest                configField = "lint.latest"
	fieldLintGitBase               configField = "lint.git.base"
	fieldLintGitDir                configField = "lint.git.dir"
	fieldFormatMigrateApply        configField = "format.migrate.apply"
	fieldFormatMigrateDiff         configField = "format.migrate.diff"
	fieldFormatMigrateLint         configField = "format.migrate.lint"
	fieldFormatMigrateStatus       configField = "format.migrate.status"
	fieldFormatMigrateDrift        configField = "format.migrate.drift"
	fieldFormatMigrateDown         configField = "format.migrate.down"
	fieldFormatSchemaApply         configField = "format.schema.apply"
	fieldFormatSchemaClean         configField = "format.schema.clean"
	fieldFormatSchemaDiff          configField = "format.schema.diff"
	fieldFormatSchemaInspect       configField = "format.schema.inspect"
	fieldExternalSchemaProgram     configField = "external_schema.program"
	fieldExternalSchemaFormat      configField = "external_schema.format"
	fieldExternalSchemaWorkingDir  configField = "external_schema.working_dir"
	fieldExternalSchemaTimeout     configField = "external_schema.timeout"
	fieldExternalSchemaEnv         configField = "external_schema.env"
	fieldSchemaRepoName            configField = "schema.repo.name"
	// fieldDiffBlock and fieldDiffSkip record that an env of a project file
	// writes a diff block, and a skip block inside one, labeled or not. Only
	// the env parser marks them, and only [Merge] reads them, from the
	// override; see [DiffConfig.replacedBy].
	fieldDiffBlock configField = "diff"
	fieldDiffSkip  configField = "diff.skip"
	// The two below record a migration layout a project file filled in without
	// writing it, which a written value from the other file replaces. See
	// [Merge].
	fieldDefaultMigrationFormat         configField = "default:migration.format"
	fieldDefaultMigrationRevisionFormat configField = "default:migration.revision_format"
	lintRuleConfigFieldPrefix                       = "lint.rules."
)

type configPresence map[configField]struct{}

func (p configPresence) has(field configField) bool {
	_, ok := p[field]
	return ok
}

func (p *configPresence) mark(field configField) {
	if *p == nil {
		*p = make(configPresence)
	}
	(*p)[field] = struct{}{}
}

func (p *configPresence) unmark(field configField) {
	delete(*p, field)
}

func (p *configPresence) removePrefix(prefix string) {
	for field := range *p {
		if strings.HasPrefix(string(field), prefix) {
			delete(*p, field)
		}
	}
}

func (p configPresence) clone() configPresence {
	if len(p) == 0 {
		return nil
	}
	result := make(configPresence, len(p))
	for field := range p {
		result[field] = struct{}{}
	}
	return result
}

func lintRuleSeverityField(code string) configField {
	return configField(lintRuleConfigFieldPrefix + code + ".severity")
}

func lintRuleExcludeField(code string) configField {
	return configField(lintRuleConfigFieldPrefix + code + ".exclude")
}

type stringFieldDescriptor struct {
	presence configField
	value    func(Config) string
}

var stringFieldDescriptors = [stringFieldCount]stringFieldDescriptor{
	StringEnvName: {
		presence: fieldEnvName,
		value:    func(c Config) string { return c.EnvName },
	},
	StringDatabaseURL: {
		presence: fieldDatabaseURL,
		value:    func(c Config) string { return c.DatabaseURL },
	},
	StringDevURL: {
		presence: fieldDevURL,
		value:    func(c Config) string { return c.DevURL },
	},
	StringMigrationDir: {
		presence: fieldMigrationDir,
		value:    func(c Config) string { return c.Migration.Dir },
	},
	StringMigrationFormat: {
		presence: fieldMigrationFormat,
		value:    func(c Config) string { return c.Migration.Format },
	},
	StringMigrationRevisionsSchema: {
		presence: fieldMigrationRevisionsSchema,
		value:    func(c Config) string { return c.Migration.RevisionsSchema },
	},
	StringMigrationBaseline: {
		presence: fieldMigrationBaseline,
		value:    func(c Config) string { return c.Migration.Baseline },
	},
	StringMigrationToVersion: {
		presence: fieldMigrationToVersion,
		value:    func(c Config) string { return c.Migration.ToVersion },
	},
	StringMigrationRunner: {
		presence: fieldMigrationRunner,
		value:    func(c Config) string { return c.Migration.Runner },
	},
	StringMigrationRevisionsTable: {
		presence: fieldMigrationRevisionsTable,
		value:    func(c Config) string { return c.Migration.RevisionsTable },
	},
	StringMigrationRevisionFormat: {
		presence: fieldMigrationRevisionFormat,
		value:    func(c Config) string { return c.Migration.RevisionFormat },
	},
	StringMigrationLockTimeout: {
		presence: fieldMigrationLockTimeout,
		value:    func(c Config) string { return c.Migration.LockTimeout },
	},
	StringMigrationStatementTimeout: {
		presence: fieldMigrationStatementTimeout,
		value:    func(c Config) string { return c.Migration.StatementTimeout },
	},
	StringMigrationConnectTimeout: {
		presence: fieldMigrationConnectTimeout,
		value:    func(c Config) string { return c.Migration.ConnectTimeout },
	},
	StringMigrationMigrationLockTimeout: {
		presence: fieldMigrationMigrationLock,
		value:    func(c Config) string { return c.Migration.MigrationLockTimeout },
	},
	StringMigrationMigrationLockName: {
		presence: fieldMigrationLockName,
		value:    func(c Config) string { return c.Migration.MigrationLockName },
	},
	StringMigrationExecOrder: {
		presence: fieldMigrationExecOrder,
		value:    func(c Config) string { return c.Migration.ExecOrder },
	},
	StringMigrationTxMode: {
		presence: fieldMigrationTxMode,
		value:    func(c Config) string { return c.Migration.TxMode },
	},
	StringMigrationPreUpHook: {
		presence: fieldMigrationPreUpHook,
		value:    func(c Config) string { return c.Migration.PreUpHook },
	},
	StringMigrationPreDownHook: {
		presence: fieldMigrationPreDownHook,
		value:    func(c Config) string { return c.Migration.PreDownHook },
	},
	StringMigrationPostgresDumpTo: {
		presence: fieldMigrationPostgresDumpTo,
		value:    func(c Config) string { return c.Migration.PostgresDumpTo },
	},
	StringMigrationMySQLDumpTo: {
		presence: fieldMigrationMySQLDumpTo,
		value:    func(c Config) string { return c.Migration.MySQLDumpTo },
	},
	StringMigrationWebhook: {
		presence: fieldMigrationWebhook,
		value:    func(c Config) string { return c.Migration.Webhook },
	},
	StringOnlineDDLTool: {
		presence: fieldOnlineDDLTool,
		value:    func(c Config) string { return c.OnlineDDL.Tool },
	},
	StringOnlineDDLFallback: {
		presence: fieldOnlineDDLFallback,
		value:    func(c Config) string { return c.OnlineDDL.Fallback },
	},
	StringLintDialect: {
		presence: fieldLintDialect,
		value:    func(c Config) string { return c.Lint.Dialect },
	},
	StringLintGitBase: {
		presence: fieldLintGitBase,
		value:    func(c Config) string { return c.Lint.GitBase },
	},
	StringLintGitDir: {
		presence: fieldLintGitDir,
		value:    func(c Config) string { return c.Lint.GitDir },
	},
	StringFormatMigrateApply: {
		presence: fieldFormatMigrateApply,
		value:    func(c Config) string { return c.Format.Migrate.Apply },
	},
	StringFormatMigrateDiff: {
		presence: fieldFormatMigrateDiff,
		value:    func(c Config) string { return c.Format.Migrate.Diff },
	},
	StringFormatMigrateLint: {
		presence: fieldFormatMigrateLint,
		value:    func(c Config) string { return c.Format.Migrate.Lint },
	},
	StringFormatMigrateStatus: {
		presence: fieldFormatMigrateStatus,
		value:    func(c Config) string { return c.Format.Migrate.Status },
	},
	StringFormatMigrateDown: {
		presence: fieldFormatMigrateDown,
		value:    func(c Config) string { return c.Format.Migrate.Down },
	},
	StringFormatMigrateDrift: {
		presence: fieldFormatMigrateDrift,
		value:    func(c Config) string { return c.Format.Migrate.Drift },
	},
	StringFormatSchemaApply: {
		presence: fieldFormatSchemaApply,
		value:    func(c Config) string { return c.Format.Schema.Apply },
	},
	StringFormatSchemaClean: {
		presence: fieldFormatSchemaClean,
		value:    func(c Config) string { return c.Format.Schema.Clean },
	},
	StringFormatSchemaDiff: {
		presence: fieldFormatSchemaDiff,
		value:    func(c Config) string { return c.Format.Schema.Diff },
	},
	StringFormatSchemaInspect: {
		presence: fieldFormatSchemaInspect,
		value:    func(c Config) string { return c.Format.Schema.Inspect },
	},
	StringExternalSchemaFormat: {
		presence: fieldExternalSchemaFormat,
		value:    func(c Config) string { return c.ExternalSchema.Format },
	},
	StringExternalSchemaWorkingDir: {
		presence: fieldExternalSchemaWorkingDir,
		value:    func(c Config) string { return c.ExternalSchema.WorkingDir },
	},
}

// StringValue returns a string-valued field together with its source presence.
// Non-empty programmatic values count as present even without loader metadata.
// Unknown fields return an absent value.
func (c Config) StringValue(field StringField) Value[string] {
	if field >= stringFieldCount {
		return Value[string]{}
	}
	descriptor := stringFieldDescriptors[field]
	value := descriptor.value(c)
	return Value[string]{
		Value:   value,
		Present: c.presence.has(descriptor.presence) || value != "",
	}
}

// SchemaSourcesValue returns the desired schema sources with presence.
func (c Config) SchemaSourcesValue() Value[[]string] {
	return Value[[]string]{
		Value:   slices.Clone(c.SchemaSources),
		Present: c.presence.has(fieldSchemaSources) || len(c.SchemaSources) > 0,
	}
}

// SchemasValue returns the configured introspection schemas with presence.
func (c Config) SchemasValue() Value[[]string] {
	return Value[[]string]{
		Value:   slices.Clone(c.Schemas),
		Present: c.presence.has(fieldSchemas) || len(c.Schemas) > 0,
	}
}

// IgnoredExtensionsValue returns the extensions the comparison must leave alone,
// with presence. The list adds to Ptah's defaults, so an empty present value
// asks for the defaults alone rather than for managing every extension.
func (c Config) IgnoredExtensionsValue() Value[[]string] {
	return Value[[]string]{
		Value:   slices.Clone(c.IgnoredExtensions),
		Present: c.presence.has(fieldIgnoredExtensions) || len(c.IgnoredExtensions) > 0,
	}
}

// LintLatestValue returns lint.latest with presence. A present nil pointer is
// retained for completeness even though supported loaders materialize an int.
func (c Config) LintLatestValue() Value[int] {
	value := 0
	if c.Lint.Latest != nil {
		value = *c.Lint.Latest
	}
	return Value[int]{
		Value:   value,
		Present: c.presence.has(fieldLintLatest) || c.Lint.Latest != nil,
	}
}

// OnlineDDLConfig configures automatic online-DDL routing for ALTER TABLE
// statements.
type OnlineDDLConfig struct {
	// Tool selects the online-DDL tool: "ghost" or "pt-osc". Empty disables
	// automatic routing; per-migration directives keep working.
	Tool string
	// ThresholdRows routes ALTER TABLE statements when the target table's
	// estimated row count is at or above this value. Zero disables automatic
	// routing.
	ThresholdRows int64
	// Args are extra arguments appended to every online-DDL tool invocation.
	Args []string
	// Fallback controls what happens when a selected online-DDL path cannot be
	// used: "error" aborts and "plain" executes the plain ALTER TABLE. Empty
	// uses the source default.
	Fallback string
}

// Enabled reports whether automatic threshold routing is configured.
// Directive-based routing works regardless.
func (c OnlineDDLConfig) Enabled() bool {
	return c.Tool != "" && c.ThresholdRows > 0
}

// Validate checks the online-DDL configuration values against the canonical
// vocabulary: Tool must be empty, [OnlineDDLToolGhost], or
// [OnlineDDLToolPTOSC]; Fallback must be empty, [OnlineDDLFallbackError], or
// [OnlineDDLFallbackPlain]; ThresholdRows must not be negative and, when
// positive, requires a Tool.
//
// [ParsePtah] calls Validate during parse, so a policy read from ptah.yaml
// arrives validated. An embedder that builds or mutates a Config
// programmatically should call it before handing the config on: nothing
// downstream re-reads the configuration file, so a value that never went
// through a parse has not been checked for it.
func (c OnlineDDLConfig) Validate() error {
	switch c.Tool {
	case "", OnlineDDLToolGhost, OnlineDDLToolPTOSC:
	default:
		return fmt.Errorf(
			"unknown online_ddl tool %q: expected %s or %s",
			c.Tool,
			OnlineDDLToolGhost,
			OnlineDDLToolPTOSC,
		)
	}
	if c.ThresholdRows < 0 {
		return fmt.Errorf("online_ddl threshold_rows must not be negative, got %d", c.ThresholdRows)
	}
	if c.ThresholdRows > 0 && c.Tool == "" {
		return fmt.Errorf("online_ddl threshold_rows is set but no tool is configured")
	}
	switch c.Fallback {
	case "", OnlineDDLFallbackError, OnlineDDLFallbackPlain:
		return nil
	default:
		return fmt.Errorf(
			"unknown online_ddl fallback %q: expected %s or %s",
			c.Fallback,
			OnlineDDLFallbackError,
			OnlineDDLFallbackPlain,
		)
	}
}

// ExternalSchemaConfig configures an external program whose standard output is
// the desired schema. It is Ptah's open equivalent of Atlas's external_schema
// data source: Program is run directly (no shell) and must print the complete
// desired schema as SQL, HCL, or YAML to stdout.
type ExternalSchemaConfig struct {
	// Program is the executable and its arguments as an explicit argv list.
	// Program[0] is the command; it is run without a shell.
	Program []string
	// Format is the stdout format: "sql" (default), "hcl", or "yaml".
	Format string
	// WorkingDir is the directory the program runs in; empty uses the current
	// working directory.
	WorkingDir string
	// Timeout covers the program and the schema it emits. Zero uses the loader default.
	Timeout time.Duration
	// Env holds extra "KEY=VALUE" entries passed to the program.
	Env []string
	// Origin names the config file that supplied Program: PtahFileName for a
	// ptah.yaml external_schema block or AtlasFileName for an atlas.hcl
	// data.external_schema source. Safety-gate errors use it to point the user
	// at the file that configured the program.
	Origin string
	// Secrets are values the program's diagnostics are masked against beside
	// what Program and Env show, because they carry no name or address that
	// says they are secrets: the values an atlas.hcl declares sensitive and
	// what reaches the password of an address it writes. A ptah.yaml block
	// sets none.
	Secrets []string
}

// ConfigBool preserves whether a boolean project config value was set
// explicitly, which is needed for Atlas global/env inheritance.
type ConfigBool struct {
	Value bool
	Set   bool
}

// SchemaConfig holds Atlas env.schema settings.
type SchemaConfig struct {
	Mode SchemaModeConfig
	Repo SchemaRepoConfig
}

// SchemaRepoConfig holds Atlas env.schema.repo settings: the name of the schema
// repository a hosted registry would store the desired state under, and the
// storage the env's `atlas://` desired state is read from.
//
// The name is decoded and type-checked because the pinned community binary
// decodes it -- `repo { name = 1 }` is refused with `value of attr "name"
// cannot be read as string` on a command as cheap as `schema inspect`. Nothing
// reads the value afterwards, and that is also measured: with the community
// binary, `schema inspect`, `schema apply --dry-run`, and `schema apply
// --auto-approve` (both on an empty database and incrementally) produce
// byte-identical output with and without the block, and an `atlas://` URL is
// refused identically either way ("atlas remote state is not supported by the
// community version of Atlas"). Ptah likewise has no hosted registry --
// `schema plan --repo` already says so -- so accepting the name and acting on
// nothing is exact parity, not silent non-enforcement.
type SchemaRepoConfig struct {
	Name string
	// Storage is what the block's `url` and `backup` name for the env's
	// `atlas://` schema sources and `data "remote_schema"` blocks. It is nil
	// when the block names none, and a reference then resolves against
	// PTAH_ATLAS_REGISTRY.
	Storage *RepoStorage
}

// SchemaModeConfig holds Atlas env.schema.mode settings. A false value leaves
// a kind of object out of every comparison the env's commands make, and
// [SchemaModeConfig.ExcludePatterns] says which kinds each one covers. A true
// or absent value asks for what Ptah does without the setting, which is to
// manage the kind.
type SchemaModeConfig struct {
	// Funcs covers functions and procedures.
	Funcs ConfigBool
	// Objects covers the engine-specific kinds that no other setting names,
	// such as extensions, sequences and publications. Tables, views, types,
	// functions and triggers are not among them.
	Objects ConfigBool
	// Permissions covers grants and default privileges.
	Permissions ConfigBool
	// Roles covers roles and users.
	Roles ConfigBool
	// Schemas covers schemas, on MySQL and MariaDB databases, and everything
	// in them, whatever the other settings say: what is left are the objects
	// of the whole database or server, such as roles.
	Schemas ConfigBool
	// Tables covers tables with everything that belongs to one.
	Tables ConfigBool
	// Triggers covers the triggers of tables and of views.
	Triggers ConfigBool
	// Types covers enums, domains, composite types, range types and the other
	// types a schema holds, such as an alias type of SQL Server.
	Types ConfigBool
	// Views covers views, materialized views and continuous aggregates.
	Views ConfigBool
	// Engines are the settings of the labeled `mode "<engine>"` blocks that
	// Ptah carries out, in the order the file writes them: the attributes the
	// engine's descriptor lists in its Atlas.ModeExclusions. A block applies
	// to its engine alone, so each setting's selector names that engine's
	// objects and nothing on another target.
	Engines []EngineModeSetting
}

// EngineModeSetting is one attribute of a labeled atlas.hcl
// `mode "<engine>"` block, such as `policies` in `mode "clickhouse"`.
type EngineModeSetting struct {
	// Dialect is the engine the block's label names, as
	// [ptah.run/core/platform.NormalizeDialect] spells it.
	Dialect string
	// Attribute is the attribute's name.
	Attribute string
	// Value is the attribute's value.
	Value ConfigBool
}

// MigrationConfig is the migration section of the project config IR.
type MigrationConfig struct {
	Dir string
	// DirReference is migration.dir as atlas.hcl writes it, such as
	// file://migrations, where Dir holds what it resolves to. It is for a
	// report to a reader; every command opens Dir. It is empty when Dir is the
	// value the file wrote, as it is for ptah.yaml.
	DirReference         string
	Format               string
	RevisionsSchema      string
	RevisionsTable       string
	RevisionFormat       string
	LockTimeout          string
	StatementTimeout     string
	ConnectTimeout       string
	MigrationLockTimeout string
	MigrationLockName    string
	// AtlasLockName is the per-target migration.lock_name from atlas.hcl.
	// Forwarded runs must leave the native migration_lock_name alone.
	AtlasLockName Value[string]
	// SkipLock carries the Atlas migration.skip_lock setting for migrate apply.
	SkipLock       ConfigBool
	ExecOrder      string
	TxMode         string
	PreUpHook      string
	PreDownHook    string
	PostgresDumpTo string
	MySQLDumpTo    string
	Webhook        string
	// Baseline is the migration version `migrate apply` marks as already
	// applied before running the pending ones, the config spelling of its
	// --baseline flag.
	Baseline string
	// ToVersion limits migration application to the named version.
	ToVersion string
	// Runner is the tool the migration directory is written for, which
	// decides who opens the transaction each file runs in: "ptah", whose
	// migrator wraps each file, or "golang-migrate", which opens none. Empty
	// is "ptah".
	Runner string
	// Log is the append-only record of migration operations. It is a
	// tri-state so an explicit false can turn off what is on by default.
	Log ConfigBool
	// Repo is the storage the env's atlas.hcl `migration.repo` block names
	// for its `atlas://` migration directory. It is nil when the block names
	// none, and an `atlas://` reference then resolves against
	// PTAH_ATLAS_REGISTRY.
	Repo *RepoStorage
}

// RepoStorage holds the `url` and `backup` attributes of an atlas.hcl
// env.migration.repo, env.schema.repo or env.script.repo block. A URL and PTAH_ATLAS_REGISTRY
// together are refused when an `atlas://` reference is resolved, rather than
// one taking precedence.
type RepoStorage struct {
	// URL is the storage root repositories are read from: an oci:// or ecr://
	// namespace or an s3://, gs:// or azureblob:// bucket.
	URL string
	// Backups are storage roots read from, in order, when URL is
	// unavailable.
	Backups []string
}

// ScriptRepo is the repository of the data scripts of an atlas.hcl env.
type ScriptRepo struct {
	// Name is the repository a `script push` without an argument writes, with an
	// optional `:tag`. It may be empty.
	Name string
	// Storage is where the env's `atlas://` script references resolve, or nil
	// when the block names no url and no backup.
	Storage *RepoStorage
}

// storage returns the repo block as the `atlas://` resolver reads it. A nil
// block names no storage, and a reference then resolves against
// PTAH_ATLAS_REGISTRY.
func (c *RepoStorage) storage() atlasregistry.Storage {
	if c == nil {
		return atlasregistry.Storage{}
	}
	return atlasregistry.Storage{URL: c.URL, Backups: slices.Clone(c.Backups)}
}

// MigrationLogEnabled reports whether the project keeps the operation log. It
// is on unless the project turned it off.
func (c MigrationConfig) MigrationLogEnabled() bool {
	return !c.Log.Set || c.Log.Value
}

// SchemaApplyConfig is the schema_apply section of the project config IR.
type SchemaApplyConfig struct {
	// Log is the append-only record `ptah schema apply` keeps of the plans it
	// applied. It is a tri-state so an explicit false can turn off what is on
	// by default.
	Log ConfigBool
}

// LogEnabled reports whether the project keeps the schema apply log. It is on
// unless the project turned it off.
func (c SchemaApplyConfig) LogEnabled() bool {
	return !c.Log.Set || c.Log.Value
}

// LintConfig is the lint section of the project config IR.
type LintConfig struct {
	// UnsupportedAnalyzerOption identifies policy a lint run would silently omit.
	UnsupportedAnalyzerOption string
	Dialect                   string
	DisabledRules             []string
	RuleConfigs               map[string]LintRuleConfig
	Latest                    *int
	GitBase                   string
	GitDir                    string
	// Review requires interactive approval for compatibility schema apply.
	Review string
	// Naming is the `lint { naming { } }` block: the naming convention the
	// NM rules enforce, in the project-file spelling of the same model
	// .ptah-lint.yaml carries under `naming`.
	Naming *LintNamingConfig
}

// LintNamingConfig is the project-file spelling of a naming convention.
// Error is Atlas's `error = true`, which reports the six findings at error
// severity.
type LintNamingConfig struct {
	Match      string
	Message    string
	Error      bool
	Schema     *LintNamingPattern
	Table      *LintNamingPattern
	Column     *LintNamingPattern
	Index      *LintNamingPattern
	ForeignKey *LintNamingPattern
	Check      *LintNamingPattern
}

// LintNamingPattern is the convention for one kind of name.
type LintNamingPattern struct {
	Match   string
	Message string
}

// LintRuleConfig holds project-level overrides for one lint rule code or
// rule-family prefix.
type LintRuleConfig struct {
	Severity string
	Exclude  []string

	// Match declares a rule rather than configuring one; the remaining fields
	// describe it. This is the project-file spelling of the same declaration
	// `.ptah-lint.yaml` carries, so a rule behaves identically whichever file
	// it was written in (stokaro/ptah#1706).
	Match         string
	Message       string
	Title         string
	Dialects      []string
	AppliesToDown bool
}

// FormatConfig holds Atlas env.format command templates.
type FormatConfig struct {
	Migrate MigrateFormatConfig
	Schema  SchemaFormatConfig
}

// MigrateFormatConfig holds Atlas env.format.migrate templates.
type MigrateFormatConfig struct {
	Down   string
	Drift  string
	Apply  string
	Diff   string
	Lint   string
	Status string
}

// SchemaFormatConfig holds Atlas env.format.schema templates.
type SchemaFormatConfig struct {
	Apply   string
	Clean   string
	Diff    string
	Inspect string
}

// DiffConfig holds Atlas diff policy blocks.
type DiffConfig struct {
	// MergeTree holds the cluster and index policy of a labeled MergeTree target.
	MergeTree       MergeTreeDiffConfig
	Skip            DiffSkipConfig
	ConcurrentIndex DiffConcurrentIndexConfig
	Postgres        PostgresDiff
	Guards          GuardDiff
	// OnlineAlter asks a generated migration to tell the server to apply it
	// without blocking writes: the MySQL-family ALGORITHM and LOCK clauses, or
	// a PostgreSQL constraint added NOT VALID and validated separately.
	OnlineAlter ConfigBool
	// AllowRecreate holds the `diff "<dialect>" { allow_recreate = ... }`
	// blocks of an Atlas project file, top-level and env, by the dialect's
	// name; an env's block merges over the top-level one. A dialect set to
	// true has its plans create a table again, and keep its rows, where the
	// engine has no ALTER TABLE for the change. Each value is a tri-state so an
	// explicit false can override an inherited true.
	AllowRecreate map[string]ConfigBool
	// Dialects holds the skip and concurrent_index blocks of the labeled
	// `diff "<dialect>"` blocks of an Atlas project file, by the dialect's
	// name, as [ptah.run/core/platform.NormalizeDialect] spells it. A plan for
	// that dialect reads them over the unlabeled block's; see
	// [DiffConfig.ForDialect].
	Dialects map[string]DialectDiffConfig
}

// DialectDiffConfig holds the policy blocks of the labeled diff blocks for one
// dialect, by where the project file writes them. A plan for the dialect reads
// both levels, the env's values over the top level's. A plan for another
// dialect reads them apart: a value the top level sets is decided by a nearer
// block when the env's labeled block for the plan's own dialect sets it too.
type DialectDiffConfig struct {
	// TopLevel holds the values the top-level labeled block sets, less the
	// blocks the env's diff blocks replace: an env skip block replaces the
	// top-level skip blocks, and any env diff block the top-level
	// concurrent_index blocks.
	TopLevel DialectDiffValues
	// Env holds the values the env's labeled block sets.
	Env DialectDiffValues
	// Blocks names the policy blocks the labeled blocks hold, in
	// alphabetical order, whether or not they set anything.
	Blocks []string
}

// DialectDiffValues holds the skip and concurrent_index values one labeled
// diff block sets.
type DialectDiffValues struct {
	Skip            DiffSkipConfig
	ConcurrentIndex DiffConcurrentIndexConfig
	Postgres        PostgresDiff
	Guards          GuardDiff
}

// DiffSkipConfig holds the diff.skip policy: the destructive change kinds a
// project omits from generated migrations. Each field is a tri-state so an
// explicit false can override an inherited true.
type DiffSkipConfig struct {
	DropTable  ConfigBool
	DropColumn ConfigBool
	DropIndex  ConfigBool
	DropEnum   ConfigBool
	// DropSchema mirrors Atlas diff.skip.drop_schema: a plan keeps every
	// schema, and every MySQL or MariaDB database, it would drop, with
	// everything in it. Cleanup is unaffected: `schema clean` drops every
	// schema with the setting on, as the community binary does.
	DropSchema ConfigBool
	guarded    [len(atlasGuardedSkipAttributes)]ConfigBool
}

// GuardedSkips returns the explicitly set skip names whose matching changes
// require a refusal instead of an omission.
func (s DiffSkipConfig) GuardedSkips() map[string]ConfigBool {
	var values map[string]ConfigBool
	for i, value := range s.guarded {
		if !value.Set {
			continue
		}
		if values == nil {
			values = make(map[string]ConfigBool)
		}
		values[atlasGuardedSkipAttributes[i]] = value
	}
	return values
}

// SkipChangeKinds returns the change kinds this policy skips, in the canonical
// diffpolicy order. It is the bridge from the config IR to the planner/generator
// vocabulary.
func (c DiffConfig) SkipChangeKinds() []planext.ChangeKind {
	var kinds []planext.ChangeKind
	if c.Skip.DropTable.Value {
		kinds = append(kinds, planext.DropTable)
	}
	if c.Skip.DropColumn.Value {
		kinds = append(kinds, planext.DropColumn)
	}
	if c.Skip.DropIndex.Value {
		kinds = append(kinds, planext.DropIndex)
	}
	if c.Skip.DropEnum.Value {
		kinds = append(kinds, planext.DropEnum)
	}
	if c.Skip.DropSchema.Value {
		kinds = append(kinds, planext.DropSchema)
	}
	return kinds
}

// ConcurrentIndexCreate reports whether the policy requests
// CREATE INDEX CONCURRENTLY for newly added indexes.
func (c DiffConfig) ConcurrentIndexCreate() bool {
	return c.ConcurrentIndex.Create.Value
}

// ConcurrentIndexCreateDisabled reports the operator having turned concurrent
// index builds OFF, which is not the same as never having asked for them.
//
// The distinction exists because a desired description can ask for
// `CREATE INDEX CONCURRENTLY` on its own, and that request is honored by default
// (stokaro/ptah#2019). An absent `create` leaves the description in charge; an
// explicit `create = false` is an instruction that overrules it. Reading the
// value alone collapses the two and makes the setting unable to express "no".
func (c DiffConfig) ConcurrentIndexCreateDisabled() bool {
	return c.ConcurrentIndex.Create.Set && !c.ConcurrentIndex.Create.Value
}

// ConcurrentIndexDrop reports whether the policy requests
// DROP INDEX CONCURRENTLY for removed indexes.
func (c DiffConfig) ConcurrentIndexDrop() bool {
	return c.ConcurrentIndex.Drop.Value
}

// OnlineAlterRequested reports whether the policy asks the server to apply the plan
// without blocking the writes already running against its tables.
//
// A target without the grammar is planned as if this were off, so the setting
// is safe to leave on for a project whose environments are not all the same
// engine.
func (c DiffConfig) OnlineAlterRequested() bool {
	return c.OnlineAlter.Value
}

// TableRebuildAllowed reports whether the policy lets a plan for the dialect
// create a table again where the engine has no ALTER TABLE for the change. The
// name is the dialect's, as [ptah.run/core/platform.NormalizeDialect] spells it.
func (c DiffConfig) TableRebuildAllowed(dialect string) bool {
	return c.AllowRecreate[dialect].Value
}

// ForDialect returns the policy a plan for the dialect reads: the skip and
// concurrent_index values of the dialect's labeled diff blocks in place of the
// unlabeled block's, where a labeled block sets them, the env's over the top
// level's. The result holds no labeled block.
func (c DiffConfig) ForDialect(dialect string) DiffConfig {
	result := c
	result.Dialects = nil
	labeled, found := c.Dialects[dialect]
	if !found {
		return result
	}
	values := DialectDiffValues{Skip: c.Skip, ConcurrentIndex: c.ConcurrentIndex, Postgres: c.Postgres, Guards: c.Guards}.
		mergedWith(labeled.TopLevel).
		mergedWith(labeled.Env)
	result.Skip = values.Skip
	result.ConcurrentIndex = values.ConcurrentIndex
	result.Postgres = values.Postgres
	result.Guards = values.Guards
	return result
}

// PolicyDialects returns the dialects whose labeled diff block holds a skip or
// a concurrent_index block, in alphabetical order.
func (c DiffConfig) PolicyDialects() []string {
	var dialects []string
	for dialect, labeled := range c.Dialects {
		if len(labeled.Blocks) > 0 {
			dialects = append(dialects, dialect)
		}
	}
	slices.Sort(dialects)
	return dialects
}

// TableRebuildDialects returns the dialects the policy lets create a table
// again, in alphabetical order.
func (c DiffConfig) TableRebuildDialects() []string {
	var dialects []string
	for dialect, value := range c.AllowRecreate {
		if value.Value {
			dialects = append(dialects, dialect)
		}
	}
	slices.Sort(dialects)
	return dialects
}

// DiffConcurrentIndexConfig holds Atlas diff.concurrent_index policy.
type DiffConcurrentIndexConfig struct {
	Create ConfigBool
	Drop   ConfigBool
}

// ExcludePatterns returns Atlas-style exclude filters for explicitly disabled
// schema.mode resources, and none for a setting that is true or absent.
//
// Every kind a selector can name is under one setting, except the kinds that
// belong to a table and leave with it. A kind under no setting would be
// compared in an env that turned every setting off, and one the desired schema
// does not declare would be dropped.
func (m SchemaModeConfig) ExcludePatterns() []string {
	patterns := make([]string, 0, 9)
	for _, setting := range schemaModeSettings {
		patterns = appendDisabledMode(patterns, setting.value(m), "*[type="+strings.Join(setting.Types, "|")+"]")
	}
	for _, setting := range m.Engines {
		if exclude, found := engineModeExclusion(setting.Dialect, setting.Attribute); found {
			patterns = appendDisabledMode(patterns, setting.Value, exclude)
		}
	}
	return patterns
}

// SchemaModeSetting is one setting of the unlabeled schema.mode block and the
// selector types a false value leaves out.
type SchemaModeSetting struct {
	Name  string
	Types []string
}

// UndecidedSchemaObjects returns the settings for schemas and for what a
// schema holds that the block leaves absent although it reads as the block of
// an env that manages roles: `objects = false` beside `roles = true`. It
// returns none for any other block, and none where `schemas` is set, which
// decides about everything a schema holds.
//
// `objects = false` covers none of the kinds the result names, so such an env
// manages them. A command that plans changes asks here before it drops one the
// desired state does not declare.
func (m SchemaModeConfig) UndecidedSchemaObjects() []SchemaModeSetting {
	rolesAlone := m.Objects.Set && !m.Objects.Value && m.Roles.Set && m.Roles.Value
	if !rolesAlone || m.Schemas.Set {
		return nil
	}
	var undecided []SchemaModeSetting
	for _, setting := range schemaModeSettings {
		if (setting.holdsSchemas || setting.inSchema) && !setting.value(m).Set {
			undecided = append(undecided, SchemaModeSetting{Name: setting.Name, Types: slices.Clone(setting.Types)})
		}
	}
	return undecided
}

// SchemaObjectTypes returns the selector types of what a schema holds, as the
// schema.mode settings `tables`, `views`, `triggers`, `funcs` and `types` name
// them. The kinds of `objects` are not among them.
func SchemaObjectTypes() []string {
	return projectpolicy.SchemaObjectTypes()
}

// schemaModeSetting is a setting with the value a block gives it. holdsSchemas
// marks the setting for schemas, and inSchema a setting for objects that every
// engine's schemas hold.
type schemaModeSetting struct {
	SchemaModeSetting
	value                  func(SchemaModeConfig) ConfigBool
	holdsSchemas, inSchema bool
}

// schemaModeSettings are the settings of the unlabeled block, in the order
// [SchemaModeConfig.ExcludePatterns] lists what they leave out.
var schemaModeSettings = []schemaModeSetting{
	{
		SchemaModeSetting: SchemaModeSetting{Name: "schemas", Types: []string{"schema"}},
		value:             func(m SchemaModeConfig) ConfigBool { return m.Schemas },
		holdsSchemas:      true,
	},
	{
		SchemaModeSetting: SchemaModeSetting(projectpolicy.TablesSetting()),
		value:             func(m SchemaModeConfig) ConfigBool { return m.Tables },
		inSchema:          true,
	},
	{
		SchemaModeSetting: SchemaModeSetting(projectpolicy.ViewsSetting()),
		value:             func(m SchemaModeConfig) ConfigBool { return m.Views },
		inSchema:          true,
	},
	{
		SchemaModeSetting: SchemaModeSetting(projectpolicy.TriggersSetting()),
		value:             func(m SchemaModeConfig) ConfigBool { return m.Triggers },
		inSchema:          true,
	},
	{
		SchemaModeSetting: SchemaModeSetting(projectpolicy.FuncsSetting()),
		value:             func(m SchemaModeConfig) ConfigBool { return m.Funcs },
		inSchema:          true,
	},
	{
		SchemaModeSetting: SchemaModeSetting(projectpolicy.TypesSetting()),
		value:             func(m SchemaModeConfig) ConfigBool { return m.Types },
		inSchema:          true,
	},
	{
		SchemaModeSetting: SchemaModeSetting{Name: "roles", Types: []string{"role"}},
		value:             func(m SchemaModeConfig) ConfigBool { return m.Roles },
	},
	{
		SchemaModeSetting: SchemaModeSetting{Name: "permissions", Types: []string{"grant", "default_privilege"}},
		value:             func(m SchemaModeConfig) ConfigBool { return m.Permissions },
	},
	{
		SchemaModeSetting: SchemaModeSetting{Name: "objects", Types: modeObjectTypes},
		value:             func(m SchemaModeConfig) ConfigBool { return m.Objects },
	},
}

// modeObjectTypes are the selector types `objects = false` leaves out: the
// kinds that are not common to every engine and that no other setting names.
// This includes objects that appear only in cleanup plans.
var modeObjectTypes = []string{
	"extension", "sequence", "publication", "synonym", "extended_property",
	"filegroup", "partition_function", "partition_scheme", "workload_entity", "settings_profile", "named_collection",
	"collation", "dictionary", "event", "operator", "operator_class", "operator_family",
	"cast", "conversion", "text_search_configuration", "text_search_dictionary", "text_search_parser", "text_search_template",
	"database_object",
}

// engineModeExclusion returns the exclude selector a false attribute of a
// `mode "<engine>"` block stands for, as the engine's descriptor states it,
// and false for an attribute the descriptor does not list.
func engineModeExclusion(dialect, attribute string) (string, bool) {
	described, found := platform.Lookup(dialect)
	if !found {
		return "", false
	}
	for _, exclusion := range described.Atlas.ModeExclusions {
		if exclusion.Attribute == attribute {
			return exclusion.Exclude, true
		}
	}
	return "", false
}

func appendDisabledMode(patterns []string, option ConfigBool, pattern string) []string {
	if option.Set && !option.Value {
		return append(patterns, pattern)
	}
	return patterns
}

// Merge returns base overridden by explicitly present loader values and
// non-zero programmatic values from override. A value the override's loader
// marked present wins even when it is empty; a programmatic value with no
// loader metadata wins only when it is non-zero. The migration format and
// revision format an atlas.hcl migration block implies are neither: a value
// base names replaces them.
//
// Diagnostic metadata survives the merge: the result's IgnoredConstructs and
// DeclaredEnvs keep the entries of both inputs rather than letting the
// override's list replace the base's. The exporter and migration-directory
// maps are copied into fresh maps rather than shared, so one merged env
// instance cannot write into a map the base and its sibling instances read
// (stokaro/ptah#1620).
func Merge(base, override Config) Config {
	result := base
	result.mergeTests(base, override)
	if override.dataPolicy.Mode != "" {
		result.dataPolicy = override.dataPolicy
	}
	result.dataPolicy.Include = slices.Clone(result.dataPolicy.Include)
	result.applyRules = slices.Concat(base.applyRules, override.applyRules)
	if override.Transaction != nil {
		result.Transaction = override.Transaction
	}
	if result.Transaction != nil {
		result.Transaction = &TransactionSQL{AfterBegin: slices.Clone(result.Transaction.AfterBegin), BeforeCommit: slices.Clone(result.Transaction.BeforeCommit)}
	}
	result.schemaVariables = maps.Clone(base.schemaVariables)
	if len(override.schemaVariables) > 0 {
		if result.schemaVariables == nil {
			result.schemaVariables = make(map[string]cty.Value)
		}
		maps.Copy(result.schemaVariables, override.schemaVariables)
	}
	// Exporters are copied rather than shared, so an env instance cannot write
	// into the map the base and its siblings are reading (stokaro/ptah#1620).
	result.exporters = mergeExporters(base.exporters, override.exporters)
	if override.ExporterName != "" {
		result.ExporterName = override.ExporterName
	}
	if override.EnvInstance != 0 {
		result.EnvInstance = override.EnvInstance
	}
	result.migrationDirectories = cloneMigrationDirectories(base.migrationDirectories)
	if len(override.migrationDirectories) > 0 {
		if result.migrationDirectories == nil {
			result.migrationDirectories = make(map[string]MigrationDirectorySource)
		}
		maps.Copy(result.migrationDirectories, override.migrationDirectories)
	}
	result.compositeSchemas = mergeCompositeSchemas(base.compositeSchemas, override.compositeSchemas)
	result.IgnoredConstructs = slices.Concat(base.IgnoredConstructs, override.IgnoredConstructs)
	result.DeclaredEnvs = slices.Concat(base.DeclaredEnvs, override.DeclaredEnvs)
	result.presence = base.presence.clone()
	result.EnvName = mergeStringValue(
		base.EnvName,
		override.EnvName,
		fieldEnvName,
		override.presence,
		&result.presence,
	)
	result.DatabaseURL = mergeStringValue(
		base.DatabaseURL,
		override.DatabaseURL,
		fieldDatabaseURL,
		override.presence,
		&result.presence,
	)
	result.DevURL = mergeStringValue(
		base.DevURL,
		override.DevURL,
		fieldDevURL,
		override.presence,
		&result.presence,
	)
	result.SchemaSources = mergeStringSliceValue(
		base.SchemaSources,
		override.SchemaSources,
		fieldSchemaSources,
		override.presence,
		&result.presence,
	)
	// The scope map travels with the list it describes. Keeping the base map
	// after the override replaced the list would attach one file's variables to
	// a source the surviving list never names.
	result.schemaSourceVars = base.schemaSourceVars
	if override.presence.has(fieldSchemaSources) || len(override.SchemaSources) > 0 {
		result.schemaSourceVars = override.schemaSourceVars
	}
	result.Schemas = mergeStringSliceValue(
		base.Schemas,
		override.Schemas,
		fieldSchemas,
		override.presence,
		&result.presence,
	)
	result.IgnoredExtensions = mergeStringSliceValue(
		base.IgnoredExtensions,
		override.IgnoredExtensions,
		fieldIgnoredExtensions,
		override.presence,
		&result.presence,
	)
	result.Exclude = mergeStringSliceValue(
		base.Exclude,
		override.Exclude,
		fieldExclude,
		override.presence,
		&result.presence,
	)
	// The origin follows the list, so a diagnostic names the file whose list
	// the run applies.
	if override.presence.has(fieldExclude) || len(override.Exclude) > 0 {
		result.ExcludeOrigin = override.ExcludeOrigin
	}
	result.MigrationExclude = mergeStringSliceValue(
		base.MigrationExclude,
		override.MigrationExclude,
		fieldMigrationExclude,
		override.presence,
		&result.presence,
	)
	result.Include = mergeStringSliceValue(
		base.Include,
		override.Include,
		fieldInclude,
		override.presence,
		&result.presence,
	)
	if override.presence.has(fieldInclude) || len(override.Include) > 0 {
		result.IncludeOrigin = override.IncludeOrigin
	}
	if override.PreApplyDrift != nil {
		drift := *override.PreApplyDrift
		drift.Exclude = slices.Clone(drift.Exclude)
		result.PreApplyDrift = &drift
	}
	result.SecurityScan = mergeSecurityScan(base.SecurityScan, override.SecurityScan)
	result.Schema = mergeSchema(result.Schema, override.Schema, override.presence, &result.presence)
	result.Migration = mergeMigration(
		result.Migration,
		override.Migration,
		override.presence,
		&result.presence,
	)
	result.SchemaApply.Log = mergeBool(result.SchemaApply.Log, override.SchemaApply.Log)
	result.OnlineDDL = mergeOnlineDDL(
		result.OnlineDDL,
		override.OnlineDDL,
		override.presence,
		&result.presence,
	)
	result.Lint = mergeLint(
		result.Lint,
		override.Lint,
		override.presence,
		&result.presence,
	)
	result.Format = mergeFormat(
		result.Format,
		override.Format,
		override.presence,
		&result.presence,
	)
	result.Diff = mergeDiff(result.Diff, override.Diff, override.presence)
	result.ExternalSchema = mergeExternalSchema(
		result.ExternalSchema,
		override.ExternalSchema,
		override.presence,
		&result.presence,
	)
	return result
}

func mergeStringValue(
	base,
	override string,
	field configField,
	overridePresence configPresence,
	resultPresence *configPresence,
) string {
	if !overridePresence.has(field) && override == "" {
		return base
	}
	resultPresence.mark(field)
	return override
}

// mergeDefaultedStringValue merges a value a project file may fill in without
// writing it, which defaulted records. A written override replaces the base, as
// [mergeStringValue] does; a default one stands in only where the base names no
// value of its own. An empty value names none, so the default replaces it.
func mergeDefaultedStringValue(
	base,
	override string,
	field,
	defaulted configField,
	overridePresence configPresence,
	resultPresence *configPresence,
) string {
	if overridePresence.has(defaulted) {
		if base != "" && !resultPresence.has(defaulted) {
			return base
		}
		resultPresence.unmark(field)
		resultPresence.mark(defaulted)
		return override
	}
	if overridePresence.has(field) || override != "" {
		resultPresence.unmark(defaulted)
	}
	return mergeStringValue(base, override, field, overridePresence, resultPresence)
}

func mergeStringSliceValue(
	base,
	override []string,
	field configField,
	overridePresence configPresence,
	resultPresence *configPresence,
) []string {
	if !overridePresence.has(field) && len(override) == 0 {
		return slices.Clone(base)
	}
	resultPresence.mark(field)
	return slices.Clone(override)
}

func mergeInt64Value(
	base,
	override int64,
	field configField,
	overridePresence configPresence,
	resultPresence *configPresence,
) int64 {
	if !overridePresence.has(field) && override == 0 {
		return base
	}
	resultPresence.mark(field)
	return override
}

func mergeOnlineDDL(
	base,
	override OnlineDDLConfig,
	overridePresence configPresence,
	resultPresence *configPresence,
) OnlineDDLConfig {
	result := base
	result.Args = slices.Clone(base.Args)
	toolSet := overridePresence.has(fieldOnlineDDLTool) || override.Tool != ""
	thresholdSet := overridePresence.has(fieldOnlineDDLThresholdRows) || override.ThresholdRows != 0
	if toolSet {
		result.Tool = override.Tool
		resultPresence.mark(fieldOnlineDDLTool)
		if override.Tool == "" && !thresholdSet {
			result.ThresholdRows = 0
			resultPresence.mark(fieldOnlineDDLThresholdRows)
		}
	}
	if thresholdSet {
		result.ThresholdRows = mergeInt64Value(
			result.ThresholdRows,
			override.ThresholdRows,
			fieldOnlineDDLThresholdRows,
			overridePresence,
			resultPresence,
		)
	}
	result.Args = mergeStringSliceValue(
		result.Args,
		override.Args,
		fieldOnlineDDLArgs,
		overridePresence,
		resultPresence,
	)
	result.Fallback = mergeStringValue(
		result.Fallback,
		override.Fallback,
		fieldOnlineDDLFallback,
		overridePresence,
		resultPresence,
	)
	return result
}

func mergeExternalSchema(
	base,
	override ExternalSchemaConfig,
	overridePresence configPresence,
	resultPresence *configPresence,
) ExternalSchemaConfig {
	result := base
	result.Program = mergeStringSliceValue(
		base.Program,
		override.Program,
		fieldExternalSchemaProgram,
		overridePresence,
		resultPresence,
	)
	// Origin follows Program: whichever source supplied the program names the
	// file the safety gate should point at.
	if overridePresence.has(fieldExternalSchemaProgram) || len(override.Program) > 0 {
		result.Origin = override.Origin
		result.Secrets = override.Secrets
	}
	result.Format = mergeStringValue(
		base.Format,
		override.Format,
		fieldExternalSchemaFormat,
		overridePresence,
		resultPresence,
	)
	if overridePresence.has(fieldExternalSchemaTimeout) || override.Timeout != 0 {
		result.Timeout = override.Timeout
		resultPresence.mark(fieldExternalSchemaTimeout)
	}
	result.WorkingDir = mergeStringValue(
		base.WorkingDir,
		override.WorkingDir,
		fieldExternalSchemaWorkingDir,
		overridePresence,
		resultPresence,
	)
	result.Env = mergeStringSliceValue(
		base.Env,
		override.Env,
		fieldExternalSchemaEnv,
		overridePresence,
		resultPresence,
	)
	return result
}

func mergeSchema(
	base, override SchemaConfig,
	overridePresence configPresence,
	resultPresence *configPresence,
) SchemaConfig {
	result := base
	result.Repo.Name = mergeStringValue(
		base.Repo.Name,
		override.Repo.Name,
		fieldSchemaRepoName,
		overridePresence,
		resultPresence,
	)
	if override.Repo.Storage != nil {
		result.Repo.Storage = override.Repo.Storage
	}
	result.Mode.Funcs = mergeBool(result.Mode.Funcs, override.Mode.Funcs)
	result.Mode.Objects = mergeBool(result.Mode.Objects, override.Mode.Objects)
	result.Mode.Permissions = mergeBool(result.Mode.Permissions, override.Mode.Permissions)
	result.Mode.Roles = mergeBool(result.Mode.Roles, override.Mode.Roles)
	result.Mode.Schemas = mergeBool(result.Mode.Schemas, override.Mode.Schemas)
	result.Mode.Tables = mergeBool(result.Mode.Tables, override.Mode.Tables)
	result.Mode.Triggers = mergeBool(result.Mode.Triggers, override.Mode.Triggers)
	result.Mode.Types = mergeBool(result.Mode.Types, override.Mode.Types)
	result.Mode.Views = mergeBool(result.Mode.Views, override.Mode.Views)
	result.Mode.Engines = mergeEngineModes(base.Mode.Engines, override.Mode.Engines)
	return result
}

// mergeEngineModes returns base's engine mode settings with each one override
// sets in its place, followed by the ones override adds, in a fresh slice.
func mergeEngineModes(base, override []EngineModeSetting) []EngineModeSetting {
	if len(base) == 0 && len(override) == 0 {
		return nil
	}
	merged := slices.Clone(base)
	for _, setting := range override {
		at := slices.IndexFunc(merged, func(existing EngineModeSetting) bool {
			return existing.Dialect == setting.Dialect && existing.Attribute == setting.Attribute
		})
		switch {
		case at < 0:
			merged = append(merged, setting)
		case setting.Value.Set:
			merged[at] = setting
		}
	}
	return merged
}

func mergeMigration(
	base,
	override MigrationConfig,
	overridePresence configPresence,
	resultPresence *configPresence,
) MigrationConfig {
	result := base
	result.Log = mergeBool(result.Log, override.Log)
	result.SkipLock = mergeBool(result.SkipLock, override.SkipLock)
	if override.AtlasLockName.Present {
		result.AtlasLockName = override.AtlasLockName
	}
	if override.Repo != nil {
		result.Repo = override.Repo
	}
	if override.Dir != "" || overridePresence.has(fieldMigrationDir) {
		result.DirReference = override.DirReference
	}
	result.Dir = mergeStringValue(base.Dir, override.Dir, fieldMigrationDir, overridePresence, resultPresence)
	result.Format = mergeDefaultedStringValue(
		base.Format,
		override.Format,
		fieldMigrationFormat,
		fieldDefaultMigrationFormat,
		overridePresence,
		resultPresence,
	)
	result.RevisionsSchema = mergeStringValue(
		base.RevisionsSchema,
		override.RevisionsSchema,
		fieldMigrationRevisionsSchema,
		overridePresence,
		resultPresence,
	)
	result.RevisionsTable = mergeStringValue(
		base.RevisionsTable,
		override.RevisionsTable,
		fieldMigrationRevisionsTable,
		overridePresence,
		resultPresence,
	)
	result.Baseline = mergeStringValue(
		base.Baseline,
		override.Baseline,
		fieldMigrationBaseline,
		overridePresence,
		resultPresence,
	)
	result.ToVersion = mergeStringValue(
		base.ToVersion,
		override.ToVersion,
		fieldMigrationToVersion,
		overridePresence,
		resultPresence,
	)
	result.Runner = mergeStringValue(
		base.Runner,
		override.Runner,
		fieldMigrationRunner,
		overridePresence,
		resultPresence,
	)
	result.RevisionFormat = mergeDefaultedStringValue(
		base.RevisionFormat,
		override.RevisionFormat,
		fieldMigrationRevisionFormat,
		fieldDefaultMigrationRevisionFormat,
		overridePresence,
		resultPresence,
	)
	result.LockTimeout = mergeStringValue(
		base.LockTimeout,
		override.LockTimeout,
		fieldMigrationLockTimeout,
		overridePresence,
		resultPresence,
	)
	result.StatementTimeout = mergeStringValue(
		base.StatementTimeout,
		override.StatementTimeout,
		fieldMigrationStatementTimeout,
		overridePresence,
		resultPresence,
	)
	result.ConnectTimeout = mergeStringValue(
		base.ConnectTimeout,
		override.ConnectTimeout,
		fieldMigrationConnectTimeout,
		overridePresence,
		resultPresence,
	)
	result.MigrationLockTimeout = mergeStringValue(
		base.MigrationLockTimeout,
		override.MigrationLockTimeout,
		fieldMigrationMigrationLock,
		overridePresence,
		resultPresence,
	)
	result.MigrationLockName = mergeStringValue(
		base.MigrationLockName,
		override.MigrationLockName,
		fieldMigrationLockName,
		overridePresence,
		resultPresence,
	)
	result.ExecOrder = mergeStringValue(
		base.ExecOrder,
		override.ExecOrder,
		fieldMigrationExecOrder,
		overridePresence,
		resultPresence,
	)
	result.TxMode = mergeStringValue(
		base.TxMode,
		override.TxMode,
		fieldMigrationTxMode,
		overridePresence,
		resultPresence,
	)
	result.PreUpHook = mergeStringValue(
		base.PreUpHook,
		override.PreUpHook,
		fieldMigrationPreUpHook,
		overridePresence,
		resultPresence,
	)
	result.PreDownHook = mergeStringValue(
		base.PreDownHook,
		override.PreDownHook,
		fieldMigrationPreDownHook,
		overridePresence,
		resultPresence,
	)
	result.PostgresDumpTo = mergeStringValue(
		base.PostgresDumpTo,
		override.PostgresDumpTo,
		fieldMigrationPostgresDumpTo,
		overridePresence,
		resultPresence,
	)
	result.MySQLDumpTo = mergeStringValue(
		base.MySQLDumpTo,
		override.MySQLDumpTo,
		fieldMigrationMySQLDumpTo,
		overridePresence,
		resultPresence,
	)
	result.Webhook = mergeStringValue(
		base.Webhook,
		override.Webhook,
		fieldMigrationWebhook,
		overridePresence,
		resultPresence,
	)
	return result
}

// cloneLintNaming copies a naming block so a merged config shares nothing
// with its inputs.
func cloneLintNaming(naming *LintNamingConfig) *LintNamingConfig {
	if naming == nil {
		return nil
	}
	cloned := *naming
	cloned.Schema = clonePointer(naming.Schema)
	cloned.Table = clonePointer(naming.Table)
	cloned.Column = clonePointer(naming.Column)
	cloned.Index = clonePointer(naming.Index)
	cloned.ForeignKey = clonePointer(naming.ForeignKey)
	cloned.Check = clonePointer(naming.Check)
	return &cloned
}

func mergeLint(
	base,
	override LintConfig,
	overridePresence configPresence,
	resultPresence *configPresence,
) LintConfig {
	result := base
	result.Latest = clonePointer(base.Latest)
	if override.UnsupportedAnalyzerOption != "" {
		result.UnsupportedAnalyzerOption = override.UnsupportedAnalyzerOption
	}
	result.Dialect = mergeStringValue(
		base.Dialect,
		override.Dialect,
		fieldLintDialect,
		overridePresence,
		resultPresence,
	)
	result.Review = mergeStringValue(
		base.Review,
		override.Review,
		fieldLintReview,
		overridePresence,
		resultPresence,
	)
	result.DisabledRules = mergeStringSliceValue(
		base.DisabledRules,
		override.DisabledRules,
		fieldLintDisabledRules,
		overridePresence,
		resultPresence,
	)
	result.RuleConfigs = mergeLintRuleConfigs(
		base.RuleConfigs,
		override.RuleConfigs,
		overridePresence,
		resultPresence,
	)
	if overridePresence.has(fieldLintNaming) || override.Naming != nil {
		result.Naming = cloneLintNaming(override.Naming)
		resultPresence.mark(fieldLintNaming)
	} else {
		result.Naming = cloneLintNaming(base.Naming)
	}
	if overridePresence.has(fieldLintLatest) || override.Latest != nil {
		result.Latest = clonePointer(override.Latest)
		result.GitBase = ""
		result.GitDir = ""
		resultPresence.mark(fieldLintLatest)
		resultPresence.unmark(fieldLintGitBase)
		resultPresence.unmark(fieldLintGitDir)
	}
	if overridePresence.has(fieldLintGitBase) || override.GitBase != "" {
		result.GitBase = override.GitBase
		resultPresence.mark(fieldLintGitBase)
		if override.GitBase != "" {
			result.Latest = nil
			resultPresence.unmark(fieldLintLatest)
		}
	}
	result.GitDir = mergeStringValue(
		result.GitDir,
		override.GitDir,
		fieldLintGitDir,
		overridePresence,
		resultPresence,
	)
	return result
}

func mergeLintRuleConfigs(
	base,
	override map[string]LintRuleConfig,
	overridePresence configPresence,
	resultPresence *configPresence,
) map[string]LintRuleConfig {
	result := cloneLintRuleConfigs(base)
	if !overridePresence.has(fieldLintRuleConfigs) && len(override) == 0 {
		return result
	}
	resultPresence.mark(fieldLintRuleConfigs)
	if len(override) == 0 {
		resultPresence.removePrefix(lintRuleConfigFieldPrefix)
		return make(map[string]LintRuleConfig)
	}
	if result == nil {
		result = make(map[string]LintRuleConfig, len(override))
	}
	for code, config := range override {
		baseConfig := result[code]
		baseConfig.Severity = mergeStringValue(
			baseConfig.Severity,
			config.Severity,
			lintRuleSeverityField(code),
			overridePresence,
			resultPresence,
		)
		baseConfig.Exclude = mergeStringSliceValue(
			baseConfig.Exclude,
			config.Exclude,
			lintRuleExcludeField(code),
			overridePresence,
			resultPresence,
		)
		// The DECLARATION travels whole rather than field by field. Severity
		// and Exclude are overrides -- a value from the more specific scope
		// replaces a value from the broader one -- but `match`, `message` and
		// the rest are one indivisible definition, and merging them
		// independently would let an env supply a new expression that keeps the
		// global message, describing a rule nobody wrote.
		//
		// This is also the arm that made a declared rule parse and then vanish:
		// rebuilding the entry from Severity and Exclude alone dropped `match`,
		// so `rulesForOptions` saw an entry that configured a rule which was
		// never defined (stokaro/ptah#1706).
		if strings.TrimSpace(config.Match) != "" {
			baseConfig.Match = config.Match
			baseConfig.Message = config.Message
			baseConfig.Title = config.Title
			baseConfig.Dialects = slices.Clone(config.Dialects)
			baseConfig.AppliesToDown = config.AppliesToDown
		}
		result[code] = baseConfig
	}
	return result
}

func cloneLintRuleConfigs(values map[string]LintRuleConfig) map[string]LintRuleConfig {
	if len(values) == 0 {
		return nil
	}
	cloned := make(map[string]LintRuleConfig, len(values))
	for code, config := range values {
		config.Exclude = slices.Clone(config.Exclude)
		config.Dialects = slices.Clone(config.Dialects)
		cloned[code] = config
	}
	return cloned
}

func mergeFormat(
	base,
	override FormatConfig,
	overridePresence configPresence,
	resultPresence *configPresence,
) FormatConfig {
	result := base
	result.Migrate.Apply = mergeStringValue(
		base.Migrate.Apply,
		override.Migrate.Apply,
		fieldFormatMigrateApply,
		overridePresence,
		resultPresence,
	)
	result.Migrate.Diff = mergeStringValue(
		base.Migrate.Diff,
		override.Migrate.Diff,
		fieldFormatMigrateDiff,
		overridePresence,
		resultPresence,
	)
	result.Migrate.Lint = mergeStringValue(
		base.Migrate.Lint,
		override.Migrate.Lint,
		fieldFormatMigrateLint,
		overridePresence,
		resultPresence,
	)
	result.Migrate.Status = mergeStringValue(
		base.Migrate.Status,
		override.Migrate.Status,
		fieldFormatMigrateStatus,
		overridePresence,
		resultPresence,
	)
	result.Migrate.Down = mergeStringValue(
		base.Migrate.Down,
		override.Migrate.Down,
		fieldFormatMigrateDown,
		overridePresence,
		resultPresence,
	)
	result.Migrate.Drift = mergeStringValue(
		base.Migrate.Drift,
		override.Migrate.Drift,
		fieldFormatMigrateDrift,
		overridePresence,
		resultPresence,
	)
	result.Schema.Apply = mergeStringValue(
		base.Schema.Apply,
		override.Schema.Apply,
		fieldFormatSchemaApply,
		overridePresence,
		resultPresence,
	)
	result.Schema.Clean = mergeStringValue(
		base.Schema.Clean,
		override.Schema.Clean,
		fieldFormatSchemaClean,
		overridePresence,
		resultPresence,
	)
	result.Schema.Diff = mergeStringValue(
		base.Schema.Diff,
		override.Schema.Diff,
		fieldFormatSchemaDiff,
		overridePresence,
		resultPresence,
	)
	result.Schema.Inspect = mergeStringValue(
		base.Schema.Inspect,
		override.Schema.Inspect,
		fieldFormatSchemaInspect,
		overridePresence,
		resultPresence,
	)
	return result
}

func clonePointer[T any](value *T) *T {
	if value == nil {
		return nil
	}
	return new(*value)
}

// mergeDiff merges override over base, after removing from base the blocks
// override writes in place of base's, as written records them.
func mergeDiff(base, override DiffConfig, written configPresence) DiffConfig {
	base = base.replacedBy(written)
	result := base
	result.Skip = mergeSkip(base.Skip, override.Skip)
	result.ConcurrentIndex = mergeConcurrentIndex(base.ConcurrentIndex, override.ConcurrentIndex)
	result.Postgres = base.Postgres.mergedWith(override.Postgres)
	result.Guards = base.Guards.mergedWith(override.Guards)
	result.OnlineAlter = mergeBool(result.OnlineAlter, override.OnlineAlter)
	result.Dialects = mergeDialectDiffs(base.Dialects, override)
	result.MergeTree.MaterializeIndex = mergeBool(base.MergeTree.MaterializeIndex, override.MergeTree.MaterializeIndex)
	if override.MergeTree.Cluster != "" {
		result.MergeTree.Cluster = override.MergeTree.Cluster
	}
	if len(override.AllowRecreate) > 0 {
		result.AllowRecreate = maps.Clone(base.AllowRecreate)
		if result.AllowRecreate == nil {
			result.AllowRecreate = make(map[string]ConfigBool, len(override.AllowRecreate))
		}
		for dialect, value := range override.AllowRecreate {
			result.AllowRecreate[dialect] = mergeBool(result.AllowRecreate[dialect], value)
		}
	}
	return result
}

func mergeSkip(base, override DiffSkipConfig) DiffSkipConfig {
	var guarded [len(atlasGuardedSkipAttributes)]ConfigBool
	for i, value := range base.guarded {
		guarded[i] = mergeBool(value, override.guarded[i])
	}
	return DiffSkipConfig{
		DropTable:  mergeBool(base.DropTable, override.DropTable),
		DropColumn: mergeBool(base.DropColumn, override.DropColumn),
		DropIndex:  mergeBool(base.DropIndex, override.DropIndex),
		DropEnum:   mergeBool(base.DropEnum, override.DropEnum),
		DropSchema: mergeBool(base.DropSchema, override.DropSchema),
		guarded:    guarded,
	}
}

func mergeConcurrentIndex(base, override DiffConcurrentIndexConfig) DiffConcurrentIndexConfig {
	return DiffConcurrentIndexConfig{
		Create: mergeBool(base.Create, override.Create),
		Drop:   mergeBool(base.Drop, override.Drop),
	}
}

// mergeDialectDiffs merges an env's diff blocks over the top-level labeled
// ones. The env is nearer the run than the top level, so a value the env's
// unlabeled block sets replaces a top-level labeled block's value too, and a
// value the env's labeled block sets replaces both. For each value the order
// is: the env's labeled block, the env's unlabeled block, the top-level
// labeled block, the top-level unlabeled block. Each level is kept apart; see
// [DialectDiffConfig].
func mergeDialectDiffs(base map[string]DialectDiffConfig, override DiffConfig) map[string]DialectDiffConfig {
	if len(base) == 0 && len(override.Dialects) == 0 {
		return nil
	}
	result := make(map[string]DialectDiffConfig, len(base)+len(override.Dialects))
	for dialect, labeled := range base {
		result[dialect] = DialectDiffConfig{
			TopLevel: labeled.TopLevel.withoutEnvStatements(override),
			Env:      labeled.Env,
			Blocks:   slices.Clone(labeled.Blocks),
		}
	}
	for dialect, labeled := range override.Dialects {
		merged := result[dialect]
		merged.TopLevel = merged.TopLevel.mergedWith(labeled.TopLevel)
		merged.Env = merged.Env.mergedWith(labeled.Env)
		merged.Blocks = slices.Compact(slices.Sorted(slices.Values(slices.Concat(merged.Blocks, labeled.Blocks))))
		result[dialect] = merged
	}
	return result
}

// mergedWith returns v with each value override sets in place of v's.
func (v DialectDiffValues) mergedWith(override DialectDiffValues) DialectDiffValues {
	return DialectDiffValues{
		Skip:            mergeSkip(v.Skip, override.Skip),
		ConcurrentIndex: mergeConcurrentIndex(v.ConcurrentIndex, override.ConcurrentIndex),
		Postgres:        v.Postgres.mergedWith(override.Postgres),
		Guards:          v.Guards.mergedWith(override.Guards),
	}
}

// replacedBy returns the policy c, the top level's, keeps under an env that
// writes the blocks written records, labels ignored on both sides. The
// community binary v1.4.0 reads an env's diff block in place of the top-level
// one: an env skip block, empty or not, replaces every top-level skip block,
// and any env diff block replaces every top-level concurrent_index block. A
// top-level skip block stays in force under an env diff block that writes no
// skip block. Measured with `schema apply --dry-run` on SQLite and
// PostgreSQL; a per-key merge keeps a top-level drop_table = true under an env
// that writes `skip { drop_column = true }`, and leaves out a DROP TABLE the
// community binary plans.
func (c DiffConfig) replacedBy(written configPresence) DiffConfig {
	if !written.has(fieldDiffBlock) {
		return c
	}
	result := c
	unlabeled := DialectDiffValues{Skip: c.Skip, ConcurrentIndex: c.ConcurrentIndex, Postgres: c.Postgres, Guards: c.Guards}.replacedBy(written)
	result.Skip, result.ConcurrentIndex = unlabeled.Skip, unlabeled.ConcurrentIndex
	result.Postgres = unlabeled.Postgres
	result.Guards = unlabeled.Guards
	if len(c.Dialects) > 0 {
		result.Dialects = make(map[string]DialectDiffConfig, len(c.Dialects))
		for dialect, labeled := range c.Dialects {
			labeled.TopLevel = labeled.TopLevel.replacedBy(written)
			labeled.Env = labeled.Env.replacedBy(written)
			result.Dialects[dialect] = labeled
		}
	}
	return result
}

// replacedBy returns v without the blocks an env replaces; see
// [DiffConfig.replacedBy].
func (v DialectDiffValues) replacedBy(written configPresence) DialectDiffValues {
	if written.has(fieldDiffSkip) {
		v.Skip = DiffSkipConfig{}
	}
	if written.has(fieldDiffBlock) {
		v.ConcurrentIndex = DiffConcurrentIndexConfig{}
	}
	return v
}

func mergeBool(base, override ConfigBool) ConfigBool {
	if override.Set {
		return override
	}
	return base
}

// mergeExporters copies both sides into a fresh map, with the override winning
// a shared name.
func mergeExporters(base, override map[string]string) map[string]string {
	if len(base) == 0 && len(override) == 0 {
		return nil
	}
	merged := make(map[string]string, len(base)+len(override))
	maps.Copy(merged, base)
	maps.Copy(merged, override)
	return merged
}
