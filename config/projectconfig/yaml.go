package projectconfig

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"

	"ptah.run/core/planext"
	"ptah.run/internal/configpath"
	"ptah.run/internal/loaderlimit"
	"ptah.run/migration/diffpolicy"
)

type yamlDocument struct {
	yamlSettings `yaml:",inline"`
	Env          map[string]yamlSettings `yaml:"env"`
}

type yamlSettings struct {
	URL     *string   `yaml:"url"`
	Dev     *string   `yaml:"dev"`
	Schemas *[]string `yaml:"schemas"`
	Exclude *[]string `yaml:"exclude"`
	// IgnoreExtensions names database extensions the comparison must leave
	// alone. It is a pointer so an explicit empty list is distinguishable from
	// an unset value.
	IgnoreExtensions *[]string          `yaml:"ignore_extensions"`
	Migration        yamlMigration      `yaml:"migration"`
	SchemaApply      yamlSchemaApply    `yaml:"schema_apply"`
	Lint             yamlLint           `yaml:"lint"`
	Migrate          yamlMigrateConfig  `yaml:"migrate"`
	OnlineDDL        yamlOnlineDDL      `yaml:"online_ddl"`
	Diff             yamlDiff           `yaml:"diff"`
	ExternalSchema   yamlExternalSchema `yaml:"external_schema"`
}

// yamlExternalSchema is the ptah.yaml external_schema block: program is an
// explicit argv list (first element is the executable, run without a shell),
// format is the stdout format (default sql), working_dir is the program's
// working directory, and env holds extra "KEY=VALUE" entries. program and env
// are pointers so an explicit empty list is distinguishable from an unset value.
type yamlExternalSchema struct {
	Timeout    *string   `yaml:"timeout"`
	Program    *[]string `yaml:"program"`
	Format     *string   `yaml:"format"`
	WorkingDir *string   `yaml:"working_dir"`
	Env        *[]string `yaml:"env"`
}

// yamlDiff is the ptah.yaml diff policy block. skip lists destructive change
// kinds to omit from generated migrations; concurrent_index requests
// CREATE INDEX CONCURRENTLY for newly added indexes and
// concurrent_index_drop requests DROP INDEX CONCURRENTLY for standalone index
// removals; online_alter asks the server to apply the plan without blocking
// writes. Each is a pointer so an explicit false is distinguishable from an
// unset value.
type yamlDiff struct {
	AddTable             yamlAddGuard     `yaml:"add_table"`
	AddColumn            yamlAddGuard     `yaml:"add_column"`
	AddIndex             yamlAddGuard     `yaml:"add_index"`
	DropTable            yamlDropGuard    `yaml:"drop_table"`
	Materialized         yamlMaterialized `yaml:"materialized"`
	MaterializedLockSafe *bool            `yaml:"materialized_lock_safe"`
	Skip                 *[]string        `yaml:"skip"`
	ConcurrentIndex      *bool            `yaml:"concurrent_index"`
	ConcurrentIndexDrop  *bool            `yaml:"concurrent_index_drop"`
	OnlineAlter          *bool            `yaml:"online_alter"`
}

type yamlMigration struct {
	Dir                  *string         `yaml:"dir"`
	Format               *string         `yaml:"format"`
	RevisionsSchema      *string         `yaml:"revisions_schema"`
	RevisionsTable       *string         `yaml:"revisions_table"`
	RevisionFormat       *string         `yaml:"revision_format"`
	LockTimeout          *string         `yaml:"lock_timeout"`
	StatementTimeout     *string         `yaml:"statement_timeout"`
	ConnectTimeout       *string         `yaml:"connect_timeout"`
	MigrationLockTimeout *string         `yaml:"migration_lock_timeout"`
	MigrationLockName    *string         `yaml:"migration_lock_name"`
	ExecOrder            *string         `yaml:"exec_order"`
	TxMode               *string         `yaml:"tx_mode"`
	Runner               *string         `yaml:"runner"`
	Transaction          *TransactionSQL `yaml:"transaction"`
	PreUpHook            *string         `yaml:"pre_up_hook"`
	PreDownHook          *string         `yaml:"pre_down_hook"`
	PostgresDumpTo       *string         `yaml:"pg_dump_to"`
	MySQLDumpTo          *string         `yaml:"mysqldump_to"`
	Webhook              *string         `yaml:"webhook"`
	// Log turns the append-only record of migration operations off. It is on
	// by default: a database that cannot say what happened to it is the gap
	// the log exists to close, and one nobody turned on closes nothing.
	Log *bool `yaml:"log"`
}

// yamlSchemaApply is the ptah.yaml schema_apply block. Log turns off the
// record `ptah schema apply` keeps in the target of the plans it applied, on
// by default for the reason migration.log is.
type yamlSchemaApply struct {
	Log *bool `yaml:"log"`
}

type yamlLint struct {
	Dialect       *string   `yaml:"dialect"`
	DisabledRules *[]string `yaml:"disabled-rules"`
	Latest        *int      `yaml:"latest"`
}

type yamlOnlineDDL struct {
	Tool          *string   `yaml:"tool"`
	ThresholdRows *int64    `yaml:"threshold_rows"`
	Args          *[]string `yaml:"args"`
	Fallback      *string   `yaml:"fallback"`
}

type yamlMigrateConfig struct {
	Generate yamlMigrateGenerateConfig `yaml:"generate"`
}

type yamlMigrateGenerateConfig struct {
	ShadowDatabaseURL *string `yaml:"shadow_db"`
}

// LoadPtahFile loads Ptah's project config file and the env envName names; an
// empty envName selects none. A missing file returns an empty config, and so
// does a file that sets nothing; see [ParsePtah].
func LoadPtahFile(path, envName string) (Config, error) {
	return loadPtahFile(path, envName, discoveredPtahConfig, requireMatchingPtahEnv)
}

// LoadPtahForAtlas loads the optional YAML settings to merge under an Atlas
// project. The named environment may come from either file.
func LoadPtahForAtlas(path, envName string, atlas Config) (Config, error) {
	ptah, err := loadPtahFile(path, envName, discoveredPtahConfig, allowUnmatchedPtahEnv)
	if err != nil {
		return Config{}, err
	}
	return ptah, requireProjectEnv(envName, ptah, atlas)
}

// loadPtahFile reads the config file at path. source carries how the path was
// chosen: an explicit --config path must exist, and is the only case in which a
// diagnostic may blame that flag; a discovered ./ptah.yaml is optional.
func loadPtahFile(path, envName string, source ptahConfigSource, selection ptahEnvSelection) (Config, error) {
	raw, err := os.ReadFile(path)
	switch {
	case errors.Is(err, fs.ErrNotExist) && source == discoveredPtahConfig:
		if filepath.Base(path) == PtahFileName {
			return Config{}, configpath.CheckYML(os.DirFS(filepath.Dir(path)), PtahFileName, "--config")
		}
		return Config{}, nil
	case err != nil:
		return Config{}, fmt.Errorf("failed to read ptah config %s: %w", path, err)
	}

	cfg, err := parsePtah(raw, path, envName, source, selection)
	if err == nil {
		cfg.sourceFile = path
	}
	return cfg, err
}

// ParsePtah parses Ptah's strict YAML project config from data. Strict means
// an unknown key is refused rather than ignored, with a diagnostic that
// locates it in the document, so a typo surfaces at parse time instead of as
// a silently missing setting.
//
// A document that sets nothing is an empty config, the one a missing file
// gives: zero bytes, only comments and blank lines, `---`, `null` or `{}`.
// The file is one YAML document: a later document that sets anything is
// refused, since it would not be read. One that sets nothing is accepted.
//
// filename is used in diagnostics and [Config.DeclaredEnvs] only and may be
// empty. envName selects one env block and merges it over the top-level
// settings. An empty envName selects no env block, however many the document
// declares, and the result holds the top-level settings alone; an env's
// values reach a run only when the run names it. The online_ddl block is
// validated here
// through [OnlineDDLConfig.Validate], so a malformed policy fails at parse
// time rather than at migration execution.
func ParsePtah(data []byte, filename, envName string) (Config, error) {
	return parsePtah(data, filename, envName, discoveredPtahConfig, requireMatchingPtahEnv)
}

func parsePtah(data []byte, filename, envName string, source ptahConfigSource, selection ptahEnvSelection) (Config, error) {
	if filename == "" {
		filename = PtahFileName
	}
	var doc yamlDocument
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	// A stream that holds no document -- an empty file, or one holding only
	// comments and blank lines -- is an empty configuration, as `---`, `null`
	// and `{}` already are. The decoder reports it as io.EOF, which is not a
	// parse error, and passed on it reads as a bare `EOF` about a file that is
	// valid YAML.
	if err := decoder.Decode(&doc); err != nil && !errors.Is(err, io.EOF) {
		return Config{}, translatePtahYAMLError(err, data, filename, source)
	}
	if err := refuseLaterDocuments(decoder, filename, source); err != nil {
		return Config{}, err
	}
	cfg, err := selectPtahEnv(doc, filename, envName, selection)
	if err != nil {
		return Config{}, err
	}
	if cfg.presence.has(fieldExclude) {
		cfg.ExcludeOrigin = filename
	}
	if err := cfg.OnlineDDL.Validate(); err != nil {
		if cfg.EnvName != "" {
			return Config{}, fmt.Errorf(
				"invalid online_ddl config in %s for env %q: %w",
				filename,
				cfg.EnvName,
				err,
			)
		}
		return Config{}, fmt.Errorf("invalid online_ddl config in %s: %w", filename, err)
	}
	return cfg, nil
}

// refuseLaterDocuments refuses a YAML document after the first that sets
// anything. The loader reads one document, so a later one would be dropped
// without a word: none of its keys would be checked, and none of its settings
// applied. A later document that sets nothing -- a trailing `---`, `null` or
// `{}` -- drops nothing and is accepted.
func refuseLaterDocuments(decoder *yaml.Decoder, filename string, source ptahConfigSource) error {
	for {
		var next yaml.Node
		err := decoder.Decode(&next)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return translatePtahYAMLError(err, nil, filename, source)
		}
		if line, sets := documentSettings(&next); sets {
			return fmt.Errorf(
				"failed to parse ptah config %s: line %d: the file holds a second YAML document, and %s is read as one; "+
					"move these settings into the first document",
				filename,
				line,
				PtahFileName,
			)
		}
	}
}

// documentSettings reports whether a decoded document sets anything, and the
// line its content starts on. A null value and an empty mapping set nothing.
func documentSettings(document *yaml.Node) (int, bool) {
	if len(document.Content) == 0 {
		return document.Line, false
	}
	content := document.Content[0]
	empty := content.Kind == yaml.ScalarNode && content.Tag == "!!null" ||
		content.Kind == yaml.MappingNode && len(content.Content) == 0
	return content.Line, !empty
}

type ptahEnvSelection uint8

const (
	requireMatchingPtahEnv ptahEnvSelection = iota
	allowUnmatchedPtahEnv
)

// selectPtahEnv merges the env envName names over the top-level settings. An
// empty envName selects no env, however many the document declares: an env's
// values apply only to a run that names it, so a lone env is not taken for the
// project default.
func selectPtahEnv(doc yamlDocument, filename, envName string, selection ptahEnvSelection) (Config, error) {
	base, err := doc.yamlSettings.projectConfig()
	if err != nil {
		return Config{}, err
	}
	base.DeclaredEnvs = declaredPtahEnvs(doc.Env, filename)
	if envName == "" || len(doc.Env) == 0 {
		return base, nil
	}
	env, ok := doc.Env[envName]
	if !ok {
		if selection == allowUnmatchedPtahEnv {
			return base, nil
		}
		return Config{}, fmt.Errorf("ptah env %q not found", envName)
	}
	selected, err := env.projectConfig()
	if err != nil {
		return Config{}, err
	}
	selected.EnvName = envName
	return Merge(base, selected), nil
}

// declaredPtahEnvs lists the env blocks of a ptah.yaml document in name order,
// since a decoded mapping keeps no order of its own.
func declaredPtahEnvs(envs map[string]yamlSettings, filename string) []DeclaredEnv {
	if len(envs) == 0 {
		return nil
	}
	declared := make([]DeclaredEnv, 0, len(envs))
	for _, name := range slices.Sorted(maps.Keys(envs)) {
		declared = append(declared, DeclaredEnv{File: filename, Name: name})
	}
	return declared
}

func (c yamlSettings) projectConfig() (Config, error) {
	cfg := Config{Transaction: c.Migration.Transaction}
	applyYAMLString(c.URL, &cfg.DatabaseURL, fieldDatabaseURL, &cfg.presence)
	switch {
	case c.Dev != nil:
		applyYAMLString(c.Dev, &cfg.DevURL, fieldDevURL, &cfg.presence)
	case c.Migrate.Generate.ShadowDatabaseURL != nil:
		applyYAMLString(
			c.Migrate.Generate.ShadowDatabaseURL,
			&cfg.DevURL,
			fieldDevURL,
			&cfg.presence,
		)
	}
	applyYAMLString(c.Migration.Dir, &cfg.Migration.Dir, fieldMigrationDir, &cfg.presence)
	applyYAMLString(c.Migration.Format, &cfg.Migration.Format, fieldMigrationFormat, &cfg.presence)
	applyYAMLString(
		c.Migration.RevisionsSchema,
		&cfg.Migration.RevisionsSchema,
		fieldMigrationRevisionsSchema,
		&cfg.presence,
	)
	applyYAMLString(
		c.Migration.RevisionsTable,
		&cfg.Migration.RevisionsTable,
		fieldMigrationRevisionsTable,
		&cfg.presence,
	)
	applyYAMLString(
		c.Migration.RevisionFormat,
		&cfg.Migration.RevisionFormat,
		fieldMigrationRevisionFormat,
		&cfg.presence,
	)
	applyYAMLString(
		c.Migration.LockTimeout,
		&cfg.Migration.LockTimeout,
		fieldMigrationLockTimeout,
		&cfg.presence,
	)
	applyYAMLString(
		c.Migration.StatementTimeout,
		&cfg.Migration.StatementTimeout,
		fieldMigrationStatementTimeout,
		&cfg.presence,
	)
	applyYAMLString(
		c.Migration.ConnectTimeout,
		&cfg.Migration.ConnectTimeout,
		fieldMigrationConnectTimeout,
		&cfg.presence,
	)
	applyYAMLString(
		c.Migration.MigrationLockTimeout,
		&cfg.Migration.MigrationLockTimeout,
		fieldMigrationMigrationLock,
		&cfg.presence,
	)
	applyYAMLString(
		c.Migration.MigrationLockName,
		&cfg.Migration.MigrationLockName,
		fieldMigrationLockName,
		&cfg.presence,
	)
	applyYAMLString(
		c.Migration.ExecOrder,
		&cfg.Migration.ExecOrder,
		fieldMigrationExecOrder,
		&cfg.presence,
	)
	applyYAMLString(c.Migration.TxMode, &cfg.Migration.TxMode, fieldMigrationTxMode, &cfg.presence)
	applyYAMLString(c.Migration.Runner, &cfg.Migration.Runner, fieldMigrationRunner, &cfg.presence)
	applyYAMLString(
		c.Migration.PreUpHook,
		&cfg.Migration.PreUpHook,
		fieldMigrationPreUpHook,
		&cfg.presence,
	)
	applyYAMLString(
		c.Migration.PreDownHook,
		&cfg.Migration.PreDownHook,
		fieldMigrationPreDownHook,
		&cfg.presence,
	)
	applyYAMLString(
		c.Migration.PostgresDumpTo,
		&cfg.Migration.PostgresDumpTo,
		fieldMigrationPostgresDumpTo,
		&cfg.presence,
	)
	applyYAMLString(
		c.Migration.MySQLDumpTo,
		&cfg.Migration.MySQLDumpTo,
		fieldMigrationMySQLDumpTo,
		&cfg.presence,
	)
	applyYAMLString(
		c.Migration.Webhook,
		&cfg.Migration.Webhook,
		fieldMigrationWebhook,
		&cfg.presence,
	)
	if c.Migration.Log != nil {
		cfg.Migration.Log = ConfigBool{Value: *c.Migration.Log, Set: true}
	}
	if c.SchemaApply.Log != nil {
		cfg.SchemaApply.Log = ConfigBool{Value: *c.SchemaApply.Log, Set: true}
	}
	applyYAMLString(c.Lint.Dialect, &cfg.Lint.Dialect, fieldLintDialect, &cfg.presence)
	if c.Lint.Latest != nil {
		cfg.Lint.Latest = clonePointer(c.Lint.Latest)
		cfg.presence.mark(fieldLintLatest)
	}
	applyYAMLString(
		c.ExternalSchema.Format,
		&cfg.ExternalSchema.Format,
		fieldExternalSchemaFormat,
		&cfg.presence,
	)
	applyYAMLString(
		c.ExternalSchema.WorkingDir,
		&cfg.ExternalSchema.WorkingDir,
		fieldExternalSchemaWorkingDir,
		&cfg.presence,
	)
	if value := c.ExternalSchema.Timeout; value != nil {
		timeout, err := loaderlimit.Parse("external_schema.timeout", *value)
		if err != nil {
			return Config{}, err
		}
		cfg.ExternalSchema.Timeout = timeout
		cfg.presence.mark(fieldExternalSchemaTimeout)
	}
	c.OnlineDDL.applyTo(&cfg)
	if c.ExternalSchema.Program != nil {
		cfg.ExternalSchema.Program = slices.Clone(*c.ExternalSchema.Program)
		cfg.ExternalSchema.Origin = PtahFileName
		cfg.presence.mark(fieldExternalSchemaProgram)
	}
	if c.ExternalSchema.Env != nil {
		cfg.ExternalSchema.Env = slices.Clone(*c.ExternalSchema.Env)
		cfg.presence.mark(fieldExternalSchemaEnv)
	}
	if c.Schemas != nil {
		// A name is trimmed where ptah.yaml is read, since the file is text an
		// author typed and every layer below keeps a schema name's bytes: read
		// with its space, "app " selects a schema other than app. An atlas.hcl
		// list keeps its bytes, as the community binary reads it.
		cfg.Schemas = make([]string, 0, len(*c.Schemas))
		for _, schema := range *c.Schemas {
			cfg.Schemas = append(cfg.Schemas, strings.TrimSpace(schema))
		}
		cfg.presence.mark(fieldSchemas)
	}
	if c.Exclude != nil {
		cfg.Exclude = slices.Clone(*c.Exclude)
		cfg.presence.mark(fieldExclude)
	}
	if c.IgnoreExtensions != nil {
		cfg.IgnoredExtensions = slices.Clone(*c.IgnoreExtensions)
		cfg.presence.mark(fieldIgnoredExtensions)
	}
	if c.Lint.DisabledRules != nil {
		cfg.Lint.DisabledRules = slices.Clone(*c.Lint.DisabledRules)
		cfg.presence.mark(fieldLintDisabledRules)
	}
	diff, err := c.Diff.diffConfig()
	if err != nil {
		return Config{}, err
	}
	cfg.Diff = diff
	return cfg, nil
}

func applyYAMLString(
	value,
	destination *string,
	field configField,
	presence *configPresence,
) {
	if value == nil {
		return
	}
	*destination = *value
	presence.mark(field)
}

func (c yamlOnlineDDL) applyTo(cfg *Config) {
	if c.Tool != nil {
		cfg.OnlineDDL.Tool = *c.Tool
		cfg.presence.mark(fieldOnlineDDLTool)
	}
	if c.ThresholdRows != nil {
		cfg.OnlineDDL.ThresholdRows = *c.ThresholdRows
		cfg.presence.mark(fieldOnlineDDLThresholdRows)
	}
	if c.Args != nil {
		cfg.OnlineDDL.Args = slices.Clone(*c.Args)
		cfg.presence.mark(fieldOnlineDDLArgs)
	}
	if c.Fallback != nil {
		cfg.OnlineDDL.Fallback = *c.Fallback
		cfg.presence.mark(fieldOnlineDDLFallback)
	}
}

// diffConfig maps the ptah.yaml diff block onto the DiffConfig IR, validating
// skip kinds against the shared diffpolicy vocabulary.
func (d yamlDiff) diffConfig() (DiffConfig, error) {
	var cfg DiffConfig
	d.statementClauses(&cfg)
	if d.Skip != nil {
		cfg.Skip = DiffSkipConfig{
			DropTable:  ConfigBool{Set: true},
			DropColumn: ConfigBool{Set: true},
			DropIndex:  ConfigBool{Set: true},
			DropEnum:   ConfigBool{Set: true},
			DropSchema: ConfigBool{Set: true},
		}
		for _, raw := range *d.Skip {
			kind, err := diffpolicy.ParseChangeKind(raw)
			if err != nil {
				return DiffConfig{}, fmt.Errorf("ptah.yaml diff.skip: %w", err)
			}
			setDiffSkipKind(&cfg.Skip, kind)
		}
	}
	if d.ConcurrentIndex != nil {
		cfg.ConcurrentIndex.Create = ConfigBool{Value: *d.ConcurrentIndex, Set: true}
	}
	if d.MaterializedLockSafe != nil {
		cfg.Postgres.MaterializedLockSafe = ConfigBool{Value: *d.MaterializedLockSafe, Set: true}
	}
	if d.OnlineAlter != nil {
		cfg.OnlineAlter = ConfigBool{Value: *d.OnlineAlter, Set: true}
	}
	if d.ConcurrentIndexDrop != nil {
		cfg.ConcurrentIndex.Drop = ConfigBool{Value: *d.ConcurrentIndexDrop, Set: true}
	}
	return cfg, nil
}

func setDiffSkipKind(skip *DiffSkipConfig, kind planext.ChangeKind) {
	enabled := ConfigBool{Value: true, Set: true}
	switch kind {
	case planext.DropTable:
		skip.DropTable = enabled
	case planext.DropColumn:
		skip.DropColumn = enabled
	case planext.DropIndex:
		skip.DropIndex = enabled
	case planext.DropEnum:
		skip.DropEnum = enabled
	case planext.DropSchema:
		skip.DropSchema = enabled
	}
}
