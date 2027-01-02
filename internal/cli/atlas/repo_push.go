package atlas

import (
	"bytes"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"strings"
	"text/template"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"ptah.run/config/projectconfig"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasargs"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasregistry"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/schemacapture"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/envbinding"
	"ptah.run/internal/envbool"
	"ptah.run/internal/migrationartifact"
	"ptah.run/internal/ociartifact"
	"ptah.run/internal/schemaartifact"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/migrationfile"
)

type repoPushOptions struct {
	tag, format, devURL string
	lockTimeout         time.Duration
}

func (o *repoPushOptions) register(flags *pflag.FlagSet) {
	flags.StringVar(&o.tag, "tag", "", "Tag to publish")
	flags.StringVar(&o.format, "format", "", "Go template to use to format the output")
	flags.StringVar(&o.devURL, "dev-url", "", "Select a dev database using the URL format")
	flags.DurationVar(&o.lockTimeout, "lock-timeout", 10*time.Second, "Maximum time to wait for the dev database lock")
}

type repoPushDestination struct {
	reference atlasregistry.Reference
	report    *template.Template
	plainHTTP bool
}

func (o repoPushOptions) resolve(
	cmd *cobra.Command, name string, storage *projectconfig.RepoStorage,
) (repoPushDestination, error) {
	plainHTTP, err := atlasregistry.PlainHTTP.Resolve()
	if err != nil {
		return repoPushDestination{}, err
	}
	repository, suffix, hasSuffix := strings.Cut(name, ":")
	if strings.TrimSpace(repository) == "" || strings.ContainsAny(repository, "?#@") || strings.HasPrefix(repository, "/") {
		return repoPushDestination{}, fmt.Errorf("expected a repository name with an optional :tag")
	}
	if hasSuffix && suffix == "" {
		return repoPushDestination{}, fmt.Errorf("repository tag cannot be empty")
	}
	if hasSuffix && cmd.Flags().Changed("tag") {
		return repoPushDestination{}, fmt.Errorf("set the tag in the repository name or with --tag")
	}
	tag := o.tag
	if hasSuffix {
		tag = suffix
	}
	if cmd.Flags().Changed("tag") && strings.TrimSpace(tag) == "" {
		return repoPushDestination{}, fmt.Errorf("--tag cannot be empty")
	}
	reference := atlasregistry.Scheme + repository
	if tag != "" {
		reference += "?tag=" + url.QueryEscape(tag)
	}
	destination, err := atlasregistry.ResolveIn(reference, repoStorage(storage))
	if err != nil {
		return repoPushDestination{}, err
	}
	format := o.format
	if !cmd.Flags().Changed("format") {
		format = "Pushed {{.URL}}\n"
	}
	report, err := atlasreport.PushTemplate(format)
	return repoPushDestination{reference: destination, report: report, plainHTTP: plainHTTP}, err
}

type repoPushReceipt struct {
	Slug    string
	Link    string
	URL     string
	Name    string
	Tag     string
	Version string
	Digest  string
}

func writeRepoPushReceipt(w io.Writer, report *template.Template, ref atlasregistry.Reference, result ociartifact.PushResult, version string) error {
	digest := result.Descriptor.Digest.String()
	receipt := repoPushReceipt{
		Slug: ref.Repository, URL: result.Reference.PinnedString(digest), Name: ref.Repository, Tag: ref.Tag, Version: version, Digest: digest,
	}
	var output bytes.Buffer
	if err := report.Execute(&output, receipt); err != nil {
		return fmt.Errorf("render receipt for published artifact %s: %w", digest, err)
	}
	_, err := output.WriteTo(w)
	return err
}

func newAtlasMigratePushCommand() *cobra.Command {
	var options repoPushOptions
	var rawDir, rawFormat string
	cmd := &cobra.Command{
		Use:   "push [flags] directory[:tag]",
		Short: "Publish a migration directory to its configured repository",
		RunE: func(cmd *cobra.Command, args []string) (runErr error) {
			store, err := atlasStoreSchemas.Resolve()
			if err != nil {
				return cmdutil.Fail(cmd, err)
			}
			project, _, err := openAtlasProjectForCommand(cmd)
			if err != nil {
				return cmdutil.Fail(cmd, err)
			}
			defer closeAtlasProject(&project, &runErr)
			destination, err := options.resolve(cmd, args[0], project.Migration.Repo)
			if err != nil {
				return cmdutil.Fail(cmd, err)
			}
			dir, err := resolveMigratePushDirectory(cmd, &project, rawDir)
			if err != nil {
				return cmdutil.Fail(cmd, err)
			}
			format := dbcli.EffectiveString(cmd, "dir-format", rawFormat, project.StringValue(projectconfig.StringMigrationFormat))
			dirFormat, err := resolveAtlasVerbDirFormat(cmd.ErrOrStderr(), "push", format, dir.Query)
			if err != nil {
				return cmdutil.Fail(cmd, err)
			}
			local, err := project.captureLocal(dir)
			if err != nil {
				return cmdutil.Fail(cmd, err)
			}
			capture, err := captureAtlasDirSource(local.FileSystem, dirFormat)
			if err != nil {
				return cmdutil.Fail(cmd, err)
			}
			if err := verifyAtlasApplyChecksum(cmd, capture.gateFS(), dirFormat); err != nil {
				return err
			}
			snapshot, err := capture.migrationFS(local.Display)
			if err != nil {
				return cmdutil.Fail(cmd, err)
			}
			replay := options
			replay.devURL = dbcli.EffectiveString(cmd, "dev-url", options.devURL, project.StringValue(projectconfig.StringDevURL))
			schemas, err := replayRepoPushMigrations(cmd, replay, project.Config, local.Display, snapshot, store)
			if err != nil {
				return cmdutil.Fail(cmd, err)
			}
			client, err := ociartifact.NewClient(ociartifact.ClientOptions{PlainHTTP: destination.plainHTTP, Backups: destination.reference.Backups})
			if err != nil {
				return cmdutil.Fail(cmd, err)
			}
			result, err := migrationartifact.Push(cmd.Context(), client, destination.reference.Location, snapshot, migrationartifact.PushOptions{
				DirFormat: migrationfile.DirFormatAuto,
				Schemas:   schemas,
			})
			if err != nil {
				return cmdutil.Fail(cmd, err)
			}
			return writeRepoPushReceipt(cmd.OutOrStdout(), destination.report, destination.reference, result, "")
		},
	}
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.ExactArgs(1))
	options.register(cmd.Flags())
	cmd.Flags().StringVar(&rawDir, "dir", "file://migrations", "Select the migration directory using URL format")
	cmd.Flags().StringVar(&rawFormat, "dir-format", "atlas", "Select the migration file format")
	return cmd
}

func resolveMigratePushDirectory(cmd *cobra.Command, project *atlasProject, rawDir string) (atlasargs.LocalDir, error) {
	configured := project.StringValue(projectconfig.StringMigrationDir)
	if configured.Present && !cmd.Flags().Changed("dir") {
		return project.resolveProjectMigrationDir(configured.Value)
	}
	if err := atlasargs.RequireDirScheme(rawDir); err != nil {
		return atlasargs.LocalDir{}, err
	}
	return project.resolveMigrationDirFlag(cmd.Context(), rawDir)
}

func newAtlasSchemaPushCommand() *cobra.Command {
	var options repoPushOptions
	var urls, schemas []string
	var version, description string
	cmd := &cobra.Command{
		Use:   "push [flags] schema[:tag]",
		Short: "Publish the desired schema to its configured repository",
		RunE: func(cmd *cobra.Command, args []string) error {
			config, _, err := loadAtlasProjectConfigForCommand(cmd)
			if err != nil {
				return cmdutil.Fail(cmd, err)
			}
			destination, err := options.resolve(cmd, args[0], config.Schema.Repo.Storage)
			if err != nil {
				return cmdutil.Fail(cmd, err)
			}
			annotations := make(map[string]string)
			if description != "" {
				annotations["org.opencontainers.image.description"] = description
			}
			result, err := pushAtlasSchema(cmd, config, options, urls, schemas, destination.reference.Location, schemaartifact.PushOptions{
				Version: version, GeneratedVersion: true, PlainHTTP: destination.plainHTTP, Backups: destination.reference.Backups, Annotations: annotations,
			})
			if err != nil {
				return cmdutil.Fail(cmd, err)
			}
			return writeRepoPushReceipt(cmd.OutOrStdout(), destination.report, destination.reference, result.PushResult, result.Version)
		},
	}
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.ExactArgs(1))
	options.register(cmd.Flags())
	cmd.Flags().StringSliceVarP(&urls, "url", "u", nil, "Desired schema URLs to publish")
	registerAtlasSchemaFlag(cmd.Flags(), &schemas, "Set schema names", atlascompatpolicy.Full())
	cmd.Flags().StringVar(&version, "version", "", "Write-once version of the schema")
	envbinding.BindAs(cmd.Flags().Lookup("version"), "push-version")
	cmd.Flags().StringVar(&description, "desc", "", "Description of the pushed schema version")
	return cmd
}

func pushAtlasSchema(
	cmd *cobra.Command, config projectconfig.Config, options repoPushOptions, urls, schemas []string,
	reference string, publish schemaartifact.PushOptions,
) (schemaartifact.PushResult, error) {
	ctx := cmd.Context()
	options.devURL = dbcli.EffectiveString(cmd, "dev-url", options.devURL, config.StringValue(projectconfig.StringDevURL))
	project, err := atlasSourceProjectEnv(cmd, config)
	if err != nil {
		return schemaartifact.PushResult{}, err
	}
	urls = effectiveStringArray(cmd, "url", urls, config.SchemaSources)
	if projectListStandsIn(cmd, "url", config.SchemaSources) {
		project.ProjectSourceURLs = atlasProjectSourceURLs("--url", urls)
		urls = []string{"env://src"}
	}
	owners, err := atlasRuntime(ctx, urls, options.devURL)
	if err != nil {
		return schemaartifact.PushResult{}, err
	}
	set, err := atlassource.ClassifySet("--url", urls, project, dbschema.NativeSources(ctx))
	if err != nil {
		return schemaartifact.PushResult{}, err
	}
	schemas, err = effectiveAtlasSchemas(cmd, schemas, config)
	if err != nil {
		return schemaartifact.PushResult{}, err
	}
	var dialect string
	if options.devURL != "" {
		dialect, err = atlasurl.DialectFromURL(options.devURL)
		if err != nil {
			return schemaartifact.PushResult{}, err
		}
	}
	variables, err := atlasVarFlagValues(cmd)
	if err != nil {
		return schemaartifact.PushResult{}, err
	}
	disposable, err := devdocker.DisposableServerDeclared()
	if err != nil {
		return schemaartifact.PushResult{}, err
	}
	if err := dbcli.TrustReplaySQLDeclared(cmd); err != nil {
		return schemaartifact.PushResult{}, err
	}
	scope, scopeFlag := schemafile.ScopeFromURLs(options.devURL, "", "")
	state, err := set.Resolve(ctx, atlassource.ResolveOptions{
		Runtime: owners, Dialect: dialect, DevURL: options.devURL, Schemas: schemas, DevLockTimeout: options.lockTimeout,
		SchemaScope: scope, SchemaScopeFlag: scopeFlag, RequestedSchemas: schemas,
		IgnoreUnknownHCLNames: true, ReportIgnored: cmd.ErrOrStderr(),
		Vars: variables, SQLTypeNames: sqlschema.EngineTypeNames, DevServerDisposable: disposable,
		ConnectTimeout: dbcli.DefaultConnectTimeout,
	})
	if err != nil {
		return schemaartifact.PushResult{}, err
	}
	// An artifact declares what it holds, so the history of the database it
	// was taken from would be created wherever the artifact is applied.
	state, err = state.WithoutHistoryTables(owners.Selections(), dialect)
	if err != nil {
		return schemaartifact.PushResult{}, err
	}
	publish.Dialect = dialect
	publish.CoverageVocabulary, publish.HCL = owners.CoverageVocabulary(), owners.HCL()
	return schemaartifact.Push(ctx, reference, state.Schema, publish)
}

// atlasStoreSchemas asks `migrate push` to store the schema of each version in
// the artifact, as `ptah migrations push --store-schemas` does. Atlas documents
// that its registry keeps them for every push, with no flag to ask for it, and
// this surface registers no flag of its own. The pinned community binary does
// not support the push, so strict mode refuses the variable.
var atlasStoreSchemas = envbool.New("PTAH_ATLAS_STORE_SCHEMAS", false, envbool.Gated)

// replayRepoPushMigrations replays the directory on the dev database, where the
// push has one, and returns the schemas to store, where store asks for them.
func replayRepoPushMigrations(
	cmd *cobra.Command, options repoPushOptions, project projectconfig.Config, display string, snapshot fs.FS, store bool,
) ([]byte, error) {
	switch {
	case !store && options.devURL == "":
		return nil, nil
	case !store:
		return nil, validateRepoPushMigrations(cmd, options, display, snapshot)
	case options.devURL == "":
		return nil, fmt.Errorf("%s needs a dev database: the directory is replayed on it; set --dev-url", atlasStoreSchemas.Name())
	}
	if err := dbcli.TrustReplaySQLDeclared(cmd); err != nil {
		return nil, err
	}
	return schemacapture.Capture(cmd.Context(), snapshot, schemacapture.Options{
		ShadowURL: options.devURL, Schemas: project.Schemas, DirFormat: migrationfile.DirFormatAuto,
		AtlasEnv: project.StringValue(projectconfig.StringEnvName).Value, ConnectTimeout: dbcli.DefaultConnectTimeout,
	})
}

func validateRepoPushMigrations(cmd *cobra.Command, options repoPushOptions, display string, snapshot fs.FS) error {
	ctx := cmd.Context()
	dialect, err := atlasurl.DialectFromURL(options.devURL)
	if err != nil {
		return err
	}
	owners, err := atlasRuntime(ctx, nil, options.devURL)
	if err != nil {
		return err
	}
	disposable, err := devdocker.DisposableServerDeclared()
	if err != nil {
		return err
	}
	if err := dbcli.TrustReplaySQLDeclared(cmd); err != nil {
		return err
	}
	source := atlassource.Set{
		Flag: "--dir", Kind: atlassource.KindMigrationDir,
		Sources: []atlassource.Source{{Kind: atlassource.KindMigrationDir, Raw: display, FileSystem: snapshot}},
	}
	_, err = source.Resolve(ctx, atlassource.ResolveOptions{
		Runtime: owners, Dialect: dialect, DevURL: options.devURL, DevLockTimeout: options.lockTimeout,
		DevServerDisposable: disposable, ConnectTimeout: dbcli.DefaultConnectTimeout,
	})
	return err
}
