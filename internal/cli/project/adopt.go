package project

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/adoptpreflight"
	"ptah.run/internal/atlasprojectpath"
	"ptah.run/internal/atlasregistry"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/outputformat"
	"ptah.run/internal/flagvalue"
)

// The adoption classes.
//
// stokaro/ptah#1215 asks for "exact/native-equivalent/compat-only/manual/
// unsupported or an equivalent explicit taxonomy". This is the equivalent one,
// and the fold is stated rather than left to be inferred: `exact` and
// `native-equivalent` are one class here because Ptah has ONE project language
// -- a construct Ptah acts on with no Atlas-only spelling needs no change and
// there is no second native form for it to be equivalent to. `manual` has no
// members yet and is therefore absent: a class that can never be populated
// would be a promise the analysis does not keep.
const (
	// classExact is a construct Ptah acts on that means the same thing in a
	// native Ptah project file. Nothing to do.
	classExact = "exact"
	// classCompatOnly is a construct Ptah acts on whose SPELLING exists for
	// Atlas compatibility and has a native equivalent. Adoption rewrites the
	// spelling; the meaning survives.
	classCompatOnly = "compat-only"
	// classUnsupported is a name the file declares that Ptah read and acts on
	// nothing. Adoption cannot carry it, and it is the reason a project is not
	// native-ready.
	classUnsupported = "unsupported"
)

type adoptOptions struct {
	atlasPath string
	ptahPath  string
	envName   string
	format    string
	check     bool
	preflight bool
}

// Construct is one thing the project file declares and where adoption stands
// on it.
type Construct struct {
	// Name is the construct as a reader of the project file would name it.
	Name string `json:"name"`
	// Class is one of the constants above.
	Class string `json:"class"`
	// Detail says what the class means for this construct: the native
	// equivalent for a compat-only one, the position for an unsupported one.
	Detail string `json:"detail,omitempty"`
	// Current and Native are the compat-only spelling and what it becomes.
	//
	// They are separate from Detail because the rewriting half needs the two
	// values, and reading them back out of a sentence written for a human is
	// how a normalizer comes to write whatever the prose happened to say. Both
	// are empty unless Class is compat-only AND the native spelling could be
	// named.
	Current string `json:"current,omitempty"`
	Native  string `json:"native,omitempty"`
}

// AdoptionReport describes the project input, preflight and completed edits.
type AdoptionReport struct {
	// Rewritten names the completed edits. Constructs describes the input file.
	Rewritten []string `json:"rewritten,omitempty"`

	// Env is the selected environment, empty when the file has none.
	Env string `json:"env,omitempty"`
	// NativeReady reports whether the project can be operated by native Ptah
	// with no semantic conversion and no rewriting of its file.
	//
	// It is the answer to #1215's "a project that needs no semantic conversion
	// can be identified as native-ready without rewriting its file", and it is
	// false when anything is compat-only or unsupported.
	NativeReady bool `json:"native_ready"`
	// Constructs are everything the analysis classified, in a stable order.
	Constructs []Construct `json:"constructs"`
	// Database is the persisted revision state, present only when --preflight
	// asked for it.
	//
	// Absent means NOT ASKED, and never "nothing wrong": the text report says
	// so in words for the same reason, because a clean project-file verdict
	// with no database section reads as a finished adoption, and the database
	// is where re-running applied SQL actually happens (stokaro/ptah#1215).
	Database *adoptpreflight.Report `json:"database,omitempty"`
}

func newProjectAdoptCommand() *cobra.Command {
	opts := adoptOptions{}
	cmd := &cobra.Command{
		Use:   "adopt",
		Short: "Adopt this project into native Ptah, or report what that would take",
		Long: `Report what it would take to operate this project with native Ptah.

Every construct the project file declares is put in one of three classes:

  exact         Ptah acts on it and it means the same in a native Ptah project.
  compat-only   Ptah acts on it, but the spelling is Atlas's and a native
                equivalent exists. Adoption rewrites the spelling.
  unsupported   Ptah read the name and acts on nothing. Adoption cannot carry
                it, and it is why a project is not native-ready.

A project with nothing in the last two classes is native-ready: it can be
operated by native Ptah as it stands, without its file being rewritten.

--check reports the analysis and writes nothing. Without it, the compat-only
spellings are rewritten in place; a project declaring anything unsupported is
refused rather than half-converted. Neither form contacts a database.

The analysis covers one env, the one --env names. No env applies to a run that
names none, so a project file that declares envs is refused without the flag.

--preflight adds the database half: it reads the revision history the project's
own database holds and reports whether native Ptah may take it over. It writes
nothing there either -- not the revision table it looks for, and not the layout
of one it finds. A history it cannot adopt from is named and explained rather
than converted.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runAdopt(cmd, opts)
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&opts.atlasPath, "atlas-config", "", "Path to atlas.hcl (default: ./atlas.hcl when present)")
	flags.StringVar(&opts.ptahPath, "config", "", "Path to ptah.yaml (default: ./ptah.yaml when present)")
	dbcli.RegisterEnvFlag(flags, &opts.envName)
	outputformat.Register(flags, &opts.format, inspectFormatText, "Output format: text or json")
	flags.BoolVar(&opts.check, "check", false,
		"Report the analysis without changing anything")
	flags.BoolVar(&opts.preflight, "preflight", false,
		"Also inspect the revision history in the project's database, without writing to it")
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	return cmd
}

//nolint:gocyclo // The adoption modes share project detection and refusal checks.
func runAdopt(cmd *cobra.Command, opts adoptOptions) error {
	format, err := flagvalue.OneOf("format", opts.format, inspectFormatText, inspectFormatJSON)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	opts.format = format

	// The record lets the preflight read the migration directory atlas.hcl
	// declares from the directory that holds it.
	loadCtx, record := atlasprojectpath.WithLoadRecord(cmd.Context())
	vars, err := cmd.Flags().GetStringArray(dbcli.ProjectVarFlagName)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	config, err := projectconfig.Load(projectconfig.LoadOptions{
		AtlasVars: vars,
		Context:   loadCtx,
		PtahPath:  opts.ptahPath,
		AtlasPath: opts.atlasPath,
		EnvName:   opts.envName,
		Verb:      "project adopt",
	})
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := dbcli.RefuseEmptyProjectEnv(cmd.Flags(), config); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if config.EnvName == "" && len(config.DeclaredEnvs) > 0 {
		// No env applies to a run that names none, so the analysis would cover
		// the top-level settings alone. A project whose settings live in its env
		// blocks would read as declaring nothing, and --check would pass it.
		return cmdutil.Fail(cmd, dbcli.MissingProjectValue(config, errors.New("project adopt analyzes one env")))
	}

	report := adoptionReportFor(config)
	if opts.preflight {
		database, err := runDatabasePreflight(cmd.Context(), config, record)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		report.Database = database
	}
	if !opts.check && (report.Database == nil || !report.Database.Refused) {
		report.Rewritten, err = adoptProjectFile(opts, report)
	}
	if opts.format == inspectFormatJSON {
		encoder := json.NewEncoder(cmd.OutOrStdout())
		encoder.SetIndent("", "  ")
		if encodeErr := encoder.Encode(report); encodeErr != nil {
			return cmdutil.Fail(cmd, errors.Join(err, encodeErr))
		}
	} else {
		writeAdoptionResult(cmd, opts, report, err)
	}
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if report.Database != nil && report.Database.Refused {
		return cmdutil.Fail(cmd, fmt.Errorf(
			"this project's database cannot be adopted in the state it is in: "+
				"the refusal above says what has to be true first"))
	}
	if opts.check && !report.NativeReady {
		return cmdutil.Fail(cmd, fmt.Errorf(
			"this project is not native-ready: %d of %d constructs need adoption",
			needingAdoption(report), len(report.Constructs)))
	}
	if report.Database != nil && !report.Database.Ready {
		return cmdutil.Fail(cmd, fmt.Errorf(
			"this project's file is native-ready and its database is not: "+
				"%d revision-state action(s) remain before the writer can be switched",
			report.Database.Actions()))
	}
	return nil
}

func writeAdoptionResult(cmd *cobra.Command, opts adoptOptions, report AdoptionReport, err error) {
	out := cmd.OutOrStdout()
	switch {
	case opts.check || err != nil || report.Database != nil && report.Database.Refused:
		writeAdoptionText(out, report)
		return
	case len(report.Rewritten) > 0:
		writeNormalizationText(out, opts.projectPath(), report.Rewritten)
	default:
		fmt.Fprintln(out, "Nothing to rewrite: every construct already means the same thing in a native Ptah project.")
	}
	writeDatabaseAdoption(out, report.Database)
}

func (opts adoptOptions) projectPath() string {
	if opts.atlasPath != "" {
		return opts.atlasPath
	}
	return projectconfig.AtlasFileName
}

func adoptProjectFile(opts adoptOptions, report AdoptionReport) ([]string, error) {
	if unsupported := constructsInClass(report, classUnsupported); len(unsupported) > 0 {
		return nil, fmt.Errorf(
			"this project declares %d construct(s) Ptah acts on nothing for, so adoption cannot carry it: "+
				"remove them from the file, or keep operating it through ptah-compat",
			len(unsupported))
	}
	if report.NativeReady {
		return nil, nil
	}
	changed, err := normalizeProject(opts.projectPath(), report)
	if err != nil {
		return nil, err
	}
	if len(changed) == 0 {
		return nil, errors.New("no compat-only construct has an unambiguous native spelling, so nothing was rewritten")
	}
	return changed, nil
}

func constructsInClass(report AdoptionReport, class string) []Construct {
	members := make([]Construct, 0, len(report.Constructs))
	for _, construct := range report.Constructs {
		if construct.Class == class {
			members = append(members, construct)
		}
	}
	return members
}

// adoptionReportFor classifies everything the resolved config holds.
func adoptionReportFor(config projectconfig.Config) AdoptionReport {
	report := AdoptionReport{Env: config.EnvName}
	report.Constructs = append(report.Constructs, carriedConstructs(config)...)
	report.Constructs = append(report.Constructs, unsupportedConstructs(config)...)
	// Sorted by name so two runs over one file produce the same report and a
	// diff between them means the file changed.
	slices.SortFunc(report.Constructs, func(a, b Construct) int {
		if a.Class != b.Class {
			return strings.Compare(a.Class, b.Class)
		}
		return strings.Compare(a.Name, b.Name)
	})
	report.NativeReady = needingAdoption(report) == 0
	return report
}

// Native classifications use the settings reported by the project loader,
// including explicitly empty settings. New settings need an explicit verdict.
var exactProjectSettings = []string{
	"check.migrate_apply.drift", "diff",
	"database.ignore_extensions",
	"external_schema.env", "external_schema.format", "external_schema.program", "external_schema.working_dir",
	"lint.analyzers", "lint.dialect", "lint.disabled_rules", "lint.git.base", "lint.git.dir", "lint.latest", "lint.naming", "lint.rules",
	"migration.connect_timeout", "migration.exec_order", "migration.format", "migration.lock_timeout", "migration.log",
	"migration.migration_lock_name", "migration.migration_lock_timeout", "migration.mysqldump_to", "migration.pg_dump_to",
	"migration.pre_down_hook", "migration.pre_up_hook", "migration.revision_format", "migration.revisions_schema", "migration.revisions_table",
	"migration.runner", "migration.statement_timeout", "migration.to_version", "migration.tx_mode", "migration.webhook",
	"online_ddl.args", "online_ddl.fallback", "online_ddl.threshold_rows", "online_ddl.tool",
	"schema.mode", "schema.repo.name", "schema.variables", "schema_apply.log",
}

var adoptionDisplayNames = map[string]string{
	"database.url":     "database url",
	"database.dev_url": "dev url",
	"database.exclude": "exclude",
	"database.include": "include",
	"database.schemas": "schemas",
	"schema.sources":   "schema sources",
}

var atlasOnlyProjectSettings = map[string]string{
	"exporter":           "the Atlas exporter template is used by ptah-compat",
	"format":             "Atlas command templates apply to ptah-compat output",
	"lint.review":        "the review policy applies to ptah-compat schema apply",
	"migration.baseline": "run ptah migrations baseline with the project's revision format before native apply",
	"migration.exclude":  "use the native command's object selection when generating migrations",
	"migration.repo":     "use the native storage URL for the migration directory",
	"schema.repo":        "use the native storage URL for the desired schema",
	"script.repo":        "data scripts run through ptah-compat script",
	"security":           "pass the severity flags of ptah db vulnerabilities, --fail-severity and --min-severity",
}

func carriedConstructs(config projectconfig.Config) []Construct {
	settings := config.DeclaredSettings()
	constructs := make([]Construct, 0, len(settings))
	for _, setting := range settings {
		if setting == "migration.dir" {
			if migration, ok := migrationDirConstruct(config); ok {
				constructs = append(constructs, migration)
			}
			continue
		}
		constructs = append(constructs, projectSettingConstruct(setting))
	}
	return constructs
}

func projectSettingConstruct(setting string) Construct {
	if name, ok := adoptionDisplayNames[setting]; ok {
		return Construct{Name: name, Class: classExact}
	}
	if detail, ok := atlasOnlyProjectSettings[setting]; ok {
		return Construct{Name: setting, Class: classCompatOnly, Detail: detail}
	}
	if slices.Contains(exactProjectSettings, setting) {
		return Construct{Name: setting, Class: classExact}
	}
	return Construct{Name: setting, Class: classUnsupported, Detail: "native behavior has no adoption classification"}
}

// migrationDirReference returns the migration directory as the project file
// names it, and an empty string when the file sets none. A registry or a
// template directory is read back from its registered source, since its value is
// the in-memory URL the rest of the tree opens.
func migrationDirReference(config projectconfig.Config) string {
	if strings.TrimSpace(config.Migration.Dir) == "" {
		return ""
	}
	if source, registered := config.MigrationDirectorySource(config.Migration.Dir); registered {
		return source.Path
	}
	return cmp.Or(config.Migration.DirReference, config.Migration.Dir)
}

// migrationDirConstruct classifies `migration.dir`, which is the one carried
// setting that can be compat-only.
//
// An `atlas://` reference names a directory in a registry, and native Ptah
// addresses the same artifact through `oci://`.
func migrationDirConstruct(config projectconfig.Config) (Construct, bool) {
	reference := migrationDirReference(config)
	if reference == "" {
		return Construct{}, false
	}
	if !atlasregistry.IsReference(reference) {
		return Construct{Name: "migration dir", Class: classExact}, true
	}
	construct := Construct{
		Name:   "migration dir",
		Class:  classCompatOnly,
		Detail: nativeReferenceFor(reference),
	}
	if resolved, err := atlasregistry.Resolve(reference); err == nil {
		construct.Current = reference
		construct.Native = resolved.Location
	}
	return construct, true
}

// nativeReferenceFor says what an `atlas://` reference becomes natively, or why
// it cannot be said yet.
//
// #1215 asks that such a reference be normalizable "where mapping is
// unambiguous". The mapping is the configured OCI namespace, so with none
// configured the analysis reports the gap instead of inventing a repository.
func nativeReferenceFor(reference string) string {
	resolved, err := atlasregistry.Resolve(reference)
	if err != nil {
		return fmt.Sprintf("%s: no unambiguous native reference (%v)", reference, err)
	}
	return fmt.Sprintf("%s becomes %s", reference, resolved.Location)
}

// unsupportedConstructs are the names the file declares that nothing acts on.
func unsupportedConstructs(config projectconfig.Config) []Construct {
	constructs := make([]Construct, 0, len(config.IgnoredConstructs))
	for _, ignored := range config.IgnoredConstructs {
		constructs = append(constructs, Construct{
			Name:   fmt.Sprintf("%s %q", ignored.Kind, ignored.Name),
			Class:  classUnsupported,
			Detail: fmt.Sprintf("%s:%d", ignored.Filename, ignored.Line),
		})
	}
	return constructs
}

// needingAdoption counts what stands between this project and native Ptah.
func needingAdoption(report AdoptionReport) int {
	needing := 0
	for _, construct := range report.Constructs {
		if construct.Class != classExact {
			needing++
		}
	}
	return needing
}

func writeAdoptionText(out io.Writer, report AdoptionReport) {
	if report.Env != "" {
		fmt.Fprintf(out, "Environment: %s\n\n", report.Env)
	}
	if len(report.Constructs) == 0 {
		fmt.Fprintln(out, "The project file declares nothing this analysis can classify.")
		return
	}
	for _, class := range []string{classUnsupported, classCompatOnly, classExact} {
		writeAdoptionClass(out, report, class)
	}
	writeDatabaseAdoption(out, report.Database)
	if report.NativeReady {
		fmt.Fprintln(out, "\nNative-ready: every construct means the same in a native Ptah project,")
		fmt.Fprintln(out, "so this file can be operated by ptah as it stands.")
	} else {
		fmt.Fprintf(out, "\nNot native-ready: %d of %d constructs need adoption.\n",
			needingAdoption(report), len(report.Constructs))
	}
	// A separate line rather than a term in the sentence above, because the two
	// verdicts are about different things: that one is about the file, and a
	// file can be adoptable while the database in front of it is not.
	if report.Database != nil && report.Database.Refused {
		fmt.Fprintln(out, "This database cannot be adopted in the state it is in.")
	} else if report.Database != nil && !report.Database.Ready {
		fmt.Fprintf(out, "%d database-state action(s) remain before the writer can be switched.\n",
			report.Database.Actions())
	}
}

// writeAdoptionClass prints one class, and prints nothing for an empty one.
func writeAdoptionClass(out io.Writer, report AdoptionReport, class string) {
	members := make([]Construct, 0, len(report.Constructs))
	for _, construct := range report.Constructs {
		if construct.Class == class {
			members = append(members, construct)
		}
	}
	if len(members) == 0 {
		return
	}
	fmt.Fprintf(out, "%s (%d):\n", class, len(members))
	for _, construct := range members {
		if construct.Detail == "" {
			fmt.Fprintf(out, "  %s\n", construct.Name)
			continue
		}
		fmt.Fprintf(out, "  %-24s %s\n", construct.Name, construct.Detail)
	}
	fmt.Fprintln(out)
}
