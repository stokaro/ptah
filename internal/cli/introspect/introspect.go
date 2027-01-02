// Package introspect implements live database import into annotated Go models.
package introspect

import (
	"cmp"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/dialect/sqlite/sqlitetable"
	"ptah.run/internal/chpolicyexport"
	"ptah.run/internal/chstated"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/convert/goschematogo"
	"ptah.run/internal/invalidindex"
	"ptah.run/internal/pathguard"
	"ptah.run/internal/pgindexstorage"
	"ptah.run/internal/unmodelednote"
)

const (
	dbURLFlag           = "db-url"
	outFlag             = "output"
	packageFlag         = "package"
	perTableFlag        = "per-table"
	singleFileFlag      = "single-file"
	lowercaseFieldsFlag = "lowercase-fields"
	addJSONTagsFlag     = "add-json-tags"
	addDBTagsFlag       = "add-db-tags"
)

type options struct {
	dbURL           string
	outDir          string
	packageName     string
	perTable        bool
	singleFile      bool
	lowercaseFields bool
	addJSONTags     bool
	addDBTags       bool
	schemasRaw      string
	exclude         []string
	connectTimeout  string
}

// NewIntrospectCommand returns the native baseline-import command.
func NewIntrospectCommand() *cobra.Command {
	opts := options{
		packageName:    "models",
		connectTimeout: dbcli.DefaultConnectTimeout.String(),
	}

	cmd := &cobra.Command{
		Use:   "introspect",
		Short: "Generate annotated Go models from a live database",
		Long: `Generate annotated Go models from a live database.

This command reads the current database schema and writes Ptah's Go annotation
source-of-truth representation:

  ptah introspect --db-url postgres://localhost/db --output ./models --package models`,
		Args:          cmdutil.NoPositionalArgs,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return run(cmd, opts)
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&opts.dbURL, dbURLFlag, "", "Database URL to introspect (required)")
	flags.StringVar(&opts.outDir, outFlag, "", "Output directory for generated Go models (required)")
	flags.StringVar(&opts.packageName, packageFlag, "models", "Go package name for generated files")
	flags.BoolVar(&opts.perTable, perTableFlag, false, "Write one Go file per table")
	flags.BoolVar(&opts.singleFile, singleFileFlag, false, "Write all generated annotations to one schema.go file")
	flags.BoolVar(&opts.lowercaseFields, lowercaseFieldsFlag, false, "Generate lowercase struct field names")
	flags.BoolVar(&opts.addJSONTags, addJSONTagsFlag, false, "Add json struct tags using database column names")
	flags.BoolVar(&opts.addDBTags, addDBTagsFlag, false, "Add db struct tags using database column names")
	dbcli.RegisterSchemasFlag(flags, &opts.schemasRaw)
	dbcli.RegisterReadExcludeFlag(cmd, &opts.exclude)
	flags.StringVar(&opts.connectTimeout, dbcli.ConnectTimeoutFlagName, dbcli.DefaultConnectTimeout.String(), "Maximum time to wait while opening the database connection, e.g. 5s or 500ms. Use 0 to disable the timeout.")
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	return cmd
}

func run(cmd *cobra.Command, opts options) error {
	if err := validateOptions(opts); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	outDir, err := pathguard.ResolveCLIPath(opts.outDir)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("invalid output directory: %w", err))
	}
	connectTimeout, err := dbcli.ParseConnectTimeout(opts.connectTimeout)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	schemas, err := dbcli.ParseSchemasForURLs(opts.schemasRaw, opts.dbURL)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}

	connectCtx, cancelConnect := dbcli.ConnectContext(cmd.Context(), connectTimeout)
	conn, err := dbschema.ConnectToDatabase(connectCtx, opts.dbURL)
	cancelConnect()
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("connect to database: %w", err))
	}
	defer dbschema.CloseAndWarn(conn)

	dbSchema, err := dbcli.ReadSchemaExcluding(cmd, conn, schemas, opts.exclude)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("read database schema: %w", err))
	}
	// An object of a kind Ptah does not model is in no file written below.
	unmodelednote.Report(cmd.Context(), cmd.ErrOrStderr(), "the database", dbSchema)
	// The Go files declare every skipping index and refresh schedule, so a
	// read that could not establish them is refused before a file is written
	// ([chstated]). The encoders see only the kinds they declare, which leave
	// the indexes out.
	if err := chstated.Require(dbSchema.FeatureCoverage, "a Go annotation", chstated.Schedules, chstated.Indexes); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// A ClickHouse row policy whose table is gone, or that the read could not
	// describe, has no directive to declare it; each warning says so.
	dbSchema, err = chpolicyexport.Without(cmd.Context(), cmd.ErrOrStderr(), dbSchema)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	chpolicyexport.ReportUndescribed(cmd.Context(), cmd.ErrOrStderr(), dbSchema.FeatureCoverage)
	runtime, err := engineruntime.Resolve(cmd.Context())
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	goSchema, err := dbschematogo.ConvertDBSchemaToGoSchema(cmd.Context(), dbSchema, conn.Info().Dialect, runtime)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("convert database schema: %w", err))
	}
	if err := omitPostgresDeclarations(goSchema, cmd.ErrOrStderr()); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	goSchema, err = withoutVirtualTables(goSchema, cmd.ErrOrStderr())
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	goSchema, err = withPartitionsAsTables(goSchema, dbSchema.Constraints, cmd.ErrOrStderr())
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	invalidindex.ReportDescribed(cmd.ErrOrStderr(), dbSchema)
	goSchema = withoutIndexClauses(goSchema, conn.Info().Dialect, cmd.ErrOrStderr())
	files, err := goschematogo.Render(cmd.Context(), goSchema, goschematogo.Options{
		Annotations:     runtime.Annotations(),
		Runtime:         runtime,
		PackageName:     opts.packageName,
		PerTable:        opts.perTable,
		SingleFile:      opts.singleFile,
		LowercaseFields: opts.lowercaseFields,
		AddJSONTags:     opts.addJSONTags,
		AddDBTags:       opts.addDBTags,
		Dialect:         conn.Info().Dialect,
	})
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := goschematogo.WriteDir(outDir, files); err != nil {
		return cmdutil.Fail(cmd, err)
	}

	fmt.Fprintf(cmd.OutOrStdout(), "Generated %d Go file(s) in %s\n", len(files), outDir)
	fmt.Fprintf(cmd.OutOrStdout(), "Imported %d table(s), %d field(s), %d enum(s)\n", len(goSchema.Tables), len(goSchema.Fields), len(goSchema.Enums))
	return nil
}

// withPartitionsAsTables models each PostgreSQL partition a read found as the table
// it is in the catalog, and names each on w. Go annotations have no syntax for a
// partition. A struct with its columns compares as the table the database holds, and
// a schema built from the models keeps it; a source that declares the partition is
// SQL, and ptah db read writes its statement.
func withPartitionsAsTables(db *schemamodel.Database, constraints []catalog.Constraint, w io.Writer) (*schemamodel.Database, error) {
	// SQL replay omits inherited keys because the server supplies them when it
	// creates a partition. The ordinary table form declares a composite key
	// explicitly, in the order reported by the catalog.
	inheritedKeys := make(map[string][]string)
	for _, constraint := range constraints {
		if constraint.Inherited && strings.EqualFold(constraint.Type, "PRIMARY KEY") {
			columns := constraint.ColumnNamesOrDefault()
			if len(columns) > 1 {
				inheritedKeys[constraint.QualifiedTableName()] = columns
			}
		}
	}

	result := *db
	result.Tables = slices.Clone(db.Tables)
	for i := range result.Tables {
		table := &result.Tables[i]
		member, found, err := pgtable.PartitionMemberOf(table.Facets)
		if err != nil {
			return nil, fmt.Errorf("table %q: %w", table.QualifiedName(), err)
		}
		if !found {
			continue
		}
		table.Facets = table.Facets.Without(pgtable.PartitionMemberKind)
		if len(table.PrimaryKey) == 0 {
			table.PrimaryKey = slices.Clone(inheritedKeys[table.QualifiedName()])
		}
		fmt.Fprintf(w, "note: %q is a PostgreSQL partition of %q, which Go annotations cannot declare,"+
			" so the models describe it as an ordinary table; ptah db read writes its CREATE TABLE ... PARTITION OF statement\n",
			table.QualifiedName(), member.Parent)
	}
	return &result, nil
}

// withoutIndexClauses leaves out what a Go annotation has no attribute for in an
// index of the PostgreSQL family, and names it on w: the collation of a key,
// the HASH or ASC of a YugabyteDB key, and a storage parameter such as
// fillfactor. An index read from the annotations says that its source cannot
// state them ([schemamodel.IndexUnstated]), so a comparison with this database
// leaves the index as it is, and an index a new database is given has none of
// them. pages_per_range is one the comparison holds every source to, so an
// index with it is refused where the files are written.
func withoutIndexClauses(db *schemamodel.Database, dialect string, w io.Writer) *schemamodel.Database {
	described, _ := platform.Lookup(dialect)
	if !described.Grammar.Indexes.KeyClauses {
		return db
	}
	result := *db
	result.Indexes = slices.Clone(db.Indexes)
	for i, index := range result.Indexes {
		index = index.Clone()
		var left []string
		for position, part := range index.Parts {
			key := cmp.Or(part.Name, part.Expr)
			if part.Collation != "" {
				left = append(left, "the collation "+part.Collation+" of the key "+key)
			}
			if part.Sharding != "" && !part.Desc {
				left = append(left, "the "+part.Sharding+" sharding of the key "+key)
			}
			index.Parts[position].Collation, index.Parts[position].Sharding = "", ""
		}
		for _, name := range slices.Sorted(maps.Keys(index.StorageParams)) {
			if !pgindexstorage.HasCompatibleSlot(name) {
				left = append(left, "the storage parameter "+name)
				delete(index.StorageParams, name)
			}
		}
		result.Indexes[i] = index
		if len(left) == 0 {
			continue
		}
		fmt.Fprintf(w, "note: index %q has %s, which Go annotations cannot declare, so the models leave it out;"+
			" a comparison with this database leaves the index as it is, and a new database gets it without;"+
			" ptah db read writes its CREATE INDEX statement\n", index.Name, strings.Join(left, ", "))
	}
	return &result
}

func validateOptions(opts options) error {
	if strings.TrimSpace(opts.dbURL) == "" {
		return fmt.Errorf("--db-url is required")
	}
	if strings.TrimSpace(opts.outDir) == "" {
		return fmt.Errorf("--output is required")
	}
	if strings.TrimSpace(opts.packageName) == "" {
		return fmt.Errorf("--package is required")
	}
	if opts.singleFile && opts.perTable {
		return fmt.Errorf("--single-file and --per-table are mutually exclusive")
	}
	return nil
}

// withoutVirtualTables leaves out the SQLite virtual tables a read found, and
// names each on w. Go annotations have no syntax for one, and a struct for it
// would declare an ordinary table with no columns, which is a different object
// that cannot even be created. Left out, it is what a schema built from the
// models leaves in place: the source makes no claim about virtual tables.
func withoutVirtualTables(db *schemamodel.Database, w io.Writer) (*schemamodel.Database, error) {
	result := *db
	result.Tables = make([]schemamodel.Table, 0, len(db.Tables))
	for _, table := range db.Tables {
		declared, virtual, err := sqlitetable.VirtualOf(table.Facets)
		if err != nil {
			return nil, fmt.Errorf("table %q: %w", table.QualifiedName(), err)
		}
		if !virtual {
			result.Tables = append(result.Tables, table)
			continue
		}
		fmt.Fprintf(w, "note: %q is a SQLite virtual table (module %s), which Go annotations cannot declare,"+
			" so the models leave it out and a schema built from them leaves it in place;"+
			" ptah db read writes its CREATE VIRTUAL TABLE statement\n", table.QualifiedName(), declared.Module)
	}
	return &result, nil
}
