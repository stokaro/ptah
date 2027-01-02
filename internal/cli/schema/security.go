package schema

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/internal/outputformat"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/flagvalue"
	"ptah.run/internal/jsonreport"
	"ptah.run/internal/readscope"
	"ptah.run/internal/schemasecurity"
	"ptah.run/internal/unreadviews"
)

const (
	securityDBURLFlag  = "db-url"
	securitySchemaFlag = "schemas"
	securityFormatFlag = "format"
	securityFailOnFlag = "fail-on"
	// securityRoleUsageFlag names the file carrying the usage signal ROL01
	// needs. Collection is deliberately outside Ptah: no catalog records which
	// roles read which objects, so the observation comes from whatever did see
	// it -- pg_stat_statements, an audit stream, a proxy log
	// (stokaro/ptah#1961).
	securityRoleUsageFlag = "role-usage"
	// securityReachWarnFlag and securityReachErrorFlag are the thresholds of
	// roles/read-reach and roles/write-reach, as a percentage of the relations
	// a role may reach before the finding is a warning or an error.
	securityReachWarnFlag  = "reach-warn"
	securityReachErrorFlag = "reach-error"
)

// The three thresholds `ptah lint` already spells, so one operator's CI script
// does not need two vocabularies for the same idea.
const (
	securityFailOnError = "error"
	securityFailOnAny   = "any"
	securityFailOnNone  = "none"
)

type schemaSecurityOptions struct {
	connectTimeout string
	dbURL          string
	schemas        string
	format         string
	failOn         string
	roleUsage      string
	reachWarn      int
	reachErr       int
}

// NewSchemaSecurityCommand returns the native `schema security` command.
func NewSchemaSecurityCommand() *cobra.Command {
	return newSchemaSecurityCommand()
}

// newSchemaSecurityCommand implements `schema security`.
//
// # Why this is a verb rather than a lint rule
//
// Every analyzer in migration/lint runs over the statements a migration
// produces and answers "is this change safe". These rules run over the schema
// itself and answer "is this state safe": who holds which privilege, which
// tables are reachable with no row-level policy, which routines run as their
// owner. Different input, different question (stokaro/ptah#1035).
//
// # Local, and no account
//
// It connects to the database the operator names and to nothing else. There is
// no service, no upload and no account, so the findings can be read on a
// database that may never be reachable from the internet.
func newSchemaSecurityCommand() *cobra.Command {
	opts := schemaSecurityOptions{}
	cmd := &cobra.Command{
		Use:   "security",
		Short: "Report security findings over a live schema's roles, grants and policies",
		Long: `Read a live database and report security findings over what it declares:
privileges granted to PUBLIC, tables reachable with no row-level security, and
routines that run with their owner's privileges.

Each finding carries a code, a severity, the object it attaches to, the values
its suggestion names, and the suggestion itself. Severities are the ones the
rest of Ptah speaks: info reports and never blocks, warning asks for review,
error blocks.

A rule that cannot be answered on this target does not silently pass. It is
listed as skipped with its reason, because a rule that did not run is
indistinguishable from one that found nothing, and the difference is what makes
a clean report worth having.

ROL01 -- a role holding privileges on objects it never uses -- cannot be
answered from a catalog: a privilege is not use, and no engine Ptah reads
records which roles read which objects. Supply --role-usage with a JSON file of
observations to run it:

  [{"role": "reporting", "kind": "table", "name": "orders"}]

Without the flag ROL01 is reported as skipped rather than passing quietly. An
empty list is a different answer from no file at all: it says the window was
observed and nothing used anything, so every grant in it is unused.

roles/read-reach and roles/write-reach measure how many of the database's
tables, views and materialized views a role can read, or change the rows of,
as a share of all of them. A role reaches a relation through its own grants,
grants to PUBLIC, the roles it can use through membership (inherited or
switched to), ownership, a grant on the whole schema, superuser, membership in
pg_read_all_data or pg_write_all_data, and privileges granted on every
database. More than --reach-warn percent (50 unless set) is a warning, and
more than --reach-error percent an error. --reach-error is 100 unless set, so
a reach is never an error by default: the owner of every table reaches all of
them, which is how most applications that run their own migrations are
deployed. Set it, for example to 75, to fail on broad reach. The rules run
on PostgreSQL, MySQL and MariaDB, and report themselves skipped where the
read does not establish the access no object grant states.

The analysis is local: it reads the database named by --db-url and contacts
nothing else. It also reads only what Ptah models, so a clean report means
"nothing here matched a rule", never "this database is secure".`,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runSchemaSecurity(cmd, opts)
		},
	}
	flags := cmd.Flags()
	dbcli.RegisterConnectTimeoutFlag(flags, &opts.connectTimeout)
	flags.StringVar(&opts.dbURL, securityDBURLFlag, "",
		"Database URL to analyze (required). Example: postgres://localhost:5432/dbname")
	flags.StringVar(&opts.schemas, securitySchemaFlag, "",
		"Comma-separated schemas to analyze: PostgreSQL-family schemas, or YDB directories relative to the "+
			"database root. Empty uses the connection default, and on YDB every directory. "+dbcli.SchemasURLLimit+dbcli.SchemasQuoting)
	dbcli.RefuseEmptySchemasEnv(flags, securitySchemaFlag, dbcli.ConnectionDefaultSchemas)
	outputformat.Register(flags, &opts.format, "table", "Output format: table or json")
	flags.StringVar(&opts.failOn, securityFailOnFlag, securityFailOnError,
		"Failure threshold controlling the exit code: error, any or none")
	flags.StringVar(&opts.roleUsage, securityRoleUsageFlag, "",
		"JSON file of observed role-object usage, which ROL01 needs. Omitted, ROL01 reports itself skipped.")
	flags.IntVar(&opts.reachWarn, securityReachWarnFlag, schemasecurity.DefaultReachWarnPercent,
		"Percent of the relations a role may read or write before roles/read-reach and roles/write-reach warn")
	flags.IntVar(&opts.reachErr, securityReachErrorFlag, schemasecurity.DefaultReachErrorPercent,
		"Percent of the relations a role may read or write before roles/read-reach and roles/write-reach "+
			"report an error. 100 never reports one.")
	cmd.SetFlagErrorFunc(cmdutil.FlagErrorFunc)
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	return cmd
}

func runSchemaSecurity(cmd *cobra.Command, opts schemaSecurityOptions) error {
	if opts.dbURL == "" {
		return cmdutil.Fail(cmd, fmt.Errorf("--%s is required", securityDBURLFlag))
	}
	format, err := flagvalue.OneOf(securityFormatFlag, opts.format, "table", "json")
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	opts.format = format
	if opts.failOn, err = readSecurityFailOn(opts.failOn); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := validateReachThresholds(opts.reachWarn, opts.reachErr); err != nil {
		return cmdutil.Fail(cmd, err)
	}

	// Read before connecting: a malformed usage file should fail before the
	// command opens a database connection to analyze.
	usage, err := readRoleUsage(opts.roleUsage)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	schemas, err := dbcli.ParseSchemasForURLs(opts.schemas, opts.dbURL)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}

	timeout, err := dbcli.ParseConnectTimeout(opts.connectTimeout)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	connectCtx, cancel := dbcli.ConnectContext(cmd.Context(), timeout)
	conn, err := dbschema.ConnectToDatabase(connectCtx, opts.dbURL)
	cancel()
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("connect to --%s: %w", securityDBURLFlag, err))
	}
	defer func() { _ = conn.Close() }()
	live, err := dbschema.ReadSchemaWithSchemasContext(readscope.Report(cmd.Context()), conn, schemas)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("read schema: %w", err))
	}
	if err := refuseUnreadPrincipals(live); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// The report only reads and writes nothing derived from the database, so a
	// view the read holds no definition of is noted rather than refused, and
	// the note says what the findings lack for it: the body. The grants on the
	// view are read from the catalog, so the rules over them still run.
	live = unreadviews.ReportedWith(cmd.ErrOrStderr(), live, "whose body this report does not analyze")
	// The connection's own set rather than the dialect default: it is what the
	// session resolved, so a rule gated on a capability this server refines is
	// gated on what this server answered (stokaro/ptah#1230).
	runtime, err := engineruntime.Resolve(cmd.Context())
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	live = withUndescribedHolders(live)
	database, err := dbschematogo.ConvertDBSchemaToGoSchema(cmd.Context(), live, conn.Info().Dialect, runtime)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("convert database schema: %w", err))
	}
	database.Grants = withUndescribedGrants(database.Grants, live)
	report := schemasecurity.Analyze(
		database,
		schemasecurity.Options{
			Capabilities: conn.Info().Capabilities,
			// Non-nil even when the server has no memberships: this caller DID
			// read them, and the rules that need them must run rather than
			// report themselves skipped (stokaro/ptah#1950).
			RoleMemberships: roleMemberships(live),
			ObjectOwners:    objectOwners(live),
			OwnerRevokes:    ownerRevokes(live),
			RoleObjectUsage: usage,
			Reach:           schemasecurity.ReachFromCatalog(withoutWildcards(live), conn.Info().Schema, opts.reachWarn, opts.reachErr),
			DatabasePath:    live.DatabasePath,
			PublicIsRole:    live.PublicIsRole,
			DefaultSchema:   defaultSchema(conn.Info().Dialect),
		},
	)

	if err := writeSecurityReport(cmd.OutOrStdout(), opts.format, report); err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("write report: %w", err))
	}
	if securityReportFails(report, opts.failOn) {
		return exitcode.New(1, fmt.Errorf("security findings at or above --%s=%s",
			securityFailOnFlag, opts.failOn))
	}
	return nil
}

// defaultSchema is the schema an unqualified name resolves to on dialect,
// as its descriptor states it, or empty for a dialect with none.
func defaultSchema(dialect string) string {
	described, _ := platform.Lookup(dialect)
	return described.DefaultSchema
}

// refuseUnreadPrincipals refuses an analysis of a database whose roles the
// read did not describe. A connection that may describe the tables but not
// the roles sees no principal, and every rule about roles would answer over an
// empty set and report a clean access model nobody saw.
//
// The reader decides, on every engine: it records roles as not described when
// the server refuses their catalog, as YDB does for .sys/auth_*, MySQL for
// mysql.user, ClickHouse for system.roles and Oracle for its role views, and
// as a provider's read does when it leaves roles uninspected.
func refuseUnreadPrincipals(live *catalog.Database) error {
	for _, kind := range []coverage.Kind{coverage.RoleMembership, coverage.ObjectOwner} {
		if _, limited := live.NotDescribed.Limit(kind); limited {
			return fmt.Errorf("the read did not inspect %s; a security report needs complete access metadata", kind)
		}
	}
	if _, limited := live.NotDescribed.Limit(coverage.Role); limited {
		return errors.New("the analysis reads the database's roles, and this connection may not read them, " +
			"so a report would describe an access model nobody saw; connect as a user that may read the roles")
	}
	return nil
}

// roleMemberships carries the live role graph into the analysis.
//
// The conversion to a desired-state schema drops it, because Ptah does not
// model membership as a desired state -- it is a property of the cluster's role
// graph, and the analyzer takes it as its own input for exactly that reason.
func roleMemberships(live *catalog.Database) []schemasecurity.RoleMembership {
	memberships := make([]schemasecurity.RoleMembership, 0, len(live.RoleMemberships))
	for _, membership := range live.RoleMemberships {
		memberships = append(memberships, schemasecurity.RoleMembership{
			Role:        membership.Role,
			Member:      membership.Member,
			AdminOption: membership.AdminOption,
		})
	}
	return memberships
}

// objectOwners carries who owns what into the analysis, with the owner's login
// flag as the catalog reported it. An unknown flag stays unknown: OWN01 names
// that owner as not checked, and the rest of the report still runs.
// ownerRevokes reads the privileges each object's owner revoked from itself out
// of the grants the read reports, which OWN02 checks.
func ownerRevokes(live *catalog.Database) []schemasecurity.OwnerRevoke {
	revokes := make([]schemasecurity.OwnerRevoke, 0)
	for _, grant := range live.Grants {
		if !grant.OwnerRevoked() {
			continue
		}
		revokes = append(revokes, schemasecurity.OwnerRevoke{Kind: strings.ToLower(grant.ObjectType), Name: grant.QualifiedTarget(),
			Owner: grant.Role, Privilege: grant.Privilege})
	}
	return revokes
}

func objectOwners(live *catalog.Database) []schemasecurity.ObjectOwner {
	owners := make([]schemasecurity.ObjectOwner, 0, len(live.ObjectOwners))
	for _, owner := range live.ObjectOwners {
		owners = append(owners, schemasecurity.ObjectOwner{
			Kind:          owner.Kind,
			Name:          owner.Name,
			Owner:         owner.Owner,
			OwnerCanLogin: owner.OwnerCanLogin,
		})
	}
	return owners
}

// validateReachThresholds refuses a threshold outside 0 to 100, and a warning
// threshold above the error one, which would make every warning an error and
// is more likely a swapped pair than a policy.
func validateReachThresholds(warn, failAt int) error {
	for _, threshold := range []struct {
		flag  string
		value int
	}{{securityReachWarnFlag, warn}, {securityReachErrorFlag, failAt}} {
		if threshold.value < 0 || threshold.value > 100 {
			return fmt.Errorf("--%s must be a percentage from 0 to 100, got %d", threshold.flag, threshold.value)
		}
	}
	if warn > failAt {
		return fmt.Errorf("--%s (%d) is above --%s (%d)", securityReachWarnFlag, warn, securityReachErrorFlag, failAt)
	}
	return nil
}

// readSecurityFailOn rejects a threshold nothing understands, rather than
// treating it as the default and gating on something the operator did not ask
// for.
func readSecurityFailOn(failOn string) (string, error) {
	return flagvalue.OneOf(securityFailOnFlag, failOn, securityFailOnError, securityFailOnAny, securityFailOnNone)
}

// securityReportFails applies the threshold.
//
// No rule in this release is error-severity, so the default threshold reports
// and does not fail. That is deliberate rather than an oversight: the default
// is the one `ptah lint` uses, so a script that gates on errors gates the same
// way here the day a rule earns that severity.
func securityReportFails(report schemasecurity.Report, failOn string) bool {
	switch failOn {
	case securityFailOnAny:
		return len(report.Findings) > 0
	case securityFailOnError:
		return report.Summary.Error > 0
	default:
		return false
	}
}

// securityHeader names the JSON report and the version of its contract.
var securityHeader = jsonreport.Header{ContractVersion: 1, Command: "schema security"}

func writeSecurityReport(w io.Writer, format string, report schemasecurity.Report) error {
	if format == "json" {
		encoder := json.NewEncoder(w)
		encoder.SetIndent("", "  ")
		return encoder.Encode(struct {
			jsonreport.Header
			schemasecurity.Report
		}{securityHeader, report})
	}
	return writeSecurityTable(w, report)
}

func writeSecurityTable(w io.Writer, report schemasecurity.Report) error {
	if err := writeSecurityFindings(w, report); err != nil {
		return err
	}
	return writeSecuritySkipped(w, report)
}

// writeSecurityFindings prints the findings, or says there were none.
func writeSecurityFindings(w io.Writer, report schemasecurity.Report) error {
	if len(report.Findings) == 0 {
		_, err := fmt.Fprintln(w, "No security findings.")
		return err
	}
	table := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "CODE\tSEVERITY\tOBJECT\tFINDING"); err != nil {
		return err
	}
	for _, finding := range report.Findings {
		if _, err := fmt.Fprintf(table, "%s\t%s\t%s %s\t%s\n",
			finding.Code, finding.Severity, finding.Subject.Kind, finding.Subject.Name,
			finding.Message); err != nil {
			return err
		}
	}
	if err := table.Flush(); err != nil {
		return err
	}
	// The suggestion is a sentence, and a sentence in a column wraps into the
	// column and stops being readable, so it goes under the table with its
	// code.
	if _, err := fmt.Fprintln(w, "\nSuggested:"); err != nil {
		return err
	}
	for _, finding := range report.Findings {
		if _, err := fmt.Fprintf(w, "  %s %s: %s\n",
			finding.Code, finding.Subject.Name, finding.Suggestion); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintf(w, "\n%d error, %d warning, %d info\n",
		report.Summary.Error, report.Summary.Warning, report.Summary.Info)
	return err
}

// writeSecuritySkipped names the rules that did not run, so a clean report is
// distinguishable from an unasked question.
func writeSecuritySkipped(w io.Writer, report schemasecurity.Report) error {
	if len(report.SkippedRules) == 0 {
		return nil
	}
	if _, err := fmt.Fprintln(w, "\nNot checked here:"); err != nil {
		return err
	}
	for _, skipped := range report.SkippedRules {
		if _, err := fmt.Fprintf(w, "  %s: %s\n", skipped.Code, skipped.Reason); err != nil {
			return err
		}
	}
	return nil
}

// readRoleUsage reads the observations ROL01 runs over, or nil when no file was
// named.
//
// nil and an empty slice are deliberately different returns: no file means the
// caller collected nothing and ROL01 must report itself skipped, while a file
// holding `[]` means the caller observed a window in which nothing was used,
// and every grant in it is then unused. Collapsing them would make the rule
// either permanently silent or permanently wrong.
func readRoleUsage(path string) ([]schemasecurity.RoleObjectUsage, error) {
	if strings.TrimSpace(path) == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path) // #nosec G304 -- the operator named this file
	if err != nil {
		return nil, fmt.Errorf("read --%s: %w", securityRoleUsageFlag, err)
	}
	usage := make([]schemasecurity.RoleObjectUsage, 0)
	if err := json.Unmarshal(data, &usage); err != nil {
		return nil, fmt.Errorf("read --%s: %w", securityRoleUsageFlag, err)
	}
	for index, observation := range usage {
		if strings.TrimSpace(observation.Role) == "" || strings.TrimSpace(observation.Name) == "" {
			return nil, fmt.Errorf(
				"read --%s: observation %d has no role or no name, so it names no use",
				securityRoleUsageFlag, index)
		}
	}
	return usage, nil
}
