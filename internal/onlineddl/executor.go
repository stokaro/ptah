package onlineddl

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"ptah.run/catalog"
	"ptah.run/core/dataext"
	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/execpolicy"
	"ptah.run/internal/mysqlstored"
	"ptah.run/internal/ptahdirective"
)

// DirectiveTool is the per-migration directive key selecting the online-DDL
// tool, written as `-- +ptah online_ddl_tool=ghost` in a migration file.
const DirectiveTool = ptahdirective.DirectiveTool

// DirectiveFallback is the per-migration directive key selecting the fallback
// policy, written as `-- +ptah online_ddl_fallback=error`.
const DirectiveFallback = ptahdirective.DirectiveFallback

// DirectiveNone is the DirectiveTool value that opts a migration out of
// automatic threshold routing.
const DirectiveNone = "none"

// Tool binary names on PATH.
const (
	ghostBinary = "gh-ost"
	ptoscBinary = "pt-online-schema-change"
)

// Conn is the slice of dbschema.DatabaseConnection the executor consumes,
// narrow so tests can fake it.
type Conn interface {
	Info() catalog.ServerInfo
	QueryRowContext(ctx context.Context, query string, args ...any) dataext.Row
}

// CommandRunner executes an external tool invocation.
type CommandRunner func(ctx context.Context, binary string, args []string) error

type toolInvocation struct {
	args    []string
	cleanup func() error
}

type toolRoute struct {
	tool     string
	fallback string
}

// Executor routes ALTER TABLE migration statements through an online-DDL
// tool. It implements migrator.StatementInterceptor.
type Executor struct {
	cfg    Config
	dryRun bool
	logger *slog.Logger

	// Swappable seams for tests.
	run      CommandRunner
	lookPath func(file string) (string, error)
	rowCount func(ctx context.Context, conn Conn, schema, table string) (int64, error)
}

// New creates an executor for the given configuration. A zero Config is
// valid: automatic routing stays off, per-migration directives keep working.
func New(cfg Config) *Executor {
	return &Executor{
		cfg:      cfg,
		logger:   slog.Default(),
		run:      commandRunner(os.Stdout, os.Stderr),
		lookPath: exec.LookPath,
		rowCount: tableRows,
	}
}

// WithLogger returns a copy of the executor using the given logger.
func (e *Executor) WithLogger(logger *slog.Logger) *Executor {
	tmp := *e
	tmp.logger = logger
	return &tmp
}

// WithDryRun returns a copy of the executor that logs the tool invocation it
// would perform instead of running it (the statement still counts as
// handled, mirroring the writer's dry-run treatment of plain statements).
func (e *Executor) WithDryRun(dryRun bool) *Executor {
	tmp := *e
	tmp.dryRun = dryRun
	return &tmp
}

// ValidateDirectives implements migrator.StatementInterceptor: it rejects
// unknown online-DDL directive values before any statement runs, so a typo
// fails the migration cleanly instead of aborting midway (after earlier,
// implicitly committed DDL) when the first ALTER is reached.
func (e *Executor) ValidateDirectives(directives map[string]string) error {
	if tool, ok := directives[DirectiveTool]; ok {
		switch tool {
		case ToolGhost, ToolPTOSC, DirectiveNone:
		default:
			return fmt.Errorf("unknown %s directive value %q: expected %s, %s or %s",
				DirectiveTool, tool, ToolGhost, ToolPTOSC, DirectiveNone)
		}
	}
	if fallback, ok := directives[DirectiveFallback]; ok {
		if err := validateFallbackDirective(fallback); err != nil {
			return err
		}
	}
	return nil
}

// ExecuteStatement implements migrator.StatementInterceptor: it returns
// handled=true when the statement was routed through (or, in dry-run mode,
// attributed to) an online-DDL tool, and handled=false when the migrator
// should execute the statement itself — including every fallback path.
func (e *Executor) ExecuteStatement(ctx context.Context, conn *dbschema.DatabaseConnection, stmt string, directives map[string]string) (bool, error) {
	return e.executeStatement(ctx, conn, stmt, directives)
}

// ClaimsStatement implements migrator.StatementClaimer: it reports whether this
// executor could take the statement over, without running anything and without
// asking the server.
//
// It answers the three questions [Executor.executeStatement] answers before it
// touches the database -- a directive that switches routing off, a dialect
// outside the MySQL family, and a statement that is not an ALTER TABLE -- and
// then whether anything would route at all. It stops short of the row
// threshold, which is a query: a caller asking "would you act?" before a
// migration runs gets a yes wherever routing is configured and the statement is
// eligible, which is conservative in the direction that matters.
//
// The questions are not restated here. Sharing the head of the decision is what
// keeps this answer from drifting away from what the executor does
// (stokaro/ptah#3359).
func (e *Executor) ClaimsStatement(conn *dbschema.DatabaseConnection, stmt string, directives map[string]string) bool {
	return e.claimsStatement(conn, stmt, directives)
}

func (e *Executor) claimsStatement(conn Conn, stmt string, directives map[string]string) bool {
	if _, eligible, err := e.eligibleTarget(conn, stmt, directives); !eligible && err == nil {
		return false
	}
	if _, configured := directives[DirectiveTool]; configured {
		return true
	}
	return e.cfg.Enabled()
}

// eligibleTarget answers the part of the routing decision that needs neither
// the server nor a tool on PATH: whether this statement is one an online-DDL
// tool could be asked to run at all.
func (e *Executor) eligibleTarget(conn Conn, stmt string, directives map[string]string) (AlterTarget, bool, error) {
	directiveTool, hasDirective := directives[DirectiveTool]
	if hasDirective && directiveTool == DirectiveNone {
		return AlterTarget{}, false, nil
	}

	info := conn.Info()
	if info.Dialect != "mysql" && info.Dialect != "mariadb" {
		if hasDirective {
			e.logger.Warn("online_ddl_tool directive ignored: online-DDL tools support only the MySQL family",
				"dialect", info.Dialect)
		}
		return AlterTarget{}, false, nil
	}

	target, alter := alterTable(stmt, info.Dialect)
	if hasDirective && alter && target.Table == "" {
		return AlterTarget{}, false, fmt.Errorf("cannot read the ALTER TABLE target and clause for %s", DirectiveTool)
	}
	return target, target.Table != "", nil
}

func (e *Executor) executeStatement(ctx context.Context, conn Conn, stmt string, directives map[string]string) (bool, error) {
	target, ok, err := e.eligibleTarget(conn, stmt, directives)
	if !ok {
		return false, err
	}

	route, err := e.pickTool(ctx, conn, target, directives)
	if err != nil || route.tool == "" {
		return false, err
	}
	if route.tool == ToolGhost {
		if err := validateGhostAlter(conn.Info(), target); err != nil {
			return false, err
		}
	}

	if err := authorizeArgs(ctx, route.tool, e.cfg.Args); err != nil {
		return false, err
	}
	binary := binaryFor(route.tool)
	if _, err := e.lookPath(binary); err != nil {
		// Not just ErrNotFound: a non-executable binary or a permission
		// error also lands here, so surface the underlying cause.
		if route.fallback == FallbackError {
			return false, fmt.Errorf("online-DDL tool %s unavailable for table %s: %w; no ALTER TABLE was applied",
				binary, target.Table, err)
		}
		e.logger.Warn("online-DDL tool unavailable on PATH; falling back to a plain ALTER TABLE",
			"tool", route.tool, "binary", binary, "table", target.Table, "error", err)
		return false, nil
	}

	dsn, err := ParseDatabaseURL(conn.Info().URL)
	if err != nil {
		return false, fmt.Errorf("cannot build %s invocation: %w", binary, err)
	}
	if target.Schema != "" {
		dsn.Database = target.Schema
	}

	if warning, refusal := tlsRefusal(route.tool, dsn.TLS); refusal != nil {
		if !e.plainAsked(route.fallback, directives) {
			return false, fmt.Errorf("cannot build %s invocation: %w; no ALTER TABLE was applied", binary, refusal)
		}
		e.logger.Warn(warning, "tool", route.tool, "table", target.Table)
		return false, nil
	}

	if e.dryRun {
		if err := validateToolInvocation(route.tool, dsn, target); err != nil {
			return false, fmt.Errorf("cannot build %s invocation: %w", binary, err)
		}
		e.logger.Info("DRY RUN: would run online-DDL tool",
			"tool", binary, "table", target.Table, "alter", dburldisplay.PlannedStatement(ctx, target.Clause))
		return true, nil
	}

	invocation, err := buildArgs(route.tool, dsn, target, e.cfg.Args)
	if err != nil {
		return false, fmt.Errorf("cannot build %s invocation: %w", binary, err)
	}
	if invocation.cleanup != nil {
		defer func() {
			if err := invocation.cleanup(); err != nil {
				e.logger.Warn("failed to remove online-DDL credential file",
					"tool", binary, "table", target.Table, "error", err)
			}
		}()
	}
	e.logger.Info("Running online-DDL tool", "tool", binary, "table", target.Table, "alter", target.Clause)
	if err := e.run(ctx, binary, invocation.args); err != nil {
		return false, toolFailure(ctx, binary, target.Table, err)
	}
	e.logger.Info("Online-DDL tool finished", "tool", binary, "table", target.Table)
	return true, nil
}

// pickTool decides which tool (if any) handles the statement: an explicit
// directive wins; otherwise the configured tool applies when the table's
// estimated row count reaches the threshold. Empty tool means "not routed".
func (e *Executor) pickTool(ctx context.Context, conn Conn, target AlterTarget, directives map[string]string) (toolRoute, error) {
	if directiveTool, ok := directives[DirectiveTool]; ok {
		if directiveTool != ToolGhost && directiveTool != ToolPTOSC {
			return toolRoute{}, fmt.Errorf("unknown %s directive value %q: expected %s, %s or %s",
				DirectiveTool, directiveTool, ToolGhost, ToolPTOSC, DirectiveNone)
		}
		fallback, err := e.fallbackPolicy(directives, FallbackError)
		if err != nil {
			return toolRoute{}, err
		}
		return toolRoute{tool: directiveTool, fallback: fallback}, nil
	}

	if !e.cfg.Enabled() {
		return toolRoute{}, nil
	}
	fallback, err := e.fallbackPolicy(directives, FallbackPlain)
	if err != nil {
		return toolRoute{}, err
	}
	rows, err := e.rowCount(ctx, conn, target.Schema, target.Table)
	if err != nil {
		if fallback == FallbackError {
			return toolRoute{}, fmt.Errorf("online-DDL row-count check failed for table %s: %w; no ALTER TABLE was applied",
				target.Table, err)
		}
		e.logger.Warn("online-DDL row-count check failed; executing a plain ALTER TABLE",
			"table", target.Table, "error", err)
		return toolRoute{}, nil
	}
	if rows < e.cfg.ThresholdRows {
		e.logger.Info("Using a plain ALTER TABLE because the row count is below the online-DDL threshold",
			"table", target.Table, "rows", rows, "threshold", e.cfg.ThresholdRows, "tool", e.cfg.Tool)
		return toolRoute{}, nil
	}
	e.logger.Info("Routing ALTER TABLE through the online-DDL tool: table exceeds the row threshold",
		"table", target.Table, "rows", rows, "threshold", e.cfg.ThresholdRows, "tool", e.cfg.Tool)
	return toolRoute{tool: e.cfg.Tool, fallback: fallback}, nil
}

func (e *Executor) fallbackPolicy(directives map[string]string, defaultPolicy string) (string, error) {
	if fallback, ok := directives[DirectiveFallback]; ok {
		if err := validateFallbackDirective(fallback); err != nil {
			return "", err
		}
		return fallback, nil
	}
	if e.cfg.Fallback != "" {
		if err := validateConfigFallback(e.cfg.Fallback); err != nil {
			return "", err
		}
		return e.cfg.Fallback, nil
	}
	return defaultPolicy, nil
}

// plainAsked reports that policy lets a plain ALTER TABLE run because the
// directive or the configuration says so. The default of threshold routing is
// plain too, and there nobody asked for it: whoever set the threshold keeps a
// plain ALTER TABLE away from a large table.
func (e *Executor) plainAsked(policy string, directives map[string]string) bool {
	_, directive := directives[DirectiveFallback]
	return policy == FallbackPlain && (directive || e.cfg.Fallback != "")
}

func validateFallbackDirective(value string) error {
	switch value {
	case FallbackError, FallbackPlain:
		return nil
	default:
		return fmt.Errorf("unknown %s directive value %q: expected %s or %s",
			DirectiveFallback, value, FallbackError, FallbackPlain)
	}
}

func validateConfigFallback(value string) error {
	switch value {
	case FallbackError, FallbackPlain:
		return nil
	default:
		return fmt.Errorf("unknown online_ddl fallback %q: expected %s or %s", value, FallbackError, FallbackPlain)
	}
}

// AuthorizeConfig checks project-supplied tool arguments before any
// migration runs. A directive may select a different tool later.
func AuthorizeConfig(ctx context.Context, cfg Config) error {
	return authorizeArgs(ctx, cfg.Tool, cfg.Args)
}

func authorizeArgs(ctx context.Context, tool string, args []string) error {
	if len(args) == 0 {
		return nil
	}
	var program []string
	if tool != "" {
		program = []string{binaryFor(tool)}
	}
	return execpolicy.Authorize(ctx, "ptah.yaml online_ddl.args", program)
}

// binaryFor maps a canonical tool name to its binary on PATH.
func binaryFor(tool string) string {
	if tool == ToolPTOSC {
		return ptoscBinary
	}
	return ghostBinary
}

// buildArgs assembles the tool invocation. User-configured args go before
// the final --execute so they can never be overridden by it.
func buildArgs(tool string, dsn DSN, target AlterTarget, extra []string) (toolInvocation, error) {
	switch tool {
	case ToolPTOSC:
		return buildPTOSCArgs(dsn, target, extra)
	default: // ToolGhost
		return buildGhostArgs(dsn, target, extra)
	}
}

func buildGhostArgs(dsn DSN, target AlterTarget, extra []string) (toolInvocation, error) {
	// gh-ost takes each endpoint as its own --flag=value argv element, so
	// values are passed literally with no delimiter to escape.
	args := []string{
		"--host=" + dsn.Host,
		"--port=" + dsn.Port,
		"--user=" + dsn.User,
		"--database=" + dsn.Database,
		"--table=" + target.Table,
		"--alter=" + target.Clause,
	}
	args = append(args, ghostTLSArgs(dsn)...)
	cleanup, err := maybeAppendGhostCredential(&args, dsn, extra)
	if err != nil {
		return toolInvocation{}, err
	}
	args = append(args, extra...)
	return toolInvocation{args: append(args, "--execute"), cleanup: cleanup}, nil
}

// ghostTLSArgs hands gh-ost the TLS the database URL demands, where tlsRefusal
// did not refuse it. With --ssl gh-ost refuses a server without TLS and verifies
// the certificate and the host name, against the system's authorities or those
// of --ssl-ca, as Ptah's own connection does.
func ghostTLSArgs(dsn DSN) []string {
	switch {
	case dsn.TLS == atlasurl.MySQLTLSOptional:
		return nil
	case dsn.TLS == atlasurl.MySQLTLSEncrypted:
		return []string{"--ssl", "--ssl-allow-insecure"}
	case dsn.CAFile != "":
		return []string{"--ssl", "--ssl-ca=" + dsn.CAFile}
	default:
		return []string{"--ssl"}
	}
}

func maybeAppendGhostCredential(args *[]string, dsn DSN, extra []string) (func() error, error) {
	if dsn.Password == "" || ghostArgsCarryCredentials(extra) {
		return nil, nil
	}
	path, cleanup, err := createMySQLDefaultsFile(dsn)
	if err != nil {
		return nil, err
	}
	*args = append(*args, "--conf="+path)
	return cleanup, nil
}

// buildPTOSCArgs assembles the pt-online-schema-change invocation. Its DSN is
// a single comma-delimited argv element (h=,P=,u=,D=,t=[,F=]) that Percona's
// DSN parser splits on literal commas with no un-escaping, so a comma in any
// endpoint would silently smuggle extra DSN keys (host redirect, F= defaults
// file). Rather than emit a corrupt or injectable DSN, refuse to build it.
func buildPTOSCArgs(dsn DSN, target AlterTarget, extra []string) (toolInvocation, error) {
	if err := validateToolInvocation(ToolPTOSC, dsn, target); err != nil {
		return toolInvocation{}, err
	}

	spec := fmt.Sprintf("h=%s,P=%s,u=%s,D=%s,t=%s", dsn.Host, dsn.Port, dsn.User, dsn.Database, target.Table)
	cleanup, err := maybeAppendPTOSCCredential(&spec, dsn, extra)
	if err != nil {
		return toolInvocation{}, err
	}
	args := []string{"--alter", target.Clause}
	args = append(args, extra...)
	return toolInvocation{args: append(args, "--execute", spec), cleanup: cleanup}, nil
}

// errPTOSCTakesNoTLS refuses pt-online-schema-change for a URL that demands
// TLS: its DSN has no part for it, so the tool would send the credentials and
// the rows to a server nothing verified, or over a connection in plaintext. A
// plain ALTER TABLE runs on Ptah's own connection, which follows the URL, so
// fallback=plain lets that take the statement, where somebody wrote it.
var errPTOSCTakesNoTLS = errors.New("the database URL demands TLS, with tls, ssl-ca or ssl-mode, and Ptah has no TLS setting to give " +
	"pt-online-schema-change, so the tool could connect without verifying the server or without encryption; " +
	"use gh-ost, which takes the TLS settings of the URL, or let Ptah run a plain ALTER TABLE on its own connection with the directive " +
	DirectiveFallback + "=" + FallbackPlain + " or with fallback: " + FallbackPlain + " under online_ddl")

// errToolsCompareHostName refuses both tools for a URL with ssl-mode=VERIFY_CA.
// gh-ost verifies the certificate with the host name, or with
// --ssl-allow-insecure not at all, so it would either fail on the server the
// URL accepts or run against one nothing verified.
var errToolsCompareHostName = errors.New("the database URL leaves out the host name with ssl-mode=VERIFY_CA, and Ptah has no " +
	"setting to give gh-ost or pt-online-schema-change that verifies the certificate authority alone; " +
	"remove ssl-mode and use gh-ost where the server's certificate names the host of the URL, " +
	"or let Ptah run a plain ALTER TABLE on its own connection with the directive " +
	DirectiveFallback + "=" + FallbackPlain + " or with fallback: " + FallbackPlain + " under online_ddl")

// tlsRefusal says why tool cannot be held to the TLS the database URL demands,
// and what to log where a plain ALTER TABLE takes the statement over. The
// refusal is nil for a tool that can.
func tlsRefusal(tool string, demand atlasurl.MySQLTLS) (warning string, refusal error) {
	switch {
	case demand == atlasurl.MySQLTLSVerifiedCA:
		return "online-DDL tool cannot verify the certificate authority without the host name, " +
			"as ssl-mode=VERIFY_CA of the database URL asks; fallback=plain runs a plain ALTER TABLE; " +
			"remove ssl-mode and use gh-ost where the server's certificate names the host, or fallback=error to refuse it", errToolsCompareHostName
	case tool == ToolPTOSC && demand != atlasurl.MySQLTLSOptional:
		return "online-DDL tool takes no TLS settings and the database URL demands TLS; " +
			"fallback=plain runs a plain ALTER TABLE; use gh-ost, which takes the TLS settings of the URL, or fallback=error to refuse it", errPTOSCTakesNoTLS
	default:
		return "", nil
	}
}

func validateToolInvocation(tool string, dsn DSN, target AlterTarget) error {
	if tool != ToolPTOSC {
		return nil
	}
	return validatePTOSCFields(dsn, target)
}

func validatePTOSCFields(dsn DSN, target AlterTarget) error {
	fields := map[string]string{
		"host": dsn.Host, "port": dsn.Port, "user": dsn.User,
		"database": dsn.Database, "table": target.Table,
	}
	for name, value := range fields {
		if strings.Contains(value, ",") {
			return fmt.Errorf("pt-online-schema-change cannot receive a %s containing a comma (%q); "+
				"pass it via online_ddl.args (for example a --defaults-file) instead", name, value)
		}
	}
	return nil
}

func maybeAppendPTOSCCredential(spec *string, dsn DSN, extra []string) (func() error, error) {
	if dsn.Password == "" || ptoscArgsCarryCredentials(extra) {
		return nil, nil
	}
	path, cleanup, err := createMySQLDefaultsFile(dsn)
	if err != nil {
		return nil, err
	}
	if strings.Contains(path, ",") {
		if cleanupErr := cleanup(); cleanupErr != nil {
			return nil, fmt.Errorf("online-DDL credential file path contains a comma and cleanup failed: %w", cleanupErr)
		}
		return nil, fmt.Errorf("online-DDL credential file path contains a comma; set online_ddl.args with --defaults-file instead")
	}
	*spec += ",F=" + path
	return cleanup, nil
}

func ghostArgsCarryCredentials(args []string) bool {
	return hasFlagArg(args, "--conf") || hasFlagArg(args, "--password")
}

func ptoscArgsCarryCredentials(args []string) bool {
	if hasFlagArg(args, "--defaults-file") || hasFlagArg(args, "--defaults-extra-file") {
		return true
	}
	for _, arg := range args {
		if dsnArgContainsKey(arg, "p") || dsnArgContainsKey(arg, "F") {
			return true
		}
	}
	return false
}

func hasFlagArg(args []string, flag string) bool {
	for _, arg := range args {
		if arg == flag || strings.HasPrefix(arg, flag+"=") {
			return true
		}
	}
	return false
}

func dsnArgContainsKey(arg, key string) bool {
	for part := range strings.SplitSeq(arg, ",") {
		name, _, ok := strings.Cut(part, "=")
		if ok && name == key {
			return true
		}
	}
	return false
}

func createMySQLDefaultsFile(dsn DSN) (string, func() error, error) {
	content, err := mysqlDefaultsFileContent(dsn)
	if err != nil {
		return "", nil, err
	}
	file, err := os.CreateTemp("", "ptah-online-ddl-*.cnf")
	if err != nil {
		return "", nil, fmt.Errorf("create online-DDL credential file: %w", err)
	}
	path := file.Name()
	cleanup := func() error {
		return os.Remove(path)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = file.Close()
		_ = cleanup()
		return "", nil, fmt.Errorf("secure online-DDL credential file %s: %w", filepath.Base(path), err)
	}
	if _, err := file.WriteString(content); err != nil {
		_ = file.Close()
		_ = cleanup()
		return "", nil, fmt.Errorf("write online-DDL credential file %s: %w", filepath.Base(path), err)
	}
	if err := file.Close(); err != nil {
		_ = cleanup()
		return "", nil, fmt.Errorf("close online-DDL credential file %s: %w", filepath.Base(path), err)
	}
	return path, cleanup, nil
}

func mysqlDefaultsFileContent(dsn DSN) (string, error) {
	user, err := mysqlOptionValue(dsn.User)
	if err != nil {
		return "", fmt.Errorf("invalid MySQL user for online-DDL credential file: %w", err)
	}
	password, err := mysqlOptionValue(dsn.Password)
	if err != nil {
		return "", fmt.Errorf("invalid MySQL password for online-DDL credential file: %w", err)
	}
	return "[client]\nuser=" + user + "\npassword=" + password + "\n", nil
}

func mysqlOptionValue(value string) (string, error) {
	if strings.ContainsAny(value, "\x00\r\n") {
		return "", fmt.Errorf("value contains a control character")
	}
	escaped := strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(value)
	return `"` + escaped + `"`, nil
}

// WithOutput sends both tool streams to the command's human output or its
// structured logger. A migration report owns standard output in JSON mode.
func (e *Executor) WithOutput(out io.Writer) *Executor {
	tmp := *e
	tmp.run = commandRunner(out, out)
	return &tmp
}

func commandRunner(stdout, stderr io.Writer) CommandRunner {
	return func(ctx context.Context, binary string, args []string) error {
		cmd := exec.CommandContext(ctx, binary, args...)
		gracefulStop(cmd)
		cmd.WaitDelay = 5 * time.Second
		cmd.Stdout = stdout
		cmd.Stderr = stderr
		return cmd.Run()
	}
}

// tableRows estimates a table's row count from information_schema. The
// estimate is approximate on InnoDB, which is fine for a routing threshold.
func tableRows(ctx context.Context, conn Conn, schema, table string) (int64, error) {
	info := conn.Info()
	if info.Dialect != platform.MySQL || mysqlstored.VersionID(info.Version) < 80000 {
		return readTableRows(ctx, conn, schema, table)
	}
	sessions, ok := conn.(interface {
		WithSessionOrCurrent(context.Context, func(*dbschema.DatabaseConnection) error) error
	})
	if !ok {
		return 0, fmt.Errorf("online-DDL row count requires a MySQL session")
	}
	var rows int64
	err := sessions.WithSessionOrCurrent(ctx, func(session *dbschema.DatabaseConnection) (result error) {
		var expiry uint64
		if err := session.QueryRowContext(ctx, "SELECT @@SESSION.information_schema_stats_expiry").Scan(&expiry); err != nil {
			return err
		}
		if expiry != 0 {
			if _, err := session.ExecContext(ctx, "SET SESSION information_schema_stats_expiry = 0"); err != nil {
				return err
			}
			defer func() {
				cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				defer cancel()
				_, err := session.ExecContext(cleanup, "SET SESSION information_schema_stats_expiry = ?", expiry)
				result = errors.Join(result, err)
			}()
		}
		rows, result = readTableRows(ctx, session, schema, table)
		return result
	})
	return rows, err
}

func readTableRows(ctx context.Context, conn Conn, schema, table string) (int64, error) {
	const query = "SELECT COALESCE(TABLE_ROWS, 0) FROM information_schema.TABLES " +
		"WHERE TABLE_SCHEMA = COALESCE(NULLIF(?, ''), DATABASE()) AND TABLE_NAME = ?"
	var rows int64
	if err := conn.QueryRowContext(ctx, query, schema, table).Scan(&rows); err != nil {
		return 0, err
	}
	return rows, nil
}

func toolFailure(ctx context.Context, binary, table string, err error) error {
	failure := fmt.Errorf("online-DDL tool %s failed for table %s: %w", binary, table, err)
	if ctx.Err() == nil && !stoppedBySignal(err) {
		return failure
	}
	if ctx.Err() != nil && !errors.Is(err, ctx.Err()) {
		failure = errors.Join(failure, ctx.Err())
	}
	return fmt.Errorf("%w. Check table %s for remaining online-DDL triggers and a shadow table. Remove the tool's triggers before dropping its shadow table", failure, table)
}
