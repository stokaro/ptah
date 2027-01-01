// Package preflight runs migration pre-flight hooks before schema changes.
package preflight

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"ptah.run/core/platform"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/execpolicy"
	"ptah.run/internal/processcapture"
	"ptah.run/internal/secretmask"
)

const defaultWebhookTimeout = 30 * time.Second

// Direction identifies the migration direction guarded by pre-flight hooks.
type Direction string

const (
	// DirectionUp runs before applying pending up migrations.
	DirectionUp Direction = "up"
	// DirectionDown runs before rolling back migrations.
	DirectionDown Direction = "down"
)

// Options describes all configured pre-flight hooks for one migration run.
type Options struct {
	Direction          Direction
	DatabaseURL        string
	DisplayDatabaseURL string
	Dialect            string
	CurrentVersion     int64
	TargetVersion      int64
	// CurrentVersionKey and TargetVersionKey name the same migrations by
	// their version keys; empty names no migration.
	CurrentVersionKey string
	TargetVersionKey  string
	// KeyedByPosition reports that the numeric versions are positions in
	// file-name order, which move when a file is added before them and name
	// no migration outside this run. The hooks then receive the keys alone:
	// PTAH_CURRENT_VERSION_KEY and PTAH_TARGET_VERSION_KEY, the webhook
	// members current_version_key and target_version_key, and a dump named by
	// the keys.
	KeyedByPosition bool
	Command         string
	// CommandOrigin names the project file construct that supplied Command,
	// such as `ptah.yaml migration.pre_up_hook`, so the binary's program
	// policy can refuse it; empty is a command the operator passed.
	CommandOrigin   string
	PostgresDumpDir string
	MySQLDumpDir    string
	WebhookURL      string
}

// Enabled reports whether any hook is configured.
func (o Options) Enabled() bool {
	return o.Command != "" || o.PostgresDumpDir != "" || o.MySQLDumpDir != "" || o.WebhookURL != ""
}

// Result describes one successful hook execution.
type Result struct {
	Name     string
	Artifact string
}

// CommandRunner runs an external command and returns its combined output.
type CommandRunner interface {
	Run(ctx context.Context, name string, args, env []string) (string, error)
}

// ExecCommandRunner runs commands with os/exec.
type ExecCommandRunner struct{}

// Run executes one command with the supplied extra environment.
func (ExecCommandRunner) Run(ctx context.Context, name string, args, env []string) (string, error) {
	result, err := processcapture.Run(ctx, processcapture.Command{
		Args: append([]string{name}, args...), Env: env, CombineOutput: true,
	})
	if failure, ok := errors.AsType[*processcapture.Failure](err); ok {
		// The caller masks credentials in the combined output before display.
		return failure.Stderr, failure.Err
	}
	return result.Stderr, err
}

// Runner executes configured pre-flight hooks.
type Runner struct {
	CommandRunner CommandRunner
	HTTPClient    *http.Client
	Now           func() time.Time
	Stdout        io.Writer
}

// Execute runs every configured hook in deterministic order.
func (r Runner) Execute(ctx context.Context, opts Options) ([]Result, error) {
	if !opts.Enabled() {
		return nil, nil
	}
	runner := r.withDefaults()

	env := opts.env()
	results := make([]Result, 0, 4)
	if opts.Command != "" {
		result, err := runner.runCommandHook(ctx, opts, env)
		if err != nil {
			return results, err
		}
		results = append(results, result)
	}
	if opts.PostgresDumpDir != "" {
		result, err := runner.runPostgresDump(ctx, opts)
		if err != nil {
			return results, err
		}
		results = append(results, result)
	}
	if opts.MySQLDumpDir != "" {
		result, err := runner.runMySQLDump(ctx, opts)
		if err != nil {
			return results, err
		}
		results = append(results, result)
	}
	if opts.WebhookURL != "" {
		result, err := runner.runWebhook(ctx, opts)
		if err != nil {
			return results, err
		}
		results = append(results, result)
	}
	return results, nil
}

func (r Runner) withDefaults() Runner {
	if r.CommandRunner == nil {
		r.CommandRunner = ExecCommandRunner{}
	}
	if r.HTTPClient == nil {
		r.HTTPClient = defaultHTTPClient()
	}
	if r.Now == nil {
		r.Now = time.Now
	}
	if r.Stdout == nil {
		r.Stdout = io.Discard
	}
	return r
}

func defaultHTTPClient() *http.Client {
	return &http.Client{
		Timeout: defaultWebhookTimeout,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func (o Options) env() []string {
	env := []string{"PTAH_DB_URL=" + o.DatabaseURL, "PTAH_DIALECT=" + o.Dialect}
	if o.KeyedByPosition {
		return append(env,
			"PTAH_CURRENT_VERSION_KEY="+o.CurrentVersionKey,
			"PTAH_TARGET_VERSION_KEY="+o.TargetVersionKey,
		)
	}
	return append(env,
		fmt.Sprintf("PTAH_CURRENT_VERSION=%d", o.CurrentVersion),
		fmt.Sprintf("PTAH_TARGET_VERSION=%d", o.TargetVersion),
	)
}

// dumpVersions is the part of a dump's file name that names the migrations
// it sits between: v<current>_to_v<target> for numbers, and
// <current>_to_<target> for keys, which are spelled as their files spell them
// and may start with a v of their own. A key comes from a file name, so it is
// a file name's bytes; an empty key, which names no migration, is spelled
// none.
func (o Options) dumpVersions() string {
	if !o.KeyedByPosition {
		return fmt.Sprintf("v%d_to_v%d", o.CurrentVersion, o.TargetVersion)
	}
	key := func(key string) string {
		if key == "" {
			return "none"
		}
		return key
	}
	return key(o.CurrentVersionKey) + "_to_" + key(o.TargetVersionKey)
}

func (r Runner) runCommandHook(ctx context.Context, opts Options, env []string) (Result, error) {
	name, args := shellCommand(opts.Command)
	if err := execpolicy.Authorize(ctx, opts.CommandOrigin, append([]string{name}, args...)); err != nil {
		return Result{}, err
	}
	output, err := r.CommandRunner.Run(ctx, name, args, env)
	output = sanitizeHookOutput(output, opts)
	if err != nil {
		return Result{}, hookError(opts.Direction, "custom command", err, output)
	}
	r.writeHookOutput("custom command", output)
	return Result{Name: "custom command"}, nil
}

func (r Runner) runPostgresDump(ctx context.Context, opts Options) (Result, error) {
	if !isPostgresDumpDialect(opts.Dialect) {
		return Result{}, fmt.Errorf("%s pre-flight pg_dump hook requires a PostgreSQL-compatible dialect, got %s", opts.Direction, opts.Dialect)
	}
	target, extraEnv, err := postgresDumpTarget(opts.DatabaseURL)
	if err != nil {
		return Result{}, err
	}
	path, err := r.createDump(opts.PostgresDumpDir, ".dump", opts)
	if err != nil {
		return Result{}, err
	}

	args := []string{"--format=custom", "--file", path, "--no-password", target}
	return r.runDump(ctx, opts, "pg_dump", path, args, extraEnv)
}

func (r Runner) runMySQLDump(ctx context.Context, opts Options) (Result, error) {
	if !isMySQLDumpDialect(opts.Dialect) {
		return Result{}, fmt.Errorf("%s pre-flight mysqldump hook requires MySQL or MariaDB dialect, got %s", opts.Direction, opts.Dialect)
	}
	server, err := mysqlDumpServer(opts.DatabaseURL)
	if err != nil {
		return Result{}, err
	}
	clientArgs, err := r.mysqlDumpClientArgs(ctx, opts, server)
	if err != nil {
		return Result{}, err
	}
	path, err := r.createDump(opts.MySQLDumpDir, ".sql", opts)
	if err != nil {
		return Result{}, err
	}

	args, extraEnv := mysqlDumpCommand(server, clientArgs, path)
	return r.runDump(ctx, opts, mysqlDumpProgram, path, args, extraEnv)
}

// runDump runs a backup program that writes to path. A program that fails
// leaves a part of a backup, which restores a part of the database, so the file
// is removed.
func (r Runner) runDump(ctx context.Context, opts Options, program, path string, args, env []string) (Result, error) {
	output, err := r.CommandRunner.Run(ctx, program, args, env)
	output = sanitizeHookOutput(output, opts)
	if err != nil {
		failure := hookError(opts.Direction, program, err, output)
		if removeErr := os.Remove(path); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			failure = errors.Join(failure, fmt.Errorf("the incomplete backup stays: %w", removeErr))
		}
		return Result{}, failure
	}
	r.writeHookOutput(program, output)
	return Result{Name: program, Artifact: path}, nil
}

// createDump creates the empty file a backup program writes to, and returns its
// path. The file holds every row of the database, so its owner alone can read
// it, whatever the umask and the mode of the directory are: pg_dump and
// mysqldump write into a file that exists and keep its mode.
func (r Runner) createDump(dir, ext string, opts Options) (string, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("%s pre-flight backup directory %s: %w", opts.Direction, dir, err)
	}
	name := fmt.Sprintf(
		"ptah_pre_%s_%s%s",
		opts.dumpVersions(),
		r.Now().UTC().Format("20060102T150405.000000000Z"),
		ext,
	)
	path := filepath.Join(dir, name)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return "", fmt.Errorf("%s pre-flight backup file: %w", opts.Direction, err)
	}
	if err := file.Close(); err != nil {
		return "", fmt.Errorf("%s pre-flight backup file: %w", opts.Direction, err)
	}
	return path, nil
}

type webhookPayload struct {
	Direction          Direction `json:"direction"`
	Dialect            string    `json:"dialect"`
	CurrentVersion     int64     `json:"current_version"`
	TargetVersion      int64     `json:"target_version"`
	DisplayDatabaseURL string    `json:"database_url,omitempty"`
}

// keyedWebhookPayload is the payload where the versions are positions (see
// [Options.KeyedByPosition]): the same members, with the keys in place of
// the numbers.
type keyedWebhookPayload struct {
	Direction          Direction `json:"direction"`
	Dialect            string    `json:"dialect"`
	CurrentVersionKey  string    `json:"current_version_key"`
	TargetVersionKey   string    `json:"target_version_key"`
	DisplayDatabaseURL string    `json:"database_url,omitempty"`
}

func (o Options) webhookPayload() any {
	if o.KeyedByPosition {
		return keyedWebhookPayload{
			Direction:          o.Direction,
			Dialect:            o.Dialect,
			CurrentVersionKey:  o.CurrentVersionKey,
			TargetVersionKey:   o.TargetVersionKey,
			DisplayDatabaseURL: o.DisplayDatabaseURL,
		}
	}
	return webhookPayload{
		Direction:          o.Direction,
		Dialect:            o.Dialect,
		CurrentVersion:     o.CurrentVersion,
		TargetVersion:      o.TargetVersion,
		DisplayDatabaseURL: o.DisplayDatabaseURL,
	}
}

func (r Runner) runWebhook(ctx context.Context, opts Options) (Result, error) {
	body, err := json.Marshal(opts.webhookPayload())
	if err != nil {
		return Result{}, fmt.Errorf("%s pre-flight webhook payload: %w", opts.Direction, err)
	}

	// Parsed here first: the error of the request below quotes the URL whole.
	if _, err := dburldisplay.ParseURL(opts.WebhookURL); err != nil {
		return Result{}, fmt.Errorf("%s pre-flight webhook request: %w", opts.Direction, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, opts.WebhookURL, bytes.NewReader(body))
	if err != nil {
		return Result{}, fmt.Errorf("%s pre-flight webhook request: %w", opts.Direction, err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.HTTPClient.Do(req)
	if err != nil {
		return Result{}, webhookError(opts.Direction, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return Result{}, fmt.Errorf("%s pre-flight webhook failed: expected HTTP 200, got %d", opts.Direction, resp.StatusCode)
	}
	return Result{Name: "webhook"}, nil
}

// Shell is the program a command hook runs under, named in a refusal before
// the hook would start.
func Shell() string {
	name, _ := shellCommand("")
	return name
}

func shellCommand(command string) (string, []string) {
	if runtime.GOOS == "windows" {
		return "cmd", []string{"/C", command}
	}
	return "/bin/sh", []string{"-c", command}
}

func hookError(direction Direction, name string, err error, output string) error {
	output = strings.TrimSpace(output)
	if output == "" {
		return fmt.Errorf("%s pre-flight %s hook failed: %w", direction, name, err)
	}
	return fmt.Errorf("%s pre-flight %s hook failed: %w\n%s", direction, name, err, output)
}

func webhookError(direction Direction, err error) error {
	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		redactedURL := webhookOrigin(urlErr.URL)
		cause := urlErr.Err
		for {
			nested, ok := cause.(*url.Error)
			if !ok {
				break
			}
			if nested.URL != "" {
				redactedURL = webhookOrigin(nested.URL)
			}
			cause = nested.Err
		}
		return fmt.Errorf("%s pre-flight webhook failed for %s: %w", direction, redactedURL, cause)
	}
	return fmt.Errorf("%s pre-flight webhook failed: %w", direction, err)
}

func sanitizeHookOutput(output string, opts Options) string {
	if output == "" {
		return ""
	}
	if opts.DatabaseURL != "" {
		displayURL := opts.DisplayDatabaseURL
		if displayURL == "" {
			displayURL = redactedDatabaseURL(opts.DatabaseURL)
		}
		output = strings.ReplaceAll(output, opts.DatabaseURL, displayURL)
	}
	// PGPASSWORD=... and MYSQL_PWD=... name a secret's setting, so the
	// password is taken out of them whatever its length.
	return secretmask.Mask(output, dburldisplay.Secrets(opts.DatabaseURL), dburldisplay.Users(opts.DatabaseURL), "redacted")
}

func webhookOrigin(rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return "redacted"
	}
	return (&url.URL{Scheme: parsed.Scheme, Host: parsed.Host}).String()
}

func redactSecretQuery(query url.Values) url.Values {
	redacted := make(url.Values, len(query))
	for key, values := range query {
		copied := append([]string(nil), values...)
		for idx, value := range copied {
			if secretmask.IsSecretParameter(key, value) {
				copied[idx] = "redacted"
			}
		}
		redacted[key] = copied
	}
	return redacted
}

// redactedDatabaseURL reads the address from what the display shows, so that what
// a parser misreads in a password never reaches the result.
func redactedDatabaseURL(dbURL string) string {
	display := dburldisplay.Format(dbURL)
	parsed, err := parseDatabaseURL(display)
	if err != nil {
		return display
	}
	if parsed.User != nil {
		if _, ok := parsed.User.Password(); ok {
			parsed.User = url.User(parsed.User.Username())
		}
	}
	parsed.RawQuery = redactSecretQuery(parsed.Query()).Encode()
	return parsed.String()
}

// parseDatabaseURL reads a database URL for display and for its password. A
// MySQL-family URL is read by atlasurl.ParseMySQLURL, the parser the connection
// uses, because net/url refuses its go-sql-driver form and reads a socket URL's
// path where the database is not.
func parseDatabaseURL(dbURL string) (*url.URL, error) {
	mysqlURL, err := atlasurl.ParseMySQLURL(dbURL)
	switch {
	case err == nil:
		return mysqlURL.URL(), nil
	case !errors.Is(err, atlasurl.ErrNotMySQLURL):
		return nil, err
	}
	return url.Parse(dbURL)
}

func (r Runner) writeHookOutput(name, output string) {
	output = strings.TrimSpace(output)
	if output == "" {
		return
	}
	fmt.Fprintf(r.Stdout, "%s output:\n%s\n", name, output)
}

func isPostgresDumpDialect(dialect string) bool {
	switch platform.NormalizeDialect(dialect) {
	case platform.Postgres, platform.CockroachDB, platform.YugabyteDB:
		return true
	default:
		return false
	}
}

func isMySQLDumpDialect(dialect string) bool {
	switch platform.NormalizeDialect(dialect) {
	case platform.MySQL, platform.MariaDB:
		return true
	default:
		return false
	}
}

// mysqlDumpProgram writes the backup of a MySQL-family database. The one on
// PATH is MySQL's or MariaDB's, and the two spell their TLS options differently.
const mysqlDumpProgram = "mysqldump"

// mysqlDumpServer reads the server and the database the migration connects to.
// atlasurl.ParseMySQLURL reads the URL of the connection too, so the port and
// the host are the driver's even where the URL leaves them out, and a socket URL
// reaches the socket rather than a host named after its path.
func mysqlDumpServer(dbURL string) (atlasurl.MySQLURL, error) {
	parsed, err := atlasurl.ParseMySQLURL(dbURL)
	if err != nil {
		return atlasurl.MySQLURL{}, err
	}
	if parsed.Database() == "" {
		return atlasurl.MySQLURL{}, fmt.Errorf("mysqldump pre-flight hook requires a database name in %s", parsed.URL().Redacted())
	}
	return parsed, nil
}

// mysqlDumpClientArgs holds mysqldump to the TLS the database URL demands, or
// refuses the hook where the program on PATH cannot be held to it. Without
// these options mysqldump verifies no certificate and continues in plaintext
// when the server offers no TLS, so the password and the rows would reach a
// server the migration itself refuses.
func (r Runner) mysqlDumpClientArgs(ctx context.Context, opts Options, server atlasurl.MySQLURL) ([]string, error) {
	demand := server.TLS()
	if demand == atlasurl.MySQLTLSVerified && server.CAFile() == "" {
		return nil, errors.New("the database URL verifies the server against the certificate authorities of the system, " +
			"and mysqldump verifies it only against a file it is given; name the PEM file of the authorities with ssl-ca " +
			"in the URL, such as ssl-ca=/etc/ssl/certs/ca-certificates.crt, or remove the hook")
	}
	version, err := r.CommandRunner.Run(ctx, mysqlDumpProgram, []string{"--version"}, nil)
	if err != nil {
		return nil, hookError(opts.Direction, mysqlDumpProgram, err, sanitizeHookOutput(version, opts))
	}
	mariaDB := strings.Contains(version, "MariaDB")
	// The dump contains one database. It cannot restore server-wide GTIDs.
	// Asking for those also makes a transactional dump flush tables on
	// MySQL, which takes a global privilege. MariaDB lacks this option.
	var args []string
	if !mariaDB {
		args = append(args, "--set-gtid-purged=OFF")
	}
	switch {
	case demand == atlasurl.MySQLTLSOptional:
		return args, nil
	case demand == atlasurl.MySQLTLSVerifiedCA && mariaDB:
		return nil, errors.New("the database URL leaves out the host name with ssl-mode=VERIFY_CA, and the mysqldump on PATH " +
			"is MariaDB's, which has no option that verifies the certificate authority without the host name; " +
			"remove ssl-mode where the server's certificate names the host of the URL, " +
			"use the mysqldump of MySQL for a MySQL server, or remove the hook")
	case demand == atlasurl.MySQLTLSVerifiedCA:
		args = append(args, "--ssl-mode=VERIFY_CA", "--ssl-ca", server.CAFile())
	case demand == atlasurl.MySQLTLSVerified && mariaDB:
		args = append(args, "--ssl", "--ssl-verify-server-cert", "--ssl-ca", server.CAFile())
	case demand == atlasurl.MySQLTLSVerified:
		args = append(args, "--ssl-mode=VERIFY_IDENTITY", "--ssl-ca", server.CAFile())
	case mariaDB:
		return nil, errors.New("the database URL refuses an unencrypted connection with tls=skip-verify or ssl-mode=REQUIRED, " +
			"and the mysqldump on PATH is MariaDB's, which has no option for that and continues in plaintext when the server offers no TLS; " +
			"verify the server with ssl-ca, use the mysqldump of MySQL for a MySQL server, or remove the hook")
	default:
		args = append(args, "--ssl-mode=REQUIRED")
	}
	if cert, key := server.ClientCertificate(); cert != "" {
		args = append(args, "--ssl-cert", cert, "--ssl-key", key)
	}
	return args, nil
}

// mysqlDumpCommand points mysqldump at the server and the database the
// migration connects to.
func mysqlDumpCommand(parsed atlasurl.MySQLURL, clientArgs []string, outputPath string) (args, env []string) {
	args = []string{"--result-file", outputPath, "--single-transaction", "--routines", "--events"}
	if host, port, tcp := parsed.HostPort(); tcp {
		args = append(args, "--protocol=TCP", "--host", host, "--port", port)
	} else {
		args = append(args, "--protocol=SOCKET", "--socket", parsed.Address())
	}
	args = append(args, clientArgs...)
	if user := parsed.User(); user != "" {
		args = append(args, "--user", user)
	}
	if password := parsed.Password(); password != "" {
		env = append(env, "MYSQL_PWD="+password)
	}
	args = append(args, parsed.Database())
	return args, env
}

// pgx decodes URL escapes without interpreting a plus sign as a space.
// A repeated parameter replaces the earlier value, including aliases.
func postgresDumpQuery(raw string) (url.Values, error) {
	query := make(url.Values)
	for pair := range strings.SplitSeq(raw, "&") {
		rawKey, rawValue, _ := strings.Cut(pair, "=")
		key, keyErr := url.PathUnescape(rawKey)
		value, valueErr := url.PathUnescape(rawValue)
		if keyErr != nil || valueErr != nil {
			return nil, errors.New("pg_dump pre-flight hook found an invalid escape in a connection parameter")
		}
		if key == "database" {
			key = "dbname"
		}
		query.Set(key, value)
	}
	return query, nil
}

func postgresDumpTarget(dbURL string) (string, []string, error) {
	parsed, err := dburldisplay.ParseURL(dbURL)
	if err != nil {
		return "", nil, fmt.Errorf("pg_dump pre-flight hook: %w", err)
	}
	query, err := postgresDumpQuery(parsed.RawQuery)
	if err != nil {
		return "", nil, err
	}
	if query.Has("sslpassword") {
		return "", nil, errors.New("pg_dump pre-flight hook cannot pass sslpassword securely")
	}
	var env []string
	switch platform.NormalizeDialect(parsed.Scheme) {
	case platform.CockroachDB, platform.YugabyteDB:
		parsed.Scheme = platform.Postgres
	}
	password, hasPassword := parsed.User.Password()
	if hasPassword {
		parsed.User = url.User(parsed.User.Username())
	}
	if query.Has("password") {
		password, hasPassword = query.Get("password"), true
	}
	if hasPassword {
		env = append(env, "PGPASSWORD="+password)
	}
	// A full database dump does not need session settings or pool limits.
	// libpq only accepts connection parameters, and reads + as a literal.
	kept := make(url.Values)
	// Keep paths that may expose credentials out of the process list.
	for _, entry := range []struct{ parameter, variable string }{
		{"passfile", "PGPASSFILE"}, {"sslcert", "PGSSLCERT"}, {"sslkey", "PGSSLKEY"},
	} {
		if val := query.Get(entry.parameter); val != "" && (entry.parameter == "passfile" || secretmask.IsSecretParameter(entry.parameter, val)) {
			env = append(env, entry.variable+"="+val)
		}
	}
	for key, values := range query {
		if postgresDumpParameter(key) && !secretmask.IsSecretParameter(key, values[0]) {
			kept.Set(key, values[0])
		}
	}
	parsed.RawQuery = strings.ReplaceAll(kept.Encode(), "+", "%20")
	parsed.Fragment = ""
	return parsed.String(), env, nil
}

func postgresDumpParameter(key string) bool {
	switch key {
	case "host", "hostaddr", "port", "dbname", "user", "connect_timeout", "client_encoding", "options",
		"application_name", "fallback_application_name", "keepalives", "keepalives_idle", "keepalives_interval",
		"keepalives_count", "tcp_user_timeout", "sslmode", "sslcert", "sslkey", "sslrootcert", "sslcrl",
		"sslcrldir", "sslsni", "ssl_min_protocol_version", "ssl_max_protocol_version", "sslnegotiation",
		"sslcertmode", "channel_binding", "gssencmode", "krbsrvname", "gsslib", "service", "target_session_attrs",
		"load_balance_hosts", "require_auth":
		return true
	}
	return false
}
