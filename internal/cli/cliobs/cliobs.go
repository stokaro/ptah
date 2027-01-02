// Package cliobs wires command-line logging, tracing, and metrics helpers.
package cliobs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"ptah.run/internal/flagvalue"
	"ptah.run/internal/rundiag"
	"ptah.run/migration/migrator"
)

const (
	LogFormatFlagName   = "log-format"
	LogLevelFlagName    = "log-level"
	MetricsAddrFlagName = "metrics-addr"
)

// LogLevelEnvVar and LogFormatEnvVar are the environment twins of --log-level
// and --log-format. A command without those flags reads them through the
// default logger, so PTAH_LOG_LEVEL=debug lists the objects a run's
// aggregated warnings count (see ptah.run/internal/rundiag) on every command.
const (
	LogLevelEnvVar  = "PTAH_LOG_LEVEL"
	LogFormatEnvVar = "PTAH_LOG_FORMAT"
)

const (
	logFormatText = "text"
	logFormatJSON = "json"
)

// ShutdownTimeout is how long a command gives [Runtime.Shutdown] after the run
// to flush what it observed. The trace exporter's retries of a failed export end
// inside it, so a receiver that keeps refusing is reported with its cause, not
// cut off by this deadline.
const ShutdownTimeout = 5 * time.Second

var globalStateMu sync.Mutex

// Options configures command observability.
type Options struct {
	Command     string
	LogFormat   string
	LogLevel    string
	MetricsAddr string
	LogWriter   io.Writer
}

// Runtime owns command-scoped observability resources.
type Runtime struct {
	logger   *slog.Logger
	observer migrator.Observer
	human    bool
	shutdown func(context.Context) error
	once     sync.Once
}

// QuietDefaultLogger installs a default slog logger that drops narration and
// keeps diagnostics.
//
// Library code logs through the package-level slog functions, which resolve to
// slog.Default() and therefore reach stderr even when the caller never wired
// observability. Those calls split cleanly by level, and the threshold sits on
// the seam:
//
//   - Info and below is narration — the dialect writers' "[DRY RUN] Would ..."
//     statement records, the Postgres enum-creation notices. Atlas CE never
//     prints any of it, and `--format` consumers redirect stderr into stdout
//     (`2>&1 | jq`), where one extra line stops the output from being a single
//     JSON document. This is what broke stokaro/ptah#967, and it is dropped.
//   - Warn and above is a diagnostic that exists nowhere else: circular
//     foreign-key and function ordering, a dev or shadow database that would
//     not close, an unrecognized embedding mode that silently inlines. None of
//     them are returned as errors, so dropping them would let a real apply
//     report success while quietly degrading. These are kept.
//
// Atlas parity survives the split because a clean run emits nothing at either
// level: the diagnostics only appear when something is genuinely wrong, and a
// user who sees one is better served than by byte-parity with CE.
//
// Command failures are unaffected either way: the Atlas-compatible commands
// report them through the command's own error stream, never through slog.
//
// Call this once, before any command runs. It deliberately does not take
// globalStateMu: Start holds that lock for the duration of a command and
// restores whatever default was installed beforehand, so a command that starts
// its own observability runtime still nests correctly on top of the quiet
// default.
//
// PTAH_LOG_LEVEL and PTAH_LOG_FORMAT override the level and the format, as
// they do for the commands that take --log-level and --log-format.
func QuietDefaultLogger() {
	installDefaultLogger(os.Stderr, slog.LevelWarn)
}

// EnvironmentDefaultLogger installs the default logger PTAH_LOG_LEVEL and
// PTAH_LOG_FORMAT describe, at info level by default, and leaves the process
// default alone when neither is set.
func EnvironmentDefaultLogger() {
	if os.Getenv(LogLevelEnvVar) == "" && os.Getenv(LogFormatEnvVar) == "" {
		return
	}
	installDefaultLogger(os.Stderr, slog.LevelInfo)
}

// JSONLog reports whether PTAH_LOG_FORMAT makes the default logger JSON, as
// [EnvironmentDefaultLogger] and [QuietDefaultLogger] read it. A run whose log
// is JSON writes its warnings about many objects as JSON records too, so its
// error stream stays JSON lines.
func JSONLog() bool {
	return strings.ToLower(strings.TrimSpace(os.Getenv(LogFormatEnvVar))) == logFormatJSON
}

// installDefaultLogger installs a text or JSON logger on out at level, with
// the level and the format the environment names in place of the defaults. A
// value the commands' flags would refuse is reported and not used.
func installDefaultLogger(out io.Writer, level slog.Level) {
	if value := os.Getenv(LogLevelEnvVar); value != "" {
		parsed, err := parseLogLevel(value)
		if err != nil {
			fmt.Fprintf(out, "warning: %s=%q is not debug, info, warn or error; it is not used\n", LogLevelEnvVar, value)
		} else {
			level = parsed
		}
	}
	options := handlerOptions(level, redactForDefaultLogger)
	switch format := strings.ToLower(strings.TrimSpace(os.Getenv(LogFormatEnvVar))); format {
	case "", logFormatText:
		slog.SetDefault(slog.New(slog.NewTextHandler(out, options)))
	case logFormatJSON:
		slog.SetDefault(slog.New(slog.NewJSONHandler(out, options)))
	default:
		fmt.Fprintf(out, "warning: %s=%q is not text or json; text is used\n", LogFormatEnvVar, format)
		slog.SetDefault(slog.New(slog.NewTextHandler(out, options)))
	}
}

// Start initializes command logging, tracing, and metrics.
//
// The free text of a log record, such as an error or a statement, has the
// secrets of the addresses opened under ctx taken out, and so does the error of
// a span under the context the span starts with.
func Start(ctx context.Context, opts Options) (*Runtime, error) {
	logLevel, err := parseLogLevel(opts.LogLevel)
	if err != nil {
		return nil, err
	}
	logWriter := opts.LogWriter
	if logWriter == nil {
		logWriter = os.Stderr
	}
	logFormat, err := flagvalue.Optional(LogFormatFlagName, opts.LogFormat, logFormatText, logFormatText, logFormatJSON)
	if err != nil {
		return nil, err
	}

	options := handlerOptions(logLevel, recordedRedaction(ctx))
	var logger *slog.Logger
	human := true
	if logFormat == logFormatJSON {
		logger = slog.New(slog.NewJSONHandler(logWriter, options))
		human = false
	} else {
		logger = slog.New(slog.NewTextHandler(logWriter, options))
	}
	logger = logger.With("correlation_id", newCorrelationID(), "command", opts.Command)

	globalStateMu.Lock()
	previousLogger := slog.Default()
	slog.SetDefault(logger)

	observer, shutdown, err := startOTel(ctx, opts)
	if err != nil {
		slog.SetDefault(previousLogger)
		globalStateMu.Unlock()
		return nil, err
	}
	if observer != nil {
		observer = redactingObserver{observer}
	}
	shutdown = joinShutdown(shutdown, func(context.Context) error {
		slog.SetDefault(previousLogger)
		globalStateMu.Unlock()
		return nil
	})

	metrics, err := startMetricsServer(opts.MetricsAddr)
	if err != nil {
		_ = shutdown(ctx)
		return nil, err
	}
	if metrics != nil {
		observer = combineObservers(observer, metrics)
		shutdown = joinShutdown(shutdown, metrics.Shutdown)
		logger.Info("metrics endpoint started", "addr", opts.MetricsAddr, "path", "/metrics")
	}

	if observer == nil {
		observer = migrator.NoopObserver{}
	}

	return &Runtime{
		logger:   logger,
		observer: observer,
		human:    human,
		shutdown: shutdown,
	}, nil
}

// Logger returns the command logger.
func (r *Runtime) Logger() *slog.Logger {
	if r == nil || r.logger == nil {
		return slog.Default()
	}
	return r.logger
}

// ShareWithRun makes the command logger the log of the run ctx carries, so the
// warnings the run aggregates, and the objects they count, are written through
// it with the command's level, format and fields; see [rundiag.UseLogger].
func (r *Runtime) ShareWithRun(ctx context.Context) {
	rundiag.UseLogger(ctx, r.Logger(), !r.HumanOutput())
}

// Observer returns the migration observer.
func (r *Runtime) Observer() migrator.Observer {
	if r == nil || r.observer == nil {
		return migrator.NoopObserver{}
	}
	return r.observer
}

// HumanOutput reports whether the command should keep its traditional stdout
// report. JSON logging mode disables human output so every stdout line remains
// parseable JSON.
func (r *Runtime) HumanOutput() bool {
	return r == nil || r.human
}

// Stop shuts the runtime of a command down when the run ends, within
// [ShutdownTimeout], and logs a warning when that fails. The export belongs to
// the run that ended, so it outlives the context of the command.
func (r *Runtime) Stop() {
	ctx, cancel := context.WithTimeout(context.Background(), ShutdownTimeout)
	defer cancel()
	if err := r.Shutdown(ctx); err != nil {
		r.Logger().Warn("failed to shut down observability", "error", err)
	}
}

// Shutdown flushes and closes observability resources.
func (r *Runtime) Shutdown(ctx context.Context) error {
	if r == nil || r.shutdown == nil {
		return nil
	}
	var err error
	r.once.Do(func() {
		err = r.shutdown(ctx)
	})
	return err
}

// Emitter writes human output in text mode and structured log messages in JSON
// mode.
type Emitter struct {
	out    io.Writer
	logger *slog.Logger
	human  bool
}

// NewEmitter returns an output adapter for a command.
func NewEmitter(out io.Writer, runtime *Runtime) Emitter {
	if out == nil {
		out = os.Stdout
	}
	logger := slog.Default()
	human := true
	if runtime != nil {
		logger = runtime.Logger()
		human = runtime.HumanOutput()
	}
	return Emitter{
		out:    out,
		logger: logger,
		human:  human,
	}
}

// NewOutputWriter returns a writer for subprocess output. Text mode preserves
// the original stream; JSON mode logs complete lines as structured records.
func NewOutputWriter(out io.Writer, runtime *Runtime, msg string) io.Writer {
	if out == nil {
		out = os.Stdout
	}
	if runtime == nil || runtime.HumanOutput() {
		return out
	}
	if msg == "" {
		msg = "command output"
	}
	return &lineLogWriter{
		logger: runtime.Logger(),
		msg:    msg,
	}
}

// ObserveNoopMigration records a migration command span that intentionally does
// not enter the migrator execution path.
func ObserveNoopMigration(ctx context.Context, observer migrator.Observer, name string, attrs ...migrator.ObservationAttribute) {
	if observer == nil {
		observer = migrator.NoopObserver{}
	}
	_, span := observer.StartSpan(ctx, name, attrs...)
	span.End(nil)
}

// Println emits a line.
func (e Emitter) Println(args ...any) {
	if e.human {
		fmt.Fprintln(e.out, args...)
		return
	}
	msg := strings.TrimSpace(fmt.Sprintln(args...))
	if msg != "" {
		e.logger.Info(msg)
	}
}

// Printf emits a formatted line.
func (e Emitter) Printf(format string, args ...any) {
	if e.human {
		fmt.Fprintf(e.out, format, args...)
		return
	}
	msg := strings.TrimSpace(fmt.Sprintf(format, args...))
	if msg != "" {
		e.logger.Info(msg)
	}
}

// Info emits a structured lifecycle event.
func (e Emitter) Info(msg string, attrs ...any) {
	if e.human {
		fmt.Fprintln(e.out, msg)
		return
	}
	e.logger.Info(msg, attrs...)
}

func parseLogLevel(value string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("invalid --%s value %q: expected debug, info, warn, or error", LogLevelFlagName, value)
	}
}

// EnvironmentLogLevelSet reports whether PTAH_LOG_LEVEL names a level. An
// empty value names none, and neither does one the --log-level flag refuses.
func EnvironmentLogLevelSet() bool {
	value := os.Getenv(LogLevelEnvVar)
	_, err := parseLogLevel(value)
	return err == nil && strings.TrimSpace(value) != ""
}

func newCorrelationID() string {
	var bytes [8]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(bytes[:])
}

func joinShutdown(first, second func(context.Context) error) func(context.Context) error {
	if first == nil {
		return second
	}
	if second == nil {
		return first
	}
	return func(ctx context.Context) error {
		err := first(ctx)
		if secondErr := second(ctx); secondErr != nil && err == nil {
			err = secondErr
		}
		return err
	}
}

type compositeObserver []migrator.Observer

func combineObservers(observers ...migrator.Observer) migrator.Observer {
	combined := make(compositeObserver, 0, len(observers))
	for _, observer := range observers {
		if observer != nil {
			combined = append(combined, observer)
		}
	}
	if len(combined) == 0 {
		return nil
	}
	if len(combined) == 1 {
		return combined[0]
	}
	return combined
}

func (o compositeObserver) StartSpan(ctx context.Context, name string, attrs ...migrator.ObservationAttribute) (context.Context, migrator.ObservationSpan) {
	spans := make([]migrator.ObservationSpan, 0, len(o))
	for _, observer := range o {
		nextCtx, span := observer.StartSpan(ctx, name, attrs...)
		ctx = nextCtx
		if span != nil {
			spans = append(spans, span)
		}
	}
	return ctx, compositeSpan(spans)
}

func (o compositeObserver) AddCounter(ctx context.Context, name string, value int64, attrs ...migrator.ObservationAttribute) {
	for _, observer := range o {
		observer.AddCounter(ctx, name, value, attrs...)
	}
}

func (o compositeObserver) RecordDuration(ctx context.Context, name string, duration time.Duration, attrs ...migrator.ObservationAttribute) {
	for _, observer := range o {
		observer.RecordDuration(ctx, name, duration, attrs...)
	}
}

type compositeSpan []migrator.ObservationSpan

func (s compositeSpan) SetAttributes(attrs ...migrator.ObservationAttribute) {
	for _, span := range s {
		span.SetAttributes(attrs...)
	}
}

func (s compositeSpan) End(err error) {
	for _, span := range s {
		span.End(err)
	}
}

type lineLogWriter struct {
	mu     sync.Mutex
	logger *slog.Logger
	msg    string
	buf    []byte
}

func (w *lineLogWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.buf = append(w.buf, p...)
	for {
		idx := slices.Index(w.buf, '\n')
		if idx < 0 {
			break
		}
		w.logLine(string(w.buf[:idx]))
		w.buf = append(w.buf[:0], w.buf[idx+1:]...)
	}
	return len(p), nil
}

// Flush logs any buffered partial line.
func (w *lineLogWriter) Flush() {
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(w.buf) == 0 {
		return
	}
	w.logLine(string(w.buf))
	w.buf = w.buf[:0]
}

func (w *lineLogWriter) logLine(line string) {
	line = strings.TrimSpace(line)
	if line == "" {
		return
	}
	w.logger.Info(w.msg, "output", line)
}

// OutputMode selects the streams for migration logs and run documents.
type OutputMode struct {
	// LogFormat is the requested log encoding.
	LogFormat string
	// JSONDocument reserves standard output for one machine-readable document.
	JSONDocument bool
}

// LogWriter reserves stdout for a command's document. A command without a
// document can stream JSON log records there instead.
func (mode OutputMode) LogWriter(stdout, stderr io.Writer) io.Writer {
	if flagvalue.Is(mode.LogFormat, logFormatJSON) && !mode.JSONDocument {
		return stdout
	}
	return stderr
}
