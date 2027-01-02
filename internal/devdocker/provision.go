package devdocker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"ptah.run/internal/chreplayprofile"
	"ptah.run/internal/devreference"
	"ptah.run/internal/replaytrust"
)

// ContainerLabel marks every container this package starts. It exists so an
// operator can find and remove a container a killed process left behind:
// `docker rm -f $(docker ps -aq --filter label=ptah-dev)`.
const ContainerLabel = "ptah-dev"

// runLabel is the label every container this process starts carries: the
// [ContainerLabel] key with a value no other process draws. A daemon is often
// shared, by several runs on one machine or by several machines, so the key
// alone cannot say which of its containers this process started; see
// [RunLabel].
var runLabel = sync.OnceValue(func() string {
	return ContainerLabel + "=" + strings.ToLower(rand.Text())
})

// RunLabel returns the `key=value` label of the containers this process
// starts. Filtering on it -- `docker ps --filter label=<RunLabel>` -- finds
// this process's containers and no other's, so a container this process left
// behind can be removed without touching a dev database another run is using.
// The value is the same for the life of the process.
func RunLabel() string {
	return runLabel()
}

// containerNamePrefix begins every container name. The remainder is random, so
// two invocations running at the same time cannot collide on a name -- which
// they would, deterministically, if the name were derived from the URL.
const containerNamePrefix = "ptah-dev-"

// defaultReadyTimeout bounds how long a freshly started server is waited for.
// A first-run MySQL image initializes its data directory before it listens, so
// this is generous; the wait ends as soon as a connection succeeds.
const defaultReadyTimeout = 2 * time.Minute

// removeTimeout bounds the container removal. It is short because removal runs
// on a context detached from the caller's -- including a canceled one -- and a
// hung docker daemon must not turn cleanup into a hang.
const removeTimeout = 30 * time.Second

// readyPollInterval is how often a starting server is probed.
const readyPollInterval = 250 * time.Millisecond

// stoppedCheckInterval is how often the readiness wait asks whether the
// container still runs; see [waitReady].
const stoppedCheckInterval = time.Second

// stoppedLogLines is how much of a stopped container's log a readiness failure
// quotes: enough to hold an init script's error and the line that named it.
const stoppedLogLines = 20

// ErrPortNotRead is wrapped by a [Runner.Start] error when the container was
// created and the port the runtime published for it could not be read. A
// container that exits during init leaves the runtime's port table, so the
// read fails, and [Runner.Stopped] then says why the container ended.
var ErrPortNotRead = errors.New("read published port")

// ContainerGone is what [Runner.Stopped] answers for a container the runtime
// does not have, such as one that was removed.
const ContainerGone = "the container is gone"

// ErrNoContainer reports a container name the daemon does not know.
var ErrNoContainer = errors.New("no such container")

// ConfiguredRunner can pass entrypoint arguments and volume mounts at start.
// A runtime without this capability must refuse a request for either.
type ConfiguredRunner interface {
	StartConfigured(ctx context.Context, name, image, containerPort string, env, command, volumes []string) (string, error)
}

// Runner is the container runtime this package drives.
//
// It is an interface on the consumer side so the lifecycle -- naming, readiness,
// and above all removal on every exit path -- can be tested without a container
// runtime installed. [DockerCLI] is the only implementation shipped.
type Runner interface {
	// Available reports why containers cannot be started, or nil when they can.
	Available(ctx context.Context) error
	// Start runs image detached under name, publishing containerPort on a
	// loopback port the runtime chooses, and returns the published host:port.
	// An error after the container was created, when its port could not be
	// read, wraps [ErrPortNotRead].
	Start(ctx context.Context, name, image, containerPort string, env []string) (hostPort string, err error)
	// Remove deletes the container, whether or not it is still running. It must
	// succeed when the container is already gone.
	Remove(ctx context.Context, name string) error
	// Stopped describes how the container ended when it no longer runs: its
	// exit code and the end of its log. It answers "" while the container
	// runs, [ContainerGone] when the runtime has no such container, and an
	// error when the runtime could not say.
	Stopped(ctx context.Context, name string) (string, error)
	// Build builds image from build, tagging it with image.
	Build(ctx context.Context, image string, build Build) error
	// RemoveImage deletes the image tag. It must succeed when the image is
	// already gone.
	RemoveImage(ctx context.Context, image string) error
}

// ReadyFunc reports whether a provisioned database is accepting connections.
type ReadyFunc func(ctx context.Context, rawURL string) error

// DatabaseCreator creates database on the server serverURL connects to, unless
// it exists already. dialect is the server's.
type DatabaseCreator func(ctx context.Context, serverURL, dialect, database string) error

// BaselineRunner runs a docker block's baseline SQL on the database rawURL
// connects to. dialect is the server's.
type BaselineRunner func(ctx context.Context, rawURL, dialect, baseline string) error

// Options configures [Provision]. The zero value drives the `docker` CLI and
// probes readiness with a real connection.
type Options struct {
	// Runner starts and removes containers. Defaults to [DockerCLI].
	Runner Runner
	// Ready probes a provisioned database. Defaults to [Connectable].
	Ready ReadyFunc
	// CreateDatabase creates the database a URL naming an image asks for,
	// once the server is ready; see [Spec.CreatesDatabase]. Defaults to
	// [CreateDatabase].
	CreateDatabase DatabaseCreator
	// RunBaseline runs a docker block's baseline once the database exists;
	// see [Declaration.Baseline]. Defaults to [RunBaseline].
	RunBaseline BaselineRunner
	// ReadyTimeout bounds the readiness wait. Defaults to two minutes.
	ReadyTimeout time.Duration
	// ReleaseAttempts bounds how many times the release function returned by
	// [Resolve] retries a removal the runtime refused. Defaults to three.
	ReleaseAttempts int
	// ReleaseRetryDelay spaces those attempts. Defaults to one second.
	ReleaseRetryDelay time.Duration
	// DeclaredDisposable is the operator's statement that a URL which is not a
	// docker:// one names a server the run owns as a whole, as a server
	// [Provision] starts is. [Resolve] records such a URL for [RunOwned] until
	// its release runs. It is what [DisposableServerDeclared] resolved, and it
	// changes nothing for a docker:// URL, whose server is the run's own
	// already.
	DeclaredDisposable bool
	// Name names the container. Empty draws a name no other run can choose, so
	// only a caller whose container outlives the run states one. The Runner of
	// such a caller must not remove a container of that name it did not start:
	// [Provision] calls Remove after a start that failed, and the name being
	// taken is one reason for that.
	Name string
	// BeforeBaseline judges the database before the scripts and the baseline of
	// a docker block run on it, and its error fails the provisioning. Nil
	// judges nothing.
	BeforeBaseline func(ctx context.Context, rawURL string) error
}

func (o Options) releaseAttempts() int {
	if o.ReleaseAttempts > 0 {
		return o.ReleaseAttempts
	}
	return defaultReleaseAttempts
}

func (o Options) releaseRetryDelay() time.Duration {
	if o.ReleaseRetryDelay > 0 {
		return o.ReleaseRetryDelay
	}
	return defaultReleaseRetryDelay
}

func (o Options) runner() Runner {
	if o.Runner != nil {
		return o.Runner
	}
	return DockerCLI{}
}

func (o Options) ready() ReadyFunc {
	if o.Ready != nil {
		return o.Ready
	}
	return Connectable
}

func (o Options) createDatabase() DatabaseCreator {
	if o.CreateDatabase != nil {
		return o.CreateDatabase
	}
	return CreateDatabase
}

func (o Options) runBaseline() BaselineRunner {
	if o.RunBaseline != nil {
		return o.RunBaseline
	}
	return RunBaseline
}

func (o Options) readyTimeout() time.Duration {
	if o.ReadyTimeout > 0 {
		return o.ReadyTimeout
	}
	return defaultReadyTimeout
}

// Instance is a running dev database. Close removes its container and must be
// called on every path, including error paths; [Resolve] returns a release
// function that does so.
type Instance struct {
	url       string
	container string
	// image is the image tag this run built, removed with the container. It is
	// empty when the run started an image it did not build.
	image  string
	runner Runner
	closed bool
}

// URL is the directly connectable URL of the provisioned database.
func (i *Instance) URL() string {
	if i == nil {
		return ""
	}
	return i.url
}

// Container is the name of the container backing the instance. It is reported
// in diagnostics and is what an operator would remove by hand.
func (i *Instance) Container() string {
	if i == nil {
		return ""
	}
	return i.container
}

// Close removes the container. It is safe to call more than once, and a call
// that fails leaves the instance retryable.
//
// The `closed` flag is set only after the runtime confirms removal. Setting it
// first is the obvious spelling and it is wrong in the direction that leaks: a
// `docker rm` that fails transiently or times out would leave the container
// running while every later Close returned success, and the deferred release
// the consumers use is exactly such a later call. A dev database is reset
// destructively and holds a copy of the operator's schema; one left running is
// not a tidiness problem.
//
// The removal runs on a context detached from any the caller may have canceled:
// a canceled command must still clean up after itself, and a removal issued on
// an already-canceled context would be refused before it reached the daemon.
func (i *Instance) Close() error {
	if i == nil || i.closed {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(context.Background()), removeTimeout)
	defer cancel()
	if err := i.runner.Remove(ctx, i.container); err != nil {
		return fmt.Errorf("remove dev database container %s: %w", i.container, err)
	}
	// After the container, which holds the image while it exists. A removal
	// refused here leaves the instance open, so a retry removes the image;
	// removing the container again then finds nothing and succeeds.
	if i.image != "" {
		if err := i.runner.RemoveImage(ctx, i.image); err != nil {
			return fmt.Errorf("remove dev database image %s: %w", i.image, err)
		}
	}
	i.closed = true
	forgetProvisioned(i.url)
	forgetStartingPoint(i.url)
	return nil
}

// runOwned records the connectable URL of every server this run owns as a
// whole: each one this process started and has not yet removed, and each one
// the operator declared disposable, until the release [Resolve] returned for
// it runs. [RunOwned] reads it, and [Provisioned] the servers it started.
//
// A URL is counted rather than stored once, because one command can resolve
// the same declared URL twice, one call inside the other, and the inner
// release must not end the outer one's declaration.
var runOwned = struct {
	sync.Mutex
	urls map[string]int
	// provisioned counts the subset of urls that [Provision] started, which
	// [Provisioned] reads.
	provisioned map[string]int
}{urls: make(map[string]int), provisioned: make(map[string]int)}

func recordRunOwned(rawURL string) {
	runOwned.Lock()
	defer runOwned.Unlock()
	runOwned.urls[rawURL]++
}

func forgetRunOwned(rawURL string) {
	runOwned.Lock()
	defer runOwned.Unlock()
	forget(runOwned.urls, rawURL)
}

func recordProvisioned(rawURL string) {
	runOwned.Lock()
	defer runOwned.Unlock()
	runOwned.urls[rawURL]++
	runOwned.provisioned[rawURL]++
}

func forgetProvisioned(rawURL string) {
	runOwned.Lock()
	defer runOwned.Unlock()
	forget(runOwned.urls, rawURL)
	forget(runOwned.provisioned, rawURL)
}

func forget(counts map[string]int, rawURL string) {
	counts[rawURL]--
	if counts[rawURL] <= 0 {
		delete(counts, rawURL)
	}
}

// RunOwned reports whether rawURL connects to a server this run owns as a
// whole: one [Provision] started and has not yet removed, or one the operator
// declared disposable (see [DisposableServerEnvVar]) whose [Resolve] release
// has not yet run.
//
// It answers from what was recorded, not from the shape of the URL. A consumer
// that received the URL from [Resolve] and handed it on still gets the answer.
// A provisioned server's URL carries the per-instance password, which nothing
// outside this process knows, so an ordinary server URL never matches one.
//
// A dev database replay reads it to decide how much of the server a migration
// may change. A server the run owns is disposable as a whole; any other server
// may hold databases and roles that are not the run's.
func RunOwned(rawURL string) bool {
	runOwned.Lock()
	defer runOwned.Unlock()
	return runOwned.urls[rawURL] > 0
}

// Provisioned reports whether rawURL connects to a server [Provision] started
// in this process and has not yet removed: the part of [RunOwned] that the
// run discards. A server the operator declared disposable is the run's own,
// but it outlives the run, so what the run leaves on the objects its reset
// keeps is read by the next run.
func Provisioned(rawURL string) bool {
	runOwned.Lock()
	defer runOwned.Unlock()
	return runOwned.provisioned[rawURL] > 0
}

// Provision starts a dev database for rawURL and waits until it accepts
// connections. The caller owns the returned instance and must Close it.
//
// Every failure after the container starts removes it before returning, so a
// refused image, a server that never becomes ready, and a canceled context all
// leave nothing behind. That is the whole reason the readiness wait is here and
// not in the caller: a caller that received a container and then failed its own
// wait would have to know to remove it, and one of them would eventually not.
func Provision(ctx context.Context, rawURL string, opts Options) (*Instance, error) {
	spec, err := Parse(rawURL)
	if err != nil {
		return nil, err
	}
	runner := opts.runner()
	if err := runner.Available(ctx); err != nil {
		return nil, err
	}
	if spec.Anonymous() {
		if err := refuseRemoteRuntime(ctx, runner, spec); err != nil {
			return nil, err
		}
	}
	if spec.declaration.ReadyTimeout > 0 {
		opts.ReadyTimeout = spec.declaration.ReadyTimeout
	}
	if opts.Ready == nil && spec.engine.Ready != nil {
		opts.Ready = spec.engine.Ready
	}
	name := opts.Name
	if name == "" {
		if name, err = containerName(); err != nil {
			return nil, err
		}
	}
	var built string
	if build := spec.declaration.Build; build != nil {
		if err := runner.Build(ctx, spec.Image, *build); err != nil {
			// Nothing is removed: a build that fails tags nothing, and a tag
			// of the same name that exists is not this run's to remove.
			return nil, fmt.Errorf("build dev database image %s: %w", spec.Image, err)
		}
		built = spec.Image
	}
	// Generated per instance rather than fixed. A remote daemon publishes on
	// every interface of its host, so a known superuser password on the
	// ephemeral port would let any peer that finds it read the replayed schema
	// or write to it and corrupt a lint or diff result. See [passwordBytes].
	password, err := devPassword()
	if err != nil {
		return nil, err
	}
	hostPort, err := spec.start(ctx, runner, name, password)
	if err != nil {
		// Asked before the removal, which takes the container's log with it.
		err = explainStartFailure(ctx, runner, name, spec.Image, err)
		// Start may have created the container before failing to publish or
		// inspect it -- `docker run` succeeding and `docker port` failing leaves
		// a live container behind -- so removal is attempted regardless of where
		// it stopped, and with the same bounded retry every other exit path
		// uses. This is the third branch of the same question, and the answer
		// is spelled once so a fourth cannot get a weaker one.
		releaseInstance(&Instance{container: name, image: built, runner: runner}, opts)
		return nil, err
	}
	instance := &Instance{
		url:       spec.URL(hostPort, password),
		container: name,
		image:     built,
		runner:    runner,
	}
	// The wait probes the server, not the operator's parameters; see
	// [Spec.ReadyURL] for the two minutes that distinction is worth.
	readyURL := spec.ReadyURL(hostPort, password)
	stopped := func(ctx context.Context) (string, error) { return runner.Stopped(ctx, name) }
	if err := waitReady(ctx, readyURL, stopped, opts); err != nil {
		// The same bounded retry the release uses, not a single discarded
		// Close. On this path the caller receives no instance, so nothing else
		// is left holding a handle to the container: a removal refused here
		// leaks it permanently, with no later call able to retry. That is the
		// defect Close was just fixed for, on the branch Close is not reached
		// from.
		releaseInstance(instance, opts)
		return nil, fmt.Errorf("dev database %s did not become ready: %w", spec.Image, err)
	}
	if spec.CreatesDatabase() {
		if err := opts.createDatabase()(ctx, readyURL, spec.Dialect, spec.Database); err != nil {
			releaseInstance(instance, opts)
			return nil, fmt.Errorf("create database %q in dev database %s: %w", spec.Database, spec.Image, err)
		}
	}
	if err := spec.initialize(ctx, opts, hostPort, password); err != nil {
		releaseInstance(instance, opts)
		return nil, err
	}
	recordProvisioned(instance.url)
	if spec.fromBlock {
		recordStartingPoint(instance.url)
	}
	return instance, nil
}

func (s Spec) initialize(ctx context.Context, opts Options, hostPort, password string) error {
	if opts.BeforeBaseline != nil {
		if err := opts.BeforeBaseline(ctx, s.BaselineURL(hostPort, password)); err != nil {
			return err
		}
	}
	for i, script := range s.declaration.Init {
		if err := opts.runBaseline()(ctx, s.BaselineURL(hostPort, password), s.Dialect, script); err != nil {
			return fmt.Errorf("run initialization script %d on dev database %s: %w", i+1, s.Image, err)
		}
	}
	if baseline := s.declaration.Baseline; baseline != "" {
		if err := opts.runBaseline()(ctx, s.BaselineURL(hostPort, password), s.Dialect, baseline); err != nil {
			return fmt.Errorf("run the baseline on dev database %s: %w", s.Image, err)
		}
	}
	return nil
}

func (s Spec) start(ctx context.Context, runner Runner, name, password string) (string, error) {
	command := s.declaration.Command
	if len(command) == 0 {
		command = s.engine.Command
	}
	if len(command) == 0 && len(s.declaration.Volumes) == 0 {
		return runner.Start(ctx, name, s.Image, s.Port(), s.Env(password))
	}
	configured, ok := runner.(ConfiguredRunner)
	if !ok {
		return "", errors.New("container runtime cannot configure commands or volumes")
	}
	return configured.StartConfigured(ctx, name, s.Image, s.Port(), s.Env(password), slices.Clone(command), slices.Clone(s.declaration.Volumes))
}

// explainStartFailure returns the error a failed [Runner.Start] of the
// container name, run from image, is reported with. A container that exits
// during init can be gone from the port table before Start reads its port,
// and the error that says so hides why it exited: where the port could not be
// read and the container has stopped, the run reports the stop as the
// readiness wait does. Every other error keeps the error Start returned, and
// so does a container the runtime says still runs, cannot describe, or does
// not have: `docker run` created the container, so one that is gone was
// removed by something else, which says nothing about why the port could not
// be read.
//
// The question is bounded as the removal is, so a daemon that stalls here
// cannot keep the removal that follows from running.
func explainStartFailure(ctx context.Context, runner Runner, name, image string, err error) error {
	if !errors.Is(err, ErrPortNotRead) {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, removeTimeout)
	defer cancel()
	reason, stoppedErr := runner.Stopped(ctx, name)
	if stoppedErr != nil {
		slog.Debug("could not ask how the dev database container ended; reporting the start error",
			"container", name, "error", stoppedErr)
		return err
	}
	if reason == "" || reason == ContainerGone {
		return err
	}
	return fmt.Errorf("dev database %s did not become ready: %w", image, stoppedBeforeReady(reason))
}

// stoppedBeforeReady reports a container that stopped, for reason, before the
// server in it accepted a connection.
func stoppedBeforeReady(reason string) error {
	return fmt.Errorf("the container stopped before the server answered: %s", reason)
}

// RemoteHoster is the part of a [Runner] that says where the container runtime
// publishes a port. [DockerCLI] implements it.
type RemoteHoster interface {
	// RemoteHost names the machine the runtime runs on when that is another
	// machine, where a published port is reachable from every machine that
	// reaches the host, and answers "" for a runtime on this one.
	RemoteHost(ctx context.Context) (string, error)
}

// refuseRemoteRuntime refuses to start a server that takes every connection
// without a credential on a container runtime that is on another machine.
//
// On another machine the port is published on every interface of that host
// (see endpoint.go), and the per-instance password that makes that safe for
// the other engines cannot be set: local-ydb accepts anonymous connections
// whatever its root password is. Any machine that reaches the host could then
// read the replayed schema or change it under the run. A runner that cannot
// say where it publishes is refused too, since the answer is the one thing
// that makes the start safe.
func refuseRemoteRuntime(ctx context.Context, runner Runner, spec Spec) error {
	hoster, ok := runner.(RemoteHoster)
	if !ok {
		return fmt.Errorf("docker://%s starts a server that takes connections without a credential, "+
			"and the container runtime cannot say whether it runs on this machine", spec.Engine)
	}
	host, err := hoster.RemoteHost(ctx)
	if err != nil {
		return err
	}
	if host == "" {
		return nil
	}
	return fmt.Errorf("docker://%s starts %s, which takes every connection without a credential, and the "+
		"container runtime runs on %s, where the database would be published on every interface for the life of "+
		"the command; point DOCKER_HOST at a container runtime on this machine, or pass a directly connectable dev "+
		"database URL", spec.Engine, spec.Image, host)
}

// ResolvedPerRun reports whether [Resolve] may hand back, for rawURL, a database
// the URL does not name as written: a docker URL, whose server Resolve starts,
// and a URL of an engine whose provider in ctx creates dev realms
// ([RealmOwner]), whose dev database is a realm Resolve creates. Such a URL
// cannot be compared with another database by its text. The question is
// asked of the connection Resolve's URL opens instead, as
// [ptah.run/internal/devlock.EnsureDistinct] asks it, which also refuses a
// database declared disposable, where Resolve creates no realm, when it is
// the database it must not be.
func ResolvedPerRun(ctx context.Context, rawURL string) bool {
	return IsURL(rawURL) || RealmOwner(ctx, rawURL) != nil
}

// Resolve returns a directly connectable dev database URL for rawURL, together
// with a release function the caller must always call.
//
// A URL that is not a `docker://` one is returned untouched, so a consumer can
// call this unconditionally on whatever value its `--dev-url` carries. That is
// deliberate: this is the one seam every dev database consumer shares, and a
// consumer that had to decide first would be a consumer that could forget to.
// With [Options.DeclaredDisposable] set, such a URL is recorded for [RunOwned]
// in the form a consumer connects with, trimmed of surrounding space, and the
// release ends the record. Without it the release does nothing.
//
// An executable provider selected in ctx ([WithExternal]) takes the URLs of
// its engines: a docker URL in either form, `docker://<engine>/...` or
// `docker+<engine>://...`, is the provider's to provision, and a URL of an
// engine whose provider creates dev realms ([ExternalRealms]), such as YDB,
// where SQL cannot create a database, is entered as a realm the provider
// creates in the database the URL names and removes on release. A server the
// operator declared disposable is the run's whole and gets no realm: its
// database is the dev database.
//
// When ctx trusts the SQL the run executes ([replaytrust.With]), the URL
// handed back, in every form above, is recorded for [replaytrust.Trusted]
// until the release runs. Trust changes nothing about which server the run
// owns, so [RunOwned] answers as it would without it.
//
// Where ctx carries ClickHouse profile settings the replay keeps
// ([chreplayprofile.With]), a URL that does not fit them is refused before
// anything is provisioned ([chreplayprofile.CheckURL]).
func Resolve(ctx context.Context, rawURL string, opts Options) (string, func(), error) {
	if err := chreplayprofile.CheckURL(ctx, rawURL); err != nil {
		return "", func() {}, err
	}
	resolved, release, err := resolve(ctx, rawURL, opts)
	if err != nil || !replaytrust.From(ctx) {
		return resolved, release, err
	}
	forget := replaytrust.Record(resolved)
	return resolved, func() {
		forget()
		release()
	}, nil
}

// resolve is [Resolve] without the trust record.
func resolve(ctx context.Context, rawURL string, opts Options) (string, func(), error) {
	if devreference.IsReference(rawURL) {
		_, _, err := devreference.Lookup(rawURL)
		return rawURL, func() {}, err
	}
	if owner, _ := externalFor(ctx, rawURL); owner != nil {
		return resolveExternal(ctx, owner, rawURL)
	}
	if !IsURL(rawURL) {
		if !opts.DeclaredDisposable {
			if owner := RealmOwner(ctx, rawURL); owner != nil {
				return enterExternalRealm(ctx, owner, rawURL)
			}
			return rawURL, func() {}, nil
		}
		declared := strings.TrimSpace(rawURL)
		recordRunOwned(declared)
		return rawURL, sync.OnceFunc(func() { forgetRunOwned(declared) }), nil
	}
	instance, err := Provision(ctx, rawURL, opts)
	if err != nil {
		return "", func() {}, err
	}
	return instance.URL(), func() { releaseInstance(instance, opts) }, nil
}

// defaultReleaseAttempts bounds how many times a release retries a removal the
// runtime refused. Most consumers call the release exactly once, from a defer,
// so a removal that fails there has no later caller to retry it; the retry
// lives here rather than relying on one existing.
const defaultReleaseAttempts = 3

// defaultReleaseRetryDelay spaces those attempts. A daemon that is briefly busy
// answers the second attempt; one that is down is not worth waiting for while
// the operator's command is trying to exit.
const defaultReleaseRetryDelay = time.Second

// releaseInstance removes the container, retrying a refused removal, and
// reports a container it could not remove by the name an operator would need
// to remove it by hand.
func releaseInstance(instance *Instance, opts Options) {
	attempts := opts.releaseAttempts()
	var err error
	for attempt := range attempts {
		err = instance.Close()
		if err == nil {
			return
		}
		if attempt < attempts-1 {
			time.Sleep(opts.releaseRetryDelay())
		}
	}
	slog.Warn("failed to remove the provisioned dev database container; remove it by hand",
		"container", instance.Container(),
		"attempts", attempts,
		"sweep", "docker rm -f $(docker ps -aq --filter label="+RunLabel()+")",
		"error", err)
}

// waitReady polls until the database accepts a connection, the deadline passes,
// the container stops, or the caller's context ends.
//
// A container that exits during its init never answers, so without the
// stopped check the wait spent its whole deadline on a dial that could not
// succeed, and reported a timeout instead of the exit. Measured with an image
// whose init script failed: the container exited after a few seconds, and the
// run reported `dial error: timeout` two minutes later (stokaro/ptah#4053). The
// check runs once per [stoppedCheckInterval] rather than once per probe, since
// each one is a `docker inspect`.
//
// Every probe runs on a context carrying the readiness deadline, not on the
// caller's. The deadline check between probes is not enough on its own: the
// default probe opens a real connection, and a container whose port is
// published but whose server never answers leaves it stalled inside a TCP or
// database handshake. The caller's context is normally the command's, which is
// unbounded, so control would never return to the check and the documented
// timeout would not bound anything. Measured against a remote daemon before
// this change, a probe that could never succeed still returned on its own; a
// probe that HANGS is the case the check cannot see.
func waitReady(
	ctx context.Context,
	rawURL string,
	stopped func(context.Context) (string, error),
	opts Options,
) error {
	timeout := opts.readyTimeout()
	deadline := time.Now().Add(timeout)
	waitCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	ready := opts.ready()
	ticker := time.NewTicker(readyPollInterval)
	defer ticker.Stop()
	var last error
	nextStoppedCheck := time.Now()
	for {
		if err := ready(waitCtx, rawURL); err == nil {
			return nil
		} else {
			last = err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out after %s: %w", timeout, last)
		}
		if !time.Now().Before(nextStoppedCheck) {
			nextStoppedCheck = time.Now().Add(stoppedCheckInterval)
			// A runtime that cannot say is not an answer: the wait goes on
			// and the deadline still bounds it.
			if reason, err := stopped(waitCtx); err == nil && reason != "" {
				return stoppedBeforeReady(reason)
			}
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), last)
		case <-ticker.C:
		}
	}
}

// devPassword returns a fresh superuser password for one container.
//
// Hex rather than raw bytes because the value travels through a container
// environment variable and a URL userinfo field, where a `@`, `:` or `/` would
// have to be escaped correctly in three places by three different consumers.
func devPassword() (string, error) {
	secret := make([]byte, passwordBytes)
	if _, err := rand.Read(secret); err != nil {
		return "", fmt.Errorf("generate dev database password: %w", err)
	}
	return hex.EncodeToString(secret), nil
}

// containerName returns a name no concurrent invocation can also choose.
func containerName() (string, error) {
	suffix := make([]byte, 8)
	if _, err := rand.Read(suffix); err != nil {
		return "", fmt.Errorf("generate dev database container name: %w", err)
	}
	return containerNamePrefix + hex.EncodeToString(suffix), nil
}

// DockerCLI drives the `docker` command-line client.
//
// The client is used rather than the Docker HTTP API so that this package adds
// no module dependency and inherits the operator's existing DOCKER_HOST,
// context and credential configuration without restating any of it.
type DockerCLI struct {
	// Labels are the `key=value` labels of the containers it starts. Empty
	// uses [RunLabel], which marks a container as one the run removes.
	Labels []string
}

// RemoteHost names the host of a container runtime on another machine, and
// answers "" for one on this machine; see [RemoteHoster].
func (d DockerCLI) RemoteHost(ctx context.Context) (string, error) {
	endpoint, _, err := d.resolveEndpoint(ctx)
	if err != nil {
		return "", err
	}
	if !endpoint.remote {
		return "", nil
	}
	return endpoint.host, nil
}

// Available reports an actionable error when no usable container runtime is
// reachable, naming which of the two problems it is: no client installed, or a
// client that cannot reach a daemon.
func (DockerCLI) Available(ctx context.Context) error {
	if _, err := exec.LookPath("docker"); err != nil {
		return errors.New(
			"a docker:// dev database URL needs a container runtime, and no `docker`" +
				" client was found on PATH; install Docker or pass a directly" +
				" connectable dev database URL instead",
		)
	}
	cmd := exec.CommandContext(ctx, "docker", "info", "--format", "{{.ServerVersion}}")
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf(
			"a docker:// dev database URL needs a running container runtime, and"+
				" `docker info` failed: %s: %w", strings.TrimSpace(string(out)), err,
		)
	}
	return nil
}

// Start runs the image detached with the container port published on a port the
// daemon picks, then reads back which port that was and pairs it with an
// address this process can actually reach.
//
// The port is not chosen by Ptah. Picking a free port and then binding it is a
// race two concurrent invocations lose sooner or later; letting the daemon
// allocate and asking it afterwards has no window at all.
//
// The bind address depends on where the daemon is, and getting that wrong is
// silent. A container is published on the DAEMON's interfaces, so a daemon on
// another machine that binds loopback is reachable from that machine and from
// nowhere else -- while `docker port` still answers `127.0.0.1:<port>`, which
// this process would resolve against its own loopback. Measured on 2026-08-13
// with `DOCKER_HOST=ssh://remote-dev`: the container came up on the remote host
// as `127.0.0.1:32768->5432/tcp`, `nc -z 127.0.0.1 32768` succeeded there and
// failed here, and the run spent its full two-minute readiness budget before
// reporting `connection refused`.
func (d DockerCLI) Start(ctx context.Context, name, image, containerPort string, env []string) (string, error) {
	return d.StartConfigured(ctx, name, image, containerPort, env, nil, nil)
}

// StartConfigured passes mounts as Docker options and command arguments after
// the image. No argument is evaluated by the host shell.
func (d DockerCLI) StartConfigured(ctx context.Context, name, image, containerPort string, env, command, volumes []string) (string, error) {
	endpoint, err := d.endpoint(ctx)
	if err != nil {
		return "", err
	}
	if len(volumes) > 0 && endpoint.remote {
		return "", errors.New("project file volumes require a local container runtime")
	}
	args := []string{
		// No --rm:  a container that exits during init keeps its log until
		// Ptah removes it, so the readiness failure can quote why. Every exit
		// path removes the container already; see [releaseInstance].
		"run", "--detach",
		"--name", name,
		// `<bind>::<container>` — the empty middle field is what asks the
		// daemon to choose the host port. `<bind>:<container>` reads the bind
		// address as the host port and is refused: `invalid hostPort: 0.0.0.0`.
		"--publish", endpoint.bindAddress() + "::" + containerPort,
	}
	environment, err := newContainerEnvironment(env)
	if err != nil {
		return "", err
	}
	labels := d.Labels
	if len(labels) == 0 {
		labels = []string{RunLabel()}
	}
	for _, label := range labels {
		args = append(args, "--label", label)
	}
	for _, volume := range volumes {
		args = append(args, "--volume", volume)
	}
	args = append(args, environment.args...)
	args = append(args, image)
	args = append(args, command...)
	// #nosec G204 -- docker is invoked with an argument list, never a shell.
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Env = append(os.Environ(), environment.process...)
	out, err := cmd.CombinedOutput()
	if err := errors.Join(err, environment.remove()); err != nil {
		return "", fmt.Errorf("start dev database container from %s: %s: %w", image, trimDockerOutput(out), err)
	}
	port, err := d.publishedPort(ctx, name, containerPort)
	if err != nil {
		return "", err
	}
	return net.JoinHostPort(endpoint.connectHost(), port), nil
}

// publishedPort asks the daemon which port it bound, and returns the port
// alone: the address to pair it with is the daemon's, not the one in the
// mapping.
//
// `docker port` prints one mapping per line and the bindings differ by bind
// address -- `127.0.0.1:32768` for a loopback publish, `0.0.0.0:59319` plus an
// `[::]:59319` twin for an all-interfaces one. Reading the port off the last
// colon is what makes all three shapes answer the same thing.
func (DockerCLI) publishedPort(ctx context.Context, name, containerPort string) (string, error) {
	out, err := exec.CommandContext(ctx, "docker", "port", name, containerPort+"/tcp").CombinedOutput()
	return portFromDockerPort(name, containerPort, out, err)
}

// portFromDockerPort reads the port out of what `docker port` answered for
// containerPort of the container name, out and err. Every failure wraps
// [ErrPortNotRead]: the container exists by then, so its state can say more.
func portFromDockerPort(name, containerPort string, out []byte, err error) (string, error) {
	if err != nil {
		return "", fmt.Errorf("%w of container %s: %s: %w", ErrPortNotRead, name, trimDockerOutput(out), err)
	}
	for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		mapping := strings.TrimSpace(line)
		if _, port, found := strings.Cut(mapping, ":"); found {
			// An IPv6 mapping is `[::]:59319`, so the port is after the LAST
			// colon rather than the first.
			if idx := strings.LastIndex(mapping, ":"); idx >= 0 {
				port = mapping[idx+1:]
			}
			if port != "" {
				return port, nil
			}
		}
	}
	return "", fmt.Errorf("%w of container %s: it published none for %s", ErrPortNotRead, name, containerPort)
}

// Remove deletes the container and treats an already-absent one as success, so
// a second Close or a container the daemon already reaped is not an error.
func (DockerCLI) Remove(ctx context.Context, name string) error {
	out, err := exec.CommandContext(ctx, "docker", "rm", "--force", "--volumes", name).CombinedOutput()
	if err == nil {
		return nil
	}
	if strings.Contains(string(out), "No such container") {
		return nil
	}
	return fmt.Errorf("%s: %w", trimDockerOutput(out), err)
}

// Stopped reads the container's state. A container that is not running is
// described by its exit code and the last [stoppedLogLines] lines of its log; a
// container the daemon no longer has is described as gone.
func (DockerCLI) Stopped(ctx context.Context, name string) (string, error) {
	out, err := exec.CommandContext(ctx, "docker", "inspect", "--format", "{{.State.Status}} {{.State.ExitCode}}", name).CombinedOutput()
	if err != nil {
		// Docker 29 answers `Error: no such object: <name>`; older daemons
		// capitalize it, or name a container.
		if answer := strings.ToLower(string(out)); strings.Contains(answer, "no such object") || strings.Contains(answer, "no such container") {
			return ContainerGone, nil
		}
		return "", fmt.Errorf("inspect container %s: %s: %w", name, trimDockerOutput(out), err)
	}
	status, exitCode, _ := strings.Cut(strings.TrimSpace(string(out)), " ")
	switch status {
	case "exited", "dead":
	default:
		return "", nil
	}
	// #nosec G204 -- docker is invoked with an argument list, never a shell.
	logs, err := exec.CommandContext(ctx, "docker", "logs", "--tail", strconv.Itoa(stoppedLogLines), name).CombinedOutput()
	if err != nil {
		// The exit is the answer; the log only says more about it.
		return "it exited with code " + exitCode, nil
	}
	return fmt.Sprintf("it exited with code %s; the end of its log:\n%s", exitCode, strings.TrimRight(string(logs), "\n")), nil
}

// Build runs `docker build`, tagging the result with image. An inline
// Dockerfile is passed on standard input.
func (DockerCLI) Build(ctx context.Context, image string, build Build) error {
	args := []string{"build", "--quiet", "--tag", image}
	switch {
	case build.DockerfileInline != "":
		args = append(args, "--file", "-")
	case build.Dockerfile != "":
		args = append(args, "--file", filepath.Join(build.Context, build.Dockerfile))
	}
	if build.Target != "" {
		args = append(args, "--target", build.Target)
	}
	if build.Platform != "" {
		args = append(args, "--platform", build.Platform)
	}
	buildArgs, values, err := buildArguments(slices.Sorted(maps.Keys(build.Args)), build.Args)
	if err != nil {
		return err
	}
	args = append(append(args, buildArgs...), build.Context)
	// #nosec G204 -- docker is invoked with an argument list, never a shell.
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Env = append(os.Environ(), values...)
	if build.DockerfileInline != "" {
		cmd.Stdin = strings.NewReader(build.DockerfileInline)
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%s: %w", trimDockerOutput(out), err)
	}
	return nil
}

// Container is what the daemon says about one container.
type Container struct {
	ID     string            `json:"id"`
	Name   string            `json:"name"`
	Labels map[string]string `json:"labels"`
}

// containerFormat prints a [Container] as JSON.
const containerFormat = `{"id":{{json .Id}},"name":{{json .Name}},"labels":{{json .Config.Labels}}}`

// Inspect reads the container called name. The error is [ErrNoContainer] when
// the daemon has none. The daemon also takes the first characters of an ID for a
// name, and a container found by its ID is not the one called name.
func (DockerCLI) Inspect(ctx context.Context, name string) (Container, error) {
	// #nosec G204 -- docker is invoked with an argument list, never a shell.
	out, err := exec.CommandContext(ctx, "docker", "container", "inspect", "--format", containerFormat, "--", name).CombinedOutput()
	if err != nil {
		if strings.Contains(strings.ToLower(string(out)), "no such container") {
			return Container{}, ErrNoContainer
		}
		return Container{}, fmt.Errorf("inspect container %s: %s: %w", name, trimDockerOutput(out), err)
	}
	var container Container
	if err := json.Unmarshal(out, &container); err != nil {
		return Container{}, fmt.Errorf("read container %s: %w", name, err)
	}
	// The daemon writes the name as a path.
	container.Name = strings.TrimPrefix(container.Name, "/")
	if container.Name != name {
		return Container{}, ErrNoContainer
	}
	return container, nil
}

// RemoveImage deletes the image tag and treats an absent one as success. A tag
// that another container runs from stays with that container.
func (DockerCLI) RemoveImage(ctx context.Context, image string) error {
	// #nosec G204 -- docker is invoked with an argument list, never a shell.
	out, err := exec.CommandContext(ctx, "docker", "image", "rm", image).CombinedOutput()
	if err == nil || strings.Contains(string(out), "No such image") || strings.Contains(string(out), "conflict: ") {
		return nil
	}
	return fmt.Errorf("%s: %w", trimDockerOutput(out), err)
}

// trimDockerOutput reduces a docker diagnostic to a single line so it can be
// wrapped into an error without reformatting the caller's output.
func trimDockerOutput(out []byte) string {
	fields := strings.Fields(string(out))
	return strings.Join(fields, " ")
}
