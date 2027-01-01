// Package devlock serializes destructive replay work by disposable database
// realm.
package devlock

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/dblock"
	"ptah.run/internal/devclean"
	"ptah.run/internal/devreference"
	"ptah.run/internal/privatelock"
)

const (
	lockRetryInterval     = 25 * time.Millisecond
	defaultReleaseTimeout = 10 * time.Second
)

var errLocked = errors.New("dev database realm is locked")

// Lock is an exclusive lock for one disposable database realm.
type Lock struct {
	restorePrepared func() error
	advisory        *dblock.Lock
	accountScope    func(context.Context) context.Context
	releaseAccount  func(context.Context) error
	file            *os.File
	// memory is the connection whose in-memory database the lock holds.
	memory *dbschema.DatabaseConnection
	// dialect and realm name the dev database the lock serializes, for the
	// error of a run that lost it.
	dialect, realm string
}

// SameRealm reports whether two live connections select the same destructive
// database realm. Network endpoints are intentionally excluded from the
// identity: aliases and replicated members cannot be proven independent before
// cleanup, so equal live database/catalog names fail closed across hosts unless
// the engine reports different cluster identifiers. A
// YDB database is named by its path and the moment its server created it, so
// two servers that each serve /local are two realms; see writerIdentity.
//
// A connection to a whole MySQL or MariaDB server holds every database on it,
// so when either side is one, the two are compared by the server they reached;
// see serverIdentity. The verbs that take a dev server refuse a dev server
// beside one database, and a dev database beside a server, before they get
// here, so this comparison is what keeps a mixed pair from reading as distinct
// on a path that does not.
//
// Two SQLite databases in memory are one realm when the connections share a
// pool or both name one shared-cache database; two private ones are two
// realms, even under one URL. See sameMemoryDatabase.
func SameRealm(
	ctx context.Context,
	left, right *dbschema.DatabaseConnection,
) (bool, error) {
	if left == nil || right == nil {
		return false, errors.New("compare dev database realms requires two database connections")
	}
	leftDialect := platform.NormalizeDialect(left.Info().Dialect)
	rightDialect := platform.NormalizeDialect(right.Info().Dialect)
	if leftDialect != rightDialect {
		return false, nil
	}
	// A private database in memory is reached only through the pool that
	// opened it, so two connections on that pool hold one database. Asking
	// each which file it holds would wait for the pool's one session while a
	// session copy of the other holds it.
	if left.SingleSession() && left.SharesPool(right) {
		return true, nil
	}
	leftRealm, rightRealm := devRealm(left), devRealm(right)
	// A whole server holds every database on it, so a server and any
	// database on the same server are one realm: compare the servers.
	if leftRealm.ServerQuery != "" && rightRealm.ServerQuery != "" && (left.Info().WholeServer || right.Info().WholeServer) {
		return sameServer(ctx, leftDialect, left, right, leftRealm, rightRealm)
	}
	return sameSelectedRealm(ctx, leftDialect, left, right, leftRealm, rightRealm)
}

// sameServer compares two connections of one dialect by the server each
// reached, for a pair in which one side is a whole server (see
// serverIdentity).
func sameServer(
	ctx context.Context,
	dialect string,
	left, right *dbschema.DatabaseConnection,
	leftRealm, rightRealm descriptor.DevRealm,
) (bool, error) {
	leftServer, err := serverIdentity(ctx, left, dialect, leftRealm)
	if err != nil {
		return false, err
	}
	rightServer, err := serverIdentity(ctx, right, dialect, rightRealm)
	if err != nil {
		return false, err
	}
	return leftServer == rightServer, nil
}

// sameSelectedRealm compares two connections of one dialect by the realm
// each selects (see realmIdentity), then two in-memory SQLite databases by
// sameMemoryDatabase, and two equal names by their cluster identifiers where
// the engine reports one.
func sameSelectedRealm(
	ctx context.Context,
	dialect string,
	left, right *dbschema.DatabaseConnection,
	leftRealm, rightRealm descriptor.DevRealm,
) (bool, error) {
	leftIdentity, err := realmIdentity(ctx, left, dialect, leftRealm)
	if err != nil {
		return false, err
	}
	rightIdentity, err := realmIdentity(ctx, right, dialect, rightRealm)
	if err != nil {
		return false, err
	}
	if leftIdentity == memoryIdentity && rightIdentity == memoryIdentity &&
		left.SingleSession() && right.SingleSession() {
		return sameMemoryDatabase(left, right)
	}
	if leftIdentity != rightIdentity || leftRealm.ClusterQuery == "" {
		return leftIdentity == rightIdentity, nil
	}
	// Separate clusters can select the same default database.
	// A cluster identifier can prove them distinct; an unavailable identifier
	// cannot, so keep the conservative refusal in that case. Replicas and
	// physical copies retain the identifier and remain protected.
	leftCluster, leftOK := clusterIdentity(ctx, left, leftRealm.ClusterQuery)
	rightCluster, rightOK := clusterIdentity(ctx, right, rightRealm.ClusterQuery)
	if leftOK && rightOK && leftCluster != rightCluster {
		return false, nil
	}
	return true, nil
}

// sameMemoryDatabase compares two connections on separate pools to SQLite
// databases in memory. Neither names a file, so neither session can say which
// database it holds, and the realm identity of both is [memoryIdentity]. A
// private database is reached only through the pool that opened it, so two
// private ones are two. A shared-cache database is reached by its name from
// every connection of the process, so the two are one when their URLs name
// it: the comparison the URL guard makes before connecting, which reads each
// URL the way the connector opens it (internal/dburlext/sqlite).
func sameMemoryDatabase(left, right *dbschema.DatabaseConnection) (bool, error) {
	same, err := atlasurl.MayAddressSameDatabase(left.Info().URL, right.Info().URL)
	if err != nil {
		return false, fmt.Errorf("compare in-memory dev database URLs: %w", err)
	}
	return same, nil
}

func clusterIdentity(ctx context.Context, conn *dbschema.DatabaseConnection, query string) (string, bool) {
	var identity sql.NullString
	if err := conn.QueryRowContext(ctx, query).Scan(&identity); err != nil {
		return "", false
	}
	return identity.String, identity.Valid && identity.String != ""
}

// Acquire locks the selected disposable database realm. A zero timeout waits
// until ctx is canceled, and a negative one does not wait: a realm another
// replay holds is refused at once, as [dblock.NoWait] is.
func Acquire(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	timeout time.Duration,
) (*Lock, error) {
	lock, err := acquireRealm(ctx, conn, timeout)
	if err != nil {
		return nil, err
	}
	if devreference.IsReference(conn.Info().URL) {
		if err := lock.prepare(ctx, conn); err != nil {
			return nil, errors.Join(err, lock.Release())
		}
	}
	return lock, nil
}

func acquireRealm(ctx context.Context, conn *dbschema.DatabaseConnection, timeout time.Duration) (*Lock, error) {
	if conn == nil {
		return nil, errors.New("dev database locking requires a database connection")
	}
	dialect := platform.NormalizeDialect(conn.Info().Dialect)
	realm := devRealm(conn)
	if realm.FileLock == fileLockLoopback {
		if err := validateLocalFileLockURL(dialect, conn.Info().URL); err != nil {
			return nil, err
		}
	}
	identity, err := realmIdentity(ctx, conn, dialect, realm)
	if err != nil {
		return nil, err
	}
	if account, ok := conn.SchemaWriter().(accountLocker); ok {
		if err := devclean.EnsureClean(ctx, conn); err != nil {
			return nil, err
		}
		scope, release, err := account.AcquireDevAccount(ctx, identity)
		if err != nil {
			return nil, err
		}
		return finishAcquire(ctx, &Lock{accountScope: scope, releaseAccount: release, dialect: dialect, realm: identity})
	}
	lockName := realmLockName(dialect, identity)
	// An executable provider's session takes the lock through the provider's
	// session locks, which dblock reaches for any provider engine.
	if dblock.Supported(dialect) || !conn.Info().Provider.IsZero() {
		advisory, err := dblock.Acquire(ctx, conn, lockName, timeout)
		if err != nil {
			return nil, fmt.Errorf("acquire dev database realm lock: %w", err)
		}
		lock, err := finishAcquire(ctx, &Lock{advisory: advisory, dialect: dialect, realm: identity})
		if err != nil {
			return nil, fmt.Errorf("acquire dev database realm lock: %w", err)
		}
		return lock, nil
	}
	if identity == memoryIdentity && conn.SingleSession() {
		err := retryLocked(ctx, timeout, "another connection of this process", func() error { return memoryRealms.tryHold(conn) })
		if err != nil {
			return nil, fmt.Errorf("acquire %s dev database realm lock: %w", dialect, err)
		}
		return finishAcquire(ctx, &Lock{memory: conn})
	}
	switch realm.FileLock {
	case fileLockLocal, fileLockLoopback:
		path, err := privatelock.Path("ptah-dev-replay-locks", lockName)
		if err != nil {
			return nil, fmt.Errorf("dev database lock directory: %w", err)
		}
		file, err := acquireFile(ctx, path, timeout)
		if err != nil {
			return nil, fmt.Errorf("acquire %s dev database realm lock: %w", dialect, err)
		}
		lock, err := finishAcquire(ctx, &Lock{file: file})
		if err != nil {
			return nil, fmt.Errorf("acquire %s dev database realm lock: %w", dialect, err)
		}
		return lock, nil
	default:
		return nil, fmt.Errorf(
			"%s replay cannot safely serialize destructive dev database use",
			dialect,
		)
	}
}

// Guard returns a context derived from ctx that ends when the realm's lock is
// lost, and settle, which stops watching and returns the error of the work
// that ran under the context: err while the lock held, and the loss otherwise
// (see [dblock.Lock.Settle]). Call settle once the work is done and before
// [Lock.Release].
//
// A server lock lives on a session of its own while the work runs on other
// connections, so the end of that session reaches the work through this
// context alone; another replay may take the realm then. A file lock and the lock
// of an in-memory database are never lost, and their context ends only with ctx.
//
// A cleanup of the dev database that runs under the context asks [MayClean]
// first. After a loss it does not run, and the error settle returns says that
// the dev database was left as it was, which one, and how to empty it.
func (l *Lock) Guard(ctx context.Context) (guarded context.Context, settle func(err error) error) {
	var advisory *dblock.Lock
	if l != nil {
		advisory = l.advisory
	}
	if l != nil && l.accountScope != nil {
		ctx = l.accountScope(ctx)
	}
	guarded, stop := advisory.Guard(ctx)
	state := &guardState{lock: advisory}
	guarded = context.WithValue(guarded, guardStateKey{}, state)
	return guarded, func(err error) error {
		defer stop()
		settled := advisory.Settle("dev database lock", "the work on the dev database", err)
		if state.skipped.Load() && dblock.IsLost(settled) {
			return fmt.Errorf("%w; %s", settled, l.leftInPlace())
		}
		return settled
	}
}

// guardStateKey carries the [guardState] of a context [Lock.Guard] returned.
type guardStateKey struct{}

// guardState is what a guarded context knows about its lock: the lock, and
// whether a cleanup was skipped because the lock was lost.
type guardState struct {
	lock    *dblock.Lock
	skipped atomic.Bool
}

// MayClean reports whether a cleanup of the dev database may run under ctx: it
// may unless ctx came from [Lock.Guard] and the realm's lock has been lost,
// which it asks the lock itself rather than the context, so a loss the context
// has not heard of yet still counts.
//
// After a loss another run may hold the realm, and a cleanup would drop what
// that run put there, silently. Left alone, the realm keeps this run's
// objects, and the next run that claims it refuses it as not clean, loudly.
// A cleanup MayClean refuses is recorded, and the guard's settle reports it.
func MayClean(ctx context.Context) bool {
	state, ok := ctx.Value(guardStateKey{}).(*guardState)
	if !ok || state.lock.Err() == nil {
		return true
	}
	state.skipped.Store(true)
	return false
}

// leftInPlace says what a run that lost the lock left behind, and how to empty
// it: the claim the next run makes refuses it with the remedy
// [devclean.NotCleanRemedy] names.
func (l *Lock) leftInPlace() string {
	return fmt.Sprintf("the %s dev database %s was left as it was, since another run may be using it now: "+
		"empty it by hand once no run uses it (ptah db drop-all empties a database), or %s",
		l.dialect, l.realm, devclean.NotCleanRemedy)
}

// Release releases the realm lock. It uses a bounded background context so a
// canceled replay does not leak a server advisory lock.
func (l *Lock) Release() error {
	if l == nil {
		return nil
	}
	if l.restorePrepared != nil {
		return errors.Join(l.restorePrepared(), l.releaseRealm())
	}
	return l.releaseRealm()
}
func (l *Lock) releaseRealm() error {
	if l.releaseAccount != nil {
		ctx, cancel := context.WithTimeout(context.Background(), defaultReleaseTimeout)
		defer cancel()
		return l.releaseAccount(ctx)
	}
	var advisoryErr error
	if l.advisory != nil {
		ctx, cancel := context.WithTimeout(context.Background(), defaultReleaseTimeout)
		advisoryErr = l.advisory.Release(ctx)
		cancel()
	}
	if l.memory != nil {
		memoryRealms.release(l.memory)
	}
	var fileErr error
	if l.file != nil {
		fileErr = errors.Join(unlockFile(l.file), l.file.Close())
	}
	return errors.Join(advisoryErr, fileErr)
}

func finishAcquire(ctx context.Context, lock *Lock) (*Lock, error) {
	if err := ctx.Err(); err != nil {
		releaseErr := lock.Release()
		return nil, errors.Join(err, releaseErr)
	}
	return lock, nil
}

// The values of descriptor.DevRealm.Identity this package reads.
const (
	identityQuery  = "query"
	identityFile   = "file"
	identityWriter = "writer"
)

// The values of descriptor.DevRealm.FileLock this package reads.
const (
	fileLockLocal    = "local"
	fileLockLoopback = "loopback"
)

// devRealm is what the descriptor of conn's dialect states about its dev
// databases, and the zero value for a dialect no descriptor describes. A
// connection an executable provider serves gets the zero value too, whatever
// a built-in descriptor of the same engine name states: the provider's
// session names its database and takes its locks, and the descriptor's query
// would run on a connection that has no database/sql operations.
func devRealm(conn *dbschema.DatabaseConnection) descriptor.DevRealm {
	if !conn.Info().Provider.IsZero() {
		return descriptor.DevRealm{}
	}
	described, _ := platform.Lookup(platform.NormalizeDialect(conn.Info().Dialect))
	return described.DevRealm
}

// realmIdentity names the dev database conn selected, the way realm says the
// engine names one. A connection that holds a whole server is named by the
// server.
func realmIdentity(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	dialect string,
	realm descriptor.DevRealm,
) (string, error) {
	if realm.ServerQuery != "" && conn.Info().WholeServer {
		return serverIdentity(ctx, conn, dialect, realm)
	}
	// A connection an executable provider serves has no descriptor here
	// (see devRealm), and its session names the database it selected.
	if realm.Identity == "" && !conn.Info().Provider.IsZero() {
		return writerIdentity(ctx, conn, dialect)
	}
	switch realm.Identity {
	case identityQuery:
		return selectedDatabase(ctx, conn, dialect, realm.Query)
	case identityFile:
		return fileIdentity(ctx, conn, dialect, realm.Query)
	case identityWriter:
		return writerIdentity(ctx, conn, dialect)
	default:
		return "", fmt.Errorf("unsupported dev database lock dialect %q", dialect)
	}
}

// maxLockNameBytes is the longest advisory lock name every engine takes.
// MySQL refuses a GET_LOCK name over 64 characters, and a character is at
// least one byte, so a name within 64 bytes is within the limit whatever its
// characters are.
const maxLockNameBytes = 64

// realmLockName names the advisory lock of the realm identity names on
// dialect. A database name may itself be 64 characters long, so where the
// readable name does not fit, the lock is named by a digest of the dialect
// and the identity. The digested form has no dialect segment, so it never
// equals a readable name, and two realms share a lock only if their digests
// collide.
func realmLockName(dialect, identity string) string {
	if name := "ptah-dev-replay:" + dialect + ":" + identity; len(name) <= maxLockNameBytes {
		return name
	}
	digest := sha256.Sum256([]byte(dialect + "\x00" + identity))
	return "ptah-dev-replay:#" + hex.EncodeToString(digest[:16])
}

// realmIdentifier is what a connection's writer says about the dev database
// its root is, for an engine whose dev database the writer names.
type realmIdentifier interface {
	RealmIdentity(ctx context.Context) (string, error)
}

// writerIdentity names the dev database a connection treats as its database
// by asking the connection's writer. On YDB that is the database, told apart
// from one of the same path on another server by the moment its server
// created it, and the dev realm in it the URL named. Two realms of one
// database are two realms, and so are a realm and the database that holds it,
// whose reads and resets leave the realms alone.
func writerIdentity(ctx context.Context, conn *dbschema.DatabaseConnection, dialect string) (string, error) {
	identifier, ok := conn.SchemaWriter().(realmIdentifier)
	if !ok {
		return "", fmt.Errorf("resolve %s dev database realm: the writer %T cannot name its realm", dialect, conn.SchemaWriter())
	}
	identity, err := identifier.RealmIdentity(ctx)
	if err != nil {
		return "", fmt.Errorf("resolve %s dev database realm: %w", dialect, err)
	}
	return identity, nil
}

// serverIdentity names the server a connection reached, whichever database it
// selected, with the realm's ServerQuery: the server's UUID on MySQL, and on
// MariaDB, which has none, its host name, port and data directory. A
// connection to a whole server has no database to name its realm by, and a
// server reached through another spelling of its address, or through a
// socket, answers the same identity (stokaro/ptah#3789).
//
// The identity is a digest, `@` and 32 hexadecimal digits, because it names
// the realm's advisory lock and the server refuses a lock name over 64
// characters; a data directory can be any length. A database name cannot
// start with `@` unquoted, and a digest collision would only make two servers
// share a lock.
func serverIdentity(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	dialect string,
	realm descriptor.DevRealm,
) (string, error) {
	var identity sql.NullString
	if err := conn.QueryRowContext(ctx, realm.ServerQuery).Scan(&identity); err != nil {
		return "", fmt.Errorf("resolve %s dev server identity: %w", dialect, err)
	}
	if !identity.Valid || strings.TrimSpace(identity.String) == "" {
		return "", fmt.Errorf("%s dev server reported no identity", dialect)
	}
	digest := sha256.Sum256([]byte(dialect + "\x00" + identity.String))
	return "@" + hex.EncodeToString(digest[:16]), nil
}

func selectedDatabase(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	dialect, query string,
) (string, error) {
	var database sql.NullString
	if err := conn.QueryRowContext(ctx, query).Scan(&database); err != nil {
		return "", fmt.Errorf("resolve %s dev database realm: %w", dialect, err)
	}
	if !database.Valid || strings.TrimSpace(database.String) == "" {
		return "", fmt.Errorf("%s dev database realm has no selected database", dialect)
	}
	return database.String, nil
}

// memoryIdentity is the realm identity of a SQLite database in memory, which
// names no file. [SameRealm] and [memoryRealms] tell two such databases apart by
// their connections.
const memoryIdentity = ":memory:"

// fileIdentity names the file that holds the dev database, whose path query
// selects, by its identity on disk, so two spellings of one path name one
// realm. An empty path is an in-memory database.
func fileIdentity(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	dialect, query string,
) (string, error) {
	var path string
	if err := conn.QueryRowContext(ctx, query).Scan(&path); err != nil {
		return "", fmt.Errorf("resolve %s dev database realm: %w", dialect, err)
	}
	if strings.TrimSpace(path) == "" {
		return memoryIdentity, nil
	}
	identity, err := filesystemIdentity(path)
	if err != nil {
		return "", fmt.Errorf("resolve %s dev database file identity: %w", dialect, err)
	}
	return identity, nil
}

func validateLocalFileLockURL(dialect, rawURL string) error {
	parsed, err := atlasurl.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("parse %s dev database URL for local locking: %w", dialect, err)
	}
	hostname := strings.TrimSuffix(strings.ToLower(parsed.Hostname()), ".")
	if hostname == "" || hostname == "localhost" {
		return nil
	}
	ip := net.ParseIP(hostname)
	if ip != nil && ip.IsLoopback() {
		return nil
	}
	return fmt.Errorf(
		"%s replay cannot safely serialize non-local dev database host %q with a local file lock",
		dialect,
		parsed.Hostname(),
	)
}

func acquireFile(ctx context.Context, path string, timeout time.Duration) (*os.File, error) {
	var file *os.File
	err := retryLocked(ctx, timeout, "another process", func() (err error) {
		file, err = tryAcquireFile(path)
		return err
	})
	return file, err
}

// retryLocked calls try until it returns something other than [errLocked], and
// returns that. A zero timeout waits until ctx ends, and a negative one tries
// once. holder names who can hold the lock.
func retryLocked(ctx context.Context, timeout time.Duration, holder string, try func() error) error {
	startedAt := time.Now()
	for {
		err := try()
		if !errors.Is(err, errLocked) {
			return err
		}
		if timeout < 0 {
			return fmt.Errorf("lock is held by %s", holder)
		}
		if timeout > 0 && time.Since(startedAt) >= timeout {
			return fmt.Errorf("lock timeout after %s", timeout)
		}
		if err := waitForRetry(ctx, startedAt, timeout); err != nil {
			return err
		}
	}
}

func tryAcquireFile(path string) (*os.File, error) {
	file, err := privatelock.Open(path)
	if err != nil {
		return nil, err
	}
	locked, err := tryLockFile(file)
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	if !locked {
		return nil, errors.Join(errLocked, file.Close())
	}
	return file, nil
}

func waitForRetry(ctx context.Context, startedAt time.Time, timeout time.Duration) error {
	wait := lockRetryInterval
	if timeout > 0 {
		remaining := timeout - time.Since(startedAt)
		if remaining <= 0 {
			return nil
		}
		wait = min(wait, remaining)
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// An account has no independent database for its advisory lock. The
// writer supplies an ownership check for each reset and for release.
type accountLocker interface {
	AcquireDevAccount(ctx context.Context, identity string) (scope func(context.Context) context.Context, release func(context.Context) error, err error)
}

// ClaimAccount locks a dedicated account even on a path that normally
// creates an independent database, such as a shadow verification.
func ClaimAccount(ctx context.Context, conn *dbschema.DatabaseConnection) (context.Context, func() error, error) {
	if conn == nil {
		return nil, nil, errors.New("claim dev account: missing database connection")
	}
	if _, ok := conn.SchemaWriter().(accountLocker); !ok {
		return ctx, nil, nil
	}
	lock, err := Acquire(ctx, conn, 0)
	if err != nil {
		return nil, nil, err
	}
	return lock.accountScope(ctx), lock.Release, nil
}
