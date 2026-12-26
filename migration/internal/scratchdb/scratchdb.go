// Package scratchdb provisions one disposable database per test case on a
// server the caller already named. It sits under migration/dbtest, which needs
// each case to run against state no other case can see, and it exists because
// sharing one connection between cases makes a suite's result depend on the
// order its cases happened to run in.
package scratchdb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/devdocker"
	"ptah.run/migration/internal/scratchdb/isolators"
)

// ErrNoIsolation reports that the dialect a URL names has no way to give one
// case a database of its own here.
//
// It is a refusal rather than a downgrade. Running cases against one shared
// database when they asked not to would make a suite pass or fail on the order
// two of them happened to reach a table.
var ErrNoIsolation = errors.New("this dialect has no per-case database isolation")

// abandonedDropTimeout bounds the removal of a database that was created but
// not handed to a caller.
const abandonedDropTimeout = 30 * time.Second

// Scratch is one disposable database and the means to remove it.
type Scratch struct {
	url string
	// dropFrom is the server URL the database is dropped through, and name
	// the database; both are empty for a database the server did not create.
	dropFrom string
	name     string
	// release removes what an engine's own isolation provisioned, and is nil
	// for a database the server created.
	release func() error
}

// URL is the address of the disposable database.
func (s *Scratch) URL() string {
	if s == nil {
		return ""
	}
	return s.url
}

// Close removes the database this provisioned. Its error names the database,
// so a caller can tell the operator what is left on the server.
//
// It is safe on a nil receiver and safe to call twice, so a caller may defer it
// beside the constructor without knowing which path ran.
func (s *Scratch) Close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if s.release != nil {
		release := s.release
		s.release = nil
		return release()
	}
	if s.name == "" {
		return nil
	}
	name, from := s.name, s.dropFrom
	s.name, s.dropFrom = "", ""
	return dropDatabase(ctx, from, name)
}

// Provision creates a disposable database on the server baseURL names.
//
// SQLite gets a file of its own in a temporary directory rather than a database
// on the named file, because a SQLite URL names one database rather than a
// server. The server engines create a database beside the one the URL names and
// return an address for it; Close removes what was created.
//
// An engine a provider serves gets its realm from the provider, when ctx
// carries an owner that creates realms for the URL's scheme
// ([devdocker.RealmOwner]): the connection to such a URL is the provider's,
// and so is the way to give it a database of its own, as YDB, which has no
// SQL that creates a database, gets a directory the connection treats as its
// whole database. That owner is asked before any built-in isolation, as
// [devdocker.Resolve] asks it.
//
// A dialect this cannot isolate returns [ErrNoIsolation], so a caller refuses
// rather than silently sharing. So does a provider that creates no realm in
// the database the URL names.
func Provision(ctx context.Context, baseURL string) (*Scratch, error) {
	if owner := devdocker.RealmOwner(ctx, baseURL); owner != nil {
		return provisionRealm(ctx, owner, baseURL)
	}
	dialect, err := atlasurl.DialectFromURL(baseURL)
	if err != nil {
		return nil, fmt.Errorf("read the dialect of the scratch server URL: %w", err)
	}

	if isolate, found := isolation(dialect); found {
		url, release, err := isolate(ctx, baseURL)
		if err != nil {
			return nil, err
		}
		return &Scratch{url: url, release: release}, nil
	}
	if createsDatabases(dialect) {
		return provisionServerDatabase(ctx, baseURL)
	}
	return nil, fmt.Errorf("%w: %s", ErrNoIsolation, dialect)
}

// provisionRealm enters a realm the provider creates in the database baseURL
// names. A URL that comes back unchanged names a database the provider gives
// no realm in, and sharing it between cases is what isolation exists to
// prevent.
func provisionRealm(ctx context.Context, owner devdocker.ExternalRealms, baseURL string) (*Scratch, error) {
	realmURL, release, err := owner.EnterRealm(ctx, baseURL)
	if err != nil {
		return nil, fmt.Errorf("create a scratch dev realm: %w", err)
	}
	if realmURL == baseURL {
		release()
		return nil, fmt.Errorf("%w: the provider creates no realm in the database this URL names", ErrNoIsolation)
	}
	return &Scratch{url: realmURL, release: func() error {
		release()
		return nil
	}}, nil
}

// isolation returns the engine's own way to give a case a database, for an
// engine whose server does not create one.
func isolation(dialect string) (func(context.Context, string) (string, func() error, error), bool) {
	name := platform.NormalizeDialect(dialect)
	for _, service := range isolators.All() {
		if name != "" && service.Dialect == name {
			return service.Isolate, true
		}
	}
	return nil, false
}

// createsDatabases reports whether the dialect's server creates and drops a
// database per case, as its descriptor states.
func createsDatabases(dialect string) bool {
	described, _ := platform.Lookup(dialect)
	return described.DevRealm.ScratchDatabase
}

// provisionServerDatabase creates a database on the server and returns an
// address for it.
//
// The name carries random bytes rather than a counter, because two runs of a
// suite against one server overlap in continuous integration and a counter
// would collide between them rather than within one of them.
func provisionServerDatabase(ctx context.Context, baseURL string) (*Scratch, error) {
	name, err := scratchName()
	if err != nil {
		return nil, err
	}

	connection, err := dbschema.ConnectToDatabase(ctx, baseURL)
	if err != nil {
		return nil, fmt.Errorf("connect to the scratch server: %w", err)
	}
	defer connection.Close()

	// Unquoted, and the name is what makes that safe: it is generated here from
	// hex digits and an underscore, never taken from a caller, so it can carry
	// neither an identifier's quoting nor a statement separator. Quoting it
	// would need the engine's own spelling -- double quotes on PostgreSQL,
	// backticks on MySQL -- and a name that needs none avoids choosing.
	if _, err := connection.ExecContext(ctx, "CREATE DATABASE "+name); err != nil {
		return nil, fmt.Errorf("create scratch database %q: %w", name, err)
	}

	scratchURL, err := atlasurl.WithDatabaseName(baseURL, name)
	if err == nil {
		err = confirmDatabase(ctx, scratchURL, name)
	}
	if err != nil {
		// The caller gets no Scratch to close, so the database is removed here,
		// also when the check failed because ctx was canceled.
		dropCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), abandonedDropTimeout)
		defer cancel()
		return nil, errors.Join(
			fmt.Errorf("address the scratch database %q: %w", name, err),
			dropDatabase(dropCtx, baseURL, name),
		)
	}
	return &Scratch{url: scratchURL, dropFrom: baseURL, name: name}, nil
}

// confirmDatabase refuses a URL whose session is not in the database name. A
// case run there would write to a database the caller keeps: a URL may name
// its database where the rename does not reach, and a proxy may route a name
// elsewhere.
func confirmDatabase(ctx context.Context, scratchURL, name string) error {
	connection, err := dbschema.ConnectToDatabase(ctx, scratchURL)
	if err != nil {
		return fmt.Errorf("connect to it: %w", err)
	}
	defer connection.Close()

	described, _ := platform.Lookup(platform.NormalizeDialect(connection.Info().Dialect))
	var connected string
	if err := connection.QueryRowContext(ctx, described.DevRealm.Query).Scan(&connected); err != nil {
		return fmt.Errorf("read the database the session is in: %w", err)
	}
	if connected != name {
		return fmt.Errorf("the URL made for it connects to database %q, so a case would run there", connected)
	}
	return nil
}

// dropDatabase removes the database name through the server baseURL names.
//
// Dropping runs against the server rather than the database being removed:
// an engine refuses to drop the database a session is currently using. An
// engine with a removal of its own, which ends the other sessions still
// connected, is looked up by the dialect the connection reports rather than
// the one the URL spells, since a postgres:// URL can reach a server that
// speaks the protocol and refuses PostgreSQL's drop options.
func dropDatabase(ctx context.Context, baseURL, name string) error {
	connection, err := dbschema.ConnectToDatabase(ctx, baseURL)
	if err != nil {
		return fmt.Errorf("connect to drop scratch database %s: %w", name, err)
	}
	defer connection.Close()

	dialect := platform.NormalizeDialect(connection.Info().Dialect)
	for _, removal := range isolators.Removals() {
		if dialect != "" && removal.Dialect == dialect {
			if err := removal.Drop(ctx, connection, name); err != nil {
				return fmt.Errorf("drop scratch database %s: %w", name, err)
			}
			return nil
		}
	}
	if _, err := connection.ExecContext(ctx, dropDatabaseStatement(dialect, name)); err != nil {
		return fmt.Errorf("drop scratch database %s: %w", name, err)
	}
	return nil
}

// dropDatabaseStatement is the DROP DATABASE of name on an engine with no
// removal of its own. It ends as every drop of the engine's cleanup does
// (descriptor.Cleanup.DropTail), so a scratch database goes the way the
// cleanup drops one: on ClickHouse with SYNC and the settings that lift the
// limits on the size of a dropped table.
func dropDatabaseStatement(dialect, name string) string {
	described, _ := platform.Lookup(dialect)
	return "DROP DATABASE " + name + described.Cleanup.DropTail()
}

// scratchName is the identifier a scratch database carries.
//
// Lowercase hex and one underscore. PostgreSQL folds an unquoted identifier to
// lowercase and a MySQL database name is a directory name on some platforms, so
// a name needing neither quoting nor case preservation survives both -- and an
// unquoted statement then needs no per-engine quoting spelling at all.
func scratchName() (string, error) {
	raw := make([]byte, 8)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("generate a scratch database name: %w", err)
	}
	return "ptah_scratch_" + hex.EncodeToString(raw), nil
}

// CanIsolate reports whether Provision can give a case its own database on the
// server baseURL names, with the realm owners ctx carries.
//
// It asks the question without creating anything, so a caller refuses a whole
// run before provisioning rather than failing partway through it: a suite whose
// third case cannot be isolated must not first create two databases and apply a
// schema to each. Whether a provider creates a realm in the database a URL
// names is the provider's answer, which only entering one gives, so Provision
// refuses a URL it creates none in.
func CanIsolate(ctx context.Context, baseURL string) error {
	if baseURL == "" || devdocker.RealmOwner(ctx, baseURL) != nil {
		return nil
	}
	dialect, err := atlasurl.DialectFromURL(baseURL)
	if err != nil {
		return fmt.Errorf("read the dialect of the scratch server URL: %w", err)
	}
	if _, found := isolation(dialect); found || createsDatabases(dialect) {
		return nil
	}
	return fmt.Errorf("%w: %s", ErrNoIsolation, dialect)
}
