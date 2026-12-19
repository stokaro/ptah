// Package agenttarget carries the live databases an agent may be permitted to
// inspect.
//
// A target is operator-configured and immutable for the life of the process.
// The model never supplies one: it may name a target by the identity the
// operator gave it, and nothing else. That is the whole point of the package.
//
// Before this existed, read_database took a connection URL as a tool argument.
// The model chose the resource an authorization decision was exercised on,
// which means it also chose the answer: a policy that says "an unclassified
// database is denied" decides nothing if the caller can hand over any URL and
// have it classified by the same rule. Worse, the URL itself is authority --
// it carries the credential.
//
// So the URL lives here, and leaves only to open a connection. What the model
// and the audit record see is an identity and a class.
package agenttarget

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"sort"
	"strings"

	"ptah.run/internal/agentdiag"
	"ptah.run/internal/agentpolicy"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/dburldisplay"
)

// ErrUnknown reports a target identity nothing configured matches.
var ErrUnknown = agentdiag.Sentinel(agentdiag.CodeInvalidRequest, "no such database target")

// ErrNoneConfigured reports that the process has no live database at all.
var ErrNoneConfigured = agentdiag.Sentinel(agentdiag.CodeNoDatabaseTarget,
	"no database target is configured")

// Target is one operator-configured live database.
//
// Every field is set at startup and never afterwards. There is no setter and no
// exported field: a value that a later caller could edit would be a value the
// approval it was bound to no longer describes.
type Target struct {
	id      string
	name    string
	url     string
	class   agentpolicy.DatabaseClass
	display string
}

// Config describes one target as the operator gave it.
type Config struct {
	// Name is the identity a caller may select by. It is not secret and it
	// carries no authority: two targets may not share one.
	Name string
	// URL is the connection string. It never leaves this package except to
	// open a connection.
	URL string
	// Class is the trust classification. It comes from the operator, never
	// from the URL: see [Classify].
	Class agentpolicy.DatabaseClass
}

// New builds a target, refusing a configuration that could not be authorized
// meaningfully.
func New(cfg Config) (*Target, error) {
	name := strings.TrimSpace(cfg.Name)
	if name == "" {
		return nil, errors.New("a database target needs a name: it is what an approval is bound to")
	}
	if strings.TrimSpace(cfg.URL) == "" {
		return nil, fmt.Errorf("database target %q needs a connection URL", name)
	}
	class := cfg.Class
	if class == "" {
		// Absence is not a permission. An unclassified target is denied by the
		// builtin table, which is the answer a configuration that said nothing
		// should get.
		class = agentpolicy.ClassUnclassified
	}
	if !validClass(class) {
		return nil, fmt.Errorf("database target %q has unknown class %q: want one of %s",
			name, class, strings.Join(classNames(), ", "))
	}
	return &Target{
		id:      identify(name, cfg.URL),
		name:    name,
		url:     cfg.URL,
		class:   class,
		display: display(cfg.URL),
	}, nil
}

// ID is the immutable identity an approval is bound to.
//
// It covers the name and the URL, so that repointing a name at a different
// database is a different target: an approval granted for the old one does not
// carry to the new one, which is the property a session grant needs. The URL
// counts without its password and secret parameters, so two targets that
// differ only by a credential share an identity.
func (t *Target) ID() string { return t.id }

// Name is the identity a caller selects by.
func (t *Target) Name() string { return t.name }

// Class is the trust classification the operator gave it.
func (t *Target) Class() agentpolicy.DatabaseClass { return t.class }

// Display is a sanitized description for a prompt or an audit record: driver,
// host and database name, and never a credential.
func (t *Target) Display() string { return t.display }

// URL is the connection string. It is for opening a connection and nothing
// else: it is not shown, logged, recorded or returned.
func (t *Target) URL() string { return t.url }

// Set is the collection of targets one process was configured with.
type Set struct {
	targets []*Target
	byName  map[string]*Target
}

// NewSet builds the collection, refusing duplicate names.
func NewSet(targets ...*Target) (*Set, error) {
	set := &Set{targets: targets, byName: make(map[string]*Target, len(targets))}
	for _, target := range targets {
		if _, clash := set.byName[target.Name()]; clash {
			return nil, fmt.Errorf("two database targets are named %q: a name is what an approval is bound to",
				target.Name())
		}
		set.byName[target.Name()] = target
	}
	return set, nil
}

// Len is how many targets are configured.
func (s *Set) Len() int {
	if s == nil {
		return 0
	}
	return len(s.targets)
}

// All lists the targets, in the order the operator configured them.
func (s *Set) All() []*Target {
	if s == nil {
		return nil
	}
	return append([]*Target(nil), s.targets...)
}

// Select resolves the target a caller named.
//
// An empty name selects the only target when exactly one is configured, which
// is the shape a single-database process has. It is an error when several are,
// because guessing which database an operation meant is the mistake this
// package exists to prevent.
func (s *Set) Select(name string) (*Target, error) {
	if s.Len() == 0 {
		return nil, ErrNoneConfigured
	}
	if name == "" {
		if len(s.targets) == 1 {
			return s.targets[0], nil
		}
		return nil, fmt.Errorf("name a database target: this process has %s",
			strings.Join(s.Names(), ", "))
	}
	target, known := s.byName[name]
	if !known {
		return nil, fmt.Errorf("%w: %q; this process has %s",
			ErrUnknown, name, strings.Join(s.Names(), ", "))
	}
	return target, nil
}

// Names lists the configured identities, sorted so a diagnostic reads the same
// way twice.
func (s *Set) Names() []string {
	names := make([]string, 0, s.Len())
	for _, target := range s.All() {
		names = append(names, target.Name())
	}
	sort.Strings(names)
	return names
}

// identify is the immutable identity of a name pointed at a URL.
//
// It digests the URL as [dburldisplay.Format] shows it. The identity is
// written to the audit record, and a fast digest over the password would let
// anyone who reads the record test guesses at the password offline.
func identify(name, connectionURL string) string {
	sum := sha256.Sum256([]byte(name + "\x00" + dburldisplay.Format(connectionURL)))
	return "target:" + hex.EncodeToString(sum[:])[:16]
}

// unnamedTarget is the name a target carries when neither the operator nor
// the URL names a database.
const unnamedTarget = "database"

// DefaultName is the name a target carries when the operator gives none: the
// database the URL selects, or "database" when it selects none or cannot be
// read.
//
// It is a label only. Nothing reads trust out of it: the class comes from the
// operator and from nowhere else, so a database called "production" on a host
// called "prod" is still unclassified until an operator says otherwise.
//
// A MySQL-family URL is read by the parser the connection uses. Its
// go-sql-driver form is not a URL, and in a +unix URL the path is the socket,
// so reading the path would name the target after a socket file.
func DefaultName(connectionURL string) string {
	name := ""
	displayed := dburldisplay.Format(connectionURL)
	if mysqlURL, err := atlasurl.ParseMySQLURL(displayed); err == nil {
		name = mysqlURL.Database()
	} else if parsed, err := url.Parse(displayed); err == nil {
		name = strings.Trim(parsed.Path, "/")
	}
	if name == "" {
		return unnamedTarget
	}
	return name
}

// display renders a URL without its credential.
//
// Nothing here parses a class out of the result. It is for a person reading an
// approval prompt and for an audit record, and a host name is a label somebody
// chose, not a fact about trust.
func display(connectionURL string) string {
	displayed := dburldisplay.Format(connectionURL)
	if mysqlURL, err := atlasurl.ParseMySQLURL(displayed); err == nil {
		return displayMySQL(mysqlURL)
	}
	parsed, err := url.Parse(displayed)
	if err != nil || parsed.Scheme == "" {
		// Unparseable, so nothing can be safely shown from it. The name and the
		// class are what the prompt has, which is enough to decide with.
		return "(connection details withheld)"
	}
	host := parsed.Host
	if parsed.User != nil {
		host = parsed.User.Username() + "@" + host
	}
	path := strings.TrimPrefix(parsed.Path, "/")
	if path == "" {
		return fmt.Sprintf("%s://%s", parsed.Scheme, host)
	}
	return fmt.Sprintf("%s://%s/%s", parsed.Scheme, host, path)
}

// displayMySQL renders a MySQL-family URL the way [display] renders the rest,
// from the parser the connection uses. net/url refuses the go-sql-driver form,
// and a socket URL names its database in the `database` parameter, which is the
// one parameter shown: without it the prompt would name a socket and no
// database.
func displayMySQL(mysqlURL atlasurl.MySQLURL) string {
	rendered := mysqlURL.URL()
	rendered.User = nil
	if user := mysqlURL.User(); user != "" {
		rendered.User = url.User(user)
	}
	query := url.Values{}
	if mysqlURL.Network() == "unix" && mysqlURL.Database() != "" {
		query.Set("database", mysqlURL.Database())
	}
	rendered.RawQuery = query.Encode()
	return rendered.String()
}

// validClass reports whether a class is one Ptah knows.
func validClass(class agentpolicy.DatabaseClass) bool {
	return slices.Contains(agentpolicy.DatabaseClasses(), class)
}

// classNames spells the classes for a diagnostic.
func classNames() []string {
	names := make([]string, 0, len(agentpolicy.DatabaseClasses()))
	for _, class := range agentpolicy.DatabaseClasses() {
		names = append(names, string(class))
	}
	return names
}
