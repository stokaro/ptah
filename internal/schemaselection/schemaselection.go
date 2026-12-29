// Package schemaselection derives, in one place, what a database URL says
// about the schema a run works in — and what the server resolved that to.
//
// Two callers need one of these facts each, and they are NOT the same fact:
//
//   - `migrate lint` needs to know whether the operator restricted the review
//     to a schema. Only the URL knows this.
//   - the PostgreSQL realm cleanup needs to know which schema the session
//     actually lands in, so it can tell the schema it owns from a stranger's.
//     Only the server knows this.
//
// They were derived independently, which is what stokaro/ptah#1207 is about,
// and folding them into one answer is exactly what must not happen:
// current_schema() answers "public" for a URL that named "public" AND for one
// that named nothing at all. The second case means "review the whole database"
// and reviewing only "public" there breaks parity with the community binary.
//
// So the two facts stay two, reached through one type.
//
// A third fact is answered from the URL before anything connects: the
// search_path the session starts with, read by [SessionSearchPath] from the
// `search_path` parameter and from `options` as the server reads them. It is
// where an object written without a schema is created, and it is not the
// Atlas scope either: Atlas limits a run only through the parameter, and
// reads its value as one schema name.
package schemaselection

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/dbreset"
)

// searchPathParam is the PostgreSQL-family query parameter that restricts a
// database URL to a single schema.
const searchPathParam = "search_path"

// RowQuerier is the part of *sql.DB and *sql.Tx [Selection.Resolve] needs.
// Taking the narrow interface keeps this package off the connection layer,
// which is what would otherwise import it back.
type RowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Selection is what a database URL says about the schema a run works in.
type Selection struct {
	// Raw is the search_path value exactly as the URL spells it, empty when the
	// URL carries none or is not PostgreSQL-family. Diagnostics quote this
	// rather than Scope: an operator who wrote `search_path=a,b` needs to see
	// what they wrote, and Scope is empty for that value.
	Raw string

	// Scope is the one schema analysis is restricted to, or empty when the URL
	// puts every schema of the connected database under review.
	//
	// Only the PostgreSQL-family `search_path` form is recognized, and only when
	// it names exactly one schema. Measured against the pinned community binary
	// v1.3.0 on PostgreSQL 16, with an earlier migration creating `app."Users"`
	// and `app.audit_log` and the next one dropping both:
	//
	//   - `postgres://…?search_path=public` reports no diagnostic, counts no
	//     schema change and exits 0;
	//   - the same directory through the same URL WITHOUT `search_path` reports
	//     one destructive/drop-column per dropped table and exits 1;
	//   - `search_path=public,app` is not a search-path list to that binary but
	//     one schema NAME, and it refuses the run outright with
	//     `taking database snapshot: postgres: schema "public,app" was not
	//     found`.
	//
	// The third case has no scoping behavior to match, so a comma-carrying value
	// scopes nothing here and every object stays under review.
	//
	// The value is not folded and `options` is not read, because the community
	// binary v1.4.0 does neither: on PostgreSQL 18.6, `search_path=Other` with
	// a schema `other` present is refused with `schema "Other" was not found`,
	// and `options=-csearch_path%3Dother` describes every schema of the
	// database. [SessionSearchPath] reads both, for the schema an unqualified
	// object is created in. Every other
	// dialect scopes nothing for the same reason: the boundary has not been
	// measured there, and reviewing more than the comparison tool does is the
	// safe direction.
	Scope string
}

// FromURL reads the selection a database URL carries. An unparseable URL, or
// one of a dialect whose schemas a URL does not select through search_path,
// selects nothing — which puts everything under review rather than less.
func FromURL(rawURL string) Selection {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return Selection{}
	}
	dialect, err := atlasurl.DialectFromURL(rawURL)
	if err != nil || !SelectsThroughSearchPath(dialect) {
		return Selection{}
	}
	parsed, err := atlasurl.Parse(rawURL)
	if err != nil {
		return Selection{}
	}
	return fromQuery(parsed.RawQuery)
}

// SelectsThroughSearchPath reports whether a URL of dialect selects its schema
// with the search_path query parameter, which [FromURL] reads.
func SelectsThroughSearchPath(dialect string) bool {
	return schemasOf(dialect).Selection == descriptor.SchemaSelectionSearchPath
}

// FromParsedURL is [FromURL] for a URL a caller has already parsed and whose
// dialect it has already established. Re-parsing there would give the caller
// two answers to "is this PostgreSQL" and let them drift.
func FromParsedURL(parsed *url.URL) Selection {
	if parsed == nil {
		return Selection{}
	}
	return fromQuery(parsed.RawQuery)
}

func fromQuery(rawQuery string) Selection {
	raw := strings.TrimSpace(searchPathValue(rawQuery))
	selection := Selection{Raw: raw}
	// One quoted identifier is one schema name, whatever it holds: the server
	// reads `"a,b"` as the schema a,b and `" a"` as " a".
	if name, ok := unquoteIdentifier(raw); ok {
		selection.Scope = name
		return selection
	}
	if raw == "" || strings.Contains(raw, ",") {
		return selection
	}
	selection.Scope = raw
	return selection
}

// searchPathValue is the search_path parameter of rawQuery as the driver reads
// it. pgx reads a URL's query as libpq does: a percent escape is decoded, a
// plus sign stands for itself, and of two search_path parameters the last is
// sent. Read through url.Values, which decodes a plus sign as a space and
// keeps the first, `search_path=a+b` scopes the run to the schema "a b" while
// the session selects the schema "a+b". A value that does not decode is
// skipped, since the driver refuses the URL.
func searchPathValue(rawQuery string) string {
	value := ""
	for part := range strings.SplitSeq(rawQuery, "&") {
		key, raw, _ := strings.Cut(part, "=")
		if !IsSearchPathKey(key) {
			continue
		}
		if decoded, err := url.PathUnescape(raw); err == nil {
			value = decoded
		}
	}
	return value
}

// IsSearchPathKey reports whether key, a query parameter name as a URL writes
// it, names the search_path parameter once the driver decodes it. A caller that
// removes the parameter asks this, so it removes the parameter [FromURL] reads
// and no other.
func IsSearchPathKey(key string) bool {
	name, err := url.PathUnescape(key)
	return err == nil && name == searchPathParam
}

// LiteralReadingDiffers reports the first search_path value of rawURL, as the
// URL writes it, that the pinned community binary and the server read as
// different schemas. The binary reads the value as one schema name, byte for
// byte. The server reads it as a search_path list: it trims an unquoted name,
// folds it to lower case, truncates it to 63 bytes, splits on a comma and reads
// a double quote as quoting. The two agree on a name that holds none of those,
// so a value differs when it holds the ASCII white space the server trims, a
// double quote, a comma or an upper-case letter, or is longer than 63 bytes.
// A plus sign differs too: the binary's driver decodes it as a space and
// Ptah's sends it as itself. So does `$user`, which the server reads as the
// schema named after the session's user and the binary as a schema of that
// name, refusing it with `schema "$user" was not found` where there is none.
//
// Measured on v1.4.0 against PostgreSQL 18, the binary selects " a" for
// `search_path=%20a`, "a " for `a%20` and "A" for `A`, and reads `a,b` as the
// one schema a,b, where the server reads `a` for the first three and two
// schemas for the last.
//
// A URL of a dialect that does not select through the parameter, a docker URL,
// whose search_path also names a schema the dev container's baseline creates,
// an empty value and a URL that does not parse report nothing.
func LiteralReadingDiffers(rawURL string) (string, bool) {
	if atlasurl.IsDockerURL(rawURL) {
		return "", false
	}
	dialect, err := atlasurl.DialectFromURL(rawURL)
	if err != nil || !SelectsThroughSearchPath(dialect) {
		return "", false
	}
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return "", false
	}
	for part := range strings.SplitSeq(parsed.RawQuery, "&") {
		key, value, _ := strings.Cut(part, "=")
		if !IsSearchPathKey(key) {
			continue
		}
		if literalReadingDiffers(value) {
			return value, true
		}
	}
	return "", false
}

// maxIdentifierBytes is the length the server truncates an identifier to,
// NAMEDATALEN less one.
const maxIdentifierBytes = 63

// literalReadingDiffers is [LiteralReadingDiffers] for one value as the URL
// writes it. The driver decodes a percent escape and keeps a plus sign, as
// libpq does.
func literalReadingDiffers(raw string) bool {
	if strings.Contains(raw, "+") {
		return true
	}
	decoded, err := url.PathUnescape(raw)
	if err != nil || decoded == "" {
		return false
	}
	if len(decoded) > maxIdentifierBytes || decoded == "$user" {
		return true
	}
	return strings.ContainsFunc(decoded, func(r rune) bool {
		return strings.ContainsRune(" \t\n\r\v\f", r) || r == '"' || r == ',' || ('A' <= r && r <= 'Z')
	})
}

// unquoteIdentifier reads value as one PostgreSQL quoted identifier, and
// reports whether it is one. A value of two quoted names, such as `"a","b"`,
// is not: its inner quote stands alone.
func unquoteIdentifier(value string) (string, bool) {
	inner, ok := strings.CutPrefix(value, `"`)
	if !ok {
		return "", false
	}
	inner, ok = strings.CutSuffix(inner, `"`)
	if !ok || inner == "" {
		return "", false
	}
	name := strings.ReplaceAll(inner, `""`, `"`)
	if strings.Count(inner, `"`) != 2*strings.Count(name, `"`) {
		return "", false
	}
	return name, true
}

// Realm reports whether a connection left the run at realm scope — describing
// every schema of the connected database rather than one.
//
// It is answered per dialect from the URL, NOT from the session, and the
// difference is observable. Measured on PostgreSQL 17, a URL carrying
// `options=-c search_path=extra` puts the session's `current_schema()` in
// `extra` and the pinned community binary v1.3.0 still evaluates the whole
// realm: with an empty `extra` present the not-clean gate refuses `found schema
// "extra"`. Only the `search_path` query parameter moves it to schema scope.
// Reading the session back would therefore get that URL wrong.
//
// The PostgreSQL half defers to [FromURL] above, so every caller of this
// distinction shares one answer to "did this URL restrict the run to one
// schema". A comma-carrying `search_path` selects nothing there, which lands
// here as realm scope — the direction that describes more of the database
// rather than less.
//
// MySQL-family connections answer from the connected schema instead of the URL
// because dbschema resolves the database for every URL form. An empty answer
// is a URL that names no database, which dbschema.ConnectToServer reads as the
// whole server and dbschema.ConnectToDatabase refuses (stokaro/ptah#3789).
//
// Two callers share this: the not-clean adoption gate (stokaro/ptah#1257) and
// the Atlas-compatible `schema inspect` surface (stokaro/ptah#1264), which had
// collapsed the two scopes into the connection's own schema and so described
// only one schema of a multi-schema database.
func Realm(dialect, rawURL, connectedSchema string) bool {
	switch schemasOf(dialect).Selection {
	case descriptor.SchemaSelectionMode:
		database, _ := atlasurl.DatabaseMode(rawURL)
		return database
	case descriptor.SchemaSelectionSingle:
		// One namespace, so there is no wider scope to select.
		return false
	case descriptor.SchemaSelectionSearchPath:
		return FromURL(rawURL).Scope == ""
	case descriptor.SchemaSelectionDatabase:
		return strings.TrimSpace(connectedSchema) == ""
	default:
		// A dialect whose realm boundary nobody has measured stays at schema
		// scope, which is what every such connection already describes.
		return false
	}
}

// URLScope reports the one schema a database URL limits a run to, and whether it
// limits it at all.
//
// It answers [Realm]'s question from the URL ALONE, which is the point: the
// caller that needs it has not connected yet. The pinned Atlas community binary
// v1.3.0 refuses an HCL desired state that declares more than one schema against
// a schema-limited URL, and Ptah has to refuse it before the dev database is
// reset -- destroying that database over a document the run was never going to
// read is worse than the divergence being fixed. Measured with
// `schema inspect -u file://two-schema-blocks.hcl`:
//
//	--dev-url sqlite://dv?mode=memory              exit 1, limited to "main"
//	--dev-url postgres://…/db?search_path=public   exit 1, limited to "public"
//	--dev-url mysql://…/wf823_dev                  exit 1, limited to "wf823_dev"
//	--dev-url postgres://…/db                      exit 0, not limited
//
// PostgreSQL-family URLs defer to [FromURL], so this and [Realm] cannot disagree
// there. A dialect whose boundary nobody has measured limits nothing, which
// keeps this from refusing a run the comparison tool accepts.
func URLScope(rawURL string) (scope string, limited bool) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return "", false
	}
	dialect, err := atlasurl.DialectFromURL(rawURL)
	if err != nil {
		return "", false
	}
	described, _ := platform.Lookup(dialect)
	switch described.Schemas.Selection {
	case descriptor.SchemaSelectionSingle:
		// One namespace, the default schema, so every URL is limited to it:
		// "main" on SQLite. The descriptor carries the name a diagnostic
		// prints, without the comparison rules the identifier layer adds.
		return described.DefaultSchema, true
	case descriptor.SchemaSelectionSearchPath:
		selected := FromURL(rawURL).Scope
		return selected, selected != ""
	case descriptor.SchemaSelectionDatabase:
		// The database is read by atlasurl.ParseMySQLURL, the one reader of
		// every MySQL-family URL form. A socket URL keeps its database in the
		// `database` parameter and its socket in the path, so a reader of the
		// path answered "limited to the socket file". A URL that does not parse
		// limits nothing here; connecting to it fails before anything is reset.
		parsed, err := atlasurl.ParseMySQLURL(rawURL)
		if err != nil {
			return "", false
		}
		named := parsed.Database()
		return named, named != ""
	default:
		return "", false
	}
}

// RealmConnection is the part of dbschema.DatabaseConnection [RealmSchemas]
// needs: the connection the read runs on, and the writer whose catalog lists
// the realm. Taking the narrow interface keeps this package off the connection
// layer, which is what would otherwise import it back.
type RealmConnection interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	SchemaWriter() catalog.SchemaWriter
}

// scopeCatalogWriter is a writer that offers what its engine's catalog answers
// about the schemas a connection reaches; see [dbreset.ScopeCatalog].
type scopeCatalogWriter interface {
	ScopeCatalog() dbreset.ScopeCatalog
}

// ErrNoRealmProbe reports that a connection's writer offers no catalog to list
// the schemas of its realm. A provider session serving the name of an engine
// that resolves names along a search path can lack one, where the built-in
// writer of that engine has it.
var ErrNoRealmProbe = errors.New("no realm-scope schema probe")

// RealmSchemas returns every schema a realm-scoped run describes, sorted in
// byte order. The schemas are the ones the scope catalog of q's writer lists
// (dbreset.ScopeCatalog.RealmSchemas), and caps are the capabilities q's
// session resolved.
//
// The sort is Go's rather than the server's ORDER BY, which is
// collation-dependent: measured on PostgreSQL 17 with schemas "Zed" and "app"
// present, the pinned binary walks "Zed" first, which is byte order and not
// what this database's default collation returns.
//
// A dialect whose writer offers no scope catalog is an error rather than an
// empty list. Answering "no schemas" would let a caller describe an empty
// database where the server holds one, which is the failure stokaro/ptah#1264
// is about. PostgreSQL reaches realm scope through [Realm] with a URL that
// pins no search_path, and MySQL and MariaDB with one that names no database;
// the writer of each offers a catalog.
//
// The refusal wraps [ErrNoRealmProbe].
func RealmSchemas(
	ctx context.Context,
	dialect string,
	caps capability.Capabilities,
	q RealmConnection,
) ([]string, error) {
	writer := q.SchemaWriter()
	// A writer that can enumerate schemas need not support the table
	// probes a cleanup operation requires.
	type schemaLister interface {
		RealmSchemas(context.Context, dbreset.Querier, capability.Capabilities) ([]string, error)
	}
	scoped, _ := writer.(schemaLister)
	if offering, ok := writer.(scopeCatalogWriter); ok {
		scoped = offering.ScopeCatalog()
	}
	if scoped == nil {
		return nil, fmt.Errorf("%w for dialect %q", ErrNoRealmProbe, dialect)
	}
	names, err := scoped.RealmSchemas(ctx, q, caps)
	if err != nil {
		return nil, fmt.Errorf("failed to list realm schemas: %w", err)
	}
	slices.Sort(names)
	return names, nil
}

// Resolve asks the server which schema this session actually resolved to. It is
// the fact the realm cleanup needs: the schema the writer owns, as opposed to
// the ones it may drop.
//
// A NULL or empty answer means the search_path names only schemas that do not
// exist. That is refused rather than folded back to "public": a caller who named
// a schema and silently got a different one is the failure #1198 was, and
// answering "public" would resume dropping the schemas that one does not cover.
// Ptah is pre-general-availability, so the previous fallback is not owed
// compatibility.
//
// The message names the schema, because the operator's mistake is in the URL and
// nothing downstream can say so: without it the run reaches the replay and fails
// on a CREATE TABLE with "no schema has been selected to create in", which sends
// them to their migration.
func (s Selection) Resolve(ctx context.Context, q RowQuerier) (string, error) {
	var current sql.NullString
	if err := q.QueryRowContext(ctx, "SELECT current_schema()").Scan(&current); err != nil {
		return "", fmt.Errorf("failed to resolve PostgreSQL current schema: %w", err)
	}
	if !current.Valid || current.String == "" {
		return "", s.noUsableSchema()
	}
	return current.String, nil
}

// noUsableSchema refuses a session whose search_path resolved to no schema.
//
// PostgreSQL answers NULL for a schema that does not exist and for one the role
// holds no USAGE on, so the message names both. Read as a missing schema alone,
// the second case sends the operator looking for a schema that is there.
// Measured on PostgreSQL 18.6: a role with no USAGE on public, connecting with
// no search_path at all, gets this answer, and the URL then has no value to
// quote.
func (s Selection) noUsableSchema() error {
	if s.Raw == "" {
		return errors.New("the search_path of the connecting role resolves to no schema: " +
			"each schema on it does not exist in this database or holds no USAGE privilege for the role")
	}
	// The schema the URL names, rather than its spelling: a quoted name is
	// quoted by %q again.
	return fmt.Errorf("database URL selects schema %q, which does not exist in this database "+
		"or holds no USAGE privilege for the connecting role", cmp.Or(s.Scope, s.Raw))
}

// ResolveCarried answers the same question for a connection that could not SEND
// the selection, so the session cannot be asked what it already resolved.
//
// A `?search_path=` is a startup parameter, and a transaction-pooling proxy
// refuses the connection outright for a parameter outside its allow-list rather
// than ignoring it. Ptah then reconnects without it, which leaves
// `current_schema()` answering the connection default -- `public` -- for a URL
// that named `app`. Believing that answer is the failure stokaro/ptah#1198 was,
// pointed at a different schema: the writer would treat the selected schema as
// a stranger's and drop it.
//
// The SERVER still resolves it, and that is the whole design. `set_config` with
// `is_local` applies the identical parsing the startup parameter would have,
// inside a transaction that is rolled back -- so PostgreSQL's own rule decides,
// including a list, a `$user` entry, and a schema the connected role may not
// use. Reimplementing that rule here would be a second answer to a question the
// server already answers, and the two would drift.
//
// Measured on PostgreSQL 17, which is where the values come from:
//
//	app,public     -> app
//	nosuch,public  -> public
//	nosuch         -> NULL
//
// A transaction is what makes it safe on a pooled connection: a pooler keeps one
// backend for the whole of one, and the ROLLBACK undoes the setting there. That
// is measured rather than assumed -- on PostgreSQL 17, `set_config` inside a
// transaction that rolls back leaves `current_schema()` at `public` whether
// `is_local` was true or false, because SET is transactional. `is_local` is the
// guard on the other exit: the same setting made without it and COMMITTED
// leaves the session in `app`, which on a pooler is the next client's session.
//
// The NULL is refused with the same wording the session answer uses, because
// the operator's mistake is the same one.
func (s Selection) ResolveCarried(ctx context.Context, db TxBeginner) (string, error) {
	var current sql.NullString
	err := s.carried(ctx, db, func(tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, "SELECT current_schema()").Scan(&current)
	})
	if err != nil {
		return "", fmt.Errorf("failed to resolve PostgreSQL current schema: %w", err)
	}
	if !current.Valid || current.String == "" {
		return "", s.noUsableSchema()
	}
	return current.String, nil
}

// searchPathQuery reads the schemas a name written without one resolves in,
// in the order the server searches them. current_schemas(false) names only
// schemas that exist, with a `$user` entry resolved to the role's schema where
// there is one, and leaves out pg_catalog and the session's temporary schema,
// which the server searches implicitly and which hold no declared relation.
const searchPathQuery = "SELECT s FROM unnest(current_schemas(false)) WITH ORDINALITY AS path(s, n) ORDER BY n"

// RowsQuerier is the part of *sql.DB and *sql.Tx [Selection.ResolveSearchPath]
// needs.
type RowsQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// ResolveSearchPath asks the server which schemas a name written without one
// resolves in for this session, in the order it searches them: for
// `search_path=reporting,public`, both, while [Selection.Resolve] answers
// reporting alone.
//
// Both answers are needed. An object created without a schema goes to the
// first one, but PostgreSQL resolves `order_totals` to the first schema of
// the path that has it, and prints back without a schema every relation the
// path reaches, so a policy reading public.order_totals is read back as
// `order_totals` under that path.
func (s Selection) ResolveSearchPath(ctx context.Context, q RowsQuerier) ([]string, error) {
	path, err := readSearchPath(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve PostgreSQL search path: %w", err)
	}
	return path, nil
}

// ResolveCarriedSearchPath is [Selection.ResolveSearchPath] for a connection
// that could not send the selection, resolved the way
// [Selection.ResolveCarried] resolves the schema.
func (s Selection) ResolveCarriedSearchPath(ctx context.Context, db TxBeginner) ([]string, error) {
	var path []string
	err := s.carried(ctx, db, func(tx *sql.Tx) error {
		var err error
		path, err = readSearchPath(ctx, tx)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("failed to resolve PostgreSQL search path: %w", err)
	}
	return path, nil
}

// carried runs read in a transaction whose search_path is the URL's
// selection, set with is_local and always rolled back; see
// [Selection.ResolveCarried] for why.
func (s Selection) carried(ctx context.Context, db TxBeginner, read func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	// Always rolled back: the transaction exists to scope a setting, never to
	// change anything.
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, "SELECT set_config($1, $2, true)", searchPathParam, s.Raw); err != nil {
		return err
	}
	return read(tx)
}

func readSearchPath(ctx context.Context, q RowsQuerier) ([]string, error) {
	rows, err := q.QueryContext(ctx, searchPathQuery)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var path []string
	for rows.Next() {
		var schema string
		if err := rows.Scan(&schema); err != nil {
			return nil, err
		}
		path = append(path, schema)
	}
	return path, rows.Err()
}

// TxBeginner is the part of *sql.DB [Selection.ResolveCarried] needs: a
// transaction, so the setting it makes cannot outlive it on a pooled
// connection.
type TxBeginner interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

// schemasOf is what dialect's descriptor states about its schemas. A dialect
// the registry does not know states nothing, which scopes nothing.
func schemasOf(dialect string) descriptor.Schemas {
	described, _ := platform.Lookup(dialect)
	return described.Schemas
}

// DialectDefault is the schema that owns an unqualified object when no URL
// pins one: the descriptor's default schema where it is implicit, "public" on
// PostgreSQL, CockroachDB and YugabyteDB and "main" on SQLite. It is empty for
// the MySQL family, whose schemas are databases, so only a URL can name the
// default there, and for every dialect whose descriptor does not make its
// default implicit.
func DialectDefault(dialect string) string {
	described, _ := platform.Lookup(dialect)
	if !described.Schemas.Implicit {
		return ""
	}
	return described.DefaultSchema
}
