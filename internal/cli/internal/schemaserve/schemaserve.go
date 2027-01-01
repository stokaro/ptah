// Package schemaserve serves a live view of a schema and the database it
// describes.
//
// It is the second surface of stokaro/ptah#1857 and deliberately the second:
// it renders the schema through internal/schemadoc rather than through markup
// of its own, so the served page and the exported document cannot disagree
// about what a schema looks like. A copy would agree on the day it was made
// and not the day after (stokaro/ptah#1863).
//
// What it adds is what only means something over time: drift between the
// declared schema and the live database, refreshed while a person is watching.
//
// It is read-only by construction. Every route answers GET and HEAD and nothing
// else, and no code path here writes to the database. A dashboard that can
// apply a migration is a different security question, and running one on a
// machine that holds production credentials should not also mean it can change
// production.
package schemaserve

import (
	"context"
	"errors"
	"fmt"
	"html"
	"net/http"
	"strings"
	"sync"
	"time"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/schemaops"
	"ptah.run/internal/enumrebuild"
	"ptah.run/internal/ociartifact"
	"ptah.run/internal/readscope"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/schemadoc"
	"ptah.run/internal/schemaload"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/undecidednote"
	"ptah.run/migration/safety"
	"ptah.run/migration/schemadiff"
)

// Options configures the served view.
type Options struct {
	// Runtime selects the model services shared by this handler's requests.
	Runtime schemaops.Runtime
	// DatabaseURL is the database to compare against. Required.
	DatabaseURL string
	// RootDirs names the declared schema as Go annotation roots.
	RootDirs []string
	// SchemaFiles names the declared schema as files, and combines with
	// RootDirs. Each is re-read on every request, exactly as an annotation root
	// is re-scanned, so the page shows what its source says now.
	//
	// [Handler] refuses an artifact reference, in a registry or in object
	// storage. Re-reading on a timer is the whole contract here, and an
	// artifact satisfies neither half of it:
	// pulling on every request puts a registry on a schedule nobody asked for,
	// and pulling once serves a copy that stopped matching the reference from a
	// page whose only reason to exist is freshness (stokaro/ptah#3103).
	SchemaFiles []string
	// Schemas limits the read to named schemas.
	Schemas []string
	// Include keeps on both sides of every comparison only the objects its
	// selectors name, as `ptah schema diff --include` does. Empty keeps all.
	Include []string
	// IncludeSource names where Include was written, for the refusal of a
	// selection that selects nothing.
	IncludeSource string
	// Exclude leaves the objects its selectors name out of both sides of every
	// comparison, as `ptah schema diff --exclude` does. A selector that
	// matches nothing writes no warning, since the page is regenerated on
	// every request.
	Exclude []string
	// HistoryTables is [atlasschema.LiveSelection.HistoryTables], which every
	// comparison reads.
	HistoryTables revisiontable.Tables
	// IgnoredExtensions names extensions the comparison leaves alone, as
	// `ignore_extensions` in ptah.yaml does.
	IgnoredExtensions []string
	// DiffPolicy is [schemaops.CompareOptions.DiffPolicy].
	DiffPolicy atlasschema.DiffPolicy
	// Title heads the page.
	Title string
	// Refresh is how often the page reloads itself. Zero means never, which is
	// what a reader who wants a stable page asks for.
	Refresh time.Duration
	// ConnectTimeout bounds each comparison, so a database that stops answering
	// makes the page say so rather than hang.
	ConnectTimeout time.Duration
	// Now supplies the time a snapshot is stamped with. Nil uses the clock; a
	// test supplies its own so the page it asserts on is the page it rendered.
	Now func() time.Time
}

// observation is one comparison, kept so the page can say when it last managed
// to reach the database rather than only what it found.
type observation struct {
	At       time.Time
	Findings []safety.Finding
	Highest  safety.Severity
	// Undecided are the declared objects the comparison withheld because the
	// read did not describe their kind. They are counted in Findings too, so a
	// page that could not look never says the database matches.
	Undecided schemadiff.Diagnostics
	// NotCompared are the objects the database holds of a kind nothing compares.
	// They are not findings, so a page with no finding says what it did not
	// cover rather than that the database matches.
	NotCompared []catalog.UnmodeledObject
	// NotPlanned names each enum whose values stand in another order, which no
	// plan changes. It is not a finding either.
	NotPlanned []string
	// Undescribed are the schemas whose tables count as removed only because
	// nobody named the schema. Their removals are findings, and without this
	// they read like the removal of a table somebody dropped from the schema.
	Undescribed []schemascope.Undescribed
	Err         error
	Schema      *schemaSnapshot
}

// schemaSnapshot is the declared schema as the page renders it, resolved with
// the comparison so a reader is never shown a schema from one moment and drift
// from another.
type schemaSnapshot struct {
	Sidebar string
	Content string
}

// ErrRegistrySchemaSource reports an artifact schema source, oci:// or in
// object storage, asked of a view that re-reads its schema on every request.
// See [Options.SchemaFiles].
var ErrRegistrySchemaSource = errors.New("artifact schema source cannot be served")

// Handler serves the dashboard.
func Handler(ctx context.Context, opts Options) (http.Handler, error) {
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return nil, err
	}
	if strings.TrimSpace(opts.DatabaseURL) == "" {
		return nil, fmt.Errorf("database URL is required")
	}
	// Refused where the server starts rather than on the first request, so an
	// operator watching a command they just ran is told, instead of a page
	// nobody has opened yet.
	if err := refuseRegistrySource(opts.SchemaFiles); err != nil {
		return nil, err
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.ConnectTimeout <= 0 {
		opts.ConnectTimeout = dbcli.DefaultConnectTimeout
	}
	server := &server{opts: opts}
	mux := http.NewServeMux()
	mux.Handle("/", readOnly(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { server.page(ctx, w, r) })))
	return mux, nil
}

// refuseRegistrySource reports the first artifact schema source, naming the
// command that takes one.
func refuseRegistrySource(schemaFiles []string) error {
	for _, schemaFile := range schemaFiles {
		if !ociartifact.IsArtifactRef(schemaFile) {
			continue
		}
		return fmt.Errorf(
			"%w: %q: this view re-reads its schema on every request, "+
				"so run \"ptah schema drift --schema-file %s\", which pulls once and answers once",
			ErrRegistrySchemaSource, schemaFile, schemaFile,
		)
	}
	return nil
}

// readOnly refuses every method that could mean a change.
//
// The refusal is here rather than in each route so a route added later inherits
// it, which is the property that matters: the guarantee should not depend on
// the next person remembering.
func readOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "this dashboard is read-only", http.StatusMethodNotAllowed)
			return
		}
		next.ServeHTTP(w, r)
	})
}

type server struct {
	pending *comparison
	opts    Options
	mu      sync.Mutex
	last    *observation
}

type comparison struct {
	done   chan struct{}
	result observation
}

// The comparison belongs to the server so one client leaving cannot cancel
// a catalog read that another client is waiting for.
func (s *server) compare(ctx context.Context) *comparison {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending != nil {
		return s.pending
	}
	pending := &comparison{done: make(chan struct{})}
	s.pending = pending
	go func() {
		bounded, cancel := context.WithTimeout(ctx, s.opts.ConnectTimeout)
		defer cancel()
		pending.result = s.observe(bounded)
		s.mu.Lock()
		s.pending = nil
		close(pending.done)
		s.mu.Unlock()
	}()
	return pending
}

func (s *server) page(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/favicon.ico" {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	read := s.compare(ctx)
	select {
	case <-read.done:
	case <-r.Context().Done():
		return
	}
	current := read.result
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	// The page is regenerated on every request, so a cached copy would show a
	// reader drift that has since been fixed.
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write([]byte(s.render(current)))
}

// observe compares the declared schema against the database, keeping the last
// successful schema render so a database that stops answering leaves the page
// showing the schema and an explicit failure rather than an empty screen.
func (s *server) observe(ctx context.Context) observation {
	result, err := schemaops.Compare(readscope.LeaveOutWithSetting(ctx, dbcli.ProjectFile), schemaops.CompareOptions{
		Runtime:           s.opts.Runtime,
		Source:            schemaload.Options{RootDirs: s.opts.RootDirs, SchemaFiles: s.opts.SchemaFiles},
		DatabaseURL:       s.opts.DatabaseURL,
		Schemas:           s.opts.Schemas,
		Include:           s.opts.Include,
		IncludeSource:     s.opts.IncludeSource,
		Exclude:           s.opts.Exclude,
		HistoryTables:     s.opts.HistoryTables,
		IgnoredExtensions: s.opts.IgnoredExtensions,
		ConnectTimeout:    s.opts.ConnectTimeout,

		DiffPolicy: s.opts.DiffPolicy,
	})
	if err != nil {
		return observation{At: s.opts.Now(), Err: err, Schema: s.previousSchema()}
	}
	current := observationOf(result, s.opts.Now())
	sidebar, content, renderErr := schemadoc.Page(result.Generated, schemadoc.Options{Title: s.opts.Title})
	if renderErr == nil {
		current.Schema = &schemaSnapshot{Sidebar: sidebar, Content: content}
	}
	s.remember(current)
	return current
}

// observationOf grades one comparison for the page. The declared objects the
// read could not check join the findings, so a page that could not look never
// says the database matches.
func observationOf(result *schemaops.CompareResult, at time.Time) observation {
	findings := append(safety.ClassifySchemaDiff(result.Diff), undecidednote.Findings(result.Undecided)...)
	return observation{
		At:          at,
		Findings:    findings,
		Highest:     safety.Highest(findings),
		Undecided:   result.Undecided,
		NotCompared: result.NotCompared(),
		NotPlanned:  enumrebuild.KeptOrders(result.Diff),
		Undescribed: result.Undescribed,
	}
}

func (s *server) remember(current observation) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.last = &current
}

func (s *server) previousSchema() *schemaSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.last == nil {
		return nil
	}
	return s.last.Schema
}

func escape(value string) string { return html.EscapeString(value) }
