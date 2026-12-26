package migrationsdrift

import (
	"bytes"
	"fmt"
	"io"
	"sync"

	"ptah.run/internal/atlasfilter"
)

// targetHeading names a target of a run over an env's targets: its instance
// in the env's for_each expansion, or the env alone, and its database with the
// password and secret parameters hidden. The text report heads the target's
// report with it, and each line the target writes to standard error begins
// with it.
func targetHeading(env string, instance int, url string) string {
	heading := fmt.Sprintf("Env %q", env)
	if instance > 0 {
		heading = fmt.Sprintf("Instance %d of env %q", instance, env)
	}
	if url != "" {
		heading += ": " + url
	}
	return heading
}

// targetDiagnostics is standard error during a run over an env's targets.
// While a target runs, each line written to it begins with the target's
// heading, so a warning names the database it is about. Between targets it
// writes lines as they come. It is safe for concurrent use.
type targetDiagnostics struct {
	mu      sync.Mutex
	w       io.Writer
	prefix  string
	midLine bool
}

// newTargetDiagnostics returns the diagnostics writer over w.
func newTargetDiagnostics(w io.Writer) *targetDiagnostics {
	return &targetDiagnostics{w: w}
}

// begin starts the lines of the target heading names.
func (d *targetDiagnostics) begin(heading string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.prefix = heading + ": "
}

// end stops prefixing lines once a target is done.
func (d *targetDiagnostics) end() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.prefix = ""
}

// Write writes p, starting each line it begins with the current target's
// heading.
func (d *targetDiagnostics) Write(p []byte) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var b bytes.Buffer
	for rest := p; len(rest) > 0; {
		if !d.midLine {
			b.WriteString(d.prefix)
		}
		line, after, found := bytes.Cut(rest, []byte{'\n'})
		b.Write(line)
		if !found {
			d.midLine = true
			break
		}
		b.WriteByte('\n')
		d.midLine = false
		rest = after
	}
	if _, err := d.w.Write(b.Bytes()); err != nil {
		return 0, err
	}
	return len(p), nil
}

// unmatchedExcludes collects, over the targets of an env, the Exclude
// selectors each target's comparison matched nothing of, so the run warns once
// for the selectors no target matched. A selector that matched on one target
// took effect there, and a warning from each target where it matched nothing
// says it took effect nowhere.
type unmatchedExcludes struct {
	reports []atlasfilter.ExcludeReport
	sources atlasfilter.ExcludeSources
}

// record returns what one target's selection reports to, with sources naming
// where that target read each selector. A target whose comparison never
// applied its selectors records nothing and decides nothing.
func (u *unmatchedExcludes) record(sources atlasfilter.ExcludeSources) func(atlasfilter.ExcludeReport) {
	return func(report atlasfilter.ExcludeReport) {
		u.reports = append(u.reports, report)
		for selector, source := range sources {
			if _, seen := u.sources[selector]; !seen {
				if u.sources == nil {
					u.sources = make(atlasfilter.ExcludeSources)
				}
				u.sources[selector] = source
			}
		}
	}
}

// warn writes the warning for the selectors every recorded target matched
// nothing of, and nothing when there is none.
func (u *unmatchedExcludes) warn(w io.Writer) {
	selectors := u.sources.Written(atlasfilter.UnmatchedAcrossStates(u.reports...))
	if len(selectors) == 0 {
		return
	}
	fmt.Fprintf(w, "Warning: %s.\n", (&atlasfilter.UnmatchedExcludeError{
		Selectors: selectors,
		Sources:   u.sources,
		Stored:    atlasfilter.StoredSpellings(u.reports...),
		Among:     "objects on any target",
	}).Error())
}
