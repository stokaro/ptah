package migrationsdrift

import (
	"bytes"
	"fmt"
	"io"
	"sync"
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
