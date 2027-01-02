package dbtest

import (
	"fmt"
	"html/template"
	"slices"
	"strconv"
	"strings"
	"time"
)

// profileNote is the sentence every rendering of a lock trace carries, so a
// reader of any format learns what a sampled trace cannot claim.
const profileNote = "locks are sampled: times are observed bounds, not acquire or release times, " +
	"and a lock held for less than the interval can be missed"

// writeProfileText renders a case profile for the text report, indented under
// the case's steps.
func writeProfileText(b *strings.Builder, profile *CaseProfile) {
	env := profile.Environment
	fmt.Fprintf(b, "    PROFILE  %s %s, sampled every %s; %s\n",
		env.Engine, env.ServerVersion, time.Duration(env.IntervalNS), profileNote)
	if len(env.Instrumentation) > 0 {
		fmt.Fprintf(b, "      installed in the case database: %s\n", strings.Join(env.Instrumentation, ", "))
	}
	if settings := settingsText(env.Settings); settings != "" {
		fmt.Fprintf(b, "      settings: %s\n", settings)
	}
	writePreparationText(b, profile.Preparation)
	if len(profile.Steps) == 0 {
		fmt.Fprintf(b, "    PROFILE  %s\n", noProfiledStep)
	}
	for _, step := range profile.Steps {
		writeStepProfileText(b, step)
	}
	for _, violation := range profile.Violations {
		fmt.Fprintf(b, "    LIMIT    %s: %s -- %s\n", violation.Step, violation.Rule, violation.Cause)
	}
	if profile.Comparison != nil {
		b.WriteString(comparisonText(profile.Comparison))
	}
}

func settingsText(settings map[string]string) string {
	names := make([]string, 0, len(settings))
	for name := range settings {
		names = append(names, name)
	}
	slices.Sort(names)
	pairs := make([]string, 0, len(names))
	for _, name := range names {
		pairs = append(pairs, name+"="+settings[name])
	}
	return strings.Join(pairs, " ")
}

func writePreparationText(b *strings.Builder, preparation ProfilePreparation) {
	fmt.Fprintf(b, "      preparation: %d step(s)", len(preparation.Steps))
	if preparation.Baseline != "" {
		fmt.Fprintf(b, ", baseline migrate_to %s", preparation.Baseline)
	}
	b.WriteString("\n")
	for _, step := range preparation.Steps {
		fmt.Fprintf(b, "        %s %s", stepText(step.Index, step.Name), step.Kind)
		if step.SHA256 != "" {
			fmt.Fprintf(b, " sha256:%s", step.SHA256[:16])
		}
		if step.RowsAffected != nil {
			fmt.Fprintf(b, ", %d row(s) affected", *step.RowsAffected)
		}
		if step.Env != "" {
			fmt.Fprintf(b, " env %s", step.Env)
		}
		for _, file := range step.Files {
			fmt.Fprintf(b, ", %s sha256:%s", file.Name, file.SHA256[:min(16, len(file.SHA256))])
		}
		b.WriteString("\n")
		if loaded := step.Dataset; loaded != nil {
			fmt.Fprintf(b, "          manifest %s sha256:%s, seed %d\n", loaded.Manifest, loaded.SHA256[:min(16, len(loaded.SHA256))], loaded.Seed)
			for _, table := range loaded.Tables {
				fmt.Fprintf(b, "          %s\n", datasetTableText(table))
			}
		}
	}
	if preparation.TablesState != MetricMeasured {
		fmt.Fprintf(b, "        tables: %s -- %s\n", preparation.TablesState, preparation.TablesReason)
		return
	}
	for _, table := range preparation.Tables {
		fmt.Fprintf(b, "        table %s: %d row(s), fingerprint %s\n", table.Table, table.Rows, table.Fingerprint)
	}
	if len(preparation.ExcludedTables) > 0 {
		fmt.Fprintf(b, "        not fingerprinted, revision history: %s\n", strings.Join(preparation.ExcludedTables, ", "))
	}
}

func stepText(index int, name string) string {
	if name == "" {
		return "step " + strconv.Itoa(index)
	}
	return "step " + strconv.Itoa(index) + " " + strconv.Quote(name)
}

func writeStepProfileText(b *strings.Builder, step StepProfile) {
	fmt.Fprintf(b, "    PROFILE  %s (%s) %s in %s\n",
		stepText(step.Index, step.Name), step.Kind, step.Outcome, durationText(step.ElapsedNS))
	for _, statement := range step.Statements {
		fmt.Fprintf(b, "      statement %s %s", statement.Label, durationText(statement.ElapsedNS))
		if statement.Error != "" {
			fmt.Fprintf(b, " failed: %s", statement.Error)
		}
		b.WriteString("\n")
	}
	locks := step.Locks
	fmt.Fprintf(b, "      locks: %s", locks.State)
	if locks.Samples != nil {
		fmt.Fprintf(b, ", %d sample(s)", *locks.Samples)
	}
	fmt.Fprintf(b, "%s\n", reasonText(locks.Reason))
	for _, lock := range locks.Locks {
		fmt.Fprintf(b, "        %s\n", lockText(lock))
	}
	rewrites := step.Rewrites
	fmt.Fprintf(b, "      rewrites: %s%s", rewrites.State, reasonText(rewrites.Reason))
	if rewrites.Count != nil {
		fmt.Fprintf(b, ", %d", *rewrites.Count)
	}
	b.WriteString("\n")
	for _, table := range rewrites.Tables {
		fmt.Fprintf(b, "        rewrote %s (%s)\n", table.Table, strings.Join(table.Reasons, ", "))
	}
	fmt.Fprintf(b, "      storage: %s%s\n", step.Storage.State, storageText(step.Storage))
	sizes := step.Sizes
	fmt.Fprintf(b, "      sizes: %s%s%s\n", sizes.State, reasonText(sizes.Reason), sizeTotalsText(sizes))
	for _, metric := range stepSpaceMetrics(step) {
		fmt.Fprintf(b, "      %s: %s\n", metric.name, byteProfileText(metric.profile))
	}
	if sizes.State != MetricMeasured {
		return
	}
	for _, table := range sizes.Tables {
		fmt.Fprintf(b, "        %s: %s -> %s (%s)\n",
			table.Table, relationBytesText(table.Before), relationBytesText(table.After), signedBytes(table.GrowthBytes))
	}
}

type namedByteProfile struct {
	name    string
	profile *ByteProfile
}

func stepSpaceMetrics(step StepProfile) []namedByteProfile {
	var metrics []namedByteProfile
	for _, metric := range []namedByteProfile{
		{"peak space (sampled)", step.PeakSpace},
		{"temporary space (sampled)", step.TemporarySpace},
		{"WAL", step.WAL},
	} {
		if metric.profile != nil {
			metrics = append(metrics, metric)
		}
	}
	return metrics
}

func byteProfileText(profile *ByteProfile) string {
	text := string(profile.State)
	if profile.Bytes != nil {
		text += ", " + formatBytes(*profile.Bytes)
	}
	return text + reasonText(profile.Reason)
}

// sizeTotalsText renders the totals of a measured size profile. A profile a
// caller built without them renders none rather than failing the report.
func sizeTotalsText(sizes SizeProfile) string {
	if sizes.State != MetricMeasured || sizes.BeforeBytes == nil || sizes.AfterBytes == nil || sizes.GrowthBytes == nil {
		return ""
	}
	return fmt.Sprintf(", %s before, %s after, stored growth %s (not peak)",
		formatBytes(*sizes.BeforeBytes), formatBytes(*sizes.AfterBytes), signedBytes(*sizes.GrowthBytes))
}

// noProfiledStep is what a profile says when the case stopped before the
// step it marked.
const noProfiledStep = "no profiled step ran: the case stopped before its first marked step"

// storageText says which relations a step gave new storage.
func storageText(storage StorageProfile) string {
	switch {
	case storage.State != MetricMeasured:
		return reasonText(storage.Reason)
	case len(storage.Changed) == 0:
		return ", no table, TOAST relation or index got new storage"
	default:
		return ", new storage for " + strings.Join(storage.Changed, ", ")
	}
}

func reasonText(reason string) string {
	if reason == "" {
		return ""
	}
	return " (" + reason + ")"
}

// lockText is one observed lock span on one line.
func lockText(lock ObservedLock) string {
	var parts []string
	subject := lock.LockType
	if lock.Relation != "" {
		subject = lock.Relation
	}
	state := "held"
	if !lock.Granted {
		state = "awaited"
	}
	parts = append(parts, fmt.Sprintf("%s on %s %s by %s, %s", lock.Mode, subject, state, lockOwner(lock), lockBounds(lock)))
	if lock.BlocksWrites {
		parts = append(parts, "blocks writes")
	}
	if lock.Preexisting {
		parts = append(parts, "preexisting relation")
	}
	if lock.HeldAfterStatement {
		parts = append(parts, "held after its statement completed")
	}
	if len(lock.BlockedBy) > 0 {
		pids := make([]string, 0, len(lock.BlockedBy))
		for _, pid := range lock.BlockedBy {
			pids = append(pids, strconv.Itoa(pid))
		}
		parts = append(parts, "blocked by pid "+strings.Join(pids, ", "))
	}
	parts = append(parts, "seen during "+strings.Join(lock.SeenDuring, "; "))
	return strings.Join(parts, ", ")
}

// lockOwner names the session of a lock, and says when it is one of the step's
// workload.
func lockOwner(lock ObservedLock) string {
	if lock.Workload {
		return fmt.Sprintf("pid %d of the workload", lock.PID)
	}
	return fmt.Sprintf("pid %d", lock.PID)
}

// lockBounds renders the bounds an observed lock span supports.
func lockBounds(lock ObservedLock) string {
	text := fmt.Sprintf("%d sample(s), at least %s", lock.Samples, durationText(lock.AtLeastNS))
	if lock.AtMostNS == nil {
		return text + ", upper bound open"
	}
	return text + ", at most " + durationText(*lock.AtMostNS)
}

func relationBytesText(bytes *RelationBytes) string {
	if bytes == nil {
		return "absent"
	}
	return fmt.Sprintf("%s (heap %s, indexes %s, toast %s)",
		formatBytes(bytes.Total), formatBytes(bytes.Heap), formatBytes(bytes.Indexes), formatBytes(bytes.TOAST))
}

// formatBytes renders a byte count with a binary unit.
func formatBytes(n int64) string {
	const unit = 1024
	if n < unit && n > -unit {
		return strconv.FormatInt(n, 10) + " B"
	}
	value := float64(n)
	for _, suffix := range []string{"KiB", "MiB", "GiB", "TiB"} {
		value /= unit
		if value < unit && value > -unit {
			return strconv.FormatFloat(value, 'f', 1, 64) + " " + suffix
		}
	}
	return strconv.FormatFloat(value, 'f', 1, 64) + " PiB"
}

func signedBytes(n int64) string {
	if n > 0 {
		return "+" + formatBytes(n)
	}
	return formatBytes(n)
}

// profileCSS is what the HTML report adds for profiles. It is added only to a
// report that carries one, so a report without profiles is unchanged.
const profileCSS = `
.profile { margin: 10px 0 0; padding: 8px 10px; border-left: 3px solid var(--border); font-size: 13px; }
.profile h3 { font: 500 12.5px var(--mono); margin: 8px 0 4px; }
.profile table { border-collapse: collapse; font: 12px var(--mono); margin: 4px 0; }
.profile td, .profile th { border-bottom: 1px solid var(--border); padding: 2px 8px 2px 0; text-align: left; vertical-align: top; }
.profile .note, .profile .state { color: var(--text-mute); }
.profile .violation { color: var(--danger); font-family: var(--mono); }
`

var profileFuncs = template.FuncMap{
	"comparison": comparisonText,
	"spacemetrics": func(step StepProfile) []map[string]string {
		var rows []map[string]string
		for _, metric := range stepSpaceMetrics(step) {
			rows = append(rows, map[string]string{"Name": metric.name, "Value": byteProfileText(metric.profile)})
		}
		return rows
	},
	"duration":       durationText,
	"sizetotals":     sizeTotalsText,
	"signed":         signedBytes,
	"relbytes":       relationBytesText,
	"bounds":         lockBounds,
	"owner":          lockOwner,
	"settings":       settingsText,
	"steplabel":      stepText,
	"join":           strings.Join,
	"note":           func() string { return profileNote },
	"short":          func(digest string) string { return digest[:min(16, len(digest))] },
	"storage":        storageText,
	"noprofiledstep": func() string { return noProfiledStep },
	"datasettable":   datasetTableText,
}

const profileTemplate = `{{define "profile"}}<div class="profile">
<div class="note">{{.Environment.Engine}} {{.Environment.ServerVersion}}, sampled every {{duration .Environment.IntervalNS}}; {{note}}</div>
{{if .Environment.Instrumentation}}<div class="note">installed in the case database: {{join .Environment.Instrumentation ", "}}</div>{{end}}
<div class="note">settings: {{settings .Environment.Settings}}</div>
<h3>Preparation{{if .Preparation.Baseline}}, baseline migrate_to {{.Preparation.Baseline}}{{end}}</h3>
<table>{{range .Preparation.Steps}}<tr><td>{{steplabel .Index .Name}}</td><td>{{.Kind}}</td><td>{{if .SHA256}}sha256:{{short .SHA256}}{{end}}{{if .Env}}env {{.Env}}{{end}}{{- /* */ -}}
{{range .Files}} {{.Name}} sha256:{{short .SHA256}}{{end}}</td><td>{{if .RowsAffected}}{{.RowsAffected}} row(s) affected{{end}}</td></tr>{{with .Dataset -}}
<tr><td></td><td>manifest {{.Manifest}}</td><td>sha256:{{short .SHA256}}, seed {{.Seed}}</td><td></td></tr>{{if .SnapshotSHA256}}<tr><td></td><td>snapshot</td><td>sha256:{{short .SnapshotSHA256}}</td><td></td></tr>{{end}}
{{range .Tables}}<tr><td></td><td colspan="3">{{datasettable .}}</td></tr>{{end}}{{end}}{{end}}
{{range .Preparation.Tables}}<tr><td>table {{.Table}}</td><td>{{.Rows}} row(s)</td><td>fingerprint {{.Fingerprint}}</td><td></td></tr>{{end}}</table>
{{if .Preparation.ExcludedTables}}<div class="note">not fingerprinted, revision history: {{join .Preparation.ExcludedTables ", "}}</div>{{end}}
{{if ne .Preparation.TablesState "measured"}}<div class="state">tables: {{.Preparation.TablesState}} -- {{.Preparation.TablesReason}}</div>{{end}}
{{if not .Steps}}<div class="state">{{noprofiledstep}}</div>{{end}}
{{range .Steps}}<h3>{{steplabel .Index .Name}} ({{.Kind}}) {{.Outcome}} in {{duration .ElapsedNS}}</h3>
{{if .Statements}}<table>{{range .Statements}}<tr><td>{{.Label}}</td><td>{{duration .ElapsedNS}}</td><td>{{.Error}}</td></tr>{{end}}</table>{{end}}
<div class="state">locks: {{.Locks.State}}{{with .Locks.Samples}}, {{.}} sample(s){{end}}{{if .Locks.Reason}} ({{.Locks.Reason}}){{end}}</div>
{{if .Locks.Locks}}<table><tr><th>mode</th><th>on</th><th>session</th><th>granted</th><th>bounds</th><th>blocks writes</th><th>preexisting</th><th>after statement</th><th>seen during</th></tr>
{{range .Locks.Locks}}<tr><td>{{.Mode}}</td><td>{{if .Relation}}{{.Relation}}{{else}}{{.LockType}}{{end}}</td><td>{{owner .}}</td>{{- /* */ -}}
<td>{{.Granted}}</td><td>{{bounds .}}</td><td>{{.BlocksWrites}}</td><td>{{.Preexisting}}</td><td>{{.HeldAfterStatement}}</td><td>{{join .SeenDuring "; "}}</td></tr>
{{end}}</table>{{end}}
<div class="state">rewrites: {{.Rewrites.State}}{{with .Rewrites.Count}}, {{.}}{{end}}{{if .Rewrites.Reason}} ({{.Rewrites.Reason}}){{end}}</div>
{{range .Rewrites.Tables}}<div>rewrote {{.Table}} ({{join .Reasons ", "}})</div>{{end}}
<div class="state">storage: {{.Storage.State}}{{storage .Storage}}</div>
<div class="state">sizes: {{.Sizes.State}}{{if .Sizes.Reason}} ({{.Sizes.Reason}}){{end}}{{sizetotals .Sizes}}</div>
{{if eq .Sizes.State "measured"}}<table>{{range .Sizes.Tables}}<tr><td>{{.Table}}</td><td>{{relbytes .Before}}</td><td>{{relbytes .After}}</td><td>{{signed .GrowthBytes}}</td></tr>{{end}}</table>{{end}}
{{range spacemetrics .}}<div class="state">{{.Name}}: {{.Value}}</div>{{end}}
{{end}}{{range .Violations}}<div class="violation">LIMIT {{.Step}}: {{.Rule}} -- {{.Cause}}</div>
{{end}}{{if .Comparison}}<pre>{{comparison .Comparison}}</pre>{{end}}</div>{{end}}`

// durationText renders a measured duration for a reader. The report keeps
// nanoseconds; a tenth of a millisecond is finer than a sampled bound or a
// client-side timer can claim.
func durationText(ns int64) string {
	return time.Duration(ns).Round(100 * time.Microsecond).String()
}
