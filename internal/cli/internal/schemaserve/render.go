package schemaserve

import (
	"fmt"
	"strings"
	"time"

	"ptah.run/catalog"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/schemadoc"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/undecidednote"
	"ptah.run/internal/unmodelednote"
	"ptah.run/migration/safety"
	"ptah.run/migration/schemadiff"
)

// dashboardCSS is what this view adds to the document's own appearance.
//
// It is an addition rather than a second stylesheet: the schema sections below
// the status panel are rendered by internal/schemadoc and styled by its tokens,
// so this defines no color of its own -- the three severities included, which
// it must not spell as three hex literals -- and only arranges what the panel
// needs.
//
// Every var() here has to name a token internal/schemadoc still declares. A
// custom property that resolves to nothing invalidates the declaration it sits
// in and reports nothing -- no console message, no failing test, no visibly
// broken page -- so this moves when that stylesheet's tokens move.
// TestHandler_ResolvesEveryCustomPropertyItUses is what makes that true rather
// than remembered.
const dashboardCSS = `
.status { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 12px; margin: 22px 0 6px; }
.status .stat { background: var(--surface); border: 1px solid var(--border); border-left: 3px solid var(--border); border-radius: var(--radius); padding: 14px 18px; }
.status .stat.safe { border-left-color: var(--ok); }
.status .stat.warning { border-left-color: var(--warn); }
.status .stat.destructive { border-left-color: var(--danger); }
.banner { border: 1px solid var(--border); border-left: 3px solid var(--danger); background: var(--surface); border-radius: var(--radius); padding: 14px 18px; margin: 18px 0; }
.banner-title { font-weight: 600; margin-bottom: 4px; }
.banner-body { color: var(--text-dim); font-size: 13.5px; font-family: var(--mono); word-break: break-word; }
.stamp { color: var(--text-mute); font-size: 12.5px; margin-top: 6px; }
`

// render writes the whole page: the live panel this view adds, then the schema
// as internal/schemadoc renders it everywhere else.
func (s *server) render(current observation) string {
	var out strings.Builder
	title := s.opts.Title
	if title == "" {
		title = "Schema dashboard"
	}

	out.WriteString("<!doctype html>\n<html lang=\"en\">\n<head>")
	out.WriteString(`<meta charset="utf-8">`)
	out.WriteString(`<meta name="viewport" content="width=device-width, initial-scale=1">`)
	if seconds := int(s.opts.Refresh.Seconds()); seconds > 0 {
		// A meta refresh rather than a script: this page carries no JavaScript,
		// for the same reason the exported document carries none.
		fmt.Fprintf(&out, `<meta http-equiv="refresh" content="%d">`, seconds)
	}
	fmt.Fprintf(&out, "<title>%s</title>", escape(title))
	fmt.Fprintf(&out, "<style>%s%s</style>", schemadoc.Stylesheet(), dashboardCSS)
	out.WriteString("</head>\n<body><div class=\"layout\">")

	out.WriteString(`<aside class="sidebar">`)
	fmt.Fprintf(&out, `<div class="brand">%s</div>`, escape(title))
	fmt.Fprintf(&out, `<div class="brand-sub">%s</div>`, escape(shortURL(s.opts.DatabaseURL)))
	out.WriteString(sidebarOf(current))
	out.WriteString(`</aside><main class="content">`)

	fmt.Fprintf(&out, `<h1>%s</h1>`, escape(title))
	writeStatus(&out, current)
	if current.Schema != nil {
		out.WriteString(current.Schema.Content)
	}
	out.WriteString(`<div class="footer">Read-only. This view compares the declared schema with the live database and changes neither.</div>`)
	out.WriteString(`</main></div></body></html>`)
	return out.String()
}

// sidebarOf returns the schema navigation when there is a schema to navigate.
func sidebarOf(current observation) string {
	if current.Schema == nil {
		return ""
	}
	return current.Schema.Sidebar
}

// writeStatus writes the part that is only true right now.
func writeStatus(out *strings.Builder, current observation) {
	if current.Err != nil {
		// The failure is named rather than rendered as zero drift. A dashboard
		// that showed "no differences" when it could not reach the database
		// would be worse than one showing nothing at all.
		out.WriteString(`<div class="banner"><div class="banner-title">The database could not be compared</div>`)
		fmt.Fprintf(out, `<div class="banner-body">%s</div></div>`, escape(current.Err.Error()))
		writeStamp(out, current, "last attempt")
		return
	}

	out.WriteString(`<div class="status">`)
	writeStat(out, len(current.Findings), "differing categories", severityClass(current.Highest))
	writeStat(out, countOf(current.Findings, safety.Destructive), "destructive", "destructive")
	writeStat(out, countOf(current.Findings, safety.Warning), "warning", "warning")
	writeStat(out, countOf(current.Findings, safety.Safe), "safe", "safe")
	out.WriteString(`</div>`)

	switch {
	case len(current.Findings) > 0:
		writeFindings(out, current.Findings)
	case len(current.NotCompared) > 0:
		fmt.Fprintf(out, `<div class="card"><div class="empty">No difference found, but %s.</div></div>`,
			escape(unmodelednote.Summary(current.NotCompared)))
	case len(current.NotPlanned) > 0:
		out.WriteString(`<div class="card"><div class="empty">No difference to correct, but an enum has its values in another order.</div></div>`)
	default:
		out.WriteString(`<div class="card"><div class="empty">The database matches the declared schema.</div></div>`)
	}
	writeUndescribed(out, current.Undescribed)
	writeUndecided(out, current.Undecided)
	writeNotCompared(out, current.NotCompared)
	writeNotPlanned(out, current.NotPlanned)
	writeStamp(out, current, "compared")
}

// writeUndescribed names each schema the desired schema does not mention, with
// the sentence `schema drift` warns with: its tables count as removed, and it
// says how to keep them.
func writeUndescribed(out *strings.Builder, schemas []schemascope.Undescribed) {
	if len(schemas) == 0 {
		return
	}
	out.WriteString(`<div class="card"><div class="card-head"><h3>Not in the desired schema</h3></div>`)
	for _, schema := range schemas {
		fmt.Fprintf(out, `<div class="empty">%s.</div>`, escape(schema.Warning()))
	}
	out.WriteString(`</div>`)
}

// writeUndecided lists the declared objects the comparison could not check,
// each with the reason the read gave. Their count is a finding above; this
// says which objects, and why.
func writeUndecided(out *strings.Builder, undecided schemadiff.Diagnostics) {
	if undecided.Empty() {
		return
	}
	out.WriteString(`<div class="card"><div class="card-head"><h3>Undecided</h3></div>`)
	out.WriteString(`<div class="scroller"><table><thead><tr><th>Kind</th><th>Name</th><th>Why</th></tr></thead><tbody>`)
	for _, object := range undecidednote.Entries(undecided, "the database") {
		out.WriteString(`<tr>`)
		fmt.Fprintf(out, `<td>%s</td>`, escape(object.Kind))
		fmt.Fprintf(out, `<td class="name">%s</td>`, escape(object.Name))
		fmt.Fprintf(out, `<td>%s</td>`, escape(object.Reason))
		out.WriteString(`</tr>`)
	}
	out.WriteString(`</tbody></table></div></div>`)
}

// writeNotCompared lists the objects the database holds of a kind nothing
// compares, each with why.
func writeNotCompared(out *strings.Builder, objects []catalog.UnmodeledObject) {
	if len(objects) == 0 {
		return
	}
	out.WriteString(`<div class="card"><div class="card-head"><h3>Not compared</h3></div>`)
	out.WriteString(`<div class="scroller"><table><thead><tr><th>Object</th><th>Why</th></tr></thead><tbody>`)
	for _, entry := range unmodelednote.Entries(objects) {
		out.WriteString(`<tr>`)
		fmt.Fprintf(out, `<td class="name">%s</td>`, escape(entry.Subject))
		fmt.Fprintf(out, `<td>%s</td>`, escape(entry.Reason))
		out.WriteString(`</tr>`)
	}
	out.WriteString(`</tbody></table></div></div>`)
}

// writeNotPlanned lists the enums whose values stand in another order, each with
// both orders and how to ask for the change.
func writeNotPlanned(out *strings.Builder, kept []string) {
	if len(kept) == 0 {
		return
	}
	out.WriteString(`<div class="card"><div class="card-head"><h3>Not planned</h3></div>`)
	for _, reason := range kept {
		fmt.Fprintf(out, `<div class="empty">%s.</div>`, escape(reason))
	}
	out.WriteString(`</div>`)
}

func writeStat(out *strings.Builder, value int, label, class string) {
	fmt.Fprintf(out, `<div class="stat %s"><div class="stat-n">%d</div><div class="stat-l">%s</div></div>`,
		escape(class), value, escape(label))
}

func writeFindings(out *strings.Builder, findings []safety.Finding) {
	out.WriteString(`<div class="card"><div class="card-head"><h3>Drift</h3></div>`)
	out.WriteString(`<div class="scroller"><table><thead><tr><th>Category</th><th>Objects</th><th>Severity</th></tr></thead><tbody>`)
	for _, finding := range findings {
		out.WriteString(`<tr>`)
		fmt.Fprintf(out, `<td class="name">%s</td>`, escape(finding.Category))
		fmt.Fprintf(out, `<td>%d</td>`, finding.Count)
		fmt.Fprintf(out, `<td><span class="tag">%s</span></td>`, escape(string(finding.Severity)))
		out.WriteString(`</tr>`)
	}
	out.WriteString(`</tbody></table></div></div>`)
}

// writeStamp says when, because a live view whose age is unknown is not a live
// view. A page that stopped refreshing looks identical to one that just did.
func writeStamp(out *strings.Builder, current observation, verb string) {
	fmt.Fprintf(out, `<div class="stamp">%s %s</div>`,
		escape(verb), escape(current.At.UTC().Format(time.RFC3339)))
}

func countOf(findings []safety.Finding, severity safety.Severity) int {
	total := 0
	for _, finding := range findings {
		if finding.Severity == severity {
			total++
		}
	}
	return total
}

func severityClass(severity safety.Severity) string {
	switch severity {
	case safety.Destructive:
		return "destructive"
	case safety.Warning:
		return "warning"
	default:
		return "safe"
	}
}

// shortURL is the database a reader is looking at, without the credentials that
// reach it. A dashboard that printed a password would put it in every
// screenshot of itself.
func shortURL(dbURL string) string {
	display := dburldisplay.Format(dbURL)
	scheme, rest, found := strings.Cut(display, "://")
	if !found {
		return display
	}
	if _, host, hasCredentials := strings.Cut(rest, "@"); hasCredentials {
		return scheme + "://" + host
	}
	return display
}
