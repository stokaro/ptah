package atlas

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"

	"ptah.run/internal/atlasreport"
	"ptah.run/internal/cli/migrationsdrift"
	"ptah.run/internal/lintkit"
	"ptah.run/internal/lintscan"
	"ptah.run/internal/tableref"
	"ptah.run/migration/migrator"
	"ptah.run/migration/safety"
)

// driftTemplateData follows atlasexec.MigrateDrift. A reader can distinguish
// a clean target from a comparison failure even when both have no changes.
type driftTemplateData struct {
	URL, Dir, Mode, Version string
	Pending                 int
	Drifted                 bool
	Fingerprint             string
	Summary                 *driftSummary
	Changes                 []driftChange
	Cached                  bool
	Error                   string
}
type driftChange struct {
	Type, Kind, Object string
	Cmds               []string
}
type driftSummary struct {
	Total, Extra, Missing, Modified int
	Types                           map[string]int
}

func prepareDriftTemplate(format string) (migrationsdrift.RenderTarget, error) {
	if format == "" {
		return nil, nil
	}
	tmpl, err := atlasreport.ParseDriftTemplate(format)
	if err != nil {
		return nil, err
	}
	return func(out io.Writer, url, dir string, doc migrationsdrift.Document, failure string) error {
		data, err := driftData(url, dir, doc, failure)
		if err != nil {
			return err
		}
		var buf bytes.Buffer
		if err := tmpl.Execute(&buf, data); err != nil {
			return err
		}
		if !bytes.HasSuffix(buf.Bytes(), []byte("\n")) {
			buf.WriteByte('\n')
		}
		_, err = buf.WriteTo(out)
		return err
	}, nil
}

func driftData(url, dir string, doc migrationsdrift.Document, failure string) (driftTemplateData, error) {
	data := driftTemplateData{URL: url, Dir: dir, Mode: "local", Version: doc.CurrentVersion, Pending: len(doc.Pending), Error: failure}
	if failure != "" {
		return data, nil
	}
	data.Drifted = doc.Check.Outcome == migrator.DriftDrifted
	data.Summary = &driftSummary{Types: make(map[string]int)}
	if !data.Drifted {
		return data, nil
	}
	cmds := driftCommands(doc)
	for i, finding := range doc.Check.Findings {
		change := driftObject(finding)
		data.Summary.Types[change.Type]++
		data.Summary.Total++
		switch change.Kind {
		case "extra":
			data.Summary.Extra++
		case "missing":
			data.Summary.Missing++
		default:
			data.Summary.Modified++
		}
		change.Cmds = cmds[i]
		if len(doc.Check.Findings) == 1 {
			change.Cmds = doc.Statements
		}
		data.Changes = append(data.Changes, change)
	}
	key, err := driftFingerprint(doc)
	data.Fingerprint = key
	return data, err
}

func driftObject(finding migrator.DriftFinding) driftChange {
	object := finding.Object
	if object == "" {
		object = finding.Table
	}
	kind, typ, ok := strings.Cut(finding.Kind, "_")
	if !ok || kind != "missing" && kind != "extra" {
		kind = "modified"
		typ = strings.TrimSuffix(finding.Kind, "_mismatch")
	}
	return driftChange{Type: typ, Kind: kind, Object: object}
}

// Associate SQL by its parsed target. A table rebuild can serve more than one
// column. Never assign a statement to an object just by its position in the plan.
func driftCommands(doc migrationsdrift.Document) [][]string {
	commands := make([][]string, len(doc.Check.Findings))
	for _, sql := range doc.Statements {
		targets := safety.StatementTargets(sql, doc.Dialect)
		owner := driftIndexOwner(sql, doc.Dialect, targets)
		for i, finding := range doc.Check.Findings {
			if slices.ContainsFunc(targets, func(target safety.StatementTarget) bool {
				return appliesToFinding(target, finding, owner)
			}) {
				commands[i] = append(commands[i], sql)
			}
		}
	}
	// A SQLite rebuild drops indexes and columns together. Associate the
	// whole replacement with each affected object, including its copy step.
	if len(doc.Statements) > 0 && len(doc.Check.Findings) > 1 {
		addDriftRebuilds(doc, commands)
	}
	return commands
}

func addDriftRebuilds(doc migrationsdrift.Document, commands [][]string) {
	statements := lintscan.Split(strings.Join(doc.Statements, ";\n"), lintscan.ForDialect(doc.Dialect))
	for _, swap := range lintkit.AtlasReplacements(doc.Dialect, lintkit.Session{}, statements, lintkit.State{}) {
		table, ok := tableref.Parse(swap.Table)
		if !ok {
			continue
		}
		for i, finding := range doc.Check.Findings {
			if finding.Table != table.Name || len(commands[i]) > 0 {
				continue
			}
			for _, step := range statements[swap.Create : swap.Rename+1] {
				commands[i] = append(commands[i], step.SQL)
			}
		}
	}
}

// MySQL permits the same index name on different tables. CREATE INDEX
// and DROP INDEX identify the owner after ON, outside the index name.
func driftIndexOwner(sql, dialect string, targets []safety.StatementTarget) string {
	if len(targets) != 1 || !slices.Contains(strings.Fields(targets[0].Action), "INDEX") {
		return ""
	}
	for _, statement := range lintscan.Split(sql, lintscan.ForDialect(dialect)) {
		on := slices.Index(statement.Words, "ON")
		if on < 0 {
			continue
		}
		pos := on + 1
		if pos < len(statement.Words) && statement.Words[pos] == "ONLY" {
			pos++
		}
		owner, _ := lintkit.TableRefAt(statement.Words, statement.SourceWords, pos)
		return owner.Name
	}
	return ""
}

func matchesDriftOwner(owner, table string) bool {
	if owner == "" || owner == table {
		return true
	}
	ref, ok := tableref.Parse(owner)
	return ok && (ref.Name == table || ref.Schema+"."+ref.Name == table)
}

// An index and a column can both be called users.email. Match the kind
// of statement as well as the name and read the column at its grammar
// position so a following type name cannot select another column.
func appliesToFinding(target safety.StatementTarget, finding migrator.DriftFinding, owner string) bool {
	change := driftObject(finding)
	for _, parts := range target.Objects {
		name := strings.Join(parts, ".")
		if change.Type == "column" || change.Type == "constraint" {
			if name != finding.Table || !strings.HasPrefix(target.Action, "ALTER TABLE") {
				continue
			}
			child := strings.TrimPrefix(change.Object, finding.Table+".")
			if altersChild(target.Clause, change.Type, child) {
				return true
			}
			continue
		}
		if change.Type == "index" {
			if !matchesDriftOwner(owner, finding.Table) || !slices.Contains(strings.Fields(target.Action), "INDEX") {
				continue
			}
			if name == strings.TrimPrefix(change.Object, finding.Table+".") {
				return true
			}
		}
		if name == change.Object {
			return true
		}
	}
	return false
}

func altersChild(clauses, kind, name string) bool {
	for clause := range strings.SplitSeq(clauses, ", ") {
		_, tail, ok := strings.Cut(clause, " ")
		if !ok {
			continue
		}
		if rest, explicit := strings.CutPrefix(tail, strings.ToUpper(kind)+" "); explicit {
			tail = rest
		} else if kind == "constraint" || strings.HasPrefix(tail, "CONSTRAINT ") {
			continue
		}
		if strings.EqualFold(tail, name) || len(tail) > len(name) && tail[len(name)] == ' ' && strings.EqualFold(tail[:len(name)], name) {
			return true
		}
	}
	return false
}

// A drift key excludes connection details and the order in which the catalog
// returned objects. Include reconciliation SQL so a change of value on the
// same object produces a different key.
func driftFingerprint(doc migrationsdrift.Document) (string, error) {
	var entries []string
	for _, finding := range doc.Check.Findings {
		encoded, err := json.Marshal(finding)
		if err != nil {
			return "", err
		}
		entries = append(entries, "finding "+string(encoded))
	}
	for _, sql := range doc.Statements {
		entries = append(entries, "sql "+sql)
	}
	slices.Sort(entries)
	encoded, err := json.Marshal(entries)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(encoded)), nil
}
