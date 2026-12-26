package atlasreport

import (
	"fmt"
	"io"
	"io/fs"
	"slices"
	"strconv"
	"strings"
	"time"

	"ptah.run/migration/migrator"
)

type MigrateStatusOptions struct {
	Driver           string
	URL              string
	Dir              string
	FS               fs.FS
	Status           *migrator.MigrationStatus
	AppliedRevisions []migrator.MigrationRevision
	RevisionVersions map[int64]string
	// Repeatables reads the directory's R__<identity>.sql files as repeatable
	// migrations, as the run that produced Status read them: they leave
	// `Available`, and Status.Repeatables fills `Repeatables`.
	Repeatables bool
	// StringOrder names as current the highest applied version string, as
	// the community binary does for a native Atlas directory: with 10 and 1R
	// applied it reports 1R, and with 00 and 1 applied it reports 1.
	StringOrder bool
}

type MigrateStatus struct {
	Env       atlasEnv            `json:"Env"`
	Available []MigrateStatusFile `json:"Available,omitempty"`
	// OutOfOrder lists pending files whose version sorts below a version the
	// database has already applied. The pinned community binary reports these
	// separately from Pending and refuses to name a Next Version while any
	// exist, because "what runs next" has no answer under linear execution.
	//
	// The field order is the binary's: `{{ json . }}` prints OutOfOrder before
	// Pending, and Pending before Applied.
	OutOfOrder []MigrateStatusFile     `json:"OutOfOrder,omitempty"`
	Pending    []MigrateStatusFile     `json:"Pending,omitempty"`
	Applied    []MigrateStatusRevision `json:"Applied,omitempty"`
	Current    string                  `json:"Current"`
	Next       string                  `json:"Next,omitempty"`
	Status     string                  `json:"Status,omitempty"`
	Count      int                     `json:"Count,omitempty"`
	Total      int                     `json:"Total,omitempty"`
	Error      string                  `json:"Error,omitempty"`
	SQL        string                  `json:"SQL,omitempty"`
	// Repeatables is Ptah's, and present only when the directory is read with
	// repeatable migrations and has or records one; see
	// [MigrateStatusRepeatable].
	Repeatables []MigrateStatusRepeatable `json:"Repeatables,omitempty"`
}

type MigrateStatusFile struct {
	Name        string `json:"Name,omitempty"`
	Version     string `json:"Version"`
	Description string `json:"Description,omitempty"`
	Type        string `json:"Type,omitempty"`
}

// MigrateStatusRevision is one row of the revision table. Description is the
// row's own, read back from the database rather than from the directory, and
// is present in the JSON even when empty: the pinned community binary prints
// `"Description":""` for a file such as 1.sql.
type MigrateStatusRevision struct {
	Version         string        `json:"Version"`
	Description     string        `json:"Description"`
	Type            string        `json:"Type,omitempty"`
	Applied         int           `json:"Applied"`
	Total           int           `json:"Total"`
	ExecutedAt      time.Time     `json:"ExecutedAt,omitzero"`
	ExecutionTime   time.Duration `json:"ExecutionTime"`
	Error           string        `json:"Error,omitempty"`
	ErrorStmt       string        `json:"ErrorStmt,omitempty"`
	OperatorVersion string        `json:"OperatorVersion,omitempty"`
}

func WriteMigrateStatusFormat(w io.Writer, format string, opts MigrateStatusOptions) error {
	result, err := NewMigrateStatus(opts)
	if err != nil {
		return err
	}
	return renderAtlasGoTemplate(w, atlasMigrateVerbTemplateWording, format, result, migrateStatusWithheldHelpers...)
}

func ValidateMigrateStatusTemplate(format string) error {
	return validateAtlasGoTemplate(atlasMigrateVerbTemplateWording, format, migrateStatusWithheldHelpers...)
}

func NewMigrateStatus(opts MigrateStatusOptions) (MigrateStatus, error) {
	if opts.Status == nil {
		return MigrateStatus{}, fmt.Errorf("migrate status format requires migration status")
	}
	files, err := migrateStatusFiles(opts)
	if err != nil {
		return MigrateStatus{}, err
	}
	result := MigrateStatus{
		Env: atlasEnv{
			Driver: opts.Driver,
			URL:    atlasRedactedURL(opts.URL),
			Dir:    opts.Dir,
		},
		Available:  files,
		Applied:    migrateStatusAppliedRevisions(opts.AppliedRevisions),
		Pending:    selectedMigrateStatusFiles(files, opts.Status.PendingMigrations, opts.Status.PendingMigrationKeys, ""),
		OutOfOrder: selectedMigrateStatusFiles(files, opts.Status.OutOfOrderMigrations, opts.Status.OutOfOrderMigrationKeys, ""),
		Current:    opts.current(),
		Next:       migrateStatusNext(opts.Status.PendingMigrations, opts.Status.PendingMigrationKeys),
		Status:     migrateStatusLabel(opts.Status),
	}
	if opts.Repeatables {
		result.Repeatables = migrateStatusRepeatables(opts.Status.Repeatables)
	}
	applyMigrateStatusOutOfOrder(&result)
	applyMigrateStatusPartial(&result, opts.Status.DirtyRevision, opts.AppliedRevisions)
	return result, nil
}

// applyMigrateStatusOutOfOrder shapes the report of a directory with a file
// added out of order the way the pinned community binary v1.3.0 does: the file
// leaves Pending for OutOfOrder, Next is absent because nothing runs next under
// linear execution, and Error carries the refusal `migrate apply` reports.
// Measured on SQLite with 1_a.sql and 2_b.sql applied and then 10_c.sql and
// 3_d.sql added: Pending is 3_d.sql alone, OutOfOrder 10_c.sql.
//
// The binary also leaves Available out on that run. That is not copied: the
// directory still holds those files, and a template that lists them should not
// go empty because one of them is out of order.
func applyMigrateStatusOutOfOrder(result *MigrateStatus) {
	if len(result.OutOfOrder) == 0 {
		return
	}
	late := make(map[string]struct{}, len(result.OutOfOrder))
	names := make([]string, 0, len(result.OutOfOrder))
	for _, file := range result.OutOfOrder {
		late[file.Name] = struct{}{}
		names = append(names, file.Name)
	}
	result.Pending = slices.DeleteFunc(result.Pending, func(file MigrateStatusFile) bool {
		_, found := late[file.Name]
		return found
	})
	result.Next = ""
	result.Error = (&MigrateApplyOutOfOrderError{Files: names}).Error()
}

// applyMigrateStatusPartial fills Count, Total, Error and SQL from the dirty
// revision row. The last-row fallback preserves the public report adapter for
// callers that provide raw revision data without the matching status pointer.
//
// Count/Total are the statement counters the report prints as "(N statements
// applied)" and "(M statements left)"; Error/SQL are the failure the "Last
// migration attempt had errors" block names. Measured against the pinned
// community binary v1.3.0: on a clean database all four are absent from
// `--format '{{ json . }}'`, and on a database whose second migration failed
// mid-body they read Count=1, Total=2, Error and SQL. Before this they were
// declared and never written, so `{{ .Total }}` rendered 0 on a wedged database
// and the failing statement was unreachable from a template.
//
// A retired opaque source identity can have runtime order zero and therefore
// need not be the final query row. MigrationStatus.DirtyRevision is the
// authoritative selector for that case.
func applyMigrateStatusPartial(
	result *MigrateStatus,
	dirty *migrator.MigrationRevision,
	revisions []migrator.MigrationRevision,
) {
	if dirty == nil && len(revisions) == 0 {
		return
	}
	partial := dirty
	if partial == nil {
		partial = &revisions[len(revisions)-1]
		// A row that `migrate set` declared applied keeps the counts and the
		// error of the attempt before it, which nobody has to act on.
		if partial.AtlasType&migrator.AtlasRevisionTypeManuallySet != 0 {
			return
		}
	}
	if partial.Error == "" && partial.Applied >= partial.Total {
		return
	}
	result.Count = partial.Applied
	result.Total = partial.Total
	result.Error = migrateStatusOneLine(partial.Error)
	result.SQL = migrateStatusOneLine(partial.ErrorStatement)
}

// migrateStatusOneLine folds a stored newline into a space.
//
// The report's own Error and SQL are one line each; the revision row's are not
// necessarily, and a multi-line value would otherwise break the `  -- ` column
// a parser keys on. Measured on the pinned community binary v1.3.0 against a
// migration whose failing statement spans four lines: `{{ printf "%q" .SQL }}`
// reads "CREATE TABLE a (   id integer,   name text );" while the same row read
// as `{{ range .Applied }}{{ printf "%q" .ErrorStmt }}` keeps its "\n" — so the
// fold belongs to the top-level report field, not to the revision, and it is a
// newline-to-space substitution rather than a collapse of runs of whitespace.
func migrateStatusOneLine(value string) string {
	return strings.ReplaceAll(value, "\n", " ")
}

// migrateStatusAppliedRevisions lists the revision rows ordered by their
// version string, byte for byte, which is the order the pinned community
// binary reads them in. It is not the order they were applied in: after
// applying 10_b.sql and then 1_a.sql the binary lists 1 before 10, and after
// 2_c.sql and 20260101000000_ts.sql it lists 1, 10, 2, 20260101000000.
func migrateStatusAppliedRevisions(revisions []migrator.MigrationRevision) []MigrateStatusRevision {
	out := make([]MigrateStatusRevision, 0, len(revisions))
	for _, revision := range revisions {
		out = append(out, MigrateStatusRevision{
			Version:         revision.RevisionVersion(),
			Description:     revision.Description,
			Type:            revision.AtlasType.String(),
			Applied:         revision.Applied,
			Total:           revision.Total,
			ExecutedAt:      revision.AppliedAt,
			ExecutionTime:   revision.ExecutionTime,
			Error:           revision.Error,
			ErrorStmt:       revision.ErrorStatement,
			OperatorVersion: revision.OperatorVersion,
		})
	}
	slices.SortStableFunc(out, func(a, b MigrateStatusRevision) int {
		return strings.Compare(a.Version, b.Version)
	})
	return out
}

func migrateStatusFiles(opts MigrateStatusOptions) ([]MigrateStatusFile, error) {
	revisionVersions := opts.RevisionVersions
	discovered, err := opts.atlasFiles()
	if err != nil {
		return nil, fmt.Errorf("discover Atlas migration files: %w", err)
	}
	files := make([]MigrateStatusFile, 0, len(discovered))
	for _, file := range discovered {
		if file.Direction == "down" {
			continue
		}
		version := file.RevisionVersion()
		if mapped, ok := revisionVersions[file.Version]; ok {
			version = mapped
		}
		files = append(files, MigrateStatusFile{
			Name:        file.Path,
			Version:     version,
			Description: file.VerbatimDescription,
		})
	}
	// Available, and with it Pending and OutOfOrder, lists the files in the
	// order they execute: by file name, byte for byte, as the migrator orders
	// an Atlas directory (its atlasOrderKey) and as atlas.sum lists them. So
	// 10_b.sql comes before 1_a.sql, and R__view.sql after every numbered
	// file, as the pinned community binary lists them.
	slices.SortStableFunc(files, func(a, b MigrateStatusFile) int {
		return strings.Compare(a.Name, b.Name)
	})
	return files, nil
}

func selectedMigrateStatusFiles(
	files []MigrateStatusFile,
	versions []int64,
	keys []string,
	fileType string,
) []MigrateStatusFile {
	out := make([]MigrateStatusFile, 0, len(versions))
	selected := migrateStatusVersionKeySet(versions, keys)
	for _, file := range files {
		if _, ok := selected[file.Version]; !ok {
			continue
		}
		file.Type = fileType
		out = append(out, file)
	}
	return out
}

func migrateStatusVersionKeySet(versions []int64, keys []string) map[string]struct{} {
	set := make(map[string]struct{}, len(versions))
	for index, version := range versions {
		key := strconv.FormatInt(version, 10)
		if index < len(keys) {
			key = keys[index]
		}
		set[key] = struct{}{}
	}
	return set
}

// current is the version the report names as current.
func (opts MigrateStatusOptions) current() string {
	status, revisions := opts.Status, opts.AppliedRevisions
	if status.DirtyRevision != nil {
		if len(status.AppliedMigrations) == 0 {
			return "No migration applied yet"
		}
		return status.DirtyRevision.RevisionVersion()
	}
	if (opts.RevisionVersions != nil || opts.StringOrder) && len(revisions) > 0 {
		current := revisions[0].RevisionVersion()
		for _, revision := range revisions[1:] {
			current = max(current, revision.RevisionVersion())
		}
		return current
	}
	if status.CurrentVersionKeySet {
		return status.CurrentVersionKey
	}
	if status.CurrentVersion <= 0 {
		return "No migration applied yet"
	}
	return strconv.FormatInt(status.CurrentVersion, 10)
}

func migrateStatusNext(pending []int64, keys []string) string {
	if len(pending) == 0 {
		return "Already at latest version"
	}
	if len(keys) > 0 {
		return keys[0]
	}
	return strconv.FormatInt(pending[0], 10)
}

func migrateStatusLabel(status *migrator.MigrationStatus) string {
	if status.HasPendingChanges {
		return "PENDING"
	}
	return "OK"
}
