package dbtest

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/dburldisplay"
	"ptah.run/migration/internal/dataset"
	"ptah.run/migration/internal/dataset/engines"
)

// ErrDatasetRefused is returned, wrapped, when a run names a dataset it
// cannot load: a manifest or file over its limits, a checksum that does not
// match its pin, a salt that is missing, or a test database on an engine the
// loader does not serve. The run is refused before any database is
// provisioned. A step whose dataset does not fit the tables it reaches fails
// with the same reason in its detail, before it writes a row.
var ErrDatasetRefused = dataset.ErrRefused

// DatasetStep loads the dataset a manifest describes: rows read from local
// CSV files or generated from declarative rules, selected repeatably with the
// manifest's seed, and masked before they are written. The step runs on
// PostgreSQL, because it reads keys and types from the server's catalog.
//
// The run reads and validates the manifest and every file it names before
// the first case, and keeps only their digests. Each step that names the
// manifest reads the files again and holds their rows while it loads them;
// a manifest or file that cannot be read again, or whose bytes differ from
// the validated ones, is refused before the step writes a row.
type DatasetStep struct {
	// Manifest is the manifest file's path, relative to the working
	// directory. The files it names are relative to the manifest.
	Manifest string `yaml:"manifest"`
	// Snapshot names a ZIP containing dataset.yaml and its CSVs. The value
	// is a local path or an S3, Google Cloud Storage, or Azure Blob Storage URL.
	Snapshot string `yaml:"snapshot"`
	// Definition is a dataset an Atlas test file declares. The reader of that
	// format sets it.
	Definition *DatasetDefinition `yaml:"-"`
}

func (s *DatasetStep) validate() error {
	manifest, snapshot := strings.TrimSpace(s.Manifest), strings.TrimSpace(s.Snapshot)
	switch {
	case s.Definition != nil && (manifest != "" || snapshot != ""):
		return fmt.Errorf("dataset takes either a definition or a file")
	case s.Definition != nil:
		return nil
	case manifest == "" && snapshot == "":
		return fmt.Errorf("dataset requires a manifest or snapshot")
	case manifest != "" && snapshot != "":
		return fmt.Errorf("dataset takes either a manifest or a snapshot")
	}
	return nil
}

func (s *DatasetStep) sourceKey() string {
	if s.Definition != nil {
		// Two files can declare a dataset under one name.
		return fmt.Sprintf("definition:%p", s.Definition)
	}
	if snapshot := strings.TrimSpace(s.Snapshot); snapshot != "" {
		return "snapshot:" + snapshot
	}
	return "manifest:" + strings.TrimSpace(s.Manifest)
}

func (s *DatasetStep) pin(ctx context.Context) (dataset.Pin, error) {
	if s.Definition != nil {
		return s.Definition.definition.Pin()
	}
	if snapshot := strings.TrimSpace(s.Snapshot); snapshot != "" {
		return dataset.PinSnapshot(ctx, snapshot)
	}
	opened, err := dataset.Open(strings.TrimSpace(s.Manifest))
	if err != nil {
		return dataset.Pin{}, err
	}
	return opened.Pin(), nil
}

// DatasetRecord identifies the data a dataset step loaded, with no value of
// it: the manifest, the seed, and what each table read and wrote.
type DatasetRecord struct {
	// Manifest is the manifest path as the step names it, and SHA256 the
	// digest of its bytes.
	Manifest string `json:"manifest"`
	SHA256   string `json:"sha256"`
	// SnapshotSHA256 is the digest of the source ZIP, if present.
	SnapshotSHA256 string `json:"snapshot_sha256,omitempty"`
	// Seed selects the rows of a sampled table and drives every generator.
	Seed   int64          `json:"seed"`
	Tables []DatasetTable `json:"tables"`
	// Skipped lists the files of a directory that name no table of the
	// database.
	Skipped []string `json:"skipped,omitempty"`
}

// DatasetTable is what a dataset step did to one table, in load order.
type DatasetTable struct {
	Table string `json:"table"`
	// Source is "csv" or "generate".
	Source string `json:"source"`
	// File and FileSHA256 identify a CSV file, named as the manifest names it.
	File       string `json:"file,omitempty"`
	FileSHA256 string `json:"file_sha256,omitempty"`
	// SkippedColumns lists the columns of a file in a directory that the table
	// does not have. Their values were not loaded.
	SkippedColumns []string `json:"skipped_columns,omitempty"`
	// RowsRead counts the rows of the file, or the rows generated.
	RowsRead int `json:"rows_read"`
	// RowsWithoutParent counts the rows of the file left out because a
	// foreign key named a parent row the selection did not keep.
	RowsWithoutParent int `json:"rows_without_parent,omitempty"`
	// RowsLoaded counts the rows the server reported as stored.
	RowsLoaded int `json:"rows_loaded"`
	// RowsNotStored counts the rows sent to the server that it did not report
	// as stored. The step passes all the same, because a trigger that returns
	// NULL for a row can have stored it in another table.
	RowsNotStored int `json:"rows_not_stored,omitempty"`
	// Sample is the selection rule, "rows N" or "fraction F", and is empty
	// when every row was kept.
	Sample string `json:"sample,omitempty"`
	// Masks lists the masks applied to the rows before they were written.
	Masks []DatasetMask `json:"masks,omitempty"`
}

// DatasetMask is one mask a dataset step applied: the columns and the method,
// with the kept suffix length of a PARTIAL mask. The salt, the token, the
// pattern and the replacement are never recorded.
type DatasetMask struct {
	Columns   []string `json:"columns"`
	Method    string   `json:"method"`
	KeepRight int      `json:"keep_right,omitempty"`
}

// openDatasets validates the dataset of every dataset step in cases, once
// per manifest path, and refuses the run when one cannot be loaded or the
// test database is on an engine the loader does not serve. It keeps the pin
// of each and lets its rows go, so a run holds the rows of one dataset at a
// time. It returns nil for a run without a dataset step, which then runs
// exactly as before.
func openDatasets(ctx context.Context, dbURL string, cases []Case) (map[string]dataset.Pin, dataset.Engine, error) {
	var datasets map[string]dataset.Pin
	var engine dataset.Engine
	for caseIndex := range cases {
		for label, step := range cases[caseIndex].allSteps() {
			if step.Dataset == nil || cases[caseIndex].Skip {
				continue
			}
			if engine == nil {
				found, err := datasetEngine(dbURL)
				if err != nil {
					return nil, nil, err
				}
				engine, datasets = found, make(map[string]dataset.Pin)
			}
			path := step.Dataset.sourceKey()
			if _, read := datasets[path]; read {
				continue
			}
			pin, err := step.Dataset.pin(ctx)
			if err != nil {
				return nil, nil, fmt.Errorf("%w: test case %q, %s: %s", ErrDatasetRefused, cases[caseIndex].Name, label, err.Error())
			}
			datasets[path] = pin
		}
	}
	return datasets, engine, nil
}

// datasetEngine finds the loader's engine for the test database.
func datasetEngine(dbURL string) (dataset.Engine, error) {
	if strings.TrimSpace(dbURL) == "" {
		return nil, fmt.Errorf("%w: a dataset step reads keys and types from a PostgreSQL catalog, "+
			"and the default ephemeral test database is SQLite", ErrDatasetRefused)
	}
	dialect, err := atlasurl.DialectFromURL(dbURL)
	if err != nil {
		return nil, fmt.Errorf("%w: a dataset step loads into PostgreSQL only, and the test database URL %s names no engine Ptah knows",
			ErrDatasetRefused, dburldisplay.Format(dbURL))
	}
	engine, found := engines.Lookup(dialect)
	if !found {
		return nil, fmt.Errorf("%w: a dataset step loads into PostgreSQL only, and the test database is %s",
			ErrDatasetRefused, dialect)
	}
	return engine, nil
}

// runDataset reads the step's dataset again and loads it in one transaction.
func (r *runner) runDataset(ctx context.Context, step *DatasetStep) (passed bool, detail string) {
	r.lastDataset = nil
	pin, read := r.datasets[step.sourceKey()]
	if !read || r.datasetEngine == nil {
		return false, "dataset failed: the run did not read this manifest"
	}
	loaded, err := dataset.ReopenSource(ctx, pin)
	var record dataset.Record
	if err == nil {
		// The loader composes its own statements, so it runs them in a
		// transaction on the connection rather than on the handle that
		// carries the author's SQL to a provider. The engines it has serve
		// database/sql connections only.
		record, err = dataset.Apply(ctx, r.conn, r.datasetEngine, loaded)
	}
	if errors.Is(err, ErrDatasetRefused) {
		return false, fmt.Sprintf("dataset refused, no row loaded: %v", err)
	}
	if err != nil {
		return false, fmt.Sprintf("dataset failed, no row loaded: %v", err)
	}
	r.lastDataset = datasetRecord(record)
	return true, loadedText(record)
}

// loadedText says what a dataset step loaded, and how many of the rows it sent
// the server did not store.
func loadedText(record dataset.Record) string {
	loaded, notStored := 0, 0
	for _, table := range record.Tables {
		loaded += table.RowsLoaded
		notStored += table.RowsNotStored
	}
	parts := []string{fmt.Sprintf("loaded %d row(s) into %d table(s) from %s sha256:%s",
		loaded, len(record.Tables), record.Manifest, record.SHA256[:16])}
	if len(record.Skipped) > 0 {
		parts = append(parts, "skipped "+strings.Join(record.Skipped, ", ")+", which names no table of the database")
	}
	for _, table := range record.Tables {
		if len(table.SkippedColumns) > 0 {
			parts = append(parts, fmt.Sprintf("skipped column(s) %s of %s, which %s does not have",
				strings.Join(table.SkippedColumns, ", "), table.File, table.Table))
		}
	}
	if notStored > 0 {
		parts = append(parts, fmt.Sprintf("the server did not store %d more row(s), as when a BEFORE trigger returns NULL", notStored))
	}
	return strings.Join(parts, "; ")
}

func datasetRecord(record dataset.Record) *DatasetRecord {
	converted := &DatasetRecord{
		Manifest: record.Manifest, SHA256: record.SHA256, SnapshotSHA256: record.SnapshotSHA256, Seed: record.Seed,
		Skipped: record.Skipped,
		Tables:  make([]DatasetTable, 0, len(record.Tables)),
	}
	for _, table := range record.Tables {
		entry := DatasetTable{
			Table: table.Table, Source: table.Source, File: table.File, FileSHA256: table.FileSHA256,
			SkippedColumns: table.SkippedColumns,
			RowsRead:       table.RowsRead, RowsWithoutParent: table.RowsWithoutParent, RowsLoaded: table.RowsLoaded,
			RowsNotStored: table.RowsNotStored, Sample: table.Sample,
		}
		for _, mask := range table.Masks {
			entry.Masks = append(entry.Masks, DatasetMask{Columns: mask.Columns, Method: mask.Method, KeepRight: mask.KeepRight})
		}
		converted.Tables = append(converted.Tables, entry)
	}
	return converted
}

// datasetTableText renders one table of a dataset record on one line.
func datasetTableText(table DatasetTable) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s from %s", table.Table, table.Source)
	if table.File != "" {
		fmt.Fprintf(&b, " %s sha256:%s", table.File, table.FileSHA256[:min(16, len(table.FileSHA256))])
	}
	fmt.Fprintf(&b, ": %d read", table.RowsRead)
	if table.RowsWithoutParent > 0 {
		fmt.Fprintf(&b, ", %d without a kept parent", table.RowsWithoutParent)
	}
	if len(table.SkippedColumns) > 0 {
		fmt.Fprintf(&b, ", skipped column(s) %s", strings.Join(table.SkippedColumns, ", "))
	}
	if table.Sample != "" {
		fmt.Fprintf(&b, ", sample %s", table.Sample)
	}
	fmt.Fprintf(&b, ", %d loaded", table.RowsLoaded)
	if table.RowsNotStored > 0 {
		fmt.Fprintf(&b, ", %d not stored", table.RowsNotStored)
	}
	for _, mask := range table.Masks {
		fmt.Fprintf(&b, ", %s(%s)", mask.Method, strings.Join(mask.Columns, ", "))
		if mask.KeepRight > 0 {
			fmt.Fprintf(&b, " keeping %d", mask.KeepRight)
		}
	}
	return b.String()
}
