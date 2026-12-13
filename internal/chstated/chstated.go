// Package chstated refuses a document written from a ClickHouse read that
// could not establish a part the document states. A SQL, HCL, DBML or Go
// document declares every skipping index of each table it writes, and a SQL,
// HCL or Go document declares every materialized view's refresh schedule, so
// a part the read reports as unknown would be written as absent, and a plan
// from the document would remove it from the database: measured on 24.10 and
// 26.11, a SQL export by an account the server refuses
// system.data_skipping_indices writes the table without its INDEX, and a plan
// of that export against the database drops the index. Neither part has a
// not-described record a document could carry instead, as row policies and
// roles do, so the export refuses, naming every part it could not establish,
// the reason and the table to grant SELECT on.
//
// Schema inspect calls it for each document format and introspect for the Go
// files it writes, on the coverage of the whole read. The ClickHouse HCL and
// Go encoders call it for the refresh schedules too: the coverage an encoder
// is handed holds the kinds the encoder declares, and the skipping indexes
// are not among them.
package chstated

import (
	"fmt"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
)

// Part is a part of a ClickHouse read that a document states in full.
type Part int

const (
	// Indexes is the skipping indexes of every table.
	Indexes Part = iota + 1
	// Schedules is the refresh schedule of every materialized view.
	Schedules
)

// Require refuses known, the coverage of a ClickHouse read, for a document of
// format when the read could not establish one of parts, and names every part
// it could not establish, in the order parts lists them. The error wraps
// [ptaherr.ErrUnsupportedFeature]. A read of another dialect carries no
// ClickHouse record and passes.
func Require(known schemaext.Coverage, format string, parts ...Part) error {
	var missing []string
	for _, part := range parts {
		switch part {
		case Indexes:
			missing = append(missing, indexesMissing(known, format)...)
		case Schedules:
			missing = append(missing, schedulesMissing(known, format)...)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	return fmt.Errorf("%w: %s", ptaherr.ErrUnsupportedFeature, strings.Join(missing, "; and "))
}

// indexesMissing describes the skipping indexes as missing from a document of
// format when the read could not establish them.
func indexesMissing(known schemaext.Coverage, format string) []string {
	for _, record := range known.KindRecords() {
		knowledge := record.Knowledge.Unscoped()
		if record.Model.Kind != chschema.IndexKind || !unknown(knowledge.State) {
			continue
		}
		return []string{fmt.Sprintf("ClickHouse skipping indexes were not captured (%s), and %s states every skipping index, "+
			"so each table would be written without its indexes%s", knowledge.Reason, format,
			grant(knowledge.Reason, "system.data_skipping_indices"))}
	}
	return nil
}

// schedulesMissing describes the refresh schedules as missing from a document
// of format when the read could not establish them (stokaro/ptah#4278): the
// read as a whole, or one view, such as a stored clause the reader could not
// parse.
func schedulesMissing(known schemaext.Coverage, format string) []string {
	for _, record := range known.KindRecords() {
		knowledge := record.Knowledge.Unscoped()
		if record.Model.Kind == chschema.RefreshKind && unknown(knowledge.State) {
			return []string{fmt.Sprintf("ClickHouse refresh schedules were not captured (%s), and %s states every schedule%s",
				knowledge.Reason, format, grant(knowledge.Reason, "system.view_refreshes"))}
		}
	}
	for _, record := range known.SubjectRecords() {
		if record.Kind != chschema.RefreshKind || !unknown(record.Knowledge.State) {
			continue
		}
		return []string{fmt.Sprintf("materialized view %s: its refresh schedule was not captured (%s), and %s states every schedule, "+
			"so the view would be written as a plain one%s", qualified(record.Subject),
			record.Knowledge.Reason, format, grant(record.Knowledge.Reason, "system.view_refreshes"))}
	}
	return nil
}

// unknown reports whether state leaves the part out of a description.
func unknown(state schemaext.KnowledgeState) bool {
	return state == schemaext.Uninspected || state == schemaext.Unrepresentable
}

// grant is the remedy for a reason that is a refusal of the account, and
// empty for any other reason, such as a clause the reader could not parse.
func grant(reason, table string) string {
	if !strings.HasPrefix(reason, "the account") {
		return ""
	}
	return "; grant SELECT on " + table + " to the connection's user"
}

// qualified spells a subject as schema.name.
func qualified(subject objectidentity.ID) string {
	if subject.Schema.Source == "" {
		return subject.Name.Source
	}
	return subject.Schema.Source + "." + subject.Name.Source
}
