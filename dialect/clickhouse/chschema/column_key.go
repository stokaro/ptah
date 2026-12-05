package chschema

import (
	"fmt"
	"maps"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/chkey"
)

// RefuseKeyTTL refuses a column TTL on a column one of keys reads. keys are
// the sorting key, the primary key and the partition key of a table whose
// columns are names; withTTL are the columns that declare a TTL. The refusal
// is a [ptaherr.CapabilityError] wrapping [ptaherr.ErrUnsupportedFeature].
//
// Measured on 24.10 and 26.11, the server answers such a TTL with `Code: 44
// ... Trying to set TTL for key column`, in CREATE TABLE and in ALTER TABLE
// ... MODIFY COLUMN alike, so a plan and a rendering both ask this one
// question before any statement runs.
func RefuseKeyTTL(withTTL, names []string, keys ...string) error {
	read := make(map[string]bool)
	for _, key := range keys {
		maps.Copy(read, chkey.ReferencedColumns(key, names))
	}
	for _, column := range withTTL {
		if read[column] {
			return &ptaherr.CapabilityError{
				Dialect: platform.ClickHouse, Feature: "column TTL", Err: ptaherr.ErrUnsupportedFeature,
				Message: fmt.Sprintf("column %s has a TTL and a key of its table reads it; ClickHouse refuses a TTL on a sorting, primary or partition key column", column),
			}
		}
	}
	return nil
}
