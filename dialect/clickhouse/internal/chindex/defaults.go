// Package chindex holds the storage defaults of ClickHouse skipping indexes.
package chindex

import "strings"

// Granularity returns the number of table granules per index block when
// CREATE INDEX omits GRANULARITY. The renderer and both schema comparisons
// need the same value or a fresh index immediately needs replacement.
func Granularity(indexType string) uint64 {
	name, _, _ := strings.Cut(indexType, "(")
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "vector_similarity", "text":
		return 100_000_000
	}
	return 1
}
