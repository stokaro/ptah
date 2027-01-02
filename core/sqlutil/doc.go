// Package sqlutil provides SQL text utilities shared across Ptah: splitting
// scripts into statements, stripping comments, rewriting bind placeholders per
// dialect, normalizing client-side delimiter directives, and classifying
// routine body fragments.
//
// A function that takes a dialect takes the SQL text first and the dialect
// second.
package sqlutil
