// Package atlaslint is the compatibility surface's side of lint reporting.
// It builds the Atlas-shaped `migrate lint` and `schema plan lint` reports,
// which print each finding under the Atlas check code its rule reports on the
// run's dialect, and it reads the Atlas spellings of the atlas.hcl `lint`
// policy that `schema apply` applies to its plan and words that pass's
// refusal.
//
// Every code comes from internal/atlascodes. The shared packages this one
// builds on, internal/atlasreport for the template surface and
// internal/atlasschema for the apply lint pass, name rules by their Ptah name
// only, because the native binary links them; this package sits under
// internal/cli/atlas so that only the compatibility command tree can import
// it.
package atlaslint
