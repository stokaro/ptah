// Package atlasreport defines the Atlas CLI-compatible report payloads and
// template rendering used by the ptah-compat binary for migrate apply, down
// and status output and the schema verbs, in JSON and Go-template formats.
//
// The native binary links this package too, so it holds no Atlas check code:
// the migrate lint and schema plan lint reports, which print findings under
// Atlas codes, are built in internal/cli/atlas/internal/atlaslint and reach
// the `migrate lint` template surface through [RenderMigrateLintTemplate].
package atlasreport
