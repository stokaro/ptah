---
title: MCP tools
description: Complete lookup reference for the tools and argument shapes served by ptah mcp.
type: reference
audience:
  - "application-developer"
  - "platform-engineer"
readerQuestion: "Which tools does ptah mcp serve, and what arguments do they accept?"
goal: "Look up a Ptah MCP tool and construct a valid call."
sourceOfTruth:
  - "internal/mcpserver"
  - "internal/agentapi"
generated: false
searchAliases:
  - MCP tool schema
  - tools list
overlaps:
  - "/operate/ai-agent-connect/"
  - "/operate/ai-agent-changes/"
disposition: keep
---

The running server's `tools/list` response is authoritative for its
`agentapi.Version`. Use the index below to find a Ptah-owned tool, then use that
response for its machine-generated JSON Schema.

The server exposes tools only. It declares no MCP resources or prompts.

## The reading tools

| Tool | Purpose |
| --- | --- |
| `describe_session` | Report policy, configured scopes, targets, and version. |
| `validate_schema` | Validate a declared schema for one dialect. |
| `render_schema` | Render declared schema DDL in dependency order. |
| `schema_lineage` | Trace projected columns, clause reads, and routine writes. |
| `search_docs` | Search Ptah documentation and return each match with its document and enclosing headings. |
| `read_database` | Introspect an operator-configured database target. |
| `inference_plan` | Plan an embedding-generation change and report outbound text. |
| `inference_status` | Report generation progress and cutover blockers. |

## The artifact tools

These tools appear only when the server has a workspace.

| Tool | Purpose | May write |
| --- | --- | --- |
| `read_artifact` | List an artifact directory or read one file with digests. | no |
| `preview_patch` | Validate and diff a proposed artifact patch. | no |
| `apply_patch` | Apply one preview, verify, and undo introduced failures. | yes, when policy permits |

Nothing on this surface applies a migration to a database.

## Session and schema tools

`describe_session` takes no arguments.

`validate_schema`, `render_schema`, and `schema_lineage` accept:

| Argument | Type | Requirement |
| --- | --- | --- |
| `dialect` | string | Required. One dialect accepted by the running server. |
| `source` | object | Required. `root_dirs` and `schema_files`; at least one entry across both. |

Ptah resolves relative schema and inference specification paths against the
workspace first, then the configured source roots in the order shown by
`describe_session`. The resolved path must stay inside the permitted roots.
Ptah refuses sources with a URL scheme.

The workspace section of `describe_session` reports `server_version`.
For the workspace dialect, `validate_schema` and `render_schema` use the same
server version as patch verification. For another dialect or an unpinned
workspace, `server_version` is `default`.

A valid schema returns `"problems": []`. If a schema fails to load during
patch verification, the skipped validation and rendering gates each return
`"diagnostics": []` and explain the skip in `skip_reason`.

`search_docs` accepts the query defined by the running tool schema and returns
the matching Ptah document and heading with its answer. It returns up to
five passages by default and caps `limit` at 50.

## Database and inference tools

`read_database` accepts:

| Argument | Type | Requirement |
| --- | --- | --- |
| `target` | string | A configured database name; omit only when exactly one exists. |
| `schemas` | array | Schemas to inspect; empty uses the connection default. |

The result lists tables, views, and materialized views (`materialized_view`).
The `coverage` field explains which objects it omits. A missing enum,
sequence, or routine tells you nothing about whether it exists.

There is no URL argument. The operator configures the connection when starting
the process, and for an engine an executable provider serves, the provider too.
No tool argument names a manifest, an engine or an executable. A call that adds
one is refused against the tool's input schema.

`inference_plan` and `inference_status` use the argument schemas advertised by
the running server. Their responses distinguish measured state, inferred state,
unsupported behavior, and text that would leave the database.

## Artifact tool arguments

`apply_patch` has `destructiveHint: true` because it can replace an entire
file. If a tool panics, the server reports an internal error for that call.
The outcome of a write may be unknown. Inspect the files before retrying.

`read_artifact` accepts:

| Argument | Type | Requirement |
| --- | --- | --- |
| `artifact` | string | Required: `migrations`, `schema`, or `tests`. |
| `path` | string | A file inside the configured directory; omit to list it. |

In contract `2026-12-31`, `entries` appears only in a directory listing.
A file response includes the path, content, content digest, artifact digest
and notice. The 1 MiB file limit applies to agent content reads and writes.
A listing includes larger files. If a listing fails, `describe_session`
returns `listing_error` for that class. Ignore its count and digest.
The other classes, permissions and database targets remain available.

`preview_patch` accepts:

| Argument | Type | Requirement |
| --- | --- | --- |
| `artifact` | string | Required. |
| `changes` | array | Required file operations. Use the field names from `tools/list`. |
| `expected_digest` | string | The artifact digest this patch was composed against. Required for a later apply. |
| `summary` | string | The model's untrusted description, kept in the audit record. An approval prompt does not show it. |

Paths are relative to the artifact directory and use forward slashes. A new file
needs a directory that exists, a name Windows allows and, for `migrations`, a name
Ptah reads and a version the directory does not have yet. Other names are refused
with `invalid_patch` or `unsafe_path`.

If `apply_patch` would refuse the preview whatever the gates say, the answer has
an `apply_refusal` with the code, the actor and the message of that refusal.

`apply_patch` accepts:

| Argument | Type | Requirement |
| --- | --- | --- |
| `preview_token` | string | Required; returned by `preview_patch`. |
| `patch_id` | string | Required; must belong to the same preview. |

The token is single-use and expires after fifteen minutes. A session keeps the
last 32 previews. Apply refuses a preview made without `expected_digest`, compares the
artifact digest again, runs the configured gates, and either keeps the result or
restores the prior bytes.

When a Go schema repair exposes errors in unchanged files, `revealed`
lists those errors. Check `verification.ok` even if `rolled_back` is false.
Ptah can keep a valid repair while other errors remain. A new error
introduced by the patch still triggers rollback.

## Warnings a call raises

A call reports the warnings its own work raised, such as names PostgreSQL cuts
to 63 bytes in the schema `validate_schema` read. Each call is reported on its
own: a second call that reads the same file reports the same warnings again.
The result carries them twice, after the answer, and neither changes the
response a tool documents:

- A text content item follows the answer, one `warning:` line per kind of
  warning. A model reads it with the answer.
- The result's `_meta` lists them under `ptah.run/warnings`, each with
  `category`, `count`, `message` and `objects`, the line of every object it
  counts. A client program reads them there.

```json
{
  "_meta": {
    "ptah.run/warnings": [
      {
        "category": "truncated-name",
        "count": 3,
        "message": "3 names are longer than 63 bytes; the server keeps their first 63 bytes, and they are read that way; the result's _meta lists them under ptah.run/warnings",
        "objects": [
          "schema file schema.sql: index \"axxx…_idx\" in schema \"public\" is 68 bytes; the server keeps its first 63: \"axxx…\"",
          "schema file schema.sql: index \"bxxx…_idx\" …",
          "schema file schema.sql: index \"cxxx…_idx\" …"
        ]
      }
    ]
  }
}
```

A call that raises no warning carries neither. The server writes nothing about
a call's warnings on its standard error; set `PTAH_LOG_LEVEL=debug` when
starting it to list the objects in its log as well.

## Operations deliberately absent

`schema inspect`, `schema diff`, and `migrations lint` need a scratch database
that Ptah resets destructively. They are not exposed behind read-only MCP names.
Run them through the native CLI, where the person starting the operation also
names the disposable database.

See [Configure agent permissions](../../operate/ai-agent-permissions/) for the
capability model and [Troubleshoot Ptah agent calls](../../operate/ai-agent-troubleshooting/)
for stable failure codes.
