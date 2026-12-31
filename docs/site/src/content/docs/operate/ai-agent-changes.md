---
title: Review and apply an agent patch
description: Use Ptah's digest-bound preview, approval, application, and verification workflow for migration, schema, or test files.
type: how-to
audience:
  - "application-developer"
  - "platform-engineer"
readerQuestion: "How does a model propose and safely apply a Ptah artifact change?"
goal: "Review and apply one digest-bound agent patch, or stop after preview."
sourceOfTruth:
  - "internal/mcpserver"
  - "internal/agentpatch"
generated: false
searchAliases:
  - MCP preview patch
  - agent migration patch
overlaps:
  - "/operate/ai-agent-permissions/"
  - "/reference/mcp-tools/"
disposition: keep
---

An agent change uses the same sequence for migration, schema, and test
artifacts: read the current digest, preview a patch against that digest, approve
when policy requires it, then apply the exact preview.

## Prerequisites

Start the session with a workspace, the artifact directory, and the target
dialect. Add `--allow-write` for the class only if this session may apply:

```bash
ptah mcp --workspace . --migrations-dir ./migrations --dialect postgres \
  --allow-write migrations
```

## 1. Read the artifact

`read_artifact` returns the artifact digest. Omit `path` for a listing
with the size and digest of each file. A file read includes only that
file's content and digest, along with the artifact digest and the notice
that repository content is data. Files over 1 MiB still count toward the
digest. Local validation checks them, but the agent cannot read or change
their contents.

The agent must carry the artifact digest into `preview_patch` as
`expected_digest`. Omitting it can produce a preview, but `apply_patch` refuses
that preview before it asks anyone for approval. Preview again with the
`base_digest` from the answer.

## 2. Preview the patch

The preview request names the artifact, current digest, summary, and file
changes:

```json
{
  "artifact": "migrations",
  "expected_digest": "sha256:90fde6…",
  "summary": "add a created_at column to users",
  "changes": [
    {
      "path": "1700000100_users_created_at.up.sql",
      "operation": "create",
      "content": "ALTER TABLE users ADD COLUMN created_at TIMESTAMPTZ NOT NULL DEFAULT now();\n"
    },
    {
      "path": "1700000100_users_created_at.down.sql",
      "operation": "create",
      "content": "ALTER TABLE users DROP COLUMN created_at;\n"
    }
  ]
}
```

`preview_patch` writes nothing. It returns a diff, base and projected digests,
whether approval is required, a patch ID, and a preview token. The token expires
after fifteen minutes, is single-use, and belongs to that patch ID.

The diff has the format `diff -u` prints. A changed final newline shows as a
changed last line with `\ No newline at end of file`, and an empty file that a
patch creates or deletes shows as the two header lines.

A patch that could not be applied is refused here, before anyone is asked:

- a migration name that Ptah does not read, or a second file for a version the
  directory already has;
- a file in a directory that does not exist. A patch creates no directories, so
  create the directory first;
- a new name that Windows does not allow, such as one with a `:` or a `?`, on
  every platform.

These rules hold for the Ptah and the Atlas directory format. They ask about the
names the patch adds. A directory that Ptah could not read before the patch, for
example because of a stray `hello.sql`, still gives a preview, and
`apply_refusal` in the answer says why `apply_patch` refuses it and who has to
act:

```json
{
  "apply_refusal": {
    "code": "verification_unavailable",
    "actor": "operator",
    "retryable": false,
    "message": "Ptah cannot read the migration directory, with this patch or without it: …"
  }
}
```

A preview without `expected_digest` has an `apply_refusal` too.

Review-only work stops here. Let the token expire. A session keeps the last 32
previews, and one more takes the place of the oldest.

## 3. Apply the exact preview

`apply_patch` takes only `preview_token` and `patch_id`. It refuses a spent,
expired, unknown, or mismatched token. It also refuses when the artifact digest
changed after preview; read the artifact again and compose a new patch against
the new state.

Ptah runs gates before and after the write:

| Artifact | Verification |
| --- | --- |
| `migrations` | integrity file matches, the runner can load versioned and repeatable migrations, and SQL parses and lints |
| `schema` | Go annotations and SQL, HCL, YAML and DBML documents load, validate, and render for the configured dialect |
| `tests` | YAML and Atlas `*.test.hcl` files parse, and case names are unique in each schema and migration test suite |

Ptah manages `ptah.sum` and `atlas.sum` and refreshes the integrity file
after a migration patch. If a file outside the patch differs from the
recorded directory, Ptah stops before writing. Review the files in the error
and run `ptah migrations hash` only if those changes should be kept.
A directory without an integrity file can still receive its first patch.

The apply response reports baseline and verification results plus diagnostics
introduced or resolved by this patch. When a Go repair clears a load
error, `revealed` lists errors in unchanged files that the first error hid.
To confirm a validation or rendering error, Ptah checks the original Go
declarations in memory with the unknown attribute removed. The repair can stand while `verification.ok` is false.
Use the remaining diagnostics to plan the next repair.

## 4. Verify the outcome

A successful response has `rolled_back: false` and no introduced errors. If the
patch introduces a gate error, Ptah restores the previous files and their
permissions, including the original checksum file. It does not recompute the
checksums during rollback. It returns `rolled_back: true` with the gate,
rule, path, line, and message.

If you see `rollback_failed`, inspect the files and checksums before retrying.
A write may have reached disk even if the final directory sync failed.
If Ptah reports a lock release error after verification, check the result
digest and audit record. The patch took effect.

Review the domain meaning of the change even when gates pass. Ptah proves path
containment, artifact integrity, and the configured structural checks. It does
not prove that a syntactically valid migration represents the business change
you intended, and it does not analyze destructive SQL on this surface.

## Audit the session

With a workspace, Ptah writes one JSON line per decision to
`.ptah/agent-audit.jsonl` unless `--audit-log` chooses another path.
Artifact listings and digests exclude `.ptah` and `.git`. Choose a log path
outside the files included in a digest, or Ptah refuses to start.

Records
include refusals, capability decisions, approval, paths, before and after
digests, and gates. `caller_summary` is the model's untrusted text and is
excluded from the patch identity.
