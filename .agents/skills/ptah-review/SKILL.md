---
name: ptah-review
description: Review a Ptah change or prepare its pull request or issue. Use for final diff inspection, regression evidence, architecture and compatibility decisions, CI status, plain-English descriptions, and the required before-and-after diagram.
---

# Review and describe a Ptah change

## Review the whole change

1. List the issues the PR closes with
   `gh pr view <number> --json closingIssuesReferences` and compare that list
   with the issues it means to close. GitHub also closes an issue named after a
   closing keyword in a negated sentence, such as "does not fix #N". For each
   issue, confirm the diff covers every item in its body and in later
   maintainer comments. Report an item that is only partly fixed; as the
   author, finish it or drop the closing keyword.
2. Read the current description. Compare the complete diff against the actual
   base, including generated files and module pins. Keep work from other
   agents separate from the intended change.
3. Trace the changed behavior through its production caller. Check the owning
   boundary and affected consumers; a helper's own tests do not prove it runs.
4. Look for lost schema information, mistaken deletion intent, partial or
   uncertain execution, retry safety, error identity, and cleanup where those
   risks apply. Use the schema or provider skill for a changed contract.
5. Check native, default compatibility, and strict behavior when they share
   the path. Declare `GENERAL CAPABILITY` or `COMPATIBILITY ADAPTER` for
   compat additions as the compatibility policy requires.
6. Compare each claim with its evidence. Confirm the regression fails for the
   original defect and passes with the fix. Separate host-contract evidence
   from live engine evidence, and compilation from runtime behavior.
7. Inspect remaining risk rather than launching broad tests again. Use
   [validation](../ptah-validation/SKILL.md) for required checks and current-head
   CI status. Treat a required failure or missing result as unresolved.

## Look for defects that recur

These defects have reached review in this repository repeatedly. Check the
ones the change touches:

- When include, exclude, or schema scoping keeps an object or protects it from
  a drop, what it depends on stays too, where the engine has it: foreign-key
  targets, trigger functions, the types and domains its columns use, and the
  sequences and functions its defaults, generated columns, and checks call.
- Each name comparison follows the engine's rule for that kind of name. On
  MySQL and MariaDB, `lower_case_table_names` governs database and table names,
  while column, index, and routine names are case-insensitive. On SQL Server,
  the database collation governs object names. All selectors of one command
  use the same rule.
- A new exemption from a refusal is no wider than its case. A test shows that
  an object the refusal exists for is still refused.
- The dev-database rehearsal starts from the state the plan was computed
  against, including the objects a scope keeps.
- A presence check verifies the layout of what it found, not only its name,
  so another tool's table with the same name is not taken for Ptah's.
- A refusal of an unmatched selector applies to every command that drops data.
- A fix that accepts a case moves the rows that pinned its refusal from the
  failure-path test to the happy-path test.
- A claim that a reported command now succeeds comes from running that command.
- Engines that answer differently each get a live test row.

For a large or data-sensitive change, request an independent review when an
agent is available. Give it the request, base and head revisions, raw diff,
and applicable checks, with a bounded scope. Have it inspect production
callers and report concrete failure cases, not preferences. Verify each
finding against the current code before changing it. Resolve substantive
findings before repeating review; review the fixes and affected contracts
again, not unchanged parts of the tree. The
[workflow guidance](../../references/agent-workflows.md) covers delegation
and evidence for longer tasks.

## Prepare the PR or issue

Read [review policy](../../references/review.md) and
`.github/pull_request_template.md` before publishing. Keep the template's
headings and remove drafting comments. Use short, plain American English.

- Start `Summary` with the affected contributor or user, the concrete
  problem, and its consequence. Do not start with a file inventory.
- Use `Goal and motivation` for the supported reason and intended improvement.
  Separate measurements from expected benefits; do not invent token savings,
  speedups, security impact, or parity claims.
- Use `Expected outcome` for observable success conditions and scope. Include
  the required Mermaid diagram comparing the same scenario under `Before`
  and `After (with this PR)`. Internal changes show the contributor workflow
  or structure, without inventing a runtime effect. Verify the diagram.
- State material risks, component/release dependencies, and limitations in
  `Risks and compatibility`.
- In `Verification`, state commands, results, environments, and unverified
  outcomes. Distinguish passed, failed, blocked, deferred, and inapplicable
  checks. Include the missing regression case for a behavioral fix.
- Keep issue labels accurate, honor `frozen` and `hold-off-merge`, and use a
  closing keyword only when the complete issue is resolved.

Read the title and opening without the rest of the description. They must
explain why the change matters. After substantive edits, replace stale claims
throughout the description instead of appending a progress diary.
