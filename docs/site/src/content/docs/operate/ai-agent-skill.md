---
title: Install the agent skills
description: Teach Claude Code, Codex, Cursor or GitHub Copilot to change a schema through Ptah and to adopt an existing database, with the skills Ptah ships.
type: how-to
audience:
  - "application-developer"
readerQuestion: "How do I teach my coding agent to change a schema with Ptah?"
goal: "Install the Ptah skills where the agent reads skills, and keep them current."
sourceOfTruth:
  - "docs/skills"
  - "internal/skills"
  - "internal/cli/skill"
owns:
  - cli-ptah-skill-install
  - cli-ptah-skill-list
generated: false
searchAliases:
  - agent skill
  - SKILL.md
  - Claude Code skill
  - Codex skill
overlaps:
  - "/operate/ai-agents/"
  - "/operate/ai-agent-connect/"
disposition: keep
---

Ptah ships two skills. `ptah-schema` is for a project that uses Ptah already,
and `ptah-adopt` for a database that does not.

The `ptah-schema` skill asks the agent to edit the desired schema and check
how the project applies changes. It uses paired migrations for `ptah.sum`
and the Atlas workflow for `atlas.sum`. For a project file without a migration
directory, it plans a direct change and asks before starting a history.
If lint rejects a local, unshared migration, the skill explains how to
remove the unapplied pair before generating a correction.

The `ptah-adopt` skill brings an existing database under Ptah. The agent finds
the engine and the tool that migrates the database today, exports the live
schema, shows with a drift check that the file describes it, and records the
current state as applied. It reads a shared database only when you ask for it,
it asks for credentials in environment variables, and it waits for your approval
before each command that changes a database.

A skill is a `SKILL.md` file. The sources are under `docs/skills` in the Ptah
repository, and every `ptah` binary carries a copy, so the skills you install
match the binary you run.

## 1. See what Ptah ships

```bash
ptah skill list
```

Each skill is listed with its description, the text an agent reads to decide
when to use it.

## 2. Install the skills for your agent

Run this from the project root, and name your agent. It installs both skills:

```bash
ptah skill install --agent claude
```

`--agent` takes `claude`, `codex`, `cursor` or `copilot`, and is repeatable.
Each agent reads skills from a fixed directory under the project:

| Agent | Directory |
| --- | --- |
| Claude Code | `.claude/skills/` |
| Codex | `.agents/skills/` |
| Cursor | `.agents/skills/` |
| GitHub Copilot | `.agents/skills/` |

Codex, Cursor and GitHub Copilot share `.agents/skills/`, so naming more than
one of them writes each skill once. Commit the directory, so everyone who works
on the project, and every agent run in CI, gets the same skills.

To install for every project on your machine, add `--user`. The skills then go
under your home directory, in the same relative directory:

```bash
ptah skill install --agent codex --agent cursor --user
```

For an agent that reads skills from somewhere else, name the directory with
`--skills-dir`. Name a skill to install only that one. This command writes
`./tools/skills/ptah-schema/SKILL.md`:

```bash
ptah skill install ptah-schema --skills-dir ./tools/skills
```

The command prints one line per file, `written` or `unchanged`.

## 3. Keep them current

The skills name commands and flags, which change between Ptah releases. After
an upgrade, run the same install command again. A file already holding the new
content stays `unchanged`.

A file you edited holds other content, and the install stops before it writes
anything, naming the file. Add `--overwrite` to replace it with the shipped
skill. Nothing is ever deleted, so a skill Ptah stops shipping stays until you
remove it.

## How the skills stay true to the CLI

CI runs the SQLite examples of both skills on Linux, macOS and Windows. Each run
starts in an empty directory and checks the output of the commands in order. The
examples cover the adoption of a database, a dry run of a saved plan, an Atlas
migration, and recovery from a lint error.

## Use them with the MCP server

The `ptah-schema` skill also covers a session where the agent has Ptah's MCP tools. It
tells the agent to prefer `validate_schema`, `render_schema`, `read_database`
and `search_docs` where they fit, and to change files only through
`preview_patch` and `apply_patch`. [Connect an MCP client](../ai-agent-connect/)
sets that up, and [Configure agent permissions](../ai-agent-permissions/)
decides what the session may do. The skill grants nothing: it describes a
workflow, and the session's policy still decides what the agent may read or
change.
