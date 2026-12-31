---
title: Use Ptah Assist
description: Ask one verified question or hold a conversation with a model provider you control.
type: how-to
audience:
  - "application-developer"
  - "platform-engineer"
readerQuestion: "How do I ask Ptah a model-assisted question and see what it verified?"
goal: "Run one Ptah Assist question and distinguish the model answer from Ptah tool evidence."
sourceOfTruth:
  - "internal/cli/assist"
  - "internal/assistloop"
generated: false
searchAliases:
  - Ptah AI assistant
  - explain migrations with AI
overlaps:
  - "/operate/ai-agents/"
  - "/operate/ai-assist-providers/"
  - "/operate/ai-assist-sessions/"
disposition: keep
owns:
  - cli-ptah-assist-context
  - cli-ptah-assist-explain
---

Ptah Assist calls a model you choose through a provider profile you control.
There is no Ptah account, hosted model, or Ptah AI token. The model uses the same
scoped Ptah tools and verification gates that an external MCP client reaches.

:::note[Experimental]
The agent contract may change with `agentapi.Version`, and capability names are
not frozen. Read the reported version instead of assuming it.
:::

## Prerequisites

Configure and test one model profile first:

```bash
ptah assist provider test
```

If no profile resolves, follow [Configure a Ptah Assist provider](../ai-assist-providers/).

## Ask one question

```bash
ptah assist explain \
  --workspace . \
  --migrations-dir ./migrations \
  --dialect postgres \
  "what changed in the last migration?"
```

Without `--workspace`, the model receives reading tools only. A workspace adds
artifact read and preview tools; writes remain refused until `--allow-write`
names an artifact class. [Agent permissions](../ai-agent-permissions/) explains
the shared policy.

Use `--trace` to see each Ptah tool call. A text answer that used no Ptah tool
ends with:

```text
-- No Ptah tool answered, so nothing above was checked against this project.
```

The answer is the model's prose. The tool trace is the evidence that Ptah read,
validated, or rendered something. Do not treat fluent prose as verified merely
because it came through the `ptah` process.

## Preview what leaves the machine

```bash
ptah assist context "what changed in the last migration?" \
  --workspace . --migrations-dir ./migrations --dialect postgres
```

`context` builds the same first provider request as the real run but sends
nothing. It reports bytes for Ptah instructions, tool schemas, conversation,
and total input. On a new session, project content reaches the provider only
after a tool answers. A resumed session includes its prior conversation in the
first request.

Every text-mode run reports how many bytes of project content reached the
provider and how many tool answers supplied them. JSON and JSONL outputs carry
the tool records themselves instead of a summary line.

## Hold a conversation

```bash
ptah assist
```

Interactive commands begin with `/`:

```text
/tools     list the Ptah tools this session can reach
/session   show where the conversation is saved
/trace     show or hide the tool trace
/help      list interactive commands
/exit      leave; Ctrl-D does the same
```

At a terminal the prompt is an edited line:

| Key | What it does |
| --- | --- |
| Up, Down | Walk the questions asked in this session |
| Left, Right | Move the cursor |
| Alt with Left or Right | Move by word |
| Home, End | Jump to the start or the end of the line |
| Backspace, Delete | Remove a character |
| Ctrl-W, Ctrl-U | Delete the word before the cursor, or the line |
| Tab | Complete a directive, where one matches |

Press Esc or Ctrl-C to cancel the current question. At an approval prompt,
either key declines the request. Ptah removes terminal control characters
except newlines and tabs from model text, tool names, and provider errors
before display. This also applies to saved conversations shown as text.

A block pasted from the clipboard arrives as one question, so a schema or an
error message keeps its line breaks instead of being asked a line at a time.

As the answer arrives, Ptah prints each complete Markdown block or finished
line of prose to the terminal. Code blocks highlight common SQL, Go, and
configuration tokens even if the block has no language label.
Ptah holds unfinished text until it can render it
or the answer ends. The spinner stays visible while you wait. Ptah wraps the
answer to the terminal width when it prints each part. Resizing the window
does not reformat text that Ptah has already printed.

Set `NO_COLOR` or use `TERM=dumb` for a plain opening message. The audit
notice on standard error is plain on both `ptah assist` and `ptah mcp`.

The history lives in the session and is not written to disk. The conversation
itself is saved under `.ptah/sessions` unless `--ephemeral` is passed, and a
second copy of what was typed would not honor that flag.

Reading from a pipe or a file keeps the plain behavior, so a scripted run
behaves the same as it always did:

```bash
printf 'what migrations are there?\n/exit\n' | ptah assist
```

When a patch requires approval, Ptah shows the artifact, paths, and exact digest
before asking whether to allow it once or for the session. The one-shot
`--non-interactive` mode refuses an operation that needs approval instead of
assuming consent.

## Read output from a program

```bash
ptah assist explain "what changed?" \
  --workspace . --migrations-dir ./migrations --dialect postgres \
  --format jsonl
```

Approval prompts go to standard error. JSON retains the model text,
including escaped control characters.

JSONL writes session, request, tool, and answer records as each completes. The
final answer carries `verified`, `stop_reason`, and any error. Exit `0` means the
run finished, `1` means a provider or execution limit stopped it, and `2` means
the configuration was invalid.

One request may make 40 tool calls. Change the limit with `--max-tool-calls` or
`PTAH_MAX_TOOL_CALLS`; the value must be positive.

An incomplete reply has a stop reason of `output limit`, `filtered`, or
`unknown`. A provider refusal counts as `filtered` even if the provider reports
a normal stop. Ptah keeps the refusal text, skips calls from incomplete turns,
records them as failed, and exits with code `1`.

Tool warnings appear before structured results so you
can see them in the trace and the model receives them even on long answers.

Use `--ephemeral` when the conversation must not be saved. The separate agent
audit log still records Ptah's permission decisions. Read
[Manage Ptah Assist sessions](../ai-assist-sessions/) for storage, resuming, and
retention.
