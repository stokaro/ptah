// Compares the commands, data sources and directives that the Atlas repository
// documents with scripts/data/atlas-documented-names.json, which gives each
// name a status in Ptah.
//
//   node scripts/check-atlas-documented-names.mjs <atlas checkout>
//     fails on a documented name that the list does not hold
//   node scripts/check-atlas-documented-names.mjs --table [--write]
//     fails when the table in docs/conformance.md is not the one the list makes
//   node scripts/check-atlas-documented-names.mjs --selftest
//
// The community release that ptah-compat is measured against has only a part of
// these names, so Renovate, which moves that release, does not show a new one.
// The checkout needs the directories skills and atlasexec. Only names are read.
import assert from "node:assert/strict";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const listPath = join(root, "scripts", "data", "atlas-documented-names.json");
const pagePath = join(root, "docs", "conformance.md");
const begin = "<!-- BEGIN atlas-documented-names -->";
const end = "<!-- END atlas-documented-names -->";

const statuses = {
  community: "In the community binary",
  supported: "Supported",
  partial: "Supported in part",
  planned: "Planned",
  declined: "Not planned",
};
const titles = { commands: "Command", data_sources: "Data source", directives: "Directive" };

// Commands that only group others. `schema plan` is a command and a group.
const groups = new Set(["migrate", "schema", "script", "cloud", "tool", "config", "security", "schema plan", "schema stats", "cloud repo", "cloud database", "cloud migration"]);

// Words after "atlas" in code that is not a command line of the program.
const notCommands = new Set(["in-memory", "user"]);

// Data sources of the Terraform provider, which the same pages describe.
const terraform = new Set(["atlas_schema", "atlas_migration"]);

// Fewer names than these means that the documentation moved or a pattern
// stopped matching, which must not read as "nothing new".
const floors = { commands: 30, data_sources: 10, directives: 6 };

function files(directory, suffix) {
  if (!existsSync(directory)) {
    return [];
  }
  return readdirSync(directory, { recursive: true })
    .map((name) => join(directory, String(name)))
    .filter((name) => name.endsWith(suffix) && !name.endsWith("_test.go"));
}

// command returns the command that a list of words starts with. A word after a
// group belongs to the command; a word after a command is an argument.
function command(words) {
  let name = words[0];
  for (const word of words.slice(1)) {
    if (!groups.has(name) || !/^[a-z][a-z-]*$/.test(word)) {
      break;
    }
    name = `${name} ${word}`;
  }
  return name;
}

// code returns the code of a Markdown file: fenced lines and inline spans.
// Prose says "Atlas schema" without naming a command.
function code(markdown) {
  const parts = [];
  let fenced = false;
  for (const line of markdown.split("\n")) {
    if (/^\s*(```|~~~)/.test(line)) {
      fenced = !fenced;
    } else if (fenced) {
      parts.push(line.replace(/^\s*(#|\/\/).*$/, ""));
    } else {
      parts.push(...[...line.matchAll(/`([^`]+)`/g)].map((match) => match[1]));
    }
  }
  return parts;
}

export function documented(checkout) {
  const found = { commands: new Map(), data_sources: new Map(), directives: new Map() };
  const add = (kind, name, file) => {
    if (!found[kind].has(name)) {
      found[kind].set(name, file.slice(checkout.length + 1));
    }
  };
  for (const file of files(join(checkout, "skills"), ".md")) {
    const text = readFileSync(file, "utf8");
    for (const part of code(text)) {
      for (const [, words] of part.matchAll(/(?<![\w./-]|gh )atlas ((?:[a-z][a-z-]*)(?: [a-z][a-z-]*)*)/g)) {
        const name = command(words.split(" "));
        if (!notCommands.has(name) && !groups.has(words)) {
          add("commands", name, file);
        }
      }
    }
    for (const pattern of [/\bdata "([a-z_]+)"/g, /\bdata\.([a-z][a-z_]+)\.[a-z]/g, /`([a-z]+_[a-z_]+)` data source/g]) {
      for (const [, name] of text.matchAll(pattern)) {
        if (!terraform.has(name)) {
          add("data_sources", name, file);
        }
      }
    }
    for (const [, name] of text.matchAll(/--\s?atlas:([a-z_]+)/g)) {
      add("directives", `atlas:${name}`, file);
    }
  }
  for (const file of files(join(checkout, "atlasexec"), ".go")) {
    for (const [, words] of readFileSync(file, "utf8").matchAll(/\[\]string\{((?:"[a-z][a-z-]*"(?:,\s*)?)+)/g)) {
      add("commands", command([...words.matchAll(/"([^"]+)"/g)].map((match) => match[1])), file);
    }
  }
  return found;
}

function readList() {
  const list = JSON.parse(readFileSync(listPath, "utf8"));
  for (const kind of Object.keys(titles)) {
    for (const [name, entry] of Object.entries(list[kind])) {
      assert.ok(statuses[entry.status], `${name}: unknown status ${JSON.stringify(entry.status)}`);
      assert.ok(entry.status === "community" || entry.note, `${name}: a status other than community needs a note`);
      assert.ok(entry.status !== "planned" || /stokaro\/ptah#\d+/.test(entry.note), `${name}: a planned name needs its issue`);
    }
    const names = Object.keys(list[kind]);
    assert.deepEqual(names, names.toSorted(), `${kind} are not in alphabetical order`);
  }
  return list;
}

// compare returns what the list lacks, as lines for a reader.
export function compare(found, list) {
  const problems = [];
  for (const [kind, names] of Object.entries(found)) {
    if (names.size < floors[kind]) {
      problems.push(`only ${names.size} ${kind} found, expected at least ${floors[kind]}: the documentation moved or a pattern no longer matches`);
    }
    for (const [name, file] of names) {
      if (!Object.hasOwn(list[kind], name)) {
        problems.push(`${titles[kind].toLowerCase()} ${name} has no entry (documented in ${file})`);
      }
    }
  }
  return problems;
}

function table(list) {
  const lines = [begin, "", "| Name | Kind | Status in `ptah-compat` | Note |", "| --- | --- | --- | --- |"];
  for (const [kind, title] of Object.entries(titles)) {
    for (const [name, { status, note }] of Object.entries(list[kind])) {
      if (status !== "community") {
        lines.push(`| \`${name}\` | ${title} | ${statuses[status]} | ${note.replaceAll("|", "\\|")} |`);
      }
    }
  }
  return [...lines, "", end].join("\n");
}

function checkTable(write) {
  const page = readFileSync(pagePath, "utf8");
  const from = page.indexOf(begin);
  const to = page.indexOf(end);
  assert.ok(from >= 0 && to > from, `${pagePath} has no ${begin} section`);
  const wanted = page.slice(0, from) + table(readList()) + page.slice(to + end.length);
  if (wanted === page) {
    return true;
  }
  if (write) {
    writeFileSync(pagePath, wanted);
    return true;
  }
  console.error("check-atlas-documented-names: docs/conformance.md is stale; run node scripts/check-atlas-documented-names.mjs --table --write");
  return false;
}

function selftest() {
  const checkout = mkdtempSync(join(tmpdir(), "atlas-names-"));
  try {
    mkdirSync(join(checkout, "skills", "a"), { recursive: true });
    mkdirSync(join(checkout, "atlasexec"));
    writeFileSync(join(checkout, "skills", "a", "x.md"), [
      "Run atlas prose here, or `atlas schema plan approve --url x` and `gh atlas init-action`.",
      "```bash",
      "# atlas comment here",
      "$ atlas migrate apply staging",
      "atlas cloud",
      "the atlas user role",
      "atlas login",
      "```",
      'data "template_dir" "x" {}, a `blob_dir` data source, and ${data.sql.tenants.values}',
      "-- atlas:renamed_from old",
      "The image arigaio/atlas:latest is not a directive.",
    ].join("\n"));
    writeFileSync(join(checkout, "atlasexec", "x.go"), 'args := []string{"script", "push", "--format"}\n');
    writeFileSync(join(checkout, "atlasexec", "x_test.go"), 'args := []string{"only", "--test"}\n');
    const found = documented(checkout);
    assert.deepEqual([...found.commands.keys()].toSorted(), ["login", "migrate apply", "schema plan approve", "script push"]);
    assert.deepEqual([...found.data_sources.keys()], ["template_dir", "sql", "blob_dir"]);
    assert.deepEqual([...found.directives.keys()], ["atlas:renamed_from"]);

    const names = (count, prefix) => new Map(Array.from({ length: count }, (_, index) => [`${prefix}${index}`, "skills/x.md"]));
    const full = { commands: names(30, "c"), data_sources: names(10, "d"), directives: names(6, "e") };
    const listed = Object.fromEntries(Object.entries(full).map(([kind, map]) => [kind, Object.fromEntries([...map.keys()].map((name) => [name, {}]))]));
    assert.deepEqual(compare(full, listed), []);
    delete listed.commands.c7;
    assert.deepEqual(compare(full, listed), ["command c7 has no entry (documented in skills/x.md)"]);
    full.directives.delete("e0");
    assert.match(compare(full, listed).join("\n"), /only 5 directives found, expected at least 6/);
  } finally {
    rmSync(checkout, { recursive: true, force: true });
  }
  console.log("check-atlas-documented-names: selftest OK");
}

const [argument, option] = process.argv.slice(2);
if (argument === "--selftest") {
  selftest();
} else if (argument === "--table") {
  process.exitCode = checkTable(option === "--write") ? 0 : 1;
} else if (argument) {
  const found = documented(argument.replace(/\/+$/, ""));
  const problems = compare(found, readList());
  for (const problem of problems) {
    console.error(`check-atlas-documented-names: ${problem}`);
  }
  if (problems.length > 0) {
    console.error("Give each name a status in scripts/data/atlas-documented-names.json, then run --table --write.");
    process.exitCode = 1;
  } else {
    console.log(`check-atlas-documented-names: OK (${Object.values(found).map((names) => names.size).join(", ")} names)`);
  }
} else {
  console.error("usage: check-atlas-documented-names.mjs <atlas checkout> | --table [--write] | --selftest");
  process.exitCode = 2;
}
