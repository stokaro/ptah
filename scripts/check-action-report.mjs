// Checks what the GitHub Action tells a reviewer: the pull request comment, the
// check run and the exit status of its last step.
//
// Each case gives the modules the report files and the exit codes that run.sh
// leaves, and a stub GitHub client that records the calls. A change that turns
// the verdict of a destructive plan into a success fails here.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const action = join(dirname(fileURLToPath(import.meta.url)), "..", ".github", "actions", "ptah");
const require = createRequire(import.meta.url);
const comment = require(join(action, "comment.js"));
const checkRun = require(join(action, "check-run.js"));
const { marker } = require(join(action, "unit.js"))();

const clean = { highest: "safe", destructive: false };
const destructive = { highest: "destructive", destructive: true };
const finding = {
  rule: "destructive/drop-column",
  severity: "error",
  file: "migrations/2_b.up.sql",
  line: 3,
  message: "drops a column",
};
// A message that quotes a name from the migration, as an attacker would write it.
const hostile = {
  rule: "naming|</code>",
  severity: "warning",
  file: "migrations/3_c.up.sql",
  message: "rename `a|b`\n\n</details> <img src=x> @octocat [x](https://evil.example) #12 GH-4 www.evil.example $x$",
};

// verdict is what the check run has to say, and status is what the last step
// exits with. text lists what the comment has to contain.
const cases = [
  {
    name: "a clean plan",
    safety: clean,
    lint: { findings: [] },
    verdict: { conclusion: "success", title: "Ptah migration safety: safe" },
    status: 0,
    text: ["Safety: safe.", "Plan command: exit 0.", "Lint JSON (0 finding(s))", "ALTER TABLE users"],
  },
  {
    name: "a destructive plan",
    safety: destructive,
    codes: { SAFETY: "2" },
    verdict: { conclusion: "failure", title: "Ptah found destructive migration statements" },
    status: 2,
    text: ["Safety: destructive.", "Safety command: exit 2."],
  },
  {
    name: "a destructive plan that the workflow allows",
    safety: destructive,
    verdict: { conclusion: "success", title: "The workflow allowed destructive migration statements" },
    status: 0,
    text: ["Safety: destructive.", "Safety command: exit 0."],
  },
  {
    name: "lint findings",
    safety: clean,
    lint: { findings: [hostile, finding] },
    codes: { LINT: "1" },
    verdict: { conclusion: "failure", title: "Ptah migration safety: safe" },
    status: 1,
    text: [
      "Lint command: exit 1.",
      "Lint JSON (2 finding(s))",
      "| Severity | Rule | Location | Message |\n| --- | --- | --- | --- |\n" +
        "| error | <code>destructive/drop-column</code> | <code>services/api/migrations/2&#95;b.up.sql:3</code> | drops a column |\n" +
        "| warning | <code>naming&#124;&lt;/code&gt;</code> | <code>services/api/migrations/3&#95;c.up.sql</code> | " +
        "rename \\`a\\|b\\` &lt;/details&gt; &lt;img src=x&gt; @\u200boctocat \\[x\\]\\(https:\u200b//evil.example\\) " +
        "#\u200b12 GH-\u200b4 www\u200b.evil.example <span>$</span>x<span>$</span> |\n",
    ],
    annotations: [
      {
        path: "services/api/migrations/2_b.up.sql",
        start_line: 3,
        end_line: 3,
        annotation_level: "failure",
        title: "destructive/drop-column",
        message: "drops a column",
      },
    ],
  },
  {
    name: "a lint that stopped",
    safety: clean,
    lint: { findings: [], error: { message: "no such column: extra" } },
    codes: { LINT: "2" },
    verdict: { conclusion: "failure", title: "Ptah migration safety: safe" },
    status: 2,
    text: ["Lint stopped: no such column: extra"],
  },
  {
    name: "a failed plan",
    safetyError: "error: no database",
    codes: { PLAN: "3", SAFETY: "3" },
    verdict: { conclusion: "failure", title: "Ptah migration safety: unknown" },
    status: 3,
    text: ["Safety: unknown", "Plan command: exit 3.", "error: no database"],
  },
  {
    name: "a plan that fails after its safety report",
    safety: clean,
    codes: { PLAN: "3" },
    verdict: { conclusion: "failure", title: "Ptah migration safety: safe" },
    status: 3,
    text: ["Plan command: exit 3.", "Safety command: exit 0."],
  },
  {
    name: "a failed generation",
    safety: clean,
    generate: "error: the directory is not writable",
    codes: { GENERATE: "4" },
    verdict: { conclusion: "failure", title: "Ptah migration generation failed" },
    status: 4,
    text: ["Generate command: exit 4.", "error: the directory is not writable"],
  },
];

const work = mkdtempSync(join(tmpdir(), "ptah-action-report-"));
// The checkout of the workflow, and the directory of it the action ran in.
process.env.GITHUB_WORKSPACE = work;
process.env.PTAH_WORKING_DIRECTORY = "services/api";
let problems = 0;

async function check(name, body) {
  try {
    await body();
  } catch (error) {
    problems++;
    console.error(`check-action-report: ${name}: ${error.message}`);
  }
}

// prepare writes the report files of a case and sets the environment that
// action.yml passes to the modules.
function prepare(testCase) {
  const file = (name, content) => {
    if (content === undefined) {
      return "";
    }
    const path = join(work, name);
    writeFileSync(path, typeof content === "string" ? content : JSON.stringify(content));
    return path;
  };
  const codes = { PLAN: "0", SAFETY: "0", LINT: "0", GENERATE: "0", ...testCase.codes };
  Object.assign(process.env, {
    PTAH_PLAN_PATH: file("plan.sql", "ALTER TABLE users ADD COLUMN email text;\n"),
    PTAH_SAFETY_PATH: file("safety.json", testCase.safety),
    PTAH_SAFETY_ERROR_PATH: file("safety.err", testCase.safetyError),
    PTAH_LINT_PATH: file("lint.json", testCase.lint),
    PTAH_LINT_ERROR_PATH: "",
    PTAH_GENERATE_PATH: file("generate.txt", testCase.generate),
    PTAH_GENERATED_LIST_PATH: "",
    PTAH_DESTRUCTIVE: String(testCase.safety?.destructive ?? "unknown"),
    PTAH_PLAN_EXIT_CODE: codes.PLAN,
    PTAH_SAFETY_EXIT_CODE: codes.SAFETY,
    PTAH_LINT_EXIT_CODE: codes.LINT,
    PTAH_GENERATE_EXIT_CODE: codes.GENERATE,
  });
  return codes;
}

// client records the calls a module makes and answers with the given comments.
function client(comments) {
  const calls = [];
  const record = (name) => async (request) => {
    calls.push({ name, request });
    return { data: { id: 11 } };
  };
  return {
    calls,
    github: {
      paginate: async () => comments,
      rest: {
        checks: { create: record("check"), update: record("check-update") },
        issues: { listComments: {}, createComment: record("create"), updateComment: record("update") },
      },
    },
    context: {
      repo: { owner: "acme", repo: "shop" },
      sha: "merge-sha",
      payload: { pull_request: { number: 7, head: { sha: "head-sha" } } },
    },
    core: { info() {}, warning: (message) => assert.fail(`unexpected warning: ${message}`) },
  };
}

for (const testCase of cases) {
  await check(testCase.name, async () => {
    const codes = prepare(testCase);

    const checks = client([]);
    await checkRun(checks);
    assert.equal(checks.calls.length, 1);
    const { request } = checks.calls[0];
    assert.deepEqual({ conclusion: request.conclusion, title: request.output.title }, testCase.verdict);
    assert.equal(request.head_sha, "head-sha");
    assert.deepEqual(request.output.annotations, testCase.annotations);

    const comments = client([]);
    await comment(comments);
    assert.deepEqual(comments.calls.map((call) => call.name), ["create"]);
    const { body, issue_number } = comments.calls[0].request;
    assert.equal(issue_number, 7);
    assert.equal(body.split("\n", 1)[0], marker);
    for (const text of testCase.text) {
      assert.ok(body.includes(text), `the comment leaves out ${JSON.stringify(text)}:\n${body}`);
    }

    const last = spawnSync("bash", [join(action, "verdict.sh")], {
      env: {
        PATH: process.env.PATH,
        PLAN_EXIT_CODE: codes.PLAN,
        SAFETY_EXIT_CODE: codes.SAFETY,
        GENERATE_EXIT_CODE: codes.GENERATE,
        LINT_EXIT_CODE: codes.LINT,
      },
    });
    assert.equal(last.status, testCase.status, `the last step exits ${last.status}`);
  });
}

await check("an existing comment", async () => {
  prepare(cases[0]);
  const comments = client([
    { id: 1, body: "A person wrote this", user: { type: "User" } },
    { id: 2, body: `${marker}\nquoted by a person`, user: { type: "User" } },
    { id: 3, body: `${marker}\nan earlier run`, user: { type: "Bot" } },
  ]);
  await comment(comments);
  assert.deepEqual(
    comments.calls.map((call) => [call.name, call.request.comment_id]),
    [["update", 3]],
  );
});

// many returns a report with a finding on each of the first lines of a file.
const many = (count) => ({
  findings: Array.from({ length: count }, (_, index) => ({ ...finding, line: index + 1 })),
});

await check("more annotations than one request takes", async () => {
  prepare({ safety: clean, lint: many(120), codes: { LINT: "1" } });
  const checks = client([]);
  await checkRun(checks);
  assert.deepEqual(
    checks.calls.map(({ name, request }) => [name, request.check_run_id, request.output.annotations.length]),
    [["check", undefined, 50], ["check-update", 11, 50], ["check-update", 11, 20]],
  );
  const lines = checks.calls.flatMap(({ request }) => request.output.annotations.map((item) => item.start_line));
  assert.deepEqual(lines, Array.from({ length: 120 }, (_, index) => index + 1));

  const comments = client([]);
  await comment(comments);
  const { body } = comments.calls[0].request;
  assert.equal(body.split("| error |").length - 1, 50);
  assert.ok(body.includes("70 more finding(s) are in the lint report."), body.slice(0, 400));
});

await check("a long list of findings leaves room for the plan", async () => {
  const report = many(50);
  report.findings.forEach((item) => { item.message = "a long reason ".repeat(60); });
  prepare({ safety: clean, lint: report, codes: { LINT: "1" } });
  const comments = client([]);
  await comment(comments);
  const { body } = comments.calls[0].request;
  assert.ok(body.includes("ALTER TABLE users"), "the plan is cut off");
  assert.match(body, /\d+ more finding\(s\) are in the lint report\./);
});

await check("a check run the token may not create", async () => {
  prepare({ safety: clean, lint: { findings: [finding, { ...finding, severity: "info", file: "../../../outside.sql" }] }, codes: { LINT: "1" } });
  const logged = [];
  const log = (level) => (message, properties) => logged.push({ level, message, ...properties });
  const refused = client([]);
  refused.github.rest.checks.create = async () => { throw new Error("Resource not accessible by integration"); };
  refused.core = { info() {}, error: log("error"), warning: log("warning"), notice: log("notice") };
  await checkRun(refused);
  assert.deepEqual(logged, [
    { level: "warning", message: "Could not create Ptah check run: Resource not accessible by integration" },
    { level: "error", message: "drops a column", title: "destructive/drop-column", file: "services/api/migrations/2_b.up.sql", startLine: 3 },
  ]);
});

rmSync(work, { recursive: true, force: true });
if (problems > 0) {
  process.exit(1);
}
console.log(`check-action-report: OK (${cases.length + 4} cases)`);
