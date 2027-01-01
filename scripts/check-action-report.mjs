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
const finding = { rule: "DS101", message: "drops a column" };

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
    lint: { findings: [finding, finding] },
    codes: { LINT: "1" },
    verdict: { conclusion: "failure", title: "Ptah migration safety: safe" },
    status: 1,
    text: ["Lint command: exit 1.", "Lint JSON (2 finding(s))", "drops a column"],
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
    return { data: {} };
  };
  return {
    calls,
    github: {
      paginate: async () => comments,
      rest: {
        checks: { create: record("check") },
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

rmSync(work, { recursive: true, force: true });
if (problems > 0) {
  process.exit(1);
}
console.log(`check-action-report: OK (${cases.length + 1} cases)`);
