// Turns the JSON report of ptah migrations lint into what a reviewer reads: a
// list in the comment and the job summary, and annotations on the migration
// files. Run as a program, it prints the list.
const fs = require("fs");
const path = require("path");

const maxListed = 50;
const maxListBytes = 16000;
const maxAnnotations = 200;
const maxMessage = 600;
// GitHub refuses the whole check run over a message of more than 64 KB.
const maxAnnotationBytes = 60000;
const order = { error: 0, warning: 1, info: 2 };
const levels = { error: "failure", warning: "warning", info: "notice" };

function readReport(reportPath) {
  try {
    return JSON.parse(fs.readFileSync(reportPath, "utf8")) || {};
  } catch {
    return {};
  }
}

// read returns the findings of a report file, the worst first. A report that
// is missing or is not JSON has none: the comment shows its text in a block.
function read(reportPath) {
  const report = readReport(reportPath);
  if (!Array.isArray(report.findings)) {
    return [];
  }
  const rank = (finding) => order[finding.severity] ?? 3;
  return report.findings
    .map((finding) => ({ ...finding, path: repositoryPath(finding.file) }))
    .sort((a, b) => rank(a) - rank(b));
}

// repositoryPath returns the path of a linted file from the root of the
// checkout, which is what GitHub resolves an annotation against. A file outside
// the checkout, or one read from a registry, has none.
function repositoryPath(file) {
  if (!file || /^[a-z0-9]+:\/\//i.test(file)) {
    return "";
  }
  const root = process.cwd();
  const workspace = process.env.GITHUB_WORKSPACE || root;
  const full = path.resolve(workspace, process.env.PTAH_WORKING_DIRECTORY || "", file);
  const relative = path.relative(workspace, full);
  if (!relative || relative.startsWith("..") || path.isAbsolute(relative)) {
    return "";
  }
  return relative.split(path.sep).join("/");
}

// list renders a report file as Markdown, without a block to open: the reason
// lint stopped for, if it did, and its findings.
function list(reportPath) {
  const { error } = readReport(reportPath);
  const stopped = typeof error === "string" ? error : error && error.message;
  const sections = [table(read(reportPath))];
  if (stopped) {
    sections.unshift(`Lint stopped: ${text(stopped)}`);
  }
  return sections.filter(Boolean).join("\n\n");
}

function table(findings) {
  if (!findings.length) {
    return "";
  }
  const lines = ["### Lint findings", "", "| Severity | Rule | Location | Message |", "| --- | --- | --- | --- |"];
  let listed = 0;
  let bytes = 0;
  for (const finding of findings.slice(0, maxListed)) {
    const file = finding.path || finding.file || "";
    const location = finding.line ? `${file}:${finding.line}` : file;
    const row = `| ${text(finding.severity)} | ${code(finding.rule)} | ${code(location)} | ${text(finding.message)} |`;
    bytes += Buffer.byteLength(row);
    if (bytes > maxListBytes) {
      break;
    }
    lines.push(row);
    listed++;
  }
  if (findings.length > listed) {
    lines.push("", `${findings.length - listed} more finding(s) are in the lint report.`);
  }
  return lines.join("\n");
}

// annotations returns one check run annotation for each finding with a line.
function annotations(findings) {
  return findings
    .filter((finding) => finding.path && Number.isInteger(finding.line) && finding.line > 0)
    .slice(0, maxAnnotations)
    .map((finding) => ({
      path: finding.path,
      start_line: finding.line,
      end_line: finding.line,
      annotation_level: levels[finding.severity] || "notice",
      title: String(finding.rule || "ptah migrations lint").slice(0, 255),
      message: cutBytes(String(finding.message || finding.title || finding.rule || ""), maxAnnotationBytes),
    }));
}

// cutBytes returns the start of value that fits into bytes as UTF-8, without a
// part of a character at its end.
function cutBytes(value, bytes) {
  const encoded = Buffer.from(value, "utf8");
  if (encoded.length <= bytes) {
    return value;
  }
  return encoded.subarray(0, bytes).toString("utf8").replace(/\uFFFD$/, "");
}

// A message can quote a name from the migration, so nothing in it may end the
// table cell, start HTML or mathematics, mention a person or link an issue or a
// site. GitHub reads #12, GH-12 and www. behind a backslash too, so a character
// of no width stands in them.
function text(value) {
  let shown = String(value ?? "").replace(/\s+/g, " ").trim();
  if (shown.length > maxMessage) {
    shown = `${shown.slice(0, maxMessage)}...`;
  }
  return shown
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/[\\`*_{}[\]()#+!|~]/g, "\\$&")
    .replace(/\\#/g, "#\u200b")
    .replace(/@/g, "@\u200b")
    .replace(/\b(gh)-(?=\d)/gi, "$1-\u200b")
    .replace(/\bwww\./gi, (found) => `${found.slice(0, -1)}\u200b.`)
    .replace(/\$/g, "<span>$$</span>")
    .replace(/:\/\//g, ":\u200b//");
}

function code(value) {
  const shown = String(value ?? "").replace(/\s+/g, " ").trim();
  return shown ? `<code>${shown.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/\|/g, "&#124;").replace(/@/g, "&#64;").replace(/[\\`*_[\]]/g, (c) => `&#${c.charCodeAt(0)};`)}</code>` : "";
}

module.exports = { read, list, annotations };

if (require.main === module) {
  const shown = list(process.env.PTAH_LINT_PATH);
  if (shown) {
    console.log(`\n${shown}`);
  }
}
