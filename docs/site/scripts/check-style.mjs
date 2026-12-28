#!/usr/bin/env node
// Enforces the mechanically checkable rules of docs/STYLE_GUIDE.md.
//
// The style guide is authoritative for every documentation layer, but until now
// it was enforced only by review, so a rule could be broken silently and stay
// broken. This check covers the rules that are objective enough to automate:
// American English, code-fence labels, banned filler, the admonition set, and
// testify in samples. Rules that need editorial judgment (page taxonomy,
// section templates, table design) remain a review responsibility.
//
// Usage:
//   node scripts/check-style.mjs [--selftest]
//
// The check has no npm dependencies on purpose: CI runs it from a bare checkout
// for changes that touch no site page at all.
import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, dirname, extname, join, relative, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

import { importedProviders } from '../src/lib/provider-docs.mjs';

const scriptDir = dirname(fileURLToPath(import.meta.url));
const siteRoot = join(scriptDir, '..');
const repoRoot = join(siteRoot, '..', '..');

// docs/STYLE_GUIDE.md defines the banned words, so it necessarily contains
// them. It is the rule source, not prose that has to obey the rule.
const exemptFiles = new Set(['docs/STYLE_GUIDE.md']);

// Directories that never hold governed documentation. Test fixtures are
// excluded because their contents are inputs to a test, not prose a reader
// meets; build output and dependencies are excluded because they are generated.
const skipDirectories = new Set([
  'node_modules',
  'dist',
  'bin',
  'testdata',
  'test-reports',
  'coverage',
  'tmp',
]);

// British spellings that docs/STYLE_GUIDE.md section 4 rules out. Each entry is
// matched as a whole word, case-insensitively, with an optional suffix so that
// "behaviours" and "organised" are caught alongside the stem.
//
// Every stem here must be one that no American word begins with, because the
// suffix is open-ended. That rules out otherwise-tempting entries: "optimis"
// would flag "optimistic", "specialis" would flag "specialist", and "finalis"
// would flag "finalist".
const britishSpellings = [
  ['behaviour', 'behavior'],
  ['colour', 'color'],
  ['cancelled', 'canceled'],
  ['cancelling', 'canceling'],
  ['organis', 'organiz'],
  ['recognis', 'recogniz'],
  ['initialis', 'initializ'],
  ['normalis', 'normaliz'],
  ['serialis', 'serializ'],
  ['synchronis', 'synchroniz'],
  ['authoris', 'authoriz'],
  ['analyse', 'analyze'],
  ['licence', 'license'],
  ['defence', 'defense'],
  ['centre', 'center'],
  ['catalogue', 'catalog'],
  ['dialogue box', 'dialog box'],
  ['favour', 'favor'],
  ['honour', 'honor'],
  ['labelled', 'labeled'],
  ['labelling', 'labeling'],
  ['modelling', 'modeling'],
  ['travelled', 'traveled'],
  ['fulfil ', 'fulfill '],
  ['whilst', 'while'],
  ['amongst', 'among'],
  ['judgement', 'judgment'],
  ['acknowledgement', 'acknowledgment'],
  // Ptah publishes OCI artifacts, so this one is a live risk, not a curiosity.
  ['artefact', 'artifact'],
  ['programme', 'program'],
  ['practise', 'practice'],
  ['dependant', 'dependent'],
  ['enquire', 'inquire'],
  ['analogue', 'analog'],
  ['sceptic', 'skeptic'],
  ['offence', 'offense'],
  ['pretence', 'pretense'],
  ['learnt', 'learned'],
  ['metre', 'meter'],
  ['grey', 'gray'],
  ['flavour', 'flavor'],
  ['neighbour', 'neighbor'],
  ['endeavour', 'endeavor'],
  ['rigour', 'rigor'],
  ['utilis', 'utiliz'],
  ['customis', 'customiz'],
  ['summaris', 'summariz'],
  ['categoris', 'categoriz'],
  ['standardis', 'standardiz'],
  ['prioritis', 'prioritiz'],
  ['visualis', 'visualiz'],
  ['minimis', 'minimiz'],
  ['maximis', 'maximiz'],
];

// docs/STYLE_GUIDE.md section 4: no marketing adjectives.
const bannedFiller = ['simply', 'easily', 'just'];

// docs/STYLE_GUIDE.md section 5: no filler adjectives. Each of these praises a
// capability without naming one, so the sentence carrying it tells the reader
// nothing they can check and nothing they can act on. The remedy is always the
// same shape: replace the adjective with the behavior it was standing in for.
// "Discovery is robust whatever the registry does" became "discovery works
// whether or not the registry answers the referrers API", which is shorter and
// says what happens.
//
// Adverb forms are listed one by one rather than reached with an open-ended
// suffix. The suffix belongs to britishSpellings, where every stem is one no
// American word begins with; here it would take "flexib" and reach "flexibly"
// at the cost of any future word that starts the same way, for no gain over
// naming the two forms.
//
// A code span is the escape hatch, as it is for every prose rule: an external
// identifier that happens to be one of these words is code, and prose rules
// never read code.
const fillerAdjectives = [
  'powerful',
  'seamless',
  'seamlessly',
  'robust',
  'robustly',
  'flexible',
  'flexibly',
  'comprehensive',
  'comprehensively',
  'enterprise-grade',
  'production-ready',
];

// docs/STYLE_GUIDE.md section 9 fixes the admonition set.
const allowedAdmonitions = new Set(['note', 'tip', 'caution', 'danger']);

// An image whose alt text is empty, in both Markdown spellings: inline
// `![](path)` and reference-style `![][label]`.
const emptyMarkdownAlt = /!\[\s*\]\s*[([]/g;

// A single-line <img> tag, which an .mdx page may carry. A tag spread over
// several lines is deliberately not read: `alt` would sit on a line of its own
// and a per-line rule would report a tag that has alt text. That gap is stated
// in docs/STYLE_GUIDE.md section 16 rather than left for a reader to discover.
const htmlImageTag = /<img\b[^>]*>/gi;
const htmlAltAttribute = /\balt\s*=/i;
const htmlEmptyAlt = /\balt\s*=\s*(?:""|''|\{\s*(?:""|'')\s*\})/i;

// docs/STYLE_GUIDE.md section 10: "a cell longer than about two rendered lines
// means the row needs a section with a heading instead."
//
// This ceiling is deliberately well above two lines. It is not the style rule;
// it is the point past which a cell has stopped being a cell. Documentation
// once carried comparison cells of 500 to 3,000 characters, which rendered as
// table rows over a hundred lines tall with a two-word neighbor cell floating
// in the whitespace. Judging "dense but fine" against "should have been a
// section" needs a reader; catching an essay in a grid does not.
//
// check-responsive.mjs enforces the sharper limit on rendered height, which is
// what a narrow column actually does to a long cell.
const maxTableCellColumns = 350;

// docs/STYLE_GUIDE.md section 4 asks for paragraphs at or under four
// sentences. This ceiling is the point past which a paragraph has stopped
// being a paragraph and become a wall.
//
// Reference pages grew single paragraphs of 1,700 to 3,300 characters that
// enumerated a dozen flags inline, each wrapped in backticks. A reader cannot
// find one flag in that, and cannot tell where its description ends. The
// remedy is a table or a list, and the guide says so; nothing checked it.
//
// Counted on the rendered text, so a paragraph that is mostly `code spans` is
// measured at what a reader has to wade through, not at its markdown length.
const maxParagraphColumns = 900;

// Both ceilings are display columns rather than code points. A full-width
// character takes two columns in every renderer a reader meets, and it carries
// more of a sentence than a Latin letter does: counted as one each, a Japanese
// paragraph would be allowed roughly twice the wall an English one is refused
// at, and the rule would be loosest exactly where a reader can least skim. Over
// text with no full-width character the two measures return the same number, so
// nothing that passed before is measured differently now.
//
// The ranges are the East Asian Wide and Fullwidth blocks: Hangul jamo, the CJK
// radicals and punctuation, kana, the CJK ideographs and their extensions,
// Hangul syllables, the compatibility ideographs, and the fullwidth forms.
const fullWidth =
  /[ᄀ-ᅟ⺀-〾ぁ-㏿㐀-䶿一-鿿ꀀ-꓏가-힣豈-﫿︐-︙︰-﹯＀-｠￠-￦]|[\u{20000}-\u{3FFFD}]/u;

function displayColumns(text) {
  let columns = 0;
  // Iterating the string yields code points, so a character outside the basic
  // plane is measured once rather than as its two surrogates.
  for (const character of text) columns += fullWidth.test(character) ? 2 : 1;
  return columns;
}

function toPosix(value) {
  return value.split(sep).join('/');
}

function walk(dir, matches) {
  const files = [];
  if (!existsSync(dir)) return files;
  for (const entry of readdirSync(dir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
    const fullPath = join(dir, entry.name);
    if (entry.isDirectory()) {
      // Discover agent guidance separately through Git; a walk into tooling
      // directories would also read parked worktrees and dependencies.
      if (entry.name.startsWith('.') || skipDirectories.has(entry.name)) continue;
      files.push(...walk(fullPath, matches));
      continue;
    }
    if (entry.isFile() && matches(entry.name)) files.push(fullPath);
  }
  return files;
}

const markdown = (name) => extname(name) === '.md' || extname(name) === '.mdx';

// A README and its translations: README.md, README.ja.md, README.pt-BR.md. The
// tag is matched rather than listed for the reason the walk exists at all -- a
// file must not be able to opt out of the rules by existing. Matched on the
// name alone, `README.old.md` is not a translation and is not governed here.
//
// A translated page meets the structural rules the same way its source does:
// fences carry a language, a table's rows match its header, an image has alt
// text, a flag is code. The prose rules are English deny-lists, so over
// Japanese they report the English that is left in the file -- a heading nobody
// translated, a filler adjective in a sentence half-rewritten -- and nothing
// else. That is the right reach for them; they are spelling rules, not a
// judgment about the language a page is written in.
const readmeName = /^README(?:\.[a-z]{2}(?:-[A-Za-z]{2,4})?)?\.md$/;
const readme = (name) => readmeName.test(name);

// documentationFiles returns every file the style guide governs: the site, the
// repository docs, the example and integration docs, every package README, and
// the contributor instructions that mandate the guide. Only tracked guidance
// enters the corpus, matching check-agent-guidance.mjs.
function documentationFiles(root = repoRoot) {
  const guidance = execFileSync('git', ['ls-files', '-z'], { cwd: root, encoding: 'utf8' })
    .split('\0')
    .filter((path) => /^(?:\.agents\/.*\.mdx?|\.claude\/skills\/.*\.mdx?|CLAUDE\.md)$/.test(path))
    .map((path) => join(root, path));
  const files = [
    ...walk(join(root, 'docs/site/src/content/docs'), markdown),
    ...walk(join(root, 'docs'), markdown).filter((file) => !toPosix(file).includes('/docs/site/')),
    ...walk(join(root, 'examples'), markdown),
    ...walk(join(root, 'integration'), markdown),
    // Package READMEs are in scope but scattered, so they are discovered rather
    // than listed: a new package must not be able to opt out by existing.
    ...walk(root, readme),
    ...guidance,
  ];
  for (const name of ['README.md', 'AGENTS.md']) {
    const path = join(root, name);
    if (existsSync(path) && statSync(path).isFile()) files.push(path);
  }

  const seen = new Set();
  return files.filter((file) => {
    const key = toPosix(relative(root, file));
    if (seen.has(key) || exemptFiles.has(key)) return false;
    seen.add(key);
    return true;
  });
}

// splitSource separates prose from fenced code, keeping both arrays aligned to
// the original line numbers so a finding can name the line a reader would edit.
//
// Prose rules must never fire inside code: a column really can be named
// "cancelled". Code rules must never fire outside it: docs/STYLE_GUIDE.md and
// AGENTS.md both name `testify` in prose in order to ban it.
function splitSource(source) {
  const lines = source.split('\n');
  const prose = [];
  const code = [];
  // Tables are measured on the raw line: stripping inline code would hide the
  // literal pipe that silently eats a column, and would undercount a cell whose
  // content is mostly code tokens.
  const text = [];
  const fenceErrors = [];
  let fence = null;

  for (const [index, line] of lines.entries()) {
    const trimmed = line.trimStart();
    const marker = trimmed.match(/^(`{3,}|~{3,})(.*)$/);

    if (fence) {
      const closes =
        marker && marker[1][0] === fence.char && marker[1].length >= fence.length && marker[2].trim() === '';
      if (closes) {
        fence = null;
        prose.push('');
        code.push('');
        text.push('');
        continue;
      }
      // A fence of the other character, or a longer run, is content here.
      prose.push('');
      code.push(line);
      text.push('');
      continue;
    }

    if (marker) {
      fence = { char: marker[1][0], length: marker[1].length };
      if (marker[2].trim() === '') {
        fenceErrors.push({ line: index + 1, message: 'fenced code block has no language label' });
      }
      prose.push('');
      code.push('');
      text.push('');
      continue;
    }

    // Inline spans are code too, and for the same reason.
    prose.push(line.replace(/`[^`]*`/g, ''));
    code.push('');
    text.push(line);
  }

  if (fence) {
    fenceErrors.push({ line: lines.length, message: 'fenced code block is never closed' });
  }
  return { prose, code, text, fenceErrors };
}

// splitCells splits a markdown table row on unescaped pipes. A cell may legally
// contain `\|`, which is one character of content, not a column boundary.
function splitCells(row) {
  const cells = row.trim().split(/(?<!\\)\|/);
  if (cells[0].trim() === '') cells.shift();
  if (cells.length && cells[cells.length - 1].trim() === '') cells.pop();
  return cells.map((cell) => cell.trim().replace(/\\\|/g, '|'));
}

const isDelimiterRow = (cells) => cells.every((cell) => cell === '' || /^[-: ]+$/.test(cell));

// tableViolations reports cells that have outgrown the table they sit in, and
// rows whose column count does not match the header.
//
// The column-count rule exists because the failure is invisible: GFM inserts
// empty cells for a short row and *silently discards* the excess from a long
// one. One unescaped `|` inside a code span - `split | write` - split a cell in
// two and threw the row's tracking links away, on a published page, with a
// green build. Escape it as `\|`.
//
// Link URLs are excluded from the length measurement: an evidence link is one
// glance for a reader however long its href is.
function tableViolations(lines) {
  const findings = [];
  let columns = null;
  let inTable = false;
  for (const [index, line] of lines.entries()) {
    if (!line.trimStart().startsWith('|')) {
      if (line.trim() === '') {
        inTable = false;
        columns = null;
      }
      continue;
    }
    const cells = splitCells(line);
    if (isDelimiterRow(cells)) {
      inTable = true;
      continue;
    }
    if (!inTable) {
      // The header row, which defines the column count for the rows below it.
      columns = cells.length;
      continue;
    }
    if (columns !== null && cells.length !== columns) {
      findings.push({
        line: index + 1,
        message:
          `table row has ${cells.length} cells but the header has ${columns}; ` +
          (cells.length > columns
            ? 'the extra cells are silently discarded when rendered — escape any literal pipe as \\|'
            : 'the missing cells render empty'),
      });
    }
    for (const cell of cells) {
      const text = cell.replace(/\[([^\]]*)\]\([^)]*\)/g, '$1');
      const columns = displayColumns(text);
      if (columns > maxTableCellColumns) {
        findings.push({
          line: index + 1,
          message:
            `table cell is ${columns} columns, over the ${maxTableCellColumns} limit; ` +
            'give the row its own section with a heading (docs/STYLE_GUIDE.md section 10)',
        });
      }
    }
  }
  return findings;
}

// A line that starts a block which is not flowing prose. List items and their
// indented continuations matter most: a numbered list reads as a list, and
// joining its items would invent a paragraph nobody wrote.
const blockStart =
  /^\s*(?:[-*+]\s|\d+[.)]\s|>|\||#{1,6}\s|:::|<|\[\^[^\]]+\]:|\[[^\]]+\]:\s|\!\[|\s{2,}\S)/;

// paragraphViolations reports prose blocks that have grown into walls. Blank
// lines, headings, tables, lists, list continuations, admonition markers, HTML,
// and footnote definitions all end a paragraph.
function paragraphViolations(lines) {
  const findings = [];
  let buffer = [];
  let start = 0;

  const flush = () => {
    if (buffer.length === 0) return;
    // Measure what a reader sees: code spans keep their text, not their ticks,
    // and a link is its label rather than its href.
    const rendered = buffer
      .join(' ')
      .replace(/`([^`]*)`/g, '$1')
      .replace(/\[([^\]]*)\]\([^)]*\)/g, '$1');
    const columns = displayColumns(rendered);
    if (columns > maxParagraphColumns) {
      findings.push({
        line: start,
        message:
          `paragraph is ${columns} rendered columns, over the ${maxParagraphColumns} limit; ` +
          'a list or a table reads better than a wall (docs/STYLE_GUIDE.md section 4)',
      });
    }
    buffer = [];
  };

  for (const [index, line] of lines.entries()) {
    if (line.trim() === '' || blockStart.test(line)) {
      flush();
      continue;
    }
    if (buffer.length === 0) start = index + 1;
    buffer.push(line.trim());
  }
  flush();
  return findings;
}

// The symbols a status matrix uses. A contradiction is only meaningful between
// cells drawn from a fixed vocabulary; prose cells legitimately differ.
const STATUS_SYMBOLS = new Set(['✅', '🟡', '❌', '🔷', '➖', '❔']);

const NAME_STOPWORDS = new Set(
  'a an the and or of to in on for with is are it its as by from not no only that this all each per via'.split(' '),
);

function nameTokens(cell) {
  const text = cell.replace(/`([^`]*)`/g, '$1').toLowerCase();
  return new Set(
    (text.match(/[a-z0-9][a-z0-9_.-]*/g) ?? []).filter((w) => w.length > 2 && !NAME_STOPWORDS.has(w)),
  );
}

// The code spans in a capability name are its identity: rows named
// "Verb \`migrate ls\`" and "Verb \`migrate show\`" share
// every prose word and are different capabilities. When both names carry code
// and the code differs, the rows are not comparable.
function codeIdentity(cell) {
  return (cell.match(/`[^`]+`/g) ?? []).sort().join('|');
}

function overlap(a, b) {
  if (a.size === 0 || b.size === 0) return 0;
  let shared = 0;
  for (const token of a) if (b.has(token)) shared += 1;
  return shared / (a.size + b.size - shared);
}

// contradictionViolations reports two rows that name the same capability and
// then disagree about it.
//
// A comparison page is assembled from many rows, and a merge can leave the row
// it was meant to supersede in place. When that happens the page states two
// different verdicts for one capability, which is worse than redundancy: a
// reader cannot tell which is current. Requiring BOTH a high name overlap and a
// differing status keeps this off legitimately-similar rows - `migrations test`
// and `schema test` are different commands that share most of their words.
function contradictionViolations(lines) {
  const rows = [];
  for (const [index, line] of lines.entries()) {
    if (!line.trimStart().startsWith('|')) continue;
    const cells = splitCells(line);
    if (isDelimiterRow(cells) || cells.length < 3) continue;
    const statuses = cells.slice(1).filter((cell) => STATUS_SYMBOLS.has(cell));
    if (statuses.length < 2) continue;
    rows.push({ line: index + 1, name: cells[0], tokens: nameTokens(cells[0]), statuses });
  }

  const findings = [];
  for (let i = 0; i < rows.length; i += 1) {
    for (let j = i + 1; j < rows.length; j += 1) {
      // Short names carry too little signal for overlap to mean identity:
      // "Dry run" under two different command sections is two capabilities.
      if (rows[i].tokens.size < 3 || rows[j].tokens.size < 3) continue;
      const idA = codeIdentity(rows[i].name);
      const idB = codeIdentity(rows[j].name);
      if (idA && idB && idA !== idB) continue;
      if (overlap(rows[i].tokens, rows[j].tokens) < 0.6) continue;
      if (rows[i].statuses.join('') === rows[j].statuses.join('')) continue;
      findings.push({
        line: rows[j].line,
        message:
          `row "${rows[j].name}" states ${rows[j].statuses.join('')} while ` +
          `"${rows[i].name}" on line ${rows[i].line} states ${rows[i].statuses.join('')}; ` +
          'the two name the same capability and disagree — supersede one of them',
      });
    }
  }
  return findings;
}

// A claim that a gap is tracked somewhere else. "Tracked" is a promise that an
// owner exists; these are the spellings that make it without naming one.
const trackingClaim = /\btracked\s+(?:separately|elsewhere|in\s+a\s+separate\b)/i;

// An issue reference, in either spelling the documentation uses: a bare #1234
// or a link to the issues tracker.
const issueReference = /#\d+|\/issues\/\d+/;

// trackingClaimViolations reports prose that says a gap is tracked separately
// without naming the tracker.
//
// A reader who meets "that is tracked separately" concludes the gap has an
// owner and stops worrying about it. When no issue exists, the sentence has
// upgraded an open hole into apparent process, and nothing in the repository
// disagrees with it — which is exactly how one shipped on the atlas.sum
// enumeration in this page. Naming the issue keeps the claim checkable; saying
// plainly that nothing tracks it yet is the honest alternative and passes here
// too, because it makes no tracking claim at all.
//
// Scoped to the paragraph so a table cell or a sentence can carry its own
// reference rather than relying on one elsewhere on the page.
function trackingClaimViolations(lines) {
  const findings = [];
  let buffer = [];
  let start = 0;

  const flush = () => {
    if (buffer.length === 0) return;
    const paragraph = buffer.join(' ');
    if (trackingClaim.test(paragraph) && !issueReference.test(paragraph)) {
      findings.push({
        line: start,
        message:
          'claims a gap is "tracked separately" without naming an issue; ' +
          'cite the issue or say plainly that nothing tracks it yet',
      });
    }
    buffer = [];
  };

  for (const [index, line] of lines.entries()) {
    if (line.trim() === '') {
      flush();
      continue;
    }
    if (buffer.length === 0) start = index + 1;
    buffer.push(line.trim());
  }
  flush();
  return findings;
}

// isAttributeName answers whether a matched word is the name half of an HTML,
// SVG, or JSX attribute rather than a word in a sentence.
//
// The one case that matters is real: an inline SVG diagram whose accessible
// name comes from its own <title> element has to write `aria-labelledby`, which
// is the ARIA spelling and has no American variant. Measured before this
// exclusion existed, a page carrying that attribute failed with
// `British spelling "labelledby"`, so the check rejected the shape
// docs/STYLE_GUIDE.md section 11 asks a diagram to have.
//
// The test is the `=` that follows the word. No English sentence puts one
// there, so the exclusion cannot reach prose. It is deliberately narrower than
// "ignore markup": a British spelling inside an attribute *value*, such as an
// alt text reading "the colour of the box", is prose a reader sees and stays
// reported.
function isAttributeName(line, match) {
  return /^\s*=/.test(line.slice(match.index + match[0].length));
}

// imageAltViolations reports an image that carries no description.
//
// Alt text is the entire content of a diagram for a reader using a screen
// reader, a reader on a link too slow to load it, and a reader looking at the
// Markdown on GitHub. An image without it is a hole in the page for all three.
//
// The rule reads the prose side, so a page may show `![](path)` inside a code
// sample to teach the syntax without failing its own example.
//
// It lands on a tree carrying one Markdown image across the whole governed
// corpus, which is the reason to add it now: a rule that arrives before the
// assets is green on arrival, and one that arrives after them is a backlog
// nobody schedules.
function imageAltViolations(lines) {
  const findings = [];
  for (const [index, line] of lines.entries()) {
    const emptyAlts = (line.match(emptyMarkdownAlt) ?? []).length;
    for (let seen = 0; seen < emptyAlts; seen += 1) {
      findings.push({
        line: index + 1,
        message: 'image has empty alt text; say what the image shows',
      });
    }
    for (const match of line.matchAll(htmlImageTag)) {
      if (htmlEmptyAlt.test(match[0])) {
        findings.push({
          line: index + 1,
          message: '<img> has empty alt text; say what the image shows',
        });
        continue;
      }
      if (!htmlAltAttribute.test(match[0])) {
        findings.push({
          line: index + 1,
          message: '<img> has no alt attribute; say what the image shows',
        });
      }
    }
  }
  return findings;
}

// outsideCodeSpans blanks the code spans in one line, keeping its length so a
// match still reports the column a reader would count to, and returns the
// backtick parity the next line starts from. An inline span may wrap inside one
// paragraph, so the parity has to carry; a per-line strip mispairs the ticks on
// such a line and reads a span's contents as prose.
//
// Both prose rules that must not read code call this rather than repeating the
// arithmetic. Two copies agree when the second is written and stop agreeing
// when the first is corrected, and neither rule's own test can see that.
function outsideCodeSpans(line, inSpan) {
  const segments = line.split('`');
  let outside = '';
  for (const [index, segment] of segments.entries()) {
    const open = inSpan ? index % 2 === 1 : index % 2 === 0;
    outside += open ? segment : ' '.repeat(segment.length);
    outside += index < segments.length - 1 ? ' ' : '';
  }
  return { outside, inSpan: segments.length % 2 === 0 ? !inSpan : inSpan };
}

// blankLinkDestinations blanks the URL inside a Markdown link, keeping its
// length so a finding still points at the column the author wrote at.
//
// A destination is not prose. Smartypants transforms text, and a double hyphen
// in an href survives verbatim -- measured through the site's own processor --
// so a rule about what the reader sees must not read one. Without this,
// linking to a heading named for a flag reports the anchor as an unbackticked
// flag, and the remedy the message names cannot be applied: backticks inside a
// destination make it a different URL (stokaro/ptah#3221).
function blankLinkDestinations(text) {
  return text.replace(
    /\]\(([^)]*)\)/g,
    (_, destination) => `](${' '.repeat(destination.length)})`,
  );
}

// countAsSubject matches a cardinal of two or more standing immediately in
// front of `things`. See countAsSubjectViolations for what the rule is and
// which neighbouring constructions it must leave alone.
const countAsSubject =
  /\b(?:two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|[2-9]|[1-9][0-9]+)\s+things\b/gi;

// countAsSubjectViolations reports "<number> things", where the count states
// what the reader can already see and `things` stands where the real noun
// belongs (stokaro/ptah#2987).
//
// In front of a list the lead-in has to carry something the list does not --
// what the items have in common, or why they are together -- or it goes and the
// list speaks for itself. Swapping in a better noun is not the repair on its
// own: "Two rules the parser will not state:" is the same sentence with a
// nicer word in it. In running prose, where there is no list to count, naming
// the noun is the whole repair.
//
// Two neighbouring constructions are correct English and must not fire, or the
// rule gets worked around rather than obeyed. `one thing` is emphatic or
// contrastive rather than a list, and does not match because one is not a
// cardinal of two or more. `<number> different things` and `<number> other
// things` say that a term denotes distinct referents, which is the subject
// itself; neither matches, because the rule requires `things` immediately after
// the count.
//
// Code spans are skipped, which is what lets AGENTS.md and docs/STYLE_GUIDE.md
// name the phrase in order to ban it. AGENTS.md wraps one such span across a
// line break, so nothing short of carrying the parity between lines covers it,
// and an exemption list would have been the alternative.
//
// The match runs over a paragraph rather than a line, because prose wraps and a
// wrapped count puts a line break between the number and its noun. It stops at
// the paragraph, though: a count that ends one paragraph is not the subject of
// the next one's first noun. internal/countsubjectguard reads Go comments the
// same way, and for the same reason.
function countAsSubjectViolations(lines) {
  const findings = [];
  let inSpan = false;
  let paragraph = [];
  let first = 0;
  const flush = () => {
    if (paragraph.length === 0) return;
    const text = paragraph.join('\n');
    for (const match of text.matchAll(countAsSubject)) {
      findings.push({
        line: first + text.slice(0, match.index).split('\n').length - 1,
        message:
          `"${match[0].replace(/\s+/g, ' ')}": the count is not the subject;` +
          ' name the noun, or drop the lead-in',
      });
    }
    paragraph = [];
  };
  for (const [index, line] of lines.entries()) {
    if (line.trim() === '') {
      inSpan = false;
      flush();
      continue;
    }
    const span = outsideCodeSpans(line, inSpan);
    inSpan = span.inSpan;
    if (paragraph.length === 0) first = index + 1;
    paragraph.push(span.outside);
  }
  flush();
  return findings;
}

// bareFlagViolations reports a --flag written outside a code span. Astro's
// smartypants pass renders a bare double hyphen as an en dash, so the reader
// sees a typographic dash where a flag was meant and copies a broken token.
// Inside backticks nothing is transformed. Applies to site content only:
// root docs render on GitHub, which leaves hyphens alone.
function bareFlagViolations(lines) {
  const findings = [];
  // Inline code spans may wrap across lines inside one paragraph, so backtick
  // parity carries from line to line and resets on a blank line. A per-line
  // strip mispairs the ticks on such lines and reports flags that are inside
  // a span.
  let inSpan = false;
  let inReproduceTemplate = false;
  for (const [index, line] of lines.entries()) {
    // ProductPreview renders `reproduce` inside <pre><code>. Its attribute is
    // source code even though it sits outside a Markdown fence, so smartypants
    // never touches the flags. Keep the prose rule out of both one-line string
    // props and multiline template literals.
    if (inReproduceTemplate) {
      if (line.includes('`}')) inReproduceTemplate = false;
      continue;
    }
    if (/\breproduce\s*=/.test(line)) {
      if (line.includes('{`') && !line.includes('`}')) inReproduceTemplate = true;
      continue;
    }
    if (line.trim() === '') {
      inSpan = false;
      continue;
    }
    const span = outsideCodeSpans(line, inSpan);
    const outside = blankLinkDestinations(span.outside);
    inSpan = span.inSpan;
    for (const match of outside.matchAll(/(?<![`\w-])--[a-z][a-z0-9-]*/g)) {
      findings.push({
        line: index + 1,
        message:
          `bare flag "${match[0]}" outside a code span renders with an en dash; wrap it in backticks`,
      });
    }
  }
  return findings;
}

// analyze is the single implementation of every rule. checkFile and the
// self-test both call it, so a rule that stops firing here fails the self-test
// instead of quietly passing every file forever.
export function analyze(source, options = {}) {
  const { siteContent = true, language = "en" } = options;
  const findings = [];
  const { prose, code, text, fenceErrors } = splitSource(source);

  for (const [index, line] of prose.entries()) {
    const lineNumber = index + 1;

    for (const [british, american] of language === "en" ? britishSpellings : []) {
      const pattern = new RegExp(`\\b${british.replace(/ /g, '\\s')}[a-z]*`, 'gi');
      for (const match of line.matchAll(pattern)) {
        if (isAttributeName(line, match)) continue;
        findings.push({
          line: lineNumber,
          message: `British spelling "${match[0]}"; use American English ("${american.trim()}")`,
        });
      }
    }

    for (const word of language === "en" ? bannedFiller : []) {
      for (const match of line.matchAll(new RegExp(`\\b${word}\\b`, 'gi'))) {
        findings.push({
          line: lineNumber,
          message: `banned filler "${match[0]}"; state the action instead`,
        });
      }
    }

    for (const word of language === "en" ? fillerAdjectives : []) {
      for (const match of line.matchAll(new RegExp(`\\b${word}\\b`, 'gi'))) {
        findings.push({
          line: lineNumber,
          message: `filler adjective "${match[0]}"; name the behavior instead`,
        });
      }
    }
  }

  // The guide bans testify in samples, and a sample is a code block, so this
  // rule reads the code side rather than the prose side.
  for (const [index, line] of code.entries()) {
    if (/\bstretchr\/testify\b/.test(line) || /\btestify\./.test(line)) {
      findings.push({ line: index + 1, message: 'testify appears in a code sample; use quicktest (qt)' });
    }
  }

  for (const [index, line] of prose.entries()) {
    const match = line.match(/^:::([a-zA-Z]+)/);
    if (match && !allowedAdmonitions.has(match[1].toLowerCase())) {
      findings.push({
        line: index + 1,
        message: `admonition ":::${match[1]}" is not one of note, tip, caution, danger`,
      });
    }
  }

  findings.push(...tableViolations(text));
  findings.push(...paragraphViolations(text));
  findings.push(...contradictionViolations(text));
  findings.push(...trackingClaimViolations(text));
  findings.push(...imageAltViolations(prose));
  findings.push(...countAsSubjectViolations(prose));
  if (siteContent) findings.push(...bareFlagViolations(text));
  findings.push(...fenceErrors);
  return findings.sort((a, b) => a.line - b.line);
}

function checkFile(file) {
  const displayPath = toPosix(relative(repoRoot, file));
  const siteContent = toPosix(file).includes('/docs/site/src/content/docs/');
  // A translated README declares its language in its established filename.
  const language = /(?:^|\/)README\.([a-z]{2})(?:-[A-Za-z]{2,4})?\.md$/.exec(displayPath)?.[1] ?? 'en';
  return analyze(readFileSync(file, 'utf8'), { siteContent, language }).map(
    (finding) => `${displayPath}:${finding.line}: ${finding.message}`,
  );
}

// selftest drives the production analyze() over fixtures, so it fails whenever a
// rule stops firing or starts firing on clean prose. Re-implementing the rules
// here would let a broken checker keep reporting OK.
function selftest() {
  const failures = [];
  const fixtureRoot = mkdtempSync(join(tmpdir(), 'ptah-guidance-style-'));
  try {
    const guidancePaths = [
      '.agents/skills/ptah-example/SKILL.md',
      '.agents/skills/ptah-example/references/task.md',
      '.agents/references/engine.md',
      '.claude/skills/ptah-example/SKILL.md',
      'CLAUDE.md',
    ];
    const fixturePaths = [...guidancePaths, 'AGENTS.md', 'README.md'];
    for (const path of fixturePaths) {
      mkdirSync(dirname(join(fixtureRoot, path)), { recursive: true });
      writeFileSync(join(fixtureRoot, path), '# Instructions\n\nThe behaviour is documented.\n');
    }
    execFileSync('git', ['init', '-q'], { cwd: fixtureRoot });
    execFileSync('git', ['add', '.'], { cwd: fixtureRoot });
    for (const path of ['.agents/untracked.md', '.claude/worktrees/parked/README.md']) {
      mkdirSync(dirname(join(fixtureRoot, path)), { recursive: true });
      writeFileSync(join(fixtureRoot, path), '# Unrelated instructions\n');
    }
    const files = documentationFiles(fixtureRoot);
    const actual = files.map((file) => toPosix(relative(fixtureRoot, file))).sort();
    if (JSON.stringify(actual) !== JSON.stringify([...fixturePaths].sort())) {
      failures.push(`instruction corpus differs from tracked fixture: ${JSON.stringify(actual)}`);
    }
    for (const path of guidancePaths) {
      if (!files.includes(join(fixtureRoot, path)) || !checkFile(join(fixtureRoot, path)).some((finding) => finding.includes('British spelling'))) {
        failures.push(`style violation in agent guidance was not reported: ${path}`);
      }
      writeFileSync(join(fixtureRoot, path), '# Instructions\n\nThe behavior is documented.\n');
      if (checkFile(join(fixtureRoot, path)).length !== 0) failures.push(`clean guidance was refused: ${path}`);
    }
  } finally {
    rmSync(fixtureRoot, { recursive: true, force: true });
  }
  for (const [language, text] of [['de', 'Ein Schema visualisieren.'], ['fr', 'Utiliser le programme sous licence MIT.']]) {
    if (analyze(text, { language }).length) failures.push(`${language}: valid translated prose was refused`);
    if (!analyze(text, { language: 'en' }).some((f) => f.message.includes('British spelling'))) {
      failures.push(`${language}: the English spelling rule stopped running`);
    }
    if (!analyze(`${text}\n\n![](image.svg)`, { language }).some((f) => f.message.includes('alt'))) {
      failures.push(`${language}: missing image alt text was accepted`);
    }
    if (!analyze(text + '\n\n```sh\nptah version', { language }).some((f) => f.message.includes('fence'))) {
      failures.push(`${language}: unclosed code fence was accepted`);
    }
  }

  const violating = [
    'The behaviour is documented.',
    '',
    'This simply works.',
    '',
    ':::warning',
    'text',
    ':::',
    '',
    '```go',
    'import "github.com/stretchr/testify/require"',
    '```',
    '',
    '```',
    'unlabeled',
    '```',
    '',
    '~~~',
    'tilde fence, also unlabeled',
    '~~~',
    '',
    '| Area | Detail |',
    '| --- | --- |',
    `| Essay in a grid | ${'word '.repeat(80).trim()} |`,
    '',
    // An unescaped pipe inside a code span. GFM discards the extra cell, so the
    // row loses its last column with no error anywhere.
    '| Gap | Boundary | Tracking |',
    '| --- | --- | --- |',
    '| Exports | HCL/SQL `split | write` file exports | #510 |',
    '',
    // Two rows naming one capability and disagreeing about it. A merge that
    // fails to supersede the old row leaves exactly this shape.
    '| Capability | Ptah | CE |',
    '| --- | --- | --- |',
    '| OCI desired-schema artifacts | ✅ | ❌ |',
    '| Desired-schema artifacts over OCI | ✅ | 🟡 |',
    '',
    `A wall of prose. ${'Every flag is described inline rather than in a list. '.repeat(20)}`,
    '',
    // A contradiction expressed through non-boolean symbols, and an overlap
    // just above the threshold: pins the vocabulary and the 0.6 cut from below.
    '| Capability | Ptah | CE |',
    '| --- | --- | --- |',
    '| Spanner live coverage probes | ➖ | ❔ |',
    '| Spanner nightly coverage probes | ❌ | ❔ |',
    '',
    // A row with FEWER cells than its header exercises the missing-cell branch.
    '| A | B | C |',
    '| --- | --- | --- |',
    '| only | two |',
    '',
    // An empty middle cell must not make the row a delimiter: the long third
    // cell must still be measured.
    '| H1 | H2 | H3 |',
    '| --- | --- | --- |',
    `| left |  | ${'y'.repeat(360)} |`,
    '',
    // A hard-wrapped wall: each source line is short, the joined block is not.
    ...Array.from({ length: 16 }, () => 'This wall is wrapped at ordinary width like real documentation prose.'),
    '',
    // A bare flag outside any code span.
    'Pass --dry-run to preview the plan.',
    '',
    // A gap declared tracked with no issue named anywhere in the paragraph.
    'Gating the two verbs is deferred. That is tracked separately, because it',
    'interacts with the bootstrap flow.',
    '',
    // A contradiction where one verdict is 🔷. The own-form symbol has to be in
    // the status vocabulary: a row carrying an unrecognized symbol drops below
    // the two-status floor and stops being compared with anything, so a stale
    // row beside it would never be reported.
    '| Capability | Ptah | CE |',
    '| --- | --- | --- |',
    '| Registry artifact promotion path | 🔷 | ❌ |',
    '| Artifact promotion path for a registry | ❌ | ❌ |',
    '',
    // New cases go at the END of this fixture. Inserting one anywhere else
    // renumbers every assertion below it, and a renumbered assertion that
    // still finds *a* finding on its new line reads as passing.
    //
    // Filler adjectives. Two on one line, because the rule reports each match
    // rather than the first one on the line.
    'The seamless and powerful toolchain handles it.',
    '',
    // An image with no alt text, and an <img> tag with no alt attribute.
    '![](../../assets/product-flow.svg)',
    '',
    '<img src="../../assets/product-flow.svg" width="600">',
    '',
    // A British spelling inside an attribute VALUE is prose a reader meets, so
    // the attribute-name exclusion must not reach it. Without this the
    // exclusion could be widened to "skip markup" and nothing would notice.
    '<svg role="img" aria-label="The colour of each stage box">',
    '',
    // The count standing where the noun belongs, once in front of a list and
    // once in running prose, because the repair differs between them and the
    // rule has to reach both.
    'Two things follow:',
    '',
    'Three things weigh against it.',
    '',
    // The same construction wrapped, which is how prose at 80 columns writes
    // it: the count ends one line and its noun starts the next. Read a line at
    // a time, the file is clean.
    'The refusal names two',
    'things that layout does not have.',
    '',
    // A flag in the link TEXT is prose the reader meets, so blanking the
    // destination must not reach it.
    'Read [the --force flag](../reference/command-flags/) before using it.',
  ].join('\n');

  const expected = [
    { line: 1, needle: 'British spelling' },
    { line: 3, needle: 'banned filler' },
    { line: 5, needle: 'admonition' },
    { line: 10, needle: 'testify' },
    { line: 13, needle: 'no language label' },
    { line: 17, needle: 'no language label' },
    { line: 23, needle: 'over the 350 limit' },
    { line: 27, needle: 'cells but the header has 3' },
    { line: 32, needle: 'name the same capability and disagree' },
    { line: 34, needle: 'over the 900 limit' },
    { line: 39, needle: 'name the same capability and disagree' },
    { line: 43, needle: 'missing cells render empty' },
    { line: 47, needle: 'over the 350 limit' },
    { line: 49, needle: 'over the 900 limit' },
    { line: 66, needle: 'bare flag "--dry-run"' },
    { line: 68, needle: 'without naming an issue' },
    { line: 74, needle: 'name the same capability and disagree' },
    { line: 76, needle: 'filler adjective "seamless"' },
    { line: 76, needle: 'filler adjective "powerful"' },
    { line: 78, needle: 'image has empty alt text' },
    { line: 80, needle: '<img> has no alt attribute' },
    { line: 82, needle: 'British spelling "colour"' },
    { line: 84, needle: 'the count is not the subject' },
    { line: 86, needle: 'the count is not the subject' },
    { line: 88, needle: 'the count is not the subject' },
    // A flag in link TEXT is still prose the reader meets, so blanking the
    // destination must not silence it.
    { line: 91, needle: 'bare flag "--force"' },
  ];

  const findings = analyze(violating);
  for (const { line, needle } of expected) {
    if (!findings.some((finding) => finding.line === line && finding.message.includes(needle))) {
      failures.push(`rule "${needle}" did not fire on line ${line}`);
    }
  }

  // Every rule must leave correct prose alone, and must not reach into code.
  // Both halves matter: a check that fires on valid content is as broken as one
  // that never fires, and it is the half that gets a rule deleted.
  const clean = [
    'The behavior is documented and a column may be named `cancelled`.',
    '',
    // What the count rule must not reach. `different` and `other` sit between
    // the count and the noun, and there the count really is the subject; both
    // discriminate, because a rule written as "any word before things" fires
    // on them.
    'Read-only is two different things, and the difference matters here.',
    '',
    'Only two other things are tolerated.',
    '',
    // `one thing` is emphatic English rather than a list. It is recorded
    // because the rule must never reach it, not as a control: the pattern asks
    // for a plural, so no plausible variant of it fires here.
    'One thing is deliberately absent: a window frame clause.',
    '',
    // A code span opening mid-line and closing on the next, which is how
    // AGENTS.md names the phrase in order to ban it. splitSource strips a span
    // per line and leaves this one whole, so only carrying the backtick parity
    // between lines blanks it; without that the rule fires on the file that
    // states it, measured as AGENTS.md line 451.
    'In running prose, name the noun: `Three things',
    'weigh against it` is the repair.',
    '',
    // A count that ends a paragraph, and a noun that opens the next one. The
    // paragraph rule that lets a wrapped phrase be seen would report this pair
    // as one sentence if it did not stop at the blank line.
    'The refusal names two',
    '',
    'things that layout does not have are counted elsewhere.',
    '',
    '```sql',
    'SELECT * FROM orders WHERE status = \'cancelled\';',
    '```',
    '',
    'Never use testify in Ptah tests; use `quicktest` instead.',
    '',
    ':::note',
    'Adjust the value; this sentence contains no banned word.',
    ':::',
    '',
    '```text',
    'plain output',
    '```',
    '',
    // Near-identical names carrying the SAME verdict. The rule targets
    // contradictions, so this pair must stay silent; without it, deleting the
    // same-status guard would go unnoticed.
    '| Capability | Ptah | CE |',
    '| --- | --- | --- |',
    '| OCI migration artifacts | ✅ | ❌ |',
    '| OCI migration artifacts and tags | ✅ | ❌ |',
    '',
    // A numbered list and an indented list continuation. Both were measured as
    // one giant paragraph by the first version of the length rule, which would
    // have flagged well-formed lists as walls.
    '1. Use `--include-tables` rather than exporting the entire model by default.',
    '2. Inspect every generated field, including identifiers, audit columns, and',
    '   server-managed values, because an additive database column can be an',
    '   additive but unintended API change and the generated diff is the only',
    '   place that shows it, which is why this review step exists at all.',
    '3. Define authorization, tenant isolation, validation, and assignment rules',
    '   in the implementing service rather than in the exported schema, which',
    '   cannot express them and should not appear to a consumer to express them.',
    '4. Run the target linter or compiler and the consumer compatibility tests',
    '   before publishing the artifact, so a breaking change is caught by a tool',
    '   rather than by the first consumer to upgrade past it in production.',
    '5. Review the generated diff whenever the database model changes, treating',
    '   every added, removed, or retyped field as a deliberate contract change',
    '   that a reviewer has to approve rather than as incidental churn.',
    '',
    // A code span that wraps across two lines carries a flag inside it; the
    // backtick parity must carry over so this never reports.
    'Integrity checks such as `ptah migrations',
    'validate` and `up --verify-sum` still pass on a clean directory.',
    '',
    '<ProductPreview',
    '  reproduce="ptah migrations plan --dry-run"',
    '  notice="The command is rendered as code."',
    '/>',
    '<ProductPreview',
    '  reproduce={`ptah migrations generate --report html',
    'ptah migrations validate --migrations-dir ./migrations`}',
    '/>',
    '',
    // Same prose words, different code spans: different capabilities, and the
    // differing verdicts are legitimate.
    '| Capability | Ptah | CE |',
    '| --- | --- | --- |',
    '| Verb `migrate ls` | 🟡 | ❌ |',
    '| Verb `migrate show` | ❌ | ❌ |',
    '',
    // Names too short to compare: two-token labels under different sections.
    '| Capability | Ptah | CE |',
    '| --- | --- | --- |',
    '| Dry run | ✅ | ✅ |',
    '',
    '| Capability | Ptah | CE |',
    '| --- | --- | --- |',
    '| Dry run | ✅ | ❌ |',
    '',
    // A reference-link definition block is not a paragraph wall.
    '[cli-surface]: https://github.com/stokaro/ptah-atlas-conformance/blob/main/cli-surface.md',
    '[gaps]: https://github.com/stokaro/ptah-atlas-conformance/blob/main/gaps.md',
    '[gaps-live]: https://github.com/stokaro/ptah-atlas-conformance/blob/main/gaps-live.md',
    '[gaps-diff]: https://github.com/stokaro/ptah-atlas-conformance/blob/main/gaps-diff.md',
    '[parity]: https://github.com/stokaro/ptah-atlas-conformance/blob/main/PARITY.md',
    '[features]: https://atlasgo.io/features',
    '[cli-ref]: https://atlasgo.io/cli-reference',
    '[declarative]: https://atlasgo.io/declarative/plan',
    '[versioned-apply]: https://atlasgo.io/versioned/apply',
    '[versioned-down]: https://atlasgo.io/versioned/down',
    '[versioned-import]: https://atlasgo.io/versioned/import',
    '[cloud-deploy]: https://atlasgo.io/cloud/deployment',
    '',
    // Under the limit as a reader sees it, over it as raw markdown. Only the
    // rendered measurement keeps this from being reported.
    'Reference prose is dense with flag names, so the measurement counts what a reader reads rather than the markdown around it: `--flag-00` `--flag-01` `--flag-02` `--flag-03` `--flag-04` `--flag-05` `--flag-06` `--flag-07` `--flag-08` `--flag-09` `--flag-10` `--flag-11` `--flag-12` `--flag-13` `--flag-14` `--flag-15` `--flag-16` `--flag-17` `--flag-18` `--flag-19` `--flag-20` `--flag-21` `--flag-22` `--flag-23` `--flag-24` `--flag-25` `--flag-26` `--flag-27` `--flag-28` `--flag-29` `--flag-30` `--flag-31` `--flag-32` `--flag-33` `--flag-34` `--flag-35` `--flag-36` `--flag-37` `--flag-38` `--flag-39` `--flag-40` `--flag-41` `--flag-42` `--flag-43` `--flag-44` `--flag-45` `--flag-46` `--flag-47` `--flag-48` `--flag-49` `--flag-50` `--flag-51` `--flag-52` `--flag-53` `--flag-54` `--flag-55` `--flag-56` `--flag-57` `--flag-58` `--flag-59` `--flag-60` `--flag-61` `--flag-62` `--flag-63` `--flag-64` `--flag-65` `--flag-66` `--flag-67` `--flag-68` `--flag-69`, and see [the command reference](https://example.com/a/long/documentation/url/that/inflates/raw/markdown) for the rest of them.',
    '',
    // American words that begin with a British stem in the deny-list. Each one
    // was a live false positive during review, so each stays asserted here.
    'An optimistic specialist and a finalist otherwise exercise a raise, and',
    'a concise promise likewise comprises expertise in an enterprise.',
    '',
    // A table whose cells are short, one of which contains an escaped pipe and
    // a long link. Neither may be miscounted as an oversized cell.
    '| Command | Meaning |',
    '| --- | --- |',
    '| `migrate rebase {name \\| version}` | Re-timestamp one migration. |',
    `| Evidence | See [the report](https://example.com/${'p'.repeat(400)}). |`,
    '',
    // Both honest shapes of the tracking rule: one names its issue, the other
    // says outright that nothing tracks the gap. Without this pair the rule
    // could be reduced to "never write the word tracked" and still selftest.
    'Gating the two verbs is tracked separately in',
    '[#1234](https://github.com/stokaro/ptah/issues/1234).',
    '',
    'The two verbs stay divergent. No issue tracks closing that gap yet.',
    '',
    // "first-class" describes a modeling decision and is checkable, so it is
    // deliberately not on the adjective list. Without this line the list could
    // grow an entry that reads like the others and reports six real pages.
    'A sequence is a first-class schema object here, not a rendering detail.',
    '',
    // A filler adjective inside a code span, and another inside a fenced block.
    // Both are identifiers rather than prose, and prose rules never read code.
    'The `Robust` field selects the retry policy; see the sample below.',
    '',
    '```go',
    'type Options struct { Robust bool; Comprehensive bool } // powerful',
    '```',
    '',
    // An image WITH alt text must stay silent, in Markdown and in an HTML tag.
    // The Markdown shape also pins that the rule reads the alt slot rather
    // than the presence of an image.
    '![Entity diagram: users has many orders, joined on orders.user_id](flow.svg)',
    '',
    '<img src="flow.svg" alt="Entity diagram: users has many orders" width="600">',
    '',
    // Markdown image syntax shown as a sample. A rule that read the raw line
    // instead of the prose line would fail the page teaching the syntax.
    'Write `![](path)` and the check reports it; give the image a description.',
    '',
    '```markdown',
    '![](../../assets/flow.svg)',
    '```',
    '',
    // The ARIA attribute an inline SVG needs when its accessible name comes
    // from a <title> element. There is no American spelling of it.
    '<svg role="img" aria-labelledby="ptah-flow-title">',
    '  <title id="ptah-flow-title">Sources reach the database.</title>',
    '</svg>',
    '',
    // A link to a heading named for a flag. The anchor legitimately begins with
    // a double hyphen, smartypants leaves a destination verbatim, and backticks
    // there would make it a different URL.
    'See [Apply migrations](../versioned/apply/#--allow-dirty-means-two-different-things).',
  ].join('\n');

  for (const finding of analyze(clean)) {
    failures.push(`clean fixture produced a finding at line ${finding.line}: ${finding.message}`);
  }

  // The length ceilings are display columns, so full-width text is refused at
  // half the code-point count Latin text is. Both halves are asserted, and both
  // fixtures sit under 900 code points: measured the old way the first one goes
  // quiet, so a reversion to `.length` fails here rather than passing.
  const sentence = '日本語の段落はこの規則が列で測るかどうかで扱いが変わります。';
  const wall = sentence.repeat(18);
  const short = sentence.repeat(14);
  if (wall.length > maxParagraphColumns || short.length > maxParagraphColumns) {
    failures.push('the full-width paragraph fixtures are no longer under the limit as code points');
  }
  if (!analyze(wall).some((finding) => finding.message.includes(`over the ${maxParagraphColumns} limit`))) {
    failures.push(`a ${displayColumns(wall)}-column full-width paragraph was not reported as a wall`);
  }
  for (const finding of analyze(short)) {
    failures.push(`a ${displayColumns(short)}-column full-width paragraph was reported: ${finding.message}`);
  }

  // The corpus rather than a rule. The walk matched the exact name README.md,
  // so a translated README was prose a reader meets that no gate read. Assert
  // the pattern both ways, and hold this repository's own translations above a
  // floor: a pattern that stopped matching would leave them ungoverned while
  // this checker reported the success it reports on a healthy tree.
  for (const name of ['README.md', 'README.ja.md', 'README.pt-BR.md']) {
    if (!readme(name)) failures.push(`the README pattern does not match ${name}`);
  }
  for (const name of ['README.old.md', 'AREADME.md', 'README.ja.mdx', 'README.japanese.md']) {
    if (readme(name)) failures.push(`the README pattern matches ${name}, which is not a translation`);
  }
  const translated = documentationFiles().filter(
    (file) => basename(file) !== 'README.md' && readme(basename(file)),
  );
  if (translated.length === 0) {
    failures.push('no translated README is in the corpus; the pattern reaches none of this repository’s files');
  }

  // An unterminated fence would otherwise swallow the rest of the file and
  // silence every later rule, so it is reported rather than tolerated.
  if (!analyze('```go\nnever closed\n').some((finding) => finding.message.includes('never closed'))) {
    failures.push('unterminated fence was not reported');
  }

  if (failures.length > 0) {
    console.error('check-style.mjs --selftest: FAILED');
    for (const failure of failures) console.error(`- ${failure}`);
    process.exitCode = 1;
    return;
  }
  console.log(`check-style.mjs --selftest: OK (${expected.length} rule assertions via analyze(), tracked guidance corpus and style checks)`);
}

function main() {
  if (process.argv[2] === '--selftest') {
    selftest();
    return;
  }

  // The walk reads the provider pages the import wrote under the content root.
  // Without the import it would read fewer pages and say OK, so a missing or
  // stale import is refused here first.
  try {
    importedProviders();
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
    return;
  }
  const files = documentationFiles();
  const errors = files.flatMap(checkFile);

  if (errors.length > 0) {
    console.error('Documentation style check failed:');
    for (const error of errors) console.error(`- ${error}`);
    console.error('\nSee docs/STYLE_GUIDE.md for the rules these findings reference.');
    process.exitCode = 1;
    return;
  }
  console.log(`check-style.mjs: OK (${files.length} documentation files)`);
}

main();
