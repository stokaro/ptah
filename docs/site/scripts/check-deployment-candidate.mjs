#!/usr/bin/env node

import { appendFileSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import { EDGE, isRelease, isVersionFolder } from './lib/doc-versions.mjs';

const scriptDir = dirname(fileURLToPath(import.meta.url));
const repositoryRoot = join(scriptDir, '..', '..', '..');
const fullCommit = /^[0-9a-f]{40}$/;
// The deploy job fetches it right before it runs this script.
const masterRef = 'refs/remotes/origin/master';

function requiredCommit(value, label) {
  if (typeof value !== 'string' || !fullCommit.test(value)) {
    throw new Error(`${label} must be a full lowercase Git SHA`);
  }
  return value;
}

function normalizedVersions(value, label) {
  const versions = Array.isArray(value) ? value : String(value ?? '').split(',');
  const normalized = versions.map((version) => version.trim()).filter(Boolean);
  if (!normalized.includes(EDGE)) throw new Error(`${label} must contain edge`);
  if (normalized.some((version) => !isVersionFolder(version))) {
    throw new Error(`${label} contains an invalid documentation version`);
  }
  if (new Set(normalized).size !== normalized.length) throw new Error(`${label} contains a duplicate`);
  return normalized.sort();
}

function isSuperset(candidate, deployed) {
  const candidateSet = new Set(candidate);
  return deployed.every((version) => candidateSet.has(version));
}

function commitDecision({
  candidateCommit,
  deployedCommit,
  candidateSet,
  deployedSet,
  deployedIsAncestorOfCandidate,
  candidateIsAncestorOfDeployed,
}) {
  const removed = deployedSet.filter((version) => !candidateSet.includes(version));
  if (removed.length) {
    return {
      action: 'skip',
      reason: `candidate would remove ${removed.join(', ')}, which the site serves at permanent documentation URLs`,
    };
  }
  const added = candidateSet.filter((version) => !deployedSet.includes(version));
  if (candidateCommit === deployedCommit) {
    return added.length
      ? { action: 'deploy', reason: `candidate adds ${added.join(', ')} to the deployed edge source` }
      : { action: 'skip', reason: `candidate ${candidateCommit} is already served` };
  }
  if (candidateIsAncestorOfDeployed) {
    return { action: 'skip', reason: `candidate ${candidateCommit} is older than deployed ${deployedCommit}` };
  }
  if (!deployedIsAncestorOfCandidate) {
    return {
      action: 'fail',
      reason: `candidate ${candidateCommit} and deployed ${deployedCommit} have divergent histories`,
    };
  }
  return { action: 'deploy', reason: `candidate ${candidateCommit} advances deployed ${deployedCommit}` };
}

// `release` is the tag a tag run documents. That run succeeds only when the
// served site ends up listing it: a candidate that lacks it fails, and so does
// a skip over a site that does not carry it, because the release process reads
// a green tag run as a published release.
export function deploymentCandidateDecision({
  candidateCommit,
  deployedCommit,
  candidateVersions,
  deployedVersions,
  deployedIsAncestorOfCandidate,
  candidateIsAncestorOfDeployed,
  release,
}) {
  requiredCommit(candidateCommit, 'candidate commit');
  requiredCommit(deployedCommit, 'deployed commit');
  const candidateSet = normalizedVersions(candidateVersions, 'candidate versions');
  const deployedSet = normalizedVersions(deployedVersions, 'deployed versions');
  if (typeof deployedIsAncestorOfCandidate !== 'boolean') {
    throw new Error('deployedIsAncestorOfCandidate must be a boolean');
  }
  if (typeof candidateIsAncestorOfDeployed !== 'boolean') {
    throw new Error('candidateIsAncestorOfDeployed must be a boolean');
  }
  if (release !== undefined && !isRelease(release)) throw new Error(`release ${release} is not a release version`);
  if (release !== undefined && !candidateSet.includes(release)) {
    return { action: 'fail', reason: `candidate does not carry ${release}, the release this run documents` };
  }
  const decision = commitDecision({
    candidateCommit,
    deployedCommit,
    candidateSet,
    deployedSet,
    deployedIsAncestorOfCandidate,
    candidateIsAncestorOfDeployed,
  });
  if (release !== undefined && decision.action === 'skip' && !deployedSet.includes(release)) {
    return { action: 'fail', reason: `${decision.reason}, and the served site does not list ${release}` };
  }
  return decision;
}

function gitIsAncestor(older, newer) {
  const result = spawnSync('git', ['merge-base', '--is-ancestor', older, newer], {
    cwd: repositoryRoot,
    encoding: 'utf8',
  });
  if (result.status === 0) return true;
  if (result.status === 1) return false;
  throw new Error(`git merge-base failed: ${(result.stderr || result.stdout).trim()}`);
}

function git(arguments_) {
  const result = spawnSync('git', arguments_, { cwd: repositoryRoot, encoding: 'utf8', maxBuffer: 256 * 1024 * 1024 });
  if (result.status !== 0) throw new Error(`git ${arguments_[0]} failed: ${(result.stderr || result.stdout).trim()}`);
  return result.stdout.trim();
}

// The newest commit of `history` whose files are those of `tree`. `history`
// holds one "commit tree" pair to a line, newest first.
export function commitWithTree(history, tree) {
  for (const line of history.split('\n')) {
    const [commit, commitTree] = line.split(' ');
    if (commitTree === tree) return commit;
  }
  return undefined;
}

// Where the deployed commit stands in the history of master. A rewrite of
// master that changes only commit messages gives a commit another id and keeps
// its tree, so the site can serve a commit that master does not hold. The
// newest commit of master with the same tree then stands for it: the site was
// built from the same files. Without one the deployed commit is returned as it
// is, and the divergence is refused.
//
// The search reads master and not the candidate's history. After a revert two
// commits have the same files, and an older candidate holds only the first of
// them, so it would look newer than the site.
function deployedPosition(deployedCommit, candidateCommit) {
  if (spawnSync('git', ['cat-file', '-e', `${deployedCommit}^{commit}`], { cwd: repositoryRoot }).status !== 0) {
    // A clone holds no commit that every branch has left behind. GitHub still
    // serves it by its id.
    git(['fetch', '--quiet', '--no-tags', 'origin', deployedCommit]);
  }
  if (gitIsAncestor(deployedCommit, candidateCommit) || gitIsAncestor(candidateCommit, deployedCommit)) {
    return deployedCommit;
  }
  const tree = git(['rev-parse', `${deployedCommit}^{tree}`]);
  const standIn = commitWithTree(git(['log', '--format=%H %T', masterRef]), tree);
  if (standIn === undefined) return deployedCommit;
  console.log(`deployment candidate: deployed ${deployedCommit} has the files of ${standIn}, which stands for it`);
  return standIn;
}

async function readPublicState(baseUrl, { attempts, delayMilliseconds }) {
  let lastProblem = 'not requested';
  for (let attempt = 1; attempt <= attempts; attempt += 1) {
    try {
      const suffix = `candidate=${Date.now()}-${attempt}`;
      const infoResponse = await fetch(new URL(`build-info.json?${suffix}`, baseUrl), { cache: 'no-store' });
      const versionsResponse = await fetch(new URL(`../versions.json?${suffix}`, baseUrl), { cache: 'no-store' });
      if (!infoResponse.ok || !versionsResponse.ok) {
        lastProblem = `build-info HTTP ${infoResponse.status}; versions HTTP ${versionsResponse.status}`;
      } else {
        const info = await infoResponse.json();
        const versions = await versionsResponse.json();
        if (
          info.documentation_version !== 'edge' ||
          info.source_ref !== 'master' ||
          !fullCommit.test(info.source_commit)
        ) {
          lastProblem = 'public build-info.json has invalid edge provenance';
        } else {
          return {
            commit: info.source_commit,
            versions: normalizedVersions(
              versions.versions?.map(({ slug }) => slug),
              'public versions',
            ),
          };
        }
      }
    } catch (error) {
      lastProblem = error instanceof Error ? error.message : String(error);
    }
    if (attempt < attempts) await delay(delayMilliseconds);
  }
  throw new Error(`public deployment state was unavailable after ${attempts} attempts: ${lastProblem}`);
}

const DECISION_OPTIONS = ['--candidate-commit', '--candidate-versions', '--base-url'];
const WAIT_OPTIONS = ['--candidate-commit', '--candidate-versions', '--base-url'];

function parseArguments(arguments_) {
  if (arguments_.length === 1 && arguments_[0] === '--selftest') return { selftest: true };
  const wait = arguments_[0] === '--wait-for-deployment';
  const pairs = wait ? arguments_.slice(1) : arguments_;
  const required = wait ? WAIT_OPTIONS : DECISION_OPTIONS;
  const allowed = wait ? WAIT_OPTIONS : [...DECISION_OPTIONS, '--tag'];
  const values = new Map();
  for (let index = 0; index < pairs.length; index += 2) {
    const [name, value] = [pairs[index], pairs[index + 1]];
    if (!allowed.includes(name) || values.has(name) || value === undefined) values.set('invalid', true);
    values.set(name, value);
  }
  if (values.has('invalid') || required.some((name) => !values.get(name))) {
    throw new Error(
      'usage: node scripts/check-deployment-candidate.mjs --candidate-commit <full-sha> --candidate-versions <csv> --base-url <edge-url> [--tag <tag>]\n' +
        '       node scripts/check-deployment-candidate.mjs --wait-for-deployment --candidate-commit <full-sha> --candidate-versions <csv> --base-url <edge-url>',
    );
  }
  const baseUrl = values.get('--base-url');
  const options = {
    candidateCommit: requiredCommit(values.get('--candidate-commit'), 'candidate commit'),
    candidateVersions: normalizedVersions(values.get('--candidate-versions'), 'candidate versions'),
    baseUrl: new URL(baseUrl.endsWith('/') ? baseUrl : `${baseUrl}/`),
    wait,
  };
  if (!wait) {
    options.tag = values.get('--tag');
  }
  return options;
}

function assert(condition, message) {
  if (!condition) throw new Error(message);
}

function selftest() {
  const deployed = '1111111111111111111111111111111111111111';
  const candidate = '2222222222222222222222222222222222222222';
  const versions = ['edge', 'v0.3.0'];
  const base = {
    candidateCommit: candidate,
    deployedCommit: deployed,
    candidateVersions: versions,
    deployedVersions: versions,
    deployedIsAncestorOfCandidate: true,
    candidateIsAncestorOfDeployed: false,
  };
  assert(
    deploymentCandidateDecision(base).action === 'deploy',
    'successful A was suppressed because a later B might fail before deployment',
  );
  assert(
    deploymentCandidateDecision({ ...base, candidateVersions: [...versions, 'latest'] }).action === 'deploy',
    'adding the latest alias was refused',
  );
  assert(
    deploymentCandidateDecision({ ...base, deployedVersions: [...versions, 'latest'] }).action === 'skip',
    'a candidate removing the published latest alias was accepted',
  );
  assert(
    deploymentCandidateDecision({
      ...base,
      candidateCommit: deployed,
      deployedCommit: candidate,
      deployedIsAncestorOfCandidate: false,
      candidateIsAncestorOfDeployed: true,
    }).action === 'skip',
    'A was allowed to overwrite already deployed B',
  );
  assert(
    deploymentCandidateDecision({
      ...base,
      candidateCommit: deployed,
      deployedCommit: deployed,
      candidateVersions: [...versions, 'v0.4.0'],
      deployedIsAncestorOfCandidate: true,
      candidateIsAncestorOfDeployed: true,
    }).action === 'deploy',
    'release-only candidate with the same edge source was rejected',
  );
  assert(
    deploymentCandidateDecision({ ...base, candidateVersions: ['edge'] }).action === 'skip',
    'candidate that removes a released version was accepted',
  );
  assert(
    deploymentCandidateDecision({
      ...base,
      deployedIsAncestorOfCandidate: false,
      candidateIsAncestorOfDeployed: false,
    }).action === 'fail',
    'divergent history was accepted',
  );

  // A rewritten history holds the deployed files under another commit.
  const rewritten = ['c3 t3', 'c2 t2', 'c1 t2', 'c0 t0'].join('\n');
  assert(commitWithTree(rewritten, 't2') === 'c2', 'the newest commit with the deployed files was not found');
  assert(commitWithTree(rewritten, 't9') === undefined, 'files that no commit holds were found');

  // New releases must preserve old URLs, including when edge has not changed.
  const served = ['edge', 'v0.1.0', 'v0.2.0', 'v0.3.0'];
  const archive = { ...base, deployedVersions: served };
  assert(
    deploymentCandidateDecision({ ...archive, candidateVersions: [...served, 'v0.4.0'] }).action === 'deploy',
    'a release that preserves every published version was refused',
  );
  assert(
    deploymentCandidateDecision({
      ...archive,
      candidateCommit: deployed,
      deployedCommit: deployed,
      candidateVersions: ['edge', 'v0.2.0', 'v0.3.0', 'v0.4.0'],
      candidateIsAncestorOfDeployed: true,
    }).action === 'skip',
    'a release was allowed to remove an old URL on the served edge source',
  );
  assert(
    deploymentCandidateDecision({
      ...archive,
      deployedVersions: ['edge', 'v0.2.0', 'v0.3.0', 'v0.4.0'],
      candidateVersions: ['edge', 'v0.1.0', 'v0.2.0', 'v0.3.0'],
    }).action === 'skip',
    'a candidate built before the newest tag was allowed to remove it',
  );
  assert(
    deploymentCandidateDecision({ ...archive, candidateVersions: ['edge', 'v0.1.0', 'v0.3.0', 'v0.4.0'] })
      .action === 'skip',
    'a candidate missing a published version was accepted',
  );
  assert(
    deploymentCandidateDecision({ ...archive, candidateVersions: ['edge', 'v0.3.0', 'v0.4.0'] }).action ===
      'skip',
    'a candidate whose oldest release builds are missing was accepted',
  );
  assert(
    deploymentCandidateDecision({
      ...archive,
      candidateCommit: deployed,
      deployedCommit: deployed,
      candidateVersions: served,
      deployedVersions: ['edge', 'v0.3.0'],
      candidateIsAncestorOfDeployed: true,
    })
      .action === 'deploy',
    'restoring old versions without changing edge was refused',
  );
  const manyReleases = ['edge', ...Array.from({ length: 12 }, (_, index) => `v0.${index + 1}.0`)];
  assert(
    deploymentCandidateDecision({
      ...base,
      candidateVersions: manyReleases,
      deployedVersions: ['edge', ...manyReleases.slice(-10)],
    }).action === 'deploy',
    'restoring versions beyond ten releases was refused',
  );
  assert(
    deploymentCandidateDecision({
      ...base,
      candidateVersions: ['edge', ...manyReleases.slice(-10), 'v0.13.0'],
      deployedVersions: manyReleases,
    }).action === 'skip',
    'adding a release was allowed to remove versions beyond ten releases',
  );

  // A tag run documents one release, and a green run means the site serves it.
  const tagRun = { ...archive, release: 'v0.4.0' };
  assert(
    deploymentCandidateDecision({ ...tagRun, candidateVersions: ['edge', 'v0.1.0', 'v0.2.0', 'v0.3.0'] })
      .action === 'fail',
    'a tag run whose candidate lacks its own release was allowed to pass',
  );
  assert(
    deploymentCandidateDecision({
      ...tagRun,
      candidateVersions: [...served, 'v0.4.0'],
      deployedVersions: [...served, 'v0.4.0'],
      candidateIsAncestorOfDeployed: true,
      deployedIsAncestorOfCandidate: false,
    }).action === 'skip',
    'a tag run was failed although a newer deploy already serves its release',
  );
  assert(
    deploymentCandidateDecision({
      ...tagRun,
      candidateVersions: [...served, 'v0.4.0'],
      candidateIsAncestorOfDeployed: true,
      deployedIsAncestorOfCandidate: false,
    }).action === 'fail',
    'a tag run skipped over a site that does not serve its release, and passed',
  );
  console.log(
    'check-deployment-candidate.mjs --selftest: OK (later failure, B-before-A, permanent release URLs, archive restoration, divergence, rewritten history, tag run)',
  );
}

async function waitForCandidate(options) {
  let lastState;
  for (let attempt = 1; attempt <= 30; attempt += 1) {
    try {
      const state = await readPublicState(options.baseUrl, { attempts: 1, delayMilliseconds: 0 });
      lastState = `${state.commit}; ${state.versions.join(',')}`;
      if (
        state.commit === options.candidateCommit &&
        state.versions.length === options.candidateVersions.length &&
        isSuperset(state.versions, options.candidateVersions)
      ) {
        console.log(`deployment candidate: OBSERVED (${lastState})`);
        return;
      }
    } catch (error) {
      lastState = error instanceof Error ? error.message : String(error);
    }
    if (attempt < 30) await delay(10_000);
  }
  throw new Error(`candidate was not publicly observable after 30 attempts: ${lastState}`);
}

async function main() {
  const options = parseArguments(process.argv.slice(2));
  if (options.selftest) {
    selftest();
    return;
  }
  if (options.wait) {
    await waitForCandidate(options);
    return;
  }

  // A tag run documents its tag only when the tag has the release form the
  // build selects. A prerelease tag such as v1.0.0-rc.1 builds no version of
  // its own, so there is nothing to require of the served site.
  const release = options.tag !== undefined && isRelease(options.tag) ? options.tag : undefined;
  if (options.tag !== undefined && release === undefined) {
    console.log(`deployment candidate: ${options.tag} is not a release version, so no served version is required`);
  }
  const deployed = await readPublicState(options.baseUrl, { attempts: 12, delayMilliseconds: 5_000 });
  const deployedCommit = deployedPosition(deployed.commit, options.candidateCommit);
  const decision = deploymentCandidateDecision({
    candidateCommit: options.candidateCommit,
    deployedCommit,
    candidateVersions: options.candidateVersions,
    deployedVersions: deployed.versions,
    deployedIsAncestorOfCandidate: gitIsAncestor(deployedCommit, options.candidateCommit),
    candidateIsAncestorOfDeployed: gitIsAncestor(options.candidateCommit, deployedCommit),
    release,
  });
  if (decision.action === 'fail') throw new Error(decision.reason);
  const allowed = decision.action === 'deploy';
  const output = process.env.GITHUB_OUTPUT?.trim();
  if (output) appendFileSync(output, `allowed=${allowed}\n`, 'utf8');
  console.log(`deployment candidate: ${allowed ? 'OK' : 'SKIP'}: ${decision.reason}`);
}

main().catch((error) => {
  console.error(`deployment candidate: FAILED: ${error instanceof Error ? error.message : error}`);
  process.exitCode = 1;
});
