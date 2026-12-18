import { createServer, request as httpRequest } from 'node:http';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { extname, isAbsolute, join, relative, resolve, sep } from 'node:path';
import { pathToFileURL } from 'node:url';

const mimeTypes = {
  '.css': 'text/css; charset=utf-8',
  '.html': 'text/html; charset=utf-8',
  '.ico': 'image/x-icon',
  '.js': 'text/javascript; charset=utf-8',
  '.jpg': 'image/jpeg',
  '.json': 'application/json; charset=utf-8',
  '.mjs': 'text/javascript; charset=utf-8',
  '.pagefind': 'application/octet-stream',
  '.png': 'image/png',
  '.svg': 'image/svg+xml',
  '.txt': 'text/plain; charset=utf-8',
  '.wasm': 'application/wasm',
  '.webp': 'image/webp',
  '.woff': 'font/woff',
  '.woff2': 'font/woff2',
  '.xml': 'application/xml; charset=utf-8',
};

// detectBase reads the base path the site was built with. Astro prefixes every
// asset URL with it, so a server that ignores it 404s every stylesheet and
// silently measures unstyled pages - which look fine to an overflow check
// because none of the layout that causes overflow has been applied.
export function detectBase(distRoot) {
  const home = join(distRoot, 'index.html');
  if (!existsSync(home)) return '';
  const match = readFileSync(home, 'utf8').match(/(?:href|src)="([^"]*)\/_astro\//);
  return match ? match[1] : '';
}

// startBuiltSite serves one version's build under its base. `route`, when
// given, answers first: it receives the decoded path and the method, and
// returns { status, body, type } for a request it owns or undefined for one it
// does not. The deploy puts files beside the version directories -- the version
// index, the version picker -- and a check that reads them from the page it
// renders serves them here, the way the Pages root does.
export function startBuiltSite(distRoot, base = detectBase(distRoot), route = undefined) {
  const server = createServer((request, response) => {
    let url;
    try {
      url = decodeURIComponent((request.url ?? '/').split('?')[0]);
    } catch {
      // A malformed escape is the client's error. Thrown here, it would end
      // the process that runs the check.
      response.writeHead(400);
      response.end('malformed path');
      return;
    }
    const routed = route?.(url, request.method ?? 'GET');
    if (routed) {
      response.writeHead(routed.status, routed.type ? { 'content-type': routed.type } : {});
      response.end(request.method === 'HEAD' ? undefined : routed.body);
      return;
    }
    if (base && url.startsWith(base)) url = url.slice(base.length) || '/';

    const filePath = siteFile(distRoot, url);
    if (filePath === undefined) {
      response.writeHead(404);
      response.end('not found');
      return;
    }

    response.writeHead(200, {
      'content-type': mimeTypes[extname(filePath)] ?? 'application/octet-stream',
    });
    response.end(readFileSync(filePath));
  });

  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      resolve({ base, server, port: server.address().port });
    });
  });
}

// siteFile is the file of the build at distRoot that the decoded request path
// url names: the file itself, or the index.html of a directory. It is
// undefined for a path that names nothing in the build, and for one that
// leaves distRoot. The path is decoded before it gets here, so `..%2f` is a
// parent step like `../`, and a page the browser renders could otherwise read
// any file the user running the check can read.
export function siteFile(distRoot, url) {
  const root = resolve(distRoot);
  let filePath = join(root, url);
  const inside = relative(root, filePath);
  if (inside === '..' || inside.startsWith('..' + sep) || isAbsolute(inside)) return undefined;
  if (existsSync(filePath) && statSync(filePath).isDirectory()) filePath = join(filePath, 'index.html');
  return existsSync(filePath) && statSync(filePath).isFile() ? filePath : undefined;
}

// mimeType is the content type the server above gives a path.
export function mimeType(path) {
  return mimeTypes[extname(path)] ?? 'application/octet-stream';
}

export async function loadChromium(checkName) {
  try {
    const { chromium } = await import('playwright');
    return chromium;
  } catch {
    const install = 'npm i -D playwright && npx playwright install chromium';
    const message = `${checkName}: playwright is not installed; run "${install}"`;
    if (process.env.CI) throw new Error(message);
    console.log(`${message} (skipped outside CI)`);
    return null;
  }
}

// fetchPath sends path to the server as written, without the normalization a
// URL parser applies, which is how a request with `..` in it reaches it.
function fetchPath(port, path) {
  return new Promise((done, fail) => {
    const sent = httpRequest({ host: '127.0.0.1', port, path }, (response) => {
      let body = '';
      response.setEncoding('utf8');
      response.on('data', (chunk) => { body += chunk; });
      response.on('end', () => done({ status: response.statusCode, body: body.trim() }));
    });
    sent.on('error', fail);
    sent.end();
  });
}

// selftest serves a fixture build with a file beside it, outside the build,
// and requires every path that climbs out of the build to miss that file.
async function selftest() {
  let assertions = 0;
  const assert = (condition, message) => {
    assertions += 1;
    if (!condition) throw new Error(`built-site selftest: ${message}`);
  };
  const scratch = mkdtempSync(join(tmpdir(), 'ptah-built-site-'));
  try {
    const dist = join(scratch, 'dist');
    mkdirSync(join(dist, 'page'), { recursive: true });
    writeFileSync(join(dist, 'index.html'), 'home');
    writeFileSync(join(dist, 'page', 'index.html'), 'page');
    writeFileSync(join(scratch, 'outside.txt'), 'outside');
    mkdirSync(join(scratch, 'dist-sibling'));
    writeFileSync(join(scratch, 'dist-sibling', 'index.html'), 'sibling');

    assert(siteFile(dist, '/page/') === join(resolve(dist), 'page', 'index.html'), 'a directory serves its index.html');
    assert(siteFile(dist, '/') === join(resolve(dist), 'index.html'), 'the root serves its index.html');
    assert(siteFile(dist, '/../outside.txt') === undefined, 'a parent step leaves the build');
    assert(siteFile(dist, '/../dist-sibling/') === undefined, 'a sibling whose name starts with the build directory is outside it');
    assert(siteFile(dist, '/missing/') === undefined, 'a path naming nothing is undefined');

    for (const base of ['', '/ptah']) {
      const { server, port } = await startBuiltSite(dist, base);
      try {
        const served = await fetchPath(port, `${base}/page/`);
        assert(served.status === 200 && served.body === 'page', `base ${JSON.stringify(base)}: a page is served`);
        for (const path of ['/../outside.txt', '/..%2foutside.txt', '/%2e%2e%2foutside.txt', '/page/..%2f..%2foutside.txt']) {
          const answered = await fetchPath(port, `${base}${path}`);
          assert(answered.status === 404 && answered.body !== 'outside', `base ${JSON.stringify(base)}: ${path} is refused`);
        }
        const malformed = await fetchPath(port, `${base}/%E0%A4%A`);
        assert(malformed.status === 400, `base ${JSON.stringify(base)}: a malformed escape is a client error`);
      } finally {
        server.close();
      }
    }
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }
  console.log(`built-site.mjs --selftest: OK (${assertions} assertions)`);
}

const invokedPath = process.argv[1];
if (invokedPath !== undefined && import.meta.url === pathToFileURL(invokedPath).href) {
  // Running the module is running its selftest. Any other argument is refused
  // rather than answered with a pass, so a mistyped flag cannot report OK.
  if (process.argv[2] === undefined || process.argv[2] === '--selftest') {
    await selftest();
  } else {
    console.error(`usage: node scripts/lib/built-site.mjs [--selftest] (got ${process.argv[2]})`);
    process.exitCode = 2;
  }
}
