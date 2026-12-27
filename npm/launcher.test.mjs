import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { cp, mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

for (const signal of ['SIGTERM', 'SIGHUP', 'SIGINT']) {
  test(`launcher waits for the binary after ${signal}`, { skip: process.platform === 'win32', timeout: 15000 }, async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'ptah-launcher-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    await cp(new URL('./bin', import.meta.url), join(dir, 'bin'), { recursive: true });
    const pkg = join(dir, 'node_modules', '@stokaro', `ptah-${process.platform}-${process.arch}`);
    await mkdir(join(pkg, 'bin'), { recursive: true });
    await writeFile(join(pkg, 'package.json'), '{}');
    await writeFile(join(pkg, 'bin', 'ptah'), `#!/usr/bin/env node
let received = 0;
process.on('${signal}', () => {
  received++;
  setTimeout(() => {
    console.log('cleanup', received);
    process.exit(37);
  }, 150);
});
console.log('ready');
setTimeout(() => process.exit(2), 5000);
`, { mode: 0o755 });
    const child = spawn(process.execPath, [join(dir, 'bin', 'ptah.mjs')], { detached: true });
    const done = once(child, 'close');
    let output = '';
    child.stdout.on('data', chunk => {
      output += chunk;
      if (output.trim() === 'ready') {
        process.kill(signal === 'SIGINT' ? -child.pid : child.pid, signal);
      }
    });
    assert.deepEqual(await done, [37, null]);
    assert.equal(output.trim(), 'ready\ncleanup 1');
  });
}
