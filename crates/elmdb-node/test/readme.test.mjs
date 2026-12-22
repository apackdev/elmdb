// The example in the package's README, run as it stands but for the directory it makes.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const PACKAGE = fileURLToPath(new URL('..', import.meta.url));

test('the example in the README prints what the README says', (t) => {
  const readme = readFileSync(join(PACKAGE, 'README.md'), 'utf8');
  const [, code, printed] = /```js\r?\n(.*?)```\s+It prints (.*?)\.\r?\n/s.exec(readme) ?? [];
  assert.ok(code.includes("'./notes'"));
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-readme-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  // Run from the package's directory, where Node resolves the package's own name to it.
  const output = execFileSync(process.execPath, ['--input-type=module', '-e', code.replace("'./notes'", JSON.stringify(dir))], { cwd: PACKAGE, encoding: 'utf8' });
  assert.deepEqual(output.trimEnd().split('\n'), printed.split(' and ').map((line) => line.slice(1, -1)));
});
