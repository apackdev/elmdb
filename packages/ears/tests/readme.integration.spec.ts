import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

const packageDir = fileURLToPath(new URL('..', import.meta.url));
const readme = readFileSync(new URL('../../../README.md', import.meta.url), 'utf8');

/** Every `js`/`ts` block of the README that opens a database, in order. */
const examples = [...readme.matchAll(/```(?:js|ts)\r?\n([\s\S]*?)```/g)]
  .map((match) => match[1]!)
  .filter((code) => code.includes("'./notes'"));

/** Runs `code` as a module from this package, with the example's `./notes` in a fresh directory. */
function run(code: string, print: string): string {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-readme-'));
  try {
    const source = code.replace("'./notes'", JSON.stringify(join(dir, 'notes')));
    return execFileSync(process.execPath, ['--input-type=module', '--eval', `${source}\n${print}`], {
      cwd: packageDir,
      encoding: 'utf8',
    });
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

describe('the README examples', () => {
  it('has one example for each package', () => {
    expect(examples).toHaveLength(2);
    expect(examples[0]).toContain("from 'elmdb'");
    expect(examples[1]).toContain("from '@elmdb/ears'");
  });

  it('finds both database notes through elmdb', () => {
    const ids = JSON.parse(run(examples[0]!.replace('console.log(found.hits);', ''), 'console.log(JSON.stringify(found.hits.map((hit) => hit.id).sort()));'));
    expect(ids).toEqual(['Note-a', 'Note-c']);
  });

  it('finds both database notes and both backlinks through @elmdb/ears', () => {
    const answer = JSON.parse(run(examples[1]!, 'console.log(JSON.stringify([hits.map((hit) => hit.id).sort(), incoming.map((row) => row.id).sort()]));'));
    expect(answer).toEqual([['note-1', 'note-3'], ['note-2', 'note-3']]);
  });
});
