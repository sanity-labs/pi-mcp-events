import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import {copyFileSync, cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import test from 'node:test';
import {pathToFileURL} from 'node:url';

const checkout = join(import.meta.dirname, '..');
const npm = (args, cwd) => execFileSync('npm', args, {cwd, encoding: 'utf8', timeout: 150_000});

test('a fresh production installation imports the Events client without installing Pi', {timeout: 180_000}, t => {
  const consumer = mkdtempSync(join(tmpdir(), 'pi-events-client-'));
  t.after(() => rmSync(consumer, {recursive: true, force: true}));
  const [archive] = JSON.parse(npm(['pack', '--ignore-scripts', '--json', '--pack-destination', consumer], checkout));
  writeFileSync(join(consumer, 'package.json'), JSON.stringify({name: 'events-client-consumer', private: true, type: 'module'}));
  npm(['install', '--omit=dev', '--ignore-scripts', '--no-audit', '--no-fund', join(consumer, archive.filename)], consumer);
  const lock = JSON.parse(readFileSync(join(consumer, 'package-lock.json'), 'utf8'));
  assert.ok(Object.keys(lock.packages).every(path => !path.includes('node_modules/@earendil-works/')), 'Client installation includes Pi host packages');
  writeFileSync(join(consumer, 'verify.mjs'), `
    import assert from 'node:assert/strict';
    import {EventsClient, WebhookReceiver, createHttpTransport} from '@sanity-labs/pi-mcp-events';
    import {MESSAGE_TYPE} from '@sanity-labs/pi-mcp-events/pi';
    assert.equal(typeof EventsClient, 'function');
    assert.equal(typeof WebhookReceiver, 'function');
    assert.equal(typeof createHttpTransport, 'function');
    assert.equal(MESSAGE_TYPE, 'mcp-events');
  `);
  execFileSync(process.execPath, ['verify.mjs'], {cwd: consumer, encoding: 'utf8', timeout: 30_000});
  npm(['audit', '--omit=dev', '--audit-level=high'], consumer);
});

test('npm builds all package exports when installing from Git', {timeout: 180_000}, t => {
  const consumer = mkdtempSync(join(tmpdir(), 'pi-events-git-'));
  t.after(() => rmSync(consumer, {recursive: true, force: true}));
  const source = join(consumer, 'source');
  mkdirSync(source);
  for (const file of ['package.json', 'package-lock.json', 'tsconfig.json', 'tsconfig.build.json']) {
    copyFileSync(join(checkout, file), join(source, file));
  }
  cpSync(join(checkout, 'src'), join(source, 'src'), {recursive: true});
  const git = args => execFileSync('git', args, {cwd: source, encoding: 'utf8', timeout: 30_000});
  git(['init', '--quiet']);
  git(['add', '.']);
  git(['-c', 'user.name=Pi MCP Events', '-c', 'user.email=test@example.invalid',
    '-c', 'commit.gpgsign=false', '-c', 'core.hooksPath=hooks', 'commit', '--quiet', '-m', 'Package source']);

  writeFileSync(join(consumer, 'package.json'), JSON.stringify({name: 'events-git-consumer', private: true}));
  npm(['install', '--omit=dev', '--no-audit', '--no-fund', 'git+' + pathToFileURL(source).href], consumer);
  const installed = join(consumer, 'node_modules', '@sanity-labs', 'pi-mcp-events');
  const manifest = JSON.parse(readFileSync(join(installed, 'package.json'), 'utf8'));
  for (const [name, entry] of Object.entries(manifest.exports)) {
    assert.ok(existsSync(join(installed, entry.import)), `Missing JavaScript for ${name}`);
    assert.ok(existsSync(join(installed, entry.types)), `Missing type declarations for ${name}`);
  }
});
