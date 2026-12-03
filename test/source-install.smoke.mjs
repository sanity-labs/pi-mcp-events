import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import {existsSync, mkdirSync, mkdtempSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import test from 'node:test';
import {fileURLToPath} from 'node:url';
import {RpcClient} from '@earendil-works/pi-coding-agent';

const checkout = join(import.meta.dirname, '..');
const cliPath = fileURLToPath(new URL('./bundle/cli.js', import.meta.resolve('@earendil-works/pi-coding-agent')));

test('Pi loads /mcp-events directly from an unbuilt source checkout', {timeout: 60_000}, async t => {
  const dist = join(checkout, 'dist');
  assert.ok(!existsSync(dist), 'Expected a checkout without compiled files');

  const cwd = mkdtempSync(join(tmpdir(), 'pi-events-source-'));
  t.after(() => rmSync(cwd, {recursive: true, force: true}));
  const agentDir = join(cwd, 'agent');
  mkdirSync(agentDir);
  const env = {PI_CODING_AGENT_DIR: agentDir};
  execFileSync(process.execPath, [cliPath, 'install', join(checkout, 'src', 'extension.ts')], {
    cwd, env: {...process.env, ...env}, timeout: 30_000,
  });

  const rpc = new RpcClient({
    cliPath, cwd, env, provider: 'events-test', model: 'local',
    args: ['--offline', '--no-session', '--no-skills', '--no-prompt-templates', '--no-context-files',
      '-e', join(import.meta.dirname, 'fixtures', 'pi-model.mjs')],
  });
  try {
    await rpc.start();
    const commands = await rpc.getCommands();
    assert.ok(commands.some(command => command.name === 'mcp-events'), 'Expected Pi to register /mcp-events');
    assert.ok(!existsSync(dist), 'Pi startup created compiled files');
  } finally {
    await rpc.stop();
  }
});
