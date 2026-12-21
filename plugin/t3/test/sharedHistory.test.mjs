import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import * as Effect from 'effect/Effect';
import { checkoutIdentity } from '../src/core/standaloneIdentity.ts';

test('shared hook retries are idempotent and revocation survives the next prompt', async () => {
  const directory = mkdtempSync(join(tmpdir(), 'shared-history-'));
  const root = join(directory, 'repo');
  mkdirSync(root);
  execFileSync('git', ['init','-q',root]);
  const { checkoutId } = await Effect.runPromise(checkoutIdentity(root));
  const path = join(directory, 'policy.json');
  const policy = { origin: 'local', origins: { local: checkoutId }, role: 'authority', peers: [],
    autoGrant: true, outbox: 'pending.sqlite', history: 'history.sqlite', catalog: 'catalog.sqlite' };
  writeFileSync(path,JSON.stringify(policy),{ mode: 0o600 });
  const invoke = (args, input) => {
    const result = spawnSync(process.execPath,[join(import.meta.dirname,'../standalone.mjs'),root,
      '--shared-history',path,...args],{ encoding: 'utf8', input: JSON.stringify(input) });
    assert.equal(result.status,0,result.stderr + result.stdout);
    return result.stdout && JSON.parse(result.stdout);
  };
  const hook = ['--hook','codex'];
  const event = { cwd: root, session_id: 'sample', turn_id: 'first', hook_event_name: 'UserPromptSubmit', prompt: 'first sample' };
  invoke(hook,{ ...event, cwd: directory, prompt: 'outside sample' });
  invoke(hook,event);
  invoke(hook,event);
  const session = { provider: 'codex', sessionId: 'sample' };
  const { cursor, state } = invoke(['--conversation'],{ ...session, operation: 'capture-revoke' });
  assert.equal(cursor,1);
  assert.equal(state,'disabled');
  invoke(hook,{ ...event, turn_id: 'later', prompt: 'later sample' });
  const { hits } = invoke(['--history-search','sample']);
  assert.deepEqual(hits.map(hit => hit.text),['first sample']);
  assert.equal(invoke(['--history-sync']).pending,0);
});
