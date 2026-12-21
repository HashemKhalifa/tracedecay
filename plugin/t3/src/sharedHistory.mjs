import { execFile } from 'node:child_process';
import { closeSync, openSync, lstatSync, readFileSync, realpathSync } from 'node:fs';
import { dirname, isAbsolute, join, sep } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import * as Effect from 'effect/Effect';
import * as Schema from 'effect/Schema';
import { checkoutIdentity } from './core/standaloneIdentity.ts';
import { sanitizeMessage } from './core/messageText.ts';
import { decodeHook } from './core/providerHook.ts';
import { captureRequest } from './historyCapture.ts';
import { conversationHistory } from './standaloneHistory.ts';
import { conversationId, conversationReadRequest, hash } from './lcm/standaloneConversation.ts';

const run = effect => Effect.runPromise(Effect.scoped(effect));
const requireValid = condition => { if (!condition) throw new Error('Rejected history request'); };
const digest = value => typeof value === 'string' && /^[a-f0-9]{64}$/.test(value);
const providers = ['codex', 'claude'];
const sensitive = /-----BEGIN [^\n]*PRIVATE KEY|\b(?:sk-[a-z0-9_-]{18,}|gh[pousr]_[a-z0-9]{20,}|AKIA[A-Z0-9]{16})|\b(?:password|api[_-]?key|secret|access[_-]?token|authorization)\s*[:=]\s*\S+|\bbearer\s+\S{12,}/i;

function privatePath(path, directory = false) {
  const stat = lstatSync(path);
  requireValid(isAbsolute(path) && realpathSync(path) === path && stat.uid === process.getuid() &&
    !(stat.mode & 0o077) && (directory ? stat.isDirectory() : stat.isFile() && stat.nlink === 1));
  return path;
}

function storage(config, name) {
  requireValid(/^[\w.-]+\.sqlite$/.test(name));
  const path = join(config.directory, name);
  if (name !== config.history) {
    try { closeSync(openSync(path, 'wx', 0o600)); }
    catch (error) { if (error.code !== 'EEXIST') throw error; }
    privatePath(path);
  } else {
    try { privatePath(path); } catch (error) { if (error.code !== 'ENOENT') throw error; }
  }
  return path;
}

function eventFor(provider, observation) {
  const { sessionId, nativeId, message, event } = observation;
  const role = event === 'Stop' ? 'assistant' : 'user';
  const text = message && sanitizeMessage(message.text);
  const runId = hash([role, nativeId || message?.text || event]);
  return { provider, sessionId, role, runId,
    ...(text && !sensitive.test(text) && Buffer.byteLength(text) <= 30000
      ? { text } : { gap: message ? 'source-withheld' : 'source-unavailable' }) };
}

async function ingest(config, index, file, origin, event) {
  const { provider, sessionId, runId, role, text, gap } = event;
  requireValid(config.autoGrant === true && providers.includes(provider) && Schema.is(conversationId)(sessionId) &&
    digest(runId) && ['user','assistant'].includes(role));
  requireValid(text === undefined ? ['source-withheld','source-unavailable'].includes(gap) :
    typeof text === 'string' && !!text && sanitizeMessage(text) === text && !sensitive.test(text) && Buffer.byteLength(text) <= 30000);
  const checkout = config.origins[origin];
  const scope = hash([checkout, provider, sessionId]);
  const call = request => run(conversationHistory(file, { provider, sessionId, ...request }, Effect.succeed(checkout), true));
  const status = await call({ operation: 'capture-grant' });
  if (status.state !== 'enabled') return 'revoked';
  const body = text ? { messages: [{ id: role, role, text }] } : { gap };
  const read = new DatabaseSync(file, { readOnly: true, timeout: 2500 });
  let prior;
  try {
    prior = read.prepare('SELECT record FROM tracedecay_exchanges WHERE scope=? AND runId=?').get(scope, runId);
  } finally { read.close(); }
  if (!prior) {
    await call({ operation: text ? 'record' : 'capture-gap', ...body, runId, revision: null,
      cursor: status.cursor, consentRevision: status.consentRevision });
  } else {
    if (!prior.record) return 'redacted';
    const saved = JSON.parse(prior.record);
    if (text ? JSON.stringify(saved.messages) !== JSON.stringify(body.messages) : saved.gap !== gap) return 'conflict';
  }
  // An interrupted update is repaired by replay before acknowledging delivery.
  index.prepare('INSERT OR REPLACE INTO sessions VALUES(?,?,?,?,?)').run(scope, origin, provider, sessionId, Date.now());
  return prior ? 'duplicate' : 'saved';
}

function search(config, index, file, query) {
  requireValid(typeof query === 'string' && query.trim() && query.length <= 256);
  const terms = query.toLowerCase().trim().split(/\s+/);
  const hits = [];
  const read = new DatabaseSync(privatePath(file), { readOnly: true, timeout: 2500 });
  try {
    const rows = read.prepare('SELECT runId,revision,record FROM tracedecay_exchanges WHERE scope=? AND record IS NOT NULL ORDER BY sequence DESC');
    for (const { scope, origin, provider, sessionId } of index.prepare('SELECT * FROM sessions ORDER BY updated DESC').iterate()) {
      if (!Object.hasOwn(config.origins, origin) || hash([config.origins[origin],provider,sessionId]) !== scope) continue;
      for (const { runId, revision, record } of rows.iterate(scope)) {
        const body = JSON.parse(record);
        for (const { role, text } of body.messages ?? []) {
          const lower = text.toLowerCase();
          if (!terms.every(term => lower.includes(term))) continue;
          requireValid(hash([scope,runId,body]) === revision);
          const start = Math.max(0, lower.indexOf(terms[0]) - 120);
          hits.push({ origin, provider, sessionId, runId, revision, role, text: text.slice(start,start+800) });
          if (hits.length === 10) return { hits };
        }
      }
    }
    return { hits };
  } finally { read.close(); }
}

async function authority(config, request) {
  const { origin, checkout, action, input } = request;
  requireValid(request.version === 1 && Object.hasOwn(config.origins,origin) &&
    digest(checkout) && config.origins[origin] === checkout);
  const file = storage(config, config.history);
  const index = new DatabaseSync(storage(config, config.catalog), { timeout: 2500 });
  try {
    index.exec('CREATE TABLE IF NOT EXISTS sessions(scope TEXT PRIMARY KEY,origin TEXT,provider TEXT,sessionId TEXT,updated INTEGER)');
    if (action === 'search') return search(config,index,file,input.query);
    if (action === 'conversation') {
      // Only the originating checkout may revoke its capture. Never return a grant token.
      if (input.operation === 'capture-revoke' || input.operation === 'capture-status') {
        const command = Schema.decodeUnknownSync(captureRequest, { onExcessProperty: 'error' })(input);
        const { state, cursor } = await run(conversationHistory(file, command, Effect.succeed(checkout)));
        return { state, cursor };
      }
      const read = Schema.decodeUnknownSync(conversationReadRequest, { onExcessProperty: 'error' })(input);
      const matches = index.prepare('SELECT scope,origin FROM sessions WHERE provider=? AND sessionId=?')
        .all(read.provider,read.sessionId).filter(row => Object.hasOwn(config.origins,row.origin) &&
          hash([config.origins[row.origin],read.provider,read.sessionId]) === row.scope);
      requireValid(matches.length === 1);
      return run(conversationHistory(file, read, Effect.succeed(config.origins[matches[0].origin])));
    }
    requireValid(action === 'deliver' && Array.isArray(input) && input.length <= 16);
    const results = [];
    for (const event of input) {
      // A busy writer or an interrupted session must not block unrelated sessions.
      try { results.push(await ingest(config,index,file,origin,event)); }
      catch { results.push('retry'); }
    }
    return { results };
  } finally { index.close(); }
}

function remote(config, request) {
  const { host, node, cli, root, policy } = config.remote;
  requireValid(/^[\w][\w.-]*$/.test(host) && [node,cli,root,policy].every(path => /^\/[\w./-]+$/.test(path)));
  return new Promise((resolve,reject) => {
    const child = execFile('/usr/bin/ssh', ['-T','-oBatchMode=yes','-oStrictHostKeyChecking=yes',
      '-oConnectTimeout=3','-oClearAllForwardings=yes',host,node,cli,root,'--shared-history',policy,'--history-request'],
      { timeout: 12000, maxBuffer: 512 * 1024 }, (error,stdout) => {
        if (error) return reject(error);
        try { resolve(JSON.parse(stdout)); } catch (error) { reject(error); }
      });
    child.stdin.on('error',reject);
    child.stdin.end(JSON.stringify(request));
  });
}

// Commit to the private outbox before network I/O. Concurrent drains may overlap,
// so the authority checks the stable run ID and the sender acknowledges exact rows.
async function deliver(config, send, event) {
  const db = new DatabaseSync(storage(config,config.outbox), { timeout: 2500 });
  try {
    db.exec('PRAGMA secure_delete=ON; CREATE TABLE IF NOT EXISTS pending(id INTEGER PRIMARY KEY AUTOINCREMENT, payload TEXT UNIQUE, blocked TEXT)');
    if (event) db.prepare('INSERT OR IGNORE INTO pending(payload) VALUES(?)').run(JSON.stringify(event));
    const batch = [];
    let bytes = 0;
    for (const row of db.prepare('SELECT id,payload FROM pending WHERE blocked IS NULL ORDER BY id LIMIT 16').iterate()) {
      bytes += Buffer.byteLength(row.payload);
      if (bytes > 240000) break;
      batch.push(row);
    }
    const results = [];
    if (batch.length) {
      const events = batch.map(row => JSON.parse(row.payload));
      const reply = await send('deliver',events);
      requireValid(Array.isArray(reply.results) && reply.results.length === batch.length);
      for (const [i,state] of reply.results.entries()) {
        if (state === 'retry') {
          results.push(state);
          continue;
        }
        requireValid(['saved','duplicate','revoked','redacted','conflict'].includes(state));
        if (state === 'conflict') db.prepare("UPDATE pending SET blocked='conflict' WHERE id=?").run(batch[i].id);
        else db.prepare('DELETE FROM pending WHERE id=?').run(batch[i].id);
        results.push(state);
      }
    }
    return { results, ...db.prepare('SELECT count(*) AS pending,count(blocked) AS conflicts FROM pending').get() };
  } finally { db.close(); }
}

async function route(root, path, action, input) {
  const directory = privatePath(dirname(path), true);
  const config = { ...JSON.parse(readFileSync(privatePath(path),'utf8')), directory };
  const { origin, origins } = config;
  requireValid(Object.hasOwn(origins,origin));
  const checkout = origins[origin];
  requireValid(digest(checkout) && ['client','authority'].includes(config.role));
  requireValid(config.role === 'client' || new Set([config.catalog,config.history,config.outbox]).size === 3);
  if (action === 'hook') {
    // User-level provider hooks also run outside the enrolled repository.
    const { cwd } = JSON.parse(input.frame.toString('utf8'));
    if (typeof cwd !== 'string' || !isAbsolute(cwd) || realpathSync(cwd) !== realpathSync(root)) return;
    requireValid(config.autoGrant === true && providers.includes(input.provider));
  }
  const identity = await run(checkoutIdentity(root));
  requireValid(identity.checkoutId === checkout && directory !== identity.root && !directory.startsWith(identity.root + sep));
  if (action === 'receive') {
    const request = JSON.parse(input.toString('utf8'));
    requireValid(config.role === 'authority' && config.peers.includes(request.origin) && request.origin !== origin);
    return authority(config,request);
  }
  const send = (action,input) => {
    const request = { version: 1, checkout, origin, action, input };
    return config.role === 'authority' ? authority(config,request) : remote(config,request);
  };
  if (action === 'hook') {
    const observation = await run(decodeHook(input.provider,input.frame));
    requireValid(['UserPromptSubmit','Stop'].includes(observation.event));
    const receipt = await deliver(config,send,eventFor(input.provider,observation));
    requireValid(!receipt.conflicts && !receipt.results.includes('retry'));
    return receipt;
  }
  if (action === 'sync') return deliver(config,send);
  requireValid(action === 'search' || action === 'conversation');
  return send(action,input);
}

export const sharedHistory = (root,path,action,input) => Effect.tryPromise({
  try: () => route(root,path,action,input),
  // Provider frames and subprocess errors must never be reflected in hook output.
  catch: () => ({ reason: 'shared-history-unavailable' }),
});
