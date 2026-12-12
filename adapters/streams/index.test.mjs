import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { intercomPage, kataPage, selectors } from './index.mjs';

const at = '2026-01-01T00:00:00.000Z';
const timestamp = Date.parse(at);

test('selectors distinguish bootstrap from zero and reject unsafe cursors or projects', () => {
  assert.equal(selectors(['intercom', '']).after, undefined);
  assert.equal(selectors(['kata', '0', '*']).after, 0);
  assert.equal(selectors(['kata', '123', 'a-b']).after, 123);
  for (const args of [[], ['kata', ''], ['intercom', '', 'extra'], ['other', ''],
    ...['', '--all', '../foo', 'a*', 'a b', 'a\n'].map(p => ['kata', '', p]),
    ...['-1', '00', '1.2', '3e5', '9007199254740992'].map(n => ['intercom', n])]) {
    assert.throws(() => selectors(args));
  }
  const result = spawnSync(process.execPath, [fileURLToPath(new URL('./index.mjs', import.meta.url)), 'kata', '', 'private input']);
  assert.equal(result.status, 1);
  assert.equal(result.stdout.length + result.stderr.length, 0);
});

test('Intercom starts near the head, correlates native sessions and strips free-form fields', async () => {
  const sdk = {
    async readEvents(input) {
      if (!input) return { cursor: 305 };
      assert.deepEqual(input, { after: 205, limit: 100 });
      return { cursor: 305, reset: false, events: [
        { type: 'delivery', cursor: 206, timestamp, sessionId: 'peer', messageId: 'msg', deliveryId: 'del',
          source: 'private', detail: 'private', state: 'host_accepted' },
        { type: 'session', cursor: 207, timestamp, sessionId: 'archived', state: 'private' },
        { type: 'unknown', cursor: 305, timestamp },
      ] };
    },
    async listSessions() { return [{ id: 'peer', nativeSessionId: 'native', adapterKind: 'omp', name: 'private' }]; },
  };
  assert.deepEqual(await intercomPage(sdk), { cursor: '305', reset: false, events: [
    { source: 'intercom', id: `206:${timestamp}`, at, name: 'intercom.delivery', session_id: 'native',
      data: { state: 'host_accepted', message_id: 'msg', delivery_id: 'del', adapter_kind: 'omp' } },
    { source: 'intercom', id: `207:${timestamp}`, at, name: 'intercom.session', session_id: 'archived', data: { state: 'unknown' } },
  ] });
});

test('Intercom propagates daemon resets and fails closed on oversized pages', async () => {
  const result = { cursor: 3, reset: true, events: [] };
  const sdk = { readEvents: async () => result };
  assert.deepEqual(await intercomPage(sdk, 999), { cursor: '3', reset: true, events: [] });
  result.events = Array(101).fill({});
  await assert.rejects(intercomPage(sdk, 0));
});

test('Kata scopes the recent window and extracts close counts without evidence text', async () => {
  const response = {
    projects: { projects: [{ active: true, name: 'demo', id: 42, uid: 'pid' }] },
    'ui/snapshot?limit=1&project_uid=pid': { cursor: 543 },
    'projects/42/events?after_id=443&limit=100': { reset_required: false, next_after_id: 543, events: [
      { type: 'issue.closed', event_uid: 'uid', issue_uid: 'issue', created_at: at, actor: 'private', payload: {
        reason: 'done', message: 'private', transcript: { session_id: 'native', path: 'private' },
        evidence: [{ type: 'test', command: 'private' }, { type: 'commit', sha: 'private' }, { type: 'attachment' }],
      } },
      { type: 'issue.unknown', payload: 'private' },
    ] },
  };
  const read = async path => response[path];
  await assert.rejects(kataPage(read, 0, 'other'));
  const initial = await kataPage(read, undefined, 'demo');
  assert.deepEqual(initial, { cursor: '543', reset: false, events: [
    { source: 'kata', id: 'uid', at, name: 'kata.issue.closed', session_id: 'native',
      data: { issue_uid: 'issue', reason: 'done', evidence_count: 3, test_count: 1, commit_count: 1 } },
  ] });
  assert.deepEqual(await kataPage(read, 999, 'demo'), { ...initial, reset: true });
});

test('literal * reads the global endpoint and honors the explicit purge reset cursor', async () => {
  const read = async path => {
    if (path === 'ui/snapshot?limit=1') return { cursor: 800 };
    assert.equal(path, 'events?after_id=4&limit=100');
    return { reset_required: true, reset_after_id: 500, next_after_id: 4, events: [] };
  };
  assert.deepEqual(await kataPage(read, 4, '*'), { cursor: '500', reset: true, events: [] });
});
