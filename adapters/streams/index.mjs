import { execFileSync } from 'node:child_process';
import { get } from 'node:http';
import { homedir } from 'node:os';
import { join } from 'node:path';
import registry from '../../spec/streams.json' with { type: 'json' };
import { closeReceipt } from '../receipt.mjs';

const limit = 100;
const token = value => typeof value === 'string' && /^[a-zA-Z0-9_][a-zA-Z0-9._:-]{0,127}$/.test(value);

function position(value) {
  if (!Number.isSafeInteger(value) || value < 0) throw new Error('Invalid position');
  return value;
}

export function selectors(args) {
  const [source, cursor, project] = args;
  if (!(source === 'intercom' && args.length === 2 ||
        source === 'kata' && args.length === 3 && (project === '*' || token(project)))) throw new Error('Invalid selector');
  if (cursor !== '' && !/^(0|[1-9][0-9]{0,15})$/.test(cursor)) throw new Error('Invalid cursor');
  return { source, after: cursor === '' ? undefined : position(Number(cursor)), project };
}

function page(cursor, reset, rows, convert) {
  if (!Array.isArray(rows) || rows.length > limit || typeof reset !== 'boolean') throw new Error('Invalid page');
  const events = [];
  for (const row of rows) {
    const event = convert(row);
    if (event) events.push(event);
  }
  return { cursor: String(position(cursor)), reset, events };
}

const states = {
  session: ['online', 'offline', 'renamed', 'archived', 'joined', 'left'],
  group: ['created', 'moved', 'added', 'removed', 'members_added', 'members_removed'],
  message: ['send', 'broadcast', 'ask', 'reply', 'late_reply'],
  delivery: ['queued', 'adapter_received', 'host_accepted', 'rejected', 'delivery_unknown', 'expired'],
  ask: ['waiting', 'replied', 'timed_out', 'cancelled'],
};

export async function intercomPage(sdk, after) {
  // Omitting `after` returns the current cursor without replaying the entire log.
  if (after === undefined) after = Math.max(0, position((await sdk.readEvents()).cursor) - limit);
  const result = await sdk.readEvents({ after, limit });
  const sessions = new Map();
  if (result.events.some(e => e.sessionId)) {
    for (const session of await sdk.listSessions()) sessions.set(session.id, session);
  }
  return page(result.cursor, result.reset, result.events, row => {
    const name = `intercom.${row.type}`;
    if (!Object.hasOwn(registry, name)) return;
    const session = sessions.get(row.sessionId);
    const data = { state: states[row.type].includes(row.state) ? row.state : 'unknown' };
    if (['omp', 'agy', 'alma', 'codex', 'service'].includes(session?.adapterKind)) data.adapter_kind = session.adapterKind;
    if (registry[name].optional.message_id && token(row.messageId)) data.message_id = row.messageId;
    if (registry[name].optional.delivery_id && token(row.deliveryId)) data.delivery_id = row.deliveryId;
    const event = {
      source: 'intercom', name, id: `${position(row.cursor)}:${position(row.timestamp)}`,
      at: new Date(row.timestamp).toISOString(), data,
    };
    if (token(session?.nativeSessionId)) event.session_id = session.nativeSessionId;
    else if (token(row.sessionId)) event.session_id = row.sessionId;
    return event;
  });
}

// `locate` never starts a daemon. Use only the local public API and never follow redirects.
function kataReader() {
  const { kind, network, address } = JSON.parse(execFileSync('kata', ['daemon', 'locate', '--json'], {
    stdio: ['ignore', 'pipe', 'ignore'], timeout: 2000, maxBuffer: 16384,
  }));
  if (kind !== 'local') throw new Error('Local daemon required');
  let connection;
  if (network === 'unix' && address.startsWith('unix:///')) {
    connection = { socketPath: address.slice('unix://'.length) };
  } else {
    const match = /^(127\.0\.0\.1|\[::1\]):([1-9][0-9]{0,4})$/.exec(address);
    if (network !== 'tcp' || !match) throw new Error('Invalid endpoint');
    connection = { hostname: match[1] === '[::1]' ? '::1' : match[1], port: Number(match[2]) };
  }
  return async path => {
    const response = await new Promise((resolve, reject) => {
      get({ ...connection, agent: false, path: `/api/v1/${path}` }, resolve).on('error', reject);
    });
    if (response.statusCode !== 200) {
      response.destroy();
      throw new Error('Kata unavailable');
    }
    const chunks = [];
    let size = 0;
    for await (const chunk of response) {
      size += chunk.length;
      if (size > 8 * 1024 * 1024) throw new Error('Oversized page');
      chunks.push(chunk);
    }
    return JSON.parse(Buffer.concat(chunks, size).toString());
  };
}

function kataEvent(row) {
  const name = `kata.${row.type}`;
  if (!Object.hasOwn(registry, name) || !token(row.event_uid) || !token(row.issue_uid)) return;
  const data = { issue_uid: row.issue_uid };
  const event = { source: 'kata', name, id: row.event_uid, at: new Date(row.created_at).toISOString(), data };
  if (row.type === 'issue.closed') {
    const { transcript, evidence, reason } = row.payload ?? {};
    if (token(transcript?.session_id)) event.session_id = transcript.session_id;
    if (reason === 'done' && transcript?.agent === 'omp' && event.session_id) {
      const id = closeReceipt(event.session_id, `${row.project_name}#${row.issue_short_id}`, row.payload.message);
      if (id) data.receipt_id = id;
    }
    if (['done', 'wontfix', 'duplicate', 'superseded', 'audit-no-change'].includes(reason)) data.reason = reason;
    data.evidence_count = Array.isArray(evidence) ? evidence.length : 0;
    data.test_count = 0;
    data.commit_count = 0;
    for (let i = 0; i < data.evidence_count; i++) {
      if (evidence[i]?.type === 'test') data.test_count++;
      if (evidence[i]?.type === 'commit') data.commit_count++;
    }
  }
  return event;
}

export async function kataPage(read, after, project) {
  let endpoint = 'events';
  let snapshot = 'ui/snapshot?limit=1';
  if (project !== '*') {
    const selected = (await read('projects')).projects.find(p => p.active && p.name === project);
    if (!selected || !token(selected.uid)) throw new Error('Unknown project');
    endpoint = `projects/${position(selected.id)}/events`;
    snapshot += `&project_uid=${encodeURIComponent(selected.uid)}`;
  }
  // Event IDs are global. The snapshot supplies the durable high-water mark even for quiet projects.
  const head = position((await read(snapshot)).cursor);
  const rewind = after !== undefined && after > head;
  if (after === undefined || rewind) after = Math.max(0, head - limit);
  const result = await read(`${endpoint}?after_id=${after}&limit=${limit}`);
  if (result.reset_required) return page(result.reset_after_id ?? result.next_after_id, true, [], kataEvent);
  return page(result.next_after_id, rewind || result.reset_required, result.events, kataEvent);
}

async function main() {
  const { source, after, project } = selectors(process.argv.slice(2));
  if (source === 'kata') return kataPage(kataReader(), after, project);
  const { createLocalControlSdk } = await import(join(homedir(), '.local/lib/agent-intercom-v2/dist/packages/sdk/node.js'));
  return intercomPage(createLocalControlSdk(), after);
}

if (import.meta.main ?? process.argv[1] === import.meta.filename) {
  const deadline = setTimeout(() => process.exit(1), 5000).unref();
  try {
    const result = await main();
    process.stdout.write(JSON.stringify(result) + '\n');
  } catch {
    process.exitCode = 1;
  } finally {
    clearTimeout(deadline);
  }
}
