import test from 'node:test'
import assert from 'node:assert/strict'
import { createServer } from 'node:http'
import { once } from 'node:events'
import { createTelemetry, SCHEMA_VERSION } from './index.mjs'

async function receiver(t, respond = res => res.end('{}')) {
  const requests = []
  const server = createServer(async (req, res) => {
    let body = ''
    for await (const chunk of req) body += chunk
    requests.push({ method: req.method, path: req.url, type: req.headers['content-type'], body })
    respond(res, requests.length)
  })
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  t.after(() => { server.close(); server.closeAllConnections() })
  return { endpoint: `http://127.0.0.1:${server.address().port}/v1/logs`, requests }
}

const attrs = attributes => Object.fromEntries(attributes.map(({ key, value }) => [key, value]))
const tool = { tool: 'read', duration_ms: 12, ok: true }

test('flush preserves typed data, correlation and caller snapshots across batches', async t => {
  const { endpoint, requests } = await receiver(t)
  const client = createTelemetry({ component: 'test', configHash: 'abc', version: '1.2.3', endpoint })
  const data = { ...tool }
  const context = { eventId: 'event-1', runId: 'r', parentRunId: 'p', sessionId: 's', traceId: 'a'.repeat(32), spanId: 'b'.repeat(16) }
  assert.ok(client.event('tool.executed', data, context))
  data.tool = 'changed'
  context.runId = 'changed'
  assert.ok(client.event('experimental.cost', { amount: 0.25, cached: false }))
  for (let i = 0; i < 32; i++) assert.ok(client.event('turn.finished', { turn: i }))
  await client.flush()
  assert.equal(client.pending, 0)
  assert.ok(client.event('run.started', {}))
  await Promise.all([client.close(), client.close()])
  assert.equal(client.dropped, 0)
  assert.equal(requests[0].method, 'POST')
  assert.equal(requests[0].path, '/v1/logs')
  assert.equal(requests[0].type, 'application/json')
  const logs = requests.map(r => JSON.parse(r.body).resourceLogs[0])
  const resource = attrs(logs[0].resource.attributes)
  assert.deepEqual(resource['service.name'], { stringValue: 'test' })
  assert.deepEqual(resource['service.version'], { stringValue: '1.2.3' })
  assert.deepEqual(resource['agent.config.hash'], { stringValue: 'abc' })
  assert.match(resource['service.instance.id'].stringValue, /^[a-f0-9-]{36}$/)
  assert.deepEqual(attrs(logs.at(-1).resource.attributes), resource)
  assert.deepEqual(logs[0].scopeLogs[0].scope, { name: 'agent-telemetry.typescript', version: '1.1.0' })
  const records = logs.flatMap(log => log.scopeLogs[0].logRecords)
  assert.equal(records.length, 35)
  assert.equal(new Set(records.map(r => attrs(r.attributes)['agent.event.id'].stringValue)).size, 35)
  const first = records[0]
  assert.equal(first.eventName, 'tool.executed')
  assert.match(first.timeUnixNano, /^\d{19}$/)
  assert.equal(first.traceId, context.traceId)
  assert.equal(first.spanId, context.spanId)
  assert.deepEqual(attrs(first.attributes), {
    'agent.event.id': { stringValue: 'event-1' }, 'agent.schema.version': { stringValue: SCHEMA_VERSION },
    'agent.run.id': { stringValue: 'r' }, 'agent.parent_run.id': { stringValue: 'p' },
    'agent.session.id': { stringValue: 's' }, 'agent.data.tool': { stringValue: 'read' },
    'agent.data.duration_ms': { intValue: '12' }, 'agent.data.ok': { boolValue: true },
  })
  assert.deepEqual(attrs(records[1].attributes)['agent.data.amount'], { doubleValue: 0.25 })
  assert.deepEqual(attrs(records[1].attributes)['agent.data.cached'], { boolValue: false })
})

test('invalid records and resources stay off the wire, including accessor properties', async t => {
  const { endpoint, requests } = await receiver(t)
  const client = createTelemetry({ component: 'test', endpoint })
  let accessed = false
  const invalid = [
    ['unknown.name', {}], ['experimental.', {}], ['experimental.a', { text: 'secret' }],
    ['experimental.a', { 'bad-key': false }], ['experimental.a', { size: Infinity }],
    ['experimental.a', Object.fromEntries(Array.from({ length: 33 }, (_, n) => [`a${n}`, n]))],
    ['run.started', { prompt: 'secret' }], ['run.started', { constructor: 0 }],
    ['tool.executed', { ...tool, get tool() { accessed = true; return 'secret' } }],
    ['tool.executed', { ...tool, tool: '/private/path' }], ['tool.executed', { ...tool, ok: 1 }],
    ['turn.finished', {}], ['turn.finished', { turn: -1 }], ['turn.finished', { turn: 0.5 }],
    ['turn.finished', { turn: 2 ** 53 }], ['turn.finished', Object.create({ turn: 1 })],
    ...[{ traceId: '0'.repeat(32) }, { traceId: 'A'.repeat(32) }, { spanId: 'a'.repeat(16) },
      { traceId: 'a'.repeat(32), spanId: '0'.repeat(16) }, { eventId: '' }, { sessionId: '/x' },
      { runId: 'x'.repeat(129) }].map(ctx => ['run.started', {}, ctx]),
  ]
  for (const args of invalid) assert.equal(client.event(...args), false)
  assert.equal(client.dropped, invalid.length)
  assert.equal(accessed, false)
  for (const options of [{ component: 'secret text' }, { version: '/secret' }, { configHash: 'x y' }]) {
    const other = createTelemetry({ component: 'test', endpoint, ...options })
    assert.equal(other.event('run.started', {}), false)
    await other.close()
  }
  await client.close()
  assert.equal(requests.length, 0)
})

test('literal loopback only, redirects and permanent errors are never retried', async t => {
  const { endpoint, requests } = await receiver(t, (res, count) => {
    res.writeHead(count === 1 ? 307 : 400, { Location: endpoint }).end()
  })
  for (const host of ['localhost', '127.1', '2130706433', '::1', '127.0.0.1@example.org', 'example.org', '127.0.0.1.example.org']) {
    const client = createTelemetry({ component: 'test', endpoint: endpoint.replace('127.0.0.1', host) })
    assert.equal(client.event('run.started', {}), false)
    await client.close()
  }
  const client = createTelemetry({ component: 'test', endpoint })
  for (let i = 0; i < 2; i++) {
    client.event('run.started', {})
    await client.flush()
  }
  await client.close()
  assert.equal(requests.length, 2)
  assert.equal(client.dropped, 2)
})

test('connection loss and transient status reuse one event ID and payload', async t => {
  const { endpoint, requests } = await receiver(t, (res, n) => {
    if (n === 1) res.destroy()
    else res.writeHead(n === 2 ? 503 : 200).end('{}')
  })
  const client = createTelemetry({ component: 'test', endpoint, maxRetries: 2 })
  assert.ok(client.event('run.started', {}))
  await client.close()
  assert.equal(client.dropped, 0)
  assert.equal(requests.length, 3)
  assert.equal(new Set(requests.map(r => r.body)).size, 1)
})

test('slow collector, retries, queue pressure and shutdown are bounded', { timeout: 3000 }, async t => {
  const { endpoint, requests } = await receiver(t, () => {})
  const client = createTelemetry({ component: 'test', endpoint, timeoutMs: 100, maxQueue: 1, maxRetries: 1 })
  assert.ok(client.event('run.started', {}))
  await Promise.resolve()
  assert.equal(client.event('run.started', {}), false)
  const closing = client.close()
  assert.equal(client.event('run.started', {}), false)
  await closing
  assert.equal(client.pending, 0)
  assert.equal(client.dropped, 3)
  assert.equal(requests.length, 2)
})
