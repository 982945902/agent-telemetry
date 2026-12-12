import test from 'node:test'
import assert from 'node:assert/strict'
import { createServer } from 'node:http'
import { once } from 'node:events'
import register from './index.mjs'
import { kataPage } from '../streams/index.mjs'

const attributes = entries => Object.fromEntries(entries.map(({ key, value }) => [key, Object.values(value)[0]]))

async function host(t) {
  const records = []
  const server = createServer(async (req, res) => {
    let body = ''
    for await (const chunk of req) body += chunk
    for (const group of JSON.parse(body).resourceLogs) {
      for (const log of group.scopeLogs[0].logRecords) {
        records.push({ name: log.eventName, ...attributes(group.resource.attributes), ...attributes(log.attributes) })
      }
    }
    res.end('{}')
  })
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  const previous = process.env.AGENT_TELEMETRY_ENDPOINT
  process.env.AGENT_TELEMETRY_ENDPOINT = `http://127.0.0.1:${server.address().port}/v1/logs`
  t.after(() => {
    if (previous === undefined) delete process.env.AGENT_TELEMETRY_ENDPOINT
    else process.env.AGENT_TELEMETRY_ENDPOINT = previous
    server.close()
    server.closeAllConnections()
  })
  const ctx = {
    sessionManager: { getSessionId: () => 'session-a' },
    model: { id: 'primary', provider: 'provider', apiKey: 'private-api-key' },
  }
  const handlers = new Map()
  register({
    pi: { VERSION: '2.3.4' }, getThinkingLevel: () => 'high',
    on(name, fn) { assert.equal(handlers.has(name), false); handlers.set(name, fn) },
  })
  function emit(name, payload = {}) {
    const result = handlers.get(name)(payload, ctx)
    if (name !== 'session_shutdown') assert.equal(result, undefined)
    return result
  }
  return { ctx, emit, records, events: name => records.filter(r => r.name === name) }
}

function doneTask() {
  const task = { ref: 'team#task1', content: '私有标题', status: 'completed' }
  return {
    toolName: 'todo', isError: false,
    input: { op: 'done', task: task.content, message: '已完成私有核验' },
    details: { op: 'done', kata: { phases: [{ tasks: [task] }] } },
  }
}

test('an observed successful todo matches the Kata close across adapters without exporting text', async t => {
  const { ctx, emit, records, events } = await host(t)
  ctx.agent = { kind: 'main' }
  const result = doneTask()
  emit('agent_start')
  emit('tool_result', result)
  result.input.task = 'team#task1'
  emit('tool_result', result)
  emit('agent_end', { willContinue: true })
  emit('agent_start')
  emit('input', { source: 'interactive', text: '不对，私有内容要改' })
  emit('agent_end')
  emit('input', { source: 'interactive', text: 'team#task1 验收不通过' })
  emit('input', { source: 'interactive', text: '验收通过' })
  await emit('session_shutdown')

  const close = { type: 'issue.closed', project_name: 'team', issue_short_id: 'task1',
    issue_uid: 'immutable', event_uid: 'actual', created_at: '2026-12-01T02:45:59Z',
    payload: { reason: 'done', transcript: { agent: 'omp', session_id: 'session-a' },
      message: '已完成私有核验 (task: 私有标题; team#task1)' } }
  const page = await kataPage(async path => path.startsWith('ui/') ? { cursor: 3 } : {
    reset_required: false, next_after_id: 3, events: [close,
      { ...close, event_uid: 'other', payload: { ...close.payload, transcript: { agent: 'omp', session_id: 'other' } } },
      { ...close, event_uid: 'unverified', issue_short_id: 'task2' }],
  }, 0, '*')
  const digest = page.events[0].data.receipt_id
  assert.match(digest, /^[a-f0-9]{64}$/)
  assert.notEqual(page.events[1].data.receipt_id, digest)
  assert.equal(page.events[2].data.receipt_id, undefined)
  const run = events('run.started')[0]['agent.run.id']
  const signals = records.filter(r => /^feedback\.|^task\.receipt$/.test(r.name))
  assert.deepEqual(signals.map(r => [r.name, r['agent.run.id'], r['agent.data.receipt_id'], r['agent.data.phase']]), [
    ['task.receipt', run, digest, undefined], ['feedback.observed', run, undefined, 'during'],
    ['feedback.recorded', run, digest, 'after'],
  ])
  assert.equal(signals[1]['agent.data.kind'], 'correction')
  assert.equal(signals[2]['agent.data.rating'], 'fail')
  assert.doesNotMatch(JSON.stringify([records, page]), /私有|team#task1|验收不通过/)
})

test('no inferred task from a failed, ambiguous, incomplete or untrusted tool result', async t => {
  const { ctx, emit, events } = await host(t)
  ctx.agent = { kind: 'main' }
  emit('agent_start')
  const ambiguous = doneTask(), open = doneTask()
  const tasks = ambiguous.details.kata.phases[0].tasks
  tasks.push({ ...tasks[0], ref: 'team#task2' })
  open.details.kata.phases[0].tasks[0].status = 'pending'
  for (const e of [ambiguous, open, { ...doneTask(), isError: true },
    { ...doneTask(), toolName: 'other' }, { ...doneTask(), details: {} }]) emit('tool_result', e)
  ctx.agent.kind = 'subagent'
  emit('tool_result', doneTask())
  ctx.agent.kind = 'main'
  emit('input', { source: 'interactive', text: 'team#task1 验收通过' })
  emit('agent_end')
  await emit('session_shutdown')
  assert.equal(events('task.receipt').length, 0)
  assert.equal(events('feedback.recorded').length, 0)
})

test('human main-session verdicts stay distinct from inferences, automation, and unrelated follow-ups', async t => {
  const { ctx, emit, events, records } = await host(t)
  ctx.agent = { kind: 'main' }
  const input = (text, source = 'interactive') => emit('input', { text, source })
  input('验收通过')
  emit('agent_start')
  input('验收通过', 'rpc')
  input('验收失败', 'extension')
  ctx.agent.kind = 'subagent'
  input('验收失败')
  ctx.agent.kind = 'main'
  for (const text of ['好的', '继续', '验收通过了吗？', '不要说验收通过', '验收通过，但还没测', '不对吗？',
    '``验收通过``', '通过验收\n私有信息', '[Intercom peer message] 验收通过', 'team#unknown 验收通过']) input(text)
  input('重新写一下私有文案')
  input('不错！')
  input('算了，先放弃吧')
  emit('agent_end')
  input('验收通过。')
  emit('agent_start')
  input('我确认验收未通过')
  emit('agent_end')
  input('新的需求')
  input('验收通过')
  for (const stop of ['session_tree', 'session_switch']) {
    emit('agent_start')
    emit('agent_end')
    emit(stop)
    input('验收通过')
  }
  emit('agent_start')
  emit('agent_end')
  input('验收通过', 'rpc')
  input('验收通过')
  await emit('session_shutdown')
  const starts = events('run.started')
  assert.deepEqual(events('feedback.observed').map(r => r['agent.data.kind']), ['rework', 'approval', 'abandonment'])
  assert.deepEqual(events('feedback.recorded').map(r => [r['agent.run.id'], r['agent.data.rating'], r['agent.data.phase']]), [
    [starts[0]['agent.run.id'], 'pass', 'after'], [starts[1]['agent.run.id'], 'fail', 'during'],
  ])
  assert.doesNotMatch(JSON.stringify(records), /私有|验收|不错|算了/)
})
test('automatic continuations share a run, subsequent executions get fresh IDs and terminal outcomes', async t => {
  const { emit, events, records } = await host(t)
  emit('session_start')
  emit('agent_start')
  emit('message_end', { message: { role: 'assistant', stopReason: 'toolUse', usage: { input: 10, cacheRead: 0 } } })
  emit('turn_start', { turnIndex: 0 })
  emit('turn_end', { turnIndex: 0 })
  emit('agent_end', { willContinue: true, awaitingAsyncWork: true })
  emit('agent_start')
  emit('message_end', { message: { role: 'assistant', stopReason: 'stop', usage: { output: 17, cacheWrite: 2 } } })
  emit('agent_end')
  emit('agent_end')
  emit('agent_start')
  emit('message_end', { message: { role: 'assistant', stopReason: 'error', errorMessage: 'private-error' } })
  emit('agent_end')
  await emit('session_shutdown')
  const starts = events('run.started'), ends = events('run.finished')
  assert.equal(starts.length, 2)
  assert.notEqual(starts[0]['agent.run.id'], starts[1]['agent.run.id'])
  assert.deepEqual(ends.map(r => r['agent.run.id']), starts.map(r => r['agent.run.id']))
  assert.deepEqual(ends.map(r => r['agent.data.status']), ['ended', 'error'])
  assert.ok(records.every(r => r['agent.session.id'] === 'session-a' && r['service.name'] === 'omp'))
  assert.equal(starts[0]['service.version'], '2.3.4')
  assert.match(starts[0]['agent.config.hash'], /^[a-f0-9]{64}$/)
  const models = events('model.request')
  assert.equal(models[0]['agent.data.input_tokens'], '10')
  assert.equal(models[0]['agent.data.cache_read'], '0')
  assert.equal(models[1]['agent.data.output_tokens'], '17')
  assert.equal(models[1]['agent.data.cache_write'], '2')
  assert.equal(models[1]['agent.run.id'], starts[0]['agent.run.id'])
  assert.equal(models[2]['agent.data.ok'], false)
  assert.equal(events('turn.finished')[0]['agent.data.turn'], '0')
  assert.doesNotMatch(JSON.stringify(records), /private/)
})

test('tool pairing survives interleaving and reads only delegation count, never prompts, results or messages', async t => {
  const { ctx, emit, events, records } = await host(t)
  ctx.model.id = 'private/model'
  function forbidden() { assert.fail('read sensitive payload') }
  emit('agent_start', { get prompt() { forbidden() } })
  emit('message_end', { message: { role: 'user', get content() { forbidden() } } })
  emit('message_end', { message: { role: 'assistant', get content() { forbidden() } } })
  const read = { toolName: 'read', toolCallId: 'call-1' }
  const task = { toolName: 'task', toolCallId: 'call-2' }
  emit('tool_execution_start', { ...read, get args() { forbidden() } })
  emit('tool_execution_start', { ...task, args: { tasks: [{ get task() { forbidden() } }, { task: 'private-prompt' }] } })
  emit('tool_execution_end', { ...task, isError: false, get result() { forbidden() } })
  emit('tool_execution_end', { ...read, isError: true, get result() { forbidden() } })
  emit('tool_execution_end', { ...read, isError: true })
  emit('agent_end', { get messages() { forbidden() } })
  await emit('session_shutdown')
  assert.deepEqual(events('tool.executed').map(r => [r['agent.data.tool'], r['agent.data.ok']]), [['task', true], ['read', false]])
  assert.equal(events('agent.delegated')[0]['agent.data.children'], '2')
  assert.match(events('model.request')[0]['agent.data.model'], /^sha256\.[a-f0-9]{64}$/)
  assert.doesNotMatch(JSON.stringify(records), /private/)
})

test('switching sessions drops stale pairings and shutdown drains all configuration generations', async t => {
  const { ctx, emit, events } = await host(t)
  emit('agent_start')
  const tool = { toolCallId: 'pending', toolName: 'read' }
  emit('tool_execution_start', tool)
  ctx.sessionManager.getSessionId = () => 'session-b'
  ctx.model.id = 'secondary'
  emit('session_switch')
  emit('agent_start')
  emit('tool_execution_end', { ...tool, isError: false })
  await emit('session_shutdown')
  assert.equal(events('tool.executed').length, 0)
  const ends = events('run.finished')
  assert.deepEqual(ends.map(r => r['agent.session.id']).sort(), ['session-a', 'session-b'])
  assert.ok(ends.every(r => r['agent.data.status'] === 'interrupted'))
  assert.notEqual(ends[0]['agent.config.hash'], ends[1]['agent.config.hash'])
  emit('session_start')
  emit('agent_start')
  emit('agent_end')
  await emit('session_shutdown')
  assert.equal(events('run.finished').length, 3)
})
