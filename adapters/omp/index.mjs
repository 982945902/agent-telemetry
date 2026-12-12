import { createHash, randomUUID } from 'node:crypto'
import { createTelemetry } from '../../sdk/typescript/index.mjs'
import { completedTask } from '../receipt.mjs'
import { classify } from './feedback.mjs'

const digest = value => createHash('sha256').update(value).digest('hex')
const elapsed = start => Math.max(0, Math.round(performance.now() - start))
const isToken = value => typeof value === 'string' && /^[a-zA-Z0-9_][a-zA-Z0-9._:-]{0,127}$/.test(value)

// Provider-qualified model IDs can contain slashes. Keep them correlatable without exporting paths.
function identifier(value) {
  if (typeof value !== 'string' || !value) return undefined
  return isToken(value) ? value : 'sha256.' + digest(value)
}

export default function register(api) {
  let client, fingerprint, run, previous
  const closing = new Set()

  function retire() {
    if (!client) return
    const done = client.close()
    client = undefined
    closing.add(done)
    done.finally(() => closing.delete(done))
  }

  function configure(ctx) {
    const model = ctx.model
    const level = api.getThinkingLevel?.()
    const configHash = model?.id ? digest(JSON.stringify([model.provider, model.id, level])) : undefined
    if (!client || fingerprint !== configHash) {
      retire()
      fingerprint = configHash
      const version = api.pi?.VERSION
      client = createTelemetry({ component: 'omp', version: isToken(version) ? version : 'unknown', configHash })
    }
    return identifier(model?.id)
  }

  function finish(status = 'interrupted') {
    previous = undefined
    if (!run) return
    client.event('run.finished', { status, duration_ms: elapsed(run.start) }, run.ids)
    if (status !== 'interrupted') previous = { ids: run.ids, receipts: run.receipts }
    run = undefined
  }

  function sessionStart(_event, ctx) {
    finish()
    configure(ctx)
    client.event('session.started', { host: 'omp' }, { sessionId: identifier(ctx.sessionManager.getSessionId()) })
  }

  api.on('session_start', sessionStart)
  api.on('session_switch', sessionStart)
  api.on('session_tree', () => finish())
  api.on('session_shutdown', async () => {
    finish()
    retire()
    await Promise.all(closing)
  })

  api.on('agent_start', (_event, ctx) => {
    const sessionId = identifier(ctx.sessionManager.getSessionId())
    // OMP re-enters the loop after an automatic continuation or background work.
    if (run?.continuing && run.ids.sessionId === sessionId) {
      run.continuing = false
      return
    }
    finish()
    const model = configure(ctx)
    run = {
      ids: { sessionId, runId: randomUUID() }, start: performance.now(), model,
      tools: new Map(), receipts: new Map(), status: 'ended', continuing: false,
    }
    client.event('run.started', model ? { model } : {}, run.ids)
  })
  api.on('agent_end', event => {
    if (!run) return
    if (event.willContinue) run.continuing = true
    else finish(run.status)
  })

  api.on('tool_result', (event, ctx) => {
    if (!run || event.toolName !== 'todo' || ctx.agent?.kind !== 'main' ||
        !run.ids.sessionId || run.ids.sessionId !== ctx.sessionManager.getSessionId()) return
    const task = completedTask(event, run.ids.sessionId)
    if (!task || run.receipts.get(task.ref) === task.id) return
    run.receipts.set(task.ref, task.id)
    client.event('task.receipt', { receipt_id: task.id }, run.ids)
  })

  api.on('input', (event, ctx) => {
    const target = run ?? previous
    // Consume the previous-run opportunity even on unrelated or RPC input.
    previous = undefined
    if (!target || ctx.agent?.kind !== 'main' || event.source !== 'interactive' ||
        !target.ids.sessionId || target.ids.sessionId !== ctx.sessionManager.getSessionId()) return
    const signal = classify(event.text, target.receipts)
    if (signal) client.event(signal.name, { ...signal.data, phase: run ? 'during' : 'after' }, target.ids)
  })

  api.on('turn_start', ({ turnIndex }) => {
    if (run) run.turn = { index: turnIndex, start: performance.now() }
  })
  api.on('turn_end', ({ turnIndex }) => {
    if (!run) return
    const data = { turn: turnIndex }
    if (run.turn && run.turn.index === turnIndex) data.duration_ms = elapsed(run.turn.start)
    run.turn = undefined
    client.event('turn.finished', data, run.ids)
  })

  api.on('tool_execution_start', event => {
    if (!run) return
    run.tools.set(event.toolCallId, performance.now())
    if (event.toolName === 'task') {
      const tasks = event.args?.tasks
      if (Array.isArray(tasks) && tasks.length) client.event('agent.delegated', { children: tasks.length }, run.ids)
    }
  })
  api.on('tool_execution_end', ({ toolCallId, toolName, isError }) => {
    const start = run?.tools.get(toolCallId)
    if (start === undefined) return
    run.tools.delete(toolCallId)
    if (typeof isError !== 'boolean') return
    const data = { tool: toolName, duration_ms: elapsed(start), ok: !isError }
    if (isToken(toolCallId)) data.call_id = toolCallId
    client.event('tool.executed', data, run.ids)
  })

  api.on('message_end', ({ message }) => {
    if (!run || message.role !== 'assistant') return
    const { stopReason, usage } = message
    run.status = ['error', 'aborted', 'length'].includes(stopReason) ? stopReason : 'ended'
    const data = { model: identifier(message.model) ?? run.model ?? 'unknown' }
    if (stopReason === 'error' || stopReason === 'aborted') data.ok = false
    else if (['stop', 'toolUse', 'length'].includes(stopReason)) data.ok = true
    if (usage?.input !== undefined) data.input_tokens = usage.input
    if (usage?.output !== undefined) data.output_tokens = usage.output
    if (usage?.cacheRead !== undefined) data.cache_read = usage.cacheRead
    if (usage?.cacheWrite !== undefined) data.cache_write = usage.cacheWrite
    client.event('model.request', data, run.ids)
  })
}
