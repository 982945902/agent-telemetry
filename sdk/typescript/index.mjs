import { randomUUID } from 'node:crypto'
import { request } from 'node:http'
import { setTimeout as delay } from 'node:timers/promises'
import { EVENTS, SCHEMA_VERSION } from './registry.mjs'

export { SCHEMA_VERSION }
export { parseTraceParent } from './traceparent.mjs'

const defaultEndpoint = 'http://127.0.0.1:17321/v1/logs'
const scope = { name: 'agent-telemetry.typescript', version: '1.1.0' }
const token = value => typeof value === 'string' && /^[a-zA-Z0-9_][a-zA-Z0-9._:-]{0,127}$/.test(value)
const stringAttr = (key, stringValue) => ({ key, value: { stringValue } })
const inRange = (n, min, max) => Number.isInteger(n) && n >= min && n <= max
const object = value => value !== null && typeof value === 'object' && !Array.isArray(value)

function target(endpoint) {
  // Check the literal authority before URL normalization can turn e.g. 127.1 into loopback.
  if (typeof endpoint !== 'string') return
  const match = /^http:\/\/(127\.0\.0\.1|\[::1\])(?::(\d{1,5}))?(\/[!-~]*)?$/.exec(endpoint)
  if (!match || /[\\?#]/.test(endpoint)) return
  const port = Number(match[2] ?? 80)
  if (inRange(port, 1, 65535)) {
    return { hostname: match[1] === '[::1]' ? '::1' : match[1], port, path: match[3] ?? '/' }
  }
}

function encode(type, value) {
  switch (type) {
    case 'token': return token(value) && { stringValue: value }
    case 'bool': return typeof value === 'boolean' && { boolValue: value }
    case 'count': return Number.isSafeInteger(value) && value >= 0 && { intValue: String(value) }
    case 'number': return Number.isFinite(value) && value >= 0 && { doubleValue: value }
  }
}

function record(eventName, data, context) {
  if (typeof eventName !== 'string' || eventName.length > 96 || !object(data) || !object(context)) return
  const spec = Object.hasOwn(EVENTS, eventName) && EVENTS[eventName]
  if (!spec && !/^experimental\.[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$/.test(eventName)) return
  const keys = Reflect.ownKeys(data)
  if (keys.length > 32 || (spec && Object.keys(spec.required).some(k => !keys.includes(k)))) return
  const attributes = [stringAttr('agent.schema.version', SCHEMA_VERSION)]
  for (const k of keys) {
    if (typeof k !== 'string' || !/^[a-z][a-z0-9_]{0,62}$/.test(k)) return
    const raw = Object.getOwnPropertyDescriptor(data, k)?.value
    const type = spec ? spec.required[k] ?? spec.optional[k] : typeof raw === 'boolean' ? 'bool' : 'number'
    const value = encode(type, raw)
    if (!value) return
    attributes.push({ key: 'agent.data.' + k, value })
  }

  const { eventId = randomUUID(), runId, sessionId, parentRunId, traceId, spanId } = context
  if (!token(eventId)) return
  attributes.push(stringAttr('agent.event.id', eventId))
  for (const [key, id] of [['run', runId], ['session', sessionId], ['parent_run', parentRunId]]) {
    if (id === undefined) continue
    if (!token(id)) return
    attributes.push(stringAttr(`agent.${key}.id`, id))
  }
  if (traceId !== undefined && (typeof traceId !== 'string' || !/^(?!0{32})[0-9a-f]{32}$/.test(traceId))) return
  if (spanId !== undefined && (!traceId || typeof spanId !== 'string' || !/^(?!0{16})[0-9a-f]{16}$/.test(spanId))) return
  return { eventName, timeUnixNano: Date.now() + '000000', attributes, traceId, spanId }
}

function post(address, body, timeoutMs) {
  return new Promise(resolve => {
    const req = request({
      ...address, method: 'POST', agent: false,
      headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(body) },
    }, res => {
      res.destroy()
      finish(res.statusCode)
    })
    // Absolute deadline, including connect time. No redirect handling or proxy agent.
    const timer = setTimeout(() => { req.destroy(); finish(0) }, timeoutMs)
    function finish(status) {
      clearTimeout(timer)
      resolve(status)
    }
    req.on('error', () => finish(0))
    req.end(body)
  })
}

async function deliver(address, body, timeoutMs, maxRetries) {
  for (let attempt = 0; ; attempt++) {
    const status = await post(address, body, timeoutMs)
    if (status === 200) return true
    if (attempt >= maxRetries || ![0, 429, 502, 503, 504].includes(status)) return false
    await delay(25 * (2 ** attempt))
  }
}

export function createTelemetry({
  component, version = 'unknown', configHash,
  endpoint = process.env.AGENT_TELEMETRY_ENDPOINT ?? defaultEndpoint,
  maxQueue = 128, timeoutMs = 250, maxRetries = 1,
} = {}) {
  const address = target(endpoint)
  const enabled = address && token(component) && token(version) && (configHash === undefined || token(configHash)) &&
    inRange(maxQueue, 1, 1024) && inRange(timeoutMs, 1, 10000) && inRange(maxRetries, 0, 3)
  const attributes = [
    stringAttr('service.name', component), stringAttr('service.version', version),
    stringAttr('service.instance.id', randomUUID()),
  ]
  if (configHash !== undefined) attributes.push(stringAttr('agent.config.hash', configHash))

  const queue = []
  let closed = false, pending = 0, settled = 0, dropped = 0
  let inFlight

  async function sendBatch() {
    const logRecords = queue.splice(0, 32)
    try {
      const body = JSON.stringify({ resourceLogs: [{ resource: { attributes }, scopeLogs: [{ scope, logRecords }] }] })
      if (!await deliver(address, body, timeoutMs, maxRetries)) dropped += logRecords.length
    } catch {
      // Transport errors must not escape into the instrumented process.
      dropped += logRecords.length
    }
    pending -= logRecords.length
    settled += logRecords.length
    inFlight = queue.length ? Promise.resolve().then(sendBatch) : undefined
  }

  function event(name, data, context = {}) {
    if (enabled && !closed && pending < maxQueue) {
      let item
      try {
        item = record(name, data, context)
      } catch {
        // Untrusted objects can throw on inspection. Never log their contents.
      }
      if (item) {
        queue.push(item)
        pending++
        inFlight ??= Promise.resolve().then(sendBatch)
        return true
      }
    }
    dropped++
    return false
  }

  async function flush() {
    // Concurrent producers cannot keep a flush waiting for later records.
    const through = settled + pending
    while (settled < through) await inFlight
  }

  return {
    event, flush,
    close() { closed = true; return flush() },
    get dropped() { return dropped },
    get pending() { return pending },
  }
}
