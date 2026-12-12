// Correlate a log with an incoming span, without creating spans or forwarding tracestate.
export function parseTraceParent(value) {
  if (typeof value !== 'string') return
  const match = /^(?!ff)([0-9a-f]{2})-((?!0{32})[0-9a-f]{32})-((?!0{16})[0-9a-f]{16})-[0-9a-f]{2}(-[!-+\--~]+)?$/.exec(value)
  if (!match || (match[1] === '00' && match[4])) return
  return { traceId: match[2], spanId: match[3] }
}
