import type { EventMap } from './registry.mjs'
export type { EventMap } from './registry.mjs'
export { SCHEMA_VERSION } from './registry.mjs'
export function parseTraceParent(value: string): { traceId: string; spanId: string } | undefined

export interface TelemetryOptions {
  component: string
  version?: string
  configHash?: string
  endpoint?: string
  /** Maximum queued and in-flight records, 1–1024. Defaults to 128. */
  maxQueue?: number
  /** Deadline per request, 1–10000 ms. Defaults to 250. */
  timeoutMs?: number
  /** Additional attempts for transient errors, 0–3. Defaults to 1. */
  maxRetries?: number
}

export type EventContext = {
  eventId?: string
  runId?: string
  sessionId?: string
  parentRunId?: string
} & ({ traceId: string; spanId?: string } | { traceId?: never; spanId?: never })

type EventArgs = {
  [Name in keyof EventMap]: [name: Name, data: EventMap[Name], context?: EventContext]
}[keyof EventMap] | [name: `experimental.${string}`, data: Record<string, number | boolean>, context?: EventContext]

export interface Telemetry {
  readonly dropped: number
  readonly pending: number
  event(...args: EventArgs): boolean
  flush(): Promise<void>
  close(): Promise<void>
}

export function createTelemetry(options: TelemetryOptions): Telemetry
