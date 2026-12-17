import type { OrderStatus, OrderView, PlaceOrder } from './types'

export const STATUS_LABEL: Record<OrderStatus, string> = {
  placed: 'Placed',
  retrying: 'Retrying',
  confirmed: 'Confirmed',
  rejected: 'Rejected',
  dead_lettered: 'In DLQ',
}

/** "in 3s", "now", "4s ago": times come from the server clock, not the browser's. */
export function relative(ts: number | null, serverNow: number): string {
  if (!ts) return ''
  const diff = Math.round(ts - serverNow)
  if (Math.abs(diff) < 1) return 'now'
  if (diff > 0) return `in ${diff}s`
  const ago = -diff
  if (ago < 60) return `${ago}s ago`
  if (ago < 3600) return `${Math.floor(ago / 60)}m ago`
  return `${Math.floor(ago / 3600)}h ago`
}

/** One line on what happened to the order, for the table. */
export function describe(o: OrderView, serverNow: number): string {
  switch (o.status) {
    case 'placed':
      return o.detail ?? 'Waiting for the worker'
    case 'retrying':
      return `Attempt ${o.attempt} failed. Next try ${relative(o.retry_at, serverNow)}`
    case 'dead_lettered':
      return o.detail ?? 'Dead-lettered'
    default:
      return o.detail ?? ''
  }
}

export interface Scenario {
  id: string
  label: string
  hint: string
  patch: Partial<PlaceOrder>
}

/** Preset buttons, each one shows a different path through the pipeline. */
export const SCENARIOS: Scenario[] = [
  { id: 'happy', label: 'Happy path', hint: 'Processed on the first attempt', patch: { fail_times: 0, duplicate: false, poison: false } },
  { id: 'dup', label: 'Duplicate', hint: 'Same event published twice; stock moves once', patch: { fail_times: 0, duplicate: true, poison: false } },
  { id: 'flaky', label: 'Flaky payment', hint: 'Fails 2 attempts, then succeeds via the retry topic', patch: { fail_times: 2, duplicate: false, poison: false } },
  { id: 'down', label: 'Payment down', hint: 'Runs out of retries and lands in the DLQ. Replay it', patch: { fail_times: 5, duplicate: false, poison: false } },
  { id: 'poison', label: 'Poison message', hint: "Unparseable; goes straight to the DLQ, no retries", patch: { fail_times: 0, duplicate: false, poison: true } },
]

export function buildRequest(base: PlaceOrder, scenario: Scenario): PlaceOrder {
  return { ...base, ...scenario.patch }
}
