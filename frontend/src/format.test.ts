import { describe as group, expect, it } from 'vitest'
import { SCENARIOS, buildRequest, describe, relative } from './format'
import type { OrderView, PlaceOrder } from './types'

const base: PlaceOrder = { customer: 'Ana', sku: 'mug', qty: 1, fail_times: 0, duplicate: false, poison: false }

const order = (patch: Partial<OrderView>): OrderView => ({
  order_id: 'o1', event_id: 'e1', customer: 'Ana', sku: 'mug', qty: 1, status: 'placed', attempt: 0,
  detail: null, retry_at: null, duplicates: 0, placed_at: 100, updated_at: 100, ...patch,
})

group('relative', () => {
  it('uses the server clock', () => {
    expect(relative(105, 100)).toBe('in 5s')
    expect(relative(100.2, 100)).toBe('now')
    expect(relative(40, 100)).toBe('1m ago')
    expect(relative(null, 100)).toBe('')
  })
})

group('describe', () => {
  it('explains a retry with its countdown', () => {
    expect(describe(order({ status: 'retrying', attempt: 2, retry_at: 104 }), 100)).toBe(
      'Attempt 2 failed. Next try in 4s',
    )
  })
  it('falls back to a waiting message', () => {
    expect(describe(order({}), 100)).toBe('Waiting for the worker')
  })
})

group('scenarios', () => {
  it('each preset overrides every demo knob, so presets never leak into each other', () => {
    for (const s of SCENARIOS) {
      const req = buildRequest({ ...base, fail_times: 9, duplicate: true, poison: true }, s)
      expect(Object.keys(s.patch).sort()).toEqual(['duplicate', 'fail_times', 'poison'])
      expect(req.customer).toBe('Ana')
      expect(req).toMatchObject(s.patch)
    }
  })
})
