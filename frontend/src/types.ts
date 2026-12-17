// Mirrors the snapshot built by backend/src/orderpipe/projection.py.

export type OrderStatus = 'placed' | 'retrying' | 'confirmed' | 'rejected' | 'dead_lettered'

export interface OrderView {
  order_id: string
  event_id: string
  customer: string | null
  sku: string | null
  qty: number | null
  status: OrderStatus
  attempt: number
  detail: string | null
  retry_at: number | null
  duplicates: number
  placed_at: number | null
  updated_at: number
}

export interface DlqEntry {
  event_id: string
  order_id: string
  error: string
  error_type: string
  attempts: number
  original_topic: string
  failed_at: number
  payload: string
  headers: Record<string, string>
  resolved: boolean
}

export interface Stats {
  messages: number
  confirmed: number
  rejected: number
  retries: number
  duplicates_skipped: number
  dead_lettered: number
  unparseable: number
}

export interface Snapshot {
  version: number
  server_time: number
  stats: Stats
  stock: Record<string, number>
  orders: OrderView[]
  dlq: DlqEntry[]
}

export type Catalog = Record<string, { name: string; stock: number }>

export interface PlaceOrder {
  customer: string
  sku: string
  qty: number
  fail_times: number
  duplicate: boolean
  poison: boolean
}
