import { useEffect, useState } from 'react'
import type { Catalog, PlaceOrder, Snapshot } from './types'

async function call<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(path, { headers: { 'Content-Type': 'application/json' }, ...init })
  if (!res.ok) {
    const body = await res.json().catch(() => ({}))
    throw new Error(typeof body.detail === 'string' ? body.detail : `${res.status} ${res.statusText}`)
  }
  return res.json() as Promise<T>
}

export const api = {
  catalog: () => call<Catalog>('/api/catalog'),
  placeOrder: (body: PlaceOrder) =>
    call<{ order_id: string; messages_sent: number }>('/api/orders', { method: 'POST', body: JSON.stringify(body) }),
  replay: (eventId: string) =>
    call<{ attempt: number }>(`/api/dlq/${encodeURIComponent(eventId)}/replay`, { method: 'POST' }),
}

export type Connection = 'connecting' | 'live' | 'reconnecting'

/**
 * Subscribes to the API's Server-Sent Events stream. Every message is a full
 * snapshot of the read model, so the UI holds no state of its own that could
 * drift; EventSource reconnects on its own after a drop.
 */
export function useLiveState(): { snapshot: Snapshot | null; connection: Connection; clockOffset: number } {
  const [snapshot, setSnapshot] = useState<Snapshot | null>(null)
  // server clock minus browser clock, in seconds, so countdowns use server time
  const [clockOffset, setClockOffset] = useState(0)
  const [connection, setConnection] = useState<Connection>('connecting')

  useEffect(() => {
    const source = new EventSource('/api/events')
    source.onopen = () => setConnection('live')
    source.onerror = () => setConnection('reconnecting')
    source.onmessage = (e) => {
      const snap = JSON.parse(e.data) as Snapshot
      setClockOffset(snap.server_time - Date.now() / 1000)
      setSnapshot(snap)
    }
    return () => source.close()
  }, [])

  return { snapshot, connection, clockOffset }
}

/** Re-render every second so countdowns ("next try in 3s") move between snapshots. */
export function useTick(ms = 1000): number {
  const [now, setNow] = useState(() => Date.now())
  useEffect(() => {
    const id = setInterval(() => setNow(Date.now()), ms)
    return () => clearInterval(id)
  }, [ms])
  return now
}
