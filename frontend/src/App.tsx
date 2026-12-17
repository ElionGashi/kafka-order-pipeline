import { useEffect, useState } from 'react'
import { api, useLiveState, useTick, type Connection } from './api'
import { SCENARIOS, STATUS_LABEL, buildRequest, describe, relative, type Scenario } from './format'
import type { Catalog, DlqEntry, OrderView, PlaceOrder, Snapshot } from './types'

export default function App() {
  const { snapshot, connection, clockOffset } = useLiveState()
  const [catalog, setCatalog] = useState<Catalog>({})
  const tick = useTick()

  useEffect(() => {
    api.catalog().then(setCatalog).catch(() => setCatalog({}))
  }, [])

  const serverNow = tick / 1000 + clockOffset

  return (
    <div className="page">
      <header className="top">
        <div>
          <h1>Order pipeline</h1>
          <p className="sub">
            FastAPI → Kafka → idempotent worker → status topic → this page (Server-Sent Events)
          </p>
        </div>
        <ConnectionBadge connection={connection} />
      </header>

      <div className="layout">
        <aside className="side">
          <OrderForm catalog={catalog} stock={snapshot?.stock ?? {}} />
          <StockPanel catalog={catalog} stock={snapshot?.stock ?? {}} />
        </aside>
        <main className="main">
          <StatsRow snapshot={snapshot} />
          <OrdersTable orders={snapshot?.orders ?? []} catalog={catalog} serverNow={serverNow} />
          <DlqPanel entries={snapshot?.dlq ?? []} serverNow={serverNow} />
        </main>
      </div>
    </div>
  )
}

function ConnectionBadge({ connection }: { connection: Connection }) {
  const text = { connecting: 'Connecting…', live: 'Live', reconnecting: 'Reconnecting…' }[connection]
  return (
    <span className={`conn conn-${connection}`} role="status">
      <span className="dot" aria-hidden /> {text}
    </span>
  )
}

function OrderForm({ catalog, stock }: { catalog: Catalog; stock: Record<string, number> }) {
  const skus = Object.keys(catalog)
  const [form, setForm] = useState<PlaceOrder>({
    customer: 'Ana', sku: 'mug', qty: 1, fail_times: 0, duplicate: false, poison: false,
  })
  const [busy, setBusy] = useState<string | null>(null)
  const [message, setMessage] = useState<{ kind: 'ok' | 'err'; text: string } | null>(null)

  async function send(scenario: Scenario) {
    setBusy(scenario.id)
    setMessage(null)
    try {
      const res = await api.placeOrder(buildRequest(form, scenario))
      setMessage({
        kind: 'ok',
        text: `202 Accepted: ${res.order_id} (${res.messages_sent} message${res.messages_sent > 1 ? 's' : ''} published)`,
      })
    } catch (e) {
      setMessage({ kind: 'err', text: (e as Error).message })
    } finally {
      setBusy(null)
    }
  }

  return (
    <section className="card">
      <h2>Place an order</h2>
      <div className="fields">
        <label>
          Customer
          <input value={form.customer} maxLength={60} onChange={(e) => setForm({ ...form, customer: e.target.value })} />
        </label>
        <div className="row2">
          <label>
            Product
            <select value={form.sku} onChange={(e) => setForm({ ...form, sku: e.target.value })}>
              {skus.map((sku) => (
                <option key={sku} value={sku}>
                  {catalog[sku].name} ({stock[sku] ?? catalog[sku].stock} left)
                </option>
              ))}
            </select>
          </label>
          <label>
            Qty
            <input type="number" min={1} max={50} value={form.qty}
              onChange={(e) => setForm({ ...form, qty: Math.max(1, Number(e.target.value) || 1) })} />
          </label>
        </div>
      </div>
      <p className="hint">Each button sends the order above through a different path:</p>
      <div className="scenarios">
        {SCENARIOS.map((s) => (
          <button key={s.id} className={`scenario sc-${s.id}`} disabled={busy !== null || !form.customer.trim()}
            onClick={() => send(s)} title={s.hint}>
            <span className="sc-label">{busy === s.id ? 'Sending…' : s.label}</span>
            <span className="sc-hint">{s.hint}</span>
          </button>
        ))}
      </div>
      {message && <p className={`flash flash-${message.kind}`}>{message.text}</p>}
    </section>
  )
}

function StockPanel({ catalog, stock }: { catalog: Catalog; stock: Record<string, number> }) {
  return (
    <section className="card">
      <h2>Stock (from status events)</h2>
      <ul className="stock">
        {Object.entries(catalog).map(([sku, item]) => {
          const left = stock[sku] ?? item.stock
          return (
            <li key={sku}>
              <span>{item.name}</span>
              <span className="bar" aria-hidden>
                <span style={{ width: `${Math.min(100, (left / item.stock) * 100)}%` }} />
              </span>
              <span className="num">{left}/{item.stock}</span>
            </li>
          )
        })}
      </ul>
    </section>
  )
}

function StatsRow({ snapshot }: { snapshot: Snapshot | null }) {
  const s = snapshot?.stats
  const tiles: [string, number | undefined, string][] = [
    ['Messages in', s?.messages, ''],
    ['Confirmed', s?.confirmed, 'ok'],
    ['Rejected', s?.rejected, 'muted'],
    ['Retries', s?.retries, 'warn'],
    ['Duplicates skipped', s?.duplicates_skipped, 'info'],
    ['Dead-lettered', s?.dead_lettered, 'bad'],
  ]
  return (
    <div className="stats">
      {tiles.map(([label, value, tone]) => (
        <div key={label} className={`stat tone-${tone || 'plain'}`}>
          <span className="stat-value">{value ?? '–'}</span>
          <span className="stat-label">{label}</span>
        </div>
      ))}
    </div>
  )
}

function OrdersTable({ orders, catalog, serverNow }: { orders: OrderView[]; catalog: Catalog; serverNow: number }) {
  return (
    <section className="card">
      <h2>Orders <span className="count">{orders.length}</span></h2>
      {orders.length === 0 ? (
        <p className="empty">No orders yet. Pick a scenario on the left.</p>
      ) : (
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Order</th><th>Customer</th><th>Item</th><th>Status</th><th>Attempt</th><th>What happened</th><th>Updated</th>
              </tr>
            </thead>
            <tbody>
              {orders.map((o) => (
                <tr key={o.order_id}>
                  <td className="mono">{o.order_id}</td>
                  <td>{o.customer ?? '–'}</td>
                  <td>{o.sku ? `${o.qty} × ${catalog[o.sku]?.name ?? o.sku}` : '–'}</td>
                  <td>
                    <span className={`badge st-${o.status}`}>{STATUS_LABEL[o.status]}</span>
                    {o.duplicates > 0 && <span className="badge dup" title="Duplicate deliveries skipped by the dedupe table">+{o.duplicates} dup</span>}
                  </td>
                  <td className="num">{o.attempt || '–'}</td>
                  <td className="detail">{describe(o, serverNow)}</td>
                  <td className="muted nowrap">{relative(o.updated_at, serverNow)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  )
}

function DlqPanel({ entries, serverNow }: { entries: DlqEntry[]; serverNow: number }) {
  const [busy, setBusy] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)

  async function replay(e: DlqEntry) {
    setBusy(e.event_id)
    setError(null)
    try {
      await api.replay(e.event_id)
    } catch (err) {
      setError((err as Error).message)
    } finally {
      setBusy(null)
    }
  }

  return (
    <section className="card">
      <h2>Dead-letter topic <span className="count">{entries.length}</span></h2>
      {error && <p className="flash flash-err">{error}</p>}
      {entries.length === 0 ? (
        <p className="empty">Nothing here. Try "Payment down" or "Poison message".</p>
      ) : (
        <ul className="dlq">
          {entries.map((e) => (
            <li key={e.event_id} className={e.resolved ? 'resolved' : ''}>
              <div className="dlq-head">
                <span className="mono">{e.order_id}</span>
                <span className="badge st-dead_lettered">{e.error_type}</span>
                <span className="muted">after {e.attempts} attempt{e.attempts === 1 ? '' : 's'} · {relative(e.failed_at, serverNow)}</span>
                {e.resolved ? (
                  <span className="badge st-confirmed">Resolved by replay</span>
                ) : (
                  <button className="replay" disabled={busy !== null} onClick={() => replay(e)}>
                    {busy === e.event_id ? 'Replaying…' : 'Replay'}
                  </button>
                )}
              </div>
              <p className="dlq-error">{e.error}</p>
              <code className="payload">{e.payload || '(empty payload)'}</code>
            </li>
          ))}
        </ul>
      )}
    </section>
  )
}
