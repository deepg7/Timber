import { useEffect, useState } from "react";

interface ShopEvent {
  stage: "orders" | "payments" | "shipments";
  orderId: string;
  item?: string;
  amountCents: number;
  at: number;
  topic: string;
  topicNum: number;
  globalPos: number;
}

interface Stats {
  orders: number;
  payments: number;
  shipments: number;
  uniqueCharges: number;
  revenueCents: number;
  leader: number;
  epoch: number;
  brokers: number;
  leaderDown: boolean;
  paymentDown: boolean;
  lastOrderAt: number;
  asOf: string;
}

interface LedgerRow {
  orderId: string;
  item: string;
  amountCents: number;
  ordered: boolean;
  paid: boolean;
  shipped: boolean;
}

interface Ledger {
  incomplete?: boolean;
  rows: LedgerRow[];
  totals: {
    orders: number;
    charges: number;
    uniqueCharges: number;
    duplicates: number;
    shipments: number;
    revenueCents: number;
  };
}

interface Replay {
  paymentsSeen: number;
  uniqueOrders: number;
  revenueCents: number;
}

const STAGES: { key: ShopEvent["stage"]; label: string }[] = [
  { key: "orders", label: "Orders" },
  { key: "payments", label: "Payments" },
  { key: "shipments", label: "Shipments" },
];

const ITEMS = [
  { item: "latte", amountCents: 450 },
  { item: "espresso", amountCents: 300 },
  { item: "croissant", amountCents: 380 },
];

const money = (cents: number) => `$${(cents / 100).toFixed(2)}`;

const BLANK: Stats = {
  orders: 0,
  payments: 0,
  shipments: 0,
  uniqueCharges: 0,
  revenueCents: 0,
  leader: -1,
  epoch: 0,
  brokers: 3,
  leaderDown: false,
  paymentDown: false,
  lastOrderAt: 0,
  asOf: "",
};

export default function App() {
  const [stats, setStats] = useState<Stats>(BLANK);
  const [feed, setFeed] = useState<ShopEvent[]>([]);
  const [replay, setReplay] = useState<Replay | null>(null);
  const [live, setLive] = useState(false);
  const [busy, setBusy] = useState(false);
  const [now, setNow] = useState(Date.now());
  const [filter, setFilter] = useState<"all" | ShopEvent["stage"]>("all");
  const [view, setView] = useState<"live" | "analytics">("live");
  const [ledger, setLedger] = useState<Ledger | null>(null);
  const [ledgerBusy, setLedgerBusy] = useState(false);

  const loadLedger = () => {
    setLedgerBusy(true);
    fetch("/api/ledger")
      .then((r) => r.json())
      .then(setLedger)
      .catch(() => {})
      .finally(() => setLedgerBusy(false));
  };

  const openView = (v: "live" | "analytics") => {
    setView(v);
    if (v === "analytics") loadLedger();
  };

  const loadStats = () =>
    fetch("/api/stats").then((r) => r.json()).then(setStats).catch(() => {});

  useEffect(() => {
    loadStats();
    const poll = setInterval(loadStats, 2000);
    const tick = setInterval(() => setNow(Date.now()), 1000);
    const es = new EventSource("/api/events");
    es.onopen = () => setLive(true);
    es.onerror = () => setLive(false);
    es.onmessage = (m) => {
      const ev: ShopEvent = JSON.parse(m.data);
      setLive(true);
      setFeed((f) => [ev, ...f].slice(0, 40));
    };
    return () => {
      clearInterval(poll);
      clearInterval(tick);
      es.close();
    };
  }, []);

  const placeOrder = async () => {
    const pick = ITEMS[Math.floor(Math.random() * ITEMS.length)];
    await fetch("/api/order", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(pick),
    });
  };

  const runReplay = async () => {
    setBusy(true);
    try {
      const r = await fetch("/api/replay");
      setReplay(await r.json());
    } finally {
      setBusy(false);
    }
  };

  const act = (base: "leader" | "payment", a: "kill" | "restart") =>
    fetch(`/api/${base}/${a}`, { method: "POST" }).then(loadStats).catch(() => {});

  const stall = stats.orders > 0 && now - stats.lastOrderAt > 3000;
  const balanced =
    stats.orders > 0 &&
    stats.orders === stats.uniqueCharges &&
    stats.orders === stats.shipments;

  return (
    <main className="viz">
      <header>
        <div>
          <h1>Timber Shop</h1>
          <p className="cluster">
            {stats.brokers} brokers ·{" "}
            {stats.leader < 0
              ? "waiting for a leader"
              : `leader b${stats.leader} · epoch ${stats.epoch}`}
          </p>
        </div>
        <span className={live ? "live" : "live down"}>
          <i aria-hidden="true" />
          {live ? "live" : "reconnecting"}
        </span>
      </header>

      <nav className="views">
        <button className={view === "live" ? "view on" : "view"} onClick={() => openView("live")}>
          Live
        </button>
        <button className={view === "analytics" ? "view on" : "view"} onClick={() => openView("analytics")}>
          Analytics
        </button>
      </nav>

      {view === "live" && (
        <>
      {stall && (
        <section className="stall" role="alert">
          ⚠ No new orders for 3s — publishes are stalled (the leader is
          down?). Acked records stay in the log; orders resume when it
          recovers.
        </section>
      )}

      <section className="tiles">
        {STAGES.map(({ key, label }) => (
          <article key={key} className={`tile ${key}`}>
            <h2>
              <i className={`dot ${key}`} aria-hidden="true" />
              {label}
            </h2>
            <p className="count">{stats[key].toLocaleString()}</p>
          </article>
        ))}
      </section>

      <p className="readers">
        log read through {stats.asOf || "…"} · revenue{" "}
        <strong>{money(stats.revenueCents)}</strong>
      </p>

      <section className={balanced ? "check ok" : "check"} role="status">
        {stats.orders === 0
          ? "waiting for the first order…"
          : balanced
            ? `✓ every order charged and shipped exactly once (${stats.orders})`
            : `in flight: ${stats.orders - stats.uniqueCharges} uncharged, ${
                stats.orders - stats.shipments
              } unshipped`}
      </section>

      <section className="controls">
        <button onClick={placeOrder} disabled={stall}>
          Place order
        </button>
        <button onClick={runReplay} disabled={busy}>
          {busy ? "Replaying…" : "Replay payments"}
        </button>
        <button className="danger" onClick={() => act("leader", "kill")} disabled={stats.leaderDown}>
          {stats.leaderDown ? "Leader is down" : "Crash the leader (failover!)"}
        </button>
        <button onClick={() => act("leader", "restart")} disabled={!stats.leaderDown}>
          Restart broker
        </button>
        <button className="danger" onClick={() => act("payment", "kill")} disabled={stats.paymentDown}>
          {stats.paymentDown ? "Payment is down" : "Crash payment"}
        </button>
        <button onClick={() => act("payment", "restart")} disabled={!stats.paymentDown}>
          Restart payment
        </button>
      </section>

      {replay && (
        <section className="replay" role="status">
          {replay.paymentsSeen > replay.uniqueOrders && (
            <p className="chip">
              ⚠ {replay.paymentsSeen - replay.uniqueOrders} duplicate charge
              {replay.paymentsSeen - replay.uniqueOrders === 1 ? "" : "s"} removed
            </p>
          )}
          <p>
            Replayed <strong>payments #0 → #{replay.paymentsSeen - 1}</strong>{" "}
            from the log: <strong>{replay.paymentsSeen}</strong> stored ·{" "}
            <strong>{replay.uniqueOrders}</strong> unique orders · revenue{" "}
            <strong>{money(replay.revenueCents)}</strong>
          </p>
        </section>
      )}

      <section className="feed" aria-label="Live events">
        <div className="filters">
          {(["all", "orders", "payments", "shipments"] as const).map((f) => (
            <button key={f} className={filter === f ? "filter on" : "filter"} onClick={() => setFilter(f)}>
              {f}
            </button>
          ))}
        </div>
        {feed.filter((ev) => filter === "all" || ev.stage === filter).length === 0 && (
          <p className="empty">No events yet — place an order.</p>
        )}
        {feed
          .filter((ev) => filter === "all" || ev.stage === filter)
          .map((ev, i) => (
          <div key={`${ev.at}-${ev.orderId}-${i}`} className="row">
            <span className={`chip ${ev.stage}`}>
              <i className={`dot ${ev.stage}`} aria-hidden="true" />
              {STAGES.find((s) => s.key === ev.stage)?.label}
            </span>
            <span className="id">{ev.orderId}</span>
            <span className="what">
              {ev.item} <em>· {ev.topic}#{ev.topicNum} · global {ev.globalPos}</em>
            </span>
            <span className="amount">{money(ev.amountCents)}</span>
              <time>{new Date(ev.at).toLocaleTimeString()}</time>
            </div>
          ))}
      </section>
      </>

      )}

      {view === "analytics" && (
        <section className="ledger">
          <div className="ltiles">
            <article className="tile">
              <h2>Revenue</h2>
              <p className="count">{money(ledger?.totals.revenueCents ?? 0)}</p>
            </article>
            {[
              ["Orders", ledger?.totals.orders],
              ["Charges", ledger?.totals.charges],
              ["Duplicates", ledger?.totals.duplicates],
              ["Shipments", ledger?.totals.shipments],
            ].map(([label, n]) => (
              <article key={label as string} className="tile">
                <h2>{label}</h2>
                <p className="count">{(n ?? 0).toLocaleString()}</p>
              </article>
            ))}
          </div>

          {ledger?.incomplete && (
            <p className="stall" role="alert">
              ⚠ This snapshot caught the leader down — orders were unread.
              Refresh once the cluster is back.
            </p>
          )}
          <div className="controls">
            <button onClick={loadLedger} disabled={ledgerBusy}>
              {ledgerBusy ? "Replaying the log…" : "Refresh from the log"}
            </button>
            <p className="hint">Replayed orders, payments and shipments from #0.</p>
          </div>

          <table className="ltable">
            <thead>
              <tr>
                <th>Order</th>
                <th>Item</th>
                <th className="num">Amount</th>
                <th>Status</th>
              </tr>
            </thead>
            <tbody>
              {(ledger?.rows ?? []).map((r) => (
                <tr key={r.orderId}>
                  <td className="mono">{r.orderId}</td>
                  <td>{r.item}</td>
                  <td className="num">{money(r.amountCents)}</td>
                  <td>
                    {[["ordered", r.ordered], ["paid", r.paid], ["shipped", r.shipped]]
                      .filter(([, on]) => on)
                      .map(([stage]) => (
                        <span key={stage as string} className={`chip ${stage}`}>
                          <i className={`dot ${stage}`} aria-hidden="true" />
                          {stage}
                        </span>
                      ))}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </section>
      )}
    </main>
  );
}
