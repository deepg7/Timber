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
  checkoutDown: boolean;
  uniqueOrders: number;
  rate: number;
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
    uniqueOrders: number;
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
  checkoutDown: false,
  uniqueOrders: 0,
  rate: 1,
  lastOrderAt: 0,
  asOf: "",
};

const LOG_TARGETS = ["b0", "b1", "b2", "c", "checkout", "payment", "shipping", "email"];

// ClusterPanel is the ops view: every broker with crash/restart, the
// fault-rules editor (brokers reread the file every 100 ms), each
// process's log, and per-topic replay from #0.
function ClusterPanel() {
  const [cluster, setCluster] = useState<any>(null);
  const [rules, setRules] = useState("");
  const [msg, setMsg] = useState("");
  const [logTarget, setLogTarget] = useState("b0");
  const [logText, setLogText] = useState("");
  const [topic, setTopic] = useState("orders");
  const [records, setRecords] = useState<any[]>([]);

  useEffect(() => {
    const load = () => fetch("/api/cluster").then((r) => r.json()).then(setCluster).catch(() => {});
    load();
    const t = setInterval(load, 2000);
    return () => clearInterval(t);
  }, []);

  useEffect(() => {
    fetch("/api/rules").then((r) => r.json()).then((j) => setRules(JSON.stringify(j, null, 2))).catch(() => {});
  }, []);

  useEffect(() => {
    const load = () => fetch(`/api/logs?target=${logTarget}`).then((r) => r.text()).then(setLogText).catch(() => {});
    load();
    const t = setInterval(load, 2000);
    return () => clearInterval(t);
  }, [logTarget]);

  useEffect(() => {
    fetch(`/api/topic?name=${topic}`).then((r) => r.json()).then((j) => setRecords(j.records ?? [])).catch(() => {});
  }, [topic]);

  const brokerAct = (i: number, a: string) =>
    fetch(`/api/broker/${i}/${a}`, { method: "POST" }).catch(() => {});

  const applyRules = async () => {
    const r = await fetch("/api/rules", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: rules,
    });
    setMsg(r.ok ? "applied — brokers reread the file every 100 ms" : `rejected: ${await r.text()}`);
  };

  const preset = (o: object) => setRules(JSON.stringify(o, null, 2));

  return (
    <section>
      <h3 className="sect">Brokers</h3>
      <div className="broker-row">
        {(cluster?.brokers ?? []).map((b: any) => (
          <span key={b.i} className="broker">
            <span className={b.alive ? "live" : "live down"}>
              <i aria-hidden="true" />
              b{b.i}
            </span>
            {b.leader && <span className="chip orders">leader</span>}
            <button onClick={() => brokerAct(b.i, "kill")} disabled={!b.alive}>crash</button>
            <button onClick={() => brokerAct(b.i, "restart")} disabled={b.alive}>restart</button>
          </span>
        ))}
        <span className="broker">
          <span className={cluster?.controller ? "live" : "live down"}>
            <i aria-hidden="true" />
            controller
          </span>
        </span>
      </div>

      <h3 className="sect">Link rules</h3>
      <p className="hint">
        Per link: block, drop [0–1], dup, delay, jitter — brokers reread the
        file every 100 ms.
      </p>
      <textarea className="rules" rows={6} value={rules} onChange={(e) => setRules(e.target.value)} spellCheck={false} />
      <div className="controls">
        <button onClick={applyRules}>Apply rules</button>
        <button onClick={() => preset({})}>Heal all</button>
        <button onClick={() => preset({ "b0->b1": { delay: "5ms" }, "b1->b0": { delay: "5ms" } })}>
          Slow b0↔b1 5ms
        </button>
        <button onClick={() => preset({ "b0->b1": { block: true }, "b1->b0": { block: true } })}>
          Partition b0↔b1
        </button>
        <button onClick={() => preset({ "b0->b1": { drop: 0.3 } })}>Drop 30% b0→b1</button>
        {msg && <p className="hint">{msg}</p>}
      </div>

      <h3 className="sect">Logs</h3>
      <div className="controls">
        <select value={logTarget} onChange={(e) => setLogTarget(e.target.value)}>
          {LOG_TARGETS.map((t) => (
            <option key={t}>{t}</option>
          ))}
        </select>
      </div>
      <pre className="logbox">{logText.slice(-4000)}</pre>

      <h3 className="sect">Topics</h3>
      <div className="controls">
        <select value={topic} onChange={(e) => setTopic(e.target.value)}>
          <option>orders</option>
          <option>payments</option>
          <option>shipments</option>
        </select>
        <p className="hint">
          replayed from #0 · {records.length} records · the __epoch__ topic
          is reserved — brokers reject client reads of it by design
        </p>
      </div>
      <table className="ltable">
        <thead>
          <tr>
            <th>#</th>
            <th>global</th>
            <th>publisher</th>
            <th>seq</th>
            <th>data</th>
          </tr>
        </thead>
        <tbody>
          {records.map((r) => (
            <tr key={r.num}>
              <td className="mono">{r.num}</td>
              <td className="mono">{r.globalPos}</td>
              <td className="mono">{r.publisherID}</td>
              <td className="mono">{r.seq}</td>
              <td className="mono cut">{r.data}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </section>
  );
}

export default function App() {
  const [stats, setStats] = useState<Stats>(BLANK);
  const [feed, setFeed] = useState<ShopEvent[]>([]);
  const [replay, setReplay] = useState<Replay | null>(null);
  const [live, setLive] = useState(false);
  const [busy, setBusy] = useState(false);
  const [now, setNow] = useState(Date.now());
  const [slider, setSlider] = useState<number | null>(null);
  const [filter, setFilter] = useState<"all" | ShopEvent["stage"]>("all");
  const [view, setView] = useState<"live" | "analytics" | "cluster">("live");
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

  const openView = (v: "live" | "analytics" | "cluster") => {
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

  const act = (base: "leader" | "payment" | "checkout", a: "kill" | "restart") =>
    fetch(`/api/${base}/${a}`, { method: "POST" }).then(loadStats).catch(() => {});

  const applyRate = () => {
    if (slider == null) return;
    fetch("/api/rate", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rate: slider }),
    }).then(loadStats).catch(() => {});
  };

  const shownRate = slider ?? stats.rate;
  const stall =
    !stats.checkoutDown && stats.orders > 0 && now - stats.lastOrderAt > 3000;
  const draining =
    stats.checkoutDown && stats.uniqueOrders > stats.uniqueCharges;
  const balanced =
    stats.uniqueOrders > 0 &&
    stats.uniqueOrders === stats.uniqueCharges &&
    stats.uniqueOrders === stats.shipments;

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
        <button className={view === "cluster" ? "view on" : "view"} onClick={() => openView("cluster")}>
          Cluster
        </button>
      </nav>

      {view === "live" && (
        <>
      {stall && (
        <section className="stall" role="alert">
          ⚠ No new orders for 3s — publishes are stalled. Acked records
          stay in the log; orders resume when it recovers. If you
          partitioned or crashed brokers, heal and restart them under
          Cluster.
        </section>
      )}

      {draining && (
        <section className="check" role="status">
          draining — {stats.uniqueOrders - stats.uniqueCharges} order
          {stats.orders - stats.uniqueCharges === 1 ? "" : "s"} still in
          flight. If it stalls, the cluster is partitioned: heal under
          Cluster.
        </section>
      )}

      <section className="tiles">
        {STAGES.map(({ key, label }) => (
          <article key={key} className={`tile ${key}`}>
            <h2>
              <i className={`dot ${key}`} aria-hidden="true" />
              {label}
            </h2>
            <p className="count">{(key === "orders" ? stats.uniqueOrders : stats[key]).toLocaleString()}</p>
          </article>
        ))}
      </section>

      <p className="readers">
        log read through {stats.asOf || "…"} · revenue{" "}
        <strong>{money(stats.revenueCents)}</strong>
        {stats.orders > stats.uniqueOrders && (
          <>
            {" "}· {stats.orders} records stored —{" "}
            {stats.orders - stats.uniqueOrders} retry cop
            {stats.orders - stats.uniqueOrders === 1 ? "y" : "ies"} charged
            once
          </>
        )}
      </p>

      <section className={balanced ? "check ok" : "check"} role="status">
        {stats.orders === 0
          ? "waiting for the first order…"
          : balanced
            ? `✓ every order charged and shipped exactly once (${stats.uniqueOrders})`
            : `in flight: ${stats.uniqueOrders - stats.uniqueCharges} uncharged, ${
                stats.uniqueOrders - stats.shipments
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
        <button onClick={() => act("checkout", "kill")} disabled={stats.checkoutDown}>
          {stats.checkoutDown ? "Stream stopped — draining" : "Stop stream & drain"}
        </button>
        <button onClick={() => act("checkout", "restart")} disabled={!stats.checkoutDown}>
          Start stream
        </button>
        <label className="rate">
          stream {shownRate} orders/s
          <input
            type="range"
            min="0.5"
            max="10"
            step="0.5"
            value={shownRate}
            onChange={(e) => setSlider(Number(e.target.value))}
            onMouseUp={applyRate}
            onTouchEnd={applyRate}
          />
        </label>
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

      {view === "cluster" && <ClusterPanel />}

      {view === "analytics" && (
        <section className="ledger">
          <div className="ltiles">
            <article className="tile">
              <h2>Revenue</h2>
              <p className="count">{money(ledger?.totals.revenueCents ?? 0)}</p>
            </article>
            {[
              ["Orders", ledger?.totals.orders],
              ["Unique orders", ledger?.totals.uniqueOrders],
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
