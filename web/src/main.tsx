import { useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import {
  Layers,
  ArrowDownLeft,
  ArrowUpRight,
  RotateCcw,
  Play,
  ShieldCheck,
  RefreshCw,
} from "lucide-react";
import "./style.css";

type Transfer = {
  id: string;
  cents: number;
  state: string;
  refund_of: string | null;
  created_at: string;
};
type Overview = {
  totals: {
    operations: number;
    pending: number;
    merchant: number;
    delivered: number;
    projected: number;
    backlog: number;
  };
  errors: number;
  transfers: Transfer[];
};
type Detail = {
  transfer: Transfer;
  entries: { account: string; cents: number }[];
  history: { seq: number; state: string; sent_at: string | null }[];
};
const usd = (c: number) =>
  new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" }).format(
    c / 100,
  );

async function api(path: string, body?: object) {
  const r = await fetch(
    "/api/" + path,
    body
      ? {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body),
        }
      : {},
  );
  if (!r.ok) throw Error("Request failed (" + r.status + ")");
  return r.json();
}
function App() {
  const [data, setData] = useState<Overview>(),
    [detail, setDetail] = useState<Detail>(),
    [message, setMessage] = useState(
      "Start a replay to inspect how the ledger handles an early refund.",
    );
  const [busy, setBusy] = useState(false),
    [amount, setAmount] = useState("120.00");
  const [error, setError] = useState("");
  const refresh = async (id?: string) => {
    try {
      setData(await api("overview"));
      if (id) setDetail(await api("transfers/" + id));
      setError("");
    } catch (e) {
      setError(String(e));
    }
  };
  useEffect(() => {
    refresh();
    const t = setInterval(() => refresh(), 5000);
    return () => clearInterval(t);
  }, []);
  async function act(
    mode: "charge" | "early" | "settle" | "repeat" | "refund",
  ) {
    setBusy(true);
    const key = crypto.randomUUID().slice(0, 8);
    const last = detail?.transfer;
    let body: { id: string; cents: number; refundOf?: string | null } = {
      id: "pay_" + key,
      cents: Math.round(Number(amount) * 100),
    };
    if (mode === "early")
      body = { ...body, id: "ref_" + key, refundOf: "pay_" + key };
    if (mode === "settle" && last)
      body = { id: last.refund_of!, cents: last.cents };
    if (mode === "repeat" && last)
      body = { id: last.id, cents: last.cents, refundOf: last.refund_of };
    if (mode === "refund" && last)
      body = { id: "ref_" + key, cents: last.cents, refundOf: last.id };
    try {
      const result = await api("transfers", body);
      setMessage(
        result.replay
          ? "Duplicate recognized. No new entries."
          : result.state === "pending"
            ? "Refund parked. No money moved. Deliver the matching charge to continue."
            : mode === "settle"
              ? "Charge posted and reversed. The refund settled exactly once."
              : "Recorded " + result.id + " as " + result.state + ".",
      );
      await refresh(mode === "settle" ? last?.id : body.id);
    } catch (e) {
      setError(String(e));
    } finally {
      setBusy(false);
    }
  }
  const t = detail?.transfer;
  const valid =
    Number(amount) > 0 &&
    Number(amount) <= 1e9 &&
    /^\d+(\.\d{1,2})?$/.test(amount);
  return (
    <>
      <header>
        <div className="wrap bar">
          <div className="brand">
            <Layers /> LedgerReplay
          </div>
          <span>USD &nbsp; / &nbsp; SIMULATION</span>
        </div>
      </header>
      <main className="wrap">
        <div className="bar">
          <div>
            <small>ACCOUNTING SANDBOX</small>
            <h1>Payment activity</h1>
          </div>
          <button onClick={() => refresh(t?.id)}>
            <RefreshCw size={15} /> Refresh
          </button>
        </div>
        <section className="stats">
          {[
            ["Merchant balance", usd(data?.totals.merchant ?? 0)],
            ["Operations", data?.totals.operations],
            ["Waiting for charge", data?.totals.pending],
            [
              "Reconciliation",
              !data || data.errors < 0
                ? "Checking"
                : data.errors
                  ? data.errors + " issues"
                  : "Balanced",
            ],
          ].map(([k, v]) => (
            <div key={k}>
              <small>{k}</small>
              <strong>{v ?? "—"}</strong>
            </div>
          ))}
        </section>
        <div className="stream" aria-label="Kafka delivery">
          <strong>Kafka settlement view</strong>
          <span>
            Merchant net <b>{usd(data?.totals.projected ?? 0)}</b>
          </span>
          <span>
            Events received <b>{data?.totals.delivered ?? 0}</b>
          </span>
          <span>
            Awaiting delivery <b>{data?.totals.backlog ?? 0}</b>
          </span>
        </div>
        <section className="box controls">
          <div className="row">
            <label>
              ${" "}
              <input
                aria-label="Amount"
                value={amount}
                onChange={(e) => setAmount(e.target.value)}
              />
            </label>
            <button
              disabled={!valid || busy}
              className="primary"
              onClick={() => act("charge")}
            >
              Post charge
            </button>
            <button disabled={!valid || busy} onClick={() => act("early")}>
              <Play size={15} /> Refund first
            </button>
            {t?.state === "pending" && (
              <button disabled={busy} onClick={() => act("settle")}>
                Deliver charge
              </button>
            )}
          </div>
          <p role="status">{error || message}</p>
        </section>
        <div className="grid">
          <section className="box">
            <h2>Recent operations</h2>
            {data?.transfers.length ? (
              data.transfers.map((x) => (
                <button
                  key={x.id}
                  className={"item " + (x.id === t?.id ? "active" : "")}
                  onClick={() => refresh(x.id)}
                >
                  {x.refund_of ? <ArrowUpRight /> : <ArrowDownLeft />}
                  <div>
                    <b>{x.id}</b>
                    <small>{new Date(x.created_at).toLocaleTimeString()}</small>
                  </div>
                  <span className={x.state}>{x.state}</span>
                  <b>
                    {x.refund_of ? "−" : ""}
                    {usd(x.cents)}
                  </b>
                </button>
              ))
            ) : (
              <p>Post a charge or try a refund first.</p>
            )}
          </section>
          <section className="box">
            <h2>Posting details</h2>
            {detail && t ? (
              <>
                <code>{t.id}</code>
                <p>
                  {t.refund_of
                    ? "Refund of " + t.refund_of
                    : "Customer to merchant"}
                </p>
                <small>STATE HISTORY</small>
                {detail.history.map((h) => (
                  <div key={h.seq} className="bar">
                    <span className={h.state}>{h.state}</span>
                    <small>
                      {h.sent_at ? "Sent" : "Outbox"} #{h.seq}
                    </small>
                  </div>
                ))}
                <hr />
                <small>LEDGER ENTRIES</small>
                {detail.entries.map((e) => (
                  <div className="bar" key={e.account}>
                    {e.account}
                    <b>{usd(e.cents)}</b>
                  </div>
                ))}
                {!detail.entries.length ? (
                  <p>No postings.</p>
                ) : (
                  <div className="bar">
                    <ShieldCheck size={18} />
                    Net {usd(detail.entries.reduce((s, e) => s + e.cents, 0))}
                  </div>
                )}
                <div className="row">
                  <button disabled={busy} onClick={() => act("repeat")}>
                    <RotateCcw size={15} /> Replay
                  </button>
                  {!t.refund_of && t.state === "posted" && (
                    <button disabled={busy} onClick={() => act("refund")}>
                      Refund
                    </button>
                  )}
                </div>
              </>
            ) : (
              <p>Select an operation to inspect the ledger.</p>
            )}
          </section>
        </div>
        <footer>Latest 40 operations · Refreshes every 5 seconds</footer>
      </main>
    </>
  );
}
createRoot(document.getElementById("root")!).render(<App />);
