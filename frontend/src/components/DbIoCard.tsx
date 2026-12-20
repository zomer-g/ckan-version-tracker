/**
 * Where the database's reads go (GET /api/admin/storage/io, app/services/db_io.py):
 * how much it read from disk in a window, the cache-hit ratio, and the tables
 * and statements that read the most. Stage 0 of docs/db-hot-set-plan.md.
 *
 * Every figure is a difference between two readings of Postgres's own counters
 * (a live one and the hourly snapshot nearest to the window's start), so it
 * means "in this window", not "since the server started".
 */
import { useCallback, useEffect, useState } from "react";
import { formatBytes } from "../api/client";

interface IoTable {
  schema: string; table: string; heap_bytes: number | null; read_bytes: number;
  toast_read_bytes: number; hit_pct: number | null; seq_scan: number; idx_scan: number;
  full_reads: number | null; n_dead_tup: number | null; baseline_missing: boolean;
}
interface IoStatement {
  queryid: string; role: string | null; query: string | null; calls: number; total_s: number;
  mean_ms: number; rows: number; read_bytes: number; hit_pct: number | null; temp_bytes: number;
  baseline_missing: boolean;
}
interface IoPoint { at: string; restart?: boolean; read_gb_per_hour?: number; hit_pct?: number | null }
interface IoReport {
  empty?: boolean; from: string | null; to: string | null; since_restart: boolean; hours: number;
  read_bytes: number; hit_pct: number | null; temp_bytes: number; commits: number;
  db_bytes: number | null; shared_buffers: string | null; snapshots: number;
  tables: IoTable[]; statements: IoStatement[]; statements_reason: string | null; series: IoPoint[];
}
interface ColumnSize { table: string; column: string; rows: number; bytes: number; mean: number; max: number }

const WINDOWS = [{ h: 1, label: "שעה" }, { h: 24, label: "יממה" }, { h: 24 * 7, label: "שבוע" }];
const HIT_WARN = 97;

async function call<T>(path: string, method: "GET" | "POST" = "GET"): Promise<T> {
  const token = localStorage.getItem("token");
  const resp = await fetch(`/api/admin/storage${path}`, {
    method, headers: token ? { Authorization: `Bearer ${token}` } : {},
  });
  if (!resp.ok) {
    let detail = `שגיאת שרת (${resp.status})`;
    try { const d = (await resp.json())?.detail; if (typeof d === "string") detail = d; } catch { /* not JSON */ }
    throw new Error(detail);
  }
  return resp.json();
}

const B = ({ n }: { n: number | null | undefined }) => <bdi dir="ltr">{formatBytes(n)}</bdi>;
const num = (n: number) => n.toLocaleString("he-IL");
const when = (iso: string | null) => iso ? new Date(iso).toLocaleString("he-IL", { dateStyle: "short", timeStyle: "short" }) : "—";

function Bars({ points }: { points: IoPoint[] }) {
  const vals = points.map((p) => p.read_gb_per_hour ?? 0);
  const max = Math.max(1, ...vals);
  if (points.length < 2) return <div className="text-sm text-muted">הגרף יתמלא אחרי כמה צילומים שעתיים.</div>;
  return (
    <div style={{ display: "flex", alignItems: "flex-end", gap: 2, height: 48, direction: "ltr" }}
         aria-label="GB שנקראו מהדיסק בכל שעה">
      {points.map((p, i) => (
        <div key={i} title={p.restart ? `${when(p.at)}: restart של Postgres`
          : `${when(p.at)}: ${p.read_gb_per_hour} GB לשעה · פגיעה ${p.hit_pct ?? "—"}%`}
             style={{
               flex: 1, minWidth: 3,
               height: p.restart ? "100%" : `${Math.max(2, (100 * (p.read_gb_per_hour ?? 0)) / max)}%`,
               background: p.restart ? "var(--border)"
                 : (p.hit_pct ?? 100) < HIT_WARN ? "var(--warning)" : "var(--primary)",
               opacity: p.restart ? 0.5 : 1,
             }} />
      ))}
    </div>
  );
}

export default function DbIoCard() {
  const [hours, setHours] = useState(24);
  const [rep, setRep] = useState<IoReport | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [cols, setCols] = useState<ColumnSize[] | null>(null);
  const [showAll, setShowAll] = useState(false);

  const load = useCallback(async (h: number) => {
    setLoading(true);
    try { setRep(await call<IoReport>(`/io?hours=${h}`)); setErr(null); }
    catch (e) { setErr(e instanceof Error ? e.message : "טעינה נכשלה"); }
    finally { setLoading(false); }
  }, []);
  useEffect(() => { void load(hours); }, [hours, load]);

  const loadCols = async () => {
    try { setCols((await call<{ columns: ColumnSize[] }>("/io/columns")).columns); }
    catch (e) { setErr(e instanceof Error ? e.message : "טעינה נכשלה"); }
  };
  const snapNow = async () => {
    try { await call("/io/snapshot", "POST"); await load(hours); }
    catch (e) { setErr(e instanceof Error ? e.message : "הצילום נכשל"); }
  };

  const tables = rep?.tables.slice(0, showAll ? 60 : 12) ?? [];
  const statements = rep?.statements.slice(0, showAll ? 40 : 8) ?? [];
  const box: React.CSSProperties = {
    border: "1px solid var(--border)", borderRadius: 6, padding: "0.6rem 0.8rem",
    marginBottom: "0.9rem", background: "var(--bg-secondary)",
  };
  const th: React.CSSProperties = { textAlign: "start", padding: "0.2rem 0.4rem", fontWeight: 600 };
  const td: React.CSSProperties = { padding: "0.2rem 0.4rem", fontVariantNumeric: "tabular-nums" };

  return (
    <div style={box}>
      <div className="flex" style={{ gap: "0.6rem", alignItems: "baseline", flexWrap: "wrap" }}>
        <strong>קריאות מהדיסק</strong>
        <span className="text-sm text-muted">
          כמה המסד קרא מהדיסק ולא מצא בזיכרון, ומי קרא. הפרש בין שתי קריאות של מוני Postgres.
        </span>
        <span style={{ flex: 1 }} />
        {WINDOWS.map((w) => (
          <button key={w.h} type="button" className="text-sm" onClick={() => setHours(w.h)}
                  style={{ border: "1px solid var(--border)", borderRadius: 4, padding: "0.15rem 0.6rem", cursor: "pointer",
                           background: hours === w.h ? "var(--primary)" : "none", color: hours === w.h ? "#fff" : "inherit" }}>
            {w.label}
          </button>
        ))}
        <button type="button" className="text-sm" onClick={() => void snapNow()}
                style={{ border: "1px solid var(--border)", borderRadius: 4, padding: "0.15rem 0.6rem", cursor: "pointer", background: "none" }}>
          צלם עכשיו
        </button>
      </div>
      {err && <div className="text-sm" style={{ color: "var(--danger)" }}>{err}</div>}
      {loading && !rep && <div className="text-sm text-muted">טוען…</div>}
      {rep && !rep.empty && (<>
        <div className="flex text-sm" style={{ gap: "1.2rem", flexWrap: "wrap", margin: "0.5rem 0" }}>
          <span>נקרא מהדיסק: <strong><B n={rep.read_bytes} /></strong></span>
          <span style={{ color: (rep.hit_pct ?? 100) < HIT_WARN ? "var(--warning)" : undefined }}>
            פגיעה ב-cache: <strong>{rep.hit_pct ?? "—"}%</strong>
          </span>
          <span>קבצים זמניים: <B n={rep.temp_bytes} /></span>
          <span className="text-muted">מסד <B n={rep.db_bytes} /> · shared_buffers {rep.shared_buffers}</span>
          <span className="text-muted">{when(rep.from)} עד {when(rep.to)}</span>
        </div>
        {rep.since_restart && (
          <div className="text-sm" style={{ color: "var(--warning)", marginBottom: "0.4rem" }}>
            Postgres עלה מחדש בתוך החלון, או שאין עדיין צילום מתחילתו: המספרים הם מאז {when(rep.from)}.
          </div>
        )}
        <Bars points={rep.series} />

        <div style={{ overflowX: "auto", marginTop: "0.6rem" }}>
          <table className="text-sm" style={{ borderCollapse: "collapse", width: "100%" }}>
            <thead><tr style={{ borderBottom: "1px solid var(--border)" }}>
              <th style={th}>טבלה</th><th style={th}>נקרא</th><th style={th}>מתוכו TOAST</th>
              <th style={th}>פעמים כל הטבלה</th><th style={th}>סריקות מלאות</th><th style={th}>סריקות אינדקס</th>
              <th style={th}>פגיעה</th><th style={th}>גודל</th>
            </tr></thead>
            <tbody>{tables.map((t) => (
              <tr key={`${t.schema}.${t.table}`} style={{ borderBottom: "1px solid var(--border)" }}>
                <td style={td}><bdi dir="ltr">{t.schema}.{t.table}</bdi>{t.baseline_missing ? " *" : ""}</td>
                <td style={td}><B n={t.read_bytes} /></td>
                <td style={td}>{t.toast_read_bytes ? <B n={t.toast_read_bytes} /> : "—"}</td>
                <td style={td}>{t.full_reads != null ? num(t.full_reads) : "—"}</td>
                <td style={td}>{num(t.seq_scan)}</td>
                <td style={td}>{num(t.idx_scan)}</td>
                <td style={td}>{t.hit_pct ?? "—"}%</td>
                <td style={td}><B n={t.heap_bytes} /></td>
              </tr>))}</tbody>
          </table>
        </div>

        <div style={{ marginTop: "0.8rem" }}><strong className="text-sm">שאילתות</strong>
          {rep.statements_reason && <span className="text-sm text-muted"> · {rep.statements_reason}</span>}
        </div>
        <div style={{ overflowX: "auto" }}>
          <table className="text-sm" style={{ borderCollapse: "collapse", width: "100%" }}>
            <thead><tr style={{ borderBottom: "1px solid var(--border)" }}>
              <th style={th}>שאילתה</th><th style={th}>נקרא</th><th style={th}>קריאות</th>
              <th style={th}>ממוצע</th><th style={th}>סה״כ זמן</th><th style={th}>פגיעה</th><th style={th}>תפקיד</th>
            </tr></thead>
            <tbody>{statements.map((s) => (
              <tr key={s.queryid} style={{ borderBottom: "1px solid var(--border)" }}>
                <td style={{ ...td, maxWidth: 480 }}>
                  <code dir="ltr" title={s.query ?? ""} style={{ display: "block", whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis", fontSize: "0.75rem" }}>
                    {s.query}
                  </code>
                </td>
                <td style={td}><B n={s.read_bytes} /></td>
                <td style={td}>{num(s.calls)}</td>
                <td style={td}>{num(Math.round(s.mean_ms))} ms</td>
                <td style={td}>{num(Math.round(s.total_s))} s</td>
                <td style={td}>{s.hit_pct ?? "—"}%</td>
                <td style={td}><bdi dir="ltr">{s.role ?? ""}</bdi></td>
              </tr>))}</tbody>
          </table>
        </div>
        <div className="flex text-sm" style={{ gap: "0.8rem", marginTop: "0.4rem", flexWrap: "wrap" }}>
          <button type="button" className="text-sm" onClick={() => setShowAll(!showAll)}
                  style={{ background: "none", border: "none", color: "var(--primary)", cursor: "pointer", padding: 0 }}>
            {showAll ? "פחות" : "עוד טבלאות ושאילתות"}
          </button>
          <button type="button" className="text-sm" onClick={() => void loadCols()}
                  style={{ background: "none", border: "none", color: "var(--primary)", cursor: "pointer", padding: 0 }}>
            ממה עשוי ה-TOAST של tracked_datasets?
          </button>
          <span className="text-muted">* הטבלה או השאילתה לא הייתה בצילום של תחילת החלון, והמספר שלה הוא מאז ה-restart.</span>
        </div>
        {cols && (
          <table className="text-sm" style={{ borderCollapse: "collapse", marginTop: "0.4rem" }}>
            <thead><tr><th style={th}>עמודה</th><th style={th}>סה״כ</th><th style={th}>ממוצע</th><th style={th}>הכי גדול</th></tr></thead>
            <tbody>{cols.map((c) => (
              <tr key={`${c.table}.${c.column}`}>
                <td style={td}><bdi dir="ltr">{c.table}.{c.column}</bdi></td>
                <td style={td}><B n={c.bytes} /></td><td style={td}><B n={c.mean} /></td><td style={td}><B n={c.max} /></td>
              </tr>))}</tbody>
          </table>
        )}
      </>)}
      {rep?.empty && <div className="text-sm text-muted">אין עדיין צילומים.</div>}
    </div>
  );
}
