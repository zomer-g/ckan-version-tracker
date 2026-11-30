import { useEffect, useState } from "react";
import { admin as adminApi, ApiKey, ApiKeyOptions } from "../api/client";

// Personal API keys (app/api/admin_api_keys.py). A key is shown ONCE, right
// after it is minted; the server keeps only its hash, so a lost key is
// replaced, never recovered. Usage per key also appears in the access log
// below (actor "🔑 <label>").

function fmt(iso: string | null): string {
  if (!iso) return "—";
  return new Date(iso).toLocaleString("he-IL", {
    day: "2-digit", month: "2-digit", year: "numeric", hour: "2-digit", minute: "2-digit",
  });
}

const STATUS: Record<ApiKey["status"], { label: string; bg: string; fg: string }> = {
  active: { label: "פעיל", bg: "#ecfdf5", fg: "var(--success)" },
  revoked: { label: "בוטל", bg: "#fef2f2", fg: "#941A1A" },
  expired: { label: "פג תוקף", bg: "#fff7ed", fg: "#8a4b0b" },
};

const cell = { padding: "0.5rem 0.6rem" };
const input = { padding: "0.4rem 0.6rem", border: "1px solid var(--border)", borderRadius: "6px", fontSize: "0.85rem" };

export default function ApiKeysPanel() {
  const [keys, setKeys] = useState<ApiKey[]>([]);
  const [opts, setOpts] = useState<ApiKeyOptions | null>(null);
  const [loading, setLoading] = useState(true);
  const [err, setErr] = useState<string | null>(null);
  const [label, setLabel] = useState("");
  const [scopes, setScopes] = useState<string[]>(["nadlan"]);
  const [tier, setTier] = useState("standard");
  const [days, setDays] = useState("");
  const [busy, setBusy] = useState(false);
  const [minted, setMinted] = useState<{ label: string; key: string } | null>(null);
  const [copied, setCopied] = useState(false);

  const load = async () => {
    setLoading(true);
    setErr(null);
    try {
      const [k, o] = await Promise.all([adminApi.apiKeys(), adminApi.apiKeyOptions()]);
      setKeys(k);
      setOpts(o);
    } catch (e) {
      setErr((e as Error)?.message ?? String(e));
    } finally {
      setLoading(false);
    }
  };
  useEffect(() => { load(); }, []);

  const scopeLabel = (s: string) => opts?.scopes.find((x) => x.id === s)?.label ?? s;

  const mint = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!label.trim() || scopes.length === 0) return;
    setBusy(true);
    setErr(null);
    try {
      const created = await adminApi.apiKeyCreate({
        label: label.trim(), scopes, tier,
        expires_in_days: days ? Number(days) : null,
      });
      setMinted({ label: created.label, key: created.key });
      setCopied(false);
      setLabel("");
      setDays("");
      await load();
    } catch (e) {
      setErr((e as Error)?.message ?? String(e));
    } finally {
      setBusy(false);
    }
  };

  const revoke = async (k: ApiKey) => {
    if (!window.confirm(`לבטל את המפתח "${k.label}" (${k.key_prefix}…)? הביטול סופי, וכל שרת שמשתמש בו יקבל 401.`)) return;
    try {
      await adminApi.apiKeyRevoke(k.id);
      await load();
    } catch (e) { alert((e as Error)?.message ?? String(e)); }
  };

  const rename = async (k: ApiKey) => {
    const next = window.prompt("שם חדש למפתח", k.label);
    if (!next || next.trim() === k.label) return;
    try {
      await adminApi.apiKeyUpdate(k.id, { label: next.trim() });
      await load();
    } catch (e) { alert((e as Error)?.message ?? String(e)); }
  };

  const changeTier = async (k: ApiKey, t: string) => {
    try {
      await adminApi.apiKeyUpdate(k.id, { tier: t });
      await load();
    } catch (e) { alert((e as Error)?.message ?? String(e)); }
  };

  const copy = async () => {
    if (!minted) return;
    try {
      await navigator.clipboard.writeText(minted.key);
      setCopied(true);
    } catch { /* the key stays selectable on screen */ }
  };

  return (
    <section className="card mb-2" style={{ padding: "1rem 1.25rem" }}>
      <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between", flexWrap: "wrap", gap: "0.5rem" }}>
        <h2 style={{ fontSize: "1.25rem", fontWeight: 700, margin: 0 }}><span aria-hidden="true">🔑</span> מפתחות API אישיים</h2>
        <span className="text-muted" style={{ fontSize: "0.85rem" }}>{keys.filter((k) => k.status === "active").length} פעילים</span>
      </div>

      <div className="text-sm" style={{ marginTop: "0.5rem", color: "var(--text-muted)", lineHeight: 1.6 }}>
        מפתח לשרת של מי שמזרים נתונים מהאתר: נשלח כ-<code dir="ltr">X-API-Key</code> או{" "}
        <code dir="ltr">Authorization: Bearer</code>, ופותח רק את משפחות ה-REST ושרתי ה-MCP שסומנו לו
        (לעולם לא SQL חופשי או ניהול). המפתח מוצג פעם אחת בלבד; נשמר רק הגיבוב שלו.
        ביטול נכנס לתוקף בתוך כ-30 שניות. התיעוד לציבור: <a href="/api#api-keys">/api#api-keys</a>.
      </div>

      <form onSubmit={mint} style={{ display: "flex", gap: "0.5rem", flexWrap: "wrap", alignItems: "center", margin: "0.85rem 0" }}>
        <input aria-label="שם המפתח (למי ולמה)" required value={label} onChange={(e) => setLabel(e.target.value)}
          placeholder="שם המפתח — למי ולמה" maxLength={120} style={{ ...input, flex: "1 1 14rem" }} />
        <fieldset style={{ border: "none", padding: 0, margin: 0, display: "flex", gap: "0.6rem", flexWrap: "wrap" }}>
          <legend className="sr-only">הרשאות</legend>
          {(opts?.scopes ?? []).map((s) => (
            <label key={s.id} style={{ fontSize: "0.82rem", display: "inline-flex", gap: "0.25rem", alignItems: "center" }}>
              <input type="checkbox" checked={scopes.includes(s.id)}
                onChange={(e) => setScopes(e.target.checked ? [...scopes, s.id] : scopes.filter((x) => x !== s.id))} />
              {s.label}
            </label>
          ))}
        </fieldset>
        <select aria-label="רמת קצב" value={tier} onChange={(e) => setTier(e.target.value)} style={input}>
          {(opts?.tiers ?? []).map((t) => (
            <option key={t.id} value={t.id}>{t.id} (×{t.multiplier})</option>
          ))}
        </select>
        <input aria-label="תפוגה בימים (ריק = ללא תפוגה)" type="number" min={1} max={3650} value={days}
          onChange={(e) => setDays(e.target.value)} placeholder="תפוגה בימים" style={{ ...input, width: "8rem" }} />
        <button className="btn-primary" type="submit" disabled={busy || scopes.length === 0} style={{ padding: "0.4rem 1rem", fontSize: "0.85rem" }}>
          {busy ? "מנפיק…" : "הנפק מפתח"}
        </button>
      </form>

      {minted && (
        <div role="alert" style={{ border: "2px solid var(--success)", borderRadius: "8px", padding: "0.75rem 1rem", marginBottom: "0.85rem", background: "#ecfdf5" }}>
          <div style={{ fontWeight: 700, marginBottom: "0.35rem" }}>המפתח "{minted.label}" — העתיקו אותו עכשיו, הוא לא יוצג שוב:</div>
          <div style={{ display: "flex", gap: "0.5rem", flexWrap: "wrap", alignItems: "center" }}>
            <code dir="ltr" style={{ userSelect: "all", background: "#fff", padding: "0.3rem 0.5rem", borderRadius: "4px", wordBreak: "break-all" }}>{minted.key}</code>
            <button type="button" onClick={copy} style={{ ...input, cursor: "pointer" }}>{copied ? "הועתק ✓" : "העתק"}</button>
            <button type="button" onClick={() => setMinted(null)} style={{ ...input, cursor: "pointer" }}>שמרתי, הסתר</button>
          </div>
        </div>
      )}

      {err && <div className="text-sm" style={{ color: "var(--danger)", marginBottom: "0.5rem" }}>{err}</div>}

      {loading ? (
        <div className="empty-state" style={{ padding: "1.5rem" }}>טוען…</div>
      ) : keys.length === 0 ? (
        <div className="empty-state" style={{ padding: "1.5rem" }}>אין עדיין מפתחות.</div>
      ) : (
        <div tabIndex={0} role="region" aria-label="מפתחות API" className="scroll-region" style={{ overflowX: "auto" }}>
          <table style={{ width: "100%", borderCollapse: "collapse", fontSize: "0.85rem" }}>
            <thead>
              <tr style={{ textAlign: "right", color: "var(--text-muted)", borderBottom: "2px solid var(--border)" }}>
                <th scope="col" style={cell}>שם</th>
                <th scope="col" style={cell}>מפתח</th>
                <th scope="col" style={cell}>סטטוס</th>
                <th scope="col" style={cell}>הרשאות</th>
                <th scope="col" style={cell}>רמה</th>
                <th scope="col" style={cell}>קריאות 30 יום (REST / MCP)</th>
                <th scope="col" style={cell}>שימוש אחרון</th>
                <th scope="col" style={cell}>תפוגה</th>
                <th scope="col" style={cell}>פעולות</th>
              </tr>
            </thead>
            <tbody>
              {keys.map((k) => {
                const st = STATUS[k.status];
                const live = k.status === "active";
                return (
                  <tr key={k.id} style={{ borderBottom: "1px solid var(--border)", opacity: live ? 1 : 0.55 }}>
                    <td style={cell}>{k.label}</td>
                    <td style={cell}><code dir="ltr">{k.key_prefix}…</code></td>
                    <td style={cell}>
                      <span style={{ padding: "0.1rem 0.5rem", borderRadius: "999px", fontSize: "0.75rem", fontWeight: 600, background: st.bg, color: st.fg }}>{st.label}</span>
                    </td>
                    <td style={{ ...cell, fontSize: "0.78rem" }}>{k.scopes.map(scopeLabel).join(" · ")}</td>
                    <td style={cell}>
                      {live ? (
                        <select value={k.tier} onChange={(e) => changeTier(k, e.target.value)} aria-label={`רמה עבור ${k.label}`}
                          style={{ padding: "0.15rem 0.4rem", fontSize: "0.78rem", border: "1px solid var(--border)", borderRadius: "4px" }}>
                          {(opts?.tiers ?? []).map((t) => <option key={t.id} value={t.id}>{t.id}</option>)}
                        </select>
                      ) : k.tier}
                    </td>
                    <td style={{ ...cell, fontVariantNumeric: "tabular-nums" }}>
                      {k.rest_calls_30d.toLocaleString()} / {k.mcp_calls_30d.toLocaleString()}
                    </td>
                    <td style={cell}>{fmt(k.last_used_at)}</td>
                    <td style={cell}>{k.status === "revoked" ? `בוטל ${fmt(k.revoked_at)}` : fmt(k.expires_at)}</td>
                    <td style={cell}>
                      {live && (
                        <span style={{ display: "inline-flex", gap: "0.4rem" }}>
                          <button type="button" onClick={() => rename(k)} style={{ fontSize: "0.75rem", cursor: "pointer" }}>שינוי שם</button>
                          <button type="button" onClick={() => revoke(k)} style={{ fontSize: "0.75rem", cursor: "pointer", color: "#941A1A" }}>ביטול</button>
                        </span>
                      )}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}
