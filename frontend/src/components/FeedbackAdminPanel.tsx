import { useEffect, useState } from "react";

import { userFeedback, FeedbackAdminEntry, FeedbackInput } from "../api/client";
import { PRODUCT_LABEL, STATUS_LABEL, VERDICT_LABEL } from "../data/feedbackLabels";

// Admin tab "פידבק": write and publish the entries of the public /feedback page.
// The reporter's name is stored only if they asked to be named, and shown only
// while "show the name" is ticked. Never paste an email or a phone number here.

const today = () => new Date().toISOString().slice(0, 10);

const EMPTY: FeedbackInput = {
  received_on: today(),
  product: "over",
  topic: "",
  summary: "",
  reporter_name: null,
  reporter_public: false,
  verdict: "open",
  status: "received",
  response: null,
  link: null,
  published: false,
};

function toInput(e: FeedbackAdminEntry): FeedbackInput {
  const { id: _id, updated_at: _u, updated_by: _b, ...rest } = e;
  return { ...EMPTY, ...rest };
}

export default function FeedbackAdminPanel() {
  const [items, setItems] = useState<FeedbackAdminEntry[]>([]);
  const [editing, setEditing] = useState<string | "new" | null>(null);
  const [form, setForm] = useState<FeedbackInput>(EMPTY);
  const [err, setErr] = useState("");
  const [busy, setBusy] = useState(false);

  const load = () =>
    userFeedback
      .adminList()
      .then((r) => setItems(r.items))
      .catch((e) => setErr(e?.message || String(e)));

  useEffect(() => {
    load();
  }, []);

  const set = <K extends keyof FeedbackInput>(k: K, v: FeedbackInput[K]) => setForm((f) => ({ ...f, [k]: v }));

  const save = async () => {
    setBusy(true);
    setErr("");
    try {
      if (editing === "new") await userFeedback.create(form);
      else if (editing) await userFeedback.update(editing, form);
      setEditing(null);
      await load();
    } catch (e) {
      setErr((e as Error)?.message || String(e));
    } finally {
      setBusy(false);
    }
  };

  const remove = async (id: string) => {
    if (!window.confirm("למחוק את הרשומה? אי אפשר לבטל.")) return;
    try {
      await userFeedback.remove(id);
      if (editing === id) setEditing(null);
      await load();
    } catch (e) {
      setErr((e as Error)?.message || String(e));
    }
  };

  const field: React.CSSProperties = { display: "grid", gap: "0.25rem" };
  const row: React.CSSProperties = { display: "flex", flexWrap: "wrap", gap: "0.75rem" };

  return (
    <div>
      <div className="flex mb-2" style={{ gap: "0.75rem", alignItems: "center", flexWrap: "wrap" }}>
        <h2 style={{ margin: 0 }}>פידבק משתמשים</h2>
        <a href="/feedback" target="_blank" rel="noopener noreferrer">העמוד הציבורי<span className="sr-only"> (נפתח בחלון חדש)</span></a>
        <button className="btn btn-primary" onClick={() => { setForm({ ...EMPTY, received_on: today() }); setEditing("new"); }}>
          רשומה חדשה
        </button>
      </div>
      <p className="text-sm text-muted" style={{ maxWidth: "46rem" }}>
        לסכם במילים שלנו, בלי להעתיק את ההודעה. שם הפונה רק אם ביקש להיות מזוהה, ובלי פרטי קשר.
        רשומה מופיעה בעמוד הציבורי רק כשמסומן "פורסם".
      </p>
      {err && <p role="alert" style={{ color: "var(--tint-bad-fg)" }}>{err}</p>}

      {editing && (
        <form
          className="about-card"
          style={{ display: "grid", gap: "0.75rem", marginBottom: "1rem" }}
          onSubmit={(e) => { e.preventDefault(); save(); }}
        >
          <div style={row}>
            <label style={field}>תאריך קבלה
              <input type="date" required value={form.received_on} onChange={(e) => set("received_on", e.target.value)} />
            </label>
            <label style={field}>מוצר
              <select value={form.product} onChange={(e) => set("product", e.target.value as FeedbackInput["product"])}>
                {Object.entries(PRODUCT_LABEL).map(([k, v]) => <option key={k} value={k}>{v}</option>)}
              </select>
            </label>
            <label style={field}>הכרעה
              <select value={form.verdict} onChange={(e) => set("verdict", e.target.value as FeedbackInput["verdict"])}>
                {Object.entries(VERDICT_LABEL).map(([k, v]) => <option key={k} value={k}>{v}</option>)}
              </select>
            </label>
            <label style={field}>סטטוס
              <select value={form.status} onChange={(e) => set("status", e.target.value as FeedbackInput["status"])}>
                {Object.entries(STATUS_LABEL).map(([k, v]) => <option key={k} value={k}>{v}</option>)}
              </select>
            </label>
          </div>
          <label style={field}>נושא
            <input required maxLength={200} value={form.topic} onChange={(e) => set("topic", e.target.value)} />
          </label>
          <label style={field}>מה הועלה (במילים שלנו)
            <textarea required rows={4} value={form.summary} onChange={(e) => set("summary", e.target.value)} />
          </label>
          <label style={field}>מה עשינו או נעשה
            <textarea rows={3} value={form.response ?? ""} onChange={(e) => set("response", e.target.value)} />
          </label>
          <label style={field}>קישור (PR, קומיט או עמוד)
            <input maxLength={500} value={form.link ?? ""} onChange={(e) => set("link", e.target.value)} placeholder="https://…" />
          </label>
          <div style={row}>
            <label style={field}>שם הפונה (רק אם ביקש)
              <input maxLength={200} value={form.reporter_name ?? ""} onChange={(e) => set("reporter_name", e.target.value)} />
            </label>
            <label style={{ display: "flex", gap: "0.4rem", alignItems: "center" }}>
              <input type="checkbox" checked={form.reporter_public} onChange={(e) => set("reporter_public", e.target.checked)} />
              להציג את השם (הפונה ביקש)
            </label>
            <label style={{ display: "flex", gap: "0.4rem", alignItems: "center" }}>
              <input type="checkbox" checked={form.published} onChange={(e) => set("published", e.target.checked)} />
              פורסם
            </label>
          </div>
          <div className="flex" style={{ gap: "0.5rem" }}>
            <button type="submit" className="btn btn-primary" disabled={busy}>שמירה</button>
            <button type="button" className="btn" onClick={() => setEditing(null)}>ביטול</button>
          </div>
        </form>
      )}

      <div tabIndex={0} role="region" aria-label="רשומות פידבק" className="scroll-region" style={{ overflowX: "auto" }}>
        <table style={{ width: "100%", borderCollapse: "collapse", fontSize: "0.85rem" }}>
          <thead>
            <tr>
              <th>תאריך</th><th>נושא</th><th>מוצר</th><th>הכרעה</th><th>סטטוס</th><th>שם מוצג</th><th>פורסם</th><th />
            </tr>
          </thead>
          <tbody>
            {items.map((e) => (
              <tr key={e.id} style={{ borderTop: "1px solid var(--border)" }}>
                <td>{e.received_on}</td>
                <td>{e.topic}</td>
                <td>{PRODUCT_LABEL[e.product]}</td>
                <td>{VERDICT_LABEL[e.verdict]}</td>
                <td>{STATUS_LABEL[e.status]}</td>
                <td>{e.reporter_public && e.reporter_name ? e.reporter_name : "—"}</td>
                <td>{e.published ? "כן" : "טיוטה"}</td>
                <td style={{ whiteSpace: "nowrap" }}>
                  <button className="btn btn-sm" onClick={() => { setForm(toInput(e)); setEditing(e.id); }}>עריכה</button>{" "}
                  <button className="btn btn-sm" onClick={() => remove(e.id)}>מחיקה</button>
                </td>
              </tr>
            ))}
            {items.length === 0 && (
              <tr><td colSpan={8} className="text-muted">אין עדיין רשומות.</td></tr>
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}
