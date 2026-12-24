import { useEffect, useMemo, useState } from "react";

import {
  userFeedback,
  FeedbackEntry,
  FeedbackProduct,
  FeedbackStatus,
  FeedbackVerdict,
} from "../api/client";
import { PRODUCT_LABEL, STATUS_LABEL, VERDICT_LABEL } from "../data/feedbackLabels";
import { useDocumentTitle } from "../hooks/useDocumentTitle";

// The public record of feedback on OVER and מפה לעם: what was raised, how it
// checked out, and what was done. An admin writes the entries (admin tab
// "פידבק"); the API sends the reporter's name only when they asked to be named.

const STATUS_STYLE: Record<FeedbackStatus, React.CSSProperties> = {
  received: { background: "var(--surface-2, var(--surface))" },
  in_progress: { background: "var(--tint-warn-bg, #fef3c7)" },
  done: { background: "var(--tint-good-bg)", color: "var(--success)" },
  declined: { background: "var(--surface-2, var(--surface))", color: "var(--text-muted)" },
};

function fmtDate(iso: string): string {
  return new Date(iso + "T00:00:00").toLocaleDateString("he-IL", {
    day: "numeric", month: "long", year: "numeric",
  });
}

function isExternal(href: string): boolean {
  return /^https?:\/\//.test(href);
}

function Entry({ e }: { e: FeedbackEntry }) {
  const dl: React.CSSProperties = { margin: "0.75rem 0 0", display: "grid", gap: "0.5rem" };
  const dt: React.CSSProperties = { fontWeight: 600, color: "var(--text-muted)", fontSize: "0.85rem" };
  const dd: React.CSSProperties = { margin: 0, lineHeight: 1.7, whiteSpace: "pre-line" };
  const badge: React.CSSProperties = { fontSize: "0.72rem", border: "1px solid var(--border)" };
  return (
    <article className="about-card" aria-labelledby={`fb-${e.id}`}>
      <div style={{ display: "flex", flexWrap: "wrap", alignItems: "center", gap: "0.5rem 0.75rem" }}>
        <span className="badge" style={{ ...badge, ...STATUS_STYLE[e.status] }}>{STATUS_LABEL[e.status]}</span>
        <span className="badge" style={{ ...badge, background: "var(--surface-2, var(--surface))" }}>
          {PRODUCT_LABEL[e.product]}
        </span>
        <span className="text-sm text-muted">
          <time dateTime={e.received_on}>{fmtDate(e.received_on)}</time>
          {" · "}
          {e.reporter_name ? e.reporter_name : "פונה שביקש לא להיות מזוהה"}
        </span>
      </div>
      <h2 id={`fb-${e.id}`} style={{ fontSize: "1.1rem", margin: "0.6rem 0 0" }}>{e.topic}</h2>
      <dl style={dl}>
        <div>
          <dt style={dt}>מה הועלה</dt>
          <dd style={dd}>{e.summary}</dd>
        </div>
        <div>
          <dt style={dt}>מה מצאנו</dt>
          <dd style={dd}>{VERDICT_LABEL[e.verdict]}</dd>
        </div>
        {e.response && (
          <div>
            <dt style={dt}>מה עשינו</dt>
            <dd style={dd}>{e.response}</dd>
          </div>
        )}
        {e.link && (
          <div>
            <dt style={dt}>קישור</dt>
            <dd style={dd}>
              {isExternal(e.link) ? (
                <a href={e.link} target="_blank" rel="noopener noreferrer">
                  {e.link}
                  <span className="sr-only"> (נפתח בחלון חדש)</span>
                </a>
              ) : (
                <a href={e.link}>{e.link}</a>
              )}
            </dd>
          </div>
        )}
      </dl>
    </article>
  );
}

export default function FeedbackPage() {
  useDocumentTitle("פידבק משתמשים");
  const [items, setItems] = useState<FeedbackEntry[] | null>(null);
  const [error, setError] = useState("");
  const [product, setProduct] = useState<"" | FeedbackProduct>("");

  useEffect(() => {
    userFeedback
      .list()
      .then((r) => setItems(r.items))
      .catch((e) => setError(e?.message || "שגיאה בטעינת הפידבק"));
  }, []);

  const shown = useMemo(
    () => (items ?? []).filter((e) => !product || e.product === product || e.product === "both"),
    [items, product],
  );

  return (
    <div className="container mt-3" style={{ maxWidth: "52rem" }}>
      <div className="page-header">
        <h1>פידבק משתמשים</h1>
        <p className="text-muted" style={{ marginTop: "0.35rem", lineHeight: 1.7 }}>
          כאן אנחנו מתעדים בפומבי הערות שקיבלנו על גרסאות לעם ועל מפה לעם: מה הועלה, מה מצאנו
          כשבדקנו ומה עשינו בעקבות זה. את דברי הפונים אנחנו מסכמים במילים שלנו. שם הפונה מופיע רק
          אם ביקש זאת.
        </p>
      </div>

      <div className="flex mb-2" style={{ gap: "0.4rem", alignItems: "center" }}>
        <label className="text-sm text-muted" htmlFor="fb-product">מוצר:</label>
        <select id="fb-product" value={product} onChange={(e) => setProduct(e.target.value as "" | FeedbackProduct)}>
          <option value="">הכול</option>
          <option value="over">{PRODUCT_LABEL.over}</option>
          <option value="omap">{PRODUCT_LABEL.omap}</option>
        </select>
      </div>

      {error && <p role="alert" className="text-muted">{error}</p>}
      {!error && items === null && <p className="text-muted" aria-live="polite">טוען…</p>}
      {items !== null && shown.length === 0 && <p className="text-muted">עדיין אין כאן פידבק.</p>}
      <div style={{ display: "grid", gap: "1rem" }}>
        {shown.map((e) => <Entry key={e.id} e={e} />)}
      </div>
    </div>
  );
}
