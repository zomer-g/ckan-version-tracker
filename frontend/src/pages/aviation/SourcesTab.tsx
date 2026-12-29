import { n, useGet, type Layer, type LayerIndex } from "./api";

const RELATED: [string, string, string][] = [
  ["73b2e5e2-4823-45a7-a878-30a52c11438d", "הודעות NOTAM", "רשות שדות התעופה, אתר Aeroinfo"],
  ["bab7cb18-46cc-4ad0-bb4e-821f764b27ca", 'מסמכי הפמ"ת הפנים-ארצי', "רשות התעופה האזרחית"],
  ["8b6a9a32-152c-4e04-a7b0-a294110292bf", "שדות תעופה אזרחיים", "משרד התחבורה"],
  ["de1dc64b-1e1f-4b34-a812-a252fc147684", "מגבלות תעופה לשמירת טבע", "GovMap"],
  ["91b518f8-bf2c-4042-8fc3-092819c6213e", "חשיפה לרעש משדות תעופה", "GovMap"],
];

function Download({ layer: l }: { layer: Layer }) {
  return <a href={`/api/aviation/layers/${l.key}.geojson`} download={`aviation-${l.key}.geojson`}>GeoJSON<span className="sr-only">: {l.title}</span></a>;
}

export default function SourcesTab() {
  const { data, failed } = useGet<LayerIndex>("layers");
  const aip = (data?.layers ?? []).filter((l) => !l.plan);
  const plans = (data?.layers ?? []).filter((l) => l.plan);
  const sum = (k: "records" | "matched" | "review" | "unchecked") => aip.reduce((a, l) => a + l[k], 0);
  return (
    <>
      <h2>מאגרים</h2>
      <ul>{RELATED.map(([id, title, body]) => <li key={id}><a href={`/versions/${id}`}>{title}</a> · {body}</li>)}</ul>
      <p>
        <a href="/api/aviation/notams.geojson" download="aviation-notams.geojson">הודעות ה-NOTAM שבתוקף עכשיו, GeoJSON</a>.
        הקובץ כולל רק הודעות שיש להן מיקום, ולצדן את מועד העדכון האחרון שנשמר.
      </p>
      <h2>שכבות המפה</h2>
      {failed && <p role="alert">רשימת השכבות לא נטענה. רעננו את העמוד.</p>}
      {data && (
        <>
          <p>
            השכבות חולצו אוטומטית מהפמ"ת, מהדורה <bdi>{data.edition}</bdi>, בתוקף מ-26.11.2026. החילוץ נעשה ב-28.12.2026, והשכבות אינן מתעדכנות לבד.
            מתוך {n(sum("records"))} רשומות, {n(sum("matched"))} תאמו למקור נוסף, {n(sum("review"))} דורשות בדיקה ו-{n(sum("unchecked"))} לא נבדקו מול מקור נוסף.
            שום רשומה עוד לא אושרה בידי אדם.
          </p>
          <div style={{ overflowX: "auto" }}>
            <table cellPadding={6}>
              <thead><tr><th>שכבה</th><th>רשומות</th><th>תואמות</th><th>דורשות בדיקה</th><th>לא נבדקו</th><th>הורדה</th></tr></thead>
              <tbody>
                {aip.map((l) => (
                  <tr key={l.key}>
                    <th scope="row" style={{ textAlign: "start" }}>{l.title}</th>
                    <td>{n(l.records)}</td><td>{n(l.matched)}</td><td>{n(l.review)}</td><td>{n(l.unchecked)}</td>
                    <td><Download layer={l} /></td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <p>
            בקובצי ה-GeoJSON הגבולות מופיעים גם במטרים, בשדות <code dir="ltr">lower_m</code> ו-<code dir="ltr">upper_m</code>,
            והשדות <code dir="ltr">lower_ref</code> ו-<code dir="ltr">upper_ref</code> אומרים ממה הגובה נמדד: מהים או מהקרקע.
          </p>
          <h2>מגבלות בנייה ורעש סביב שדות</h2>
          <p>
            השכבות האלה מגיעות מתכניות של מינהל התכנון, לא מהפמ"ת. הנוסח המחייב הוא התכנית עצמה.
            בהרצליה הקווים הם ספרות שלנו מהתשריט, וייתכן שהתכנית כבר אינה בתוקף.
            מישורי הגובה של נתב"ג הם מקובץ ה-GIS הרשמי של תמ"א 2/4, והגבהים מהוראות התכנית.
            שאר השכבות של נתב"ג הן הקווים שפורסמו בשירות המפות של מינהל התכנון: קווי גבול ולא שטחים, בלי ערך של הגובה המותר.
          </p>
          <ul>
            {plans.map((l) => (
              <li key={l.key}><a href={l.dataset_id ? `/versions/${l.dataset_id}` : l.source_url}>{l.title}</a> · {l.plan}, {l.source} · <Download layer={l} /></li>
            ))}
          </ul>
          <h2>מה לא חולץ מהפמ"ת</h2>
          <p>לא חולצו: 99 מפות ותרשימים ו-3 טבלאות שמופיעות במקור כתמונה. ב-12 מסמכים נוספים נשארו קואורדינטות שלא חולצו.</p>
        </>
      )}
    </>
  );
}
