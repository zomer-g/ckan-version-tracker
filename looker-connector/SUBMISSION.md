# חבילת ההגשה — Partner Connector ב-Looker Studio

מצב נכון ל-10.12.2026. כל שורה סומנה ✅ רק אחרי בדיקה ישירה באותו יום.

## מה כבר מוכן (נבדק)

| דרישה של גוגל | מצב | איך נבדק |
|---|---|---|
| המקור `OVER` ברישום ds-data-registry | ✅ PR #1282 מוזג ב-10.12.2026; `sources/over.json` עם `"id": "OVER"` | `gh api` על הריפו של גוגל |
| `sources: ["OVER"]` במניפסט | ✅ תואם את הרישום | `src/appsscript.json` |
| שם ≤ 28 תווים, בלי "connector", בלי אימוג'י | ✅ "גרסאות לעם — OVER" (17 תווים) | |
| `shortDescription` ≤ 114 תווים, בלי URL | ✅ 82 תווים | |
| `authType`, `feeType`, `privacyPolicyUrl`, `termsOfServiceUrl` | ✅ NONE / FREE / שני עמודים | |
| `addOnUrl`, פרטיות ותנאים באותו דומיין, לא Google Sites | ✅ כולם ב-www.z-g.co.il, ‏HTTP 200, העמוד מקשר לפרטיות ולתנאים ומסביר איך מתחברים | curl + קריאת העמוד |
| `supportUrl` עמוד מאוחסן, לא mailto | ✅ ‏www.z-g.co.il/over-looker-support | |
| `logoUrl` סטטי, בדומיין שלנו, ≥ 48×48 | ✅ ‏over.org.il/connector-logo.png, ‏PNG ‏128×128 | הורדה ובדיקת מידות |
| `oauthScopes` מפורש | ✅ רק `script.external_request` | |
| `urlFetchWhitelist` | ✅ רק `https://over.org.il/` — אין צורך בחריגה בטופס | |
| deployment בשם **Production** על הקוד העדכני | ✅ Production = ‏Version 3 ‏(13.8.2026, הגרסה בלי מפתח בצד הלקוח), ID `AKfycbz8XAR4jVtxxIweaF2lIlDbNZWI9EjY9lUly4dirJzf78wYXFSpqxHCd-xu2yZ4seWF4Q` | עורך Apps Script ← Manage deployments |
| הקוד בעורך = הקוד בריפו | ✅ `api.gs` בעורך הוא הגרסה בלי מפתח | |
| Script Properties ריקים (אין סוד חשוף) | ✅ ריק | Project Settings |
| "Show appsscript.json manifest file in editor" | ✅ מסומן | Project Settings |
| פרויקט GCP מסוג Standard | ✅ ‏over-looker, מס' 1042210751499 | Project Settings |
| שיתוף צפייה עם `data-studio-contrib-qa@googlegroups.com` ו-`data-studio-contrib@google.com` | ✅ לפי GALLERY-PLAN (25.7.2026); לא נבדק מחדש היום | |
| OAuth Client Verification | ✅ In production, Branding verified (לפי GALLERY-PLAN); לא נבדק מחדש היום | |
| תבנית דוח (`templates`) | לא נדרש — הסכמה אינה קבועה (נגזרת מהטבלה/SQL שהמשתמש בוחר) | דרישות גוגל |
| הודעות שגיאה ברורות | ✅ `newUserError` בכל כשל: בלי טבלה/SQL, שגיאת שרת עם הפירוט, שדות שהשתנו | `src/*.gs` |

הערה על "paging": ל-Looker Studio אין פרוטוקול דפדוף ב-`getData` — כל קריאה
מחזירה את כל השורות. המחבר מגביל ל-10,000 כברירת מחדל ועד 50,000, ומחזיר רק
100 שורות כש-Looker מבקש דגימה (`sampleExtraction`).

## ⚠️ פער אחד שנמצא — לתקן לפני ההגשה

העמוד הציבורי **www.z-g.co.il/over-looker** (ה-`addOnUrl` — הדבר הראשון שהבודקים
פותחים) מקשר ל-deployment הישן **"v1 - public release"** ‏(Version 1, ‏24.7.2026,
‏ID ‏`AKfycbysYq…`). הקוד של v1 קורא מפתח מ-Script Properties, שכעת ריקים — כך
שמי שלוחץ על הכפתור בעמוד מקבל שגיאה ("ה-connector אינו מוגדר"), ולא את המחבר
העובד. ה-Production התקין (`AKfycbz8XAR4…`) כבר מופיע בעמוד ה-API של over.org.il.

תיקון (שני צעדים):
1. בריפו **Z-G**, בקובץ `src/lib/extension-pages-manifest.ts` (שורה ~1413):
   להחליף את ה-ID ‏`AKfycbysYqW5DXT1fSzmMeOEN6lQfOCz-CF8gTA3rDcyqi7tk59buf9MEmMDpvGnFZ0AVqyVAA`
   ב-`AKfycbz8XAR4jVtxxIweaF2lIlDbNZWI9EjY9lUly4dirJzf78wYXFSpqxHCd-xu2yZ4seWF4Q`
   ולפרוס את האתר. (עותק המקור כאן, `site-pages/over-looker.md`, כבר תוקן.)
2. אחרי שהאתר מעודכן: בעורך Apps Script ← Deploy ← Manage deployments ←
   **v1 - public release** ← Archive. כך לא נשאר אף קישור ציבורי לגרסה שבורה.

## טופס ההגשה

כתובת: https://goo.gl/KvuMcU ← ‏"Publish your Partner Connector in the Data Studio Gallery".
הטופס רב-עמודי. עמוד 1 נקרא; העמודים הבאים נפתחים רק אחרי "Next", ולכן
התשובות להם הוכנו לפי השדות המקובלים — לבדוק מול מה שמופיע בפועל.

### עמוד 1 (נקרא בפועל)

| שאלה | תשובה |
|---|---|
| I confirm I've read and agree to the Data Studio Galleries Terms of Service (Submitter)… | ☑ Confirm — **רק אתה**: זו הסכמה משפטית לתנאי גוגל, בשמך או בשם הארגון |
| I confirm that my connector meets all applicable requirements in the Partner Connector Publishing Requirement list | ☑ Confirm — אחרי תיקון הפער שלמעלה |

### עמודים הבאים (תשובות מוכנות)

| שדה צפוי | ערך |
|---|---|
| Connector name | גרסאות לעם — OVER |
| Company / developer | OVER — גרסאות לעם |
| Company website | https://over.org.il |
| Apps Script project (script ID) | `1onW_9Pibj3SD_4dYbkabXgQbg7sJ-HlifMyyUOnPA3Ri_VISx2nDNxf0` |
| Script editor link | https://script.google.com/home/projects/1onW_9Pibj3SD_4dYbkabXgQbg7sJ-HlifMyyUOnPA3Ri_VISx2nDNxf0/edit |
| Production deployment ID | `AKfycbz8XAR4jVtxxIweaF2lIlDbNZWI9EjY9lUly4dirJzf78wYXFSpqxHCd-xu2yZ4seWF4Q` |
| Direct add link | https://lookerstudio.google.com/datasources/create?connectorId=AKfycbz8XAR4jVtxxIweaF2lIlDbNZWI9EjY9lUly4dirJzf78wYXFSpqxHCd-xu2yZ4seWF4Q |
| Data sources (registry ids) | `OVER` (googledatastudio/ds-data-registry#1282, merged 2026-12-10) |
| GCP project number | 1042210751499 |
| Add-on / Learn more page | https://www.z-g.co.il/over-looker |
| Support page | https://www.z-g.co.il/over-looker-support |
| Privacy policy | https://www.z-g.co.il/over-looker-privacy |
| Terms of service | https://www.z-g.co.il/over-looker-terms |
| Auth type / Fee | NONE / FREE |
| Exception for urlFetchWhitelist | אין צורך — להשאיר ריק (יעד קבוע: `https://over.org.il/`) |
| Template report | אין — סכמה דינמית (נבחרת בהגדרה) |
| Contact email | הכתובת שלך — למלא ביד |
| Test instructions for reviewers | ראו למטה |

### הסבר באנגלית לבודקים (להדביק בשדה תיאור/הערות, אם יש)

> OVER ("Versions for the People", over.org.il) is a non-commercial Israeli
> civic-transparency project that archives Israeli government open data —
> data.gov.il datasets, the Knesset OData database, government resolutions and
> more — and serves it read-only. The connector needs no account or key
> (AuthType NONE). The UI is in Hebrew because the data and its audience are
> Israeli.
>
> To test: add the connector, pick any table in the "טבלה" (Table) list — for
> example the Knesset members table — and click Connect. Optionally paste a
> SELECT query into the "SQL" box instead (it overrides the table). "מקסימום
> שורות" (max rows) defaults to 10,000 and caps at 50,000. Leaving both table
> and SQL empty shows a clear error; an invalid query shows the database's error
> message.

### תיאור בעברית (כבר במניפסט)

- **shortDescription:** דשבורדים על נתונים ציבוריים מישראל: מאגרי ממשלה, הכנסת והחלטות ממשלה, בקריאה בלבד.
- **description:** ראו `src/appsscript.json`.

גוגל לא מציבה דרישת שפה. אם הבודקים יבקשו תיאור באנגלית — להוסיף אותו
ל-`description`, לדחוף, וליצור גרסה חדשה ל-Production (שינוי מניפסט מחייב גרסה).

## מה נשאר — רק אתה

1. לתקן את הקישור ב-Z-G ולפרוס (או לאשר לי לעשות זאת בסשן נפרד על ריפו Z-G).
2. Archive ל-deployment ‏"v1 - public release" (אחרי 1).
3. בדיקה אחרונה מחשבון גוגל אחר (או חלון גלישה בסתר): לפתוח את ה-Direct add
   link, לוודא שאין מסך "Google hasn't verified this app", לבחור טבלה, ‏Connect,
   לראות נתונים.
4. למלא ולשלוח את הטופס https://goo.gl/KvuMcU (שני ה-Confirm בעמוד 1 + הטבלה שלמעלה).
5. לענות למייל הבודקים בהמשך; כל הערה ותיקון — לתעד ב-GALLERY-PLAN.md.
