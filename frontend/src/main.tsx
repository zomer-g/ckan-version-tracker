import React from "react";
import ReactDOM from "react-dom/client";
import { BrowserRouter } from "react-router-dom";
import App from "./App";
import ErrorBoundary from "./components/ErrorBoundary";
import "./i18n";
import "./index.css";

// Last resort: a render error anywhere used to blank the whole page.
function AppCrashed() {
  return (
    <div dir="rtl" style={{ padding: "3rem 1.5rem", textAlign: "center", fontFamily: "inherit" }}>
      <h1 style={{ fontSize: "1.5rem", marginBottom: "1rem" }}>משהו השתבש בטעינת הדף</h1>
      <p style={{ marginBottom: "1.5rem" }}>אפשר לטעון את הדף מחדש, או לחזור לדף הבית.</p>
      <button type="button" onClick={() => window.location.reload()} style={{ marginInlineEnd: "1rem" }}>
        טעינה מחדש
      </button>
      <a href="/">לדף הבית</a>
    </div>
  );
}

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <ErrorBoundary label="app" fallback={<AppCrashed />}>
      <BrowserRouter>
        <App />
      </BrowserRouter>
    </ErrorBoundary>
  </React.StrictMode>
);
