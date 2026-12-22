import { FeedbackProduct, FeedbackStatus, FeedbackVerdict } from "../api/client";

// Hebrew labels shared by the public /feedback page and the admin tab.
export const PRODUCT_LABEL: Record<FeedbackProduct, string> = {
  over: "גרסאות לעם",
  omap: "מפה לעם",
  both: "גרסאות לעם ומפה לעם",
};

export const VERDICT_LABEL: Record<FeedbackVerdict, string> = {
  correct: "נכון",
  partly: "נכון חלקית",
  incorrect: "לא נכון",
  unclear_docs: "אי-הבנה בגלל תיעוד לא ברור",
  open: "בבדיקה",
};

export const STATUS_LABEL: Record<FeedbackStatus, string> = {
  received: "התקבל",
  in_progress: "בטיפול",
  done: "טופל",
  declined: "לא יטופל",
};
