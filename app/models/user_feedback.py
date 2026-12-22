"""Feedback from users and agents, documented in public at /feedback.

An admin writes one row per piece of feedback: what was raised (in our words,
not a copy of the message), how it checked out, and what was done about it.
The row stays a draft until ``published`` is set.

Who wrote is private by default. ``reporter_name`` is filled only when the
person asked to be named, and even then the public API shows it only while
``reporter_public`` is true (app/api/user_feedback.py). Never store contact
details (an email, a phone) here: the table is the public record, not an inbox.
"""
import uuid
from datetime import date, datetime, timezone

from sqlalchemy import Boolean, Date, DateTime, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base


class UserFeedback(Base):
    __tablename__ = "user_feedback"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    received_on: Mapped[date] = mapped_column(Date, nullable=False)
    # over | omap (מפה לעם) | both
    product: Mapped[str] = mapped_column(String(16), nullable=False, default="over")
    topic: Mapped[str] = mapped_column(String(200), nullable=False)
    # What was raised, paraphrased for the public page.
    summary: Mapped[str] = mapped_column(Text, nullable=False)
    # Shown only when reporter_public: a name or a role ("חוקר במשרד החקלאות").
    reporter_name: Mapped[str | None] = mapped_column(String(200))
    reporter_public: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    # correct | partly | incorrect | unclear_docs | open
    verdict: Mapped[str] = mapped_column(String(24), nullable=False, default="open")
    # received | in_progress | done | declined
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="received")
    # What we did or will do.
    response: Mapped[str | None] = mapped_column(Text)
    # A PR, a commit or the page that changed.
    link: Mapped[str | None] = mapped_column(String(500))
    published: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
        default=lambda: datetime.now(timezone.utc))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
        default=lambda: datetime.now(timezone.utc))
    updated_by: Mapped[str | None] = mapped_column(String(255))
