"""The last result of a whole-table aggregate (app/services/stored_aggregates.py)."""
from datetime import datetime, timezone

from sqlalchemy import DateTime, String
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base


class StoredAggregate(Base):
    __tablename__ = "stored_aggregates"

    key: Mapped[str] = mapped_column(String(80), primary_key=True)
    # What the source table's contents were when the value was computed.
    mark: Mapped[list | None] = mapped_column(JSONB)
    value: Mapped[dict | list] = mapped_column(JSONB, nullable=False)
    computed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
        default=lambda: datetime.now(timezone.utc))
