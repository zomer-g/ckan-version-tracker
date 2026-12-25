"""The queue of building models to make (app/api/building_jobs.py), and what the
language model cost."""
import uuid
from datetime import datetime

from sqlalchemy import Boolean, DateTime, Float, Integer, String
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base


class BuildingModelJob(Base):
    __tablename__ = "building_model_jobs"

    id: Mapped[str] = mapped_column(String(32), primary_key=True)    # the map site's request
    city: Mapped[str] = mapped_column(String(24), nullable=False)
    tik: Mapped[str] = mapped_column(String(40), nullable=False)
    # wait | busy | mark | answer | failed
    state: Mapped[str] = mapped_column(String(12), nullable=False)
    step: Mapped[str] = mapped_column(String(8), nullable=False)     # read | model
    lease: Mapped[str | None] = mapped_column(String(60))
    beat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    tries: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    note: Mapped[str | None] = mapped_column(String(120))
    err: Mapped[str | None] = mapped_column(String(300))
    context: Mapped[dict | None] = mapped_column(JSONB)
    doc: Mapped[list | None] = mapped_column(JSONB)
    # Up to 24 small pictures; read only when they are asked for.
    sheets: Mapped[list | None] = mapped_column(JSONB, deferred=True)
    marks: Mapped[dict | None] = mapped_column(JSONB)
    scale: Mapped[int | None] = mapped_column(Integer)
    ask: Mapped[dict | None] = mapped_column(JSONB)
    answer: Mapped[dict | None] = mapped_column(JSONB)
    crops: Mapped[list | None] = mapped_column(JSONB)
    plans: Mapped[list] = mapped_column(JSONB, nullable=False, default=list)
    usd: Mapped[float] = mapped_column(Float, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class BuildingModelSpend(Base):
    """One paid call. ``open``: its real price is not known, so it counts at the highest."""
    __tablename__ = "building_model_spend"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    ref: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    usd: Mapped[float] = mapped_column(Float, nullable=False)
    open: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, index=True)
