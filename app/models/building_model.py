"""Building models and the permit plans they were read from (/projects/models).

``BuildingPlan``  one file of a building file (תיק בניין), as downloaded from the
                  municipal archive. The bytes sit once in object storage under
                  their sha256, so two files that are the same document share them.
``BuildingModel`` one building's volume model: ``body`` is the object the map
                  מפה לעם draws, kept whole. One copy only, no versions: a
                  correction replaces it.
``BuildingModelPlan`` which plans a model was read from, and which pages.
``BuildingFile``  a building file whose plans are kept and open to all, model or not.

See app/api/building_models.py and app/services/building_models.py.
"""
import uuid
from datetime import datetime, timezone

from sqlalchemy import (BigInteger, Boolean, DateTime, Float, ForeignKey, Integer, String, Text,
                        UniqueConstraint)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base


def _now() -> datetime:
    return datetime.now(timezone.utc)


class BuildingPlan(Base):
    __tablename__ = "building_plans"
    __table_args__ = (UniqueConstraint("city", "tik", "sha256", name="uq_building_plans_file"),)

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    city: Mapped[str] = mapped_column(String(24), nullable=False)
    tik: Mapped[str] = mapped_column(String(40), nullable=False)
    # The document's number in its building file, and its id in the archive.
    doc_no: Mapped[str | None] = mapped_column(String(40))
    source_id: Mapped[str | None] = mapped_column(String(80))
    source_url: Mapped[str] = mapped_column(String(600), nullable=False)
    name: Mapped[str | None] = mapped_column(String(400))
    doc_date: Mapped[str | None] = mapped_column(String(20))
    ext: Mapped[str] = mapped_column(String(8), nullable=False)
    pages: Mapped[int | None] = mapped_column(Integer)
    size: Mapped[int] = mapped_column(BigInteger, nullable=False)
    sha256: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    # True once the stored bytes were read back and matched size and sha256.
    ready: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now)


class BuildingFile(Base):
    """A building file (city, tik) published for its plans. A model of it may come later."""
    __tablename__ = "building_files"

    city: Mapped[str] = mapped_column(String(24), primary_key=True)
    tik: Mapped[str] = mapped_column(String(40), primary_key=True)
    name: Mapped[str] = mapped_column(String(300), nullable=False)
    # A settlement of services/building_models.PLACES, else the city.
    place: Mapped[str] = mapped_column(String(24), nullable=False)
    lng: Mapped[float | None] = mapped_column(Float)
    lat: Mapped[float | None] = mapped_column(Float)
    gush: Mapped[int | None] = mapped_column(Integer)
    helka: Mapped[int | None] = mapped_column(Integer)
    source_url: Mapped[str] = mapped_column(String(600), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now)
    updated_by: Mapped[str | None] = mapped_column(String(255))


class BuildingModel(Base):
    __tablename__ = "building_models"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    city: Mapped[str] = mapped_column(String(24), nullable=False)
    name: Mapped[str] = mapped_column(String(300), nullable=False)
    tik: Mapped[str] = mapped_column(String(40), nullable=False)
    year: Mapped[int | None] = mapped_column(Integer)
    lng: Mapped[float] = mapped_column(Float, nullable=False)
    lat: Mapped[float] = mapped_column(Float, nullable=False)
    source_url: Mapped[str] = mapped_column(String(600), nullable=False)
    # draft | published | removed
    status: Mapped[str] = mapped_column(String(12), nullable=False, default="draft")
    # Why a published model has no plan file (services/building_models.may_miss_plan).
    missing_plan: Mapped[str | None] = mapped_column(String(1500))
    body: Mapped[dict] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now)
    updated_by: Mapped[str | None] = mapped_column(String(255))
    # The outer outlines on the ground, [[lng, lat], ...] each (services/building_models.footprint).
    footprint: Mapped[list | None] = mapped_column(JSONB)
    # The same outlines joined into one shape, WKT, made with the parcels.
    outline_wkt: Mapped[str | None] = mapped_column(Text)
    # When its parcels were last looked up; NULL: waiting (services/building_model_links).
    parcels_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # The catalogue (services/building_model_catalog): a key of its FACETS each, never free text.
    place: Mapped[str | None] = mapped_column(String(24))
    basis: Mapped[str | None] = mapped_column(String(16))
    system: Mapped[str | None] = mapped_column(String(16))
    permit: Mapped[str | None] = mapped_column(String(16))
    # A building can have several uses: " home office_trade ", a space around each.
    uses: Mapped[str | None] = mapped_column(String(200))
    period: Mapped[str | None] = mapped_column(String(16))
    storeys: Mapped[str | None] = mapped_column(String(16))
    plan_file: Mapped[str | None] = mapped_column(String(16))
    # The words it is found by, and what its uploader stated instead of the rules.
    search: Mapped[str | None] = mapped_column(String(2000))
    stated: Mapped[dict | None] = mapped_column(JSONB)
    # The building made small, for the pictures of the list (services/building_model_sketch).
    sketch: Mapped[dict | None] = mapped_column(JSONB)
    # What the SQL console shows of it beyond these columns (services/building_model_catalog.facts).
    facts: Mapped[dict | None] = mapped_column(JSONB)
    # The version of the rules the row was filled by; another one or NULL: waiting.
    catalog_rules: Mapped[int | None] = mapped_column(Integer)


class BuildingModelParcel(Base):
    """A parcel the model stands on. Derived, see services/building_model_links."""
    __tablename__ = "building_model_parcels"

    model_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("building_models.id", ondelete="CASCADE"), primary_key=True)
    parcel_key: Mapped[str] = mapped_column(String(40), primary_key=True, index=True)
    gush: Mapped[int] = mapped_column(Integer, nullable=False)
    gush_suffix: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    helka: Mapped[int] = mapped_column(Integer, nullable=False)
    # The part of the building's outline that is inside this parcel, 0 to 1.
    share: Mapped[float] = mapped_column(Float, nullable=False)


class BuildingModelPlan(Base):
    __tablename__ = "building_model_plans"

    model_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("building_models.id", ondelete="CASCADE"), primary_key=True)
    plan_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("building_plans.id"), primary_key=True)
    position: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    # Page numbers from 1. None: the exact page is not recorded.
    pages: Mapped[list | None] = mapped_column(JSONB)
    # What it gave: "תוכנית קומה, חתך".
    role: Mapped[str | None] = mapped_column(String(200))
