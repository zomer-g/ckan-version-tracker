import uuid
from datetime import datetime, timezone

from sqlalchemy import Boolean, DateTime, ForeignKey, Integer, String, Text, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship, validates

from app.database import Base


class TrackedDataset(Base):
    __tablename__ = "tracked_datasets"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    ckan_id: Mapped[str] = mapped_column(String(255), nullable=False)
    ckan_name: Mapped[str] = mapped_column(String(255), nullable=False)
    resource_id: Mapped[str | None] = mapped_column(String(255))
    title: Mapped[str] = mapped_column(String(1000), nullable=False)
    organization: Mapped[str | None] = mapped_column(String(255))
    organization_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("organizations.id", ondelete="SET NULL"), nullable=True, index=True
    )
    odata_dataset_id: Mapped[str | None] = mapped_column(String(255))
    poll_interval: Mapped[int] = mapped_column(Integer, default=3600)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)
    status: Mapped[str] = mapped_column(String(20), default="active")
    source_type: Mapped[str] = mapped_column(String(20), default="ckan")  # "ckan" | "scraper" | "govmap"
    source_url: Mapped[str | None] = mapped_column(String(1000))
    scraper_config: Mapped[dict | None] = mapped_column(JSONB)
    storage_mode: Mapped[str] = mapped_column(String(20), default="full_snapshot")  # "full_snapshot" | "append_only"
    appendonly_resource_id: Mapped[str | None] = mapped_column(String(255))
    last_polled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_modified: Mapped[str | None] = mapped_column(String(50))
    last_error: Mapped[str | None] = mapped_column(Text)
    # When last_error was recorded. Set by the validator below, so every writer
    # keeps it. A failed worker run writes here too (services/run_problems).
    last_error_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # When the SOURCE was confirmed gone — the publisher retired the page/layer
    # this dataset tracks. NULL means present (or never checked). Set only on a
    # verdict the scraper reached with certainty (for GovMap: the catalog was
    # fetched successfully AND the layer id is absent from it — a catalog
    # timeout, or a layer that IS listed, produces a different, transient
    # error), and cleared the moment a version lands again. Holds the FIRST
    # detection, so the badge can say how long it has been gone.
    #
    # Deliberately NOT a `status` value: a removed source is the case where the
    # archive matters MOST, so these datasets must stay listed and readable.
    # `status='duplicate'` hides a row; this one is meant to be seen.
    source_gone_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # A reason to distrust the LATEST version's contents, in reader-facing
    # Hebrew. NULL = no known problem. Set when a scrape "succeeds" by every
    # count we have and still produces something a reader would be misled by —
    # measured case: קווי גובה 50 ס"מ came back with 93,866 of 93,866 declared
    # features, matching the source exactly, having replaced 93,436 contour
    # LINES with points. Row counts cannot see that; a reader downloading it
    # would not either.
    #
    # Two sources feed it: the worker can declare one in scrape_metadata
    # (`quality_warning`), and push-version derives one from the version history
    # when an engine downgrade happens. Cleared as soon as a version lands with
    # neither.
    import_warning: Mapped[str | None] = mapped_column(Text)
    import_warning_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # Subset of source resource IDs to mirror. NULL = legacy "track all".
    resource_ids: Mapped[list[str] | None] = mapped_column(JSONB)
    # [{id,name,format}, …] resources that exist at the source but aren't
    # in resource_ids. Populated by the poll job, dismissed by the admin.
    new_resources_at_source: Mapped[list[dict] | None] = mapped_column(JSONB)
    # Probe baselines used by conditional_archiver to decide whether to
    # short-circuit the full download. See migration 017 for shape.
    resource_probes: Mapped[dict | None] = mapped_column(JSONB)
    # Content field-flags: boolean metadata describing what KINDS of columns the
    # tracked table has, e.g. {"has_locality": true}. Dataset metadata (like
    # title/source), NOT rows and NOT tags. Computed + merged additively by
    # app/services/field_flags.py (migration 043).
    # No "::jsonb" cast on the default: Postgres coerces the literal to jsonb
    # for a jsonb column anyway, and the cast is a syntax error in every other
    # dialect — it broke create_all() on the SQLite DBs the tests build.
    field_flags: Mapped[dict] = mapped_column(
        JSONB, nullable=False, server_default=text("'{}'"), default=dict
    )
    # Format codes of the files this dataset's versions hold, e.g.
    # ["csv", "geojson"]; derived by app/services/dataset_facets.py (migration
    # 076). file_formats_at = when last derived, NULL = not yet.
    file_formats: Mapped[list] = mapped_column(
        JSONB, nullable=False, server_default=text("'[]'"), default=list
    )
    file_formats_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # Human names of the files this dataset's versions hold (latest first,
    # capped), so the home search finds a dataset by its files. Derived with
    # file_formats by app/services/dataset_facets.py (migration 081).
    file_names: Mapped[list] = mapped_column(
        JSONB, nullable=False, server_default=text("'[]'"), default=list
    )
    created_by: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("auth.users.id"), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(timezone.utc)
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
    )

    @property
    def is_externally_pushed(self) -> bool:
        """True when versions arrive from a publisher outside the worker fleet.

        The normal life of a scraper dataset is a loop: the scheduler queues a
        ScrapeTask, a fleet worker claims it at /poll, scrapes, and pushes. Some
        sources have no worker in that loop at all — the data is produced
        elsewhere and handed to OVER directly with the worker key, one push per
        run. For those, the loop is not merely unused but actively harmful: a
        task is queued on every poll for work nobody in the fleet can do, gets
        claimed by whichever worker asks first, and fails with "no engine for
        kind=…". Meanwhile push_version's running-task precondition can never be
        satisfied, because nothing ever moves a task to `running`.

        A dataset says so once, at registration, via
        ``scraper_config["push_mode"] == "external"``; the two places that make
        up that loop (poll_job._create_scrape_task and the guard in
        push_version) then both step aside. Anything else — a missing key, a
        different value — behaves exactly as it always has.
        """
        return (self.scraper_config or {}).get("push_mode") == "external"

    @validates("last_error")
    def _redact_last_error(self, _key, value):
        """last_error is served on every public dataset response, and its
        writers store raw exception text (presigned R2 URLs, SQLAlchemy
        ``[SQL: …]`` blocks). One validator covers every writer; the full text
        is in the log, where the writers already put it."""
        from app.services.error_text import public_error_text

        self.last_error_at = datetime.now(timezone.utc) if value else None
        return public_error_text(value)

    versions = relationship("VersionIndex", back_populates="tracked_dataset", cascade="all, delete-orphan")
    tags = relationship(
        "Tag",
        secondary="dataset_tags",
        back_populates="datasets",
        lazy="selectin",
        order_by="Tag.name",
    )
