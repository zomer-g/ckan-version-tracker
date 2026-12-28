"""The library of crime sources: one row per sheet, dataset or documents package.

Revision ID: 095
Revises: 094
Create Date: 2026-12-28

Only the table is made here. It is filled from app/data/crime_sources.csv by
app/services/crime/sources.load, when an admin asks for it.
"""
from alembic import op

revision = "095"
down_revision = "094"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE TABLE IF NOT EXISTS app.crime_sources (
            key                varchar(200) PRIMARY KEY,
            source_id          varchar(80)  NOT NULL,
            kind               varchar(16)  NOT NULL,
            tier               varchar(16)  NOT NULL,
            title              text         NOT NULL,
            file               text,
            sheet              text,
            link               text         NOT NULL,
            body               text,
            uploader           text,
            years              varchar(40),
            year_from          integer,
            year_to            integer,
            rows               integer,
            units              text,
            areas              text,
            grain              varchar(40),
            classification     text,
            format             text,
            coverage           text,
            preference         varchar(16),
            preference_reason  text,
            copy_of            varchar(200),
            notes              text,
            checked            varchar(8)   NOT NULL,
            file_modified      varchar(32),
            files              integer,
            sql_table          text
        )
    """)
    op.execute("CREATE INDEX IF NOT EXISTS ix_crime_sources_source_id "
               "ON app.crime_sources (source_id)")
    op.execute("REVOKE ALL ON TABLE app.crime_sources FROM PUBLIC")


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS app.crime_sources")
