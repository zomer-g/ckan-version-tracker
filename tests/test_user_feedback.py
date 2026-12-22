"""The public feedback page shows a reporter's name only when they asked to be named."""
import os
import uuid
from datetime import date, datetime, timezone

os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest  # noqa: E402
from pydantic import ValidationError  # noqa: E402

from app.api.user_feedback import FeedbackIn, admin_view, public_view  # noqa: E402
from app.database import APP_TABLES  # noqa: E402
from app.models.user_feedback import UserFeedback  # noqa: E402


def _row(**kw) -> UserFeedback:
    base = dict(
        id=uuid.uuid4(), received_on=date(2026, 12, 22), product="omap",
        topic="שכבת הקרקעות", summary="הצעה לעבור לטקסונומיה", reporter_name="ד\"ר פלוני",
        reporter_public=False, verdict="correct", status="in_progress", response=None,
        link=None, published=True, updated_at=datetime.now(timezone.utc), updated_by="a@b",
    )
    base.update(kw)
    return UserFeedback(**base)


def test_name_is_left_out_unless_the_reporter_asked():
    out = public_view(_row(reporter_public=False))
    assert "reporter_name" not in out
    assert "ד\"ר פלוני" not in repr(out)


def test_name_is_shown_when_the_reporter_asked():
    assert public_view(_row(reporter_public=True))["reporter_name"] == "ד\"ר פלוני"


def test_public_view_never_carries_admin_fields():
    out = public_view(_row(reporter_public=True))
    for k in ("published", "updated_by", "reporter_public"):
        assert k not in out


def test_admin_view_keeps_the_name_and_draft_state():
    out = admin_view(_row(published=False))
    assert out["reporter_name"] == "ד\"ר פלוני" and out["published"] is False


def test_table_is_private_to_the_app_schema():
    assert "user_feedback" in APP_TABLES


@pytest.mark.parametrize("field,value", [
    ("product", "x"), ("verdict", "maybe"), ("status", "lost"), ("link", "javascript:alert(1)"),
])
def test_input_rejects_unknown_values(field, value):
    body = dict(received_on="2026-12-22", topic="t", summary="s")
    body[field] = value
    with pytest.raises(ValidationError):
        FeedbackIn(**body)


def test_blank_name_and_link_become_none():
    b = FeedbackIn(received_on="2026-12-22", topic="t", summary="s", reporter_name="  ", link=" ")
    assert b.reporter_name is None and b.link is None
