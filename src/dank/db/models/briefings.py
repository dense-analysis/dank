"""One completed briefing and its outstanding deliveries per UTC window."""

from datetime import datetime
from typing import Any

from sqlalchemy import DateTime, Text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from dank.db.models import Base


class BriefingRow(Base):
    __tablename__ = "agent_briefings"

    window_start: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), primary_key=True,
    )
    window_end: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), primary_key=True,
    )
    markdown: Mapped[str] = mapped_column(Text)
    pending: Mapped[dict[str, Any]] = mapped_column(JSONB)
