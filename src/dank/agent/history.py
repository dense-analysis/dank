"""Save a summary before delivery and acknowledge each webhook separately."""

from collections.abc import Awaitable, Callable

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from dank.agent.notifications import Notification, Report, Window
from dank.db.models.briefings import BriefingRow


class Briefings:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self.sessions = sessions

    async def prepare(
        self, window: Window, generate: Callable[[], Awaitable[Report]],
    ) -> Report:
        async with self.sessions.begin() as session:
            # Concurrent launches wait on the same unique window. A failed
            # generation rolls the placeholder back before another job sees it.
            inserted = await session.scalar(insert(BriefingRow).values(
                window_start=window.start, window_end=window.end,
                markdown="", pending={},
            ).on_conflict_do_nothing().returning(BriefingRow.window_end))
            row = await session.get_one(BriefingRow, tuple(window))

            if inserted is not None:
                report = await generate()
                row.markdown = report.markdown
                row.pending = {
                    k: v.model_dump(mode="json")
                    for k, v in report.alerts.items()
                }

                return report

            return Report(row.markdown, {
                k: Notification.model_validate(v)
                for k, v in row.pending.items()
            })

    async def deliver(
        self, window: Window, alert_id: str,
        send: Callable[[Notification], Awaitable[None]],
    ) -> None:
        async with self.sessions.begin() as session:
            row = await session.get_one(
                BriefingRow, tuple(window), with_for_update=True,
            )

            if alert_id in row.pending:
                await send(Notification.model_validate(row.pending[alert_id]))
                row.pending = {
                    k: v for k, v in row.pending.items() if k != alert_id
                }


async def latest_briefing(session: AsyncSession) -> BriefingRow | None:
    return await session.scalar(
        select(BriefingRow).order_by(
            BriefingRow.window_end.desc(), BriefingRow.window_start.desc(),
        ).limit(1),
    )
