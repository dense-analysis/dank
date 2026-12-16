"""Source use cases, and the repository port they need.

The repository commits each operation, including a full restore, atomically.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable
from typing import NamedTuple, Protocol
from urllib.parse import parse_qsl, urlsplit

from dank.config import Settings
from dank.errors import Conflict, FieldProblem, NotFound
from dank.sources.model import (
    InvalidSource,
    NewSource,
    Source,
    normalized,
    sources_from_settings,
)


class SourceRepository(Protocol):
    async def get(self, source_id: uuid.UUID) -> Source | None: ...

    async def list(self) -> tuple[Source, ...]: ...

    async def add(self, source: Source) -> None:
        """Raises DuplicateSource if another source has its settings."""
        ...

    async def add_all(self, sources: Iterable[Source]) -> None:
        """For the import: all or nothing, and only into an empty table.

        Raises AlreadyImported if any source exists.
        """
        ...

    async def replace_all(self, sources: Iterable[Source]) -> None:
        """Atomically replace all sources, retaining their order and IDs."""
        ...

    async def update(self, source: Source) -> None:
        """Raises NotFound, or DuplicateSource."""
        ...


class DuplicateSource(Conflict):
    code = "duplicate_source"

    def __init__(self) -> None:
        super().__init__("You already have a source with these settings.")


class AlreadyImported(Conflict):
    code = "already_imported"

    def __init__(self) -> None:
        super().__init__("Sources were already imported, so nothing changed.")


class ImportResult(NamedTuple):
    imported: int
    # Sources config.toml listed more than once, which were saved once.
    duplicates: int


async def get_source(
    source_id: uuid.UUID, repository: SourceRepository,
) -> Source:
    source = await repository.get(source_id)

    if source is None:
        raise NotFound("No source has this ID.")

    return source


async def add_source(
    new: NewSource, repository: SourceRepository,
) -> Source:
    source = normalized(new).with_id(uuid.uuid4())
    await repository.add(source)

    return source


async def update_source(
    source: Source, repository: SourceRepository,
) -> Source:
    source = normalized(source)
    await repository.update(source)

    return source


async def import_settings(
    settings: Settings, repository: SourceRepository,
) -> ImportResult:
    """Save config.toml's sources, once per database."""
    problems: list[FieldProblem] = []
    # Keyed by everything but the ID: what the table calls a duplicate.
    unique: dict[tuple[object, ...], Source] = {}
    imported = sources_from_settings(settings, uuid.uuid4)

    for index, source in enumerate(imported):
        try:
            source = normalized(source)
        except InvalidSource as error:
            # config.toml may have skipped entries it couldn't read, so
            # the domain says which source this is too.
            problems.extend(
                problem._replace(
                    path=f"sources.{index}.{problem.path}",
                    message=f"{problem.message} ({source.domain})",
                )
                for problem in error.fields
            )

            continue

        unique.setdefault(tuple(source)[1:], source)

    if problems:
        raise InvalidSource(
            problems,
            "Some sources in config.toml can't be imported, so nothing was.",
        )

    await repository.add_all(unique.values())

    return ImportResult(len(unique), len(imported) - len(unique))


def _check_portable_url(value: str) -> None:
    # Feed URLs may carry HTTP credentials even though configuration and
    # password-file fields are absent from the export schema.
    if not value.lower().startswith(("https://", "http://")):
        return

    try:
        url = urlsplit(value)
        parameters = {
            key.lower().replace("-", "_")
            for component in (url.query, url.fragment)
            for key, _ in parse_qsl(component, keep_blank_values=True)
        }
    except ValueError:
        raise InvalidSource([], "A source contains an invalid URL.") from None

    if (url.username is not None or parameters.intersection({
        "auth", "authorization", "password", "passwd", "token", "access_token",
        "refresh_token", "id_token", "client_secret", "api_key", "apikey",
        "key", "signature", "sig", "x_amz_security_token", "x_goog_signature",
        "x_amz_credential", "x_amz_signature", "secret", "session",
    })):
        raise InvalidSource(
            [], "Remove credentials from source URLs before transfer.",
        )


def _check_portable_source(source: Source) -> None:
    for target in (*source.accounts, *source.feeds):
        _check_portable_url(target.value)

    for adapter in source.adapters or ():
        for target in adapter.feeds or ():
            _check_portable_url(target.value)


async def export_sources(repository: SourceRepository) -> tuple[Source, ...]:
    sources = await repository.list()

    for source in sources:
        _check_portable_source(source)

    return sources


async def restore_sources(
    sources: Iterable[Source], repository: SourceRepository,
) -> int:
    """Validate the entire backup before replacing any destination rows."""
    rows: list[Source] = []
    ids: set[uuid.UUID] = set()
    configs: set[tuple[object, ...]] = set()

    for index, source in enumerate(sources):
        try:
            source = normalized(source)
            _check_portable_source(source)
        except InvalidSource as error:
            raise InvalidSource([
                field._replace(path=f"sources.{index}.{field.path}")
                for field in error.fields
            ], str(error)) from error

        if source.id in ids:
            raise InvalidSource([FieldProblem(
                f"sources.{index}.id", "duplicate_id",
                "Another source in this backup has the same ID.",
            )])

        # The database compares settings independently of ID and enabled.
        config = tuple(source)[2:]

        if config in configs:
            raise DuplicateSource

        ids.add(source.id)
        configs.add(config)
        rows.append(source)

    await repository.replace_all(rows)

    return len(rows)
