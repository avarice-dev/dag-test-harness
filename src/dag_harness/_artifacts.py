from __future__ import annotations

import re
from collections.abc import Iterable
from pathlib import Path
from tempfile import NamedTemporaryFile

_PORTABLE_ID = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9_.-]{0,119}")
_RESERVED_NAMES = {"CON", "PRN", "AUX", "NUL"} | {
    f"{prefix}{number}" for prefix in ("COM", "LPT") for number in range(10)
}


def artifact_names(step_ids: Iterable[str]) -> dict[str, str]:
    names = {}
    used = set()
    for index, step_id in enumerate(step_ids, start=1):
        name = f"{step_id}.json"
        if (
            not _PORTABLE_ID.fullmatch(step_id)
            or step_id.split(".", 1)[0].upper() in _RESERVED_NAMES
            or name.casefold() in used
        ):
            name = f"~{index}.json"
        names[step_id] = name
        used.add(name.casefold())
    return names


def publish_artifact(path: Path, payload: str) -> None:
    temporary_path: Path | None = None
    try:
        with NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, delete=False
        ) as temporary:
            temporary_path = Path(temporary.name)
            temporary.write(payload)
        temporary_path.replace(path)
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)
