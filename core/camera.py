"""Phone capture albums stored as folders on the Camera scratch drive.

Each album is one catalog folder. Pages are numbered ``0001.jpg``, ``0002.jpg``,
and so on. Numbering looks at the whole folder, not one Search page.
"""
from __future__ import annotations

import re
from pathlib import Path, PurePosixPath

from core.catalog import list_subdirs
from core.config import ensure_scratch_drive
from core.db import connect
from core.scratch import ScratchError, batch_dir, sanitize_rel_path

CAMERA_DRIVE_NAME = "Camera"
PAGE_NAME_RE = re.compile(r"^(\d+)\.jpe?g$", re.IGNORECASE)
ALBUM_LIST_LIMIT = 300


def camera_drive_name() -> str:
    """The scratch drive that receives phone captures."""
    return ensure_scratch_drive(CAMERA_DRIVE_NAME)


def sanitize_album_name(raw: str) -> str:
    """One folder name for a capture album. Rejects slashes and escapes."""
    text = (raw or "").strip().strip("/")
    if not text or "/" in text or "\\" in text or text in {".", ".."}:
        raise ScratchError("Use an album name without slashes.")
    return sanitize_rel_path(text)


def page_filename(number: int) -> str:
    """``0001.jpg`` for page 1. Numbers above 9999 keep their extra digits."""
    n = max(1, int(number))
    return f"{n:04d}.jpg"


def _page_number(name: str) -> int | None:
    match = PAGE_NAME_RE.fullmatch(name or "")
    if not match:
        return None
    try:
        return int(match.group(1))
    except ValueError:
        return None


def catalog_highest_page(album: str) -> int:
    """Highest numbered JPEG already cataloged in this album, or 0."""
    drive = camera_drive_name()
    prefix = album.rstrip("/") + "/"
    highest = 0
    try:
        conn = connect(readonly=True)
    except Exception:
        return 0
    try:
        rows = conn.execute(
            "SELECT file_path FROM files "
            "WHERE drive_name = ? AND substr(file_path, 1, ?) = ?",
            (drive, len(prefix), prefix),
        ).fetchall()
    except Exception:
        return 0
    finally:
        conn.close()
    for row in rows:
        rel = str(row["file_path"] or "")
        if not rel.startswith(prefix):
            continue
        name = rel[len(prefix):]
        if "/" in name:
            continue
        number = _page_number(name)
        if number and number > highest:
            highest = number
    return highest


def staged_highest_page(batch_id: str, album: str) -> int:
    """Highest numbered JPEG already staged in this batch for the album."""
    batch = batch_dir(batch_id, must_exist=True)
    if batch is None:
        return 0
    folder = batch.joinpath(*PurePosixPath(album).parts)
    if not folder.is_dir():
        return 0
    highest = 0
    try:
        entries = list(folder.iterdir())
    except OSError:
        return 0
    for path in entries:
        try:
            if not path.is_file() or path.is_symlink():
                continue
        except OSError:
            continue
        number = _page_number(path.name)
        if number and number > highest:
            highest = number
    return highest


def next_page_number(album: str, batch_id: str = "") -> int:
    """Next page number for this album, counting catalog and staged files."""
    highest = catalog_highest_page(album)
    if batch_id:
        highest = max(highest, staged_highest_page(batch_id, album))
    return highest + 1


def list_albums() -> list[dict]:
    """Album folders already in the Camera drive catalog."""
    try:
        listed = list_subdirs(
            camera_drive_name(), "", hide_hidden=True, limit=ALBUM_LIST_LIMIT
        )
    except Exception:
        return []
    albums = []
    for item in listed.get("dirs") or []:
        name = item.get("name") or ""
        if not name:
            continue
        albums.append({
            "name": name,
            "path": item.get("path") or name,
            "next_page": next_page_number(name),
        })
    return albums


def album_search_url(album: str) -> str:
    from urllib.parse import quote

    return (
        "/search?drive="
        + quote(camera_drive_name(), safe="")
        + "&path="
        + quote(album, safe="")
    )


def ca_cert_path() -> Path:
    """Local CA file the phone can download to trust the Camera HTTPS site."""
    from core.paths import DATA_DIR

    return DATA_DIR / "camera-ca.crt"
