"""Phone capture albums stored as folders on the Camera scratch drive.

Each album is one catalog folder. Pages are numbered ``0001.jpg``, ``0002.jpg``,
and so on. Numbering looks at the whole folder, not one Search page.
"""
from __future__ import annotations

import json
import re
from pathlib import Path, PurePosixPath

from core.b2 import sanitize_b2_path
from core.catalog import list_subdirs
from core.config import ensure_scratch_drive
from core.db import connect
from core.paths import POINTER_EXTENSION
from core.pointers import create_pointer_content
from core.scratch import BATCH_RE, ScratchError, batch_dir, sanitize_rel_path, scratch_roots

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


def _fmt_changed(value) -> str:
    if not value:
        return ""
    return str(value)[:16].replace("T", " ")


def _album_activity() -> dict[str, dict]:
    """Last change and file count for each top-level Camera album."""
    drive = camera_drive_name()
    activity: dict[str, dict] = {}
    try:
        conn = connect(readonly=True)
    except Exception:
        return activity
    try:
        rows = conn.execute(
            "SELECT file_path, file_mtime, created_at FROM files WHERE drive_name = ?",
            (drive,),
        ).fetchall()
    except Exception:
        return activity
    finally:
        conn.close()
    for row in rows:
        path = str(row["file_path"] or "").replace("\\", "/")
        if "/" not in path:
            continue
        name = path.split("/", 1)[0]
        stamp = str(row["file_mtime"] or row["created_at"] or "")
        current = activity.get(name)
        if current is None:
            activity[name] = {"last_changed": stamp, "file_count": 1}
            continue
        current["file_count"] += 1
        if stamp > (current["last_changed"] or ""):
            current["last_changed"] = stamp
    return activity


def list_albums() -> list[dict]:
    """Album folders already in the Camera drive catalog, newest change first."""
    try:
        listed = list_subdirs(
            camera_drive_name(), "", hide_hidden=True, limit=ALBUM_LIST_LIMIT
        )
    except Exception:
        return []
    activity = _album_activity()
    albums = []
    for item in listed.get("dirs") or []:
        name = item.get("name") or ""
        if not name:
            continue
        info = activity.get(name) or {}
        changed = info.get("last_changed") or ""
        count = int(info.get("file_count") or 0)
        albums.append({
            "name": name,
            "path": item.get("path") or name,
            "next_page": next_page_number(name),
            "file_count": count,
            "file_label": "1 photo" if count == 1 else f"{count:,} photos",
            "last_changed": changed,
            "changed_fmt": _fmt_changed(changed),
        })
    albums.sort(key=lambda album: album["name"].lower())
    albums.sort(key=lambda album: album["last_changed"] or "", reverse=True)
    return albums


def recent_albums(albums: list[dict] | None = None, limit: int = 3) -> list[dict]:
    """The albums changed most recently, for a quick resume on the phone."""
    items = list(albums if albums is not None else list_albums())
    return items[: max(0, int(limit))]


def get_album(name: str) -> dict | None:
    """One listed album, or None when that folder is not in the catalog."""
    try:
        album = sanitize_album_name(name)
    except ScratchError:
        return None
    for item in list_albums():
        if item["name"] == album:
            return item
    return None


def _album_file_rows(album: str) -> list[dict]:
    drive = camera_drive_name()
    prefix = album.rstrip("/") + "/"
    conn = connect(readonly=True)
    try:
        rows = conn.execute(
            "SELECT id, hash, drive_name, file_path, upload_path, is_original "
            "FROM files WHERE drive_name = ? AND substr(file_path, 1, ?) = ? "
            "ORDER BY file_path",
            (drive, len(prefix), prefix),
        ).fetchall()
    finally:
        conn.close()
    kept = []
    for row in rows:
        path = str(row["file_path"] or "")
        if path.startswith(prefix):
            kept.append(dict(row))
    return kept


def _remote(drive: str, file_path: str) -> str:
    return sanitize_b2_path(f"{drive}/{file_path}")


def _pointer_remote(drive: str, file_path: str) -> str:
    return _remote(drive, file_path) + POINTER_EXTENSION


def _outside_copies(hashes: set[str], album_ids: set[int]) -> dict[str, list[dict]]:
    found: dict[str, list[dict]] = {digest: [] for digest in hashes}
    if not hashes:
        return found
    conn = connect(readonly=True)
    try:
        marks = ",".join("?" for _ in hashes)
        rows = conn.execute(
            "SELECT id, hash, drive_name, file_path, upload_path, is_original "
            f"FROM files WHERE hash IN ({marks}) ORDER BY is_original DESC, id",
            tuple(hashes),
        ).fetchall()
    finally:
        conn.close()
    for row in rows:
        file_id = int(row["id"])
        if file_id in album_ids:
            continue
        digest = row["hash"] or ""
        found.setdefault(digest, []).append(dict(row))
    return found


def _delete_remote(b2, remote: str) -> None:
    if not remote or b2 is None:
        return
    try:
        b2.delete_remote(remote)
    except FileNotFoundError:
        return


def _promote_copy(b2, original: dict, chosen: dict) -> str:
    """Keep the bytes by making a remaining copy the new original."""
    src = (original.get("upload_path") or "").strip() or _remote(
        original["drive_name"], original["file_path"]
    )
    dest = _remote(chosen["drive_name"], chosen["file_path"])
    if src != dest:
        try:
            b2.copy_remote(src, dest)
        except FileExistsError as exc:
            raise ScratchError(f"{dest} is already in B2. The album was not deleted.") from exc
        except FileNotFoundError as exc:
            raise ScratchError(f"{src} is not in B2. The album was not deleted.") from exc
    conn = connect()
    try:
        conn.execute(
            "UPDATE files SET is_original = 1, upload_path = ? WHERE id = ?",
            (dest, int(chosen["id"])),
        )
        conn.commit()
    finally:
        conn.close()
    if not chosen.get("is_original"):
        _delete_remote(b2, _pointer_remote(chosen["drive_name"], chosen["file_path"]))
    return dest


def _retarget_pointers(b2, old_remote: str, new_remote: str, copies: list[dict], file_hash: str) -> None:
    if not old_remote or old_remote == new_remote:
        return
    body = create_pointer_content(file_hash, new_remote)
    for row in copies:
        remote = _pointer_remote(row["drive_name"], row["file_path"])
        try:
            raw = b2.download_file_content(remote)
            data_ok = True
        except Exception:
            raw = b""
            data_ok = False
        if data_ok:
            try:
                import json

                data = json.loads(raw.decode("utf-8"))
            except Exception:
                data = None
            if isinstance(data, dict):
                data["original_path"] = new_remote
                payload = json.dumps(data, indent=2).encode("utf-8")
            else:
                payload = body
        else:
            payload = body
        b2.upload_bytes(payload, remote)
        conn = connect()
        try:
            conn.execute(
                "UPDATE files SET upload_path = ? WHERE id = ?",
                (new_remote, int(row["id"])),
            )
            conn.commit()
        finally:
            conn.close()


def _drop_staged_album(album: str) -> None:
    import shutil

    for root in scratch_roots():
        if not root.is_dir():
            continue
        try:
            entries = list(root.iterdir())
        except OSError:
            continue
        for entry in entries:
            if not entry.is_dir() or not BATCH_RE.fullmatch(entry.name):
                continue
            folder = entry.joinpath(*Path(album).parts)
            try:
                resolved = folder.resolve()
                if root.resolve() not in resolved.parents and resolved != root.resolve():
                    continue
            except OSError:
                continue
            if folder.is_dir() and not folder.is_symlink():
                shutil.rmtree(folder, ignore_errors=True)


def delete_album(album: str, b2=None) -> dict:
    """Remove one Camera album from the catalog and from B2.

    Pages that are also stored outside the album stay. If this album holds
    the only original of those bytes, a remaining copy is promoted first.
    """
    name = sanitize_album_name(album)
    rows = _album_file_rows(name)
    if not rows:
        raise ScratchError("That album is not in the catalog.")

    album_ids = {int(row["id"]) for row in rows}
    hashes = {row["hash"] for row in rows if row.get("hash")}
    outside = _outside_copies(hashes, album_ids)
    uploaded = any((row.get("upload_path") or "").strip() for row in rows)
    promotions: list[tuple[dict, dict, list[dict]]] = []
    for digest in hashes:
        album_rows = [row for row in rows if row.get("hash") == digest]
        remaining = outside.get(digest) or []
        original = next((row for row in album_rows if row.get("is_original")), None)
        outside_original = any(row.get("is_original") for row in remaining)
        if original and remaining and not outside_original:
            promotions.append((original, remaining[0], remaining[1:]))

    if (uploaded or promotions) and b2 is None:
        raise ScratchError(
            "Set a B2 bucket in Settings before deleting an uploaded album."
        )

    promoted_from: set[str] = set()
    for original, chosen, others in promotions:
        new_remote = _promote_copy(b2, original, chosen)
        old_remote = (original.get("upload_path") or "").strip() or _remote(
            original["drive_name"], original["file_path"]
        )
        _retarget_pointers(b2, old_remote, new_remote, others, original.get("hash") or "")
        promoted_from.add(old_remote)

    ids = [int(row["id"]) for row in rows]
    conn = connect()
    try:
        for start in range(0, len(ids), 400):
            chunk = ids[start:start + 400]
            marks = ",".join("?" for _ in chunk)
            conn.execute(f"DELETE FROM files WHERE id IN ({marks})", chunk)
            conn.execute(f"DELETE FROM restore_set WHERE file_id IN ({marks})", chunk)
            conn.execute(f"DELETE FROM group_members WHERE file_id IN ({marks})", chunk)
            conn.execute(f"DELETE FROM file_features WHERE file_id IN ({marks})", chunk)
        conn.commit()
    finally:
        conn.close()

    errors: list[str] = []
    if b2 is not None:
        for row in rows:
            remotes = []
            if row.get("is_original"):
                remotes.append(
                    (row.get("upload_path") or "").strip()
                    or _remote(row["drive_name"], row["file_path"])
                )
            else:
                remotes.append(_pointer_remote(row["drive_name"], row["file_path"]))
            for remote in remotes:
                try:
                    _delete_remote(b2, remote)
                except Exception as exc:  # noqa: BLE001 - report and keep going
                    errors.append(f"{remote}: {exc}")
        for remote in promoted_from:
            try:
                _delete_remote(b2, remote)
            except Exception as exc:  # noqa: BLE001
                errors.append(f"{remote}: {exc}")

    _drop_staged_album(name)
    return {
        "album": name,
        "deleted": len(rows),
        "kept_copies": sum(len(outside.get(digest) or []) for digest in hashes),
        "errors": errors,
    }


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
