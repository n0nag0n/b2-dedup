"""Phone capture into the Camera scratch drive.

The album picker names a folder. The session page photographs pages, stages
each JPEG through the same Scratch upload path, then finishes with a normal
ingest job. The Camera drive is added to the scratch list without changing
the drive selected on the Scratch page.
"""
from __future__ import annotations

from urllib.parse import quote

from fastapi import APIRouter, Form, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse

from core.camera import (
    album_search_url,
    ca_cert_path,
    camera_drive_name,
    delete_album,
    get_album,
    list_albums,
    next_page_number,
    page_filename,
    recent_albums,
    sanitize_album_name,
)
from core.config import get_bucket_name, get_workers
from core.download import shared_manager
from core.jobs import enqueue
from core.scratch import ScratchError, batch_is_active, batch_stats
from web.templating import page_vars, set_notice, templates

router = APIRouter()


def _wants_json(request: Request) -> bool:
    return "application/json" in (request.headers.get("accept") or "")


def _https_url(request: Request) -> str:
    host = request.headers.get("host") or request.url.netloc
    return f"https://{host}{request.url.path}"


def _album_or_redirect(request: Request, raw: str):
    try:
        return sanitize_album_name(raw)
    except ScratchError as exc:
        set_notice(request, str(exc))
        return None


@router.get("/camera", response_class=HTMLResponse)
def camera_page(request: Request):
    drive = camera_drive_name()
    albums = list_albums()
    return templates.TemplateResponse(
        "camera.html",
        page_vars(
            request,
            camera_drive=drive,
            albums=albums,
            recent=recent_albums(albums),
            bucket=get_bucket_name(),
            https_url=_https_url(request),
            secure=request.url.scheme == "https",
        ),
    )


@router.post("/camera/start")
def camera_start(request: Request, album: str = Form("")):
    name = _album_or_redirect(request, album)
    if name is None:
        return RedirectResponse("/camera", status_code=303)
    return RedirectResponse(
        "/camera/session?album=" + quote(name, safe=""),
        status_code=303,
    )


@router.get("/camera/session", response_class=HTMLResponse)
def camera_session(request: Request, album: str = ""):
    name = _album_or_redirect(request, album)
    if name is None:
        return RedirectResponse("/camera", status_code=303)
    drive = camera_drive_name()
    nxt = next_page_number(name)
    return templates.TemplateResponse(
        "camera_session.html",
        page_vars(
            request,
            album=name,
            camera_drive=drive,
            next_page=nxt,
            next_name=page_filename(nxt),
            search_url=album_search_url(name),
            bucket=get_bucket_name(),
            https_url=_https_url(request).replace("/camera/session", "/camera"),
            secure=request.url.scheme == "https",
        ),
    )


@router.get("/camera/status")
def camera_status(album: str = "", batch: str = ""):
    try:
        name = sanitize_album_name(album)
    except ScratchError as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)
    nxt = next_page_number(name, batch)
    stats = batch_stats(batch) if batch else {"files": 0, "bytes": 0, "bytes_fmt": "0 B"}
    return JSONResponse({
        "ok": True,
        "album": name,
        "drive": camera_drive_name(),
        "next_page": nxt,
        "next_name": page_filename(nxt),
        "staged_files": stats.get("files") or 0,
        "batch_exists": bool(stats.get("path")),
    })


@router.get("/camera/ca.crt")
def camera_ca_cert():
    path = ca_cert_path()
    if not path.is_file():
        return JSONResponse(
            {"ok": False, "error": "The local HTTPS certificate is not on this computer yet."},
            status_code=404,
        )
    return FileResponse(
        path,
        media_type="application/x-x509-ca-cert",
        filename="storageinsights-camera-ca.crt",
    )


@router.get("/camera/delete", response_class=HTMLResponse)
def camera_delete_confirm(request: Request, album: str = ""):
    name = _album_or_redirect(request, album)
    if name is None:
        return RedirectResponse("/camera", status_code=303)
    found = get_album(name)
    if found is None:
        set_notice(request, "That album is not in the catalog.")
        return RedirectResponse("/camera", status_code=303)
    return templates.TemplateResponse(
        "camera_delete.html",
        page_vars(
            request,
            album=found,
            camera_drive=camera_drive_name(),
            bucket=get_bucket_name(),
        ),
    )


@router.post("/camera/delete")
def camera_delete(request: Request, album: str = Form("")):
    name = _album_or_redirect(request, album)
    if name is None:
        return RedirectResponse("/camera", status_code=303)
    bucket = get_bucket_name()
    b2 = None
    if bucket:
        try:
            b2 = shared_manager(bucket)
        except Exception as exc:  # noqa: BLE001 - credentials / network
            set_notice(request, f"Could not connect to B2: {exc}")
            return RedirectResponse("/camera/delete?album=" + quote(name, safe=""), status_code=303)
    try:
        result = delete_album(name, b2=b2)
    except ScratchError as exc:
        set_notice(request, str(exc))
        return RedirectResponse("/camera", status_code=303)
    noun = "photo" if result["deleted"] == 1 else "photos"
    message = f"Deleted album {name} ({result['deleted']:,} {noun})."
    if result.get("kept_copies"):
        kept = result["kept_copies"]
        message += (
            f" {kept:,} matching "
            + ("copy stays" if kept == 1 else "copies stay")
            + " on other paths."
        )
    if result.get("errors"):
        message += " Some B2 objects could not be removed."
    set_notice(request, message)
    return RedirectResponse("/camera", status_code=303)


@router.post("/camera/finish")
def camera_finish(
    request: Request,
    batch: str = Form(""),
    album: str = Form(""),
):
    try:
        name = sanitize_album_name(album)
    except ScratchError as exc:
        if _wants_json(request):
            return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)
        set_notice(request, str(exc))
        return RedirectResponse("/camera", status_code=303)

    stats = batch_stats(batch)
    if stats["files"] == 0:
        message = "There are no photographed pages to ingest yet."
        if _wants_json(request):
            return JSONResponse({"ok": False, "error": message}, status_code=400)
        set_notice(request, message)
        return RedirectResponse("/camera", status_code=303)
    if batch_is_active(batch):
        message = "That album is already being ingested."
        if _wants_json(request):
            return JSONResponse({"ok": False, "error": message}, status_code=400)
        set_notice(request, message)
        return RedirectResponse("/camera", status_code=303)

    drive = camera_drive_name()
    bucket = get_bucket_name()
    if not bucket:
        message = (
            "Set a B2 bucket in Settings first. Photographed pages stay staged "
            "so you can ingest them later."
        )
        if _wants_json(request):
            return JSONResponse({"ok": False, "error": message}, status_code=400)
        set_notice(request, message)
        return RedirectResponse("/camera", status_code=303)

    job_id = enqueue(
        "ingest",
        {
            "source": stats["path"],
            "drive_name": drive,
            "drive_root": stats["path"],
            "bucket": bucket,
            "scan_only": False,
            "dry_run": False,
            "workers": get_workers(),
            "cleanup_source": True,
        },
    )
    message = (
        f"Camera ingest job #{job_id} queued "
        f"({stats['files']:,} pages, {stats['bytes_fmt']})."
    )
    payload = {
        "ok": True,
        "job_id": job_id,
        "redirect": f"/jobs/{job_id}",
        "search_url": album_search_url(name),
        "message": message,
    }
    if _wants_json(request):
        return JSONResponse(payload)
    set_notice(request, message)
    return RedirectResponse(f"/jobs/{job_id}", status_code=303)
