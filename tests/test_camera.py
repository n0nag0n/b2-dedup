"""Camera album picker, numbering, and ingest finish (no B2)."""
import io

from fastapi.testclient import TestClient

from core.camera import (
    CAMERA_DRIVE_NAME,
    catalog_highest_page,
    delete_album,
    list_albums,
    next_page_number,
    page_filename,
    recent_albums,
    sanitize_album_name,
)
from core.config import (
    ensure_scratch_drive,
    get_scratch_drive_name,
    get_scratch_drives,
    set_bucket_name,
    set_scratch_drive_name,
)
from core.scratch import ScratchError, new_batch_id, save_upload
from web.app import app


def _isolate(tmp_path, monkeypatch):
    monkeypatch.setattr("core.scratch.SCRATCH_DIR", tmp_path / "scratch")
    monkeypatch.setattr("core.config.GUI_CONFIG_PATH", tmp_path / "config.json")
    monkeypatch.setattr("core.db.DB_PATH", tmp_path / "b2_dedup.db")
    monkeypatch.setattr("web.routes.camera.ca_cert_path", lambda: tmp_path / "camera-ca.crt")
    from core.db import init_db, thread_local

    if hasattr(thread_local, "connection"):
        thread_local.connection.close()
        delattr(thread_local, "connection")
    init_db()


def test_ensure_camera_drive_does_not_change_scratch_selection(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    set_scratch_drive_name("Scratch")
    assert ensure_scratch_drive("Camera") == "Camera"
    assert get_scratch_drives() == ["Scratch", "Camera"]
    assert get_scratch_drive_name() == "Scratch"


def test_sanitize_album_name_rejects_slashes():
    assert sanitize_album_name(" Grandma journals ") == "Grandma journals"
    try:
        sanitize_album_name("letters/1980")
        assert False, "expected slash to fail"
    except ScratchError:
        pass


def test_page_filename_pads_to_four_digits():
    assert page_filename(1) == "0001.jpg"
    assert page_filename(500) == "0500.jpg"


def test_next_page_number_reads_the_whole_album(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    from core.db import connect
    from core.ingest import insert_file_record

    conn = connect()
    try:
        cur = conn.cursor()
        meta = {"mtime": "2026-01-01T00:00:00", "ctime": None, "atime": None,
                "mime_type": "image/jpeg", "file_type": "Image"}
        for n in range(1, 61):
            name = f"Journal/{n:04d}.jpg"
            insert_file_record(
                cur, f"{n:064d}", 1024, CAMERA_DRIVE_NAME, name,
                f"{CAMERA_DRIVE_NAME}/{name}", 1, meta,
            )
        conn.commit()
    finally:
        conn.close()

    assert catalog_highest_page("Journal") == 60
    assert next_page_number("Journal") == 61


def test_next_page_number_includes_staged_files(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    batch = new_batch_id()
    save_upload(io.BytesIO(b"jpeg"), batch, "Journal/0003.jpg")
    assert next_page_number("Journal", batch) == 4


def test_camera_page_lists_start_form(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    set_scratch_drive_name("Scratch")
    client = TestClient(app)
    page = client.get("/camera")
    assert page.status_code == 200
    assert "Start photographing" in page.text
    assert 'href="/camera"' in page.text
    assert get_scratch_drive_name() == "Scratch"
    assert "Camera" in get_scratch_drives()


def test_camera_page_labels_existing_album_actions(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    from core.db import connect
    from core.ingest import insert_file_record

    conn = connect()
    try:
        cur = conn.cursor()
        insert_file_record(
            cur, "a" * 64, 1024, CAMERA_DRIVE_NAME, "Test photo/0001.jpg",
            f"{CAMERA_DRIVE_NAME}/Test photo/0001.jpg", 1,
            {"mtime": "2026-01-01T00:00:00", "ctime": None, "atime": None,
             "mime_type": "image/jpeg", "file_type": "Image"},
        )
        conn.commit()
    finally:
        conn.close()

    client = TestClient(app)
    page = client.get("/camera")
    assert page.status_code == 200
    assert "Test photo" in page.text
    assert "Take more photos" in page.text
    assert "View photos" in page.text
    assert "next photo is page 0002" in page.text
    assert "Recent albums" in page.text
    assert "Delete album" in page.text
    assert 'href="/camera/delete?album=Test%20photo"' in page.text
    assert 'href="/camera/session?album=Test%20photo"' in page.text
    assert "drive=Camera" in page.text
    assert "path=Test%20photo" in page.text


def test_camera_session_requires_album(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    client = TestClient(app)
    missing = client.get("/camera/session", follow_redirects=False)
    assert missing.status_code == 303
    assert missing.headers["location"] == "/camera"

    started = client.post(
        "/camera/start",
        data={"album": "Letters 1980"},
        follow_redirects=False,
    )
    assert started.status_code == 303
    assert "album=Letters" in started.headers["location"]

    session = client.get("/camera/session", params={"album": "Letters 1980"})
    assert session.status_code == 200
    assert 'id="capture-shutter"' in session.text
    assert 'id="capture-detect"' in session.text
    assert 'id="capture-skew"' in session.text
    assert "Letters 1980" in session.text
    assert "/static/camera.js" in session.text


def test_camera_finish_ingests_as_camera_drive(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    set_bucket_name("kept-bucket")
    set_scratch_drive_name("Scratch")
    batch = new_batch_id()
    save_upload(io.BytesIO(b"jpeg-bytes"), batch, "Letters 1980/0001.jpg")

    captured = {}

    def fake_enqueue(job_type, payload):
        captured["type"] = job_type
        captured["payload"] = payload
        return 11

    monkeypatch.setattr("web.routes.camera.enqueue", fake_enqueue)
    client = TestClient(app)
    response = client.post(
        "/camera/finish",
        data={"batch": batch, "album": "Letters 1980"},
        headers={"Accept": "application/json"},
    )
    assert response.status_code == 200
    body = response.json()
    assert body["ok"] is True
    assert body["job_id"] == 11
    assert captured["type"] == "ingest"
    assert captured["payload"]["drive_name"] == "Camera"
    assert captured["payload"]["cleanup_source"] is True
    assert captured["payload"]["bucket"] == "kept-bucket"
    assert get_scratch_drive_name() == "Scratch"


def test_camera_ca_missing_is_404(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    client = TestClient(app)
    response = client.get("/camera/ca.crt")
    assert response.status_code == 404


def _add_album_page(name, page, mtime, digest):
    from core.db import connect
    from core.ingest import insert_file_record

    conn = connect()
    try:
        cur = conn.cursor()
        path = f"{name}/{page}"
        insert_file_record(
            cur, digest, 1024, CAMERA_DRIVE_NAME, path,
            f"{CAMERA_DRIVE_NAME}/{path}", 1,
            {"mtime": mtime, "ctime": None, "atime": None,
             "mime_type": "image/jpeg", "file_type": "Image"},
        )
        conn.commit()
    finally:
        conn.close()


def test_recent_albums_are_the_ones_changed_last(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    _add_album_page("Older", "0001.jpg", "2026-01-01T00:00:00", "a" * 64)
    _add_album_page("Middle", "0001.jpg", "2026-02-01T00:00:00", "b" * 64)
    _add_album_page("Newest", "0001.jpg", "2026-03-01T00:00:00", "c" * 64)
    _add_album_page("Also old", "0001.jpg", "2025-12-01T00:00:00", "d" * 64)

    names = [album["name"] for album in list_albums()]
    assert names[0] == "Newest"
    assert [album["name"] for album in recent_albums()] == ["Newest", "Middle", "Older"]

    client = TestClient(app)
    page = client.get("/camera")
    html = page.text
    assert html.find("Recent albums") < html.find("Albums already in")
    assert html.find("Newest") < html.find("Middle")
    assert "camera-album-small" in html
    assert "camera-album-recent" in html


class _FakeB2:
    def __init__(self):
        self.objects = {}
        self.deleted = []

    def delete_remote(self, remote_path):
        if remote_path not in self.objects:
            raise FileNotFoundError(remote_path)
        self.deleted.append(remote_path)
        del self.objects[remote_path]

    def copy_remote(self, source_path, dest_path):
        if source_path not in self.objects:
            raise FileNotFoundError(source_path)
        if dest_path in self.objects:
            raise FileExistsError(dest_path)
        self.objects[dest_path] = self.objects[source_path]

    def download_file_content(self, remote_path):
        if remote_path not in self.objects:
            raise FileNotFoundError(remote_path)
        return self.objects[remote_path]

    def upload_bytes(self, content, remote_path, content_type="application/json"):
        self.objects[remote_path] = content


def test_delete_album_removes_catalog_rows_and_b2_objects(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    _add_album_page("Test page", "0001.jpg", "2026-03-01T00:00:00", "e" * 64)
    _add_album_page("Keep me", "0001.jpg", "2026-03-02T00:00:00", "f" * 64)
    b2 = _FakeB2()
    b2.objects["Camera/Test page/0001.jpg"] = b"jpeg"
    b2.objects["Camera/Keep me/0001.jpg"] = b"keep"

    result = delete_album("Test page", b2=b2)
    assert result["deleted"] == 1
    assert "Camera/Test page/0001.jpg" in b2.deleted
    assert "Camera/Keep me/0001.jpg" in b2.objects
    assert [album["name"] for album in list_albums()] == ["Keep me"]

    client = TestClient(app)
    confirm = client.get("/camera/delete", params={"album": "Keep me"})
    assert confirm.status_code == 200
    assert "Delete Keep me?" in confirm.text
    gone = client.get("/camera")
    assert "Test page" not in gone.text
    assert "Keep me" in gone.text


def test_delete_album_keeps_a_copy_stored_elsewhere(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    from core.db import connect
    from core.ingest import insert_file_record
    from core.pointers import create_pointer_content

    digest = "1" * 64
    _add_album_page("Shared", "0001.jpg", "2026-03-01T00:00:00", digest)
    conn = connect()
    try:
        cur = conn.cursor()
        insert_file_record(
            cur, digest, 1024, "Scratch", "copy/0001.jpg",
            "Camera/Shared/0001.jpg", 0,
            {"mtime": "2026-03-01T00:00:00", "ctime": None, "atime": None,
             "mime_type": "image/jpeg", "file_type": "Image"},
        )
        conn.commit()
    finally:
        conn.close()

    b2 = _FakeB2()
    b2.objects["Camera/Shared/0001.jpg"] = b"jpeg"
    b2.objects["Scratch/copy/0001.jpg.b2ptr"] = create_pointer_content(
        digest, "Camera/Shared/0001.jpg"
    )

    result = delete_album("Shared", b2=b2)
    assert result["deleted"] == 1
    assert result["kept_copies"] == 1
    assert "Scratch/copy/0001.jpg" in b2.objects
    assert "Camera/Shared/0001.jpg" not in b2.objects
    assert "Scratch/copy/0001.jpg.b2ptr" not in b2.objects

    conn = connect(readonly=True)
    try:
        row = conn.execute(
            "SELECT is_original, upload_path FROM files WHERE drive_name = ? AND file_path = ?",
            ("Scratch", "copy/0001.jpg"),
        ).fetchone()
    finally:
        conn.close()
    assert row["is_original"] == 1
    assert row["upload_path"] == "Scratch/copy/0001.jpg"
