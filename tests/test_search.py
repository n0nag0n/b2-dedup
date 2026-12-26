"""Search SQL: FTS table name (not alias) and junk hiding."""
from core.catalog import _name_matcher, fts_query, normalize_page_size, page_window, search_files
from core.junk import is_search_hidden


def test_page_window_keeps_first_last_and_nearby_pages():
    assert page_window(1, 1) == [1]
    assert page_window(4, 7) == [1, 2, 3, 4, 5, 6, 7]
    assert page_window(5, 12) == [1, None, 4, 5, 6, None, 12]
    assert page_window(1, 12) == [1, 2, 3, 4, None, 12]
    assert page_window(12, 12) == [1, None, 9, 10, 11, 12]


def test_normalize_page_size_accepts_only_offered_sizes():
    assert normalize_page_size("") == 50
    assert normalize_page_size("100") == 100
    assert normalize_page_size(200) == 200
    assert normalize_page_size("75") == 50
    assert normalize_page_size("nope") == 50


def test_fts_query_splits_filename_punctuation():
    assert fts_query("dice1.png") == "dice1 png*"
    assert fts_query("file-name.txt") == "file name txt*"
    assert fts_query("triplets") == "triplets*"
    assert fts_query("IMG_8730") == "IMG_8730*"
    assert fts_query("my photo") == "my photo*"
    assert fts_query("...") == ""
    assert fts_query('"already a phrase"') == '"already a phrase"'
    assert fts_query("foo*") == "foo*"


def test_name_matcher_finds_a_word_inside_underscores():
    """The reported videos use underscores, not spaces.

    FTS indexes each word. The name check used to keep the whole
    ``2004_katie_...`` string as one token and drop the hit.
    """
    audition = _name_matcher(fts_query("audition"))
    assert audition("2004_katie_nauvoo_audition_reading.mp4")
    assert audition("2004_katie_nauvoo_audition_song.mp4")
    assert audition("2004_katie_audition.mp4")
    assert not audition("library")
    assert not audition("2004_katie_nauvoo_reading.mp4")

    katie = _name_matcher(fts_query("katie audition"))
    assert katie("2004_katie_nauvoo_audition_reading.mp4")
    assert not katie("audition_only.mp4")

    # IMG_8730 is one FTS bareword and a phrase of two tokens, in order.
    camera = _name_matcher(fts_query("IMG_8730"))
    assert camera("IMG_8730.JPG")
    assert camera("IMG_8730_extra.JPG")
    assert camera("pre_IMG_8730.JPG")
    assert not camera("8730_IMG.JPG")
    assert not camera("IMG_other_8730.JPG")
    assert not camera("IMG8730.JPG")


def test_fts_query_keeps_wildcard_and_drops_punctuation():
    assert fts_query("dice*.png") == "dice* png*"
    assert fts_query("*.png") == "png*"
    assert fts_query("*") == ""
    assert fts_query("dice AND") == "dice*"
    assert fts_query('"dice"*') == '"dice"*'
    assert fts_query('"dice"') == '"dice"'


def test_search_triplets_is_global_and_hides_junk():
    result = search_files("triplets", hide_hidden=True, per_page=20)
    assert result["total"] > 0
    for item in result["files"]:
        assert not is_search_hidden(item["file_path"])
        # Drive is a field, not a required filter.
        assert item["drive_name"]


def test_search_img_across_drives():
    result = search_files("IMG_8730", hide_hidden=True, per_page=10)
    assert result["total"] >= 1
    drives = {item["drive_name"] for item in result["files"]}
    assert drives


def test_search_filename_with_dot_finds_the_file():
    result = search_files("dice1.png", hide_hidden=True, per_page=20)
    paths = [item["file_path"] for item in result["files"]]
    assert any(path.endswith("dice1.png") for path in paths)


def test_search_wildcard_with_dot_finds_matching_files():
    result = search_files("dice*.png", hide_hidden=True, per_page=20)
    names = [item["file_path"].rsplit("/", 1)[-1] for item in result["files"]]
    assert "dice1.png" in names
    assert all(name.endswith(".png") for name in names)


def test_search_punctuation_only_returns_no_rows():
    result = search_files("...", hide_hidden=True, per_page=20)
    assert result["files"] == []
    assert result["folders"] == []
    assert result["total"] == 0
    assert result["folder_total"] == 0


def test_search_groups_the_same_bytes_and_uses_the_filename():
    result = search_files("dice.jpg", hide_hidden=True, per_page=50)
    grouped = [item for item in result["files"] if item["place_count"] > 1]
    assert grouped
    for item in grouped:
        assert item["name"] == item["file_path"].replace("\\", "/").rsplit("/", 1)[-1]
        assert item["id"] not in {place["id"] for place in item["places"]}
        assert item["other_count"] == len(item["places"]) + item["places_more"]
        assert item["places_label"].startswith("Also in ")
    shown = {item["id"] for item in result["files"]}
    assert len(shown) == len(result["files"])


def test_search_backup_lists_folders_without_every_child_file():
    result = search_files("backup", hide_hidden=True, per_page=50, folder_per_page=100)
    assert result["folder_total"] > 1
    assert result["folders"]
    matcher = _name_matcher(fts_query("backup"))
    for folder in result["folders"]:
        assert matcher(folder["name"])
        assert folder["name"] == folder["path"].rsplit("/", 1)[-1]
    for item in result["files"]:
        assert matcher(item["name"])
    names = [item["name"].lower() for item in result["files"]]
    assert not any(name.startswith("dice") for name in names)
    assert result["total"] < 500


def test_search_page_shows_filename_places_and_folders():
    from fastapi.testclient import TestClient

    from web.app import app

    client = TestClient(app)
    page = client.get("/search", params={"q": "dice"})
    assert page.status_code == 200
    html = page.text
    assert 'class="file-name"' in html
    assert ">dice1.png</a>" in html
    assert "· copy" not in html
    assert 'aria-label="Download"' in html
    assert 'aria-label="Add to restore set"' in html
    assert 'id="pick-form"' in html
    assert 'action="/search/bulk"' in html
    assert 'class="pick"' in html
    assert "/static/selection.js?v=" in html
    assert "Also in " in html
    assert 'title="' in html
    # The full path stays on the tooltip; the link text is the file name.
    assert "Downloads/dice/dice1.png</a>" not in html

    backup = client.get("/search", params={"q": "backup"})
    assert backup.status_code == 200
    text = backup.text
    assert ">Folders</h2>" in text
    assert ">Files</h2>" in text
    assert "Austin Dell Backup" in text or ">Backup</a>" in text
    assert "No files or folders match" not in text
    assert 'href="/browse' not in text
    assert "/search?drive=" in text
    assert 'name="folder"' in text


def test_search_path_limits_hits_to_that_folder():
    wide = search_files("dice", per_page=5)
    assert wide["total"] >= 1
    narrow = search_files("dice", path="this/folder/does/not/exist", per_page=5)
    assert narrow["total"] == 0
    assert narrow["folder_total"] == 0


def test_search_returns_underscored_names_from_the_catalog(tmp_path, monkeypatch):
    db_path = tmp_path / "b2_dedup.db"
    monkeypatch.setattr("core.db.DB_PATH", db_path)
    from core.db import connect, init_db
    from core.ingest import insert_file_record

    init_db()
    meta = {
        "mtime": "2026-11-01T21:10:00",
        "ctime": None,
        "atime": None,
        "mime_type": "video/mp4",
        "file_type": "Video",
    }
    rows = [
        (
            "a" * 64,
            "Katie Family Home Videos/library/2004_katie_nauvoo_audition_reading.mp4",
        ),
        (
            "b" * 64,
            "Katie Family Home Videos/library/2004_katie_nauvoo_audition_song.mp4",
        ),
        (
            "c" * 64,
            "Katie Family Home Videos/library/2004_katie_nauvoo_talk.mp4",
        ),
    ]
    conn = connect()
    try:
        cur = conn.cursor()
        for digest, path in rows:
            insert_file_record(
                cur, digest, 1024, "Scratch", path, f"Scratch/{path}", 1, meta,
            )
        conn.commit()
    finally:
        conn.close()

    found = search_files("audition", drive="Scratch", per_page=20)
    assert [item["name"] for item in found["files"]] == [
        "2004_katie_nauvoo_audition_reading.mp4",
        "2004_katie_nauvoo_audition_song.mp4",
    ]
    assert found["total"] == 2
    reading = search_files("reading", drive="Scratch", per_page=20)
    assert [item["name"] for item in reading["files"]] == [
        "2004_katie_nauvoo_audition_reading.mp4",
    ]

    from fastapi.testclient import TestClient

    from web.app import app

    page = TestClient(app).get("/search", params={"q": "audition", "drive": "Scratch"})
    assert page.status_code == 200
    assert "2004_katie_nauvoo_audition_reading.mp4" in page.text
    assert "2004_katie_nauvoo_audition_song.mp4" in page.text
    assert "2004_katie_nauvoo_talk.mp4" not in page.text


def test_search_drive_walk_matches_file_rows():
    from fastapi.testclient import TestClient

    from core.catalog import get_drive_names
    from web.app import app

    names = get_drive_names()
    assert names
    client = TestClient(app)
    page = client.get("/search", params={"drive": names[0]})
    assert page.status_code == 200
    html = page.text
    assert ">Files</h2>" in html
    assert "· copy" not in html
    assert 'href="/browse' not in html
    assert 'aria-label="Download"' in html or "No files in this folder." in html
    assert f"/search?drive={names[0]}" in html or "drive=" in html


def test_search_pager_is_numbered_and_page_size_is_selectable(tmp_path, monkeypatch):
    db_path = tmp_path / "b2_dedup.db"
    monkeypatch.setattr("core.db.DB_PATH", db_path)
    from core.db import connect, init_db
    from core.ingest import insert_file_record

    init_db()
    meta = {
        "mtime": "2026-11-01T21:10:00",
        "ctime": None,
        "atime": None,
        "mime_type": "image/jpeg",
        "file_type": "Image",
    }
    conn = connect()
    try:
        cur = conn.cursor()
        for n in range(1, 351):
            name = f"album/pager_{n:03d}.jpg"
            insert_file_record(
                cur, f"{n:064d}", 1024, "Scratch", name, f"Scratch/{name}", 1, meta,
            )
        conn.commit()
    finally:
        conn.close()

    from fastapi.testclient import TestClient

    from web.app import app

    client = TestClient(app)
    page = client.get("/search", params={"q": "pager", "page": 4})
    assert page.status_code == 200
    html = page.text
    assert 'class="pager pager-top"' in html
    assert html.find('class="pager pager-top"') < html.find('class="file-name"')
    assert ">First</a>" in html
    assert ">Last</a>" in html
    assert 'aria-current="page">4</span>' in html
    assert ">5</a>" in html
    assert ">7</a>" in html
    assert 'name="per_page"' in html
    assert ">100</option>" in html
    assert ">200</option>" in html
    assert "/static/search.js?v=" in html

    wide = client.get("/search", params={"q": "pager", "per_page": 100})
    assert wide.status_code == 200
    assert "pager_100.jpg" in wide.text
    assert "pager_101.jpg" not in wide.text
    assert 'name="per_page"' in wide.text
    assert "100" in wide.text
