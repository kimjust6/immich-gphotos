import pytest

from immich_gphotos.clock import FakeClock
from immich_gphotos.gphotos.fake import FakeGooglePhotosClient
from immich_gphotos.immich.fake import FakeImmichClient
from immich_gphotos.models import Asset, Outcome, Priority
from immich_gphotos.store.albums import AlbumRepo
from immich_gphotos.store.assets import AssetRepo
from immich_gphotos.store.db import connect
from immich_gphotos.sync.albums import GOOGLE_ALBUM_LIMIT, AlbumMirror


def asset(i: str) -> Asset:
    return Asset(
        immich_id=i,
        checksum=f"sum-{i}",
        filename=f"{i}.jpg",
        type="IMAGE",
        size_bytes=1,
        immich_updated_at="2026-09-17T10:00:00Z",
        original_path=None,
        visibility="timeline",
        is_offline=False,
        is_trashed=False,
    )


@pytest.fixture
def rig(tmp_path):
    conn = connect(tmp_path / "t.db")
    clock = FakeClock()
    assets = AssetRepo(conn, clock)
    albums = AlbumRepo(conn)
    immich = FakeImmichClient(albums={"alb-1": ["a", "b"]})
    gphotos = FakeGooglePhotosClient()
    mirror = AlbumMirror(immich, gphotos, albums, assets)
    return mirror, assets, albums, immich, gphotos


def sync(assets: AssetRepo, asset_id: str, key: str) -> None:
    assets.upsert_pending(asset(asset_id), Priority.WEBHOOK)
    assets.claim_next(limit=1)
    assets.mark_synced(asset_id, key, Outcome.UPLOADED)


def test_creates_the_google_album_and_records_the_mapping(rig):
    mirror, assets, albums, _, gphotos = rig
    sync(assets, "a", "key-a")
    sync(assets, "b", "key-b")

    result = mirror.sync_once()

    assert result.added == 2
    mapping = albums.mapping("alb-1")
    assert mapping is not None
    assert gphotos.albums[mapping.gp_album_id] == ["key-a", "key-b"]


def test_second_run_adds_nothing_new(rig):
    mirror, assets, _, _, gphotos = rig
    sync(assets, "a", "key-a")
    sync(assets, "b", "key-b")
    mirror.sync_once()
    result = mirror.sync_once()
    assert result.added == 0


def test_assets_not_yet_synced_are_skipped_and_retried_later(rig):
    mirror, assets, albums, _, gphotos = rig
    sync(assets, "a", "key-a")  # "b" has no media key yet

    first = mirror.sync_once()
    assert first.added == 1
    assert albums.is_member_added("alb-1", "b") is False

    sync(assets, "b", "key-b")
    second = mirror.sync_once()
    assert second.added == 1
    mapping = albums.mapping("alb-1")
    assert gphotos.albums[mapping.gp_album_id] == ["key-a", "key-b"]


def test_overflow_creates_a_second_google_album(rig):
    mirror, assets, albums, _, gphotos = rig
    sync(assets, "a", "key-a")
    sync(assets, "b", "key-b")
    # Pretend the first album is one item short of Google's hard cap.
    mirror.sync_once()
    mapping = albums.mapping("alb-1")
    albums.bump("alb-1", GOOGLE_ALBUM_LIMIT - mapping.item_count - 1)

    sync(assets, "c", "key-c")
    sync(assets, "d", "key-d")
    rig[3].albums["alb-1"] = ["a", "b", "c", "d"]
    mirror.sync_once()

    overflow = albums.mapping("alb-1#2")
    assert overflow is not None
    assert overflow.name.endswith("(2)")
    assert overflow.overflow_of == "alb-1"

    # Re-running must not re-add "c" and "d" to the overflow album: membership
    # is marked against the original album id, not the overflow key.
    before = list(gphotos.albums[overflow.gp_album_id])
    result = mirror.sync_once()
    assert result.added == 0
    assert gphotos.albums[overflow.gp_album_id] == before


def test_empty_album_is_left_alone(rig):
    mirror, _, albums, immich, gphotos = rig
    immich.albums["alb-empty"] = []
    mirror.sync_once()
    assert albums.mapping("alb-empty") is None
    assert "album-Album alb-empty" not in gphotos.albums


def test_chain_orders_overflow_albums_numerically_past_depth_nine(rig):
    _, _, albums, _, _ = rig
    albums.put("alb-1", "gp-1", "Album alb-1")
    for n in range(2, 12):
        albums.put(f"alb-1#{n}", f"gp-{n}", f"Album alb-1 ({n})", overflow_of="alb-1")

    chain = albums.chain("alb-1")

    assert [m.immich_album_id for m in chain] == ["alb-1"] + [f"alb-1#{n}" for n in range(2, 12)]
    assert chain[-1].immich_album_id == "alb-1#11"


def test_renamed_albums_keeps_syncing_and_clears_on_ack(rig, monkeypatch):
    from immich_gphotos.immich.protocol import ImmichAlbum

    mirror, assets, albums, immich, gphotos = rig
    sync(assets, "a", "key-a")
    mirror.sync_once()
    albums.put("alb-1#2", "gp-2", "Album alb-1 (2)", overflow_of="alb-1")

    assert mirror.renamed_albums() == []

    monkeypatch.setattr(
        immich,
        "list_albums",
        lambda: [ImmichAlbum(id="alb-1", name="Renamed Album", asset_count=2)],
    )
    renames = mirror.renamed_albums()
    assert [(r.immich_album_id, r.current_name, r.expected_name) for r in renames] == [
        ("alb-1", "Album alb-1", "Renamed Album"),
        ("alb-1#2", "Album alb-1 (2)", "Renamed Album (2)"),
    ]

    # New assets still sync to the existing Google Photos album despite the name mismatch.
    sync(assets, "b", "key-b")
    result = mirror.sync_once()
    assert result.added == 1
    assert gphotos.albums["album-Album alb-1"] == ["key-a", "key-b"]

    assert albums.rename("alb-1", "Renamed Album") is True
    assert albums.rename("alb-1#2", "Renamed Album (2)") is True
    assert mirror.renamed_albums() == []


def test_unmatched_albums_and_remap(rig, monkeypatch):
    from immich_gphotos.immich.protocol import ImmichAlbum

    mirror, assets, albums, immich, gphotos = rig
    sync(assets, "a", "key-a")
    mirror.sync_once()

    monkeypatch.setattr(
        immich,
        "list_albums",
        lambda: [ImmichAlbum(id="alb-new", name="New Immich Album", asset_count=1)],
    )
    orphaned, choices = mirror.unmatched_albums()
    assert [m.immich_album_id for m in orphaned] == ["alb-1"]
    assert [a.id for a in choices] == ["alb-new"]

    assert albums.remap("alb-1", "alb-new", "New Immich Album") is True
    orphaned_after, _ = mirror.unmatched_albums()
    assert orphaned_after == []

    sync(assets, "b", "key-b")
    immich.albums["alb-new"] = ["a", "b"]
    mirror.sync_once()
    assert gphotos.albums["album-Album alb-1"] == ["key-a", "key-b"]


def test_404_on_add_to_album_does_not_forget_or_duplicate_album(rig, monkeypatch):
    from immich_gphotos.gphotos.protocol import GPhotosError

    mirror, assets, albums, immich, gphotos = rig
    sync(assets, "a", "key-a")
    mirror.sync_once()

    sync(assets, "b", "key-b")
    immich.albums["alb-1"] = ["a", "b"]

    def fail_404(album_id, media_keys):
        raise GPhotosError("album update failed: 404 Client Error: Not Found")

    create_calls = []
    orig_create = gphotos.create_album

    def spy_create(name, media_keys):
        create_calls.append(name)
        return orig_create(name, media_keys)

    monkeypatch.setattr(gphotos, "add_to_album", fail_404)
    monkeypatch.setattr(gphotos, "create_album", spy_create)

    with pytest.raises(GPhotosError):
        mirror.sync_once()

    assert create_calls == []
    assert albums.mapping("alb-1") is not None


def test_reuses_existing_album_mapping_with_same_name_instead_of_creating_duplicate(rig, monkeypatch):
    mirror, assets, albums, immich, gphotos = rig
    albums.put("old-alb", "gp-existing", "Album alb-1", item_count=1)
    gphotos.albums["gp-existing"] = ["key-old"]

    create_calls = []
    orig_create = gphotos.create_album

    def spy_create(name, media_keys):
        create_calls.append(name)
        return orig_create(name, media_keys)

    monkeypatch.setattr(gphotos, "create_album", spy_create)

    sync(assets, "a", "key-a")
    sync(assets, "b", "key-b")
    result = mirror.sync_once()

    assert create_calls == []
    assert result.added == 2
    assert gphotos.albums["gp-existing"] == ["key-old", "key-a", "key-b"]
    assert albums.mapping("alb-1").gp_album_id == "gp-existing"
