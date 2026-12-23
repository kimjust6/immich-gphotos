import pytest

from immich_gphotos.clock import FakeClock
from immich_gphotos.config import Settings
from immich_gphotos.immich.fake import FakeImmichClient
from immich_gphotos.immich.protocol import AssetPage, ImmichPartner
from immich_gphotos.models import Asset, Outcome, Priority
from immich_gphotos.store.assets import AssetRepo
from immich_gphotos.store.db import connect
from immich_gphotos.store.kv import CursorRepo
from immich_gphotos.sync.backfill import BACKFILL_CURSOR, BackfillJob, StalledPaginationError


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
    clock = FakeClock()
    conn = connect(tmp_path / "t.db")
    immich = FakeImmichClient(assets=[asset(str(i)) for i in range(5)])
    job = BackfillJob(immich, AssetRepo(conn, clock), CursorRepo(conn), Settings(reconcile_page_size=2))
    return job, AssetRepo(conn, clock), CursorRepo(conn)


def test_backfill_does_nothing_until_started(rig):
    job, _, _ = rig
    immich = job._immich
    assert job.is_running() is False
    assert job.run_slice().scanned == 0
    assert immich.searches == []


def test_a_slice_walks_one_page_and_remembers_the_next(rig):
    job, assets, cursors = rig
    job.start()
    progress = job.run_slice(pages=1)
    assert (progress.scanned, progress.done) == (2, False)
    assert cursors.get(BACKFILL_CURSOR) == "2"
    assert assets.get("0").priority is Priority.BACKFILL


def test_running_to_completion_marks_done_and_clears_the_cursor(rig):
    job, assets, cursors = rig
    job.start()
    while not job.run_slice(pages=1).done:
        pass
    assert job.is_running() is False
    assert cursors.get(BACKFILL_CURSOR) is None
    assert len(assets.claim_next(limit=99)) == 5


def test_backfill_enqueues_at_the_lowest_priority(rig):
    job, assets, _ = rig
    job.start()
    job.run_slice(pages=99)
    assert assets.get("3").priority is Priority.BACKFILL


def test_reset_clears_progress(rig):
    job, _, cursors = rig
    job.start()
    job.run_slice(pages=1)
    job.reset()
    assert cursors.get(BACKFILL_CURSOR) is None
    assert job.is_running() is False


def test_enqueued_excludes_assets_already_synced(rig):
    """The reconciler suite pins `enqueued` in four places; the backfill's own
    enqueue counting — driven by `upsert_pending`'s boolean return — needs the
    same coverage, or a regression that recounts terminal rows goes unnoticed."""
    job, assets, _ = rig
    for i in range(5):
        assets.upsert_pending(asset(str(i)), Priority.WEBHOOK)
    assets.claim_next(limit=5)
    for i in range(5):
        assets.mark_synced(str(i), f"key-{i}", Outcome.UPLOADED)

    job.start()
    progress = job.run_slice(pages=99)
    assert progress.scanned == 5
    assert progress.enqueued < progress.scanned
    assert progress.enqueued == 0


def test_pagination_that_does_not_advance_raises_instead_of_looping_forever(tmp_path):
    """A server bug or retried response repeating a page number must not spin
    a slice forever — it must fail loudly rather than re-walking one page."""
    clock = FakeClock()
    conn = connect(tmp_path / "t.db")

    class Stuck(FakeImmichClient):
        def search_assets(self, **kwargs):
            page = kwargs.get("page", 1)
            return AssetPage(assets=[asset("0")], next_page=page)

    immich = Stuck(assets=[asset("0")])
    cursors = CursorRepo(conn)
    job = BackfillJob(immich, AssetRepo(conn, clock), cursors, Settings(reconcile_page_size=2))
    job.start()

    with pytest.raises(StalledPaginationError):
        job.run_slice(pages=1)
    assert cursors.get(BACKFILL_CURSOR) == "1"


def test_backfill_includes_partner_buckets_when_enabled(tmp_path):
    clock = FakeClock()
    conn = connect(tmp_path / "t.db")
    p_asset = asset("p1-a1")
    immich = FakeImmichClient(
        assets=[asset("own-1")],
        partners=[ImmichPartner(id="p1", name="Alice", email="a@example.com", in_timeline=False)],
        partner_buckets={"p1": {"2026-09-01T00:00:00.000Z": ["p1-a1"]}},
        partner_assets={"p1-a1": p_asset},
    )
    assets = AssetRepo(conn, clock)
    job = BackfillJob(immich, assets, CursorRepo(conn), Settings(partners_enabled=True))
    job.start()

    while not job.run_slice(pages=1).done:
        pass

    assert assets.get("own-1") is not None
    assert assets.get("p1-a1") is not None
    assert assets.get("p1-a1").priority is Priority.BACKFILL


def test_backfill_skips_partners_when_disabled(tmp_path):
    clock = FakeClock()
    conn = connect(tmp_path / "t.db")
    own = Asset(
        immich_id="own-1",
        checksum="sum-own",
        filename="own.jpg",
        type="IMAGE",
        size_bytes=1,
        immich_updated_at="2026-09-17T10:00:00Z",
        original_path=None,
        visibility="timeline",
        is_offline=False,
        is_trashed=False,
        owner_id="me",
    )
    in_tl_partner_asset = Asset(
        immich_id="p2-a1",
        checksum="sum-p2",
        filename="p2.jpg",
        type="IMAGE",
        size_bytes=1,
        immich_updated_at="2026-09-17T10:00:00Z",
        original_path=None,
        visibility="timeline",
        is_offline=False,
        is_trashed=False,
        owner_id="p2",
    )
    immich = FakeImmichClient(
        assets=[own, in_tl_partner_asset],
        partners=[
            ImmichPartner(id="p1", name="Alice", email="a@example.com", in_timeline=False),
            ImmichPartner(id="p2", name="Bob", email="b@example.com", in_timeline=True),
        ],
        partner_buckets={"p1": {"2026-09-01T00:00:00.000Z": ["p1-a1"]}},
        partner_assets={"p1-a1": asset("p1-a1")},
    )
    assets = AssetRepo(conn, clock)
    job = BackfillJob(immich, assets, CursorRepo(conn), Settings(partners_enabled=False))
    job.start()
    progress = job.run_slice(pages=99)

    assert progress.done is True
    assert assets.get("own-1") is not None
    assert assets.get("p1-a1") is None
    assert assets.get("p2-a1") is None


def test_backfill_includes_accessible_albums_when_albums_only_enabled(tmp_path):
    clock = FakeClock()
    conn = connect(tmp_path / "t.db")
    immich = FakeImmichClient(
        albums={"own-alb": ["own-a1"]},
        shared_albums={"shared-alb": ["shared-a1"]},
        partner_assets={"own-a1": asset("own-a1"), "shared-a1": asset("shared-a1")},
    )
    assets = AssetRepo(conn, clock)
    job = BackfillJob(immich, assets, CursorRepo(conn), Settings(albums_only=True))
    job.start()

    while not job.run_slice(pages=1).done:
        pass

    assert assets.get("own-a1") is not None
    assert assets.get("shared-a1") is not None
    assert assets.get("shared-a1").priority is Priority.BACKFILL


def test_backfill_includes_shared_albums_even_when_albums_only_disabled(tmp_path):
    clock = FakeClock()
    conn = connect(tmp_path / "t.db")
    immich = FakeImmichClient(
        assets=[asset("own-1")],
        shared_albums={"shared-alb": ["shared-a1"]},
        partner_assets={"shared-a1": asset("shared-a1")},
    )
    assets = AssetRepo(conn, clock)
    job = BackfillJob(immich, assets, CursorRepo(conn), Settings(albums_only=False))
    job.start()

    while not job.run_slice(pages=1).done:
        pass

    assert assets.get("own-1") is not None
    assert assets.get("shared-a1") is not None
    assert assets.get("shared-a1").priority is Priority.BACKFILL
