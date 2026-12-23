from dataclasses import dataclass
from datetime import datetime

from immich_gphotos.clock import Clock
from immich_gphotos.config import Settings
from immich_gphotos.immich.protocol import ImmichClient
from immich_gphotos.models import Priority
from immich_gphotos.store.assets import AssetRepo
from immich_gphotos.store.kv import CursorRepo
from immich_gphotos.sync.partners import enqueue_asset_ids, enqueue_partner_bucket, in_timeline_partner_ids

RECONCILE_CURSOR = "reconcile"


class StalledPaginationError(Exception):
    """Raised when Immich returns a next_page that fails to advance.

    A repeated or regressed page number would otherwise spin `run_once` forever,
    hiding the fact that the reconciler has stopped making progress.
    """


@dataclass(frozen=True)
class ReconcileResult:
    scanned: int = 0
    enqueued: int = 0
    pages: int = 0


class Reconciler:
    """The safety net.

    Immich's webhook action is fire-and-forget with no retry, so nothing may be
    known only by webhook. This pass re-reads everything Immich changed since the
    last complete run, and the cursor advances only when a run finishes — a crash
    mid-pass re-reads rather than skips.
    """

    def __init__(
        self,
        immich: ImmichClient,
        assets: AssetRepo,
        cursors: CursorRepo,
        settings: Settings,
        clock: Clock,
    ) -> None:
        self._immich = immich
        self._assets = assets
        self._cursors = cursors
        self._settings = settings
        self._clock = clock

    def run_once(self) -> ReconcileResult:
        started = self._clock.now()
        previous = self._cursors.get(RECONCILE_CURSOR)

        if previous is None:
            # Nothing to reconcile against yet. The backfill job owns history.
            self._cursors.set(RECONCILE_CURSOR, started.isoformat())
            return ReconcileResult()

        updated_after = datetime.fromisoformat(previous) - self._settings.reconcile_overlap
        scanned = enqueued = pages = 0
        page: int | None = 1
        excluded_owners = (
            set() if self._settings.partners_enabled else in_timeline_partner_ids(self._immich)
        )

        while page is not None:
            requested_page = page
            result = self._immich.search_assets(
                updated_after=updated_after,
                page=page,
                size=self._settings.reconcile_page_size,
                with_deleted=self._settings.deletions_enabled,
            )
            pages += 1
            for asset in result.assets:
                if excluded_owners and asset.owner_id in excluded_owners:
                    continue
                scanned += 1
                if self._assets.upsert_pending(asset, Priority.RECONCILE):
                    enqueued += 1
            page = result.next_page
            if page is not None and page <= requested_page:
                raise StalledPaginationError(
                    f"reconciler pagination did not advance: page {requested_page} was"
                    f" followed by next_page {page}"
                )

        albums_to_walk = (
            self._immich.list_albums()
            if self._settings.albums_only
            else self._immich.list_shared_albums()
        )
        for album in albums_to_walk:
            album_scanned, album_enqueued = enqueue_asset_ids(
                self._immich,
                self._assets,
                self._immich.album_asset_ids(album.id),
                Priority.RECONCILE,
            )
            scanned += album_scanned
            enqueued += album_enqueued

        if self._settings.partners_enabled:
            for partner in self._immich.list_partners():
                if partner.in_timeline:
                    continue
                for bucket in self._immich.list_partner_buckets(partner.id):
                    bucket_scanned, bucket_enqueued = enqueue_partner_bucket(
                        self._immich, self._assets, partner.id, bucket, Priority.RECONCILE
                    )
                    scanned += bucket_scanned
                    enqueued += bucket_enqueued

        self._cursors.set(RECONCILE_CURSOR, started.isoformat())
        return ReconcileResult(scanned=scanned, enqueued=enqueued, pages=pages)
