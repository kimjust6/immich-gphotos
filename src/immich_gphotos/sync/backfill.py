import json
from dataclasses import dataclass

from immich_gphotos.config import Settings
from immich_gphotos.immich.protocol import ImmichClient
from immich_gphotos.models import Priority
from immich_gphotos.store.assets import AssetRepo
from immich_gphotos.store.kv import CursorRepo
from immich_gphotos.sync.partners import enqueue_asset_ids, enqueue_partner_bucket, in_timeline_partner_ids

BACKFILL_CURSOR = "backfill"


class StalledPaginationError(Exception):
    """Raised when Immich returns a next_page that fails to advance.

    A repeated or regressed page number would otherwise make a slice re-walk the
    same page forever instead of making progress through the library.
    """


@dataclass(frozen=True)
class BackfillProgress:
    page: int = 0
    scanned: int = 0
    enqueued: int = 0
    done: bool = True


class BackfillJob:
    """Walks the whole library once, at the lowest priority.

    Runs in slices so a library of any size never blocks the event path: a photo
    taken today is claimed before eighteen thousand from 2014.
    """

    def __init__(
        self,
        immich: ImmichClient,
        assets: AssetRepo,
        cursors: CursorRepo,
        settings: Settings,
    ) -> None:
        self._immich = immich
        self._assets = assets
        self._cursors = cursors
        self._settings = settings

    def is_running(self) -> bool:
        return self._cursors.get(BACKFILL_CURSOR) is not None

    def start(self) -> None:
        self._cursors.set(BACKFILL_CURSOR, "1")

    def reset(self) -> None:
        self._cursors.delete(BACKFILL_CURSOR)

    def run_slice(self, pages: int = 1) -> BackfillProgress:
        raw = self._cursors.get(BACKFILL_CURSOR)
        if not raw:
            return BackfillProgress()

        scanned = enqueued = 0
        page = 0
        excluded_owners = (
            set() if self._settings.partners_enabled else in_timeline_partner_ids(self._immich)
        )

        for _ in range(pages):
            raw = self._cursors.get(BACKFILL_CURSOR)
            if not raw:
                return BackfillProgress(page=page, scanned=scanned, enqueued=enqueued, done=True)

            if raw.startswith("{"):
                state = json.loads(raw)
                queue = state["queue"]
                index = state["index"]
                if index >= len(queue):
                    self._cursors.delete(BACKFILL_CURSOR)
                    return BackfillProgress(page=0, scanned=scanned, enqueued=enqueued, done=True)

                if state.get("phase") == "albums":
                    album_id = queue[index]
                    batch_scanned, batch_enqueued = enqueue_asset_ids(
                        self._immich,
                        self._assets,
                        self._immich.album_asset_ids(album_id),
                        Priority.BACKFILL,
                    )
                else:
                    partner_id, bucket = queue[index]
                    batch_scanned, batch_enqueued = enqueue_partner_bucket(
                        self._immich, self._assets, partner_id, bucket, Priority.BACKFILL
                    )
                scanned += batch_scanned
                enqueued += batch_enqueued

                index += 1
                if index >= len(queue):
                    if state.get("phase") == "albums" and self._settings.partners_enabled:
                        partner_queue = [
                            [partner.id, bucket]
                            for partner in self._immich.list_partners()
                            if not partner.in_timeline
                            for bucket in self._immich.list_partner_buckets(partner.id)
                        ]
                        if partner_queue:
                            self._cursors.set(
                                BACKFILL_CURSOR,
                                json.dumps({"phase": "partners", "queue": partner_queue, "index": 0}),
                            )
                            continue
                    self._cursors.delete(BACKFILL_CURSOR)
                    return BackfillProgress(page=0, scanned=scanned, enqueued=enqueued, done=True)
                self._cursors.set(
                    BACKFILL_CURSOR,
                    json.dumps({"phase": state["phase"], "queue": queue, "index": index}),
                )
                continue

            requested_page = int(raw)
            page = requested_page
            result = self._immich.search_assets(
                updated_after=None, page=requested_page, size=self._settings.reconcile_page_size
            )
            for asset in result.assets:
                if excluded_owners and asset.owner_id in excluded_owners:
                    continue
                scanned += 1
                if self._assets.upsert_pending(asset, Priority.BACKFILL):
                    enqueued += 1
            if result.next_page is None:
                albums_to_walk = (
                    self._immich.list_albums()
                    if self._settings.albums_only
                    else self._immich.list_shared_albums()
                )
                album_queue = [album.id for album in albums_to_walk]
                if album_queue:
                    self._cursors.set(
                        BACKFILL_CURSOR,
                        json.dumps({"phase": "albums", "queue": album_queue, "index": 0}),
                    )
                    continue
                if self._settings.partners_enabled:
                    queue = [
                        [partner.id, bucket]
                        for partner in self._immich.list_partners()
                        if not partner.in_timeline
                        for bucket in self._immich.list_partner_buckets(partner.id)
                    ]
                    if queue:
                        self._cursors.set(
                            BACKFILL_CURSOR,
                            json.dumps({"phase": "partners", "queue": queue, "index": 0}),
                        )
                        continue
                self._cursors.delete(BACKFILL_CURSOR)
                return BackfillProgress(page=page, scanned=scanned, enqueued=enqueued, done=True)
            page = result.next_page
            if page <= requested_page:
                raise StalledPaginationError(
                    f"backfill pagination did not advance: page {requested_page} was"
                    f" followed by next_page {page}"
                )
            self._cursors.set(BACKFILL_CURSOR, str(page))

        return BackfillProgress(page=page, scanned=scanned, enqueued=enqueued, done=False)
