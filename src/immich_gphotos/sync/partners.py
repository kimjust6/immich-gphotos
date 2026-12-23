from immich_gphotos.immich.protocol import ImmichClient, ImmichError
from immich_gphotos.models import ALBUM_EXCLUDED_REASON, Priority
from immich_gphotos.store.assets import AssetRepo


def in_timeline_partner_ids(immich: ImmichClient) -> set[str]:
    """Return IDs of partners whose assets appear in the user's own timeline."""
    try:
        return {p.id for p in immich.list_partners() if p.in_timeline}
    except ImmichError:
        return set()


def enqueue_partner_bucket(
    immich: ImmichClient,
    assets: AssetRepo,
    partner_id: str,
    bucket: str,
    priority: Priority,
) -> tuple[int, int]:
    """Fetch unseen assets from one partner timeline bucket and enqueue them."""
    scanned = enqueued = 0
    for asset_id in immich.bucket_asset_ids(partner_id, bucket):
        scanned += 1
        existing = assets.get(asset_id)
        if existing is not None and existing.ineligible_reason != ALBUM_EXCLUDED_REASON:
            continue
        asset = immich.get_asset(asset_id)
        if assets.upsert_pending(asset, priority):
            enqueued += 1
    return scanned, enqueued
