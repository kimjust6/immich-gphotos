from dataclasses import dataclass

from immich_gphotos.gphotos.protocol import GooglePhotosClient, GPhotosError
from immich_gphotos.immich.protocol import ImmichAlbum, ImmichClient
from immich_gphotos.store.albums import AlbumMapping, AlbumRepo
from immich_gphotos.store.assets import AssetRepo

GOOGLE_ALBUM_LIMIT = 20_000
ALBUM_BATCH = 500


@dataclass(frozen=True)
class AlbumSyncResult:
    albums: int = 0
    added: int = 0


@dataclass(frozen=True)
class RenamedAlbum:
    immich_album_id: str
    gp_album_id: str
    current_name: str
    expected_name: str


class AlbumMirror:
    """Reproduces Immich album membership in Google Photos.

    Driven by the reconciler rather than the webhook: AssetCreate fires before an
    asset is placed in an album, and Immich has no "added to album" trigger.
    """

    def __init__(
        self,
        immich: ImmichClient,
        gphotos: GooglePhotosClient,
        albums: AlbumRepo,
        assets: AssetRepo,
    ) -> None:
        self._immich = immich
        self._gphotos = gphotos
        self._albums = albums
        self._assets = assets

    def sync_once(self) -> AlbumSyncResult:
        touched = added = 0
        for album in self._immich.list_albums():
            keys = self._pending_media_keys(album)
            if not keys:
                continue
            touched += 1
            for start in range(0, len(keys), ALBUM_BATCH):
                batch = keys[start : start + ALBUM_BATCH]
                self._push(album, batch)
                added += len(batch)
        return AlbumSyncResult(albums=touched, added=added)

    def renamed_albums(self) -> list[RenamedAlbum]:
        """Return synced Google Photos albums whose Immich title has changed."""
        renames: list[RenamedAlbum] = []
        for album in self._immich.list_albums():
            for mapping in self._albums.chain(album.id):
                expected_name = self._album_name(album, mapping.immich_album_id)
                if mapping.name != expected_name:
                    renames.append(
                        RenamedAlbum(
                            immich_album_id=mapping.immich_album_id,
                            gp_album_id=mapping.gp_album_id,
                            current_name=mapping.name,
                            expected_name=expected_name,
                        )
                    )
        return renames

    def unmatched_albums(self) -> tuple[list[AlbumMapping], list[ImmichAlbum]]:
        """Return tracked Google Photos albums with no matching Immich album,
        alongside all current Immich albums to link them to."""
        immich_albums = self._immich.list_albums()
        immich_ids = {a.id for a in immich_albums}
        orphaned = [
            m
            for m in self._albums.all_mappings()
            if (m.overflow_of or m.immich_album_id) not in immich_ids
        ]
        return orphaned, immich_albums

    def _pending_media_keys(self, album: ImmichAlbum) -> list[tuple[str, str]]:
        pending: list[tuple[str, str]] = []
        for asset_id in self._immich.album_asset_ids(album.id):
            if self._albums.is_member_added(album.id, asset_id):
                continue
            stored = self._assets.get(asset_id)
            if stored and stored.media_key:
                pending.append((asset_id, stored.media_key))
        return pending

    def _push(self, album: ImmichAlbum, batch: list[tuple[str, str]]) -> bool:
        media_keys = [key for _, key in batch]
        target_key, mapping = self._target(album, len(batch))
        album_name = self._album_name(album, target_key)

        if mapping is None:
            existing = self._albums.mapping_by_name(album_name)
            if existing is not None and existing.item_count + len(media_keys) <= GOOGLE_ALBUM_LIMIT:
                self._gphotos.add_to_album(existing.gp_album_id, media_keys)
                self._albums.put(
                    target_key,
                    existing.gp_album_id,
                    album_name,
                    item_count=existing.item_count + len(media_keys),
                    overflow_of=None if target_key == album.id else album.id,
                )
                if existing.immich_album_id == target_key:
                    self._albums.bump(target_key, len(media_keys))
            else:
                gp_album_id = self._gphotos.create_album(album_name, media_keys)
                self._albums.put(
                    target_key,
                    gp_album_id,
                    album_name,
                    item_count=len(media_keys),
                    overflow_of=None if target_key == album.id else album.id,
                )
        else:
            try:
                self._gphotos.add_to_album(mapping.gp_album_id, media_keys)
            except GPhotosError as exc:
                self._albums.set_error(target_key, str(exc))
                raise
            self._albums.bump(target_key, len(media_keys))

        for asset_id, _ in batch:
            self._albums.mark_added(album.id, asset_id)
        return True

    def _target(self, album: ImmichAlbum, adding: int):  # noqa: ANN202
        """Pick the album in the chain with room, or the key for a new overflow."""
        chain = self._albums.chain(album.id)
        if not chain:
            return album.id, None
        last = chain[-1]
        if last.item_count + adding <= GOOGLE_ALBUM_LIMIT:
            return last.immich_album_id, last
        return f"{album.id}#{len(chain) + 1}", None

    @staticmethod
    def _album_name(album: ImmichAlbum, key: str) -> str:
        if "#" not in key:
            return album.name
        return f"{album.name} ({key.rsplit('#', 1)[1]})"
