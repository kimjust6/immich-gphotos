from datetime import datetime
from pathlib import Path

from immich_gphotos.immich.protocol import AssetPage, ImmichAlbum, ImmichError, ImmichPartner
from immich_gphotos.models import Asset


class FakeImmichClient:
    """In-memory Immich. Lets the whole engine be tested with no network."""

    def __init__(
        self,
        assets: list[Asset] | None = None,
        contents: dict[str, bytes] | None = None,
        albums: dict[str, list[str]] | None = None,
        shared_albums: dict[str, list[str]] | None = None,
        permissions: set[str] | None = None,
        version: tuple[int, int, int] = (3, 2, 2),
        method_keys: set[str] | None = None,
        taken_at: dict[str, str] | None = None,
        partners: list[ImmichPartner] | None = None,
        partner_buckets: dict[str, dict[str, list[str]]] | None = None,
        partner_assets: dict[str, Asset] | None = None,
    ) -> None:
        self.assets = assets or []
        self.contents = contents or {}
        self.albums = albums or {}
        self.shared_albums = shared_albums or {}
        self.permissions = permissions or set()
        self.version = version
        self.method_keys = {"immich-plugin-core#webhook"} if method_keys is None else method_keys
        self.downloads: list[str] = []
        self.created_workflows: list[dict] = []
        self.deleted_workflows: list[str] = []
        self.searches: list[dict] = []
        self.taken_at = taken_at or {}
        self.partners = partners or []
        self.partner_buckets = partner_buckets or {}
        self.partner_assets = partner_assets or {}
        self.album_asset_ids_calls: list[str] = []
        self.taken_at_calls: list[str] = []
        self.get_asset_calls: list[str] = []

    def server_version(self) -> tuple[int, int, int]:
        return self.version

    def key_permissions(self) -> set[str]:
        return set(self.permissions)

    def plugin_method_keys(self) -> set[str]:
        return set(self.method_keys)

    def search_assets(
        self,
        *,
        updated_after: datetime | None,
        page: int = 1,
        size: int = 1000,
        with_deleted: bool = False,
    ) -> AssetPage:
        self.searches.append(
            {"updated_after": updated_after, "page": page, "size": size, "with_deleted": with_deleted}
        )
        pool = [a for a in self.assets if with_deleted or not a.is_trashed]
        start = (page - 1) * size
        window = pool[start : start + size]
        has_more = len(pool) > start + size
        return AssetPage(assets=window, next_page=page + 1 if has_more else None)

    def get_asset(self, asset_id: str) -> Asset:
        self.get_asset_calls.append(asset_id)
        if asset_id in self.partner_assets:
            return self.partner_assets[asset_id]
        for a in self.assets:
            if a.immich_id == asset_id:
                return a
        raise ImmichError(f"asset {asset_id} not found", 404)

    def download_original(self, asset_id: str, dest: Path) -> None:
        self.downloads.append(asset_id)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(self.contents.get(asset_id, b"fake-bytes"))

    def asset_taken_at(self, asset_id: str) -> str | None:
        self.taken_at_calls.append(asset_id)
        return self.taken_at.get(asset_id)

    def list_albums(self) -> list[ImmichAlbum]:
        merged = {**self.albums, **self.shared_albums}
        return [ImmichAlbum(id=k, name=f"Album {k}", asset_count=len(v)) for k, v in merged.items()]

    def list_shared_albums(self) -> list[ImmichAlbum]:
        return [
            ImmichAlbum(id=k, name=f"Album {k}", asset_count=len(v)) for k, v in self.shared_albums.items()
        ]

    def album_asset_ids(self, album_id: str) -> list[str]:
        self.album_asset_ids_calls.append(album_id)
        if album_id in self.albums:
            return list(self.albums[album_id])
        return list(self.shared_albums.get(album_id, []))

    def list_partners(self) -> list[ImmichPartner]:
        return list(self.partners)

    def list_partner_buckets(self, partner_id: str) -> list[str]:
        return list(self.partner_buckets.get(partner_id, {}).keys())

    def bucket_asset_ids(self, partner_id: str, time_bucket: str) -> list[str]:
        return list(self.partner_buckets.get(partner_id, {}).get(time_bucket, []))

    def create_workflow(self, *, name: str, url: str, header_name: str, header_value: str) -> str:
        self.created_workflows.append({"name": name, "url": url, "header_name": header_name})
        return f"wf-{len(self.created_workflows)}"

    def workflow_logs(self, workflow_id: str) -> list[dict]:
        return []

    def delete_workflow(self, workflow_id: str) -> None:
        self.deleted_workflows.append(workflow_id)
