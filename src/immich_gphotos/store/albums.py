import sqlite3
from dataclasses import dataclass


@dataclass(frozen=True)
class AlbumMapping:
    immich_album_id: str
    gp_album_id: str
    name: str
    item_count: int
    overflow_of: str | None
    last_error: str | None = None


def _row_to_mapping(row: sqlite3.Row) -> AlbumMapping:
    return AlbumMapping(
        immich_album_id=row["immich_album_id"],
        gp_album_id=row["gp_album_id"],
        name=row["name"],
        item_count=row["item_count"],
        overflow_of=row["overflow_of"],
        last_error=row["last_error"],
    )


def _overflow_depth(mapping: AlbumMapping) -> int:
    """0 for the base album, else the numeric suffix after `#`."""
    if "#" not in mapping.immich_album_id:
        return 0
    return int(mapping.immich_album_id.rsplit("#", 1)[1])


class AlbumRepo:
    """Maps Immich albums to Google albums, including overflow albums.

    Overflow rows are keyed `<immich_album_id>#2`, `#3` and so on, because Google
    caps an album at 20,000 items and an Immich album may exceed it.
    """

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def mapping(self, key: str) -> AlbumMapping | None:
        with self._conn.lock:
            row = self._conn.execute("SELECT * FROM album_map WHERE immich_album_id = ?", (key,)).fetchone()
        return _row_to_mapping(row) if row else None

    def mapping_by_name(self, name: str) -> AlbumMapping | None:
        with self._conn.lock:
            row = self._conn.execute(
                "SELECT * FROM album_map WHERE name = ? ORDER BY item_count DESC LIMIT 1",
                (name,),
            ).fetchone()
        return _row_to_mapping(row) if row else None

    def chain(self, immich_album_id: str) -> list[AlbumMapping]:
        with self._conn.lock:
            rows = self._conn.execute(
                "SELECT * FROM album_map WHERE immich_album_id = ? OR overflow_of = ?",
                (immich_album_id, immich_album_id),
            ).fetchall()
        mappings = [_row_to_mapping(r) for r in rows]
        # Sort numerically by overflow depth, not lexicographically by key text:
        # "alb-1#10" must sort after "alb-1#2", which a plain ORDER BY / string
        # sort would get wrong. The base row (no "#") always sorts first.
        return sorted(mappings, key=_overflow_depth)

    def put(
        self,
        key: str,
        gp_album_id: str,
        name: str,
        item_count: int = 0,
        overflow_of: str | None = None,
    ) -> None:
        with self._conn.lock:
            self._conn.execute(
                "INSERT INTO album_map (immich_album_id, gp_album_id, name, item_count, overflow_of, last_error)"
                " VALUES (?,?,?,?,?,NULL) ON CONFLICT(immich_album_id) DO UPDATE SET"
                " gp_album_id = excluded.gp_album_id, name = excluded.name, last_error = NULL",
                (key, gp_album_id, name, item_count, overflow_of),
            )

    def bump(self, key: str, n: int) -> None:
        with self._conn.lock:
            self._conn.execute(
                "UPDATE album_map SET item_count = item_count + ?, last_error = NULL WHERE immich_album_id = ?",
                (n, key),
            )

    def set_error(self, key: str, error: str | None) -> None:
        with self._conn.lock:
            self._conn.execute(
                "UPDATE album_map SET last_error = ? WHERE immich_album_id = ?",
                (error[:500] if error else None, key),
            )

    def update_mapping(self, key: str, gp_album_id: str, name: str) -> bool:
        with self._conn.lock:
            cur = self._conn.execute(
                "UPDATE album_map SET gp_album_id = ?, name = ?, last_error = NULL WHERE immich_album_id = ?",
                (gp_album_id.strip(), name.strip(), key),
            )
            return cur.rowcount > 0

    def all_mappings(self) -> list[AlbumMapping]:
        with self._conn.lock:
            rows = self._conn.execute("SELECT * FROM album_map ORDER BY name ASC").fetchall()
        return [_row_to_mapping(r) for r in rows]

    def remap(self, old_key: str, new_immich_album_id: str, new_name: str) -> bool:
        """Reassign a tracked Google Photos album to a different Immich album."""
        with self._conn.lock:
            row = self._conn.execute(
                "SELECT gp_album_id, item_count FROM album_map WHERE immich_album_id = ?",
                (old_key,),
            ).fetchone()
            if row is None:
                return False
            self._conn.execute("DELETE FROM album_map WHERE immich_album_id = ?", (old_key,))
            self._conn.execute(
                "INSERT INTO album_map (immich_album_id, gp_album_id, name, item_count, overflow_of)"
                " VALUES (?,?,?,?,NULL)"
                " ON CONFLICT(immich_album_id) DO UPDATE SET"
                " gp_album_id = excluded.gp_album_id, name = excluded.name, item_count = excluded.item_count",
                (new_immich_album_id, row["gp_album_id"], new_name, row["item_count"]),
            )
            self._conn.execute(
                "UPDATE OR IGNORE album_member SET immich_album_id = ? WHERE immich_album_id = ?",
                (new_immich_album_id, old_key),
            )
            self._conn.execute("DELETE FROM album_member WHERE immich_album_id = ?", (old_key,))
            return True

    def rename(self, key: str, name: str) -> bool:
        """Update the stored Google Photos album name after a manual rename."""
        with self._conn.lock:
            cur = self._conn.execute(
                "UPDATE album_map SET name = ? WHERE immich_album_id = ?",
                (name, key),
            )
            return cur.rowcount > 0

    def forget(self, immich_album_id: str) -> None:
        """Drop local mapping and membership for an album so it can be recreated."""
        with self._conn.lock:
            self._conn.execute(
                "DELETE FROM album_map WHERE immich_album_id = ? OR overflow_of = ?",
                (immich_album_id, immich_album_id),
            )
            self._conn.execute(
                "DELETE FROM album_member WHERE immich_album_id = ?",
                (immich_album_id,),
            )

    def is_member_added(self, immich_album_id: str, asset_id: str) -> bool:
        with self._conn.lock:
            row = self._conn.execute(
                "SELECT 1 FROM album_member WHERE immich_album_id = ? AND immich_asset_id = ?"
                " AND state = 'added'",
                (immich_album_id, asset_id),
            ).fetchone()
        return row is not None

    def mark_added(self, immich_album_id: str, asset_id: str) -> None:
        with self._conn.lock:
            self._conn.execute(
                "INSERT INTO album_member (immich_album_id, immich_asset_id, state)"
                " VALUES (?,?,'added') ON CONFLICT(immich_album_id, immich_asset_id)"
                " DO UPDATE SET state = 'added'",
                (immich_album_id, asset_id),
            )
