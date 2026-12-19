"""Экспорт/импорт всей базы library.db и переносимой статистики (plays, play_events, starred, play_queue, ReplayGain).

CLI:
  python -m app.backup export-db    <out.db.gz>
  python -m app.backup import-db    <in.db.gz|in.db>
  python -m app.backup export-stats <out.json.gz>
  python -m app.backup import-stats <in.json.gz|in.json>
"""
from __future__ import annotations

import asyncio
import datetime
import gzip
import io
import json
import logging
import shutil
import sqlite3
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict, Optional

log = logging.getLogger("tgstream.backup")


def _open_ro(db_path: Path) -> sqlite3.Connection:
    con = sqlite3.connect(str(db_path), timeout=30.0)
    con.row_factory = sqlite3.Row
    return con


def export_db_bytes(db_path: Path) -> bytes:
    """Горячий консистентный бэкап SQLite (через backup API, безопасно при WAL) в gzip."""
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp:
        tmp_path = Path(tmp.name)
    try:
        src = sqlite3.connect(str(db_path), timeout=30.0)
        dst = sqlite3.connect(str(tmp_path))
        try:
            src.backup(dst)
        finally:
            dst.close()
            src.close()
        raw = tmp_path.read_bytes()
        return gzip.compress(raw, compresslevel=6)
    finally:
        tmp_path.unlink(missing_ok=True)


def import_db_file(db_path: Path, src_path: Path) -> Dict[str, Any]:
    """Восстановить всю library.db из .db или .db.gz (с проверкой целостности и .bak старой базы)."""
    raw = src_path.read_bytes()
    if src_path.suffix == ".gz" or raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)

    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp:
        tmp_path = Path(tmp.name)
        tmp.write(raw)

    try:
        con = sqlite3.connect(str(tmp_path))
        try:
            chk = con.execute("PRAGMA integrity_check").fetchone()
            if not chk or chk[0] != "ok":
                raise ValueError(f"SQLite integrity_check failed: {chk}")
            tracks = con.execute("SELECT COUNT(*) FROM tracks").fetchone()[0]
            plays = con.execute("SELECT COUNT(*) FROM plays").fetchone()[0]
        finally:
            con.close()

        db_path.parent.mkdir(parents=True, exist_ok=True)
        if db_path.exists():
            ts = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
            bak = db_path.with_name(f"{db_path.name}.bak_{ts}")
            shutil.copy2(db_path, bak)
        for suffix in ("-wal", "-shm"):
            p = Path(str(db_path) + suffix)
            p.unlink(missing_ok=True)
        shutil.move(str(tmp_path), str(db_path))
        return {"tracks": tracks, "plays": plays}
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def export_stats_dict(db_path: Path) -> Dict[str, Any]:
    """Переносимый экспорт статистики (работает даже после смены канала или переиндексации)."""
    con = _open_ro(db_path)
    try:
        tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}

        # Справочник треков для кросс-канального матчинга
        track_meta: Dict[str, Dict[str, Any]] = {}
        rg_entries = []
        for r in con.execute(
            "SELECT id, artist, title, album, duration, size, rg_track_gain, rg_track_peak FROM tracks"
        ):
            track_meta[r["id"]] = {
                "artist": r["artist"],
                "title": r["title"],
                "album": r["album"],
                "duration": int(r["duration"] or 0),
                "size": int(r["size"] or 0),
            }
            if r["rg_track_gain"] is not None:
                rg_entries.append({
                    "track_id": r["id"],
                    "rg_track_gain": r["rg_track_gain"],
                    "rg_track_peak": r["rg_track_peak"],
                })

        plays = [
            {"track_id": r["track_id"], "played_at": int(r["played_at"])}
            for r in con.execute("SELECT track_id, played_at FROM plays ORDER BY played_at ASC")
        ] if "plays" in tables else []

        play_events = [
            dict(r)
            for r in con.execute(
                """SELECT track_id, username, client, event_type, started_at, ended_at,
                          played_sec, duration_sec, ratio
                   FROM play_events ORDER BY started_at ASC"""
            )
        ] if "play_events" in tables else []

        starred = [
            dict(r)
            for r in con.execute("SELECT item_id, item_type, starred_at FROM starred")
        ] if "starred" in tables else []

        play_queue = [
            dict(r)
            for r in con.execute(
                "SELECT username, track_ids, current_id, position, changed_by, changed_at FROM play_queue"
            )
        ] if "play_queue" in tables else []

        return {
            "format": "tg-stream-stats-v1",
            "exported_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "counts": {
                "tracks": len(track_meta),
                "plays": len(plays),
                "play_events": len(play_events),
                "starred": len(starred),
                "replaygain": len(rg_entries),
            },
            "tracks": track_meta,
            "plays": plays,
            "play_events": play_events,
            "starred": starred,
            "play_queue": play_queue,
            "replaygain": rg_entries,
        }
    finally:
        con.close()


def export_stats_bytes(db_path: Path, compress: bool = True) -> bytes:
    raw = json.dumps(export_stats_dict(db_path), ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return gzip.compress(raw, compresslevel=6) if compress else raw


def parse_stats_bytes(raw: bytes) -> Dict[str, Any]:
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    data = json.loads(raw.decode("utf-8"))
    if not isinstance(data, dict) or data.get("format") != "tg-stream-stats-v1":
        raise ValueError("Unsupported stats backup format (expected tg-stream-stats-v1)")
    return data


def import_stats_data(db_path: Path, payload: Dict[str, Any]) -> Dict[str, int]:
    """Импорт статистики с дедупликацией и автоматическим матчингом треков при смене канала."""
    con = sqlite3.connect(str(db_path), timeout=30.0)
    con.row_factory = sqlite3.Row
    try:
        cur_tracks = con.execute("SELECT id, artist, title, duration, size FROM tracks").fetchall()
        cur_ids = {r["id"] for r in cur_tracks}
        by_full: Dict[tuple, str] = {}
        by_sd: Dict[tuple, str] = {}
        for r in cur_tracks:
            by_full.setdefault((int(r["size"] or 0), int(r["duration"] or 0), r["artist"], r["title"]), r["id"])
            by_sd.setdefault((int(r["size"] or 0), int(r["duration"] or 0)), r["id"])

        src_tracks = payload.get("tracks") or {}

        def map_tid(old_id: str) -> Optional[str]:
            if not old_id:
                return None
            if old_id in cur_ids:
                return old_id
            meta = src_tracks.get(old_id)
            if not meta:
                return None
            key_full = (int(meta.get("size") or 0), int(meta.get("duration") or 0), meta.get("artist", ""), meta.get("title", ""))
            if key_full in by_full:
                return by_full[key_full]
            key_sd = (int(meta.get("size") or 0), int(meta.get("duration") or 0))
            if key_sd[0] > 0 and key_sd in by_sd:
                return by_sd[key_sd]
            return None

        # 1. plays (дедуп по (track_id, played_at))
        existing_plays = {
            (r["track_id"], int(r["played_at"]))
            for r in con.execute("SELECT track_id, played_at FROM plays")
        }
        plays_added = 0
        for p in payload.get("plays") or []:
            tid = map_tid(p.get("track_id", ""))
            ts = int(p.get("played_at") or 0)
            if tid and ts > 0 and (tid, ts) not in existing_plays:
                con.execute("INSERT INTO plays(track_id, played_at) VALUES(?, ?)", (tid, ts))
                existing_plays.add((tid, ts))
                plays_added += 1

        # 2. play_events (дедуп по (track_id, username, client, started_at))
        tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        events_added = 0
        if "play_events" in tables:
            existing_ev = {
                (r["track_id"], r["username"], r["client"], int(r["started_at"]))
                for r in con.execute("SELECT track_id, username, client, started_at FROM play_events")
            }
            for ev in payload.get("play_events") or []:
                tid = map_tid(ev.get("track_id", ""))
                u = ev.get("username") or "admin"
                c = ev.get("client") or ""
                st = int(ev.get("started_at") or 0)
                if tid and st > 0 and (tid, u, c, st) not in existing_ev:
                    con.execute(
                        """INSERT INTO play_events(track_id, username, client, event_type, started_at,
                                                   ended_at, played_sec, duration_sec, ratio)
                           VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                        (
                            tid, u, c, ev.get("event_type") or "complete", st,
                            ev.get("ended_at"), ev.get("played_sec"),
                            int(ev.get("duration_sec") or 0), ev.get("ratio"),
                        ),
                    )
                    existing_ev.add((tid, u, c, st))
                    events_added += 1

        # 3. starred
        starred_added = 0
        for st_row in payload.get("starred") or []:
            iid = st_row.get("item_id", "")
            itype = st_row.get("item_type", "song")
            if itype == "song":
                iid = map_tid(iid) or ""
            if iid:
                cur = con.execute(
                    "INSERT OR IGNORE INTO starred(item_id, item_type, starred_at) VALUES(?, ?, ?)",
                    (iid, itype, int(st_row.get("starred_at") or 0)),
                )
                starred_added += cur.rowcount

        # 4. ReplayGain (заполняем только если в целевой БД ещё NULL)
        rg_added = 0
        for rg in payload.get("replaygain") or []:
            tid = map_tid(rg.get("track_id", ""))
            if tid and rg.get("rg_track_gain") is not None:
                cur = con.execute(
                    """UPDATE tracks SET rg_track_gain = ?, rg_track_peak = ?
                       WHERE id = ? AND rg_track_gain IS NULL""",
                    (rg["rg_track_gain"], rg.get("rg_track_peak"), tid),
                )
                rg_added += cur.rowcount

        # 5. play_queue (только если у пользователя ещё пустая очередь)
        pq_restored = 0
        for pq in payload.get("play_queue") or []:
            u = pq.get("username") or "admin"
            exists = con.execute("SELECT 1 FROM play_queue WHERE username = ?", (u,)).fetchone()
            if exists:
                continue
            raw_ids = pq.get("track_ids") or "[]"
            try:
                old_ids = json.loads(raw_ids) if isinstance(raw_ids, str) else list(raw_ids)
            except Exception:
                old_ids = []
            mapped_ids = [m for m in (map_tid(x) for x in old_ids) if m]
            cur_id = map_tid(pq.get("current_id") or "") or (mapped_ids[0] if mapped_ids else "")
            if mapped_ids:
                con.execute(
                    """INSERT INTO play_queue(username, track_ids, current_id, position, changed_by, changed_at)
                       VALUES(?, ?, ?, ?, ?, ?)""",
                    (u, json.dumps(mapped_ids), cur_id, int(pq.get("position") or 0),
                     pq.get("changed_by") or "backup", int(pq.get("changed_at") or 0)),
                )
                pq_restored += 1

        con.commit()
        return {
            "plays_added": plays_added,
            "play_events_added": events_added,
            "starred_added": starred_added,
            "replaygain_added": rg_added,
            "play_queue_restored": pq_restored,
        }
    finally:
        con.close()


async def send_backup_to_telegram(tg, db_path: Path) -> Dict[str, Any]:
    """Отправить сжатый бэкап всей базы (.db.gz) в Избранное (Saved Messages) Telegram."""
    if not tg or not tg.ready:
        raise RuntimeError("Telegram client not ready")
    gz_bytes = await asyncio.to_thread(export_db_bytes, db_path)
    stats = await asyncio.to_thread(export_stats_dict, db_path)
    counts = stats["counts"]
    day_str = datetime.datetime.now().strftime("%Y-%m-%d_%H%M")
    fname = f"tg-stream-library-{day_str}.db.gz"
    caption = (
        f"#tgstream_backup\n"
        f"Треков: {counts['tracks']} | Прослушиваний: {counts['plays']} | "
        f"Событий: {counts['play_events']} | ReplayGain: {counts['replaygain']}\n"
        f"Размер: {len(gz_bytes) / 1024:.0f} КБ"
    )
    buf = io.BytesIO(gz_bytes)
    buf.name = fname
    sent = await tg.client.send_file("me", buf, caption=caption, force_document=True)

    # Удаляем старые бэкапы с тегом #tgstream_backup из Избранного, чтобы не засорять чат
    deleted = 0
    try:
        old_ids = []
        async for m in tg.client.iter_messages("me", search="#tgstream_backup", limit=50):
            if m.id != sent.id and "#tgstream_backup" in (m.raw_text or ""):
                old_ids.append(m.id)
        if old_ids:
            await tg.client.delete_messages("me", old_ids)
            deleted = len(old_ids)
    except Exception as e:
        log.warning("Не удалось удалить старые бэкапы из Saved Messages: %s", e)

    log.info("Бэкап %s (%.0f КБ) отправлен в Saved Messages (удалено старых: %d)",
             fname, len(gz_bytes) / 1024, deleted)
    return {"filename": fname, "size_bytes": len(gz_bytes), "deleted_old": deleted, "counts": counts}


def _cli() -> None:
    from .config import load_config

    if len(sys.argv) < 3:
        print("Usage: python -m app.backup <export-db|import-db|export-stats|import-stats> <path>")
        sys.exit(2)
    cmd, path_arg = sys.argv[1], Path(sys.argv[2])
    cfg = load_config()
    db_path = cfg.db_path

    if cmd == "export-db":
        data = export_db_bytes(db_path)
        path_arg.write_bytes(data)
        print(f"Exported DB to {path_arg} ({len(data) / 1024:.1f} KB)")
    elif cmd == "import-db":
        res = import_db_file(db_path, path_arg)
        print(f"Imported DB from {path_arg}: {res}")
    elif cmd == "export-stats":
        compress = path_arg.suffix == ".gz"
        data = export_stats_bytes(db_path, compress=compress)
        path_arg.write_bytes(data)
        print(f"Exported stats to {path_arg} ({len(data) / 1024:.1f} KB)")
    elif cmd == "import-stats":
        payload = parse_stats_bytes(path_arg.read_bytes())
        res = import_stats_data(db_path, payload)
        print(f"Imported stats from {path_arg}: {res}")
    else:
        print(f"Unknown command: {cmd}")
        sys.exit(2)


if __name__ == "__main__":
    _cli()
