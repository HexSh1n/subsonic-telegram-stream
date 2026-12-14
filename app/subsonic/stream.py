"""stream / download / getCoverArt — отдача аудио и обложек с Range-поддержкой."""
from __future__ import annotations

import asyncio
import logging
from collections import OrderedDict
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Dict, Optional, Tuple

import aiofiles
import httpx
from fastapi.responses import FileResponse, PlainTextResponse, Response, StreamingResponse

from ..runtime import runtime
from ..telegram.media import fetch_range_bytes, iter_file_chunks, iter_file_chunks_fast
from .common import mime_for, parse_range

log = logging.getLogger("tgstream.subsonic")

CHUNK = 256 * 1024
SHARED_LOOKAHEAD = 2 * 1024 * 1024  # до 2 МБ вперёд — читаем из общей загрузки .part
TAIL_CACHE_SIZE = 256 * 1024        # последние 256 КБ файла в RAM для мгновенных ID3v1/APEv2/FLAC-запросов
TAIL_CACHE_MAX_ITEMS = 16


class _ActiveDownload:
    def __init__(self, track_id: str, part: Path, final: Path, size: int, downloaded: int):
        self.track_id = track_id
        self.part = part
        self.final = final
        self.size = size
        self.downloaded = downloaded
        self.done = False
        self.error: Optional[Exception] = None
        self.cond = asyncio.Condition()
        self.task: Optional[asyncio.Task] = None


_active_downloads: Dict[str, _ActiveDownload] = {}
_tail_cache: OrderedDict[str, Tuple[int, bytes]] = OrderedDict()
_tail_locks: Dict[str, asyncio.Lock] = {}


async def _ensure_tail(track: dict, size: int) -> Optional[Tuple[int, bytes]]:
    """Вернуть (tail_start, tail_bytes) для последних 256 КБ трека (из RAM или один раз из Telegram)."""
    tid = track["id"]
    cached = _tail_cache.get(tid)
    if cached is not None:
        _tail_cache.move_to_end(tid)
        return cached
    if not runtime.tg or not runtime.tg.ready:
        return None
    lock = _tail_locks.setdefault(tid, asyncio.Lock())
    async with lock:
        cached = _tail_cache.get(tid)
        if cached is not None:
            _tail_cache.move_to_end(tid)
            return cached
        tail_start = max(0, size - TAIL_CACHE_SIZE)
        tail_len = size - tail_start
        try:
            data = await fetch_range_bytes(runtime.tg, track, tail_start, tail_len)
        except Exception as e:
            log.warning("Не удалось подгрузить хвост %s: %s", tid, e)
            return None
        if not data:
            return None
        entry = (tail_start, data)
        _tail_cache[tid] = entry
        while len(_tail_cache) > TAIL_CACHE_MAX_ITEMS:
            _tail_cache.popitem(last=False)
        return entry
    return None


async def schedule_prefetch_next(track_id: str, username: str = "admin") -> None:
    """Тихо предзагрузить следующий трек (из очереди или альбома) в кэш на диск."""
    try:
        if runtime.lib is None or runtime.tg is None or not runtime.tg.ready:
            return
        if _active_downloads:
            return
        nxt = await runtime.lib.next_track_for_prefetch(track_id, username)
        if not nxt or nxt["id"] == track_id:
            return
        size = int(nxt.get("size") or 0)
        if size <= 0:
            return
        cached = Path(nxt["cached_path"]) if nxt.get("cached_path") else None
        if cached and int(nxt.get("cached_size") or 0) == size and cached.exists():
            return
        if nxt["id"] in _active_downloads:
            return
        log.info("Prefetch следующего трека: %s (%s - %s)", nxt["id"], nxt.get("artist"), nxt.get("title"))
        _get_or_start_download(nxt, size, workers=2, preload_tail=False, trigger_prefetch=False)
    except Exception:
        log.debug("Prefetch после %s пропущен", track_id, exc_info=True)


async def _compute_and_save_rg(track_id: str, path: Path) -> None:
    try:
        from ..metadata.replaygain import analyze_replaygain

        res = await analyze_replaygain(path)
        if res is not None and runtime.lib is not None:
            gain, peak = res
            await runtime.lib.update_replaygain(track_id, gain, peak)
            log.info("ReplayGain %s: gain=%+.2f dB, peak=%.4f", track_id, gain, peak)
    except Exception:
        log.exception("Ошибка расчёта ReplayGain для %s", track_id)


async def _run_shared_download(
    dl: _ActiveDownload,
    track: dict,
    workers: int = 3,
    trigger_prefetch: bool = True,
) -> None:
    lock = runtime.cache.write_lock(dl.track_id)
    await lock.acquire()
    try:
        mode = "ab" if dl.downloaded > 0 else "wb"
        async with aiofiles.open(dl.part, mode) as f:
            got_any = False
            try:
                async for chunk in iter_file_chunks_fast(
                    runtime.tg, track, dl.downloaded, dl.size, workers=workers
                ):
                    got_any = True
                    left = dl.size - dl.downloaded
                    if left <= 0:
                        break
                    if len(chunk) > left:
                        chunk = chunk[:left]
                    await f.write(chunk)
                    await f.flush()
                    dl.downloaded += len(chunk)
                    async with dl.cond:
                        dl.cond.notify_all()
                    if dl.downloaded >= dl.size:
                        break
            except Exception as fast_err:
                if got_any:
                    raise
                log.warning("Fast-загрузка %s не сработала (%s), фолбэк на iter_download", dl.track_id, fast_err)
                msg = await runtime.tg.get_message(int(track["chat_id"]), int(track["msg_id"]))
                if msg is None:
                    raise fast_err
                async for chunk in iter_file_chunks(runtime.tg.client, msg, dl.downloaded):
                    left = dl.size - dl.downloaded
                    if left <= 0:
                        break
                    if len(chunk) > left:
                        chunk = chunk[:left]
                    await f.write(chunk)
                    await f.flush()
                    dl.downloaded += len(chunk)
                    async with dl.cond:
                        dl.cond.notify_all()
                    if dl.downloaded >= dl.size:
                        break

        if dl.downloaded >= dl.size:
            final = runtime.cache.finalize(dl.track_id)
            await runtime.lib.update_cached(dl.track_id, str(final), dl.size)
            _tail_cache.pop(dl.track_id, None)
            _tail_locks.pop(dl.track_id, None)
            if track.get("rg_track_gain") is None:
                asyncio.create_task(_compute_and_save_rg(dl.track_id, final))
            asyncio.create_task(runtime.cache.evict(runtime.lib))
            if trigger_prefetch:
                asyncio.create_task(schedule_prefetch_next(dl.track_id))
    except Exception as e:
        dl.error = e
        log.exception("Фоновая загрузка %s оборвалась", dl.track_id)
    finally:
        dl.done = True
        async with dl.cond:
            dl.cond.notify_all()
        _active_downloads.pop(dl.track_id, None)
        runtime.cache.release_lock(dl.track_id)


def _get_or_start_download(
    track: dict,
    size: int,
    workers: int = 3,
    preload_tail: bool = True,
    trigger_prefetch: bool = True,
) -> _ActiveDownload:
    tid = track["id"]
    dl = _active_downloads.get(tid)
    if dl is not None and not dl.done:
        return dl

    part = runtime.cache.part_path(tid)
    part_len = 0
    if part.exists():
        part_len = part.stat().st_size
        if part_len >= size:
            part.unlink(missing_ok=True)
            part_len = 0

    dl = _ActiveDownload(tid, part, runtime.cache.track_path(tid), size, part_len)
    _active_downloads[tid] = dl
    if preload_tail and part_len == 0 and size > 512 * 1024 and tid not in _tail_cache:
        asyncio.create_task(_ensure_tail(track, size))
    dl.task = asyncio.create_task(
        _run_shared_download(dl, track, workers=workers, trigger_prefetch=trigger_prefetch)
    )
    return dl


async def _stream_from_shared(dl: _ActiveDownload, start: int, end: int):
    pos = start
    remaining = end - start + 1
    f = None
    try:
        while remaining > 0:
            async with dl.cond:
                while dl.downloaded <= pos and not dl.done:
                    await dl.cond.wait()
            if f is None:
                path = dl.final if (dl.done and dl.final.exists()) else dl.part
                if not path.exists():
                    if dl.error:
                        raise dl.error
                    break
                f = await aiofiles.open(path, "rb")
                await f.seek(pos)

            avail = dl.downloaded - pos
            if avail <= 0:
                if dl.error:
                    raise dl.error
                break

            buf = await f.read(min(CHUNK, remaining, avail))
            if not buf:
                if dl.done:
                    break
                await asyncio.sleep(0.02)
                continue
            yield buf
            pos += len(buf)
            remaining -= len(buf)
    finally:
        if f is not None:
            await f.close()


async def handle_stream(qp, request, download: bool = False):
    track = await runtime.lib.track_by_id(qp.get("id", ""))
    if not track:
        return PlainTextResponse("Track not found", status_code=404)

    size = int(track["size"] or 0)
    if size <= 0:
        return PlainTextResponse("Unknown file size", status_code=502)

    rng = parse_range(request.headers.get("range"), size)
    if rng is None:
        return Response(status_code=416, headers={"Content-Range": f"bytes */{size}"})
    start, end, is_range = rng
    if start == 0:
        await runtime.lib.touch(track["id"])

    content_type = mime_for(track.get("ext"), track.get("mime"))
    headers = {"Accept-Ranges": "bytes", "Content-Length": str(end - start + 1)}
    if is_range:
        headers["Content-Range"] = f"bytes {start}-{end}/{size}"

    cached = Path(track["cached_path"]) if track["cached_path"] else None
    if cached and int(track["cached_size"] or 0) == size and cached.exists():
        return await _disk_response(cached, start, end, is_range, content_type, headers)

    # Хвостовой Range-запрос (ID3v1 / APEv2 / FLAC) — отдаём из RAM-кэша хвоста за 0 мс
    if is_range and start >= max(0, size - TAIL_CACHE_SIZE):
        tail = await _ensure_tail(track, size)
        if tail is not None:
            tail_start, tail_bytes = tail
            rel_start = start - tail_start
            rel_end = end - tail_start + 1
            if 0 <= rel_start and rel_end <= len(tail_bytes):
                return Response(
                    content=tail_bytes[rel_start:rel_end],
                    status_code=206,
                    media_type=content_type,
                    headers=headers,
                )

    # Если трек уже докачивается в фоне и нужный Range рядом — читаем из общей загрузки
    dl = _active_downloads.get(track["id"])
    if dl is not None and not dl.done and start <= dl.downloaded + SHARED_LOOKAHEAD:
        return StreamingResponse(
            _stream_from_shared(dl, start, end),
            status_code=206 if is_range else 200,
            media_type=content_type,
            headers=headers,
        )

    if not runtime.tg or not runtime.tg.ready:
        return PlainTextResponse("Telegram session not ready (run: python -m app.login)", status_code=503)

    # При старте с начала (или близко к уже скачанному .part) запускаем одну общую параллельную загрузку
    part = runtime.cache.part_path(track["id"])
    part_len = part.stat().st_size if part.exists() else 0
    if start <= part_len + SHARED_LOOKAHEAD:
        dl = _get_or_start_download(track, size)
        return StreamingResponse(
            _stream_from_shared(dl, start, end),
            status_code=206 if is_range else 200,
            media_type=content_type,
            headers=headers,
        )

    # Далёкая перемотка в середину некэшированного трека — стримим напрямую параллельными чанками
    async def direct_gen():
        remaining = end - start + 1
        async for chunk in iter_file_chunks_fast(runtime.tg, track, start, end + 1, workers=2):
            if len(chunk) > remaining:
                chunk = chunk[:remaining]
            yield chunk
            remaining -= len(chunk)
            if remaining <= 0:
                break

    return StreamingResponse(direct_gen(), status_code=206 if is_range else 200,
                             media_type=content_type, headers=headers)


async def _disk_response(path, start, end, is_range, content_type, headers):
    length = end - start + 1

    async def gen():
        async with aiofiles.open(path, "rb") as f:
            await f.seek(start)
            left = length
            while left > 0:
                buf = await f.read(min(CHUNK, left))
                if not buf:
                    break
                yield buf
                left -= len(buf)

    return StreamingResponse(gen(), status_code=206 if is_range else 200,
                             media_type=content_type, headers=headers)


@asynccontextmanager
async def _http_client():
    if runtime.http is not None:
        yield runtime.http
        return
    async with httpx.AsyncClient(timeout=8.0) as client:
        yield client


def _resize_cover_url(url: str, small: bool) -> str:
    if small:
        return url.replace("/1000x1000-", "/250x250-").replace("600x600bb.jpg", "300x300bb.jpg")
    return url.replace("/1000x1000-", "/500x500-")


async def _download_cover_url(dl_url: str, cover: Path) -> bool:
    tmp_cover = cover.with_suffix(".jpg.tmp")
    async with _http_client() as client:
        for attempt in range(2):
            try:
                resp = await client.get(dl_url, headers={"User-Agent": "Mozilla/5.0"})
                if resp.status_code == 200 and len(resp.content) > 500:
                    tmp_cover.write_bytes(resp.content)
                    tmp_cover.replace(cover)
                    return True
                log.warning("Обложка %s вернула статус %s", dl_url, resp.status_code)
            except Exception:
                log.warning("Ошибка загрузки обложки %s", dl_url)
                tmp_cover.unlink(missing_ok=True)
            if attempt == 0:
                await asyncio.sleep(0.25)
    return False


async def _fetch_tg_thumb(track: dict, dest: Path) -> bool:
    if dest.exists():
        return True
    msg = await runtime.tg.get_message(int(track["chat_id"]), int(track["msg_id"]))
    if msg is None:
        return False
    tmp = dest.with_suffix(".jpg.tmp")
    try:
        await runtime.tg.client.download_media(msg, thumb=-1, file=str(tmp))
        if tmp.exists() and tmp.stat().st_size > 0:
            tmp.replace(dest)
            return True
    except Exception:
        log.exception("Не удалось скачать обложку %s из Telegram", track["id"])
        tmp.unlink(missing_ok=True)
    return False


async def handle_cover_art(qp, request):
    cid = qp.get("id", "")
    if not cid:
        return PlainTextResponse("No cover art", status_code=404)

    try:
        req_size = int(qp.get("size") or 0)
    except (TypeError, ValueError):
        req_size = 0
    is_small = 0 < req_size <= 300

    if cid.startswith("ar-"):
        image_url = await runtime.lib.artist_image_url(cid)
        if not image_url:
            return PlainTextResponse("No cover art", status_code=404)
        cover = runtime.cache.cover_path(f"{cid}_sm" if is_small else cid)
        if not cover.exists():
            if not await _download_cover_url(_resize_cover_url(image_url, is_small), cover):
                return PlainTextResponse("No cover art", status_code=404)
            runtime.cache.trim_covers()
        return FileResponse(cover, media_type="image/jpeg", headers={"Cache-Control": "public, max-age=86400"})

    track = await runtime.lib.track_by_id(cid) or await runtime.lib.cover_track_for_album(cid)
    if track is None:
        return PlainTextResponse("No cover art", status_code=404)

    cover_url = track.get("cover_url")
    base_key = track["album_id"] if cover_url else cid
    cover = runtime.cache.cover_path(f"{base_key}_sm" if (is_small and cover_url) else base_key)
    served_tg_fallback = False

    if not cover.exists():
        if cover_url:
            await _download_cover_url(_resize_cover_url(cover_url, is_small), cover)

        if not cover.exists() and track.get("has_thumb"):
            if not runtime.tg or not runtime.tg.ready:
                return PlainTextResponse("Telegram session not ready", status_code=503)
            # При сбое CDN не перезаписываем альбомный кэш (al-*) миниатюрой из MP3
            tg_cover = runtime.cache.cover_path(f"{track['id']}_tg") if cover_url else cover
            if await _fetch_tg_thumb(track, tg_cover):
                cover = tg_cover
                served_tg_fallback = bool(cover_url)

        if not cover.exists():
            return PlainTextResponse("No cover art", status_code=404)
        runtime.cache.trim_covers()

    max_age = 300 if served_tg_fallback else 86400
    return FileResponse(
        cover,
        media_type="image/jpeg",
        headers={"Cache-Control": f"public, max-age={max_age}"},
    )
