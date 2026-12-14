"""Параллельная загрузка файлов из Telegram с произвольного смещения.

MTProto отдаёт данные кусками с выравниванием на 4 КБ (и limit, делящий 1 МБ:
4 КБ..512 КБ). Используем пул выделенных MTProtoSender'ов для ускорения в 3-5x
и неблокирующего обслуживания Range-запросов.
"""
from __future__ import annotations

import asyncio
import logging
from typing import AsyncIterator, Dict, Optional

from telethon import errors, functions

log = logging.getLogger("tgstream.media")

TG_ALIGNMENT = 4096
REQUEST_SIZE = 512 * 1024
SMALL_LIMITS = (4096, 8192, 16384, 32768, 65536, 131072, 262144, 524288)


def _pick_aligned_limit(cur_offset: int, need: int) -> int:
    """Выбрать максимальный валидный MTProto limit (4K..512K), делящий cur_offset."""
    best = TG_ALIGNMENT
    for lim in SMALL_LIMITS:
        if cur_offset % lim == 0:
            best = lim
            if lim >= need:
                return lim
    return best


async def _get_file_chunk(tg, track: dict, loc, dc_id: int, offset: int, limit: int):
    """Скачать один чанк через пул download-сендеров с ретраями и обновлением file_reference."""
    last_err = None
    for attempt in range(3):
        pool = await tg.get_dl_pool(dc_id)
        sender = await pool.get()
        replaced = False
        try:
            res = await asyncio.wait_for(
                sender.send(functions.upload.GetFileRequest(location=loc, offset=offset, limit=limit)),
                timeout=20.0,
            )
            return res.bytes, loc, dc_id
        except errors.FileReferenceExpiredError:
            refreshed = await tg.resolve_location(track, force_refresh=True)
            if refreshed is None:
                raise
            loc, dc_id = refreshed
            last_err = errors.FileReferenceExpiredError(None)
        except errors.FileMigrateError as e:
            dc_id = e.new_dc
            last_err = e
        except errors.FloodWaitError as e:
            await asyncio.sleep(min(e.seconds, 10))
            last_err = e
        except (asyncio.TimeoutError, ConnectionError, OSError) as e:
            last_err = e
            new_s = await tg.replace_dl_sender(sender, dc_id)
            if new_s is not None:
                pool.put_nowait(new_s)
            replaced = True
        finally:
            if not replaced:
                pool.put_nowait(sender)
    raise last_err or RuntimeError("GetFile failed")


async def fetch_range_bytes(tg, track: dict, offset: int, length: int) -> bytes:
    """Быстро прочитать небольшой диапазон байт (например, хвост файла 128-256 КБ)."""
    resolved = await tg.resolve_location(track)
    if resolved is None:
        return b""
    loc, dc_id = resolved
    # Выравниваем вниз на 128 КБ, чтобы гарантированно не нарушать MTProto 1 МБ границы
    align = 131072
    aligned = (offset // align) * align
    skip = offset - aligned
    need = skip + length
    out = bytearray()
    cur = aligned
    while len(out) < need:
        lim = _pick_aligned_limit(cur, need - len(out))
        data, loc, dc_id = await _get_file_chunk(tg, track, loc, dc_id, cur, lim)
        if not data:
            break
        out.extend(data)
        cur += len(data)
        if len(data) < lim:
            break
    return bytes(out[skip : skip + length])


async def iter_file_chunks_fast(
    tg,
    track: dict,
    offset: int,
    size: int,
    workers: int = 3,
) -> AsyncIterator[bytes]:
    """Параллельное скачивание файла с отдачей чанков строго по порядку сразу по готовности."""
    resolved = await tg.resolve_location(track)
    if resolved is None:
        return
    loc, dc_id = resolved

    aligned = (offset // REQUEST_SIZE) * REQUEST_SIZE
    skip = offset - aligned
    total_chunks = max(1, (size - aligned + REQUEST_SIZE - 1) // REQUEST_SIZE)
    n_workers = max(1, min(workers, total_chunks))

    # Для 1 чанка не плодим воркеры — сразу читаем
    if n_workers == 1:
        lim = _pick_aligned_limit(aligned, size - aligned)
        data, _, _ = await _get_file_chunk(tg, track, loc, dc_id, aligned, lim)
        if data:
            yield data[skip:] if skip else data
        return

    # Совместное состояние для пайплайна из n_workers задач
    state = {"loc": loc, "dc_id": dc_id, "next_off": aligned, "eof": False, "err": None}
    ready: Dict[int, bytes] = {}
    ready_evt = asyncio.Event()
    space_evt = asyncio.Event()
    space_evt.set()
    max_buffered = n_workers + 2
    yield_off = aligned

    async def worker():
        while True:
            while len(ready) >= max_buffered and not state["eof"] and state["err"] is None:
                space_evt.clear()
                await space_evt.wait()
            if state["eof"] or state["err"] is not None:
                return
            my_off = state["next_off"]
            if my_off >= size:
                return
            state["next_off"] += REQUEST_SIZE
            try:
                data, new_loc, new_dc = await _get_file_chunk(
                    tg, track, state["loc"], state["dc_id"], my_off, REQUEST_SIZE
                )
                state["loc"] = new_loc
                state["dc_id"] = new_dc
                ready[my_off] = data
                if not data or len(data) < REQUEST_SIZE:
                    state["eof"] = True
                ready_evt.set()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                state["err"] = e
                ready_evt.set()
                return

    tasks = [asyncio.create_task(worker()) for _ in range(n_workers)]
    try:
        while yield_off < size:
            while yield_off not in ready:
                if state["err"] is not None:
                    raise state["err"]
                if state["eof"] and all(t.done() for t in tasks):
                    return
                ready_evt.clear()
                await ready_evt.wait()
            chunk = ready.pop(yield_off)
            space_evt.set()
            if not chunk:
                break
            yield_off += len(chunk)
            if skip:
                if len(chunk) <= skip:
                    skip -= len(chunk)
                    continue
                chunk = chunk[skip:]
                skip = 0
            yield chunk
            if len(chunk) < REQUEST_SIZE and yield_off >= size:
                break
    finally:
        for t in tasks:
            if not t.done():
                t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def iter_file_chunks(client, message, offset: int) -> AsyncIterator[bytes]:
    """Фолбэк: стандартная однопоточная загрузка через Telethon iter_download."""
    aligned = offset - (offset % TG_ALIGNMENT)
    skip = offset - aligned
    async for chunk in client.iter_download(
        message, offset=aligned, request_size=REQUEST_SIZE
    ):
        if skip:
            if len(chunk) <= skip:
                skip -= len(chunk)
                continue
            chunk = chunk[skip:]
            skip = 0
        yield chunk
