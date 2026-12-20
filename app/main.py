"""Точка входа: FastAPI-приложение + фон Telegram (connect, индексация, авто-обогащение)."""
from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response

from .config import PROJECT_ROOT, load_config
from .runtime import runtime

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("tgstream")


async def _background_start():
    """Подключаемся к Telegram и индексируем каналы (не блокируя запуск сервера)."""
    try:
        await runtime.tg.start()
        if not runtime.tg.ready:
            log.warning("Telegram-сессия не готова")
            return

        from .library.indexer import index_channel
        from .library.live import start_live_updates

        start_live_updates(runtime)
        runtime.scanning = True
        try:
            for ref in runtime.cfg.telegram.channels:
                try:
                    chat_id, added = await index_channel(runtime.tg, runtime.lib, ref, full=False)
                    if added > 0:
                        runtime.trigger_enrich()
                except Exception:
                    log.exception("Индексация %s не удалась", ref)
                    continue
            asyncio.create_task(runtime.cache.evict(runtime.lib))
            runtime.trigger_enrich()
        finally:
            runtime.scanning = False
        log.info("Стартовая индексация завершена: %d треков", await runtime.lib.total_tracks())
    except Exception:
        log.exception("Критическая ошибка в _background_start")


async def _enrich_tracks(pending):
    from .metadata.enricher import enrich_track

    log.info("Фоновое обогащение: в очереди %d треков", len(pending))
    for tr in pending:
        enr = await enrich_track(
            tr["artist"],
            tr["title"],
            tr["chat_id"],
            tr.get("channel_title") or "Telegram",
            client=runtime.http,
            duration=int(tr.get("duration") or 0),
        )
        await runtime.lib.save_enrichment(tr["id"], enr)
        await asyncio.sleep(0.15)

    stats = await runtime.lib.harmonize_albums_and_neighbors()
    log.info("Обогащение треков завершено (соседи: +%d, выровнено: %d)",
             stats["inferred_neighbors"], stats["harmonized_tracks"])


async def _enrich_artists(pending):
    from .metadata.enricher import lookup_deezer_artist

    log.info("Фоновое обогащение исполнителей: %d", len(pending))
    for ar in pending:
        res, had_err = await lookup_deezer_artist(runtime.http, ar["name"])
        if res:
            await runtime.lib.save_artist_enrichment(
                ar["artist_id"], ar["name"], res["image_url"], res["deezer_artist_id"], "ok"
            )
        else:
            await runtime.lib.save_artist_enrichment(
                ar["artist_id"], ar["name"], None, 0, "error" if had_err else "not_found"
            )
        await asyncio.sleep(0.15)
    log.info("Обогащение исполнителей завершено")


async def _compute_replaygain(pending_rg):
    from .metadata.replaygain import analyze_replaygain

    log.info("Фоновый расчёт ReplayGain для кэша: %d треков", len(pending_rg))
    done = 0
    for tr in pending_rg:
        p = Path(tr["cached_path"])
        if not p.exists():
            continue
        res = await analyze_replaygain(p)
        if res is not None:
            gain, peak = res
            await runtime.lib.update_replaygain(tr["id"], gain, peak)
            done += 1
        await asyncio.sleep(0.2)
    log.info("Фоновый расчёт ReplayGain завершён: %d/%d", done, len(pending_rg))


async def _enrichment_worker():
    while True:
        try:
            if runtime.lib is None:
                await asyncio.sleep(5)
                continue

            pending = await runtime.lib.pending_enrichment_tracks(limit=100)
            pending_artists = await runtime.lib.pending_artist_enrichment(limit=100)
            pending_rg = [
                r for r in await runtime.lib.cached_missing_replaygain(limit=50)
                if r.get("cached_path") and Path(r["cached_path"]).exists()
            ]
            if not pending and not pending_artists and not pending_rg:
                if runtime.enrich_event is not None:
                    runtime.enrich_event.clear()
                    try:
                        await asyncio.wait_for(runtime.enrich_event.wait(), timeout=300.0)
                    except asyncio.TimeoutError:
                        pass
                else:
                    await asyncio.sleep(60)
                continue

            if pending:
                await _enrich_tracks(pending)
            if pending_artists:
                await _enrich_artists(pending_artists)
            if pending_rg:
                await _compute_replaygain(pending_rg)
        except asyncio.CancelledError:
            break
        except Exception:
            log.exception("Ошибка в фоновом воркере обогащения")
            await asyncio.sleep(15)


async def _cache_janitor():
    """Фоновая периодическая очистка кэша (каждые 30 минут)."""
    while True:
        try:
            await asyncio.sleep(1800)
            if runtime.lib and runtime.cache:
                await runtime.cache.evict(runtime.lib)
        except asyncio.CancelledError:
            break
        except Exception:
            log.exception("Ошибка в фоновой очистке кэша")


async def _rg_backfill_worker():
    """Одноразовый фоновый прогон ReplayGain по всей библиотеке (управляется файлом data/run_rg_backfill)."""
    import tempfile
    from .metadata.replaygain import analyze_replaygain
    from .subsonic.stream import _active_downloads

    marker = PROJECT_ROOT / "data" / "run_rg_backfill"
    tmp_file = Path(tempfile.gettempdir()) / "tgstream_rg_backfill.bin"
    failed_ids: set[str] = set()
    processed = 0

    while True:
        try:
            if not marker.exists() or runtime.lib is None or runtime.tg is None or not runtime.tg.ready or runtime.scanning:
                await asyncio.sleep(10)
                continue

            batch = await runtime.lib.missing_replaygain(limit=25, exclude_ids=tuple(failed_ids))
            if not batch:
                left = await runtime.lib.count_missing_replaygain()
                log.info("Фоновый бэкфилл ReplayGain завершён: обработано %d, пропущено %d", processed, left)
                marker.unlink(missing_ok=True)
                failed_ids.clear()
                processed = 0
                await asyncio.sleep(60)
                continue

            for tr in batch:
                if not marker.exists():
                    break
                # Уступаем канал и CPU активному стриму пользователя
                while _active_downloads:
                    await asyncio.sleep(2.0)

                tid = tr["id"]
                cached = Path(tr["cached_path"]) if tr.get("cached_path") else None
                try:
                    if cached and cached.exists():
                        res = await analyze_replaygain(cached)
                    else:
                        msg = await runtime.tg.get_message(int(tr["chat_id"]), int(tr["msg_id"]))
                        if msg is None:
                            failed_ids.add(tid)
                            continue
                        tmp_file.unlink(missing_ok=True)
                        downloaded = await runtime.tg.client.download_media(msg, file=str(tmp_file))
                        if not downloaded or not tmp_file.exists():
                            failed_ids.add(tid)
                            continue
                        try:
                            res = await analyze_replaygain(tmp_file)
                        finally:
                            tmp_file.unlink(missing_ok=True)

                    if res is not None:
                        gain, peak = res
                        await runtime.lib.update_replaygain(tid, gain, peak)
                        processed += 1
                    else:
                        failed_ids.add(tid)
                except asyncio.CancelledError:
                    tmp_file.unlink(missing_ok=True)
                    raise
                except Exception as e:
                    tmp_file.unlink(missing_ok=True)
                    log.warning("ReplayGain backfill ошибка на %s: %s", tid, e)
                    failed_ids.add(tid)
                    await asyncio.sleep(3.0)
                    continue

                if processed > 0 and processed % 25 == 0:
                    left = await runtime.lib.count_missing_replaygain()
                    log.info("ReplayGain backfill: обработано %d, осталось %d", processed, left)
                await asyncio.sleep(0.5)
        except asyncio.CancelledError:
            tmp_file.unlink(missing_ok=True)
            break
        except Exception:
            log.exception("Ошибка в _rg_backfill_worker")
            await asyncio.sleep(15)


async def _daily_backup_worker():
    """Автобэкап полной library.db (.db.gz) в Избранное Telegram раз в 24 часа."""
    import time
    from .backup import send_backup_to_telegram

    stamp = PROJECT_ROOT / "data" / "last_tg_backup"
    while True:
        try:
            await asyncio.sleep(120)
            if runtime.cfg is None or runtime.tg is None or not runtime.tg.ready or runtime.scanning:
                continue
            last_ts = 0.0
            if stamp.exists():
                try:
                    last_ts = float(stamp.read_text().strip())
                except ValueError:
                    last_ts = 0.0
            if time.time() - last_ts >= 86400:
                await send_backup_to_telegram(runtime.tg, runtime.cfg.db_path)
                stamp.write_text(str(int(time.time())))
            await asyncio.sleep(1800)
        except asyncio.CancelledError:
            break
        except Exception:
            log.exception("Ошибка автобэкапа в Telegram")
            await asyncio.sleep(1800)


@asynccontextmanager
async def lifespan(app: FastAPI):
    from .cache.lru import TrackCache
    from .library.db import Library
    from .telegram.client import TgGateway

    cfg = load_config()
    PROJECT_ROOT.joinpath("data").mkdir(exist_ok=True)
    cfg.cache_dir.mkdir(parents=True, exist_ok=True)

    lib = Library(cfg.db_path)
    await lib.init()
    http_client = httpx.AsyncClient(timeout=8.0, headers={"User-Agent": "tg-stream/1.0"})
    runtime.init(cfg, lib, TrackCache(cfg.cache_dir, cfg.cache.max_bytes), TgGateway(cfg), http=http_client)
    runtime.bg_task = asyncio.create_task(_background_start())
    runtime.cache_task = asyncio.create_task(_cache_janitor())
    runtime.enrich_task = asyncio.create_task(_enrichment_worker())
    rg_backfill_task = asyncio.create_task(_rg_backfill_worker())
    backup_task = asyncio.create_task(_daily_backup_worker())
    log.info("tg-stream запущен: http://%s:%d (Subsonic API: /rest/)",
             cfg.server.host, cfg.server.port)
    yield

    for task in (runtime.bg_task, runtime.scan_task, runtime.cache_task, runtime.enrich_task, rg_backfill_task, backup_task):
        if task:
            task.cancel()
    if runtime.http:
        await runtime.http.aclose()
    await runtime.tg.stop()
    await lib.close()


app = FastAPI(title="tg-stream", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/")
async def root():
    return {"service": "tg-stream",
            "subsonic": "/rest/ping?f=json&u=<user>&t=<token>&s=<salt>"}


def _check_backup_auth(request: Request):
    from .subsonic.common import authenticate
    if runtime.cfg is None:
        return None
    return authenticate(request.query_params, runtime.cfg.users)


@app.get("/backup/db")
async def backup_db(request: Request):
    if not _check_backup_auth(request):
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    import datetime
    from .backup import export_db_bytes

    data = await asyncio.to_thread(export_db_bytes, runtime.cfg.db_path)
    fname = f"tg-stream-library-{datetime.datetime.now().strftime('%Y-%m-%d')}.db.gz"
    return Response(
        content=data,
        media_type="application/gzip",
        headers={"Content-Disposition": f'attachment; filename="{fname}"'},
    )


@app.get("/backup/stats")
async def backup_stats(request: Request):
    if not _check_backup_auth(request):
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    import datetime
    from .backup import export_stats_bytes

    raw_mode = str(request.query_params.get("raw", "")).lower() in ("1", "true")
    data = await asyncio.to_thread(export_stats_bytes, runtime.cfg.db_path, not raw_mode)
    ext = "json" if raw_mode else "json.gz"
    fname = f"tg-stream-stats-{datetime.datetime.now().strftime('%Y-%m-%d')}.{ext}"
    return Response(
        content=data,
        media_type="application/json" if raw_mode else "application/gzip",
        headers={"Content-Disposition": f'attachment; filename="{fname}"'},
    )


@app.post("/backup/import-stats")
async def backup_import_stats(request: Request):
    if not _check_backup_auth(request):
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    from .backup import import_stats_data, parse_stats_bytes

    body = await request.body()
    if not body:
        return JSONResponse({"error": "empty body"}, status_code=400)
    try:
        payload = await asyncio.to_thread(parse_stats_bytes, body)
        res = await asyncio.to_thread(import_stats_data, runtime.cfg.db_path, payload)
        return JSONResponse({"status": "ok", **res})
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=400)


@app.post("/backup/send-tg")
async def backup_send_tg(request: Request):
    if not _check_backup_auth(request):
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    import time
    from .backup import send_backup_to_telegram

    try:
        res = await send_backup_to_telegram(runtime.tg, runtime.cfg.db_path)
        (PROJECT_ROOT / "data" / "last_tg_backup").write_text(str(int(time.time())))
        return JSONResponse({"status": "ok", **res})
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)


def _register_router() -> None:
    from .share import share_router
    from .subsonic.router import router
    app.include_router(router)
    app.include_router(share_router)


_register_router()


if __name__ == "__main__":
    import uvicorn

    cfg = load_config()
    uvicorn.run(app, host=cfg.server.host, port=cfg.server.port, log_level="info")
