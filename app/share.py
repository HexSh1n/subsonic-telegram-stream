"""Публичный шейринг: /share/{id} (веб-плеер), /share/{id}/stream/{tid}, /share/{id}/cover/{tid}."""
from __future__ import annotations

import html
import json
import re
import time
from typing import Dict, List, Optional

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, PlainTextResponse

from .runtime import runtime
from .subsonic.stream import handle_cover_art, handle_stream

share_router = APIRouter()


def public_base_url(request: Request) -> str:
    proto = (request.headers.get("x-forwarded-proto") or request.url.scheme or "https").split(",")[0].strip()
    cf_visitor = request.headers.get("cf-visitor") or ""
    if '"https"' in cf_visitor:
        proto = "https"
    host = (request.headers.get("x-forwarded-host") or request.headers.get("host") or request.url.netloc).split(",")[0].strip()
    return f"{proto}://{host}"


def _is_expired(share: Dict) -> bool:
    exp = int(share.get("expires_at") or 0)
    return exp > 0 and time.time() > exp


async def _load_valid_share(share_id: str, bump_visit: bool = False) -> Optional[Dict]:
    if not runtime.lib:
        return None
    share = await runtime.lib.get_share(share_id, bump_visit=bump_visit)
    if not share or _is_expired(share):
        return None
    return share


def _safe_filename(artist: str, title: str, ext: str) -> str:
    raw = f"{artist} - {title}".strip()
    clean = re.sub(r'[\\/:*?"<>|\r\n]+', "_", raw)[:120] or "track"
    e = (ext or "mp3").lstrip(".")
    return f"{clean}.{e}"


def _error_page(title: str, subtitle: str, status_code: int = 404) -> HTMLResponse:
    body = f"""<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{html.escape(title)}</title>
<style>
  body{{margin:0;min-height:100vh;display:grid;place-items:center;background:#0a0b0e;color:#eceef2;
  font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Inter,sans-serif;text-align:center;padding:24px}}
  .box{{max-width:380px}}
  h1{{margin:0 0 8px;font-size:20px;font-weight:600;letter-spacing:-.02em}}
  p{{margin:0;color:#8a90a2;font-size:14px;line-height:1.5}}
</style></head><body><div class="box"><h1>{html.escape(title)}</h1><p>{html.escape(subtitle)}</p></div></body></html>"""
    return HTMLResponse(body, status_code=status_code)


@share_router.get("/share/{share_id}")
async def share_page(share_id: str, request: Request):
    share = await _load_valid_share(share_id, bump_visit=True)
    if not share:
        return _error_page("Ссылка недоступна", "Срок действия ссылки истёк или она была удалена.", status_code=404)

    tracks: List[Dict] = []
    for tid in share["track_ids_list"]:
        tr = await runtime.lib.track_by_id(tid)
        if tr:
            tracks.append(tr)
    if not tracks:
        return _error_page("Треки не найдены", "В этой ссылке больше нет доступных треков.", status_code=404)

    base = public_base_url(request)
    first = tracks[0]
    is_multi = len(tracks) > 1
    unique_albums = {t.get("album") for t in tracks if t.get("album")}
    unique_artists = {t.get("artist") for t in tracks if t.get("artist")}

    if not is_multi:
        og_title = f"{first['artist']} — {first['title']}"
        og_desc = f"{first.get('album') or ''}" + (f" ({first['year']})" if first.get("year") else "")
    elif len(unique_albums) == 1:
        alb = next(iter(unique_albums))
        art = next(iter(unique_artists)) if len(unique_artists) == 1 else first["artist"]
        og_title = f"{art} — {alb}"
        og_desc = f"Альбом • {len(tracks)} треков"
    else:
        og_title = share.get("description") or f"Подборка • {len(tracks)} треков"
        og_desc = f"{first['artist']} — {first['title']} и ещё {len(tracks) - 1}"

    if share.get("description") and not is_multi:
        og_desc = share["description"]

    og_image = f"{base}/share/{share_id}/cover/{first['id']}"
    og_url = f"{base}/share/{share_id}"

    payload_tracks = []
    for t in tracks:
        ext = (t.get("ext") or "mp3").upper()
        br = int((int(t.get("size") or 0) * 8) / max(1, int(t.get("duration") or 1)) / 1000)
        fmt_label = "FLAC" if ext == "FLAC" else (f"{ext} {min(320, br)}" if br > 0 else ext)
        payload_tracks.append({
            "id": t["id"],
            "title": t["title"],
            "artist": t["artist"],
            "album": t.get("album") or "",
            "year": int(t.get("year") or 0) or "",
            "duration": int(t.get("duration") or 0),
            "fmt": fmt_label,
            "stream": f"/share/{share_id}/stream/{t['id']}",
            "download": f"/share/{share_id}/stream/{t['id']}?download=1",
            "cover": f"/share/{share_id}/cover/{t['id']}",
        })

    data_json = json.dumps({
        "description": share.get("description") or "",
        "tracks": payload_tracks,
    }, ensure_ascii=False).replace("</", "<\\/")

    page = _PLAYER_HTML.replace("__OG_TITLE__", html.escape(og_title))
    page = page.replace("__OG_DESC__", html.escape(og_desc.strip(" •")))
    page = page.replace("__OG_IMAGE__", html.escape(og_image))
    page = page.replace("__OG_URL__", html.escape(og_url))
    page = page.replace("__DATA_JSON__", data_json)
    return HTMLResponse(page)


@share_router.api_route("/share/{share_id}/stream/{track_id}", methods=["GET", "HEAD"])
async def share_stream(share_id: str, track_id: str, request: Request):
    share = await _load_valid_share(share_id)
    if not share or track_id not in share["track_ids_list"]:
        return PlainTextResponse("Not found", status_code=404)
    dl = str(request.query_params.get("download", "")).lower() in ("1", "true")
    resp = await handle_stream({"id": track_id}, request, download=dl)
    if dl and hasattr(resp, "headers"):
        tr = await runtime.lib.track_by_id(track_id)
        if tr:
            from urllib.parse import quote
            fname = _safe_filename(tr["artist"], tr["title"], tr.get("ext") or "mp3")
            resp.headers["Content-Disposition"] = f"attachment; filename*=UTF-8''{quote(fname)}"
    return resp


@share_router.get("/share/{share_id}/cover/{track_id}")
async def share_cover(share_id: str, track_id: str, request: Request):
    share = await _load_valid_share(share_id)
    if not share or track_id not in share["track_ids_list"]:
        return PlainTextResponse("Not found", status_code=404)
    tr = await runtime.lib.track_by_id(track_id)
    cover_id = tr["album_id"] if (tr and tr.get("album_id")) else track_id
    return await handle_cover_art({"id": cover_id, "size": "600"}, request)


_PLAYER_HTML = """<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<meta name="theme-color" content="#0b0c10">
<title>__OG_TITLE__</title>
<meta property="og:type" content="music.song">
<meta property="og:title" content="__OG_TITLE__">
<meta property="og:description" content="__OG_DESC__">
<meta property="og:image" content="__OG_IMAGE__">
<meta property="og:url" content="__OG_URL__">
<meta name="twitter:card" content="summary_large_image">
<style>
  :root {
    --bg: #0b0c10;
    --surface: rgba(255, 255, 255, 0.055);
    --surface-hover: rgba(255, 255, 255, 0.095);
    --border: rgba(255, 255, 255, 0.09);
    --text: #f5f6f8;
    --muted: rgba(245, 246, 248, 0.56);
    --subtle: rgba(245, 246, 248, 0.34);
    --track-bg: rgba(255, 255, 255, 0.16);
    --track-buf: rgba(255, 255, 255, 0.28);
    --track-fill: #ffffff;
  }
  * { box-sizing: border-box; -webkit-tap-highlight-color: transparent; }
  html, body { margin: 0; padding: 0; min-height: 100%; background: var(--bg); color: var(--text); }
  body {
    font-family: -apple-system, BlinkMacSystemFont, "SF Pro Display", "Segoe UI", Inter, sans-serif;
    -webkit-font-smoothing: antialiased;
    overflow-x: hidden;
    display: flex;
    justify-content: center;
    align-items: center;
    min-height: 100dvh;
    padding: 28px 18px 40px;
  }

  /* Ambient cover backdrop */
  .ambient {
    position: fixed; inset: -15%; z-index: 0; pointer-events: none;
    background-size: cover; background-position: center;
    filter: blur(88px) saturate(1.55) brightness(0.32);
    transform: scale(1.15);
    transition: background-image .7s ease, opacity .7s ease;
  }
  .ambient-vignette {
    position: fixed; inset: 0; z-index: 0; pointer-events: none;
    background: radial-gradient(ellipse at 50% 18%, rgba(11,12,16,0.18) 0%, rgba(11,12,16,0.82) 78%, rgba(11,12,16,0.96) 100%);
  }

  .shell {
    position: relative; z-index: 1;
    width: 100%; max-width: 420px;
    display: flex; flex-direction: column; gap: 22px;
  }

  .note {
    text-align: center; font-size: 13px; color: var(--muted);
    letter-spacing: 0.01em; padding: 0 8px;
  }

  /* Cover */
  .cover-stage {
    position: relative; width: 100%; aspect-ratio: 1 / 1;
    display: grid; place-items: center;
  }
  .cover-wrap {
    width: 100%; height: 100%; border-radius: 16px; overflow: hidden;
    background: rgba(255,255,255,0.04);
    border: 1px solid var(--border);
    box-shadow: 0 28px 70px rgba(0, 0, 0, 0.62), 0 4px 16px rgba(0,0,0,0.35);
    transform: scale(0.955);
    transition: transform .55s cubic-bezier(.22,1,.36,1), box-shadow .55s ease;
  }
  .is-playing .cover-wrap {
    transform: scale(1);
    box-shadow: 0 36px 90px rgba(0, 0, 0, 0.72), 0 8px 24px rgba(0,0,0,0.45);
  }
  .cover-wrap img {
    width: 100%; height: 100%; object-fit: cover; display: block;
    transition: opacity .35s ease;
  }

  /* Metadata */
  .meta {
    display: flex; justify-content: space-between; align-items: flex-start; gap: 14px;
  }
  .meta-text { min-width: 0; flex: 1; }
  .title {
    margin: 0; font-size: 21px; font-weight: 650; letter-spacing: -0.025em;
    line-height: 1.22; color: var(--text);
    overflow: hidden; text-overflow: ellipsis; white-space: nowrap;
  }
  .artist {
    margin: 4px 0 0; font-size: 15px; font-weight: 500; color: var(--muted);
    overflow: hidden; text-overflow: ellipsis; white-space: nowrap;
  }
  .subline {
    margin-top: 6px; display: flex; align-items: center; gap: 8px; flex-wrap: wrap;
    font-size: 12px; color: var(--subtle);
  }
  .fmt {
    font-family: ui-monospace, "SF Mono", Menlo, Consolas, monospace;
    font-size: 10.5px; letter-spacing: 0.04em;
    padding: 2px 6px; border-radius: 5px;
    background: var(--surface); border: 1px solid var(--border);
    color: var(--muted);
  }
  .dl-btn {
    flex: 0 0 auto; width: 38px; height: 38px; border-radius: 50%;
    display: grid; place-items: center;
    background: var(--surface); border: 1px solid var(--border);
    color: var(--muted); text-decoration: none;
    transition: background .18s, color .18s, transform .18s;
  }
  .dl-btn:hover { background: var(--surface-hover); color: var(--text); transform: translateY(-1px); }

  /* Progress / Seek */
  .seek-block { display: flex; flex-direction: column; gap: 7px; }
  .seek-track {
    position: relative; height: 22px; display: flex; align-items: center; cursor: pointer;
    touch-action: none;
  }
  .seek-rail {
    position: relative; width: 100%; height: 4px; border-radius: 99px;
    background: var(--track-bg); overflow: hidden;
    transition: height .15s ease;
  }
  .seek-track:hover .seek-rail, .seek-track.dragging .seek-rail { height: 6px; }
  .seek-buf, .seek-fill {
    position: absolute; left: 0; top: 0; bottom: 0; width: 0%; border-radius: 99px;
  }
  .seek-buf { background: var(--track-buf); transition: width .25s linear; }
  .seek-fill { background: var(--track-fill); }
  .seek-thumb {
    position: absolute; left: 0%; top: 50%;
    width: 13px; height: 13px; border-radius: 50%; background: #fff;
    box-shadow: 0 2px 8px rgba(0,0,0,0.45);
    transform: translate(-50%, -50%) scale(0);
    transition: transform .15s ease;
    pointer-events: none;
  }
  .seek-track:hover .seek-thumb, .seek-track.dragging .seek-thumb { transform: translate(-50%, -50%) scale(1); }
  .times {
    display: flex; justify-content: space-between;
    font-size: 11.5px; color: var(--subtle);
    font-variant-numeric: tabular-nums;
  }

  /* Controls */
  .controls {
    display: flex; align-items: center; justify-content: space-between; gap: 12px;
  }
  .transport {
    display: flex; align-items: center; justify-content: center; gap: 18px; flex: 1;
  }
  .icon-btn {
    background: none; border: none; color: var(--text); cursor: pointer;
    width: 42px; height: 42px; border-radius: 50%;
    display: grid; place-items: center;
    opacity: 0.82; transition: opacity .15s, background .15s, transform .15s;
  }
  .icon-btn:hover { opacity: 1; background: var(--surface); }
  .icon-btn:active { transform: scale(0.93); }
  .icon-btn:disabled { opacity: 0.22; cursor: default; background: none; }

  .play-btn {
    width: 62px; height: 62px; border-radius: 50%; border: none; cursor: pointer;
    background: #ffffff; color: #0b0c10;
    display: grid; place-items: center;
    box-shadow: 0 10px 30px rgba(0, 0, 0, 0.42);
    transition: transform .16s cubic-bezier(.22,1,.36,1), box-shadow .2s ease;
  }
  .play-btn:hover { transform: scale(1.045); box-shadow: 0 14px 36px rgba(0,0,0,0.52); }
  .play-btn:active { transform: scale(0.95); }

  /* Volume */
  .vol-row {
    display: flex; align-items: center; gap: 10px; padding: 0 2px;
  }
  .vol-btn {
    background: none; border: none; color: var(--subtle); cursor: pointer;
    padding: 4px; display: grid; place-items: center; transition: color .15s;
  }
  .vol-btn:hover { color: var(--text); }
  input[type="range"].vol {
    -webkit-appearance: none; appearance: none; flex: 1; height: 3px;
    border-radius: 99px; background: var(--track-bg); outline: none; cursor: pointer;
  }
  input[type="range"].vol::-webkit-slider-thumb {
    -webkit-appearance: none; appearance: none;
    width: 11px; height: 11px; border-radius: 50%; background: #fff;
    box-shadow: 0 1px 5px rgba(0,0,0,0.4);
  }
  input[type="range"].vol::-moz-range-thumb {
    width: 11px; height: 11px; border: none; border-radius: 50%; background: #fff;
  }

  /* Tracklist (for albums / multi-track shares) */
  .tracklist {
    margin-top: 4px;
    background: rgba(15, 16, 22, 0.48);
    backdrop-filter: blur(22px); -webkit-backdrop-filter: blur(22px);
    border: 1px solid var(--border);
    border-radius: 14px;
    overflow: hidden;
    max-height: 320px; overflow-y: auto;
  }
  .tracklist::-webkit-scrollbar { width: 5px; }
  .tracklist::-webkit-scrollbar-thumb { background: rgba(255,255,255,0.14); border-radius: 99px; }
  .t-row {
    display: flex; align-items: center; gap: 12px;
    padding: 10px 14px; cursor: pointer;
    border-bottom: 1px solid rgba(255,255,255,0.05);
    transition: background .15s;
  }
  .t-row:last-child { border-bottom: none; }
  .t-row:hover { background: var(--surface); }
  .t-row.active { background: var(--surface-hover); }
  .t-num {
    width: 20px; text-align: center; font-size: 12px; color: var(--subtle);
    font-variant-numeric: tabular-nums; flex: 0 0 20px;
  }
  .t-info { min-width: 0; flex: 1; }
  .t-title { font-size: 13.5px; font-weight: 500; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .t-row.active .t-title { color: #fff; font-weight: 600; }
  .t-artist { font-size: 12px; color: var(--muted); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; margin-top: 1px; }
  .t-dur { font-size: 12px; color: var(--subtle); font-variant-numeric: tabular-nums; }

  /* Subtle animated equalizer for active playing row */
  .eq { display: inline-flex; align-items: flex-end; gap: 2px; height: 12px; }
  .eq span { width: 2.5px; background: #fff; border-radius: 2px; animation: eq 0.9s ease-in-out infinite; }
  .eq span:nth-child(2) { animation-delay: 0.2s; }
  .eq span:nth-child(3) { animation-delay: 0.4s; }
  .paused .eq span { animation-play-state: paused; height: 4px !important; }
  @keyframes eq { 0%, 100% { height: 3px; } 50% { height: 12px; } }

  .hidden { display: none !important; }
</style>
</head>
<body>
  <div class="ambient" id="ambient"></div>
  <div class="ambient-vignette"></div>

  <main class="shell paused" id="shell">
    <div class="note hidden" id="note"></div>

    <div class="cover-stage">
      <div class="cover-wrap">
        <img id="coverImg" alt="" loading="eager">
      </div>
    </div>

    <div class="meta">
      <div class="meta-text">
        <h1 class="title" id="tTitle"></h1>
        <div class="artist" id="tArtist"></div>
        <div class="subline">
          <span id="tAlbum"></span>
          <span class="fmt" id="tFmt"></span>
        </div>
      </div>
      <a class="dl-btn" id="dlBtn" title="Скачать трек" download>
        <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
          <path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/>
        </svg>
      </a>
    </div>

    <div class="seek-block">
      <div class="seek-track" id="seekTrack">
        <div class="seek-rail">
          <div class="seek-buf" id="seekBuf"></div>
          <div class="seek-fill" id="seekFill"></div>
        </div>
        <div class="seek-thumb" id="seekThumb"></div>
      </div>
      <div class="times">
        <span id="tCur">0:00</span>
        <span id="tRem">-0:00</span>
      </div>
    </div>

    <div class="controls">
      <div class="transport">
        <button class="icon-btn" id="prevBtn" title="Предыдущий">
          <svg width="20" height="20" viewBox="0 0 24 24" fill="currentColor"><path d="M6 6h2v12H6zm3.5 6 8.5 6V6z"/></svg>
        </button>
        <button class="play-btn" id="playBtn" title="Воспроизвести / Пауза" aria-label="Play">
          <svg id="playIcon" width="24" height="24" viewBox="0 0 24 24" fill="currentColor" style="margin-left:2px"><path d="M8 5v14l11-7z"/></svg>
          <svg id="pauseIcon" class="hidden" width="24" height="24" viewBox="0 0 24 24" fill="currentColor"><path d="M6 5h4v14H6zm8 0h4v14h-4z"/></svg>
        </button>
        <button class="icon-btn" id="nextBtn" title="Следующий">
          <svg width="20" height="20" viewBox="0 0 24 24" fill="currentColor"><path d="M16 6h2v12h-2zM6 18l8.5-6L6 6z"/></svg>
        </button>
      </div>
    </div>

    <div class="vol-row">
      <button class="vol-btn" id="muteBtn" title="Звук">
        <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
          <polygon points="11 5 6 9 2 9 2 15 6 15 11 19 11 5"/><path d="M15.54 8.46a5 5 0 0 1 0 7.07"/><path d="M19.07 4.93a10 10 0 0 1 0 14.14"/>
        </svg>
      </button>
      <input type="range" class="vol" id="volRange" min="0" max="1" step="0.01" value="1">
    </div>

    <div class="tracklist hidden" id="tracklist"></div>
  </main>

  <audio id="audio" preload="metadata"></audio>

<script>
const DATA = __DATA_JSON__;
const tracks = DATA.tracks;
let idx = 0;
let dragging = false;

const audio = document.getElementById('audio');
const shell = document.getElementById('shell');
const ambient = document.getElementById('ambient');
const coverImg = document.getElementById('coverImg');
const tTitle = document.getElementById('tTitle');
const tArtist = document.getElementById('tArtist');
const tAlbum = document.getElementById('tAlbum');
const tFmt = document.getElementById('tFmt');
const dlBtn = document.getElementById('dlBtn');
const playBtn = document.getElementById('playBtn');
const playIcon = document.getElementById('playIcon');
const pauseIcon = document.getElementById('pauseIcon');
const prevBtn = document.getElementById('prevBtn');
const nextBtn = document.getElementById('nextBtn');
const seekTrack = document.getElementById('seekTrack');
const seekFill = document.getElementById('seekFill');
const seekBuf = document.getElementById('seekBuf');
const seekThumb = document.getElementById('seekThumb');
const tCur = document.getElementById('tCur');
const tRem = document.getElementById('tRem');
const volRange = document.getElementById('volRange');
const muteBtn = document.getElementById('muteBtn');
const tracklist = document.getElementById('tracklist');

if (DATA.description) {
  const n = document.getElementById('note');
  n.textContent = DATA.description;
  n.classList.remove('hidden');
}

function fmtTime(sec) {
  if (!isFinite(sec) || sec < 0) return '0:00';
  const m = Math.floor(sec / 60), s = Math.floor(sec % 60);
  return `${m}:${String(s).padStart(2, '0')}`;
}

function esc(s) {
  return String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}

function updatePlayState() {
  const playing = !audio.paused && !audio.ended;
  shell.classList.toggle('is-playing', playing);
  shell.classList.toggle('paused', !playing);
  playIcon.classList.toggle('hidden', playing);
  pauseIcon.classList.toggle('hidden', !playing);
  renderTracklist();
}

function loadTrack(i, autoplay) {
  idx = (i + tracks.length) % tracks.length;
  const t = tracks[idx];
  tTitle.textContent = t.title;
  tArtist.textContent = t.artist;
  tAlbum.textContent = t.album + (t.year ? ` · ${t.year}` : '');
  tFmt.textContent = t.fmt;
  dlBtn.href = t.download;
  coverImg.src = t.cover;
  ambient.style.backgroundImage = `url("${t.cover}")`;
  document.title = `${t.artist} — ${t.title}`;

  seekFill.style.width = '0%';
  seekThumb.style.left = '0%';
  seekBuf.style.width = '0%';
  tCur.textContent = '0:00';
  tRem.textContent = '-' + fmtTime(t.duration);

  prevBtn.disabled = tracks.length <= 1;
  nextBtn.disabled = tracks.length <= 1;

  audio.src = t.stream;
  audio.load();
  if (autoplay) {
    audio.play().catch(() => {});
  }
  updateMediaSession(t);
  renderTracklist();
}

function updateMediaSession(t) {
  if (!('mediaSession' in navigator)) return;
  navigator.mediaSession.metadata = new MediaMetadata({
    title: t.title,
    artist: t.artist,
    album: t.album,
    artwork: [{ src: location.origin + t.cover, sizes: '600x600', type: 'image/jpeg' }]
  });
  navigator.mediaSession.setActionHandler('play', () => audio.play());
  navigator.mediaSession.setActionHandler('pause', () => audio.pause());
  navigator.mediaSession.setActionHandler('previoustrack', () => loadTrack(idx - 1, true));
  navigator.mediaSession.setActionHandler('nexttrack', () => loadTrack(idx + 1, true));
}

function renderTracklist() {
  if (tracks.length <= 1) return;
  tracklist.classList.remove('hidden');
  tracklist.innerHTML = tracks.map((t, i) => {
    const active = i === idx;
    const numCell = active
      ? `<span class="eq"><span></span><span></span><span></span></span>`
      : `${i + 1}`;
    return `<div class="t-row${active ? ' active' : ''}" onclick="selectTrack(${i})">
      <div class="t-num">${numCell}</div>
      <div class="t-info">
        <div class="t-title">${esc(t.title)}</div>
        <div class="t-artist">${esc(t.artist)}</div>
      </div>
      <div class="t-dur">${fmtTime(t.duration)}</div>
    </div>`;
  }).join('');
}

window.selectTrack = function(i) {
  if (i === idx) {
    audio.paused ? audio.play() : audio.pause();
  } else {
    loadTrack(i, true);
  }
};

playBtn.addEventListener('click', () => {
  if (audio.paused) audio.play().catch(() => {});
  else audio.pause();
});
prevBtn.addEventListener('click', () => {
  if (audio.currentTime > 3) { audio.currentTime = 0; return; }
  loadTrack(idx - 1, true);
});
nextBtn.addEventListener('click', () => loadTrack(idx + 1, true));

audio.addEventListener('play', updatePlayState);
audio.addEventListener('pause', updatePlayState);
audio.addEventListener('ended', () => {
  if (idx + 1 < tracks.length) loadTrack(idx + 1, true);
  else updatePlayState();
});

audio.addEventListener('timeupdate', () => {
  if (dragging) return;
  const dur = audio.duration || tracks[idx].duration || 0;
  const cur = audio.currentTime || 0;
  const pct = dur > 0 ? Math.min(100, (cur / dur) * 100) : 0;
  seekFill.style.width = pct + '%';
  seekThumb.style.left = pct + '%';
  tCur.textContent = fmtTime(cur);
  tRem.textContent = '-' + fmtTime(Math.max(0, dur - cur));
});

audio.addEventListener('progress', () => {
  const dur = audio.duration || tracks[idx].duration || 0;
  if (dur > 0 && audio.buffered.length > 0) {
    const end = audio.buffered.end(audio.buffered.length - 1);
    seekBuf.style.width = Math.min(100, (end / dur) * 100) + '%';
  }
});

function seekFromEvent(e) {
  const rect = seekTrack.getBoundingClientRect();
  const x = (e.touches ? e.touches[0].clientX : e.clientX) - rect.left;
  const ratio = Math.max(0, Math.min(1, x / rect.width));
  const dur = audio.duration || tracks[idx].duration || 0;
  seekFill.style.width = (ratio * 100) + '%';
  seekThumb.style.left = (ratio * 100) + '%';
  tCur.textContent = fmtTime(ratio * dur);
  tRem.textContent = '-' + fmtTime(Math.max(0, dur - ratio * dur));
  return ratio * dur;
}

seekTrack.addEventListener('pointerdown', e => {
  dragging = true;
  seekTrack.classList.add('dragging');
  seekTrack.setPointerCapture(e.pointerId);
  seekFromEvent(e);
});
seekTrack.addEventListener('pointermove', e => {
  if (dragging) seekFromEvent(e);
});
seekTrack.addEventListener('pointerup', e => {
  if (!dragging) return;
  dragging = false;
  seekTrack.classList.remove('dragging');
  const target = seekFromEvent(e);
  if (isFinite(target)) audio.currentTime = target;
});

let lastVol = 1;
let audioCtx = null;
let gainNode = null;

function ensureAudioGraph() {
  if (audioCtx) {
    if (audioCtx.state === 'suspended') audioCtx.resume().catch(() => {});
    return;
  }
  const AC = window.AudioContext || window.webkitAudioContext;
  if (!AC) return;
  try {
    audioCtx = new AC();
    const src = audioCtx.createMediaElementSource(audio);
    gainNode = audioCtx.createGain();
    src.connect(gainNode);
    gainNode.connect(audioCtx.destination);
    gainNode.gain.value = audio.muted ? 0 : lastVol;
    audio.volume = 1;
    if (audioCtx.state === 'suspended') audioCtx.resume().catch(() => {});
  } catch (e) {
    audioCtx = null;
    gainNode = null;
  }
}

function applyVolume(v) {
  const val = Math.max(0, Math.min(1, parseFloat(v) || 0));
  if (val > 0) lastVol = val;
  audio.muted = val === 0;
  if (gainNode) {
    if (audioCtx && audioCtx.state === 'suspended') audioCtx.resume().catch(() => {});
    gainNode.gain.value = val;
    audio.volume = 1;
  } else {
    try { audio.volume = val; } catch (e) {}
  }
  volRange.value = val;
  volRange.style.background = `linear-gradient(to right, #fff ${val * 100}%, rgba(255,255,255,0.16) ${val * 100}%)`;
}

audio.addEventListener('play', () => ensureAudioGraph());
volRange.addEventListener('input', () => { ensureAudioGraph(); applyVolume(volRange.value); });
volRange.addEventListener('change', () => { ensureAudioGraph(); applyVolume(volRange.value); });
muteBtn.addEventListener('click', () => {
  ensureAudioGraph();
  if (audio.muted || parseFloat(volRange.value) === 0) {
    applyVolume(lastVol > 0 ? lastVol : 1);
  } else {
    lastVol = parseFloat(volRange.value) || 1;
    audio.muted = true;
    if (gainNode) gainNode.gain.value = 0;
    volRange.value = 0;
    volRange.style.background = 'rgba(255,255,255,0.16)';
  }
});
applyVolume(1);

document.addEventListener('keydown', e => {
  if (e.target.tagName === 'INPUT') return;
  if (e.code === 'Space') { e.preventDefault(); playBtn.click(); }
  else if (e.code === 'ArrowRight') { audio.currentTime = Math.min(audio.duration || 0, audio.currentTime + 5); }
  else if (e.code === 'ArrowLeft') { audio.currentTime = Math.max(0, audio.currentTime - 5); }
});

loadTrack(0, false);
</script>
</body>
</html>
"""
