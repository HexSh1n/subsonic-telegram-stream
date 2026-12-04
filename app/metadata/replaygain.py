"""Расчёт ReplayGain (EBU R128, цель -18 LUFS) через ffmpeg."""
from __future__ import annotations

import asyncio
import logging
import re
from pathlib import Path
from typing import Optional, Tuple

log = logging.getLogger("tgstream.replaygain")

TARGET_LUFS = -18.0
_RE_LUFS = re.compile(r"Summary:.*?Integrated loudness:.*?I:\s*([+-]?\d+(?:\.\d+)?)\s*LUFS", re.S)
_RE_PEAK = re.compile(r"True peak:.*?Peak:\s*([+-]?\d+(?:\.\d+)?)\s*dBFS", re.S)

_sem = asyncio.Semaphore(1)


async def analyze_replaygain(path: Path) -> Optional[Tuple[float, float]]:
    """Возвращает (track_gain_db, track_peak_linear) или None при ошибке."""
    if not path.exists():
        return None
    async with _sem:
        try:
            proc = await asyncio.create_subprocess_exec(
                "nice", "-n", "15",
                "ffmpeg", "-hide_banner", "-nostats", "-vn",
                "-i", str(path),
                "-af", "ebur128=peak=true",
                "-f", "null", "-",
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE,
            )
            _, err_bytes = await asyncio.wait_for(proc.communicate(), timeout=60.0)
            if proc.returncode != 0:
                return None
            text = err_bytes.decode("utf-8", errors="replace")
            m_lufs = _RE_LUFS.search(text)
            if not m_lufs:
                return None
            lufs = float(m_lufs.group(1))
            gain = round(TARGET_LUFS - lufs, 2)
            m_peak = _RE_PEAK.search(text)
            peak = round(10 ** (float(m_peak.group(1)) / 20.0), 6) if m_peak else 1.0
            return gain, peak
        except Exception as e:
            log.debug("ReplayGain error (%s): %s", path.name, e)
            return None
