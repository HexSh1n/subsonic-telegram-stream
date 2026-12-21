"""Обёртка над Telethon-клиентом: подключение, прокси, пул download-сендеров и кэш InputDocument."""
from __future__ import annotations

import asyncio
import logging
import random
import time
from collections import OrderedDict
from typing import Dict, List, Optional, Tuple

from telethon import TelegramClient, functions
from telethon.network import MTProtoSender
from telethon.tl.alltlobjects import LAYER
from telethon.tl.types import InputDocumentFileLocation, InputPeerChannel

log = logging.getLogger("tgstream.tg")


def build_telethon_client(cfg) -> TelegramClient:
    """TelegramClient с учётом опционального прокси из config.yaml."""
    proxy = getattr(cfg.telegram, "proxy", None)
    kwargs = {}
    if proxy:
        ptype = str(proxy.get("type", "mtproto")).lower()
        server, port = str(proxy["server"]), int(proxy["port"])
        if ptype == "mtproto":
            from telethon.network.connection import ConnectionTcpMTProxyRandomizedIntermediate

            kwargs["connection"] = ConnectionTcpMTProxyRandomizedIntermediate
            kwargs["proxy"] = (server, port, str(proxy["secret"]))
            log.info("Telegram: используется MTProto-прокси %s:%d", server, port)
        else:
            kwargs["proxy"] = (ptype, server, port)
            log.info("Telegram: используется %s-прокси %s:%d", ptype, server, port)
    return TelegramClient(str(cfg.session_path), cfg.telegram.api_id, cfg.telegram.api_hash, **kwargs)


class TgGateway:
    def __init__(self, cfg):
        self.cfg = cfg
        self.client = build_telethon_client(cfg)
        self.ready = False
        self._msg_cache: OrderedDict = OrderedDict()
        self._dl_pools: Dict[int, asyncio.Queue] = {}
        self._dl_pool_locks: Dict[int, asyncio.Lock] = {}
        self._dl_senders_all: List[MTProtoSender] = []
        self._keepalive_task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        try:
            await self.client.connect()
            self.ready = await self.client.is_user_authorized()
            if self.ready:
                me = await self.client.get_me()
                log.info("Telegram: авторизован как %s", getattr(me, "username", None) or getattr(me, "first_name", "?"))
                if self._keepalive_task is None or self._keepalive_task.done():
                    self._keepalive_task = asyncio.create_task(self._dl_keepalive_loop())
            else:
                log.warning("Telegram: сессия не авторизована — запусти `python -m app.login`")
        except Exception:
            log.exception("Telegram: не удалось подключиться")

    async def stop(self) -> None:
        if self._keepalive_task is not None:
            self._keepalive_task.cancel()
            try:
                await self._keepalive_task
            except asyncio.CancelledError:
                pass
            self._keepalive_task = None
        for sender in list(self._dl_senders_all):
            try:
                await sender.disconnect()
            except Exception:
                pass
        self._dl_senders_all.clear()
        self._dl_pools.clear()
        try:
            await self.client.disconnect()
        except Exception:
            pass

    async def _create_dl_sender(self, dc_id: int) -> MTProtoSender:
        """Создать выделенное MTProto-соединение для параллельного скачивания с dc_id."""
        if dc_id == self.client.session.dc_id:
            dc = await self.client._get_dc(dc_id)
            sender = MTProtoSender(self.client.session.auth_key, loggers=self.client._log)
            await sender.connect(self.client._connection(
                dc.ip_address,
                dc.port,
                dc.id,
                loggers=self.client._log,
                proxy=self.client._proxy,
                local_addr=self.client._local_addr,
            ))
            await sender.send(functions.InvokeWithLayerRequest(LAYER, self.client._init_request))
        else:
            sender = await self.client._create_exported_sender(dc_id)
        self._dl_senders_all.append(sender)
        return sender

    async def get_dl_pool(self, dc_id: int, size: int = 3) -> asyncio.Queue:
        pool = self._dl_pools.get(dc_id)
        if pool is not None:
            return pool
        lock = self._dl_pool_locks.setdefault(dc_id, asyncio.Lock())
        async with lock:
            pool = self._dl_pools.get(dc_id)
            if pool is not None:
                return pool
            pool = asyncio.Queue()
            results = await asyncio.gather(
                *(self._create_dl_sender(dc_id) for _ in range(size)),
                return_exceptions=True,
            )
            ok = 0
            for res in results:
                if isinstance(res, Exception):
                    log.warning("Не удалось создать download-сендер для DC%d: %s", dc_id, res)
                else:
                    pool.put_nowait(res)
                    ok += 1
            if ok == 0:
                raise RuntimeError(f"Не удалось создать ни одного download-сендера для DC{dc_id}")
            log.info("Создан пул из %d параллельных download-сендеров для DC%d", ok, dc_id)
            self._dl_pools[dc_id] = pool
            return pool

    async def replace_dl_sender(self, old_sender: MTProtoSender, dc_id: int) -> Optional[MTProtoSender]:
        try:
            await old_sender.disconnect()
        except Exception:
            pass
        if old_sender in self._dl_senders_all:
            self._dl_senders_all.remove(old_sender)
        try:
            return await self._create_dl_sender(dc_id)
        except Exception as e:
            log.warning("Пересоздание download-сендера для DC%d не удалось: %s", dc_id, e)
            return None

    async def _dl_keepalive_loop(self) -> None:
        """Периодический Ping по простаивающим download-сендерам, чтобы Telegram не рвал TCP."""
        while True:
            try:
                await asyncio.sleep(45)
                for dc_id, pool in list(self._dl_pools.items()):
                    idle: List[MTProtoSender] = []
                    while True:
                        try:
                            idle.append(pool.get_nowait())
                        except asyncio.QueueEmpty:
                            break
                    for sender in idle:
                        try:
                            await asyncio.wait_for(
                                sender.send(functions.PingRequest(ping_id=random.getrandbits(63))),
                                timeout=8.0,
                            )
                            pool.put_nowait(sender)
                        except asyncio.CancelledError:
                            pool.put_nowait(sender)
                            raise
                        except Exception:
                            new_s = await self.replace_dl_sender(sender, dc_id)
                            if new_s is not None:
                                pool.put_nowait(new_s)
            except asyncio.CancelledError:
                break
            except Exception:
                log.debug("Ошибка в _dl_keepalive_loop", exc_info=True)

    async def get_message(self, chat_id: int, msg_id: int, force: bool = False):
        """Сообщение по (chat_id, msg_id) с кэшем в памяти и фолбэком через access_hash."""
        key = (chat_id, msg_id)
        if not force:
            cached = self._msg_cache.get(key)
            if cached is not None:
                msg, ts = cached
                if time.monotonic() - ts < 1800:
                    self._msg_cache.move_to_end(key)
                    return msg
                self._msg_cache.pop(key, None)

        msg = None
        try:
            msg = await self.client.get_messages(chat_id, ids=msg_id)
        except Exception as e:
            log.debug("get_messages(%s, %s) через сессию не удался: %s", chat_id, msg_id, e)

        if msg is None:
            from ..runtime import runtime

            access_hash = await runtime.lib.channel_access_hash(chat_id) if runtime.lib else None
            if access_hash is None:
                return None
            try:
                peer = InputPeerChannel(chat_id, access_hash)
                msg = await self.client.get_messages(peer, ids=msg_id)
            except Exception as e:
                log.warning("get_messages(%s, %s) через access_hash не удался: %s", chat_id, msg_id, e)
                return None

        if msg is not None:
            self._msg_cache[key] = (msg, time.monotonic())
            while len(self._msg_cache) > 500:
                self._msg_cache.popitem(last=False)
        return msg

    async def resolve_location(
        self, track: dict, force_refresh: bool = False
    ) -> Optional[Tuple[InputDocumentFileLocation, int]]:
        """Получить (InputDocumentFileLocation, dc_id) из кэша БД или через get_message."""
        if (
            not force_refresh
            and track.get("tg_doc_id")
            and track.get("tg_access_hash") is not None
            and track.get("tg_file_ref")
            and track.get("tg_dc_id")
        ):
            loc = InputDocumentFileLocation(
                id=int(track["tg_doc_id"]),
                access_hash=int(track["tg_access_hash"]),
                file_reference=bytes(track["tg_file_ref"]),
                thumb_size="",
            )
            return loc, int(track["tg_dc_id"])

        msg = await self.get_message(int(track["chat_id"]), int(track["msg_id"]), force=force_refresh)
        if msg is None:
            return None
        doc = getattr(msg, "document", None) or getattr(msg, "audio", None)
        if doc is None:
            return None

        dc_id = int(getattr(doc, "dc_id", None) or self.client.session.dc_id)
        file_ref = bytes(doc.file_reference or b"")
        track["tg_doc_id"] = int(doc.id)
        track["tg_access_hash"] = int(doc.access_hash)
        track["tg_file_ref"] = file_ref
        track["tg_dc_id"] = dc_id

        from ..runtime import runtime
        if runtime.lib is not None:
            try:
                await runtime.lib.save_tg_location(track["id"], doc.id, doc.access_hash, file_ref, dc_id)
            except Exception:
                log.debug("Не удалось сохранить tg_location для %s", track["id"])

        loc = InputDocumentFileLocation(
            id=int(doc.id),
            access_hash=int(doc.access_hash),
            file_reference=file_ref,
            thumb_size="",
        )
        return loc, dc_id
