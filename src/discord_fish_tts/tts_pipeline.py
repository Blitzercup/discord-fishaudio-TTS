"""Per-guild TTS pipeline: FIFO queue, dedicated worker, skip semantics."""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import queue as _queue
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Optional

import discord

from .audio_source import StreamingOpusAudioSource
from .config_store import ConfigStore
from .fish_client import FishConfig, stream_opus_ogg
from .ogg_demux import OggDemuxer
from .voice_manager import VoiceManager

log = logging.getLogger(__name__)

QUEUE_MAXSIZE_DEFAULT = 20
PLAY_TIMEOUT_S = 120
FRAME_QUEUE_MAXSIZE = 200
USER_VOICES_PATH = Path("data/user_voices.json")


def get_user_voice(user_id: int) -> str | None:
    if not USER_VOICES_PATH.exists():
        return None
    try:
        data = json.loads(USER_VOICES_PATH.read_text(encoding="utf-8"))
        val = data.get(str(user_id))
        return val.strip() if isinstance(val, str) and val.strip() else None
    except Exception:
        return None


def set_user_voice(user_id: int, voice_id: str | None) -> None:
    USER_VOICES_PATH.parent.mkdir(parents=True, exist_ok=True)
    data: dict[str, str] = {}
    if USER_VOICES_PATH.exists():
        try:
            data = json.loads(USER_VOICES_PATH.read_text(encoding="utf-8"))
        except Exception:
            data = {}
    if voice_id:
        data[str(user_id)] = voice_id.strip().rstrip("/").split("/")[-1]
    else:
        data.pop(str(user_id), None)
    USER_VOICES_PATH.write_text(json.dumps(data, indent=2), encoding="utf-8")


async def _put_with_backpressure(q: "_queue.Queue", item: bytes) -> None:
    while True:
        try:
            q.put_nowait(item)
            return
        except _queue.Full:
            await asyncio.sleep(0.005)


@dataclass
class TTSJob:
    text: str
    user_id: int
    guild_id: int
    voice_channel_id: int
    voice_id: Optional[str] = None


class GuildTTSPipeline:
    def __init__(
        self,
        guild_id: int,
        fish_cfg: FishConfig,
        voice_manager: VoiceManager,
        loop: asyncio.AbstractEventLoop,
        config_store: ConfigStore,
        queue_maxsize: int = QUEUE_MAXSIZE_DEFAULT,
    ) -> None:
        self.guild_id = guild_id
        self._fish_cfg = fish_cfg
        self._voice_manager = voice_manager
        self._loop = loop
        self._config_store = config_store
        self._queue: asyncio.Queue[TTSJob] = asyncio.Queue(maxsize=queue_maxsize)
        self._worker: Optional[asyncio.Task] = None
        self._current_task: Optional[asyncio.Task] = None
        self._stop_flag = False

    async def start(self) -> None:
        if self._worker is None:
            self._worker = asyncio.create_task(self._run(), name=f"tts-worker-{self.guild_id}")

    async def stop(self) -> None:
        self._stop_flag = True
        if self._current_task and not self._current_task.done():
            self._current_task.cancel()
        if self._worker:
            self._worker.cancel()
            with contextlib.suppress(BaseException):
                await self._worker
            self._worker = None

    async def enqueue(self, job: TTSJob) -> None:
        self._queue.put_nowait(job)

    async def skip_current(self) -> bool:
        t = self._current_task
        if t and not t.done():
            t.cancel()
            return True
        return False

    async def _run(self) -> None:
        while not self._stop_flag:
            try:
                job = await self._queue.get()
            except asyncio.CancelledError:
                return
            try:
                self._current_task = asyncio.create_task(
                    self._play_one(job), name=f"tts-job-{self.guild_id}"
                )
                await self._current_task
            except asyncio.CancelledError:
                pass
            except Exception:
                log.exception("TTS job failed")
            finally:
                self._current_task = None
                self._queue.task_done()

    async def _play_one(self, job: TTSJob) -> None:
        voice_client = self._voice_manager.get_voice_client_in_channel(
            job.guild_id, job.voice_channel_id
        )
        if voice_client is None:
            raise RuntimeError(
                "bot is not in the requested voice channel; /join required"
            )

        voice_id = job.voice_id or get_user_voice(job.user_id) or self._config_store.get_voice_id()
        if not voice_id:
            raise RuntimeError(
                "no voice_id configured; run /myvoice set <id> or /voice set <id>"
            )
        fish_cfg = replace(self._fish_cfg, voice_id=voice_id)

        frame_queue: _queue.Queue[bytes | None] = _queue.Queue(
            maxsize=FRAME_QUEUE_MAXSIZE
        )
        demux = OggDemuxer()
        source = StreamingOpusAudioSource(frame_queue)

        async def producer() -> None:
            try:
                async for chunk in stream_opus_ogg(job.text, fish_cfg):
                    demux.feed(chunk)
                    for pkt in demux.packets():
                        await _put_with_backpressure(frame_queue, pkt)
                for pkt in demux.flush():
                    await _put_with_backpressure(frame_queue, pkt)
            finally:
                try:
                    frame_queue.put_nowait(None)
                except _queue.Full:
                    pass

        producer_task = asyncio.create_task(producer(), name="tts-producer")
        play_done = asyncio.Event()

        def after(error: Optional[Exception]) -> None:
            if error is not None:
                log.warning("voice_client.play after-error: %r", error)
            self._loop.call_soon_threadsafe(play_done.set)

        try:
            voice_client.play(source, after=after)
            await asyncio.wait_for(play_done.wait(), timeout=PLAY_TIMEOUT_S)
        finally:
            producer_task.cancel()
            with contextlib.suppress(BaseException):
                await producer_task
            try:
                if voice_client.is_playing():
                    voice_client.stop()
            except Exception:
                pass


class PipelineRegistry:
    def __init__(
        self,
        fish_cfg: FishConfig,
        voice_manager: VoiceManager,
        loop: asyncio.AbstractEventLoop,
        config_store: ConfigStore,
    ) -> None:
        self._fish_cfg = fish_cfg
        self._voice_manager = voice_manager
        self._loop = loop
        self._config_store = config_store
        self._pipelines: dict[int, GuildTTSPipeline] = {}

    def get_or_create(self, guild_id: int) -> GuildTTSPipeline:
        p = self._pipelines.get(guild_id)
        if p is None:
            p = GuildTTSPipeline(
                guild_id, self._fish_cfg, self._voice_manager,
                self._loop, self._config_store,
            )
            self._pipelines[guild_id] = p
            asyncio.create_task(p.start())
        return p

    async def shutdown_all(self) -> None:
        for p in list(self._pipelines.values()):
            await p.stop()
        self._pipelines.clear()
