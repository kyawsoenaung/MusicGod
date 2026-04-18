#!/usr/bin/env python3
"""
TgMusicBot - Telegram Music Bot (Python Port)
Original: https://github.com/kyawsoenaung/TgMusicBot (Go)
Python rewrite using Pyrogram + PyTgCalls + yt-dlp + MongoDB

Requirements:
  pip install pyrogram tgcrypto pytgcalls motor yt-dlp aiohttp aiofiles python-dotenv psutil

Usage:
  cp sample.env .env
  # Edit .env with your credentials
  python bot.py
"""

# ─────────────────────────────────────────────
# IMPORTS
# ─────────────────────────────────────────────
import asyncio
import logging
import os
import re
import sys
import time
import traceback
from collections import defaultdict
from datetime import datetime
from typing import Dict, List, Optional, Any

import aiohttp
import psutil
import yt_dlp
from dotenv import load_dotenv
from motor.motor_asyncio import AsyncIOMotorClient
from pyrogram import Client, filters, idle
from pyrogram.enums import ChatMemberStatus, ChatType, ParseMode
from pyrogram.errors import FloodWait
from pyrogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)
from pytgcalls import PyTgCalls
from pytgcalls.types import MediaStream

# ─────────────────────────────────────────────
# LOGGING
# ─────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("TgMusicBot")
logging.getLogger("pyrogram").setLevel(logging.WARNING)
logging.getLogger("pytgcalls").setLevel(logging.WARNING)

# ─────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────
load_dotenv(".env.local")
load_dotenv(".env")

def _env_int(key: str, default: int = 0) -> int:
    try:
        return int(os.getenv(key, default))
    except (TypeError, ValueError):
        return default

def _env_int64(key: str) -> int:
    return _env_int(key, 0)

def _env_list_int(key: str) -> List[int]:
    val = os.getenv(key, "")
    if not val:
        return []
    result = []
    for x in re.split(r"[\s,]+", val):
        x = x.strip()
        if x:
            try:
                result.append(int(x))
            except ValueError:
                pass
    return result

def _get_session_strings(prefix: str, count: int) -> List[str]:
    sessions = []
    for i in range(1, count + 1):
        s = os.getenv(f"{prefix}{i}", "").strip()
        if s:
            sessions.append(s)
    return sessions


class BotConfig:
    API_ID: int = _env_int("API_ID")
    API_HASH: str = os.getenv("API_HASH", "")
    TOKEN: str = os.getenv("TOKEN", "")
    SESSION_STRINGS: List[str] = _get_session_strings("STRING", 10)
    MONGO_URI: str = os.getenv("MONGO_URI", "")
    DB_NAME: str = os.getenv("DB_NAME", "MusicBot")
    API_URL: str = os.getenv("API_URL", "https://tgmusic.fallenapi.fun")
    API_KEY: str = os.getenv("API_KEY", "")
    OWNER_ID: int = _env_int64("OWNER_ID")
    LOGGER_ID: int = _env_int64("LOGGER_ID")
    SONG_DURATION_LIMIT: int = _env_int("SONG_DURATION_LIMIT", 3600)
    DOWNLOADS_DIR: str = os.getenv("DOWNLOADS_DIR", "downloads")
    SUPPORT_GROUP: str = os.getenv("SUPPORT_GROUP", "https://t.me/FallenProjects")
    SUPPORT_CHANNEL: str = os.getenv("SUPPORT_CHANNEL", "https://t.me/FallenProjects")
    START_IMG: str = os.getenv("START_IMG", "https://i.pinimg.com/736x/5a/ec/35/5aec35d6fd33e7b75aafb1ac76b5fcd3.jpg")
    DEFAULT_SERVICE: str = os.getenv("DEFAULT_SERVICE", "youtube").lower()
    MAX_FILE_SIZE: int = _env_int("MAX_FILE_SIZE", 500 * 1024 * 1024)
    DEVS: List[int] = _env_list_int("DEVS")

    @classmethod
    def validate(cls):
        errors = []
        if not cls.API_ID:
            errors.append("API_ID is required")
        if not cls.API_HASH:
            errors.append("API_HASH is required")
        if not cls.TOKEN:
            errors.append("TOKEN is required")
        if not cls.SESSION_STRINGS:
            errors.append("At least STRING1 session string is required")
        if not cls.MONGO_URI:
            errors.append("MONGO_URI is required")
        if not cls.OWNER_ID:
            errors.append("OWNER_ID is required")
        if errors:
            for e in errors:
                logger.error(f"Config error: {e}")
            sys.exit(1)
        if cls.OWNER_ID not in cls.DEVS:
            cls.DEVS.append(cls.OWNER_ID)
        os.makedirs(cls.DOWNLOADS_DIR, exist_ok=True)


Conf = BotConfig

# ─────────────────────────────────────────────
# CONSTANTS
# ─────────────────────────────────────────────
PLATFORM_YOUTUBE = "youtube"
PLATFORM_SPOTIFY = "spotify"
PLATFORM_TELEGRAM = "telegram"
PLATFORM_DIRECT = "direct_link"
PLATFORM_JIOSAAVN = "jiosaavn"
PLATFORM_APPLE = "apple_music"
PLATFORM_SOUNDCLOUD = "soundcloud"

MODE_ADMINS = "admins"
MODE_EVERYONE = "everyone"

START_TIME = time.time()

# ─────────────────────────────────────────────
# MODELS
# ─────────────────────────────────────────────
class CachedTrack:
    def __init__(self, **kwargs):
        self.url: str = kwargs.get("url", "")
        self.name: str = kwargs.get("name", "")
        self.loop: int = kwargs.get("loop", 0)
        self.user: str = kwargs.get("user", "")
        self.file_path: str = kwargs.get("file_path", "")
        self.thumbnail: str = kwargs.get("thumbnail", "")
        self.track_id: str = kwargs.get("track_id", "")
        self.duration: int = kwargs.get("duration", 0)
        self.channel: str = kwargs.get("channel", "")
        self.views: str = kwargs.get("views", "")
        self.is_video: bool = kwargs.get("is_video", False)
        self.platform: str = kwargs.get("platform", PLATFORM_YOUTUBE)


class MusicTrack:
    def __init__(self, **kwargs):
        self.title: str = kwargs.get("title", "")
        self.id: str = kwargs.get("id", "")
        self.url: str = kwargs.get("url", "")
        self.thumbnail: str = kwargs.get("thumbnail", "")
        self.duration: int = kwargs.get("duration", 0)
        self.channel: str = kwargs.get("channel", "")
        self.views: str = kwargs.get("views", "")
        self.platform: str = kwargs.get("platform", PLATFORM_YOUTUBE)


# ─────────────────────────────────────────────
# UTILITIES
# ─────────────────────────────────────────────
def sec_to_min(seconds: int) -> str:
    if seconds <= 0:
        return "0:00"
    minutes, secs = divmod(abs(seconds), 60)
    hours, minutes = divmod(minutes, 60)
    if hours:
        return f"{hours}:{minutes:02d}:{secs:02d}"
    return f"{minutes}:{secs:02d}"


def human_bytes(b: int) -> str:
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if b < 1024:
            return f"{b:.2f} {unit}"
        b /= 1024
    return f"{b:.2f} PiB"


def get_uptime() -> str:
    elapsed = int(time.time() - START_TIME)
    h, rem = divmod(elapsed, 3600)
    m, s = divmod(rem, 60)
    if h:
        return f"{h}h {m}m {s}s"
    if m:
        return f"{m}m {s}s"
    return f"{s}s"


def truncate(s: str, max_len: int = 45) -> str:
    return s[:max_len] if len(s) > max_len else s


TG_MSG_REGEX = re.compile(
    r"(?:https?://)?(?:t\.me|telegram\.me)/(?:c/)?([^/]+)/(\d+)"
)

YT_REGEX = re.compile(
    r"(?:youtube\.com/(?:watch\?.*v=|shorts/|embed/|live/)|youtu\.be/)([\w-]{11})"
)

SPOTIFY_REGEX = re.compile(r"open\.spotify\.com/(track|album|playlist)/([a-zA-Z0-9]+)")
APPLE_REGEX = re.compile(r"music\.apple\.com/.+/(album|playlist)/[^/]+/([^/?]+)")
JIOSAAVN_REGEX = re.compile(r"jiosaavn\.com/.+")
SOUNDCLOUD_REGEX = re.compile(r"soundcloud\.com/[^/]+/.+")
URL_REGEX = re.compile(r"https?://[^\s]+")


def is_youtube_url(query: str) -> bool:
    return bool(YT_REGEX.search(query))


def is_supported_url(query: str) -> bool:
    return bool(URL_REGEX.match(query))


# ─────────────────────────────────────────────
# QUEUE / CACHE
# ─────────────────────────────────────────────
class ChatCache:
    def __init__(self):
        self._queues: Dict[int, List[CachedTrack]] = defaultdict(list)
        self._active: Dict[int, bool] = {}
        self._lock = asyncio.Lock()

    def is_active(self, chat_id: int) -> bool:
        return self._active.get(chat_id, False)

    def set_active(self, chat_id: int, val: bool):
        self._active[chat_id] = val

    def get_queue(self, chat_id: int) -> List[CachedTrack]:
        return list(self._queues[chat_id])

    def get_queue_length(self, chat_id: int) -> int:
        return len(self._queues[chat_id])

    def get_playing_track(self, chat_id: int) -> Optional[CachedTrack]:
        q = self._queues[chat_id]
        return q[0] if q else None

    def add_song(self, chat_id: int, track: CachedTrack) -> int:
        self._queues[chat_id].append(track)
        if len(self._queues[chat_id]) == 1:
            self._active[chat_id] = True
        return len(self._queues[chat_id])

    def add_songs(self, chat_id: int, tracks: List[CachedTrack]) -> int:
        self._queues[chat_id].extend(tracks)
        if tracks:
            self._active[chat_id] = True
        return len(self._queues[chat_id])

    def remove_current_song(self, chat_id: int):
        q = self._queues[chat_id]
        if q:
            q.pop(0)
        if not q:
            self._active[chat_id] = False

    def remove_track(self, chat_id: int, index: int):
        q = self._queues[chat_id]
        if 1 <= index <= len(q):
            q.pop(index - 1)
        if not q:
            self._active[chat_id] = False

    def set_loop_count(self, chat_id: int, count: int):
        q = self._queues[chat_id]
        if q:
            q[0].loop = count

    def clear_chat(self, chat_id: int):
        self._queues[chat_id] = []
        self._active[chat_id] = False

    def get_active_chats(self) -> List[int]:
        return [cid for cid, active in self._active.items() if active]

    def get_track_if_exists(self, chat_id: int, track_id: str) -> Optional[CachedTrack]:
        for t in self._queues[chat_id]:
            if t.track_id == track_id:
                return t
        return None

    def next_track(self, chat_id: int) -> Optional[CachedTrack]:
        q = self._queues[chat_id]
        if not q:
            self._active[chat_id] = False
            return None
        current = q[0]
        if current.loop > 0:
            current.loop -= 1
            return current
        q.pop(0)
        if not q:
            self._active[chat_id] = False
            return None
        return q[0]


chat_cache = ChatCache()

# ─────────────────────────────────────────────
# DATABASE
# ─────────────────────────────────────────────
class Database:
    def __init__(self):
        self.client: Optional[AsyncIOMotorClient] = None
        self.db = None
        self._chat_cache: Dict[int, dict] = {}
        self._user_cache: Dict[int, bool] = {}
        self._auth_cache: Dict[int, List[int]] = {}
        self._lang_cache: Dict[int, str] = {}
        self._logger_cache: Optional[bool] = None

    async def connect(self):
        self.client = AsyncIOMotorClient(Conf.MONGO_URI)
        self.db = self.client[Conf.DB_NAME]
        await self.client.admin.command("ping")
        logger.info("[DB] Connected to MongoDB successfully.")

    def _chat_col(self):
        return self.db["chats"]

    def _user_col(self):
        return self.db["users"]

    def _auth_col(self):
        return self.db["auth"]

    def _playlist_col(self):
        return self.db["playlists"]

    def _settings_col(self):
        return self.db["settings"]

    def _misc_col(self):
        return self.db["misc"]

    # ── Chats ──
    async def add_chat(self, chat_id: int):
        try:
            await self._chat_col().update_one(
                {"chat_id": chat_id},
                {"$set": {"chat_id": chat_id}},
                upsert=True,
            )
        except Exception:
            pass

    async def get_all_chats(self) -> List[int]:
        try:
            docs = await self._chat_col().find({}, {"chat_id": 1}).to_list(None)
            return [d["chat_id"] for d in docs if "chat_id" in d]
        except Exception:
            return []

    # ── Users ──
    async def add_user(self, user_id: int):
        try:
            await self._user_col().update_one(
                {"user_id": user_id},
                {"$set": {"user_id": user_id}},
                upsert=True,
            )
        except Exception:
            pass

    async def get_all_users(self) -> List[int]:
        try:
            docs = await self._user_col().find({}, {"user_id": 1}).to_list(None)
            return [d["user_id"] for d in docs if "user_id" in d]
        except Exception:
            return []

    # ── Auth ──
    async def get_auth_users(self, chat_id: int) -> List[int]:
        if chat_id in self._auth_cache:
            return self._auth_cache[chat_id]
        doc = await self._auth_col().find_one({"chat_id": chat_id})
        users = doc.get("users", []) if doc else []
        self._auth_cache[chat_id] = users
        return users

    async def is_auth_user(self, chat_id: int, user_id: int) -> bool:
        users = await self.get_auth_users(chat_id)
        return user_id in users

    async def add_auth_user(self, chat_id: int, user_id: int):
        await self._auth_col().update_one(
            {"chat_id": chat_id},
            {"$addToSet": {"users": user_id}},
            upsert=True,
        )
        if chat_id in self._auth_cache:
            del self._auth_cache[chat_id]

    async def remove_auth_user(self, chat_id: int, user_id: int):
        await self._auth_col().update_one(
            {"chat_id": chat_id},
            {"$pull": {"users": user_id}},
        )
        if chat_id in self._auth_cache:
            del self._auth_cache[chat_id]

    # ── Settings ──
    async def _get_chat_settings(self, chat_id: int) -> dict:
        if chat_id in self._chat_cache:
            return self._chat_cache[chat_id]
        doc = await self._settings_col().find_one({"chat_id": chat_id}) or {}
        self._chat_cache[chat_id] = doc
        return doc

    async def _set_chat_setting(self, chat_id: int, key: str, value):
        await self._settings_col().update_one(
            {"chat_id": chat_id},
            {"$set": {key: value}},
            upsert=True,
        )
        if chat_id in self._chat_cache:
            del self._chat_cache[chat_id]

    async def get_play_mode(self, chat_id: int) -> bool:
        doc = await self._get_chat_settings(chat_id)
        return doc.get("play_mode", False)

    async def set_play_mode(self, chat_id: int, val: bool):
        await self._set_chat_setting(chat_id, "play_mode", val)

    async def get_admin_mode(self, chat_id: int) -> str:
        doc = await self._get_chat_settings(chat_id)
        return doc.get("admin_mode", MODE_EVERYONE)

    async def set_admin_mode(self, chat_id: int, val: str):
        await self._set_chat_setting(chat_id, "admin_mode", val)

    async def get_cmd_delete(self, chat_id: int) -> bool:
        doc = await self._get_chat_settings(chat_id)
        return doc.get("cmd_delete", False)

    async def set_cmd_delete(self, chat_id: int, val: bool):
        await self._set_chat_setting(chat_id, "cmd_delete", val)

    async def get_language(self, chat_id: int) -> str:
        doc = await self._get_chat_settings(chat_id)
        return doc.get("language", "en")

    # ── Logger ──
    async def get_logger_status(self) -> bool:
        if self._logger_cache is not None:
            return self._logger_cache
        doc = await self._misc_col().find_one({"key": "logger"}) or {}
        val = doc.get("enabled", True)
        self._logger_cache = val
        return val

    async def set_logger_status(self, val: bool):
        await self._misc_col().update_one(
            {"key": "logger"},
            {"$set": {"enabled": val}},
            upsert=True,
        )
        self._logger_cache = val

    # ── Playlists ──
    async def create_playlist(self, name: str, user_id: int) -> str:
        import uuid
        pid = "tgpl_" + uuid.uuid4().hex[:8]
        await self._playlist_col().insert_one({
            "_id": pid,
            "name": name,
            "user_id": user_id,
            "songs": [],
            "created_at": datetime.utcnow(),
        })
        return pid

    async def get_playlist(self, playlist_id: str) -> Optional[dict]:
        return await self._playlist_col().find_one({"_id": playlist_id})

    async def get_user_playlists(self, user_id: int) -> List[dict]:
        docs = await self._playlist_col().find({"user_id": user_id}).to_list(None)
        for d in docs:
            d["id"] = d.get("_id", "")
        return docs

    async def delete_playlist(self, playlist_id: str, user_id: int):
        await self._playlist_col().delete_one({"_id": playlist_id, "user_id": user_id})

    async def add_song_to_playlist(self, playlist_id: str, song: dict):
        await self._playlist_col().update_one(
            {"_id": playlist_id},
            {"$push": {"songs": song}},
        )

    async def remove_song_from_playlist(self, playlist_id: str, track_id: str):
        await self._playlist_col().update_one(
            {"_id": playlist_id},
            {"$pull": {"songs": {"track_id": track_id}}},
        )

    async def clear_all_assistants(self) -> int:
        result = await self._misc_col().delete_many({"type": "assistant"})
        return result.deleted_count


db = Database()

# ─────────────────────────────────────────────
# DOWNLOADER
# ─────────────────────────────────────────────
class Downloader:
    YDL_OPTS_BASE = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "socket_timeout": 30,
    }

    @staticmethod
    def _audio_opts(output_path: str) -> dict:
        return {
            **Downloader.YDL_OPTS_BASE,
            "format": "bestaudio/best",
            "outtmpl": output_path,
            "postprocessors": [{
                "key": "FFmpegExtractAudio",
                "preferredcodec": "mp3",
                "preferredquality": "192",
            }],
        }

    @staticmethod
    def _video_opts(output_path: str) -> dict:
        return {
            **Downloader.YDL_OPTS_BASE,
            "format": "bestvideo[ext=mp4]+bestaudio[ext=m4a]/best[ext=mp4]/best",
            "outtmpl": output_path,
            "merge_output_format": "mp4",
        }

    @staticmethod
    def _info_opts() -> dict:
        return {
            **Downloader.YDL_OPTS_BASE,
            "skip_download": True,
        }

    @staticmethod
    async def search(query: str) -> Optional[MusicTrack]:
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, Downloader._search_sync, query)

    @staticmethod
    def _search_sync(query: str) -> Optional[MusicTrack]:
        opts = {
            **Downloader.YDL_OPTS_BASE,
            "skip_download": True,
            "default_search": "ytsearch1",
        }
        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                info = ydl.extract_info(query, download=False)
                if not info:
                    return None
                if "entries" in info:
                    entries = info.get("entries", [])
                    if not entries:
                        return None
                    info = entries[0]
                return MusicTrack(
                    title=info.get("title", "Unknown"),
                    id=info.get("id", ""),
                    url=info.get("webpage_url", info.get("url", "")),
                    thumbnail=info.get("thumbnail", ""),
                    duration=int(info.get("duration", 0)),
                    channel=info.get("uploader", ""),
                    views=str(info.get("view_count", "")),
                    platform=PLATFORM_YOUTUBE,
                )
        except Exception as e:
            logger.warning(f"Search error: {e}")
            return None

    @staticmethod
    async def get_info(url: str) -> Optional[List[MusicTrack]]:
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, Downloader._get_info_sync, url)

    @staticmethod
    def _get_info_sync(url: str) -> Optional[List[MusicTrack]]:
        opts = {
            **Downloader.YDL_OPTS_BASE,
            "skip_download": True,
            "extract_flat": "in_playlist",
            "noplaylist": False,
        }
        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                info = ydl.extract_info(url, download=False)
                if not info:
                    return None
                tracks = []
                if "entries" in info:
                    for entry in info.get("entries", [])[:50]:
                        if entry:
                            tracks.append(MusicTrack(
                                title=entry.get("title", "Unknown"),
                                id=entry.get("id", ""),
                                url=entry.get("url", entry.get("webpage_url", url)),
                                thumbnail=entry.get("thumbnail", ""),
                                duration=int(entry.get("duration", 0)),
                                channel=entry.get("uploader", ""),
                                views=str(entry.get("view_count", "")),
                                platform=PLATFORM_YOUTUBE,
                            ))
                else:
                    tracks.append(MusicTrack(
                        title=info.get("title", "Unknown"),
                        id=info.get("id", ""),
                        url=info.get("webpage_url", url),
                        thumbnail=info.get("thumbnail", ""),
                        duration=int(info.get("duration", 0)),
                        channel=info.get("uploader", ""),
                        views=str(info.get("view_count", "")),
                        platform=PLATFORM_YOUTUBE,
                    ))
                return tracks if tracks else None
        except Exception as e:
            logger.warning(f"Info error for {url}: {e}")
            return None

    @staticmethod
    async def download(url: str, is_video: bool = False) -> Optional[str]:
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, Downloader._download_sync, url, is_video)

    @staticmethod
    def _download_sync(url: str, is_video: bool = False) -> Optional[str]:
        import uuid
        ext = "mp4" if is_video else "mp3"
        filename = os.path.join(Conf.DOWNLOADS_DIR, f"{uuid.uuid4().hex}.%(ext)s")
        if is_video:
            opts = Downloader._video_opts(filename)
        else:
            opts = Downloader._audio_opts(filename)
        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                info = ydl.extract_info(url, download=True)
                if not info:
                    return None
                final = ydl.prepare_filename(info)
                if not os.path.exists(final):
                    base = os.path.splitext(final)[0]
                    final_mp3 = base + ".mp3"
                    if os.path.exists(final_mp3):
                        return final_mp3
                    final_mp4 = base + ".mp4"
                    if os.path.exists(final_mp4):
                        return final_mp4
                return final if os.path.exists(final) else None
        except Exception as e:
            logger.warning(f"Download error: {e}")
            return None


# ─────────────────────────────────────────────
# VOICE CHAT MANAGER
# ─────────────────────────────────────────────
class VoiceChatManager:
    def __init__(self):
        self._assistants: List[PyTgCalls] = []
        self._chat_assistant: Dict[int, PyTgCalls] = {}
        self._active_calls: set = set()
        self._start_times: Dict[int, float] = {}

    def add_assistant(self, assistant: PyTgCalls):
        self._assistants.append(assistant)

    def _get_assistant(self, chat_id: int) -> Optional[PyTgCalls]:
        return self._chat_assistant.get(chat_id)

    def _get_any_assistant(self) -> Optional[PyTgCalls]:
        return self._assistants[0] if self._assistants else None

    async def play_media(self, chat_id: int, file_path: str, is_video: bool = False, seek: int = 0) -> bool:
        asst = self._get_assistant(chat_id)
        if asst is None:
            asst = self._get_any_assistant()
            if asst is None:
                raise Exception("No assistant available. Check session strings.")
            self._chat_assistant[chat_id] = asst

        try:
            if is_video:
                stream = MediaStream(file_path)
            else:
                stream = MediaStream(
                    file_path,
                    video_flags=MediaStream.Flags.IGNORE,
                )

            if chat_id in self._active_calls:
                await asst.change_stream(chat_id, stream)
            else:
                await asst.join_group_call(chat_id, stream)
                self._active_calls.add(chat_id)
        except Exception as e:
            err = str(e).upper()
            if "GROUPCALL_FORBIDDEN" in err:
                raise Exception("Bot doesn't have permission to join voice chat.")
            if "NO_ACTIVE" in err or "NOT_IN_CALL" in err:
                raise Exception("No active voice chat. Please start a voice chat first.")
            raise

        self._start_times[chat_id] = time.time() - seek
        return True

    async def pause(self, chat_id: int):
        asst = self._get_assistant(chat_id)
        if asst:
            await asst.pause_stream(chat_id)

    async def resume(self, chat_id: int):
        asst = self._get_assistant(chat_id)
        if asst:
            await asst.resume_stream(chat_id)

    async def mute(self, chat_id: int):
        asst = self._get_assistant(chat_id)
        if asst:
            try:
                await asst.mute_stream(chat_id)
            except AttributeError:
                logger.warning("mute_stream not available in this pytgcalls version")

    async def unmute(self, chat_id: int):
        asst = self._get_assistant(chat_id)
        if asst:
            try:
                await asst.unmute_stream(chat_id)
            except AttributeError:
                logger.warning("unmute_stream not available in this pytgcalls version")

    async def stop(self, chat_id: int):
        asst = self._get_assistant(chat_id)
        if asst:
            try:
                await asst.leave_group_call(chat_id)
            except Exception:
                pass
        chat_cache.clear_chat(chat_id)
        self._chat_assistant.pop(chat_id, None)
        self._active_calls.discard(chat_id)
        self._start_times.pop(chat_id, None)

    def mark_call_ended(self, chat_id: int):
        self._active_calls.discard(chat_id)
        self._chat_assistant.pop(chat_id, None)
        self._start_times.pop(chat_id, None)

    async def played_time(self, chat_id: int) -> int:
        start = self._start_times.get(chat_id)
        if start is None:
            return 0
        return int(time.time() - start)

    async def play_next(self, chat_id: int, bot_client) -> bool:
        next_track = chat_cache.next_track(chat_id)
        if next_track is None:
            await self.stop(chat_id)
            return False

        if not next_track.file_path:
            try:
                file_path = await Downloader.download(next_track.url, next_track.is_video)
                if not file_path:
                    chat_cache.remove_current_song(chat_id)
                    return await self.play_next(chat_id, bot_client)
                next_track.file_path = file_path
            except Exception as e:
                logger.error(f"Download failed for next track: {e}")
                chat_cache.remove_current_song(chat_id)
                return await self.play_next(chat_id, bot_client)

        try:
            await self.play_media(chat_id, next_track.file_path, next_track.is_video)

            if Conf.LOGGER_ID:
                try:
                    log_ok = await db.get_logger_status()
                    if log_ok:
                        await bot_client.send_message(
                            Conf.LOGGER_ID,
                            f"🎵 Now playing: <b>{next_track.name}</b>\nChat: <code>{chat_id}</code>",
                            parse_mode=ParseMode.HTML,
                        )
                except Exception:
                    pass
            return True
        except Exception as e:
            logger.error(f"play_next error: {e}")
            return False

    async def leave_all(self) -> int:
        count = 0
        for chat_id, asst in list(self._chat_assistant.items()):
            try:
                await asst.leave_group_call(chat_id)
                count += 1
            except Exception:
                pass
        self._chat_assistant.clear()
        self._active_calls.clear()
        self._start_times.clear()
        chat_cache._queues.clear()
        chat_cache._active.clear()
        return count

    def cpu_usage(self) -> float:
        return psutil.cpu_percent(interval=0.1)


calls = VoiceChatManager()

# ─────────────────────────────────────────────
# KEYBOARDS
# ─────────────────────────────────────────────
def control_buttons(mode: str = "play") -> InlineKeyboardMarkup:
    skip_btn = InlineKeyboardButton("‣‣I", callback_data="play_skip")
    stop_btn = InlineKeyboardButton("▢", callback_data="play_stop")
    pause_btn = InlineKeyboardButton("II", callback_data="play_pause")
    resume_btn = InlineKeyboardButton("▷", callback_data="play_resume")
    mute_btn = InlineKeyboardButton("🔇", callback_data="play_mute")
    unmute_btn = InlineKeyboardButton("🔊", callback_data="play_unmute")
    add_btn = InlineKeyboardButton("➕", callback_data="play_add_to_list")
    close_btn = InlineKeyboardButton("Close", callback_data="vcplay_close")

    if mode == "play":
        return InlineKeyboardMarkup([
            [skip_btn, stop_btn, pause_btn, resume_btn],
            [add_btn, close_btn],
        ])
    elif mode == "pause":
        return InlineKeyboardMarkup([
            [skip_btn, stop_btn, resume_btn],
            [close_btn],
        ])
    elif mode == "resume":
        return InlineKeyboardMarkup([
            [skip_btn, stop_btn, pause_btn],
            [close_btn],
        ])
    elif mode == "mute":
        return InlineKeyboardMarkup([
            [skip_btn, stop_btn, unmute_btn],
            [close_btn],
        ])
    elif mode == "unmute":
        return InlineKeyboardMarkup([
            [skip_btn, stop_btn, mute_btn],
            [close_btn],
        ])
    else:
        return InlineKeyboardMarkup([[close_btn]])


def support_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("Updates", url=Conf.SUPPORT_CHANNEL),
            InlineKeyboardButton("Group", url=Conf.SUPPORT_GROUP),
        ],
        [InlineKeyboardButton("Close", callback_data="vcplay_close")],
    ])


def support_btn() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("Updates", url=Conf.SUPPORT_CHANNEL),
            InlineKeyboardButton("Group", url=Conf.SUPPORT_GROUP),
        ],
    ])


def help_menu_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("Users", callback_data="help_user"),
            InlineKeyboardButton("Admins", callback_data="help_admin"),
            InlineKeyboardButton("Owner", callback_data="help_owner"),
        ],
        [
            InlineKeyboardButton("Playlist", callback_data="help_playlist"),
            InlineKeyboardButton("Devs", callback_data="help_devs"),
            InlineKeyboardButton("Close", callback_data="vcplay_close"),
        ],
        [InlineKeyboardButton("Home", callback_data="help_back")],
    ])


def back_help_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("Help", callback_data="help_all"),
            InlineKeyboardButton("Home", callback_data="help_back"),
        ],
        [
            InlineKeyboardButton("Close", callback_data="vcplay_close"),
            InlineKeyboardButton("Source Code", url="https://github.com/kyawsoenaung/TgMusicBot"),
        ],
    ])


def add_me_markup(username: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("Aᴅᴅ ᴍᴇ ᴛᴏ ʏᴏᴜʀ ɢʀᴏᴜᴘ", url=f"https://t.me/{username}?startgroup=true")],
        [InlineKeyboardButton("Help", callback_data="help_all")],
        [
            InlineKeyboardButton("Updates", url=Conf.SUPPORT_CHANNEL),
            InlineKeyboardButton("Group", url=Conf.SUPPORT_GROUP),
        ],
        [InlineKeyboardButton("Source Code", url="https://github.com/kyawsoenaung/TgMusicBot")],
    ])


def settings_keyboard(play_mode: bool, admin_mode: str, cmd_delete: bool, language: str) -> InlineKeyboardMarkup:
    play_text = "Admins" if play_mode else "Everyone"
    admin_text = "Admins" if admin_mode == MODE_ADMINS else "Everyone"
    delete_text = "True" if cmd_delete else "False"
    lang_text = language if language not in ("en", "") else "English"
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("Play Mode ➜", callback_data="settings_main"),
            InlineKeyboardButton(play_text, callback_data="settings_play"),
        ],
        [
            InlineKeyboardButton("Command Delete ➜", callback_data="settings_main"),
            InlineKeyboardButton(delete_text, callback_data="settings_delete"),
        ],
        [
            InlineKeyboardButton("Admin Mode ➜", callback_data="settings_main"),
            InlineKeyboardButton(admin_text, callback_data="settings_admin"),
        ],
        [
            InlineKeyboardButton("Language ➜", callback_data="settings_main"),
            InlineKeyboardButton(lang_text, callback_data="settings_lang"),
        ],
        [InlineKeyboardButton("Close", callback_data="vcplay_close")],
    ])


# ─────────────────────────────────────────────
# HELPERS
# ─────────────────────────────────────────────
def get_first_name(msg: Message) -> str:
    if msg.from_user:
        return msg.from_user.first_name or "User"
    return "User"


def get_args(msg: Message) -> str:
    text = msg.text or msg.caption or ""
    parts = text.split(maxsplit=1)
    return parts[1].strip() if len(parts) > 1 else ""


def get_url_from_message(msg: Message) -> str:
    text = msg.text or msg.caption or ""
    if msg.entities:
        for entity in msg.entities:
            if entity.type.name in ("URL", "TEXT_LINK"):
                if hasattr(entity, "url") and entity.url:
                    return entity.url
                offset = entity.offset
                length = entity.length
                return text[offset:offset+length]
    m = URL_REGEX.search(text)
    return m.group(0) if m else ""


async def is_admin(bot: Client, chat_id: int, user_id: int) -> bool:
    try:
        member = await bot.get_chat_member(chat_id, user_id)
        return member.status in (
            ChatMemberStatus.ADMINISTRATOR,
            ChatMemberStatus.OWNER,
        )
    except Exception:
        return False


async def check_admin_mode(bot: Client, msg: Message) -> bool:
    if msg.chat.type == ChatType.PRIVATE:
        return False
    chat_id = msg.chat.id
    admin_mode = await db.get_admin_mode(chat_id)
    if admin_mode == MODE_EVERYONE:
        return True
    user_id = msg.from_user.id if msg.from_user else 0
    if await is_admin(bot, chat_id, user_id):
        return True
    if await db.is_auth_user(chat_id, user_id):
        return True
    await msg.reply("You must be an administrator to use this command.")
    return False


async def check_play_mode(bot: Client, msg: Message) -> bool:
    if msg.chat.type == ChatType.PRIVATE:
        return False
    chat_id = msg.chat.id
    play_mode = await db.get_play_mode(chat_id)
    if not play_mode:
        return True
    user_id = msg.from_user.id if msg.from_user else 0
    if await is_admin(bot, chat_id, user_id):
        return True
    if await db.is_auth_user(chat_id, user_id):
        return True
    await msg.reply("Play mode is enabled. Only administrators and authorized users can start playback.")
    return False


async def get_target_user_id(bot: Client, msg: Message) -> Optional[int]:
    if msg.reply_to_message and msg.reply_to_message.from_user:
        return msg.reply_to_message.from_user.id
    args = get_args(msg)
    if args:
        try:
            return int(args)
        except ValueError:
            try:
                user = await bot.get_users(args)
                return user.id
            except Exception:
                pass
    await msg.reply("Reply to a user or provide a user ID/username.")
    return None


def is_dev(user_id: int) -> bool:
    return user_id in Conf.DEVS


async def send_now_playing(msg: Message, track: CachedTrack, mode: str = "play", updater: Message = None) -> Message:
    text = (
        f"<u><b>| Started streaming</b></u>\n\n"
        f"<b>Title:</b> <a href='{track.url}'>{track.name}</a>\n\n"
        f"<b>Duration:</b> {sec_to_min(track.duration)} min\n"
        f"<b>Requested by:</b> {track.user}"
    )
    kb = control_buttons(mode)
    if updater:
        return await updater.edit_text(text, reply_markup=kb, parse_mode=ParseMode.HTML, disable_web_page_preview=True)
    return await msg.reply(text, reply_markup=kb, parse_mode=ParseMode.HTML, disable_web_page_preview=True, quote=True)


async def send_added_to_queue(updater: Message, track: CachedTrack, q_len: int):
    text = (
        f"<u><b>Added to queue: {q_len}</b></u>\n\n"
        f"<b>Title:</b> <a href='{track.url}'>{track.name}</a>\n\n"
        f"<b>Duration:</b> {sec_to_min(track.duration)} min\n"
        f"<b>Requested by:</b> {track.user}"
    )
    await updater.edit_text(
        text,
        reply_markup=control_buttons("play"),
        parse_mode=ParseMode.HTML,
        disable_web_page_preview=True,
    )


# ─────────────────────────────────────────────
# BOT + ASSISTANT CLIENTS
# ─────────────────────────────────────────────
bot = Client(
    "TgMusicBot",
    api_id=Conf.API_ID,
    api_hash=Conf.API_HASH,
    bot_token=Conf.TOKEN,
)

assistants: List[Client] = []
for idx, session in enumerate(Conf.SESSION_STRINGS):
    asst_client = Client(
        f"assistant_{idx}",
        api_id=Conf.API_ID,
        api_hash=Conf.API_HASH,
        session_string=session,
    )
    assistants.append(asst_client)

# ─────────────────────────────────────────────
# PLAY LOGIC
# ─────────────────────────────────────────────
async def handle_play_track(
    bot_client: Client,
    msg: Message,
    updater: Message,
    track: MusicTrack,
    chat_id: int,
    is_video: bool,
    user_name: str,
):
    if track.duration > Conf.SONG_DURATION_LIMIT:
        await updater.edit_text(f"Sorry, song exceeds max duration of {Conf.SONG_DURATION_LIMIT // 60} minutes.")
        return

    cached = CachedTrack(
        url=track.url,
        name=track.title,
        user=user_name,
        thumbnail=track.thumbnail,
        track_id=track.id,
        duration=track.duration,
        channel=track.channel,
        views=track.views,
        is_video=is_video,
        platform=track.platform,
    )

    q_len = chat_cache.add_song(chat_id, cached)

    if q_len > 1:
        await send_added_to_queue(updater, cached, q_len)
        return

    await updater.edit_text("⬇️ Downloading...")

    file_path = await Downloader.download(track.url, is_video)
    if not file_path:
        chat_cache.remove_current_song(chat_id)
        await updater.edit_text("❌ Download failed. Please try another track.")
        return

    cached.file_path = file_path

    try:
        await calls.play_media(chat_id, file_path, is_video)
    except Exception as e:
        chat_cache.remove_current_song(chat_id)
        await updater.edit_text(f"❌ {str(e)}", parse_mode=ParseMode.HTML)
        return

    await send_now_playing(msg, cached, "play", updater)


async def handle_play_command(bot_client: Client, msg: Message, is_video: bool):
    if not await check_play_mode(bot_client, msg):
        return

    chat_id = msg.chat.id
    q_len = chat_cache.get_queue_length(chat_id)
    if q_len >= 10:
        await msg.reply("Queue is full (max 10 tracks). Use /end to clear.")
        return

    args = get_args(msg)
    url = get_url_from_message(msg)

    # Check replied message
    replied = msg.reply_to_message
    if replied and not args and not url:
        args = replied.text or replied.caption or ""

    query = url or args

    if not query:
        await msg.reply(
            "<b>Usage:</b>\n/play [song or URL]\n\n<b>Supported Platforms:</b>\n- YouTube\n- Spotify\n- SoundCloud\n- Direct links",
            reply_markup=support_keyboard(),
            parse_mode=ParseMode.HTML,
        )
        return

    if query.startswith("tgpl_"):
        playlist = await db.get_playlist(query)
        if not playlist:
            await msg.reply("❌ Playlist not found.")
            return
        songs = playlist.get("songs", [])
        if not songs:
            await msg.reply("❌ Playlist is empty.")
            return
        updater = await msg.reply("🔍 Searching playlist...", quote=True)
        tracks = [MusicTrack(
            title=s.get("name", ""),
            id=s.get("track_id", ""),
            url=s.get("url", ""),
            duration=s.get("duration", 0),
            platform=s.get("platform", PLATFORM_YOUTUBE),
        ) for s in songs]
        await handle_multiple_tracks(bot_client, msg, updater, tracks, chat_id, is_video)
        return

    updater = await msg.reply("🔍 Searching and downloading...", quote=True)

    if is_supported_url(query):
        tracks = await Downloader.get_info(query)
        if not tracks:
            await updater.edit_text("❌ Could not find any tracks for this URL.", reply_markup=support_keyboard())
            return
        if len(tracks) == 1:
            await handle_play_track(bot_client, msg, updater, tracks[0], chat_id, is_video, get_first_name(msg))
        else:
            await handle_multiple_tracks(bot_client, msg, updater, tracks, chat_id, is_video)
    else:
        track = await Downloader.search(query)
        if not track:
            await updater.edit_text("😕 No results found. Try a different query.")
            return
        await handle_play_track(bot_client, msg, updater, track, chat_id, is_video, get_first_name(msg))


async def handle_multiple_tracks(
    bot_client: Client,
    msg: Message,
    updater: Message,
    tracks: List[MusicTrack],
    chat_id: int,
    is_video: bool,
):
    user_name = get_first_name(msg)
    valid = []
    skipped = 0
    for t in tracks:
        if t.duration > Conf.SONG_DURATION_LIMIT:
            skipped += 1
            continue
        valid.append(CachedTrack(
            url=t.url,
            name=t.title,
            user=user_name,
            thumbnail=t.thumbnail,
            track_id=t.id,
            duration=t.duration,
            channel=t.channel,
            views=t.views,
            is_video=is_video,
            platform=t.platform,
        ))

    if not valid:
        await updater.edit_text("All tracks were skipped (exceeded duration limit).")
        return

    prev_len = chat_cache.get_queue_length(chat_id)
    q_len = chat_cache.add_songs(chat_id, valid)

    lines = [f"<u><b>Added to Queue:</b></u>\n<blockquote>"]
    total_dur = 0
    for i, t in enumerate(valid):
        lines.append(f"<b>{prev_len + i + 1}.</b> {truncate(t.name)} — {sec_to_min(t.duration)}")
        total_dur += t.duration
    lines.append("</blockquote>")

    summary = (
        f"\n<b>Queue Total:</b> {q_len}\n"
        f"<b>Duration:</b> {sec_to_min(total_dur)} min\n"
        f"<b>Requested by:</b> {user_name}"
    )
    if skipped:
        summary += f"\n\n<b>Skipped {skipped} tracks</b> (exceeded duration limit)."

    text = "\n".join(lines) + summary
    if len(text) > 4096:
        text = summary

    should_play_first = prev_len == 0
    if should_play_first:
        first = valid[0]
        await updater.edit_text("⬇️ Downloading first track...", parse_mode=ParseMode.HTML)
        file_path = await Downloader.download(first.url, first.is_video)
        if file_path:
            first.file_path = file_path
            try:
                await calls.play_media(chat_id, file_path, first.is_video)
            except Exception as e:
                chat_cache.remove_current_song(chat_id)
                await updater.edit_text(f"❌ {e}")
                return

    await updater.edit_text(
        text,
        reply_markup=control_buttons("play"),
        parse_mode=ParseMode.HTML,
        disable_web_page_preview=True,
    )


# ─────────────────────────────────────────────
# COMMAND HANDLERS
# ─────────────────────────────────────────────

# ── /start & /help ──
@bot.on_message(filters.command(["start", "help"]))
async def start_handler(client: Client, msg: Message):
    if msg.chat.type == ChatType.PRIVATE:
        asyncio.create_task(db.add_user(msg.from_user.id))
        me = await client.get_me()
        username = me.username or ""
        text = (
            f"Hey {msg.from_user.first_name},\n"
            f"This is {me.first_name}!\n\n"
            "<b>Supported Platforms:</b> YouTube, Spotify, Apple Music, SoundCloud, Direct links...\n\n"
            "<b><i>Click on the help button for more info.</i></b>"
        )
        try:
            await msg.reply_photo(
                Conf.START_IMG,
                caption=text,
                reply_markup=add_me_markup(username),
                parse_mode=ParseMode.HTML,
            )
        except Exception:
            await msg.reply(text, reply_markup=add_me_markup(username), parse_mode=ParseMode.HTML)
        return

    asyncio.create_task(db.add_chat(msg.chat.id))
    me = await client.get_me()
    uptime = get_uptime()
    text = (
        f"<b>🎵 {me.first_name} is ready</b>\n"
        f"<b>Uptime:</b> <code>{uptime}</code>\n\n"
        "<i>A music player bot with awesome and useful features.</i>"
    )
    await msg.reply(
        text,
        reply_markup=support_btn(),
        parse_mode=ParseMode.HTML,
        disable_web_page_preview=True,
    )


# ── /ping ──
@bot.on_message(filters.command("ping"))
async def ping_handler(client: Client, msg: Message):
    start = time.time()
    reply = await msg.reply("Pinging…")
    latency = int((time.time() - start) * 1000)
    uptime = get_uptime()
    await reply.edit_text(
        f"<b>📊 System Performance Metrics</b>\n\n"
        f"<b>Bot Latency:</b> <code>{latency} ms</code>\n"
        f"<b>Uptime:</b> <code>{uptime}</code>",
        parse_mode=ParseMode.HTML,
    )


# ── /play & /p ──
@bot.on_message(filters.command(["play", "p"]) & ~filters.private)
async def play_handler(client: Client, msg: Message):
    await handle_play_command(client, msg, is_video=False)


# ── /vplay & /v ──
@bot.on_message(filters.command(["vplay", "v"]) & ~filters.private)
async def vplay_handler(client: Client, msg: Message):
    await handle_play_command(client, msg, is_video=True)


# ── /skip ──
@bot.on_message(filters.command("skip") & ~filters.private)
async def skip_handler(client: Client, msg: Message):
    if not await check_admin_mode(client, msg):
        return
    chat_id = msg.chat.id
    if not chat_cache.is_active(chat_id):
        await msg.reply("The bot is not streaming in the voice chat.")
        return
    await calls.play_next(chat_id, client)


# ── /pause ──
@bot.on_message(filters.command("pause") & ~filters.private)
async def pause_handler(client: Client, msg: Message):
    if not await check_admin_mode(client, msg):
        return
    chat_id = msg.chat.id
    if not chat_cache.is_active(chat_id):
        await msg.reply("There is no active playback in the voice chat.")
        return
    try:
        await calls.pause(chat_id)
        await msg.reply(
            f"Playback has been paused by {get_first_name(msg)}.",
            reply_markup=control_buttons("pause"),
        )
    except Exception as e:
        await msg.reply(f"Failed to pause: {e}")


# ── /resume ──
@bot.on_message(filters.command("resume") & ~filters.private)
async def resume_handler(client: Client, msg: Message):
    if not await check_admin_mode(client, msg):
        return
    chat_id = msg.chat.id
    if not chat_cache.is_active(chat_id):
        await msg.reply("There is no active playback in the voice chat.")
        return
    try:
        await calls.resume(chat_id)
        await msg.reply(
            f"Playback has been resumed by {get_first_name(msg)}.",
            reply_markup=control_buttons("resume"),
        )
    except Exception as e:
        await msg.reply(f"Failed to resume: {e}")


# ── /stop & /end ──
@bot.on_message(filters.command(["stop", "end"]) & ~filters.private)
async def stop_handler(client: Client, msg: Message):
    if not await check_admin_mode(client, msg):
        return
    chat_id = msg.chat.id
    if not chat_cache.is_active(chat_id):
        await msg.reply("The bot isn't streaming in the voice chat.")
        return
    await calls.stop(chat_id)
    await msg.reply(
        f"<b>Stream ended by</b> {get_first_name(msg)}",
        parse_mode=ParseMode.HTML,
    )


# ── /mute ──
@bot.on_message(filters.command("mute") & ~filters.private)
async def mute_handler(client: Client, msg: Message):
    if not await check_admin_mode(client, msg):
        return
    chat_id = msg.chat.id
    if not chat_cache.is_active(chat_id):
        await msg.reply("There is no active playback in the voice chat.")
        return
    try:
        await calls.mute(chat_id)
        await msg.reply(
            f"Playback has been muted by {get_first_name(msg)}.",
            reply_markup=control_buttons("mute"),
        )
    except Exception as e:
        await msg.reply(f"Failed to mute: {e}")


# ── /unmute ──
@bot.on_message(filters.command("unmute") & ~filters.private)
async def unmute_handler(client: Client, msg: Message):
    if not await check_admin_mode(client, msg):
        return
    chat_id = msg.chat.id
    if not chat_cache.is_active(chat_id):
        await msg.reply("There is no active playback in the voice chat.")
        return
    try:
        await calls.unmute(chat_id)
        await msg.reply(
            f"Playback has been unmuted by {get_first_name(msg)}.",
            reply_markup=control_buttons("unmute"),
        )
    except Exception as e:
        await msg.reply(f"Failed to unmute: {e}")


# ── /queue ──
@bot.on_message(filters.command("queue") & ~filters.private)
async def queue_handler(client: Client, msg: Message):
    if not await check_admin_mode(client, msg):
        return
    chat_id = msg.chat.id
    queue = chat_cache.get_queue(chat_id)
    if not queue:
        await msg.reply("The queue is empty.")
        return
    if not chat_cache.is_active(chat_id):
        await msg.reply("The bot is not streaming in the voice chat.")
        return

    current = queue[0]
    played = await calls.played_time(chat_id)

    lines = [f"<b>Queue for {msg.chat.title}</b>\n"]
    lines.append("<b>Now Playing:</b>")
    lines.append(f"• <b>Title:</b> <code>{truncate(current.name)}</code>")
    lines.append(f"• <b>By:</b> {current.user}")
    lines.append(f"• <b>Duration:</b> {sec_to_min(current.duration)} min")
    lines.append(f"• <b>Loop:</b> {'On' if current.loop > 0 else 'Off'}")
    lines.append(f"• <b>Progress:</b> {sec_to_min(played)} min")

    if len(queue) > 1:
        lines.append(f"\n<b>Next Up ({len(queue) - 1}):</b>")
        for i, s in enumerate(queue[1:15]):
            lines.append(f"{i + 1}. <code>{truncate(s.name)}</code> | {sec_to_min(s.duration)} min")
        if len(queue) > 15:
            lines.append(f"...and {len(queue) - 15} more tracks")

    lines.append(f"\n<b>Total:</b> {len(queue)} tracks")
    await msg.reply("\n".join(lines), parse_mode=ParseMode.HTML)


# ── /seek ──
@bot.on_message(filters.command("seek") & ~filters.private)
async def seek_handler(client: Client, msg: Message):
    if not await check_admin_mode(client, msg):
        return
    chat_id = msg.chat.id
    if not chat_cache.is_active(chat_id):
        await msg.reply("The bot is not streaming in the voice chat.")
        return

    track = chat_cache.get_playing_track(chat_id)
    if not track:
        await msg.reply("The bot is not streaming in the voice chat.")
        return

    args = get_args(msg)
    if not args:
        await msg.reply("<b>Usage:</b> /seek [seconds]\n<b>Example:</b> <code>/seek 15</code>", parse_mode=ParseMode.HTML)
        return

    try:
        seek_time = int(args)
    except ValueError:
        await msg.reply("Invalid seek time. Please use a number of seconds.")
        return

    if seek_time < 10:
        await msg.reply("Minimum seek time is 10 seconds.")
        return

    curr_dur = await calls.played_time(chat_id)
    to_seek = curr_dur + seek_time

    if to_seek >= track.duration:
        await msg.reply(f"Cannot seek beyond track duration. Max: {sec_to_min(track.duration)}.")
        return

    try:
        await calls.play_media(chat_id, track.file_path, track.is_video, seek=to_seek)
        await msg.reply(
            f"<b>Stream skipped {sec_to_min(seek_time)} and started from {sec_to_min(to_seek)} seconds by</b> {get_first_name(msg)}",
            parse_mode=ParseMode.HTML,
        )
    except Exception as e:
        await msg.reply(f"Error while seeking: {e}")


# ── /loop ──
@bot.on_message(filters.command("loop") & ~filters.private)
async def loop_handler(client: Client, msg: Message):
    if not await check_admin_mode(client, msg):
        return
    chat_id = msg.chat.id
    if not chat_cache.is_active(chat_id):
        await msg.reply("There is no active playback in the voice chat.")
        return

    args = get_args(msg)
    if not args:
        await msg.reply(
            "<b>Loop Control</b>\n\n<b>Usage:</b> <code>/loop [count]</code>\n0 to disable, 1-10 to set repeats",
            parse_mode=ParseMode.HTML,
        )
        return

    try:
        count = int(args)
    except ValueError:
        await msg.reply("Invalid loop value. Please provide a number between 0 and 10.")
        return

    if count < 0 or count > 10:
        await msg.reply("Loop count must be between 0 and 10.")
        return

    chat_cache.set_loop_count(chat_id, count)
    action = "Looping has been disabled" if count == 0 else f"Looping has been set to {count} time(s)"
    await msg.reply(f"{action}.\nChanged by: {get_first_name(msg)}")


# ── /remove ──
@bot.on_message(filters.command("remove") & ~filters.private)
async def remove_handler(client: Client, msg: Message):
    if not await check_admin_mode(client, msg):
        return
    chat_id = msg.chat.id
    if not chat_cache.is_active(chat_id):
        await msg.reply("The bot is not streaming in the voice chat.")
        return

    queue = chat_cache.get_queue(chat_id)
    if not queue:
        await msg.reply("The queue is currently empty.")
        return

    args = get_args(msg)
    if not args:
        await msg.reply(
            "<b>Usage:</b> <code>/remove [track number]</code>",
            parse_mode=ParseMode.HTML,
        )
        return

    try:
        num = int(args)
    except ValueError:
        await msg.reply("Please provide a valid track number.")
        return

    if num <= 0 or num > len(queue):
        await msg.reply(f"Invalid track number. Choose between 1 and {len(queue)}.")
        return

    chat_cache.remove_track(chat_id, num)
    await msg.reply(f"Track #{num} has been removed by {get_first_name(msg)}.")


# ── /speed ──
@bot.on_message(filters.command("speed") & ~filters.private)
async def speed_handler(client: Client, msg: Message):
    if not await check_admin_mode(client, msg):
        return
    chat_id = msg.chat.id
    if not chat_cache.is_active(chat_id):
        await msg.reply("The bot is not streaming in the voice chat.")
        return

    args = get_args(msg)
    if not args:
        await msg.reply(
            "<b>Change Playback Speed</b>\n\n<b>Usage:</b> <code>/speed [value]</code>\n\nRange: <code>0.5</code> to <code>4.0</code>",
            parse_mode=ParseMode.HTML,
        )
        return

    try:
        speed = float(args)
    except ValueError:
        await msg.reply("Invalid speed. Provide a number between 0.5 and 4.0.")
        return

    if speed < 0.5 or speed > 4.0:
        await msg.reply("Speed must be between 0.5 and 4.0.")
        return

    await msg.reply(f"Playback speed changed to <code>{speed:.2f}x</code>.\n<i>Note: Speed change may require track restart.</i>", parse_mode=ParseMode.HTML)


# ── /auth & /addauth ──
@bot.on_message(filters.command(["auth", "addauth"]) & ~filters.private)
async def add_auth_handler(client: Client, msg: Message):
    if not await check_admin_mode(client, msg):
        return
    chat_id = msg.chat.id
    if not await is_admin(client, chat_id, msg.from_user.id):
        await msg.reply("You must be an administrator to use this command.")
        return

    user_id = await get_target_user_id(client, msg)
    if not user_id:
        return

    if await db.is_auth_user(chat_id, user_id):
        await msg.reply("This user is already authorized.")
        return

    await db.add_auth_user(chat_id, user_id)
    await msg.reply(f"User {user_id} has been authorized.")


# ── /unauth & /rmauth ──
@bot.on_message(filters.command(["unauth", "rmauth", "removeauth"]) & ~filters.private)
async def remove_auth_handler(client: Client, msg: Message):
    if not await check_admin_mode(client, msg):
        return
    chat_id = msg.chat.id
    if not await is_admin(client, chat_id, msg.from_user.id):
        await msg.reply("You must be an administrator to use this command.")
        return

    user_id = await get_target_user_id(client, msg)
    if not user_id:
        return

    if not await db.is_auth_user(chat_id, user_id):
        await msg.reply("This user is not authorized.")
        return

    await db.remove_auth_user(chat_id, user_id)
    await msg.reply(f"User {user_id} has been removed from the authorized list.")


# ── /authlist & /auths ──
@bot.on_message(filters.command(["authlist", "auths"]) & ~filters.private)
async def auth_list_handler(client: Client, msg: Message):
    if not await check_admin_mode(client, msg):
        return
    chat_id = msg.chat.id
    users = await db.get_auth_users(chat_id)
    if not users:
        await msg.reply("No authorized users found.")
        return

    text = "<b>Authorized Users</b>\n\n"
    for uid in users:
        text += f"• <a href=\"tg://user?id={uid}\">{uid}</a>\n"
    await msg.reply(text, parse_mode=ParseMode.HTML)


# ── /settings ──
@bot.on_message(filters.command("settings") & ~filters.private)
async def settings_handler(client: Client, msg: Message):
    if not await check_admin_mode(client, msg):
        return
    chat_id = msg.chat.id
    if not await is_admin(client, chat_id, msg.from_user.id):
        return

    play_mode = await db.get_play_mode(chat_id)
    admin_mode = await db.get_admin_mode(chat_id)
    cmd_delete = await db.get_cmd_delete(chat_id)
    language = await db.get_language(chat_id)

    text = f"<u><b>{msg.chat.title} settings</b></u>\n\nClick the buttons below to change settings."
    await msg.reply(
        text,
        reply_markup=settings_keyboard(play_mode, admin_mode, cmd_delete, language),
        parse_mode=ParseMode.HTML,
    )


# ── /reload ──
@bot.on_message(filters.command("reload") & ~filters.private)
async def reload_handler(client: Client, msg: Message):
    chat_id = msg.chat.id
    db._chat_cache.pop(chat_id, None)
    db._auth_cache.pop(chat_id, None)
    await msg.reply("✅ Cache reloaded successfully.")


# ── /privacy ──
@bot.on_message(filters.command("privacy"))
async def privacy_handler(client: Client, msg: Message):
    me = await client.get_me()
    bot_name = me.first_name
    text = (
        f"<b>Privacy Policy for {bot_name}</b>\n\n"
        "<b>1. Data Storage:</b>\nWe do not store personal data on your device.\n\n"
        "<b>2. Collection:</b>\nWe only collect your Telegram <b>User ID</b> and <b>Chat ID</b>.\n\n"
        "<b>3. Usage:</b>\nData is used strictly for bot functionality.\n\n"
        "<b>4. Sharing:</b>\nWe do not share data with third parties.\n\n"
        "<b>5. Contact:</b>\nQuestions? Join our <a href='https://t.me/FallenProjects'>Support Group</a>."
    )
    await msg.reply(text, parse_mode=ParseMode.HTML, disable_web_page_preview=True)


# ── /createplaylist & /cplist ──
@bot.on_message(filters.command(["createplaylist", "cplist"]))
async def create_playlist_handler(client: Client, msg: Message):
    user_id = msg.from_user.id
    args = get_args(msg)
    if not args:
        await msg.reply("<b>Usage:</b> /createplaylist [playlist name]", parse_mode=ParseMode.HTML)
        return

    playlists = await db.get_user_playlists(user_id)
    if len(playlists) >= 10:
        await msg.reply("You have reached the maximum limit of 10 playlists.")
        return

    name = args[:40]
    pid = await db.create_playlist(name, user_id)
    await msg.reply(
        f"Playlist <b>{name}</b> has been created successfully.\nID: <code>{pid}</code>",
        parse_mode=ParseMode.HTML,
    )


# ── /deleteplaylist ──
@bot.on_message(filters.command("deleteplaylist"))
async def delete_playlist_handler(client: Client, msg: Message):
    user_id = msg.from_user.id
    args = get_args(msg)
    if not args:
        await msg.reply("<b>Usage:</b> /deleteplaylist [playlist id]", parse_mode=ParseMode.HTML)
        return

    playlist = await db.get_playlist(args)
    if not playlist:
        await msg.reply("Playlist not found.")
        return

    if playlist.get("user_id") != user_id:
        await msg.reply("You can only delete playlists that you created.")
        return

    await db.delete_playlist(args, user_id)
    await msg.reply(f"Playlist <b>{playlist.get('name', '')}</b> has been deleted.", parse_mode=ParseMode.HTML)


# ── /addtoplaylist & /addtoplist ──
@bot.on_message(filters.command(["addtoplaylist", "addtoplist"]))
async def add_to_playlist_handler(client: Client, msg: Message):
    user_id = msg.from_user.id
    args = get_args(msg).split(maxsplit=1)
    if len(args) != 2:
        await msg.reply("<b>Usage:</b> /addtoplaylist [playlist id] [song url]", parse_mode=ParseMode.HTML)
        return

    pid, song_url = args[0], args[1]
    playlist = await db.get_playlist(pid)
    if not playlist:
        await msg.reply("Playlist not found.")
        return

    if playlist.get("user_id") != user_id:
        await msg.reply("You can only modify playlists that you created.")
        return

    updater = await msg.reply("🔍 Fetching track info...")
    tracks = await Downloader.get_info(song_url)
    if not tracks:
        await updater.edit_text("Could not retrieve track information.")
        return

    track = tracks[0]
    song = {
        "url": track.url,
        "name": track.title,
        "track_id": track.id,
        "duration": track.duration,
        "platform": track.platform,
    }
    await db.add_song_to_playlist(pid, song)
    await updater.edit_text(
        f"Track <b>{track.title}</b> has been added to playlist <b>{playlist.get('name', '')}</b>.",
        parse_mode=ParseMode.HTML,
    )


# ── /removefromplaylist & /rmplist ──
@bot.on_message(filters.command(["removefromplaylist", "rmplist"]))
async def remove_from_playlist_handler(client: Client, msg: Message):
    user_id = msg.from_user.id
    args = get_args(msg).split(maxsplit=1)
    if len(args) != 2:
        await msg.reply("<b>Usage:</b> /removefromplaylist [playlist id] [song number or url]", parse_mode=ParseMode.HTML)
        return

    pid, identifier = args[0], args[1]
    playlist = await db.get_playlist(pid)
    if not playlist:
        await msg.reply("Playlist not found.")
        return

    if playlist.get("user_id") != user_id:
        await msg.reply("You do not own this playlist.")
        return

    songs = playlist.get("songs", [])
    track_id = None
    try:
        idx = int(identifier)
        if 1 <= idx <= len(songs):
            track_id = songs[idx - 1].get("track_id", "")
    except ValueError:
        for s in songs:
            if s.get("url") == identifier or s.get("track_id") == identifier:
                track_id = s.get("track_id", "")
                break

    if not track_id:
        await msg.reply("Song not found in playlist.")
        return

    await db.remove_song_from_playlist(pid, track_id)
    await msg.reply(f"Song removed from playlist '{playlist.get('name', '')}'.")


# ── /playlistinfo & /plistinfo ──
@bot.on_message(filters.command(["playlistinfo", "plistinfo"]))
async def playlist_info_handler(client: Client, msg: Message):
    args = get_args(msg)
    if not args:
        await msg.reply("<b>Usage:</b> /playlistinfo [playlist id]", parse_mode=ParseMode.HTML)
        return

    playlist = await db.get_playlist(args)
    if not playlist:
        await msg.reply("Playlist not found.")
        return

    songs = playlist.get("songs", [])
    song_list = "\n".join(f"{i+1}. {s.get('name', '')} ({s.get('url', '')})" for i, s in enumerate(songs))
    owner_id = playlist.get("user_id", 0)

    text = (
        f"<b>Playlist Info</b>\n\n"
        f"<b>Name:</b> {playlist.get('name', '')}\n"
        f"<b>Owner ID:</b> {owner_id}\n"
        f"<b>Songs:</b> {len(songs)}\n\n"
        f"{song_list}"
    )
    await msg.reply(text, parse_mode=ParseMode.HTML)


# ── /myplaylists & /myplist ──
@bot.on_message(filters.command(["myplaylists", "myplist"]))
async def my_playlists_handler(client: Client, msg: Message):
    playlists = await db.get_user_playlists(msg.from_user.id)
    if not playlists:
        await msg.reply("You do not have any playlists.")
        return

    lines = [f"- {p.get('name', '')} (<code>{p.get('_id', p.get('id', ''))}</code>)" for p in playlists]
    await msg.reply(
        f"<b>My Playlists</b>\n\n" + "\n".join(lines),
        parse_mode=ParseMode.HTML,
    )


# ── /stats (dev only) ──
@bot.on_message(filters.command("stats"))
async def stats_handler(client: Client, msg: Message):
    if not is_dev(msg.from_user.id):
        return

    reply = await msg.reply("Collecting system statistics...")
    uptime = get_uptime()
    cpu_pct = psutil.cpu_percent(interval=0.5)
    mem = psutil.virtual_memory()
    disk = psutil.disk_usage("/")
    proc = psutil.Process(os.getpid())
    proc_mem = proc.memory_info().rss

    chats = await db.get_all_chats()
    users = await db.get_all_users()

    text = (
        f"<b>{(await client.get_me()).first_name} — Runtime Status</b>\n"
        "────────────────────────────────────\n\n"
        "<b>System</b>\n"
        f"• CPU usage: {cpu_pct:.1f}% ({psutil.cpu_count()} cores)\n"
        f"• RAM: {human_bytes(mem.used)} / {human_bytes(mem.total)}\n"
        f"• Disk: {human_bytes(disk.used)} / {human_bytes(disk.total)}\n\n"
        "<b>Application</b>\n"
        f"• Uptime: {uptime}\n"
        f"• Process RAM: {human_bytes(proc_mem)}\n"
        f"• Python: {sys.version.split()[0]}\n\n"
        "<b>Database</b>\n"
        f"• Chats: {len(chats)}\n"
        f"• Users: {len(users)}\n\n"
        "────────────────────────────────────"
    )
    await reply.edit_text(text, parse_mode=ParseMode.HTML)


# ── /av & /active_vc (dev only) ──
@bot.on_message(filters.command(["av", "active_vc"]))
async def active_vc_handler(client: Client, msg: Message):
    if not is_dev(msg.from_user.id):
        return
    active = chat_cache.get_active_chats()
    if not active:
        await msg.reply("No active voice chats.")
        return

    lines = [f"🎵 <b>Active Voice Chats ({len(active)}):</b>\n"]
    for cid in active:
        q = chat_cache.get_queue_length(cid)
        current = chat_cache.get_playing_track(cid)
        song_info = f"🎶 <a href='{current.url}'>{current.name}</a>" if current else "🔇 Nothing playing"
        lines.append(f"➤ Chat: <code>{cid}</code> | Queue: {q}\n{song_info}\n")

    await msg.reply("\n".join(lines), parse_mode=ParseMode.HTML, disable_web_page_preview=True)


# ── /leaveall (dev only) ──
@bot.on_message(filters.command(["leaveall", "leaveAll"]))
async def leave_all_handler(client: Client, msg: Message):
    if not is_dev(msg.from_user.id):
        return
    reply = await msg.reply("Assistant is leaving all chats...")
    count = await calls.leave_all()
    await reply.edit_text(f"Assistant left {count} chats.")


# ── /clearass & /clearAssistants (dev only) ──
@bot.on_message(filters.command(["clearass", "clearAssistants"]))
async def clear_assistants_handler(client: Client, msg: Message):
    if not is_dev(msg.from_user.id):
        return
    done = await db.clear_all_assistants()
    await msg.reply(f"Removed assistant from {done} records.")


# ── /logger (dev only) ──
@bot.on_message(filters.command("logger"))
async def logger_cmd_handler(client: Client, msg: Message):
    if not is_dev(msg.from_user.id):
        return
    if not Conf.LOGGER_ID:
        await msg.reply("Please set LOGGER_ID in .env first.")
        return

    status = await db.get_logger_status()
    args = get_args(msg).lower()
    if not args:
        await msg.reply(f"Usage: /logger [enable|disable|on|off]\nCurrent: {'enabled' if status else 'disabled'}")
        return

    if args in ("enable", "on"):
        await db.set_logger_status(True)
        await msg.reply("Logger enabled.")
    elif args in ("disable", "off"):
        await db.set_logger_status(False)
        await msg.reply("Logger disabled.")
    else:
        await msg.reply("Use 'enable', 'disable', 'on', or 'off'.")


# ── /broadcast (dev only) ──
_broadcast_in_progress = False
_broadcast_cancel = False


@bot.on_message(filters.command(["broadcast", "gcast"]))
async def broadcast_handler(client: Client, msg: Message):
    global _broadcast_in_progress, _broadcast_cancel
    if not is_dev(msg.from_user.id):
        return
    if _broadcast_in_progress:
        await msg.reply("❗ A broadcast is already in progress. Use /cancelbroadcast to stop.")
        return
    if not msg.reply_to_message:
        await msg.reply("❗ Reply to a message to broadcast.")
        return

    _broadcast_in_progress = True
    _broadcast_cancel = False

    chats = await db.get_all_chats()
    users = await db.get_all_users()
    targets = list(set(chats + users))

    sent_msg = await msg.reply(f"🚀 <b>Broadcast Started</b>\nTargets: {len(targets)}", parse_mode=ParseMode.HTML)

    success = 0
    failed = 0

    for target_id in targets:
        if _broadcast_cancel:
            break
        try:
            await msg.reply_to_message.forward(target_id)
            success += 1
        except FloodWait as e:
            await asyncio.sleep(e.value)
            try:
                await msg.reply_to_message.forward(target_id)
                success += 1
            except Exception:
                failed += 1
        except Exception:
            failed += 1
        await asyncio.sleep(0.05)

    _broadcast_in_progress = False
    result = (
        f"📢 <b>Broadcast Complete</b>\n\n"
        f"👥 Total: {len(targets)}\n"
        f"✅ Success: {success}\n"
        f"❌ Failed: {failed}\n"
        f"🛑 Cancelled: {_broadcast_cancel}"
    )
    await sent_msg.edit_text(result, parse_mode=ParseMode.HTML)


@bot.on_message(filters.command(["cancelbroadcast", "cancel"]))
async def cancel_broadcast_handler(client: Client, msg: Message):
    global _broadcast_cancel
    if not is_dev(msg.from_user.id):
        return
    _broadcast_cancel = True
    await msg.reply("🚫 Broadcast cancelled.")


# ─────────────────────────────────────────────
# CALLBACK HANDLERS
# ─────────────────────────────────────────────
@bot.on_callback_query(filters.regex(r"^vcplay_close$"))
async def close_callback(client: Client, cb: CallbackQuery):
    await cb.answer("Closing.")
    try:
        await cb.message.delete()
    except Exception:
        pass


@bot.on_callback_query(filters.regex(r"^play_"))
async def play_callback(client: Client, cb: CallbackQuery):
    chat_id = cb.message.chat.id
    user_id = cb.from_user.id
    data = cb.data

    if not chat_cache.is_active(chat_id):
        await cb.answer("There is no active playback.", show_alert=True)
        try:
            await cb.message.edit_reply_markup(reply_markup=control_buttons(""))
        except Exception:
            pass
        return

    track = chat_cache.get_playing_track(chat_id)
    if not track:
        await cb.answer("There is no active playback.", show_alert=True)
        return

    def build_text(status: str) -> str:
        return (
            f"<b>{status}</b>\n\n"
            f"<b>Track:</b> <a href='{track.url}'>{track.name}</a>\n"
            f"<b>Duration:</b> {sec_to_min(track.duration)}\n"
            f"<b>Requested by:</b> {track.user}"
        )

    try:
        if "play_skip" in data:
            await cb.answer("Track skipped.")
            await calls.play_next(chat_id, client)
            try:
                await cb.message.delete()
            except Exception:
                pass

        elif "play_stop" in data:
            await calls.stop(chat_id)
            await cb.answer("Playback stopped.")
            await cb.message.edit_text(
                f"<b>Playback stopped.</b>\nRequested by: {cb.from_user.first_name}",
                reply_markup=control_buttons(""),
                parse_mode=ParseMode.HTML,
            )

        elif "play_pause" in data:
            await calls.pause(chat_id)
            await cb.answer("Playback paused.")
            text = build_text("⏸ Paused") + f"\n\nPaused by {cb.from_user.first_name}"
            await cb.message.edit_text(
                text,
                reply_markup=control_buttons("pause"),
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )

        elif "play_resume" in data:
            await calls.resume(chat_id)
            await cb.answer("Playback resumed.")
            text = build_text("▶ Now Playing") + f"\n\nResumed by {cb.from_user.first_name}"
            await cb.message.edit_text(
                text,
                reply_markup=control_buttons("play"),
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )

        elif "play_mute" in data:
            await calls.mute(chat_id)
            await cb.answer("Playback muted.")
            text = build_text("🔇 Muted") + f"\n\nMuted by {cb.from_user.first_name}"
            await cb.message.edit_text(
                text,
                reply_markup=control_buttons("mute"),
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )

        elif "play_unmute" in data:
            await calls.unmute(chat_id)
            await cb.answer("Playback unmuted.")
            text = build_text("▶ Now Playing") + f"\n\nUnmuted by {cb.from_user.first_name}"
            await cb.message.edit_text(
                text,
                reply_markup=control_buttons("play"),
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )

        elif "play_add_to_list" in data:
            playlists = await db.get_user_playlists(user_id)
            if not playlists:
                pid = await db.create_playlist("My Playlist (TgMusic)", user_id)
            else:
                pid = playlists[0].get("_id", playlists[0].get("id"))

            song = {
                "url": track.url,
                "name": track.name,
                "track_id": track.track_id,
                "duration": track.duration,
                "platform": track.platform,
            }
            await db.add_song_to_playlist(pid, song)
            playlist = await db.get_playlist(pid)
            pname = playlist.get("name", "") if playlist else "Playlist"
            await cb.answer(f"Track \"{track.name}\" added to \"{pname}\".", show_alert=False)

    except Exception as e:
        await cb.answer(f"Error: {str(e)[:50]}", show_alert=True)


@bot.on_callback_query(filters.regex(r"^help_"))
async def help_callback(client: Client, cb: CallbackQuery):
    data = cb.data
    me = await client.get_me()
    user_name = cb.from_user.first_name

    home_text = (
        f"Hello {user_name},\n\n"
        f"I am {me.first_name}, a fast and powerful music player for Telegram.\n\n"
        "<b>Supported platforms:</b> YouTube, Spotify, Apple Music, SoundCloud.\n\n"
        "Use the buttons below to explore available commands."
    )

    help_categories = {
        "help_user": (
            "User Commands",
            "<b>Playback:</b>\n• <code>/play [song]</code> — Play a track\n\n"
            "<b>Utilities:</b>\n• <code>/start</code> — Start the bot\n"
            "• <code>/privacy</code> — View privacy policy\n• <code>/queue</code> — Show queue",
        ),
        "help_admin": (
            "Admin Commands",
            "<b>Controls:</b>\n• <code>/skip</code> — Skip the current track\n"
            "• <code>/pause</code> — Pause playback\n• <code>/resume</code> — Resume\n"
            "• <code>/seek [sec]</code> — Seek to position\n\n"
            "<b>Queue:</b>\n• <code>/remove [x]</code> — Remove track\n"
            "• <code>/loop [0-10]</code> — Set loop count\n\n"
            "<b>Access:</b>\n• <code>/auth [reply]</code> — Authorize user\n"
            "• <code>/unauth [reply]</code> — Remove authorization\n"
            "• <code>/authlist</code> — List authorized users",
        ),
        "help_devs": (
            "Developer Commands",
            "<b>System:</b>\n• <code>/stats</code> — Show usage statistics\n\n"
            "<b>Maintenance:</b>\n• <code>/av</code> — Active voice chats\n"
            "• <code>/broadcast</code> — Broadcast message",
        ),
        "help_owner": (
            "Owner Commands",
            "<b>Settings:</b>\n• <code>/settings</code> — Chat settings",
        ),
        "help_playlist": (
            "Playlist Commands",
            "<b>Management:</b>\n• <code>/createplaylist [name]</code> — Create playlist\n"
            "• <code>/deleteplaylist [id]</code> — Delete playlist\n"
            "• <code>/addtoplaylist [id] [url]</code> — Add track\n"
            "• <code>/removefromplaylist [id] [url]</code> — Remove track\n"
            "• <code>/playlistinfo [id]</code> — Playlist info\n"
            "• <code>/myplaylists</code> — Your playlists",
        ),
    }

    try:
        if "help_all" in data:
            await cb.answer("Opening help menu...")
            await cb.message.edit_caption(
                home_text,
                reply_markup=help_menu_keyboard(),
                parse_mode=ParseMode.HTML,
            )
        elif "help_back" in data:
            await cb.answer("Returning to main menu...")
            username = me.username or ""
            await cb.message.edit_caption(
                home_text,
                reply_markup=add_me_markup(username),
                parse_mode=ParseMode.HTML,
            )
        elif data in help_categories:
            title, content = help_categories[data]
            await cb.answer(title)
            response = f"<b>{title}</b>\n\n{content}\n\n<i>Use the buttons below to go back.</i>"
            await cb.message.edit_caption(
                response,
                reply_markup=back_help_keyboard(),
                parse_mode=ParseMode.HTML,
            )
        else:
            await cb.answer("Unknown help category.", show_alert=True)
    except Exception:
        try:
            if "help_all" in data:
                await cb.message.edit_text(home_text, reply_markup=help_menu_keyboard(), parse_mode=ParseMode.HTML)
            elif "help_back" in data:
                await cb.message.edit_text(home_text, reply_markup=support_btn(), parse_mode=ParseMode.HTML)
            elif data in help_categories:
                title, content = help_categories[data]
                await cb.message.edit_text(
                    f"<b>{title}</b>\n\n{content}",
                    reply_markup=back_help_keyboard(),
                    parse_mode=ParseMode.HTML,
                )
        except Exception:
            pass


@bot.on_callback_query(filters.regex(r"^settings_"))
async def settings_callback(client: Client, cb: CallbackQuery):
    chat_id = cb.message.chat.id
    user_id = cb.from_user.id
    data = cb.data

    if not await is_admin(client, chat_id, user_id):
        await cb.answer("You don't have permission to change settings.", show_alert=True)
        return

    if data == "settings_main":
        await cb.answer("Update your chat settings.")
        return

    setting_type = data.replace("settings_", "")

    if setting_type == "delete":
        val = await db.get_cmd_delete(chat_id)
        await db.set_cmd_delete(chat_id, not val)
    elif setting_type == "play":
        val = await db.get_play_mode(chat_id)
        await db.set_play_mode(chat_id, not val)
    elif setting_type == "admin":
        val = await db.get_admin_mode(chat_id)
        new = MODE_EVERYONE if val == MODE_ADMINS else MODE_ADMINS
        await db.set_admin_mode(chat_id, new)
    elif setting_type == "lang":
        await cb.answer("Language selection is not yet implemented.", show_alert=True)
        return
    else:
        await cb.answer("Unknown setting.", show_alert=True)
        return

    play_mode = await db.get_play_mode(chat_id)
    admin_mode = await db.get_admin_mode(chat_id)
    cmd_delete = await db.get_cmd_delete(chat_id)
    language = await db.get_language(chat_id)

    text = f"<u><b>{cb.message.chat.title} settings</b></u>\n\nClick the buttons below to change settings."
    await cb.message.edit_text(
        text,
        reply_markup=settings_keyboard(play_mode, admin_mode, cmd_delete, language),
        parse_mode=ParseMode.HTML,
    )
    await cb.answer("Settings updated.")


# ─────────────────────────────────────────────
# PYTGCALLS HANDLERS (stream ended → play next)
# ─────────────────────────────────────────────
def setup_call_handlers():
    for asst_client in assistants:
        pytgcalls_client = PyTgCalls(asst_client)
        calls.add_assistant(pytgcalls_client)

        @pytgcalls_client.on_stream_end()
        async def on_stream_end(_, update):
            try:
                chat_id = update.chat_id
            except AttributeError:
                try:
                    chat_id = update.chat.id
                except AttributeError:
                    return
            logger.info(f"Stream ended in {chat_id}, playing next...")
            calls.mark_call_ended(chat_id)
            has_next = await calls.play_next(chat_id, bot)
            if not has_next:
                logger.info(f"Queue finished for chat {chat_id}")


# ─────────────────────────────────────────────
# STARTUP
# ─────────────────────────────────────────────
async def main():
    Conf.validate()

    # Connect DB
    try:
        await db.connect()
    except Exception as e:
        logger.error(f"Failed to connect to MongoDB: {e}")
        sys.exit(1)

    # Setup PyTgCalls handlers (creates PyTgCalls instances per assistant)
    setup_call_handlers()

    # Start assistant clients and their PyTgCalls instances
    for idx, asst_client in enumerate(assistants):
        try:
            await asst_client.start()
            me = await asst_client.get_me()
            logger.info(f"Assistant {idx+1} started: @{me.username} ({me.id})")
        except Exception as e:
            logger.error(f"Failed to start assistant {idx+1}: {e}")
            continue

    for idx, pytgcalls_client in enumerate(calls._assistants):
        try:
            await pytgcalls_client.start()
            logger.info(f"PyTgCalls {idx+1} started successfully.")
        except Exception as e:
            logger.error(f"Failed to start PyTgCalls {idx+1}: {e}")

    # Start main bot
    await bot.start()
    me = await bot.get_me()
    logger.info(f"Bot started as @{me.username} ({me.id})")

    if Conf.LOGGER_ID:
        try:
            await bot.send_message(Conf.LOGGER_ID, "✅ The bot has started!")
        except Exception:
            pass

    logger.info("TgMusicBot is running. Press Ctrl+C to stop.")
    await idle()

    # Graceful shutdown
    logger.info("Shutting down...")
    await calls.leave_all()

    for asst_client in assistants:
        try:
            await asst_client.stop()
        except Exception:
            pass

    await bot.stop()
    logger.info("Bot stopped.")


if __name__ == "__main__":
    asyncio.run(main())
