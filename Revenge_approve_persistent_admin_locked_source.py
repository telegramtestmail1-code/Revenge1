import os
import asyncio
import logging
import json
from typing import Optional, Set
from urllib.parse import urlparse

import numpy as np
from telethon import TelegramClient, events, utils
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import ImportChatInviteRequest, CheckChatInviteRequest
from telethon.errors import UserAlreadyParticipantError
from pytgcalls import PyTgCalls, filters
from pytgcalls.types import Device, Direction, ExternalMedia, MediaStream, RecordStream, StreamFrames
from pytgcalls.types.raw import AudioParameters

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

API_ID = int(os.environ.get("TG_API_ID", "31157048"))
API_HASH = os.environ.get("TG_API_HASH", "ed0fea589fd64fe5985a373cb4ad9d84")
SESSION = os.environ.get("TG_SESSION", "mprVcFighter")
DEFAULT_GAIN_DB = float(os.environ.get("GAIN_DB", "12"))

# Optional: pre-approve users via env var, e.g. "12345,67890"
EXTRA_APPROVED = os.environ.get("APPROVED_USERS", "")
# Stored beside this script so approvals survive normal restarts.
# Railway Persistent Volume is mounted at /data.
# Railway may provide RAILWAY_VOLUME_MOUNT_PATH; use it when available.
VOLUME_DIR = os.environ.get("RAILWAY_VOLUME_MOUNT_PATH", "/data")
APPROVED_FILE = os.path.join(VOLUME_DIR, "approvedlist.json")
ADMIN_FILE = os.path.join(VOLUME_DIR, "adminlist.json")
VC_CONFIG_FILE = os.path.join(VOLUME_DIR, "vc_config.json")

SAMPLE_RATE = 48000
CHANNELS = 2
AUDIO = AudioParameters(bitrate=SAMPLE_RATE, channels=CHANNELS)

if not API_ID or not API_HASH:
    raise RuntimeError("Set TG_API_ID and TG_API_HASH environment variables.")

# IMPORTANT:
# These are created inside main(), after the WispByte event loop exists.
client: Optional[TelegramClient] = None
calls: Optional[PyTgCalls] = None

source_chat: Optional[int] = None
target_chat: Optional[int] = None
gain_db = DEFAULT_GAIN_DB
running = False
auto_resume = False
start_lock: Optional[asyncio.Lock] = None

# ---------------- Approval system ----------------
owner_id: Optional[int] = None
approved_users: Set[int] = set()
admin_users: Set[int] = set()
approval_lock: Optional[asyncio.Lock] = None


def _load_extra_approved() -> Set[int]:
    ids: Set[int] = set()
    if not EXTRA_APPROVED.strip():
        return ids
    for part in EXTRA_APPROVED.split(","):
        part = part.strip()
        if not part:
            continue
        try:
            ids.add(int(part))
        except ValueError:
            logging.warning("Ignoring invalid APPROVED_USERS entry: %s", part)
    return ids


def load_approved_users() -> Set[int]:
    """Load saved approvals from approvedlist.json."""
    try:
        with open(APPROVED_FILE, "r", encoding="utf-8") as file:
            data = json.load(file)

        # Accept either {"approved_users": [...]} or a plain JSON list.
        values = data.get("approved_users", []) if isinstance(data, dict) else data
        if not isinstance(values, list):
            raise ValueError("approved_users must be a JSON list")

        loaded: Set[int] = set()
        for value in values:
            try:
                loaded.add(int(value))
            except (TypeError, ValueError):
                logging.warning("Ignoring invalid saved approved user: %r", value)
        return loaded

    except FileNotFoundError:
        logging.info("No approvedlist.json found; starting with an empty saved list.")
    except (json.JSONDecodeError, OSError, ValueError) as exc:
        logging.error("Could not read %s: %s", APPROVED_FILE, exc)

    return set()


def save_approved_users() -> None:
    """Safely save approvals; atomic replacement avoids half-written JSON."""
    temp_file = APPROVED_FILE + ".tmp"
    data = {"approved_users": sorted(approved_users)}

    try:
        with open(temp_file, "w", encoding="utf-8") as file:
            json.dump(data, file, indent=4)
            file.write("\n")
        os.replace(temp_file, APPROVED_FILE)
        logging.info("Saved %d approved user(s) to %s", len(approved_users), APPROVED_FILE)
    except OSError:
        logging.exception("Could not save approved users to %s", APPROVED_FILE)
        try:
            if os.path.exists(temp_file):
                os.remove(temp_file)
        except OSError:
            pass


def load_vc_config() -> None:
    """Restore source, target, boost and whether the bridge was active."""
    global source_chat, target_chat, gain_db, auto_resume
    try:
        with open(VC_CONFIG_FILE, "r", encoding="utf-8") as file:
            data = json.load(file)
        if not isinstance(data, dict):
            raise ValueError("VC config must be a JSON object")
        source = data.get("source_chat")
        target = data.get("target_chat")
        boost = float(data.get("gain_db", DEFAULT_GAIN_DB))
        if not 0 <= boost <= 50:
            raise ValueError("Saved boost must be between 0 and 50 dB")
        source_chat = int(source) if source is not None else None
        target_chat = int(target) if target is not None else None
        gain_db = boost
        auto_resume = bool(data.get("auto_resume", False))
        logging.info(
            "Restored VC config: source=%s target=%s boost=+%s dB auto_resume=%s",
            source_chat, target_chat, gain_db, auto_resume,
        )
    except FileNotFoundError:
        logging.info("No saved VC config found; using defaults.")
    except (OSError, json.JSONDecodeError, TypeError, ValueError) as exc:
        logging.error("Could not load VC config %s: %s", VC_CONFIG_FILE, exc)


def save_vc_config() -> None:
    """Atomically persist bridge settings on the mounted volume."""
    data = {
        "source_chat": source_chat,
        "target_chat": target_chat,
        "gain_db": gain_db,
        "auto_resume": auto_resume,
    }
    temp_file = VC_CONFIG_FILE + ".tmp"
    try:
        os.makedirs(VOLUME_DIR, exist_ok=True)
        with open(temp_file, "w", encoding="utf-8") as file:
            json.dump(data, file, indent=4)
            file.write("\n")
        os.replace(temp_file, VC_CONFIG_FILE)
        logging.info("Saved VC settings to %s", VC_CONFIG_FILE)
    except OSError:
        logging.exception("Could not save VC settings to %s", VC_CONFIG_FILE)
        try:
            if os.path.exists(temp_file):
                os.remove(temp_file)
        except OSError:
            pass


def is_owner(user_id: Optional[int]) -> bool:
    return user_id is not None and owner_id is not None and int(user_id) == int(owner_id)


def is_admin(user_id: Optional[int]) -> bool:
    return user_id is not None and int(user_id) in admin_users


def is_authorized(user_id: Optional[int]) -> bool:
    return user_id is not None and (
        is_owner(user_id) or is_admin(user_id) or int(user_id) in approved_users
    )


def load_admin_users() -> Set[int]:
    try:
        with open(ADMIN_FILE, "r", encoding="utf-8") as file:
            data = json.load(file)
        values = data.get("admin_users", []) if isinstance(data, dict) else data
        if not isinstance(values, list):
            raise ValueError("admin_users must be a list")
        return {int(value) for value in values}
    except FileNotFoundError:
        return set()
    except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
        logging.error("Could not load admin list: %s", exc)
        return set()


def save_admin_users() -> None:
    temp_file = ADMIN_FILE + ".tmp"
    try:
        os.makedirs(VOLUME_DIR, exist_ok=True)
        with open(temp_file, "w", encoding="utf-8") as file:
            json.dump({"admin_users": sorted(admin_users)}, file, indent=2)
            file.write("\\n")
        os.replace(temp_file, ADMIN_FILE)
    except OSError:
        logging.exception("Could not save admin list")


async def display_user(user_id: int) -> str:
    if client is not None:
        try:
            entity = await client.get_entity(int(user_id))
            username = getattr(entity, "username", None)
            if username:
                return "@" + username
            first = (getattr(entity, "first_name", None) or "").strip()
            last = (getattr(entity, "last_name", None) or "").strip()
            name = " ".join(part for part in (first, last) if part)
            if name:
                return name
        except Exception as exc:
            logging.warning("Could not fetch display name for %s: %s", user_id, exc)
    return "User"


async def format_user_list(user_ids: Set[int], heading: str) -> str:
    if not user_ids:
        return f"📋 **{heading}**\\n\\nNo users found."
    lines = []
    for uid in sorted(user_ids):
        label = await display_user(uid)
        lines.append(f"• {label} (`{uid}`)")
    return f"📋 **{heading} ({len(user_ids)})**\\n" + "\\n".join(lines)


async def resolve_user_id(value: str) -> Optional[int]:
    """Resolve a username / id string to a numeric Telegram user ID."""
    value = value.strip()
    if not value:
        return None

    # Strip leading @ if present.
    if value.startswith("@"):
        value = value[1:]

    # Try as raw integer ID first.
    try:
        return int(value)
    except ValueError:
        pass

    # Resolve as username / entity.
    if client is None:
        return None

    try:
        entity = await client.get_entity(value)
    except Exception as exc:
        logging.warning("Could not resolve user %s: %s", value, exc)
        return None

    # Only accept real users (not chats/channels).
    uid = getattr(entity, "id", None)
    if uid is None:
        return None
    return int(uid)


# ---------------- Audio processing ----------------
def apply_gain(pcm: bytes, db: float) -> bytes:
    """
    Apply gain to signed 16-bit PCM with soft-knee limiting.

    Uses a tanh-based soft limiter so high boosts (up to +50 dB) sound
    loud but clean, instead of harshly clipped.
    """
    if not pcm:
        return pcm

    samples = np.frombuffer(pcm, dtype=np.int16).astype(np.float32) / 32768.0

    gain = 10.0 ** (db / 20.0)
    samples *= gain

    # Soft limiter.
    samples = np.tanh(samples)

    samples = np.clip(samples * 32767.0, -32768, 32767)
    return samples.astype(np.int16).tobytes()


async def open_raw_call(chat_id: int):
    if calls is None:
        raise RuntimeError("PyTgCalls is not initialized.")

    await calls.play(
        chat_id,
        MediaStream(ExternalMedia.AUDIO, AUDIO),
    )
    await calls.record(
        chat_id,
        RecordStream(True, AUDIO),
    )


async def start_bridge():
    global running, auto_resume

    if source_chat is None or target_chat is None:
        raise RuntimeError("Set both source and target first.")

    if calls is None:
        raise RuntimeError("PyTgCalls is not initialized.")

    if start_lock is None:
        raise RuntimeError("Start lock is not initialized.")

    async with start_lock:
        if running:
            return
        await open_raw_call(source_chat)
        await open_raw_call(target_chat)
        running = True
        auto_resume = True
        save_vc_config()


async def stop_bridge():
    global running, auto_resume
    running = False
    auto_resume = False
    save_vc_config()

    if calls is None:
        return

    for chat_id in (source_chat, target_chat):
        if chat_id is not None:
            try:
                await calls.leave_call(chat_id)
            except Exception:
                pass


async def get_command_chat_id(event):
    if client is None:
        return None

    if event.is_reply:
        reply = await event.get_reply_message()
        if reply:
            return reply.chat_id

    parts = event.raw_text.split(maxsplit=1)
    if len(parts) != 2:
        return None

    value = parts[1].strip()

    try:
        return int(value)
    except ValueError:
        entity = await client.get_entity(value)
        return entity.id



async def join_group_from_link(link: str) -> tuple[int, str]:
    """Join a public username link or a private Telegram invite link."""
    if client is None:
        raise RuntimeError("Telegram client is not initialized.")

    value = link.strip()
    if not value:
        raise ValueError("Usage: .join <group_link>")

    # Support @username, t.me/username, t.me/+hash and t.me/joinchat/hash.
    if value.startswith("@"):
        username = value[1:]
        entity = await client.get_entity(username)
        try:
            await client(JoinChannelRequest(entity))
        except UserAlreadyParticipantError:
            pass
        return int(utils.get_peer_id(entity)), getattr(entity, "title", username)

    if "://" not in value:
        value = "https://" + value.lstrip("/")

    parsed = urlparse(value)
    host = (parsed.netloc or "").lower().split(":")[0]
    if host not in {"t.me", "www.t.me", "telegram.me", "www.telegram.me"}:
        raise ValueError("Use a valid t.me or telegram.me group link.")

    parts = [part for part in parsed.path.split("/") if part]
    if not parts:
        raise ValueError("The Telegram link is incomplete.")

    invite_hash = None
    if parts[0].startswith("+"):
        invite_hash = parts[0][1:]
    elif parts[0] == "joinchat" and len(parts) >= 2:
        invite_hash = parts[1]

    if invite_hash:
        entity = None
        try:
            result = await client(ImportChatInviteRequest(invite_hash))
            chats = getattr(result, "chats", None) or []
            if chats:
                entity = chats[0]
        except UserAlreadyParticipantError:
            pass

        # Telegram may confirm the join but omit chats in the Updates result.
        # CheckChatInvite returns ChatInviteAlready with the joined chat.
        if entity is None:
            try:
                invite_info = await client(CheckChatInviteRequest(invite_hash))
                entity = getattr(invite_info, "chat", None)
            except Exception as check_exc:
                logging.warning("Could not resolve joined invite chat: %s", check_exc)

        if entity is None:
            raise RuntimeError(
                "Telegram accepted the invite but did not provide the group entity. "
                "Please send the group link again or use the group's public @username."
            )

        return int(utils.get_peer_id(entity)), getattr(entity, "title", "joined group")

    username = parts[0].lstrip("@")
    if username in {"c", "addstickers", "share", "proxy", "socks"}:
        raise ValueError("That link is not a public group link.")

    entity = await client.get_entity(username)
    try:
        await client(JoinChannelRequest(entity))
    except UserAlreadyParticipantError:
        pass

    return int(utils.get_peer_id(entity)), getattr(entity, "title", username)


def register_handlers():
    """Register Telethon and PyTgCalls handlers on the same active loop."""

    if client is None or calls is None:
        raise RuntimeError("Clients are not initialized.")

    # ---------------- Audio bridge ----------------
    @calls.on_update(
        filters.stream_frame(Direction.INCOMING, Device.MICROPHONE)
    )
    async def on_audio(_: PyTgCalls, update: StreamFrames):
        global source_chat, target_chat, running

        if not running or target_chat is None:
            return

        if update.chat_id != source_chat:
            return

        if not update.frames:
            return

        logging.info(
            "Incoming VC audio: %d frame(s) from %s",
            len(update.frames),
            update.chat_id,
        )

        arrays = [
            np.frombuffer(frame.frame, dtype=np.int16).astype(np.int32)
            for frame in update.frames
            if frame.frame
        ]

        if not arrays:
            return

        max_len = max(len(arr) for arr in arrays)
        mixed = np.zeros(max_len, dtype=np.int32)

        for arr in arrays:
            mixed[:len(arr)] += arr

        mixed //= len(arrays)
        mixed = np.clip(mixed, -32768, 32767).astype(np.int16)

        try:
            await calls.send_frame(
                target_chat,
                Device.MICROPHONE,
                apply_gain(mixed.tobytes(), gain_db),
            )
        except Exception as exc:
            logging.warning("send_frame failed: %s", exc)

    # ---------------- Approval and admin system ----------------
    async def get_target_user(event, argument=None):
        if event.is_reply:
            replied = await event.get_reply_message()
            if replied and replied.sender_id:
                return int(replied.sender_id)
        if argument:
            return await resolve_user_id(argument)
        return None

    @client.on(events.NewMessage(pattern=r"^\.approve(?:\s+.+)?$"))
    async def approve_cmd(event):
        if not (is_owner(event.sender_id) or is_admin(event.sender_id)):
            return
        parts = event.raw_text.split(maxsplit=1)
        target_id = await get_target_user(event, parts[1] if len(parts) > 1 else None)
        if target_id is None:
            return await event.reply("⚠️ Reply to a user's message or use `.approve <user_id/@username>`.")
        if is_owner(target_id) or is_admin(target_id):
            return await event.reply("ℹ️ This user already has owner/admin access.")
        async with approval_lock:
            approved_users.add(target_id)
            save_approved_users()
        label = await display_user(target_id)
        await event.reply(f"✅ **USER APPROVED**\\n\\n{label} (`{target_id}`)")

    @client.on(events.NewMessage(pattern=r"^\.disapprove(?:\s+.+)?$"))
    async def disapprove_cmd(event):
        if not (is_owner(event.sender_id) or is_admin(event.sender_id)):
            return
        parts = event.raw_text.split(maxsplit=1)
        target_id = await get_target_user(event, parts[1] if len(parts) > 1 else None)
        if target_id is None:
            return await event.reply("⚠️ Reply to a user's message or use `.disapprove <user_id/@username>`.")
        if is_owner(target_id) or is_admin(target_id):
            return await event.reply("⛔ Owner/admin access cannot be removed with `.disapprove`.")
        async with approval_lock:
            approved_users.discard(target_id)
            save_approved_users()
        label = await display_user(target_id)
        await event.reply(f"🚫 **USER DISAPPROVED**\\n\\n{label} (`{target_id}`)")

    @client.on(events.NewMessage(pattern=r"^\.approvedlist$"))
    async def approved_list(event):
        if not (is_owner(event.sender_id) or is_admin(event.sender_id)):
            return
        await event.reply(await format_user_list(approved_users, "APPROVED USERS"))

    @client.on(events.NewMessage(pattern=r"^\.addadmin(?:\s+.+)?$"))
    async def add_admin_cmd(event):
        if not is_owner(event.sender_id):
            return
        parts = event.raw_text.split(maxsplit=1)
        target_id = await get_target_user(event, parts[1] if len(parts) > 1 else None)
        if target_id is None:
            return await event.reply("⚠️ Reply to a user's message or use `.addadmin <user_id/@username>`.")
        if is_owner(target_id):
            return await event.reply("ℹ️ The owner already has the highest role.")
        async with approval_lock:
            admin_users.add(target_id)
            approved_users.discard(target_id)
            save_admin_users()
            save_approved_users()
        label = await display_user(target_id)
        await event.reply(f"👑 **ADMIN PROMOTED**\\n\\n{label} (`{target_id}`)")

    @client.on(events.NewMessage(pattern=r"^\.removeadmin(?:\s+.+)?$"))
    async def remove_admin_cmd(event):
        if not is_owner(event.sender_id):
            return
        parts = event.raw_text.split(maxsplit=1)
        target_id = await get_target_user(event, parts[1] if len(parts) > 1 else None)
        if target_id is None:
            return await event.reply("⚠️ Reply to an admin's message or use `.removeadmin <user_id/@username>`.")
        if is_owner(target_id):
            return await event.reply("⛔ The owner cannot be demoted.")
        async with approval_lock:
            admin_users.discard(target_id)
            save_admin_users()
        label = await display_user(target_id)
        await event.reply(f"⬇️ **ADMIN DEMOTED**\\n\\n{label} (`{target_id}`)")

    @client.on(events.NewMessage(pattern=r"^\.adminlist$"))
    async def admin_list(event):
        if not (is_owner(event.sender_id) or is_admin(event.sender_id)):
            return
        await event.reply(await format_user_list(admin_users, "BOT ADMINS"))

    # ---------------- Join group ----------------
    @client.on(events.NewMessage(pattern=r"^\.join(?:\s+.+)?$"))
    async def join_group_cmd(event):
        global target_chat

        if not is_authorized(event.sender_id):
            return

        parts = event.raw_text.split(maxsplit=1)
        if len(parts) != 2:
            return await event.reply("Usage: .join <group_link>")

        try:
            chat_id, title = await join_group_from_link(parts[1])
            target_chat = chat_id
            save_vc_config()
            await event.reply(
                f"✅ Joined group: {title}\n"
                f"🎯 Target group set: {chat_id}"
            )
        except Exception as exc:
            logging.exception("Group join failed")
            await event.reply(f"❌ Could not join that group:\n{exc}")

    # ---------------- Bridge control commands ----------------
    @client.on(events.NewMessage(pattern=r"^\.setsource(?:\s+.+)?$"))
    async def set_source(event):
        global source_chat

        if not is_owner(event.sender_id):
            return  # source group is locked; owner only

        chat_id = await get_command_chat_id(event)

        if chat_id is None:
            return await event.reply(
                "Usage: .setsource <chat_id/@username> "
                "or reply to a message."
            )

        source_chat = int(chat_id)
        save_vc_config()
        await event.reply(f"✅ Source VC set: {source_chat}")

    @client.on(events.NewMessage(pattern=r"^\.settarget(?:\s+.+)?$"))
    async def set_target(event):
        global target_chat

        if not is_authorized(event.sender_id):
            return  # silent

        chat_id = await get_command_chat_id(event)

        if chat_id is None:
            return await event.reply(
                "Usage: .settarget <chat_id/@username> "
                "or reply to a message."
            )

        target_chat = int(chat_id)
        save_vc_config()
        await event.reply(f"✅ Target VC set: {target_chat}")

    @client.on(events.NewMessage(pattern=r"^\.boost(?:\s+.+)?$"))
    async def set_boost(event):
        global gain_db

        if not is_authorized(event.sender_id):
            return  # silent

        parts = event.raw_text.split(maxsplit=1)

        if len(parts) != 2:
            return await event.reply(
                f"🔊 Current boost: +{gain_db:g} dB\n"
                "Usage: .boost 12"
            )

        try:
            value = float(parts[1])
        except ValueError:
            return await event.reply("Usage: .boost 0-50")

        if not 0 <= value <= 50:
            return await event.reply("⚠️ Boost range: 0 to 50 dB")

        gain_db = value
        save_vc_config()
        await event.reply(f"🔊 Live boost set to +{gain_db:g} dB")

    @client.on(events.NewMessage(pattern=r"^\.vcstart$"))
    async def vc_start(event):
        if not is_authorized(event.sender_id):
            return  # silent

        try:
            await start_bridge()
            await event.reply(
                "🟢 LIVE VC BOOST STARTED\n\n"
                f"Source: {source_chat}\n"
                f"Target: {target_chat}\n"
                f"Boost: +{gain_db:g} dB"
            )
        except Exception as exc:
            logging.exception("Start failed")
            await event.reply(f"❌ Start failed:\n{exc}")

    @client.on(events.NewMessage(pattern=r"^\.vcstop$"))
    async def vc_stop(event):
        if not is_authorized(event.sender_id):
            return  # silent

        await stop_bridge()
        await event.reply("🔴 Live VC boost stopped.")

    @client.on(events.NewMessage(pattern=r"^\.vcstatus$"))
    async def vc_status(event):
        if not is_authorized(event.sender_id):
            return  # silent

        await event.reply(
            "🎙️ VC BOOSTER STATUS\n\n"
            f"Source: {source_chat or 'Not set'}\n"
            f"Target: {target_chat or 'Not set'}\n"
            f"Boost: +{gain_db:g} dB\n"
            f"Status: {'🟢 LIVE' if running else '🔴 OFF'}"
        )

    @client.on(events.NewMessage(pattern=r"^\.vchelp$"))
    async def vc_help(event):
        if not is_authorized(event.sender_id):
            return

        text = (
            "🎙️ **REVENGE VC BOOSTER**\\n\\n"
            "• `.join <group_link>` — join and set target group\\n"
            "• `.settarget <chat_id/@username>` — change target group\\n"
            "• `.boost <0-50>` — set live audio boost\\n"
            "• `.vcstart` — start the VC bridge\\n"
            "• `.vcstop` — stop the VC bridge\\n"
            "• `.vcstatus` — show bridge status\\n"
            "• `.vchelp` — show this help\\n\\n"
            "🔒 Source group is locked. Only the owner can change it."
        )

        if is_owner(event.sender_id) or is_admin(event.sender_id):
            text += (
                "\\n\\n🛡️ **ADMIN COMMANDS**\\n"
                "• `.approve` / `.disapprove` — reply to a user's message, or use ID/@username\\n"
                "• `.approvedlist` — show approved users\\n"
                "• `.adminlist` — show bot admins"
            )
        if is_owner(event.sender_id):
            text += (
                "\\n\\n👑 **OWNER ONLY**\\n"
                "• `.addadmin` — promote an admin (reply or ID/@username)\\n"
                "• `.removeadmin` — demote an admin (reply or ID/@username)\\n"
                "• `.setsource <chat_id/@username>` — set source group"
            )
        await event.reply(text)


async def main():
    global client, calls, start_lock, owner_id, approval_lock

    # This coroutine is already running on WispByte's one event loop.
    # Create BOTH Telegram clients here so they bind to the same loop.
    start_lock = asyncio.Lock()
    approval_lock = asyncio.Lock()

    client = TelegramClient(SESSION, API_ID, API_HASH)
    calls = PyTgCalls(client)

    register_handlers()

    await client.start()

    # PyTgCalls 2.3.3 exposes start() as a coroutine.
    await calls.start()

    me = await client.get_me()
    owner_id = int(me.id)

    # Ensure the mounted volume directory exists before reading/writing.
    os.makedirs(VOLUME_DIR, exist_ok=True)
    logging.info("Approval storage path: %s", APPROVED_FILE)
    logging.info("VC settings storage path: %s", VC_CONFIG_FILE)
    logging.info("Admin storage path: %s", ADMIN_FILE)

    # Restore saved approvals, then merge optional environment approvals.
    approved_users.update(load_approved_users())
    approved_users.update(_load_extra_approved())
    admin_users.update(load_admin_users())
    admin_users.discard(owner_id)
    save_admin_users()
    # Write the merged list so env-approved IDs are also present in the file.
    save_approved_users()

    # Restore source/target/boost. If the bridge was active before a process
    # restart, reconnect it automatically after both Telegram clients start.
    load_vc_config()

    logging.info(
        "Logged in as %s (owner id=%s)",
        getattr(me, "username", None) or me.id,
        owner_id,
    )
    if approved_users:
        logging.info("Pre-approved users: %s", sorted(approved_users))
    logging.info("VC booster ready.")

    if auto_resume and source_chat is not None and target_chat is not None:
        try:
            logging.info("Previous session was active; attempting VC auto-resume.")
            await start_bridge()
            logging.info("VC bridge auto-resumed successfully.")
        except Exception:
            logging.exception("VC auto-resume failed; settings were preserved.")

    # Keep this exact loop alive for both Telethon and PyTgCalls.
    await client.run_until_disconnected()


if __name__ == "__main__":
    asyncio.run(main())
    
