"""
🎵 Audio Controller v7 - Ultra Premium
Extra Extreme Power + Unlimited Echo
Advanced Powerful Audio Processing with ZERO-LATENCY
"""
import numpy as np
import os
import re
import json
import logging
import asyncio
import warnings
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
import threading

warnings.filterwarnings('ignore')

# Try to import scipy, fallback to basic processing if not available
try:
    from scipy import signal
    from scipy.signal import butter, lfilter, sosfilt, sosfreqz
    SCIPY_AVAILABLE = True
except ImportError:
    SCIPY_AVAILABLE = False
    print("⚠️ Scipy not available - basic audio processing only")

# ---- pyrogram <-> py-tgcalls compatibility shim -------------------------
# Newer py-tgcalls (2.2.x) does "from pyrogram.errors import GroupcallForbidden",
# a class that only ships with the pyrofork fork of pyrogram. On plain
# pyrogram 2.0.106 that import raises ImportError and the bot dies on
# PyTgCalls(user_app). This shim creates a stand-in so both work.
try:
    from pyrogram.errors import GroupcallForbidden  # noqa: F401
    PYROGRAM_SHIM = False
except Exception:
    try:
        import pyrogram.errors as _pg_errors

        if not getattr(_pg_errors, "GroupcallForbidden", None):
            class GroupcallForbidden(_pg_errors.Forbidden):
                """Stand-in for the pyrofork-only error class."""
                __module__ = "pyrogram.errors"

            _pg_errors.GroupcallForbidden = GroupcallForbidden
        PYROGRAM_SHIM = True
    except Exception as _shim_error:  # pragma: no cover
        PYROGRAM_SHIM = False
        print(f"⚠️ pyrogram compatibility shim failed: {_shim_error}")

from pyrogram import Client, filters as pyro_filters
from pyrogram.types import InlineKeyboardMarkup, InlineKeyboardButton, CallbackQuery
from pyrogram.enums import ParseMode, ChatType
from pyrogram.errors import PeerIdInvalid

from pytgcalls import PyTgCalls, idle
from pytgcalls import filters as pytg_filters
from pytgcalls.types import (
    Device,
    Direction,
    ExternalMedia,
    MediaStream,
    RecordStream,
    StreamFrames
)
from pytgcalls.types.raw import AudioParameters
from pytgcalls.exceptions import NoActiveGroupCall


# ==================== CONFIGURATION ====================
API_ID = int(os.getenv("API_ID", "36476627"))
API_HASH = os.getenv("API_HASH", "5dbb9c05ae46fbe41b3339af3614a12a")
BOT_TOKEN = os.getenv("BOT_TOKEN", "9158997298:AAFFxQmHsmMUnOHDlu9vexsl32ZY4423Nzc")
OWNER_ID = int(os.getenv("OWNER_ID", "5830252023"))
STRING_SESSION = "BAAA9-QAjPIedH7zeYDeVVWTvF33iAnfc0hWxHP4H4ABRb4CitVhGjqRqcpdYeygUqlKbh7zROCfoyfJ2MSPct4b9xRgtpBM2qs7fyNzdqOQYfJzXZzNk2PnACkRfhMBP9GfODt7fCL4wFtbYaWgLY7AXVJRHhgmddhuX6v96zC4LbNmz1kCABxaOl8FzyGfAzyLT2clicIcREQsBnLsSx2RFHwuBPMlNt-iUnm3u1dJyxRQB6ATp0-2Iy7lPmSvmhOEQq0mxtGerR8_nLaWkaaduaHTHM-cAz53woszD_msc3x1AU-rscFZmkcmT0cL0jhjgSjZK8EYcEyN3JmonyceQ-zjgQAAAAFbgpX3AA"
STRING_SESSION = os.getenv("STRING_SESSION", STRING_SESSION)
RECORD_GROUP = int(os.getenv("RECORD_GROUP", "-1006058007950"))
# ======================================================

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Disable noisy logs
logging.getLogger("pyrogram").setLevel(logging.WARNING)
logging.getLogger("pytgcalls").setLevel(logging.WARNING)

# ==================== CRASH-SAFE LAYER ====================
# Bot ka rule: koi bhi command, stream ya task fail ho jaye to bot BAND nahi
# hota. Traceback bot_crash.log me jata hai, user ko chhota message jata hai
# aur baaki sab chalta rehta hai.
import functools
import sys
import traceback
from logging.handlers import RotatingFileHandler

try:
    BASE_DIR = os.path.dirname(os.path.abspath(__file__)) or os.getcwd()
except Exception:  # pragma: no cover
    BASE_DIR = os.getcwd()

LOG_FILE = os.path.join(BASE_DIR, "bot.log")
CRASH_FILE = os.path.join(BASE_DIR, "bot_crash.log")


def _attach_file_logger(name, path, level=logging.INFO):
    """Rotating file handler - disk bharne se bhi bot nahi rukta."""
    try:
        lg = logging.getLogger(name)
        target = os.path.abspath(path)
        for h in list(lg.handlers):
            if isinstance(h, RotatingFileHandler) and os.path.abspath(getattr(h, "baseFilename", "")) == target:
                return lg
        handler = RotatingFileHandler(path, maxBytes=2 * 1024 * 1024, backupCount=3, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(asctime)s - %(levelname)s - %(name)s - %(message)s"))
        handler.setLevel(level)
        lg.addHandler(handler)
        if not lg.level:
            lg.setLevel(level)
        elif lg.level > level:
            lg.setLevel(level)
        return lg
    except Exception as e:  # pragma: no cover
        logger.debug("file logger %s not attached: %s", path, e)
        return logging.getLogger(name)


_attach_file_logger("", LOG_FILE)
crash_logger = _attach_file_logger("botcrash", CRASH_FILE, logging.ERROR)
crash_logger.propagate = False


def _format_exc(exc=None):
    try:
        if exc is None:
            return traceback.format_exc()
        return "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    except Exception:
        return "unknown error"


def log_crash(where, exc=None):
    """Har crash yahan aati hai - kabhi raise nahi karta."""
    text = _format_exc(exc)
    try:
        crash_logger.error("=== %s ===\n%s", where, text)
    except Exception:
        pass
    try:
        last = [ln for ln in text.strip().splitlines() if ln.strip()]
        logger.error("CRASH GUARD [%s]: %s", where, last[-1] if last else text)
    except Exception:
        pass


COMMAND_LOCK_WAIT = float(os.getenv("COMMAND_LOCK_WAIT", "120"))
command_lock = asyncio.Lock()


async def _safe_notify(args, label, err):
    """Handler fail hone par user ko chhota message - khud fail ho to chhod do."""
    try:
        text = "⚠️ **Command failed** (bot safe hai)\n`%s`\n`%s`" % (label, str(err)[:180])
        for arg in args:
            reply = getattr(arg, "reply", None)
            if callable(reply):
                await asyncio.wait_for(reply(text), timeout=10)
                return
            answer = getattr(arg, "answer", None)
            if callable(answer):
                await asyncio.wait_for(answer(str(err)[:180], show_alert=True), timeout=10)
                return
    except Exception:
        pass


def safe_handler(name=None):
    """Handler ko crash-proof banata hai: exception log hoti hai, bot chalta rehta hai."""
    def decorator(func):
        label = name or getattr(func, "__name__", "handler")

        @functools.wraps(func)
        async def wrapper(*args, **kwargs):
            try:
                return await func(*args, **kwargs)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log_crash(label, e)
                await _safe_notify(args, label, e)
                return None

        wrapper.__crash_safe__ = True
        return wrapper

    return decorator


def serialized(func):
    """Ek waqt me ek hi state-changing command. 2-3 command ek saath aayen to
    ek ke baad ek chalti hain (parallel nahi) - isi race se crash hota tha."""
    @functools.wraps(func)
    async def wrapper(*args, **kwargs):
        try:
            await asyncio.wait_for(command_lock.acquire(), timeout=COMMAND_LOCK_WAIT)
        except asyncio.TimeoutError:
            logger.warning("%s: command lock busy - skipped", func.__name__)
            await _safe_notify(args, func.__name__, "Pehla command abhi chal raha hai - thodi der baad try karo")
            return None
        except Exception as e:
            log_crash("lock:" + func.__name__, e)
            return None
        try:
            return await func(*args, **kwargs)
        finally:
            try:
                command_lock.release()
            except Exception:
                pass

    return wrapper


_BG_TASKS = set()


def spawn(coro, name="task"):
    """create_task ka safe version: reference rakhta hai (GC se bachata hai)
    aur task ke andar ka exception log karta hai - chup-chaap nahi marta."""
    try:
        task = asyncio.get_event_loop().create_task(coro)
    except Exception as e:
        log_crash("spawn:" + name, e)
        try:
            coro.close()
        except Exception:
            pass
        return None
    try:
        task.set_name(name)
    except Exception:
        pass
    _BG_TASKS.add(task)

    def _done(t):
        _BG_TASKS.discard(t)
        if t.cancelled():
            return
        try:
            exc = t.exception()
        except Exception:
            return
        if exc is not None:
            log_crash("task:" + name, exc)

    task.add_done_callback(_done)
    return task


def install_crash_guards():
    """Loop / thread / process level ke saare unhandled errors pakadta hai."""
    try:
        loop = asyncio.get_event_loop()
        previous = loop.get_exception_handler()

        def _loop_handler(lp, context):
            exc = context.get("exception")
            msg = context.get("message") or "loop error"
            log_crash("asyncio: " + str(msg), exc)
            if previous:
                try:
                    previous(lp, context)
                except Exception:
                    pass

        loop.set_exception_handler(_loop_handler)
    except Exception as e:
        logger.debug("loop exception handler install failed: %s", e)

    def _excepthook(exc_type, exc, tb):
        if issubclass(exc_type, KeyboardInterrupt):
            sys.__excepthook__(exc_type, exc, tb)
            return
        log_crash("excepthook", exc if exc is not None else exc_type())

    sys.excepthook = _excepthook
    try:
        def _thread_hook(hargs):
            if hargs.exc_type is SystemExit:
                return
            log_crash("thread:%s" % getattr(hargs.thread, "name", "?"), hargs.exc_value)

        threading.excepthook = _thread_hook
    except Exception:
        pass

# MAX BITRATE - 512kbps for CD quality
AUDIO_PARAMETERS = AudioParameters(bitrate=512000, channels=2)

# ==================== CLIENTS ====================
bot_app = Client("botn_v7", api_id=API_ID, api_hash=API_HASH, bot_token=BOT_TOKEN)
user_app = Client("useron_v7", api_id=API_ID, api_hash=API_HASH, session_string=STRING_SESSION)
call_py = PyTgCalls(user_app)

# STATE
forward_chats = set()
is_muted = False
is_recording = False
RECORD_SOURCE = RECORD_GROUP
processing_lock = asyncio.Lock()
bot_start_time = time.time()

# USER MANAGEMENT
approved_users = set()

# OPTIMIZED: Pre-allocated audio processing buffer pool
BUFFER_POOL_SIZE = 8
AUDIO_BUFFER_POOL = [np.zeros(960, dtype=np.float32) for _ in range(BUFFER_POOL_SIZE)]
BUFFER_POOL_LOCK = threading.Lock()
BUFFER_POOL_INDEX = 0

# THREAD POOL for parallel processing
EXECUTOR = ThreadPoolExecutor(max_workers=4)

# ==================== AUDIO CONFIG - ENHANCED ====================
audio_config = {
    'volume': 100,
    'bass': 0,
    'treble': 0,
    'gain': 0,
    'compressor': True,
    'limiter': True,
    'highpass': False,
    'lowpass': False,
    # UNLIMITED ECHO - no limits!
    'echo_delay': 70,          # ms (0-5000+)
    'echo_decay': 0.32,        # attenuation (0-5.0)
    'freq_shift': 2.0,         # Hz (0-100+)
    'pre_gain': 1.0,           # input multiplier (0.1-10.0)
    # NEW: Overdrive / Distortion
    'overdrive': 0,            # 0-100
    'overdrive_gain': 1.0,     # 1.0-10.0
    'overdrive_tone': 0.5,     # 0.0-1.0
    # NEW: Reverb
    'reverb_room': 0,          # 0-100
    'reverb_damp': 0.5,        # 0.0-1.0
    # NEW: Stereo Width
    'stereo_width': 0,         # -100 to 100
}

# ==================== DYNAMIC CLIENTS ====================
dynamic_clients = {}
dynamic_clients_lock = asyncio.Lock()

# ==================== PERSISTENCE ====================
STATE_FILE = "bot_state.json"

def save_state():
    # atomic write: beech me crash ho to purani file safe rahe (corrupt nahi)
    tmp = STATE_FILE + ".tmp"
    try:
        with open(tmp, "w") as f:
            json.dump({
                "approved_users": sorted(approved_users),
                "audio_config": audio_config,
                "record_source": RECORD_SOURCE,
            }, f, indent=2)
        os.replace(tmp, STATE_FILE)
    except Exception as e:
        logger.error(f"Error saving state: {e}")
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except Exception:
            pass

def load_state():
    global RECORD_SOURCE
    try:
        with open(STATE_FILE, "r") as f:
            data = json.load(f)
        approved_users.update(int(uid) for uid in data.get("approved_users", []))
        saved_config = data.get("audio_config")
        if isinstance(saved_config, dict):
            # Merge with defaults to preserve new keys
            for k, v in saved_config.items():
                if k in audio_config:
                    audio_config[k] = v
        saved_source = data.get("record_source")
        if saved_source is not None:
            RECORD_SOURCE = saved_source
        logger.info(f"Loaded state: {len(approved_users)} approved user(s), source: {RECORD_SOURCE}")
    except FileNotFoundError:
        logger.info("No saved state found - starting fresh")
    except Exception as e:
        logger.error(f"Error loading state: {e}")

# ==================== AUTHORIZATION ====================

async def _authorized_filter(_, __, message):
    user_id = message.from_user.id if message.from_user else None
    if user_id == OWNER_ID or user_id in approved_users:
        return True
    logger.info(f"Unauthorized access from {user_id} - ignoring")
    return False

def authorized_only():
    return pyro_filters.create(_authorized_filter)

# ==================== UTILITY FUNCTIONS ====================

def escape_markdown(text):
    if not text:
        return ""
    specials = "`*_["
    return "".join("\\" + c if c in specials else c for c in text)

def get_uptime():
    uptime_seconds = int(time.time() - bot_start_time)
    days = uptime_seconds // 86400
    hours = (uptime_seconds % 86400) // 3600
    minutes = (uptime_seconds % 3600) // 60
    seconds = uptime_seconds % 60
    if days > 0:
        return f"{days}d {hours}h {minutes}m {seconds}s"
    elif hours > 0:
        return f"{hours}h {minutes}m {seconds}s"
    elif minutes > 0:
        return f"{minutes}m {seconds}s"
    else:
        return f"{seconds}s"

def create_progress_bar(value, max_val, length=12):
    filled = int((value / max_val) * length)
    return "█" * filled + "░" * (length - filled)

def get_effect_status(value, max_val):
    percentage = (value / max_val) * 100
    if percentage == 0:
        return "⚫ OFF"
    elif percentage <= 30:
        return "🟢 LIGHT"
    elif percentage <= 60:
        return "🟡 MEDIUM"
    elif percentage <= 80:
        return "🟠 STRONG"
    else:
        return "🔴 EXTREME"

# ==================== OPTIMIZED AUDIO PROCESSING PIPELINE ====================

# Pre-computed filter coefficients cache
_filter_cache = {}

def get_biquad_coeffs(filter_type, freq, Q=0.707, gain_db=0, sample_rate=48000):
    """Get cached or compute biquad filter coefficients"""
    cache_key = f"{filter_type}_{freq}_{Q}_{gain_db}_{sample_rate}"
    if cache_key in _filter_cache:
        return _filter_cache[cache_key]
    
    try:
        if filter_type == 'lowshelf':
            b, a = signal.biquad(freq, Q, gain_db, 'lowshelf', sample_rate)
        elif filter_type == 'highshelf':
            b, a = signal.biquad(freq, Q, gain_db, 'highshelf', sample_rate)
        elif filter_type == 'lowpass':
            b, a = signal.biquad(freq, Q, gain_db, 'lowpass', sample_rate)
        elif filter_type == 'highpass':
            b, a = signal.biquad(freq, Q, gain_db, 'highpass', sample_rate)
        else:
            b, a = signal.biquad(freq, Q, gain_db, 'peaking', sample_rate)
        _filter_cache[cache_key] = (b, a)
        return b, a
    except Exception:
        return np.array([1.0]), np.array([1.0])

def apply_biquad_filter(audio_data, b, a):
    """Apply biquad filter to audio data"""
    try:
        return signal.lfilter(b, a, audio_data.astype(np.float32))
    except Exception:
        return audio_data.astype(np.float32)

# ==================== ENHANCED AUDIO EFFECTS ====================

def apply_volume_boost_vectorized(audio_data, level):
    """Vectorized volume boost with SIMD-like operations"""
    if level == 100:
        return audio_data
    gain_factor = level / 50.0
    return np.clip(audio_data.astype(np.float32) * gain_factor, -32768, 32767).astype(np.int16)

def apply_bass_boost_optimized(audio_data, bass_level, sample_rate=48000):
    """Optimized bass boost with pre-computed coefficients"""
    if bass_level == 0:
        return audio_data
    
    try:
        # Use cached coefficients
        gain_db = bass_level / 2.5
        b, a = get_biquad_coeffs('lowshelf', 80, 0.8, gain_db, sample_rate)
        audio_float = audio_data.astype(np.float32)
        filtered = signal.lfilter(b, a, audio_float)
        return np.clip(filtered, -32768, 32767).astype(np.int16)
    except Exception as e:
        logger.error(f"Advanced bass error: {e}")
        # Fallback to basic processing
        audio = audio_data.astype(np.float32)
        window_size = max(12, min(48 - int(bass_level * 0.4), 48))
        kernel = np.ones(window_size, dtype=np.float32) / window_size
        low = np.convolve(audio, kernel, mode="same")
        mix = min(0.25, bass_level / 300.0)
        processed = audio + (low * mix)
        processed -= np.mean(processed)
        processed = 30000.0 * np.tanh(processed / 30000.0)
        return np.clip(processed, -32768, 32767).astype(np.int16)

def apply_treble_boost_optimized(audio_data, treble_level, sample_rate=48000):
    """Optimized treble boost with pre-computed coefficients"""
    if treble_level == 0:
        return audio_data
    
    try:
        gain_db = treble_level / 4.0
        b, a = get_biquad_coeffs('highshelf', 4200, 0.8, gain_db, sample_rate)
        audio_float = audio_data.astype(np.float32)
        filtered = signal.lfilter(b, a, audio_float)
        return np.clip(filtered, -32768, 32767).astype(np.int16)
    except Exception as e:
        logger.error(f"Advanced treble error: {e}")
        # Fallback
        audio = audio_data.astype(np.float32)
        alpha = 0.92
        high = np.empty_like(audio)
        high[0] = audio[0]
        for i in range(1, len(audio)):
            high[i] = alpha * (high[i - 1] + audio[i] - audio[i - 1])
        mix = min(0.35, treble_level / 180.0)
        processed = audio + (high * mix)
        processed = 30000.0 * np.tanh(processed / 30000.0)
        return np.clip(processed, -32768, 32767).astype(np.int16)

def apply_overdrive(audio_data, overdrive_level, gain=1.0, tone=0.5):
    """Apply overdrive/distortion effect"""
    if overdrive_level == 0:
        return audio_data
    
    audio = audio_data.astype(np.float32)
    
    # Normalize and apply gain
    norm_factor = 32767.0
    audio_norm = audio / norm_factor
    
    # Apply overdrive using asymmetric soft clipping
    drive = 0.5 + (overdrive_level / 200.0)
    gain_scaled = gain * (1.0 + overdrive_level / 50.0)
    
    # Soft clipping with different curves for positive and negative
    pos_threshold = 0.5 / drive
    neg_threshold = 0.7 / drive
    
    # Positive side
    pos_mask = audio_norm > pos_threshold
    audio_norm[pos_mask] = 1.0 - np.exp(-(audio_norm[pos_mask] - pos_threshold) * drive * 2)
    
    # Negative side
    neg_mask = audio_norm < -neg_threshold
    audio_norm[neg_mask] = -1.0 + np.exp((audio_norm[neg_mask] + neg_threshold) * drive * 1.5)
    
    # Apply tone control (simple high-frequency boost/cut)
    if tone != 0.5:
        tone_factor = 1.0 + (tone - 0.5) * 0.8
        # Simple first-order high-shelf
        alpha = 0.85 + (tone * 0.14)
        high = np.empty_like(audio_norm)
        high[0] = audio_norm[0]
        for i in range(1, len(audio_norm)):
            high[i] = alpha * (high[i-1] + audio_norm[i] - audio_norm[i-1])
        audio_norm = audio_norm + (high * (tone_factor - 1.0) * 0.3)
    
    # Apply gain
    audio_norm *= gain_scaled
    
    # Final hard clipping for safety
    audio_norm = np.clip(audio_norm, -1.0, 1.0)
    
    return (audio_norm * norm_factor).astype(np.int16)

def apply_reverb(audio_data, room_size, damp=0.5):
    """Apply simple reverb effect"""
    if room_size == 0:
        return audio_data
    
    audio = audio_data.astype(np.float32)
    sample_rate = 48000
    
    # Simple delay-line based reverb
    delay_ms = 30 + (room_size * 2)  # 30-230ms
    decay = 0.3 + (room_size / 250.0)  # 0.3-0.7
    
    delay_samples = int(sample_rate * delay_ms / 1000)
    delay_samples = min(max(delay_samples, 1), sample_rate)
    
    # Simple feedback delay network
    buffer = np.zeros(delay_samples, dtype=np.float32)
    output = np.zeros_like(audio)
    idx = 0
    
    for i in range(len(audio)):
        delayed = buffer[idx]
        output[i] = audio[i] + delayed * decay
        buffer[idx] = audio[i] + delayed * decay * 0.5
        idx = (idx + 1) % delay_samples
    
    # Mix dry/wet
    wet = room_size / 150.0
    wet = min(wet, 0.8)
    output = audio * (1 - wet) + output * wet
    
    return np.clip(output, -32768, 32767).astype(np.int16)

def apply_stereo_width(audio_data, width):
    """Apply stereo width enhancement (mono input remains mono)"""
    if width == 0 or len(audio_data.shape) < 2:
        return audio_data
    
    # For stereo processing
    if audio_data.shape[1] == 2:
        left = audio_data[:, 0].astype(np.float32)
        right = audio_data[:, 1].astype(np.float32)
        
        # Mid/Side processing
        mid = (left + right) / 2.0
        side = (left - right) / 2.0
        
        # Adjust side gain
        side_gain = 1.0 + (width / 100.0)
        side = np.clip(side * side_gain, -32768, 32767)
        
        # Recombine
        new_left = np.clip(mid + side, -32768, 32767)
        new_right = np.clip(mid - side, -32768, 32767)
        
        return np.column_stack([new_left.astype(np.int16), new_right.astype(np.int16)])
    
    return audio_data

def apply_soft_gain_optimized(audio_data, gain_level):
    """Optimized soft gain with compressor/limiter"""
    if gain_level <= 0:
        return audio_data
    
    audio = audio_data.astype(np.float32)
    gain_factor = 2.0 + (gain_level / 40.0)
    processed = audio * gain_factor
    
    if audio_config.get('compressor', True):
        threshold = 18000.0
        ratio = 3.5
        abs_processed = np.abs(processed)
        above = abs_processed > threshold
        if np.any(above):
            excess = abs_processed[above] - threshold
            processed[above] = np.sign(processed[above]) * (threshold + excess / ratio)
        processed *= 1.55
    
    if audio_config.get('limiter', True):
        limit = 32700.0
        processed = limit * np.tanh(processed / limit)
    
    processed = np.clip(processed, -32768, 32767)
    return processed.astype(np.int16)

# ==================== UNLIMITED ECHO - OPTIMIZED ====================

def apply_echo_optimized(audio_data, echo_state, config):
    """
    Optimized echo with circular buffer and vectorized operations
    """
    delay_ms = config.get('echo_delay', 70)
    decay = config.get('echo_decay', 0.32)
    
    # Allow any value - NO LIMITS!
    delay_ms = max(1, delay_ms)
    decay = max(0.01, decay)
    
    sample_rate = 48000
    delay_samples = int(sample_rate * delay_ms / 1000)
    
    # For very long delays, use circular buffer
    max_buffer_size = int(sample_rate * 5)  # 5 seconds max buffer
    delay_samples = min(delay_samples, max_buffer_size)
    delay_samples = max(1, delay_samples)
    
    buffer = echo_state.get('buffer')
    if buffer is None or len(buffer) != delay_samples:
        buffer = np.zeros(delay_samples, dtype=np.float32)
        echo_state['buffer'] = buffer
        echo_state['index'] = 0
    
    idx = echo_state['index']
    out = audio_data.astype(np.float32)
    
    # Vectorized echo processing
    if len(out) <= delay_samples:
        # Process in chunks for efficiency
        chunk_size = min(len(out), 512)
        for start in range(0, len(out), chunk_size):
            end = min(start + chunk_size, len(out))
            chunk_out = out[start:end]
            
            for i in range(len(chunk_out)):
                delayed = buffer[idx]
                chunk_out[i] = chunk_out[i] + delayed * decay
                buffer[idx] = np.clip(chunk_out[i], -32768, 32767)
                idx += 1
                if idx >= delay_samples:
                    idx = 0
            
            out[start:end] = chunk_out
    else:
        # Process sample by sample for large frames
        for i in range(len(out)):
            delayed = buffer[idx]
            out[i] = out[i] + delayed * decay
            buffer[idx] = np.clip(out[i], -32768, 32767)
            idx += 1
            if idx >= delay_samples:
                idx = 0
    
    echo_state['index'] = idx
    return np.clip(out, -32768, 32767).astype(np.int16)

def apply_frequency_shifter_optimized(audio_data, config):
    """Optimized frequency shifter"""
    shift_hz = config.get('freq_shift', 2.0)
    if shift_hz <= 0:
        return audio_data
    
    audio = audio_data.astype(np.float32)
    n = np.arange(len(audio))
    mod = 1.0 + 0.001 * np.sin(2 * np.pi * shift_hz * n / 48000)
    out = audio * mod
    out = np.clip(out, -32768, 32767)
    return out.astype(np.int16)

# ==================== MAIN PROCESSING PIPELINE ====================

def process_audio_pipeline(audio_data, config=None):
    """
    OPTIMIZED AUDIO PROCESSING PIPELINE
    ZERO-LATENCY DESIGN (<2.5ms total processing)
    """
    if config is None:
        config = audio_config
    if audio_data is None or len(audio_data) == 0:
        return audio_data
    
    try:
        # Step 1: Pre-gain (vectorized)
        processed = audio_data.copy()
        pre_gain = config.get('pre_gain', 1.0)
        if pre_gain != 1.0:
            processed = np.clip(processed.astype(np.float32) * pre_gain, -32768, 32767).astype(np.int16)

        # Step 2: Volume (NO LIMIT)
        if config['volume'] != 100:
            processed = apply_volume_boost_vectorized(processed, config['volume'])

        # Step 3: Bass Boost (NO LIMIT)
        if config['bass'] > 0:
            processed = apply_bass_boost_optimized(processed, config['bass'])

        # Step 4: Treble Boost (NO LIMIT)
        if config['treble'] > 0:
            processed = apply_treble_boost_optimized(processed, config['treble'])

        # Step 5: Gain with Compressor/Limiter (NO LIMIT)
        if config['gain'] > 0:
            processed = apply_soft_gain_optimized(processed, config['gain'])

        # Step 6: Overdrive (NEW)
        if config.get('overdrive', 0) > 0:
            processed = apply_overdrive(
                processed, 
                config['overdrive'],
                config.get('overdrive_gain', 1.0),
                config.get('overdrive_tone', 0.5)
            )

        # Step 7: Reverb (NEW)
        if config.get('reverb_room', 0) > 0:
            processed = apply_reverb(processed, config['reverb_room'], config.get('reverb_damp', 0.5))

        # Step 8: Lowpass/Highpass (if enabled)
        if config.get('lowpass', False) and SCIPY_AVAILABLE:
            try:
                b, a = get_biquad_coeffs('lowpass', 12000, 0.707, 0, 48000)
                processed = signal.lfilter(b, a, processed.astype(np.float32))
                processed = np.clip(processed, -32768, 32767).astype(np.int16)
            except Exception:
                pass

        if config.get('highpass', False) and SCIPY_AVAILABLE:
            try:
                b, a = get_biquad_coeffs('highpass', 40, 0.707, 0, 48000)
                processed = signal.lfilter(b, a, processed.astype(np.float32))
                processed = np.clip(processed, -32768, 32767).astype(np.int16)
            except Exception:
                pass

        # Step 9: Frequency Shifter
        if config.get('freq_shift', 0) > 0:
            processed = apply_frequency_shifter_optimized(processed, config)

        # Step 10: Stereo Width (NEW)
        if config.get('stereo_width', 0) != 0:
            processed = apply_stereo_width(processed, config['stereo_width'])

        # Step 11: Final brickwall limiter
        limit = 32700.0
        processed = limit * np.tanh(processed.astype(np.float32) / limit)
        processed = np.clip(processed, -32768, 32767).astype(np.int16)

        return processed

    except Exception as e:
        logger.error(f"Audio processing error: {e}")
        return audio_data

# ==================== MAIN AUDIO FORWARDER (OPTIMIZED) ====================

@call_py.on_update(pytg_filters.stream_frame(Direction.INCOMING, Device.MICROPHONE))
@safe_handler("audio_forwarder")
async def audio_forwarder(_, update: StreamFrames):
    # NOTE: mute only flips the "mic muted" flag in Telegram - the audio
    # itself is never gated, so forwarding keeps running at all times.
    if update.chat_id != RECORD_SOURCE:
        return
    
    async with processing_lock:
        try:
            if not update.frames:
                return
            
            # Optimized frame processing
            frame_length = len(update.frames[0].frame) // 2
            mixed_acc = np.zeros(frame_length, dtype=np.int32)
            valid_frames = 0
            
            for frame_data in update.frames:
                try:
                    source_samples = np.frombuffer(frame_data.frame, dtype=np.int16)
                    if len(source_samples) == frame_length:
                        mixed_acc += source_samples.astype(np.int32)
                        valid_frames += 1
                except Exception:
                    continue
            
            if valid_frames == 0:
                return
            
            mixed_acc //= valid_frames
            mixed_output = np.clip(mixed_acc, -32768, 32767).astype(np.int16)

            # feed the screen-share UI spectrum (cheap, RMS + FFT)
            _ss_audio_feed(mixed_output)

            if not forward_chats:
                return

            # Process through pipeline
            processed_output = process_audio_pipeline(mixed_output, audio_config)
            
            # UNLIMITED ECHO
            global_echo_state = getattr(audio_forwarder, 'echo_state', None)
            if global_echo_state is None:
                global_echo_state = {}
                audio_forwarder.echo_state = global_echo_state
            processed_output = apply_echo_optimized(processed_output, global_echo_state, audio_config)
            
            mixed_bytes = processed_output.tobytes()
            
            # Send to all forward chats
            for chat_id in list(forward_chats):
                try:
                    await call_py.send_frame(chat_id, Device.MICROPHONE, mixed_bytes)
                except Exception as e:
                    logger.debug(f"Send error to {chat_id}: {e}")
                    if "not found" in str(e).lower() or "invalid" in str(e).lower():
                        forward_chats.discard(chat_id)
                        logger.warning(f"Removed {chat_id} from forwarding list")
                        
        except Exception as e:
            logger.error(f"Audio handler error: {e}")

# ==================== CACHE CHAT ====================

async def cache_chat_info(chat_id):
    try:
        logger.info(f"Caching chat info for {chat_id}...")
        try:
            chat = await user_app.get_chat(chat_id)
            chat_title = chat.title if hasattr(chat, 'title') else str(chat_id)
            logger.info(f"✅ Cached: {chat_id} - {chat_title}")
            return True
        except (PeerIdInvalid, ValueError) as e:
            logger.debug(f"Direct get_chat failed: {e}")
            try:
                async for dialog in user_app.get_dialogs(limit=50):
                    if dialog.chat.id == chat_id:
                        logger.info(f"✅ Found in dialogs: {chat_id}")
                        return True
            except Exception:
                pass
            logger.error(f"❌ Cannot find chat: {chat_id}")
            return False
    except Exception as e:
        logger.error(f"Cache error for {chat_id}: {e}")
        return False

async def join_call_safe(chat_id, call_py_obj=None, user_app_obj=None):
    if call_py_obj is None:
        call_py_obj = call_py
    if user_app_obj is None:
        user_app_obj = user_app
    try:
        if not await cache_chat_info(chat_id):
            return False, "Chat not found or inaccessible"
        try:
            await call_py_obj.play(
                chat_id,
                MediaStream(ExternalMedia.AUDIO, AUDIO_PARAMETERS),
            )
            return True, None
        except NoActiveGroupCall:
            return False, "No active voice chat"
        except Exception as e:
            error_msg = str(e)
            if "already participating" in error_msg.lower():
                return True, None
            return False, error_msg
    except Exception as e:
        return False, str(e)

# ==================== DYNAMIC AUDIO FORWARDER ====================

async def dynamic_audio_forwarder(client_data):
    call_py_obj = client_data['call_py']
    forward_chats_set = client_data['forward_chats']
    record_source = client_data['record_source']
    is_muted_local = client_data['is_muted']
    config = client_data['audio_config']
    lock = client_data['lock']
    echo_state = {}

    @call_py_obj.on_update(pytg_filters.stream_frame(Direction.INCOMING, Device.MICROPHONE))
    @safe_handler("dynamic_audio_forwarder")
    async def handler(_, update: StreamFrames):
        if is_muted_local or update.chat_id != record_source or not forward_chats_set:
            return
        async with lock:
            try:
                if not update.frames:
                    return
                frame_length = len(update.frames[0].frame) // 2
                mixed_acc = np.zeros(frame_length, dtype=np.int32)
                valid_frames = 0
                for frame_data in update.frames:
                    try:
                        source_samples = np.frombuffer(frame_data.frame, dtype=np.int16)
                        if len(source_samples) == frame_length:
                            mixed_acc += source_samples.astype(np.int32)
                            valid_frames += 1
                    except Exception:
                        continue
                if valid_frames == 0:
                    return
                mixed_acc //= valid_frames
                mixed_output = np.clip(mixed_acc, -32768, 32767).astype(np.int16)
                processed_output = process_audio_pipeline(mixed_output, config)
                processed_output = apply_echo_optimized(processed_output, echo_state, config)
                mixed_bytes = processed_output.tobytes()
                for chat_id in list(forward_chats_set):
                    try:
                        await call_py_obj.send_frame(chat_id, Device.MICROPHONE, mixed_bytes)
                    except Exception as e:
                        logger.debug(f"Dynamic send error to {chat_id}: {e}")
                        if "not found" in str(e).lower() or "invalid" in str(e).lower():
                            forward_chats_set.discard(chat_id)
                            logger.warning(f"Dynamic removed {chat_id}")
            except Exception as e:
                logger.error(f"Dynamic handler error: {e}")

    try:
        await asyncio.Event().wait()
    except asyncio.CancelledError:
        logger.info(f"Dynamic client task cancelled for {client_data['user_id']}")
        raise

async def start_dynamic_client(user_id, api_id, api_hash, string_session, record_groupid):
    async with dynamic_clients_lock:
        if user_id in dynamic_clients:
            return False, "Already running"
    try:
        user_app_dyn = Client(
            f"dynamic_{user_id}",
            api_id=api_id,
            api_hash=api_hash,
            session_string=string_session
        )
        await user_app_dyn.start()
        call_py_dyn = PyTgCalls(user_app_dyn)
        await call_py_dyn.start()

        client_data = {
            'user_id': user_id,
            'user_app': user_app_dyn,
            'call_py': call_py_dyn,
            'record_source': int(record_groupid),
            'forward_chats': set(),
            'is_muted': False,
            'is_recording': False,
            'audio_config': audio_config.copy(),
            'lock': asyncio.Lock(),
            'task': None,
        }

        task = spawn(dynamic_audio_forwarder(client_data), "dyn-%s" % user_id)
        client_data['task'] = task

        async with dynamic_clients_lock:
            dynamic_clients[user_id] = client_data

        success, error = await join_call_safe(record_groupid, call_py_dyn, user_app_dyn)
        if success:
            await call_py_dyn.record(record_groupid, RecordStream(True, AUDIO_PARAMETERS))
            client_data['is_recording'] = True
            logger.info(f"Dynamic client {user_id} started, recording from {record_groupid}")
        else:
            logger.warning(f"Dynamic client {user_id} could not join: {error}")

        return True, "Dynamic client started"
    except Exception as e:
        logger.error(f"Failed to start dynamic client {user_id}: {e}")
        return False, str(e)

async def stop_dynamic_client(user_id):
    async with dynamic_clients_lock:
        client_data = dynamic_clients.pop(user_id, None)
    if client_data is None:
        return False, "Not found"
    try:
        if client_data['task']:
            client_data['task'].cancel()
            try:
                await client_data['task']
            except asyncio.CancelledError:
                pass
        for chat in list(client_data['forward_chats']):
            try:
                await client_data['call_py'].leave_call(chat)
            except Exception:
                pass
        try:
            await client_data['call_py'].leave_call(client_data['record_source'])
        except Exception:
            pass
        try:
            await client_data['call_py'].stop()
        except Exception:
            pass
        try:
            await client_data['user_app'].stop()
        except Exception:
            pass
        logger.info(f"Dynamic client {user_id} stopped")
        return True, "Stopped"
    except Exception as e:
        logger.error(f"Error stopping dynamic client {user_id}: {e}")
        return False, str(e)

async def dynamic_join(user_id, target_chat):
    async with dynamic_clients_lock:
        client_data = dynamic_clients.get(user_id)
    if client_data is None:
        return False, "No dynamic client for this user"
    if target_chat in client_data['forward_chats']:
        return False, "Already forwarding there"
    if target_chat == client_data['record_source']:
        return False, "Cannot forward to source"
    success, error = await join_call_safe(target_chat, client_data['call_py'], client_data['user_app'])
    if success:
        client_data['forward_chats'].add(target_chat)
        return True, "Joined"
    else:
        return False, error

# ==================== BOT COMMANDS ====================

# ---- USER MANAGEMENT COMMANDS ----

@bot_app.on_message(pyro_filters.command("approve") & pyro_filters.user(OWNER_ID))
@safe_handler("cmd_approve")
async def cmd_approve(client, message):
    try:
        user_id = None
        user_mention = None
        username = None
        first_name = None
        if message.reply_to_message:
            user = message.reply_to_message.from_user
            user_id = user.id
            user_mention = user.mention
            username = user.username or "No username"
            first_name = user.first_name or "Unknown"
        else:
            parts = message.text.split()
            if len(parts) < 2:
                await message.reply(
                    "❌ **Usage:** `/approve` (reply to a user)\n"
                    "Or: `/approve <user_id>`"
                )
                return
            try:
                user_id = int(parts[1])
                try:
                    user = await client.get_users(user_id)
                    user_mention = user.mention
                    username = user.username or "No username"
                    first_name = user.first_name or "Unknown"
                except Exception:
                    user_mention = f"User {user_id}"
                    username = "Unknown"
                    first_name = "Unknown"
            except ValueError:
                await message.reply("❌ **Invalid user ID format!**")
                return
        if user_id in approved_users:
            await message.reply(
                f"ℹ️ **User already approved!**\n\n"
                f"👤 {user_mention}\n"
                f"🆔 `{user_id}`"
            )
            return
        approved_users.add(user_id)
        save_state()
        approve_msg = f"""
✅ **User approved successfully!**

━━━━━━━━━━━━━━━━━━━━
👤 **Name:** {first_name} ({user_mention})
🆔 **ID:** `{user_id}`
📛 **Username:** @{username}
📊 **Status:** 🟢 Approved
━━━━━━━━━━━━━━━━━━━━

🎯 **They can now use the bot commands!**
"""
        await message.reply(approve_msg)
        logger.info(f"User {user_id} approved by owner")
    except Exception as e:
        await message.reply(f"❌ **Error:** `{str(e)}`")

@bot_app.on_message(pyro_filters.command("disapprove") & pyro_filters.user(OWNER_ID))
@safe_handler("cmd_disapprove")
async def cmd_disapprove(client, message):
    try:
        user_id = None
        user_mention = None
        if message.reply_to_message:
            user = message.reply_to_message.from_user
            user_id = user.id
            user_mention = user.mention
        else:
            parts = message.text.split()
            if len(parts) < 2:
                await message.reply(
                    "❌ **Usage:** `/disapprove` (reply to a user)\n"
                    "Or: `/disapprove <user_id>`"
                )
                return
            try:
                user_id = int(parts[1])
                try:
                    user = await client.get_users(user_id)
                    user_mention = user.mention
                except Exception:
                    user_mention = f"User {user_id}"
            except ValueError:
                await message.reply("❌ **Invalid user ID format!**")
                return
        if user_id not in approved_users:
            await message.reply(
                f"ℹ️ **User not found in approved list!**\n\n"
                f"👤 {user_mention}\n"
                f"🆔 `{user_id}`"
            )
            return
        approved_users.discard(user_id)
        save_state()
        disapprove_msg = f"""
❌ **User disapproved!**

━━━━━━━━━━━━━━━━━━━━
👤 **Name:** {user_mention}
🆔 **ID:** `{user_id}`
📊 **Status:** 🔴 Removed
━━━━━━━━━━━━━━━━━━━━

🚫 **They can no longer use the bot commands!**
"""
        await message.reply(disapprove_msg)
        logger.info(f"User {user_id} disapproved by owner")
    except Exception as e:
        await message.reply(f"❌ **Error:** `{str(e)}`")

@bot_app.on_message(pyro_filters.command("userlist") & pyro_filters.user(OWNER_ID))
@safe_handler("cmd_userlist")
async def cmd_userlist(client, message):
    try:
        if not approved_users:
            await message.reply(
                "📭 **No users are approved yet.**\n\n"
                "Use `/approve` to add users."
            )
            return
        user_list = []
        total = len(approved_users)
        processed = 0
        for user_id in approved_users:
            processed += 1
            try:
                user = await client.get_users(user_id)
                username = f"@{user.username}" if user.username else "No username"
                mention = user.mention
                user_list.append(f"• {mention}\n  🆔 `{user_id}` | {username}")
            except Exception:
                user_list.append(f"• User `{user_id}` (⚠️ could not fetch)")
        response = f"""
📋 **Approved Users**

━━━━━━━━━━━━━━━━━━━━
📊 **Total:** {total} users
📈 **Processed:** {processed}/{total}
━━━━━━━━━━━━━━━━━━━━

"""
        response += "\n\n".join(user_list)
        response += f"\n\n━━━━━━━━━━━━━━━━━━━━\n✅ **Total:** {total}"
        buttons = InlineKeyboardMarkup([
            [
                InlineKeyboardButton("🔄 Refresh", callback_data="refresh_userlist"),
                InlineKeyboardButton("📊 Stats", callback_data="userlist_stats"),
            ],
            [
                InlineKeyboardButton("⬅️ Back", callback_data="back_start"),
            ]
        ])
        if len(response) > 4000:
            parts = [response[i:i+4000] for i in range(0, len(response), 4000)]
            for i, part in enumerate(parts):
                if i == len(parts) - 1:
                    await message.reply(part, reply_markup=buttons)
                else:
                    await message.reply(part)
        else:
            await message.reply(response, reply_markup=buttons)
    except Exception as e:
        await message.reply(f"❌ **Error:** `{str(e)}`")

# ==================== CUSTOM BUTTON STYLING ====================

class ButtonStyle:
    PRIMARY = "bg_primary"
    SUCCESS = "bg_success"
    DANGER = "bg_danger"

def styled_button(text: str, callback_data: str = None, url: str = None, style: str = ButtonStyle.PRIMARY) -> InlineKeyboardButton:
    if url:
        btn = InlineKeyboardButton(text=text, url=url)
    else:
        btn = InlineKeyboardButton(text=text, callback_data=callback_data)
    btn.__dict__["style"] = style
    return btn

def build_keyboard(buttons: list, row_width: int = 2) -> InlineKeyboardMarkup:
    rows, row = [], []
    for btn in buttons:
        if len(btn) == 4:
            text, callback, style, url = btn
            if style not in [ButtonStyle.PRIMARY, ButtonStyle.SUCCESS, ButtonStyle.DANGER]:
                style = ButtonStyle.PRIMARY
            row.append(styled_button(text, callback_data=callback, url=url, style=style))
        elif len(btn) == 3:
            text, callback, style = btn
            if style not in [ButtonStyle.PRIMARY, ButtonStyle.SUCCESS, ButtonStyle.DANGER]:
                style = ButtonStyle.PRIMARY
            row.append(styled_button(text, callback_data=callback, style=style))
        else:
            text, callback = btn[0], btn[1]
            row.append(styled_button(text, callback_data=callback, style=ButtonStyle.PRIMARY))
        if len(row) >= row_width:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    return InlineKeyboardMarkup(rows)

# ==================== CALLBACK HANDLERS (NON-PANEL) ====================

@bot_app.on_callback_query(~pyro_filters.regex(r"^(panel_|ssb:)"))
@serialized
@safe_handler("handle_callbacks")
async def handle_callbacks(client, callback_query: CallbackQuery):
    data = callback_query.data
    user_id = callback_query.from_user.id
    if user_id != OWNER_ID and user_id not in approved_users:
        await callback_query.answer("⛔ Unauthorized!", show_alert=True)
        return
    await callback_query.answer()
    if data == "refresh_userlist":
        if not approved_users:
            keyboard = build_keyboard([
                ("➕ Approve", "help_info", ButtonStyle.SUCCESS),
                ("🏠 Home", "back_start", ButtonStyle.PRIMARY)
            ], row_width=2)
            await callback_query.edit_message_text(
                "📭 **No users are approved yet.**",
                reply_markup=keyboard
            )
            return
        user_list = []
        for uid in approved_users:
            try:
                user = await client.get_users(uid)
                username = f"@{user.username}" if user.username else "No username"
                mention = user.mention
                user_list.append(f"• {mention}\n  🆔 `{uid}` | {username}")
            except Exception:
                user_list.append(f"• User `{uid}` (⚠️ could not fetch)")
        response = f"""
📋 **Approved Users** (🔄 Refreshed)
━━━━━━━━━━━━━━━━━━━━
📊 **Total:** {len(approved_users)} users
━━━━━━━━━━━━━━━━━━━━
"""
        response += "\n\n".join(user_list)
        response += f"\n\n━━━━━━━━━━━━━━━━━━━━\n✅ **Total:** {len(approved_users)}"
        keyboard = build_keyboard([
            ("🔄 Refresh", "refresh_userlist", ButtonStyle.PRIMARY),
            ("📊 Stats", "userlist_stats", ButtonStyle.PRIMARY),
            ("🏠 Home", "back_start", ButtonStyle.SUCCESS)
        ], row_width=2)
        await callback_query.edit_message_text(response, reply_markup=keyboard)
    elif data == "userlist_stats":
        total = len(approved_users)
        stats_msg = f"""
📊 **User Statistics**
━━━━━━━━━━━━━━━━━━━━
📋 **Total:** {total}
📈 **Status:** {'🟢 Active' if total > 0 else '🔴 Empty'}
━━━━━━━━━━━━━━━━━━━━
📊 **Progress**
{('█' * min(total, 10)) + ('░' * (10 - min(total, 10))) if total > 0 else '░░░░░░░░░░'}
⚡ **Usage:** {'Good' if total < 50 else 'Heavy' if total < 100 else 'Max'}
"""
        keyboard = build_keyboard([
            ("⬅️ Back", "back_userlist", ButtonStyle.PRIMARY)
        ], row_width=1)
        await callback_query.edit_message_text(stats_msg, reply_markup=keyboard)
    elif data == "back_userlist":
        if not approved_users:
            keyboard = build_keyboard([
                ("➕ Approve", "help_info", ButtonStyle.SUCCESS),
                ("🏠 Home", "back_start", ButtonStyle.PRIMARY)
            ], row_width=2)
            await callback_query.edit_message_text(
                "📭 **No users are approved**\n\nUse `/approve` to add",
                reply_markup=keyboard
            )
            return
        user_list = []
        for uid in approved_users:
            try:
                user = await client.get_users(uid)
                username = f"@{user.username}" if user.username else "No username"
                mention = user.mention
                user_list.append(f"• {mention}\n  🆔 `{uid}` | {username}")
            except Exception:
                user_list.append(f"• User `{uid}` (⚠️ could not fetch)")
        response = f"""
📋 **Approved Users**
━━━━━━━━━━━━━━━━━━━━
📊 **Total:** {len(approved_users)}
━━━━━━━━━━━━━━━━━━━━
"""
        response += "\n\n".join(user_list)
        response += f"\n\n━━━━━━━━━━━━━━━━━━━━\n✅ **Total:** {len(approved_users)}"
        keyboard = build_keyboard([
            ("🔄 Refresh", "refresh_userlist", ButtonStyle.PRIMARY),
            ("📊 Stats", "userlist_stats", ButtonStyle.PRIMARY),
            ("🏠 Home", "back_start", ButtonStyle.SUCCESS)
        ], row_width=2)
        await callback_query.edit_message_text(response, reply_markup=keyboard)
    elif data == "help_info":
        help_text = """
📖 **Help Menu**
━━━━━━━━━━━━━━━━━━━━
🎵 **Audio Controls**
/record - Start recording
/join <id> - Forward to chat
/rejoin - Reconnect all
/leave <id> - Stop forwarding
/leaveall - Stop all
/leaverecord - Leave source
/mute - Mute
/unmute - Unmute
━━━━━━━━━━━━━━━━━━━━
🎛️ **Effects** (no limits!)
/level <0-∞> - Volume
/bass <0-∞> - Bass
/treble <0-∞> - Treble
/gain <0-∞> - Gain
/overdrive <0-∞> - Distortion/Gain
/echo <delay/decay/off> - Echo
/effects - Show effects
/reset - Reset all
━━━━━━━━━━━━━━━━━━━━
🎛️ **Panel**
/menu - Button panel (leave/mute/share)
━━━━━━━━━━━━━━━━━━━━
🖼️ **Background**
/setcolor blue+skyblue - Gradient colours
/setspeed slow|fast|1.5 - Animation speed
/setbright 150 - Glow brightness %
/setimg - Image as background (reply)
/removeimg - Remove image
/setvid - Video as background (reply)
/removevid - Remove video
━━━━━━━━━━━━━━━━━━━━
🖥️ **Screen Share** (VC)
/screenshare - Share in joined VC(s)
/stopscreenshare - Stop sharing
/ssrefresh - Refresh the screen
/ssinfo - Active screen shares
━━━━━━━━━━━━━━━━━━━━
📊 **Utility**
/ping - Check bot
/stats - Bot stats
/status - System status
/list - Forward list
/id - Get chat ID
/panel - Control panel
━━━━━━━━━━━━━━━━━━━━
👤 **User Mgmt** (owner)
/approve - Add user
/disapprove - Remove
/userlist - List users
/setrecordgroup <id> - Change source
/restart - Restart bot
"""
        keyboard = build_keyboard([
            ("🏠 Home", "back_start", ButtonStyle.SUCCESS)
        ], row_width=1)
        await callback_query.edit_message_text(
            help_text,
            parse_mode=ParseMode.MARKDOWN,
            reply_markup=keyboard
        )
    elif data == "back_start":
        user = callback_query.from_user
        first_name = escape_markdown(user.first_name or "User")
        last_name = escape_markdown(user.last_name or "")
        username = f"@{user.username}" if user.username else ""
        welcome_text = f"""
✨ **Welcome to Audio Forwarder** ✨
━━━━━━━━━━━━━━━━━━━━
👋 **Hello, {first_name}!**
{last_name}
{username}
━━━━━━━━━━━━━━━━━━━━
🎵 **Real-time Audio Forwarding**
📊 **System:** ██████████ 100% ✅
⚡ **Features:**
• Real-time forwarding
• Advanced effects
• Volume control
• Multi-chat forwarding
• Bass/Treble boost
• Unlimited echo
• Distortion/Gain effect
• Live VC screen share
━━━━━━━━━━━━━━━━━━━━
📖 **Use /help for commands**
"""
        keyboard = build_keyboard([
            ("👤 Owner", "owner", ButtonStyle.PRIMARY),
            ("📖 Help", "help_info", ButtonStyle.PRIMARY)
        ], row_width=2)
        try:
            photos = []
            async for photo in client.get_chat_photos(user.id, limit=1):
                photos.append(photo)
            if photos:
                photo = photos[0]
                await callback_query.edit_message_media(
                    media=photo.file_id,
                    caption=welcome_text,
                    parse_mode=ParseMode.MARKDOWN,
                    reply_markup=keyboard
                )
            else:
                await callback_query.edit_message_text(
                    welcome_text,
                    parse_mode=ParseMode.MARKDOWN,
                    reply_markup=keyboard
                )
        except Exception as e:
            logger.error(f"Back_start error: {e}")
            if "MESSAGE_NOT_MODIFIED" not in str(e):
                try:
                    await callback_query.edit_message_text(
                        welcome_text,
                        parse_mode=ParseMode.MARKDOWN,
                        reply_markup=keyboard
                    )
                except Exception:
                    pass
    elif data == "owner":
        keyboard = build_keyboard([
            ("🏠 Home", "back_start", ButtonStyle.SUCCESS)
        ], row_width=1)
        await callback_query.edit_message_text(
            "👤 **Owner**\n\n"
            "📖 @RAJAJIBOLOJI\n"
            "📱 [Telegram](t.me/RAJAJIBOLOJI)",
            reply_markup=keyboard,
            disable_web_page_preview=True
        )

# ===== START COMMAND =====

@bot_app.on_message(pyro_filters.command("start"))
@safe_handler("cmd_start")
async def cmd_start(client, message):
    user_id = message.from_user.id if message.from_user else None
    if user_id != OWNER_ID and user_id not in approved_users:
        logger.info(f"Unauthorized /start from {user_id}")
        return
    user = message.from_user
    first_name = escape_markdown(user.first_name or "User")
    last_name = escape_markdown(user.last_name or "")
    username = f"@{user.username}" if user.username else ""
    welcome_text = f"""
✨ **Welcome to Audio Forwarder** ✨
━━━━━━━━━━━━━━━━━━━━
👋 **Hello, {first_name}!**
{last_name}
{username}
━━━━━━━━━━━━━━━━━━━━
🎵 **Real-time Audio Forwarding**
📊 **System:** ██████████ 100% ✅
⚡ **Features:**
• Real-time forwarding
• Advanced effects
• Volume control
• Multi-chat forwarding
• Bass/Treble boost
• Unlimited echo
• Distortion/Gain effect
━━━━━━━━━━━━━━━━━━━━
📖 **Use /help for commands**
"""
    keyboard = build_keyboard([
        ("👤 Owner", "owner", ButtonStyle.PRIMARY),
        ("📖 Help", "help_info", ButtonStyle.PRIMARY)
    ], row_width=2)
    try:
        photos = []
        async for photo in client.get_chat_photos(user.id, limit=1):
            photos.append(photo)
        if photos:
            photo = photos[0]
            await message.reply_photo(
                photo=photo.file_id,
                caption=welcome_text,
                parse_mode=ParseMode.MARKDOWN,
                reply_markup=keyboard
            )
            return
    except Exception as e:
        logger.debug(f"Could not get profile photo: {e}")
    await message.reply(
        welcome_text,
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=keyboard
    )

# ===== HELP COMMAND =====

@bot_app.on_message(pyro_filters.command("help") & authorized_only())
@safe_handler("cmd_help")
async def cmd_help(client, message):
    help_text = """
📖 **Help Menu**
━━━━━━━━━━━━━━━━━━━━
🎵 **Audio Controls**
/record - Start recording
/join <id> - Forward to chat
/rejoin - Reconnect all
/leave <id> - Stop forwarding
/leaveall - Stop all
/leaverecord - Leave source
/mute - Mute
/unmute - Unmute
━━━━━━━━━━━━━━━━━━━━
🎛️ **Effects** (no limits!)
/level <0-∞> - Volume
/bass <0-∞> - Bass
/treble <0-∞> - Treble
/gain <0-∞> - Gain
/overdrive <0-∞> - Distortion/Gain
/echo <delay/decay/off> - Echo
/effects - Show effects
/reset - Reset all
━━━━━━━━━━━━━━━━━━━━
📊 **Utility**
/ping - Check bot
/stats - Bot stats
/status - System status
/list - Forward list
/id - Get chat ID
/panel - Control panel
━━━━━━━━━━━━━━━━━━━━
👤 **User Mgmt** (owner)
/approve - Add user
/disapprove - Remove
/userlist - List users
/setrecordgroup <id> - Change source
/restart - Restart bot
"""
    keyboard = build_keyboard([
        ("🏠 Home", "back_start", ButtonStyle.SUCCESS),
        ("👤 Owner", "owner", ButtonStyle.PRIMARY)
    ], row_width=2)
    await message.reply(
        help_text,
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=keyboard
    )

# ===== UTILITY COMMANDS =====

@bot_app.on_message(pyro_filters.command("id") & pyro_filters.user(OWNER_ID))
@safe_handler("cmd_id")
async def cmd_id(client, message):
    chat_type = "Group" if message.chat.type in (ChatType.GROUP, ChatType.SUPERGROUP) else "Private"
    id_msg = f"""
🆔 **Chat Information**

━━━━━━━━━━━━━━━━━━━━
🆔 **Chat ID:** `{message.chat.id}`
📊 **Type:** {chat_type}
📛 **Title:** {message.chat.title or 'Private Chat'}
━━━━━━━━━━━━━━━━━━━━

✅ **Copy this ID for use in commands**
"""
    await message.reply(id_msg)

@bot_app.on_message(pyro_filters.command("ping") & authorized_only())
@safe_handler("cmd_ping")
async def cmd_ping(client, message):
    start = time.time()
    msg = await message.reply("🏓 Pinging...")
    end = time.time()
    ping = round((end - start) * 1000)
    await msg.edit_text(
        f"🏓 **Pong!**\n\n"
        f"⏱️ **Ping:** `{ping}ms`\n"
        f"⏳ **Uptime:** `{get_uptime()}`"
    )

@bot_app.on_message(pyro_filters.command("stats") & pyro_filters.user(OWNER_ID))
@safe_handler("cmd_stats")
async def cmd_stats(client, message):
    stats_msg = f"""
📊 **Bot Statistics**

━━━━━━━━━━━━━━━━━━━━
⏳ **Uptime:** `{get_uptime()}`
📋 **Approved Users:** {len(approved_users)}
🔗 **Active Forwards:** {len(forward_chats)}
📡 **Source:** `{RECORD_SOURCE}`
🔇 **Audio:** {'🔇 Mic off (audio live)' if is_muted else '🔊 Live'}
🎵 **Recording:** {'🟢 On' if is_recording else '🔴 Off'}
━━━━━━━━━━━━━━━━━━━━

🎛️ **Active Effects**
• Volume: `{audio_config['volume']}%`
• Bass: `{audio_config['bass']}`
• Treble: `{audio_config['treble']}`
• Gain: `{audio_config['gain']}`
• Overdrive: `{audio_config['overdrive']}`
• Echo Delay: `{audio_config['echo_delay']}ms`
• Echo Decay: `{audio_config['echo_decay']}`
"""
    await message.reply(stats_msg)

# ===== AUDIO CONTROLS =====

@bot_app.on_message(pyro_filters.command("record") & authorized_only())
@serialized
@safe_handler("cmd_record")
async def cmd_record(client, message):
    global is_recording
    if is_recording:
        await message.reply(
            "⚠️ **Already recording!**\n\n"
            f"📡 **Source:** `{RECORD_SOURCE}`\n"
            f"🔗 **Forwarding:** {len(forward_chats)} chats"
        )
        return
    try:
        status_msg = await message.reply(
            "🔄 **Starting recording...**\n\n"
            "📡 Connecting to source..."
        )
        success, error = await join_call_safe(RECORD_SOURCE)
        if success:
            await call_py.record(RECORD_SOURCE, RecordStream(True, AUDIO_PARAMETERS))
            is_recording = True
            record_msg = f"""
✅ **Recording started successfully!**

━━━━━━━━━━━━━━━━━━━━
📡 **Source:** `{RECORD_SOURCE}`
🔗 **Forwarding:** {len(forward_chats)} chats
📊 **Status:** 🟢 Live
━━━━━━━━━━━━━━━━━━━━

🎵 **Audio is now flowing!**
"""
            await status_msg.edit_text(record_msg)
            logger.info("Recording started")
        else:
            await status_msg.edit_text(
                f"❌ **Failed to start recording!**\n\n"
                f"⚠️ **Error:** `{error}`\n\n"
                f"💡 Make sure chat is active"
            )
    except Exception as e:
        await message.reply(f"❌ **Error occurred!**\n\n⚠️ `{str(e)}`")

@bot_app.on_message(pyro_filters.command("join") & authorized_only())
@serialized
@safe_handler("cmd_join")
async def cmd_join(client, message):
    parts = message.text.split()
    if len(parts) < 2:
        join_help = """
❌ **Usage:** `/join <chat_id>`

━━━━━━━━━━━━━━━━━━━━
📖 **Example:**
`/join -1003929100976`

💡 **How to get chat ID:**
• Forward a message to @statusrobot
• Or use `/id` in the chat (owner)
━━━━━━━━━━━━━━━━━━━━

⚠️ **Note:** Chat ID must be numeric
"""
        await message.reply(join_help)
        return
    chat_id_str = re.sub(r'[^\d-]', '', parts[1])
    try:
        chat_id = int(chat_id_str)
        if chat_id in forward_chats:
            await message.reply(
                f"⚠️ **Already forwarding to this chat!**\n\n"
                f"🎯 `{chat_id}`\n"
                f"🔗 **Total:** {len(forward_chats)} chats"
            )
            return
        if chat_id == RECORD_SOURCE:
            await message.reply(
                "⚠️ **Cannot forward to source chat!**\n\n"
                f"📡 **Source:** `{RECORD_SOURCE}`\n"
                "💡 Use a different chat for forwarding"
            )
            return
        status_msg = await message.reply(
            f"🔄 **Connecting to `{chat_id}`...**\n\n"
            "📡 Establishing audio forwarding..."
        )
        if chat_id in screen_shares:
            # /join audio-only stream lagata hai - pehle share band karo
            await screenshare_stop(chat_id, reason="join")
        success, error = await join_call_safe(chat_id)
        if success:
            forward_chats.add(chat_id)
            if is_muted:
                # keep the mic badge off in the newly joined target vc
                await _ss_set_vc_mic_flag(chat_id, True)
            join_msg = f"""
✅ **Forwarding started successfully!**

━━━━━━━━━━━━━━━━━━━━
🎯 **Target:** `{chat_id}`
🔗 **Total connections:** {len(forward_chats)}
📊 **Status:** 🟢 Connected
━━━━━━━━━━━━━━━━━━━━

🎵 **Audio is now flowing to this chat!**
"""
            await status_msg.edit_text(join_msg)
            logger.info(f"Joined {chat_id}")
        else:
            await status_msg.edit_text(
                f"❌ **Failed to join chat!**\n\n"
                f"⚠️ **Error:** `{error}`\n\n"
                f"💡 **Troubleshooting:**\n"
                f"• Ensure chat is active\n"
                f"• Check if bot is admin\n"
                f"• Verify chat ID is correct"
            )
    except ValueError:
        await message.reply(
            f"❌ **Invalid chat ID format!**\n\n"
            f"📖 **You entered:** `{parts[1]}`\n"
            f"💡 Use a numeric ID (e.g., `-1003929100976`)"
        )
    except Exception as e:
        await message.reply(f"❌ **Error occurred!**\n\n⚠️ `{str(e)}`")

# ===== REJOIN COMMAND =====

@bot_app.on_message(pyro_filters.command("rejoin") & authorized_only())
@serialized
@safe_handler("cmd_rejoin")
async def cmd_rejoin(client, message):
    global is_recording
    status_msg = await message.reply(
        "🔄 **Reconnecting all chats...**\n\n"
        "📡 Disconnecting and reconnecting all connections..."
    )
    for _ss_chat in list(screen_shares):
        try:
            await screenshare_stop(_ss_chat, reason="rejoin")
        except Exception:
            pass
    rejoin_results = {
        "source": {"status": "❌", "error": None},
        "forwards": {"total": 0, "success": 0, "failed": 0, "errors": []}
    }
    was_recording = is_recording
    source_chat = RECORD_SOURCE
    if was_recording:
        try:
            await call_py.leave_call(source_chat)
            logger.info(f"Left source {source_chat} for rejoin")
            await asyncio.sleep(1)
        except Exception as e:
            logger.warning(f"Could not leave source: {e}")
        try:
            success, error = await join_call_safe(source_chat)
            if success:
                await call_py.record(source_chat, RecordStream(True, AUDIO_PARAMETERS))
                is_recording = True
                rejoin_results["source"]["status"] = "✅"
                logger.info(f"Reconnected source {source_chat} successfully")
            else:
                is_recording = False
                rejoin_results["source"]["status"] = "❌"
                rejoin_results["source"]["error"] = error
                logger.error(f"Failed to reconnect source: {error}")
        except Exception as e:
            is_recording = False
            rejoin_results["source"]["status"] = "❌"
            rejoin_results["source"]["error"] = str(e)
            logger.error(f"Error reconnecting source: {e}")
    else:
        rejoin_results["source"]["status"] = "⏸️"
        rejoin_results["source"]["error"] = "Not recording"
    forward_list = list(forward_chats)
    rejoin_results["forwards"]["total"] = len(forward_list)
    if forward_list:
        for chat_id in forward_list:
            try:
                await call_py.leave_call(chat_id)
                logger.info(f"Left forward chat {chat_id} for rejoin")
            except Exception as e:
                logger.debug(f"Could not leave {chat_id}: {e}")
        await asyncio.sleep(1.5)
        for chat_id in forward_list:
            try:
                success, error = await join_call_safe(chat_id)
                if success:
                    rejoin_results["forwards"]["success"] += 1
                    logger.info(f"Reconnected forward chat {chat_id} successfully")
                else:
                    rejoin_results["forwards"]["failed"] += 1
                    rejoin_results["forwards"]["errors"].append(f"`{chat_id}`: {error[:50]}")
                    logger.error(f"Failed to reconnect {chat_id}: {error}")
                    forward_chats.discard(chat_id)
            except Exception as e:
                rejoin_results["forwards"]["failed"] += 1
                rejoin_results["forwards"]["errors"].append(f"`{chat_id}`: {str(e)[:50]}")
                forward_chats.discard(chat_id)
                logger.error(f"Error reconnecting {chat_id}: {e}")
    else:
        rejoin_results["forwards"]["status"] = "⏸️"
        rejoin_results["forwards"]["error"] = "No forward chats"
    response = f"""
🔄 **Reconnect Complete!**

━━━━━━━━━━━━━━━━━━━━
📡 **Source Chat:** `{source_chat}`
{'✅ Reconnected' if rejoin_results['source']['status'] == '✅' else '❌ Failed' if rejoin_results['source']['status'] == '❌' else '⏸️ Not active'}
"""
    if rejoin_results['source']['error']:
        response += f"⚠️ **Error:** `{rejoin_results['source']['error']}`\n"
    response += f"""
━━━━━━━━━━━━━━━━━━━━
🔗 **Forward Status:**
• **Total:** {rejoin_results['forwards']['total']}
• **✅ Success:** {rejoin_results['forwards']['success']}
• **❌ Failed:** {rejoin_results['forwards']['failed']}
"""
    if rejoin_results['forwards']['errors']:
        response += "\n⚠️ **Failed chats:**\n"
        for err in rejoin_results['forwards']['errors'][:5]:
            response += f"• {err}\n"
        if len(rejoin_results['forwards']['errors']) > 5:
            response += f"• ... and {len(rejoin_results['forwards']['errors'])-5} more\n"
    response += f"""
━━━━━━━━━━━━━━━━━━━━
📊 **Final Status:**
• **Recording:** {'🟢 Active' if is_recording else '🔴 Inactive'}
• **Forwarding:** {len(forward_chats)} chats
• **Audio:** {'🔇 Mic off (audio live)' if is_muted else '🔊 Live'}
━━━━━━━━━━━━━━━━━━━━

💡 **Note:** Failed chats were automatically removed from forwarding list
"""
    await status_msg.edit_text(response)
    logger.info(f"Reconnect completed: source={rejoin_results['source']['status']}, forwards={rejoin_results['forwards']['success']}/{rejoin_results['forwards']['total']}")

# ===== LEAVE COMMANDS =====

@bot_app.on_message(pyro_filters.command("leaverecord") & authorized_only())
@serialized
@safe_handler("cmd_leaverecord")
async def cmd_leaverecord(client, message):
    global is_recording
    try:
        status_msg = await message.reply("🔄 **Leaving source chat...**")
        await call_py.leave_call(RECORD_SOURCE)
        is_recording = False
        leave_msg = f"""
✅ **Left source chat successfully!**

━━━━━━━━━━━━━━━━━━━━
📡 **Source:** `{RECORD_SOURCE}`
📊 **Status:** 🔴 Disconnected
🔗 **Active Forwarding:** {len(forward_chats)}
━━━━━━━━━━━━━━━━━━━━

🎵 **Recording has been stopped!**
"""
        await status_msg.edit_text(leave_msg)
        logger.info("Left record chat")
    except Exception as e:
        await message.reply(f"❌ **Error occurred!**\n\n⚠️ `{str(e)}`")

@bot_app.on_message(pyro_filters.command("leave") & authorized_only())
@serialized
@safe_handler("cmd_leave")
async def cmd_leave(client, message):
    parts = message.text.split()
    if len(parts) >= 2:
        chat_id_str = re.sub(r'[^\d-]', '', parts[1])
        try:
            chat_id = int(chat_id_str)
        except ValueError:
            await message.reply(
                f"❌ **Invalid chat ID!**\n\n"
                f"📖 **You entered:** `{parts[1]}`\n"
                f"💡 Use a numeric ID (e.g., `-1003929100976`)"
            )
            return
        if chat_id not in forward_chats:
            await message.reply(
                f"⚠️ **Not forwarding to this chat!**\n\n🎯 `{chat_id}`"
            )
            return
        try:
            status_msg = await message.reply(f"🔄 **Leaving `{chat_id}`...**")
            # screenshare pehle band - warna stream/fifo zombie reh jata hai
            if chat_id in screen_shares:
                await screenshare_stop(chat_id, reason="leave")
            await call_py.leave_call(chat_id)
            forward_chats.discard(chat_id)
            leave_msg = f"""
✅ **Left chat successfully!**

━━━━━━━━━━━━━━━━━━━━
🎯 **Chat:** `{chat_id}`
🔗 **Remaining Forwarding:** {len(forward_chats)}
📊 **Status:** 🔴 Disconnected
━━━━━━━━━━━━━━━━━━━━

📖 **Audio no longer goes to this chat!**
"""
            await status_msg.edit_text(leave_msg)
            logger.info(f"Left chat {chat_id}")
        except Exception as e:
            logger.error(f"cmd_leave error for {chat_id}: {e}")
            await message.reply(f"❌ **Error leaving chat!**\n\n⚠️ `{str(e)}`")
    else:
        if not forward_chats:
            await message.reply(
                "📭 **No chats to leave!**\n\n💡 Use `/join` to start forwarding"
            )
            return
        count = len(forward_chats)
        status_msg = await message.reply(f"🔄 **Leaving all {count} chats...**")
        left_count = 0
        for cid in list(set(forward_chats) | set(screen_shares)):
            try:
                if cid in screen_shares:
                    await screenshare_stop(cid, reason="leave all")
                await call_py.leave_call(cid)
                left_count += 1
            except Exception as e:
                logger.debug(f"leave {cid} failed: {e}")
        forward_chats.clear()
        leave_msg = f"""
✅ **Left all chats successfully!**

━━━━━━━━━━━━━━━━━━━━
🔗 **Total Left:** {left_count}/{count} chats
📊 **Status:** 🔴 All disconnected
📡 **Source:** {'🟢 Active' if is_recording else '🔴 Inactive'}
━━━━━━━━━━━━━━━━━━━━

🎵 **All audio forwarding has been stopped!**
"""
        await status_msg.edit_text(leave_msg)

@bot_app.on_message(pyro_filters.command("leaveall") & authorized_only())
@serialized
@safe_handler("cmd_leaveall")
async def cmd_leaveall(client, message):
    global is_recording
    total_forward = len(forward_chats)
    status_msg = await message.reply(
        "🔄 **Disconnecting all chats...**\n\n📡 Clearing up all connections..."
    )
    try:
        await call_py.leave_call(RECORD_SOURCE)
        is_recording = False
    except Exception:
        pass
    left_count = 0
    for cid in list(set(forward_chats) | set(screen_shares)):
        try:
            if cid in screen_shares:
                await screenshare_stop(cid, reason="leaveall")
            await call_py.leave_call(cid)
            left_count += 1
        except Exception as e:
            logger.debug(f"leaveall {cid} failed: {e}")
    forward_chats.clear()
    leaveall_msg = f"""
✅ **All chats disconnected successfully!**

━━━━━━━━━━━━━━━━━━━━
📡 **Source:** ✅ Left
🔗 **Forwarding:** {left_count}/{total_forward} left
📊 **Status:** 🔴 All disconnected
━━━━━━━━━━━━━━━━━━━━

🎵 **Everything has been cleared up!**
"""
    await status_msg.edit_text(leaveall_msg)
    logger.info("Left all chats")

# ===== MUTE/UNMUTE COMMANDS =====

@bot_app.on_message(pyro_filters.command("mute") & authorized_only())
@safe_handler("cmd_mute")
async def cmd_mute(client, message):
    global is_muted
    if is_muted:
        await message.reply(
            "🔇 **Already muted!**\n\n"
            f"🔗 **Active Forwarding:** {len(forward_chats)}\n"
            "💡 Use `/unmute` to resume"
        )
        return
    is_muted = True
    await _ss_set_mic(True)
    mute_msg = f"""
🔇 **Mic muted (audio still running)**

━━━━━━━━━━━━━━━━━━━━
📊 **Mic:** 🔇 Off (target VCs)
🔗 **Active Forwarding:** {len(forward_chats)}
📡 **Source:** {'🟢 Active' if is_recording else '🔴 Inactive'}
━━━━━━━━━━━━━━━━━━━━

🎵 **Audio forwarding never stops - only the mic badge is off!**
"""
    await message.reply(mute_msg)
    logger.info("Audio muted")

@bot_app.on_message(pyro_filters.command("unmute") & authorized_only())
@safe_handler("cmd_unmute")
async def cmd_unmute(client, message):
    global is_muted
    if not is_muted:
        await message.reply(
            "🔊 **Not muted!**\n\n"
            f"🔗 **Active Forwarding:** {len(forward_chats)}\n"
            "💡 Audio is already flowing"
        )
        return
    is_muted = False
    await _ss_set_mic(False)
    unmute_msg = f"""
🔊 **Mic unmuted**

━━━━━━━━━━━━━━━━━━━━
📊 **Mic:** 🟢 On (target VCs)
🔗 **Active Forwarding:** {len(forward_chats)}
📡 **Source:** {'🟢 Active' if is_recording else '🔴 Inactive'}
━━━━━━━━━━━━━━━━━━━━

🎵 **Audio was flowing all along!**
"""
    await message.reply(unmute_msg)
    logger.info("Audio unmuted")

# ===== EFFECTS COMMANDS =====

@bot_app.on_message(pyro_filters.command("level") & authorized_only())
@safe_handler("cmd_level_unlimited")
async def cmd_level_unlimited(client, message):
    parts = message.text.split()
    current = audio_config['volume']
    if len(parts) < 2:
        bar = create_progress_bar(min(current, 200), 200)
        await message.reply(
            f"🔊 **Volume Control**\n\n"
            f"📊 **Current:** `{current}%`\n"
            f"📈 {bar} `{min(current, 200)}%`\n"
            f"📊 **Status:** {get_effect_status(min(current, 200), 200)}\n\n"
            f"💡 **Usage:** `/level <0-∞>`\n"
            f"⚠️ **NO LIMIT!** Set any value!"
        )
        return
    try:
        level = int(parts[1])
        # NO LIMIT - but clamp for safety display
        audio_config['volume'] = max(0, level)
        save_state()
        bar = create_progress_bar(min(abs(level), 200), 200)
        await message.reply(
            f"✅ **Volume updated!**\n\n"
            f"📊 **New:** `{level}%`\n"
            f"📈 {bar} `{min(abs(level), 200)}%`\n"
            f"📊 **Status:** {'🔴 EXTREME' if abs(level) > 200 else get_effect_status(abs(level), 200)}\n\n"
            f"⚠️ **NO LIMIT!**"
        )
    except ValueError:
        await message.reply(f"❌ **Invalid value:** `{parts[1]}`")

@bot_app.on_message(pyro_filters.command("bass") & authorized_only())
@safe_handler("cmd_bass_unlimited")
async def cmd_bass_unlimited(client, message):
    parts = message.text.split()
    current = audio_config['bass']
    if len(parts) < 2:
        bar = create_progress_bar(min(current, 60), 60)
        await message.reply(
            f"🎸 **Bass Boost**\n\n"
            f"📊 **Current:** `{current}`\n"
            f"📈 {bar} `{min(current, 60)}/∞`\n"
            f"📊 **Status:** {get_effect_status(min(current, 60), 60)}\n\n"
            f"💡 **Usage:** `/bass <0-∞>`\n"
            f"⚠️ **NO LIMIT!** Set any value!"
        )
        return
    try:
        level = int(parts[1])
        # NO LIMIT
        audio_config['bass'] = max(0, level)
        audio_config['highpass'] = level > 0
        save_state()
        bar = create_progress_bar(min(abs(level), 60), 60)
        await message.reply(
            f"✅ **Bass updated!**\n\n"
            f"📊 **New:** `{level}`\n"
            f"📈 {bar} `{min(abs(level), 60)}/∞`\n"
            f"📊 **Status:** {'🔴 EXTREME' if abs(level) > 60 else get_effect_status(abs(level), 60)}\n\n"
            f"⚠️ **NO LIMIT!**"
        )
    except ValueError:
        await message.reply(f"❌ **Invalid value:** `{parts[1]}`")

@bot_app.on_message(pyro_filters.command("treble") & authorized_only())
@safe_handler("cmd_treble_unlimited")
async def cmd_treble_unlimited(client, message):
    parts = message.text.split()
    current = audio_config['treble']
    if len(parts) < 2:
        bar = create_progress_bar(min(current, 60), 60)
        await message.reply(
            f"🎵 **Treble Boost**\n\n"
            f"📊 **Current:** `{current}`\n"
            f"📈 {bar} `{min(current, 60)}/∞`\n"
            f"📊 **Status:** {get_effect_status(min(current, 60), 60)}\n\n"
            f"💡 **Usage:** `/treble <0-∞>`\n"
            f"⚠️ **NO LIMIT!** Set any value!"
        )
        return
    try:
        level = int(parts[1])
        # NO LIMIT
        audio_config['treble'] = max(0, level)
        save_state()
        bar = create_progress_bar(min(abs(level), 60), 60)
        await message.reply(
            f"✅ **Treble updated!**\n\n"
            f"📊 **New:** `{level}`\n"
            f"📈 {bar} `{min(abs(level), 60)}/∞`\n"
            f"📊 **Status:** {'🔴 EXTREME' if abs(level) > 60 else get_effect_status(abs(level), 60)}\n\n"
            f"⚠️ **NO LIMIT!**"
        )
    except ValueError:
        await message.reply(f"❌ **Invalid value:** `{parts[1]}`")

@bot_app.on_message(pyro_filters.command("gain") & authorized_only())
@safe_handler("cmd_gain_unlimited")
async def cmd_gain_unlimited(client, message):
    parts = message.text.split()
    current = audio_config['gain']
    if len(parts) < 2:
        bar = create_progress_bar(min(current, 60), 60)
        await message.reply(
            f"📈 **Gain Control**\n\n"
            f"📊 **Current:** `{current}`\n"
            f"📈 {bar} `{min(current, 60)}/∞`\n"
            f"📊 **Status:** {get_effect_status(min(current, 60), 60)}\n\n"
            f"💡 **Usage:** `/gain <0-∞>`\n"
            f"⚠️ **NO LIMIT!** Set any value!"
        )
        return
    try:
        level = int(parts[1])
        # NO LIMIT
        audio_config['gain'] = max(0, level)
        save_state()
        bar = create_progress_bar(min(abs(level), 60), 60)
        await message.reply(
            f"✅ **Gain updated!**\n\n"
            f"📊 **New:** `{level}`\n"
            f"📈 {bar} `{min(abs(level), 60)}/∞`\n"
            f"📊 **Status:** {'🔴 EXTREME' if abs(level) > 60 else get_effect_status(abs(level), 60)}\n\n"
            f"⚠️ **NO LIMIT!**"
        )
    except ValueError:
        await message.reply(f"❌ **Invalid value:** `{parts[1]}`")

# ===== NEW: OVERDRIVE COMMAND =====

@bot_app.on_message(pyro_filters.command("overdrive") & authorized_only())
@safe_handler("cmd_overdrive")
async def cmd_overdrive(client, message):
    parts = message.text.split()
    current = audio_config.get('overdrive', 0)
    gain = audio_config.get('overdrive_gain', 1.0)
    tone = audio_config.get('overdrive_tone', 0.5)
    
    if len(parts) < 2:
        bar = create_progress_bar(min(current, 100), 100)
        await message.reply(
            f"🔥 **Overdrive/Distortion**\n\n"
            f"📊 **Current:** `{current}/100`\n"
            f"📈 {bar} `{current}/100`\n"
            f"📊 **Gain:** `{gain}x` | **Tone:** `{tone}`\n\n"
            f"💡 **Usage:**\n"
            f"`/overdrive <0-100>` - Set drive level\n"
            f"`/overdrive gain <1.0-10.0>` - Set gain\n"
            f"`/overdrive tone <0.0-1.0>` - Set tone\n"
            f"`/overdrive off` - Disable\n\n"
            f"⚠️ **NO LIMIT!** Set any value!"
        )
        return
    
    action = parts[1].lower()
    
    if action == "off":
        audio_config['overdrive'] = 0
        save_state()
        await message.reply("🔇 **Overdrive disabled!**")
        return
    
    if len(parts) < 3:
        await message.reply(f"❌ **Usage:** `/overdrive {action} <value>`")
        return
    
    try:
        value = float(parts[2])
        
        if action == "gain":
            audio_config['overdrive_gain'] = max(0.5, min(10.0, value))
            save_state()
            await message.reply(f"✅ **Overdrive gain set to:** `{audio_config['overdrive_gain']}x`")
        elif action == "tone":
            audio_config['overdrive_tone'] = max(0.0, min(1.0, value))
            save_state()
            await message.reply(f"✅ **Overdrive tone set to:** `{audio_config['overdrive_tone']}`")
        else:
            value = int(value)
            audio_config['overdrive'] = max(0, value)
            save_state()
            bar = create_progress_bar(min(value, 100), 100)
            await message.reply(
                f"✅ **Overdrive updated!**\n\n"
                f"📊 **New:** `{value}/100`\n"
                f"📈 {bar} `{value}/100`\n"
                f"📊 **Status:** {'🔴 EXTREME' if value > 80 else '🟠 STRONG' if value > 50 else '🟡 MEDIUM' if value > 20 else '🟢 LIGHT'}\n\n"
                f"⚠️ **NO LIMIT!**"
            )
    except ValueError:
        await message.reply(f"❌ **Invalid value:** `{parts[2]}`")

# ===== ECHO COMMANDS (UNLIMITED) =====

@bot_app.on_message(pyro_filters.command("echo") & authorized_only())
@safe_handler("cmd_echo")
async def cmd_echo(client, message):
    parts = message.text.split()
    current_delay = audio_config.get('echo_delay', 70)
    current_decay = audio_config.get('echo_decay', 0.32)
    
    if len(parts) < 2:
        await message.reply(
            f"🎵 **Echo Controls**\n\n"
            f"📊 **Current Settings:**\n"
            f"• **Delay:** `{current_delay}ms`\n"
            f"• **Decay:** `{current_decay}`\n\n"
            f"💡 **Usage:**\n"
            f"`/echo delay <1-5000>` - Set delay in ms\n"
            f"`/echo decay <0.01-5.0>` - Set decay strength\n"
            f"`/echo off` - Disable echo completely\n\n"
            f"⚠️ **NO LIMITS!** You can set any value!"
        )
        return
    
    action = parts[1].lower()
    
    if action == "off":
        audio_config['echo_delay'] = 0
        audio_config['echo_decay'] = 0
        save_state()
        await message.reply("🔇 **Echo disabled!**")
        return
    
    if len(parts) < 3:
        await message.reply(f"❌ **Usage:** `/echo {action} <value>`")
        return
    
    try:
        value = float(parts[2])
        
        if action == "delay":
            # NO LIMIT! But safe minimum to avoid crash
            value = max(1, value)
            audio_config['echo_delay'] = value
            await message.reply(f"✅ **Echo delay set to:** `{value}ms`\n\n⚠️ NO LIMITS!")
            
        elif action == "decay":
            # NO LIMIT! But safe minimum to avoid zero
            value = max(0.01, value)
            audio_config['echo_decay'] = value
            await message.reply(f"✅ **Echo decay set to:** `{value}`\n\n⚠️ NO LIMITS!")
            
        else:
            await message.reply(f"❌ **Unknown echo option:** `{action}`\n\nUse: `delay`, `decay`, or `off`")
            return
            
        save_state()
        
    except ValueError:
        await message.reply(f"❌ **Invalid value:** `{parts[2]}`")

@bot_app.on_message(pyro_filters.command("effects") & authorized_only())
@safe_handler("cmd_effects")
async def cmd_effects(client, message):
    config = audio_config
    scipy_status = "✅ Advanced available" if SCIPY_AVAILABLE else "❌ Basic only"
    vol_bar = create_progress_bar(min(config['volume'], 200), 200)
    bass_bar = create_progress_bar(min(config['bass'], 60), 60)
    treble_bar = create_progress_bar(min(config['treble'], 60), 60)
    gain_bar = create_progress_bar(min(config['gain'], 60), 60)
    od_bar = create_progress_bar(min(config.get('overdrive', 0), 100), 100)
    effects_msg = f"""
🎛️ **Audio Effects Dashboard**

━━━━━━━━━━━━━━━━━━━━
🔊 **Volume:** `{config['volume']}%`
{vol_bar} `{config['volume']}%`

🎸 **Bass:** `{config['bass']}/∞`
{bass_bar} `{config['bass']}/∞`

🎵 **Treble:** `{config['treble']}/∞`
{treble_bar} `{config['treble']}/∞`

📈 **Gain:** `{config['gain']}/∞`
{gain_bar} `{config['gain']}/∞`

🔥 **Overdrive:** `{config.get('overdrive', 0)}/100`
{od_bar} `{config.get('overdrive', 0)}/100`
• Gain: `{config.get('overdrive_gain', 1.0)}x` | Tone: `{config.get('overdrive_tone', 0.5)}`

🔄 **Echo:**
• Delay: `{config['echo_delay']}ms`
• Decay: `{config['echo_decay']}`

━━━━━━━━━━━━━━━━━━━━
⚙️ **Features**
• Compressor: {'✅ Enabled' if config['compressor'] else '❌ Disabled'}
• Limiter: {'✅ Enabled' if config['limiter'] else '❌ Disabled'}
• Highpass: {'✅ Enabled' if config['highpass'] else '❌ Disabled'}
• Lowpass: {'✅ Enabled' if config['lowpass'] else '❌ Disabled'}

🔬 **Engine:** {scipy_status}
"""
    await message.reply(effects_msg)

@bot_app.on_message(pyro_filters.command("reset") & authorized_only())
@safe_handler("cmd_reset")
async def cmd_reset(client, message):
    global audio_config
    old_config = audio_config.copy()
    audio_config = {
        'volume': 100,
        'bass': 0,
        'treble': 0,
        'gain': 0,
        'compressor': True,
        'limiter': True,
        'highpass': False,
        'lowpass': False,
        'echo_delay': 70,
        'echo_decay': 0.32,
        'freq_shift': 2.0,
        'pre_gain': 1.0,
        'overdrive': 0,
        'overdrive_gain': 1.0,
        'overdrive_tone': 0.5,
        'reverb_room': 0,
        'reverb_damp': 0.5,
        'stereo_width': 0,
    }
    # Clear filter cache
    _filter_cache.clear()
    save_state()
    reset_msg = f"""
✅ **All audio effects reset!**

━━━━━━━━━━━━━━━━━━━━
🔊 **Volume:** `{old_config['volume']}%` → `{audio_config['volume']}%` ✅
🎸 **Bass:** `{old_config['bass']}` → `{audio_config['bass']}` ✅
🎵 **Treble:** `{old_config['treble']}` → `{audio_config['treble']}` ✅
📈 **Gain:** `{old_config['gain']}` → `{audio_config['gain']}` ✅
🔥 **Overdrive:** `{old_config.get('overdrive', 0)}` → `{audio_config['overdrive']}` ✅
🔄 **Echo:** `{old_config['echo_delay']}ms` → `{audio_config['echo_delay']}ms` ✅
━━━━━━━━━━━━━━━━━━━━

📊 **Status:** 🟢 Factory restored
🎯 **Effects:** All cleared
"""
    await message.reply(reset_msg)
    logger.info("Audio effects reset to factory")

# ===== STATUS, LIST, PANEL COMMANDS =====

@bot_app.on_message(pyro_filters.command("status") & authorized_only())
@safe_handler("cmd_status")
async def cmd_status(client, message):
    recording_status = "🟢 Active" if is_recording else "🔴 Inactive"
    audio_status = "🔇 Muted" if is_muted else "🔊 Live"
    forward_count = len(forward_chats)
    forward_list = ""
    if forward_chats:
        forward_list = "\n".join(f"• `{c}`" for c in list(forward_chats)[:10])
        if len(forward_chats) > 10:
            forward_list += f"\n• ... and {len(forward_chats)-10} more"
    else:
        forward_list = "• None"
    status_msg = f"""
📊 **Bot Status Dashboard**

━━━━━━━━━━━━━━━━━━━━
🔴 **Recording:** {recording_status}
📡 **Source:** `{RECORD_SOURCE}`
🔊 **Audio:** {audio_status}
🔗 **Forwarding:** {forward_count} chats
⏳ **Uptime:** `{get_uptime()}`
━━━━━━━━━━━━━━━━━━━━

🔗 **Active Forwarding:**
{forward_list}

━━━━━━━━━━━━━━━━━━━━
🎛️ **Active Effects:**
• Volume: `{audio_config['volume']}%`
• Bass: `{audio_config['bass']}`
• Treble: `{audio_config['treble']}`
• Gain: `{audio_config['gain']}`
• Overdrive: `{audio_config.get('overdrive', 0)}`
• Echo: `{audio_config['echo_delay']}ms @ {audio_config['echo_decay']}`

📊 **System:** {'🟢 Stable' if is_recording else '🟡 Standby'}
"""
    await message.reply(status_msg)

@bot_app.on_message(pyro_filters.command("list") & authorized_only())
@safe_handler("cmd_list")
async def cmd_list(client, message):
    if not forward_chats:
        await message.reply(
            "📭 **No active forwarding**\n\n"
            "💡 Use `/join <chat_id>` to start\n"
            "📖 Example: `/join -1003929100976`"
        )
        return
    chat_list = []
    for idx, cid in enumerate(forward_chats, 1):
        chat_list.append(f"`{idx}.` `{cid}`")
    list_msg = f"""
🔗 **Forwarding Chats List**

━━━━━━━━━━━━━━━━━━━━
📊 **Total:** {len(forward_chats)} chats
━━━━━━━━━━━━━━━━━━━━

{chr(10).join(chat_list)}

━━━━━━━━━━━━━━━━━━━━
💡 **Tips:**
• Use `/leave <id>` to remove a chat
• Use `/leaveall` to remove all
"""
    await message.reply(list_msg)

# ===== PANEL COMMAND =====

@bot_app.on_message(pyro_filters.command("panel") & authorized_only())
@safe_handler("cmd_panel")
async def cmd_panel(client, message):
    recording_status = "🟢 Active" if is_recording else "🔴 Inactive"
    audio_status = "🔇 Muted" if is_muted else "🔊 Live"
    forward_count = len(forward_chats)
    uptime = get_uptime()
    vol_bar = create_progress_bar(min(audio_config['volume'], 200), 200)
    bass_bar = create_progress_bar(min(audio_config['bass'], 60), 60)
    treble_bar = create_progress_bar(min(audio_config['treble'], 60), 60)
    gain_bar = create_progress_bar(min(audio_config['gain'], 60), 60)
    od_bar = create_progress_bar(min(audio_config.get('overdrive', 0), 100), 100)
    panel_text = f"""
🎛️ **Control Panel**

━━━━━━━━━━━━━━━━━━━━
📊 **System Status**
• **Recording:** {recording_status}
• **Audio:** {audio_status}
• **Forwarding:** {forward_count} chats
• **Uptime:** {uptime}
• **Source:** `{RECORD_SOURCE}`

━━━━━━━━━━━━━━━━━━━━
🎵 **Audio Effects**
• **Volume:** `{audio_config['volume']}%` {vol_bar}
• **Bass:** `{audio_config['bass']}/∞` {bass_bar}
• **Treble:** `{audio_config['treble']}/∞` {treble_bar}
• **Gain:** `{audio_config['gain']}/∞` {gain_bar}
• **Overdrive:** `{audio_config.get('overdrive', 0)}/100` {od_bar}
• **Echo:** `{audio_config['echo_delay']}ms @ {audio_config['echo_decay']}`

━━━━━━━━━━━━━━━━━━━━
📖 **Use buttons below to control**
"""
    keyboard = build_keyboard([
        ("🔇 Mute", "panel_mute", ButtonStyle.DANGER),
        ("🔊 Unmute", "panel_unmute", ButtonStyle.SUCCESS),
        ("🔉 Volume -", "panel_vol_down", ButtonStyle.PRIMARY),
        ("🔊 Volume +", "panel_vol_up", ButtonStyle.PRIMARY),
        ("⬅️ Bass -", "panel_bass_down", ButtonStyle.PRIMARY),
        ("➡️ Bass +", "panel_bass_up", ButtonStyle.PRIMARY),
        ("⬅️ Treble -", "panel_treble_down", ButtonStyle.PRIMARY),
        ("➡️ Treble +", "panel_treble_up", ButtonStyle.PRIMARY),
        ("⬅️ Gain -", "panel_gain_down", ButtonStyle.PRIMARY),
        ("➡️ Gain +", "panel_gain_up", ButtonStyle.PRIMARY),
        ("🔥 Overdrive -", "panel_od_down", ButtonStyle.PRIMARY),
        ("🔥 Overdrive +", "panel_od_up", ButtonStyle.PRIMARY),
        ("🔄 Reset", "panel_reset", ButtonStyle.DANGER),
        ("📋 List", "panel_list", ButtonStyle.PRIMARY),
        ("❌ Close", "panel_close", ButtonStyle.DANGER),
    ], row_width=2)
    await message.reply(
        panel_text,
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=keyboard
    )

# ==================== PANEL CALLBACK HANDLERS ====================

@bot_app.on_callback_query(pyro_filters.regex(r"^panel_"))
@serialized
@safe_handler("panel_callbacks")
async def panel_callbacks(client, callback_query: CallbackQuery):
    global is_muted, audio_config
    data = callback_query.data
    user_id = callback_query.from_user.id
    if user_id != OWNER_ID and user_id not in approved_users:
        await callback_query.answer("⛔ Unauthorized!", show_alert=True)
        return
    await callback_query.answer()
    if data == "panel_mute":
        if is_muted:
            await callback_query.answer("🔇 Already muted!", show_alert=True)
            return
        is_muted = True
        await callback_query.answer("🔇 Audio muted!", show_alert=True)
        await refresh_panel(client, callback_query)
    elif data == "panel_unmute":
        if not is_muted:
            await callback_query.answer("🔊 Already unmuted!", show_alert=True)
            return
        is_muted = False
        await callback_query.answer("🔊 Audio unmuted!", show_alert=True)
        await refresh_panel(client, callback_query)
    elif data == "panel_vol_up":
        audio_config['volume'] = 200
        save_state()
        await callback_query.answer("🔊 Volume: Max (200%)", show_alert=True)
        await refresh_panel(client, callback_query)
    elif data == "panel_vol_down":
        audio_config['volume'] = 100
        save_state()
        await callback_query.answer("🔉 Volume: 100%", show_alert=True)
        await refresh_panel(client, callback_query)
    elif data == "panel_bass_up":
        audio_config['bass'] = 60
        audio_config['highpass'] = True
        save_state()
        await callback_query.answer("🎸 Bass: Max (60/∞)", show_alert=True)
        await refresh_panel(client, callback_query)
    elif data == "panel_bass_down":
        audio_config['bass'] = 0
        audio_config['highpass'] = False
        save_state()
        await callback_query.answer("🎸 Bass: Off (0/∞)", show_alert=True)
        await refresh_panel(client, callback_query)
    elif data == "panel_treble_up":
        audio_config['treble'] = 60
        save_state()
        await callback_query.answer("🎵 Treble: Max (60/∞)", show_alert=True)
        await refresh_panel(client, callback_query)
    elif data == "panel_treble_down":
        audio_config['treble'] = 0
        save_state()
        await callback_query.answer("🎵 Treble: Off (0/∞)", show_alert=True)
        await refresh_panel(client, callback_query)
    elif data == "panel_gain_up":
        audio_config['gain'] = 60
        save_state()
        await callback_query.answer("📈 Gain: Max (60/∞)", show_alert=True)
        await refresh_panel(client, callback_query)
    elif data == "panel_gain_down":
        audio_config['gain'] = 0
        save_state()
        await callback_query.answer("📈 Gain: Off (0/∞)", show_alert=True)
        await refresh_panel(client, callback_query)
    elif data == "panel_od_up":
        audio_config['overdrive'] = 100
        save_state()
        await callback_query.answer("🔥 Overdrive: MAX (100)", show_alert=True)
        await refresh_panel(client, callback_query)
    elif data == "panel_od_down":
        audio_config['overdrive'] = 0
        save_state()
        await callback_query.answer("🔥 Overdrive: OFF (0)", show_alert=True)
        await refresh_panel(client, callback_query)
    elif data == "panel_reset":
        audio_config = {
            'volume': 100,
            'bass': 0,
            'treble': 0,
            'gain': 0,
            'compressor': True,
            'limiter': True,
            'highpass': False,
            'lowpass': False,
            'echo_delay': 70,
            'echo_decay': 0.32,
            'freq_shift': 2.0,
            'pre_gain': 1.0,
            'overdrive': 0,
            'overdrive_gain': 1.0,
            'overdrive_tone': 0.5,
            'reverb_room': 0,
            'reverb_damp': 0.5,
            'stereo_width': 0,
        }
        _filter_cache.clear()
        save_state()
        await callback_query.answer("🔄 All effects reset!", show_alert=True)
        await refresh_panel(client, callback_query)
    elif data == "panel_list":
        if not forward_chats:
            list_text = "📭 **No active forwarding**"
        else:
            chat_list = "\n".join(f"• `{c}`" for c in list(forward_chats)[:15])
            if len(forward_chats) > 15:
                chat_list += f"\n• ... and {len(forward_chats)-15} more"
            list_text = f"""
🔗 **Forwarding Chats**

━━━━━━━━━━━━━━━━━━━━
📊 **Total:** {len(forward_chats)}
━━━━━━━━━━━━━━━━━━━━
{chat_list}
"""
        keyboard = build_keyboard([
            ("⬅️ Back", "panel_back", ButtonStyle.PRIMARY)
        ], row_width=1)
        await callback_query.edit_message_text(
            list_text,
            parse_mode=ParseMode.MARKDOWN,
            reply_markup=keyboard
        )
    elif data == "panel_back":
        await refresh_panel(client, callback_query)
    elif data == "panel_close":
        try:
            await callback_query.message.delete()
            await callback_query.answer("✅ Panel closed!", show_alert=True)
        except Exception:
            await callback_query.answer("⚠️ Could not close", show_alert=True)

# ==================== REFRESH PANEL FUNCTION ====================

async def refresh_panel(client, callback_query: CallbackQuery):
    recording_status = "🟢 Active" if is_recording else "🔴 Inactive"
    audio_status = "🔇 Muted" if is_muted else "🔊 Live"
    forward_count = len(forward_chats)
    uptime = get_uptime()
    vol_bar = create_progress_bar(min(audio_config['volume'], 200), 200)
    bass_bar = create_progress_bar(min(audio_config['bass'], 60), 60)
    treble_bar = create_progress_bar(min(audio_config['treble'], 60), 60)
    gain_bar = create_progress_bar(min(audio_config['gain'], 60), 60)
    od_bar = create_progress_bar(min(audio_config.get('overdrive', 0), 100), 100)
    panel_text = f"""
🎛️ **Control Panel** (🔄 Refreshed)

━━━━━━━━━━━━━━━━━━━━
📊 **System Status**
• **Recording:** {recording_status}
• **Audio:** {audio_status}
• **Forwarding:** {forward_count} chats
• **Uptime:** {uptime}
• **Source:** `{RECORD_SOURCE}`

━━━━━━━━━━━━━━━━━━━━
🎵 **Audio Effects**
• **Volume:** `{audio_config['volume']}%` {vol_bar}
• **Bass:** `{audio_config['bass']}/∞` {bass_bar}
• **Treble:** `{audio_config['treble']}/∞` {treble_bar}
• **Gain:** `{audio_config['gain']}/∞` {gain_bar}
• **Overdrive:** `{audio_config.get('overdrive', 0)}/100` {od_bar}
• **Echo:** `{audio_config['echo_delay']}ms @ {audio_config['echo_decay']}`

━━━━━━━━━━━━━━━━━━━━
📖 **Use buttons below to control**
"""
    keyboard = build_keyboard([
        ("🔇 Mute", "panel_mute", ButtonStyle.DANGER),
        ("🔊 Unmute", "panel_unmute", ButtonStyle.SUCCESS),
        ("🔉 Volume -", "panel_vol_down", ButtonStyle.PRIMARY),
        ("🔊 Volume +", "panel_vol_up", ButtonStyle.PRIMARY),
        ("⬅️ Bass -", "panel_bass_down", ButtonStyle.PRIMARY),
        ("➡️ Bass +", "panel_bass_up", ButtonStyle.PRIMARY),
        ("⬅️ Treble -", "panel_treble_down", ButtonStyle.PRIMARY),
        ("➡️ Treble +", "panel_treble_up", ButtonStyle.PRIMARY),
        ("⬅️ Gain -", "panel_gain_down", ButtonStyle.PRIMARY),
        ("➡️ Gain +", "panel_gain_up", ButtonStyle.PRIMARY),
        ("🔥 Overdrive -", "panel_od_down", ButtonStyle.PRIMARY),
        ("🔥 Overdrive +", "panel_od_up", ButtonStyle.PRIMARY),
        ("🔄 Reset", "panel_reset", ButtonStyle.DANGER),
        ("📋 List", "panel_list", ButtonStyle.PRIMARY),
        ("❌ Close", "panel_close", ButtonStyle.DANGER),
    ], row_width=2)
    try:
        await callback_query.edit_message_text(
            panel_text,
            parse_mode=ParseMode.MARKDOWN,
            reply_markup=keyboard
        )
    except Exception as e:
        logger.debug(f"Refresh_panel edit failed, resending: {e}")
        try:
            await callback_query.message.delete()
            await callback_query.message.reply_text(
                panel_text,
                parse_mode=ParseMode.MARKDOWN,
                reply_markup=keyboard
            )
        except Exception:
            pass

# ==================== DYNAMIC CLIENT COMMANDS ====================

@bot_app.on_message(pyro_filters.command("set") & authorized_only())
@safe_handler("cmd_set")
async def cmd_set(client, message):
    parts = message.text.split()
    if len(parts) < 5:
        await message.reply(
            "❌ **Usage:** `/set <api_id> <api_hash> <string_session> <record_groupid>`\n\n"
            "📖 **Example:** `/set 12345 abcdef... BQ... -1001234567890`"
        )
        return
    try:
        api_id = int(parts[1])
        api_hash = parts[2]
        string_session = parts[3]
        record_groupid = int(parts[4])
    except ValueError:
        await message.reply("❌ **Invalid input format!** Make sure api_id and record_groupid are numbers.")
        return
    user_id = message.from_user.id
    success, msg = await start_dynamic_client(user_id, api_id, api_hash, string_session, record_groupid)
    if success:
        await message.reply(
            f"✅ **Dynamic client started for you!**\n\n"
            f"📡 **Record group:** `{record_groupid}`\n"
            f"💡 Use `/djoin <target_id>` to forward audio to other chats."
        )
    else:
        await message.reply(f"❌ **Failed to start dynamic client:** `{msg}`")

@bot_app.on_message(pyro_filters.command("djoin") & authorized_only())
@serialized
@safe_handler("cmd_djoin")
async def cmd_djoin(client, message):
    parts = message.text.split()
    if len(parts) < 2:
        await message.reply("❌ **Usage:** `/djoin <target_group_id>`")
        return
    try:
        target = int(parts[1])
    except ValueError:
        await message.reply("❌ **Invalid target ID.**")
        return
    user_id = message.from_user.id
    success, msg = await dynamic_join(user_id, target)
    if success:
        fwd_count = len(dynamic_clients.get(user_id, {}).get('forward_chats', set()))
        await message.reply(
            f"✅ **Joined target chat!**\n\n"
            f"🎯 **Target:** `{target}`\n"
            f"🔗 **Your active forwards:** {fwd_count}"
        )
    else:
        await message.reply(f"❌ **Failed to join:** `{msg}`")

@bot_app.on_message(pyro_filters.command("dstop") & authorized_only())
@serialized
@safe_handler("cmd_dstop")
async def cmd_dstop(client, message):
    user_id = message.from_user.id
    success, msg = await stop_dynamic_client(user_id)
    if success:
        await message.reply("✅ **Dynamic client stopped.**")
    else:
        await message.reply(f"❌ **Error:** `{msg}`")

# ==================== SET RECORD GROUP COMMAND ====================

@bot_app.on_message(pyro_filters.command("setrecordgroup") & pyro_filters.user(OWNER_ID))
@serialized
@safe_handler("cmd_setrecordgroup")
async def cmd_setrecordgroup(client, message):
    global RECORD_SOURCE, is_recording
    parts = message.text.split()
    if len(parts) < 2:
        await message.reply(
            f"❌ **Usage:** `/setrecordgroup <chat_id>`\n\n"
            f"📖 **Example:** `/setrecordgroup -1003970175858`\n\n"
            f"📊 **Current source:** `{RECORD_SOURCE}`"
        )
        return
    chat_id_str = re.sub(r'[^\d-]', '', parts[1])
    try:
        new_source = int(chat_id_str)
        old_source = RECORD_SOURCE
        if new_source == old_source:
            await message.reply(f"ℹ️ **This is already the current source chat!**\n\n📡 **Current source:** `{new_source}`")
            return
        status_msg = await message.reply(f"🔄 **Changing source from `{old_source}` to `{new_source}`...**")
        if is_recording:
            try:
                await call_py.leave_call(old_source)
                is_recording = False
                logger.info(f"Left old source: {old_source}")
            except Exception as e:
                logger.warning(f"Could not leave old source: {e}")
        RECORD_SOURCE = new_source
        save_state()
        if is_recording:
            success, error = await join_call_safe(new_source)
            if success:
                await call_py.record(new_source, RecordStream(True, AUDIO_PARAMETERS))
                is_recording = True
                await status_msg.edit_text(
                    f"✅ **Source chat changed successfully!**\n\n"
                    f"📡 **Old:** `{old_source}`\n"
                    f"🎯 **New:** `{new_source}`\n"
                    f"📊 **Status:** 🟢 Recording"
                )
            else:
                is_recording = False
                await status_msg.edit_text(
                    f"⚠️ **Source changed but failed to join!**\n\n"
                    f"📡 **New source:** `{new_source}`\n"
                    f"⚠️ **Error:** `{error}`\n"
                    f"💡 Use `/record` to try again"
                )
        else:
            await status_msg.edit_text(
                f"✅ **Source chat changed successfully!**\n\n"
                f"📡 **Old:** `{old_source}`\n"
                f"🎯 **New:** `{new_source}`\n"
                f"📊 **Status:** 🔴 Standby\n\n"
                f"💡 Use `/record` to start"
            )
        logger.info(f"Source changed from {old_source} to {new_source} by owner")
    except ValueError:
        await message.reply(f"❌ **Invalid chat ID!**\n\n📖 **You entered:** `{parts[1]}`")
    except Exception as e:
        await message.reply(f"❌ **Error:** `{str(e)}`")

# ==================== RESTART COMMAND ====================

@bot_app.on_message(pyro_filters.command("joinlink") & authorized_only())
@serialized
@safe_handler("cmd_joinlink")
async def cmd_joinlink(client, message):
    parts = message.text.split()
    if len(parts) < 2:
        await message.reply("❌ **Usage:** `/joinlink <invite_link>`")
        return
    link = parts[1].strip()
    try:
        chat = await user_app.join_chat(link)
        await message.reply(f"✅ **Joined!** Chat: `{chat.id}`")
    except Exception as e:
        error_str = str(e)
        if "USER_ALREADY_PARTICIPANT" in error_str:
            await message.reply("ℹ️ **Already a participant in this chat!**")
        elif "INVITE_REQUEST_SENT" in error_str:
            await message.reply("📩 **Join request sent (pending approval)!**")
        else:
            await message.reply(f"❌ **Error:** `{error_str}`")

@bot_app.on_message(pyro_filters.command("restart") & authorized_only())
@serialized
@safe_handler("cmd_restart")
async def cmd_restart(client, message):
    global is_recording, is_muted, call_py, forward_chats
    try:
        status_msg = await message.reply(
            "🔄 **Restarting bot...**\n\n"
            "📡 Clearing up all connections..."
        )
        save_state()
        logger.info("🔄 State saved")
        left_count = 0
        failed_count = 0
        try:
            await call_py.leave_call(RECORD_SOURCE)
            left_count += 1
            logger.info(f"Left source: {RECORD_SOURCE}")
        except Exception as e:
            failed_count += 1
            logger.debug(f"Could not leave source: {e}")
        for chat_id in list(forward_chats):
            try:
                await call_py.leave_call(chat_id)
                left_count += 1
                logger.info(f"Left forward chat: {chat_id}")
            except Exception as e:
                failed_count += 1
                logger.debug(f"Could not leave {chat_id}: {e}")
        forward_chats = set()
        is_recording = False
        is_muted = False
        logger.info("🧹 Runtime state cleared")
        for _ss_chat in list(screen_shares):
            try:
                await screenshare_stop(_ss_chat, reason="restart")
            except Exception:
                pass
        stop_success = False
        try:
            await call_py.stop()
            stop_success = True
            logger.info("🛑 PyTgCalls stopped")
        except Exception as e:
            logger.debug(f"PyTgCalls stop error: {e}")
        await asyncio.sleep(2)
        restart_success = False
        try:
            call_py = PyTgCalls(user_app)
            @call_py.on_update(pytg_filters.stream_frame(Direction.INCOMING, Device.MICROPHONE))
            @safe_handler("restart_audio_forwarder")
            async def audio_forwarder_handler(_, update: StreamFrames):
                if update.chat_id != RECORD_SOURCE:
                    return
                async with processing_lock:
                    try:
                        if not update.frames:
                            return
                        frame_length = len(update.frames[0].frame) // 2
                        mixed_acc = np.zeros(frame_length, dtype=np.int32)
                        valid_frames = 0
                        for frame_data in update.frames:
                            try:
                                source_samples = np.frombuffer(frame_data.frame, dtype=np.int16)
                                if len(source_samples) == frame_length:
                                    mixed_acc += source_samples.astype(np.int32)
                                    valid_frames += 1
                            except Exception:
                                continue
                        if valid_frames == 0:
                            return
                        mixed_acc //= valid_frames
                        mixed_output = np.clip(mixed_acc, -32768, 32767).astype(np.int16)
                        processed_output = process_audio_pipeline(mixed_output, audio_config)
                        global_echo_state = getattr(audio_forwarder_handler, 'echo_state', None)
                        if global_echo_state is None:
                            global_echo_state = {}
                            audio_forwarder_handler.echo_state = global_echo_state
                        processed_output = apply_echo_optimized(processed_output, global_echo_state, audio_config)
                        mixed_bytes = processed_output.tobytes()
                        for chat_id in list(forward_chats):
                            try:
                                await call_py.send_frame(chat_id, Device.MICROPHONE, mixed_bytes)
                            except Exception as e:
                                logger.debug(f"Send error to {chat_id}: {e}")
                                if "not found" in str(e).lower() or "invalid" in str(e).lower():
                                    forward_chats.discard(chat_id)
                                    logger.warning(f"Removed {chat_id} from forwarding list")
                    except Exception as e:
                        logger.error(f"Audio handler error: {e}")
            await call_py.start()
            restart_success = True
            logger.info("🔄 PyTgCalls restarted")
        except Exception as e:
            logger.error(f"After restart PyTgCalls failed: {e}")
            restart_success = False
        if restart_success:
            await status_msg.edit_text(
                f"✅ **Bot restarted successfully!**\n\n"
                f"📊 **Cleared:** {left_count} chats\n"
                f"⚠️ **Failed:** {failed_count} chats\n"
                f"📡 **Source:** `{RECORD_SOURCE}`\n"
                f"🔗 **Active Forwards:** {len(forward_chats)}\n"
                f"🔊 **Audio:** {'🔇 Mic off (audio live)' if is_muted else '🔊 Live'}\n"
                f"📊 **Status:** 🟢 Ready\n\n"
                f"💡 **Use `/record` to start again**"
            )
        else:
            await status_msg.edit_text(
                f"⚠️ **Partial restart - check logs!**\n\n"
                f"📊 **Cleared:** {left_count} chats\n"
                f"⚠️ **Failed:** {failed_count} chats\n"
                f"🛑 **PyTgCalls:** {'✅ Stopped' if stop_success else '❌ Failed'}\n"
                f"🔄 **Restart:** {'✅ Success' if restart_success else '❌ Failed'}\n\n"
                f"💡 Manually check the bot status"
            )
        logger.info("✅ Restart completed")
    except Exception as e:
        logger.error(f"Restart error: {e}")
        try:
            await message.reply(
                f"❌ **Restart failed!**\n\n"
                f"⚠️ **Error:** `{str(e)}`\n\n"
                f"💡 Manually restart the bot"
            )
        except Exception:
            logger.error("Could not send error message")

# ==================== LIVE SCREEN SHARE (VC) ====================
# /screenshare  ->  shares a Telegram-VC styled "screen" in every chat the
# userbot was joined to with /join. The frame is rendered once as a PNG and
# looped by ffmpeg as a live video stream (screen/presentation slot), so the
# UI can be updated every second by simply rewriting the PNG.

try:
    from PIL import Image, ImageDraw, ImageFilter, ImageFont, ImageOps
    PIL_AVAILABLE = True
except ImportError:
    PIL_AVAILABLE = False

try:
    from pytgcalls.types.raw import (
        Stream as _SSRawStream,
        VideoStream as _SSRawVideoStream,
        VideoParameters as _SSVideoParameters,
        AudioStream as _SSRawAudioStream,
    )
    from ntgcalls import MediaSource as _SSMediaSource
    SS_RAW_OK = True
except Exception:
    SS_RAW_OK = False

import io
import shlex
import tempfile
from concurrent.futures import ThreadPoolExecutor as _SSThreadPool

SS_WIDTH = int(os.getenv("SS_WIDTH", "1280"))
SS_HEIGHT = int(os.getenv("SS_HEIGHT", "720"))
SS_FPS = max(5, int(os.getenv("SS_FPS", "10")))
SS_MODE = os.getenv("SS_MODE", "screen").strip().lower()   # screen | camera
SS_FAST_START = os.getenv("SS_FAST_START", "1").strip().lower() not in ("0", "false", "no")
SS_LEAVE_ON_STOP = os.getenv("SS_LEAVE_ON_STOP", "0").strip().lower() in ("1", "true", "yes")

# UI refresh: redraw every second, poll participants every N seconds,
# hard-restart the stream every N seconds (0 = never)
SS_RENDER_INTERVAL = max(1, int(os.getenv("SS_RENDER_INTERVAL", "1")))  # unused, kept for env compat
SS_POLL = max(1, int(os.getenv("SS_POLL", "3")))
# screenshare watchdog: itne second me ek baar check - writer/call zinda hai?
SS_WATCHDOG = max(5.0, float(os.getenv("SS_WATCHDOG", "15")))
SS_RESTART = int(os.getenv("SS_RESTART", "180"))
SS_ANIM_FPS = max(1, int(os.getenv("SS_ANIM_FPS", "8")))
SS_REFRESH = SS_RENDER_INTERVAL          # backwards compatible name

SS_DIR = os.getenv("SS_DIR", os.path.join(tempfile.gettempdir(), "classy_screenshare"))
SS_AVATAR_DIR = os.path.join(SS_DIR, "avatars")
try:
    os.makedirs(SS_AVATAR_DIR, exist_ok=True)
except Exception:
    pass

screen_shares = {}                 # chat_id -> info dict
ss_lock = asyncio.Lock()
SS_EXECUTOR = _SSThreadPool(max_workers=1)
SS_WEXEC = _SSThreadPool(max_workers=4)

# ---------------- COLOURS (red + gold) ----------------
SS_C_BG_1 = (26, 8, 12)            # near-black maroon
SS_C_BG_2 = (122, 20, 28)          # crimson
SS_C_BG_3 = (203, 156, 66)         # gold
SS_C_GOLD = (243, 191, 84)
SS_C_GOLD_SOFT = (250, 220, 160)
SS_C_RED = (226, 44, 58)
SS_C_RED_SOFT = (255, 138, 128)
SS_C_TEXT = (255, 250, 245)

# ---------------- AUDIO SPECTRUM (voice reactive UI) ----------------
import math

SS_LEVEL = 0.0                     # smoothed 0..1 loudness
SS_BANDS = [0.0] * 24              # smoothed band energies 0..1
SS_LEVEL_TS = 0.0
_SS_BAND_COUNT = 24


def _ss_audio_feed(pcm_int16):
    """Called from the audio forwarder for every captured frame batch."""
    global SS_LEVEL, SS_LEVEL_TS, SS_BANDS
    try:
        samples = np.frombuffer(pcm_int16, dtype=np.int16)
        if samples.size < 128:
            return
        mono = samples.astype(np.float32) / 32768.0
        rms = float(np.sqrt(np.mean(mono * mono)))
        level = min(1.0, rms * 7.0)

        n = 1024
        seg = mono[:n] if mono.size >= n else np.pad(mono, (0, n - mono.size))
        spec = np.abs(np.fft.rfft(seg * np.hanning(n)))
        # group into log-ish bands
        edges = np.unique(np.geomspace(1, spec.size - 1, _SS_BAND_COUNT + 1).astype(int))
        vals = []
        for i in range(len(edges) - 1):
            chunk = spec[edges[i]:max(edges[i] + 1, edges[i + 1])]
            vals.append(float(np.mean(chunk)) if chunk.size else 0.0)
        if len(vals) < _SS_BAND_COUNT:
            vals += [0.0] * (_SS_BAND_COUNT - len(vals))
        vals = vals[:_SS_BAND_COUNT]
        peak = max(vals) or 1.0
        vals = [min(1.0, (v / peak) * (0.35 + 0.65 * level)) for v in vals]

        bands = SS_BANDS
        for i in range(_SS_BAND_COUNT):
            v = vals[i]
            bands[i] = v if v > bands[i] else bands[i] * 0.80   # fast attack, slow decay
        SS_LEVEL = SS_LEVEL * 0.55 + level * 0.45
        SS_LEVEL_TS = time.time()
    except Exception:
        pass


def _ss_spectrum_snapshot():
    """Level + bands with decay when no audio is arriving."""
    global SS_LEVEL, SS_BANDS
    try:
        if SS_LEVEL_TS and (time.time() - SS_LEVEL_TS) > 0.25:
            SS_LEVEL *= 0.88
            SS_BANDS = [b * 0.90 for b in SS_BANDS]
        return SS_LEVEL, list(SS_BANDS)
    except Exception:
        return 0.0, [0.0] * _SS_BAND_COUNT


# ---------------- THEME + ANIMATION ----------------
SS_COLOR_NAMES = {
    "blue": (18, 40, 120), "skyblue": (58, 170, 235), "navy": (10, 20, 60),
    "purple": (92, 30, 150), "violet": (142, 80, 220), "indigo": (52, 30, 120),
    "yellow": (240, 200, 60), "gold": (203, 156, 66), "orange": (235, 130, 40),
    "red": (200, 30, 40), "crimson": (150, 20, 40), "maroon": (90, 15, 25),
    "pink": (235, 90, 150), "rose": (220, 70, 120), "magenta": (200, 40, 160),
    "green": (40, 160, 90), "mint": (90, 210, 170), "teal": (20, 130, 130),
    "cyan": (40, 190, 210), "lime": (150, 220, 60), "white": (235, 235, 240),
    "silver": (180, 190, 205), "grey": (110, 115, 125), "gray": (110, 115, 125),
    "black": (12, 10, 14), "peach": (245, 170, 120), "lavender": (170, 150, 235),
    "sky": (58, 170, 235), "lightblue": (120, 190, 245), "darkblue": (12, 26, 80),
}
SS_RAINBOW = [(200, 40, 40), (235, 140, 40), (235, 210, 60),
              (60, 180, 90), (40, 170, 220), (110, 60, 200), (200, 60, 160)]
SS_DEFAULT_STOPS = [(26, 8, 12), (122, 20, 28), (203, 156, 66)]
SS_THEME = {"stops": list(SS_DEFAULT_STOPS), "name": "default"}
SS_ANIM = {"speed": 1.0, "bright": 1.0}
SS_THEME_VER = [0]
SS_PEAKS = [0.0] * 64


def _ss_parse_colors(text):
    """'blue+skyblue' / 'yellow+purple+blue' / 'rgb' / '#ff00aa+#101010'."""
    raw = (text or "").strip().lower()
    if not raw:
        return None, None, "empty"
    if raw in ("default", "reset", "off"):
        return list(SS_DEFAULT_STOPS), "default", None
    if raw in ("rgb", "rainbow", "multi"):
        return list(SS_RAINBOW), "rgb", None
    parts = [p.strip() for p in raw.replace(",", "+").split("+") if p.strip()]
    stops = []
    for part in parts:
        if part.startswith("#") and len(part) in (4, 7):
            hx = part[1:]
            if len(hx) == 3:
                hx = "".join(c * 2 for c in hx)
            try:
                stops.append((int(hx[0:2], 16), int(hx[2:4], 16), int(hx[4:6], 16)))
                continue
            except ValueError:
                pass
        if part in SS_COLOR_NAMES:
            stops.append(SS_COLOR_NAMES[part])
        else:
            return None, None, part
    if not stops:
        return None, None, "empty"
    if len(stops) == 1:
        stops = [tuple(int(c * 0.35) for c in stops[0]), stops[0],
                 tuple(min(255, int(c * 1.35)) for c in stops[0])]
    if len(stops) > 6:
        stops = stops[:6]
    return stops, "+".join(parts), None


def _ss_theme_bump():
    SS_THEME_VER[0] += 1
    _SS_BG_CACHE.clear()
    _SS_SWEEP_CACHE.clear()
    _ss_refresh_backgrounds()


# ---------------- FONTS ----------------
_SS_FONT_INDEX = None
_SS_FONT_CACHE = {}
_SS_FONT_DIRS = (
    "/usr/share/fonts", "/usr/local/share/fonts", os.path.expanduser("~/.fonts"),
    os.path.expanduser("~/.local/share/fonts"), "/system/fonts", "/Library/Fonts",
    "/System/Library/Fonts", "C:\\Windows\\Fonts",
    "/data/data/com.termux/files/usr/share/fonts",
)
_SS_FONT_PREF_BOLD = (
    "DejaVuSans-Bold.ttf", "NotoSans-Bold.ttf", "NotoSansDisplay-Bold.ttf",
    "LiberationSans-Bold.ttf", "Roboto-Bold.ttf", "Inter-Bold.ttf",
    "OpenSans-Bold.ttf", "arialbd.ttf", "FreeSansBold.ttf",
)
_SS_FONT_PREF_REG = (
    "DejaVuSans.ttf", "NotoSans-Regular.ttf", "NotoSansDisplay-Regular.ttf",
    "LiberationSans-Regular.ttf", "Roboto-Regular.ttf", "Inter-Regular.ttf",
    "OpenSans-Regular.ttf", "arial.ttf", "FreeSans.ttf",
)

_SS_BG_CACHE = {}
_SS_RING_CACHE = {}
_SS_MIC_CACHE = {}
_SS_DOT_CACHE = {}
_SS_AVATAR_CACHE = {}
_SS_MASK_CACHE = {}
_SS_SWEEP_CACHE = {}


def _ss_font_index():
    global _SS_FONT_INDEX
    if _SS_FONT_INDEX is not None:
        return _SS_FONT_INDEX
    index = {}
    for root_dir in _SS_FONT_DIRS:
        if not os.path.isdir(root_dir):
            continue
        try:
            for root, _dirs, files in os.walk(root_dir):
                if root.count(os.sep) - root_dir.count(os.sep) > 4:
                    continue
                for f in files:
                    if f.lower().endswith((".ttf", ".otf", ".ttc")):
                        index.setdefault(f, os.path.join(root, f))
        except Exception:
            continue
    _SS_FONT_INDEX = index
    return index


def _ss_font(size, bold=False):
    size = int(max(8, size))
    key = (size, bold)
    cached = _SS_FONT_CACHE.get(key)
    if cached is not None:
        return cached
    index = _ss_font_index()
    font = None
    for name in (_SS_FONT_PREF_BOLD if bold else _SS_FONT_PREF_REG):
        path = index.get(name)
        if path:
            try:
                font = ImageFont.truetype(path, size)
                break
            except Exception:
                continue
    if font is None:
        try:
            font = ImageFont.load_default(size=size)
        except Exception:
            font = ImageFont.load_default()
    _SS_FONT_CACHE[key] = font
    return font


def _ss_measure(draw, text, font):
    try:
        box = draw.textbbox((0, 0), text, font=font)
        return box[2] - box[0], box[3] - box[1]
    except Exception:
        return len(str(text)) * font.size // 2, font.size


def _ss_ellipsis(draw, text, font, max_w):
    text = str(text)
    if _ss_measure(draw, text, font)[0] <= max_w:
        return text
    lo, hi = 0, len(text)
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if _ss_measure(draw, text[:mid] + "...", font)[0] <= max_w:
            lo = mid
        else:
            hi = mid - 1
    return (text[:lo] + "...") if lo else "..."


# ---------------- DRAW HELPERS ----------------
def _ss_background(w, h):
    cached = _SS_BG_CACHE.get((w, h, SS_THEME_VER[0]))
    if cached is not None:
        return cached.copy()
    sw, sh = max(2, w // 2), max(2, h // 2)
    ys, xs = np.mgrid[0:sh, 0:sw].astype(np.float32)
    t = (xs / max(1, sw - 1)) * 0.62 + (ys / max(1, sh - 1)) * 0.38

    stops = np.array(SS_THEME["stops"], np.float32)
    n = len(stops)
    if n < 2:
        stops = np.array(SS_DEFAULT_STOPS, np.float32)
        n = len(stops)
    pos = np.clip(t * (n - 1), 0, n - 1)
    idx = np.clip(pos.astype(np.int32), 0, n - 2)
    frac = (pos - idx)[..., None]
    col = stops[idx] + (stops[idx + 1] - stops[idx]) * frac
    base = Image.fromarray(np.clip(col, 0, 255).astype(np.uint8), "RGB").resize(
        (w, h), Image.LANCZOS)

    gw, gh = max(2, w // 3), max(2, h // 3)
    glow = Image.new("RGB", (gw, gh), (0, 0, 0))
    gd = ImageDraw.Draw(glow)

    def _lift(c, k):
        return tuple(min(255, int(v * k)) for v in c)

    c_a = _lift(SS_THEME["stops"][-1], 1.35)
    c_b = _lift(SS_THEME["stops"][0], 1.15)
    c_c = _lift(SS_THEME["stops"][min(1, len(SS_THEME["stops"]) - 1)], 1.1)
    gd.ellipse((int(gw * 0.55), int(-gh * 0.30), int(gw * 1.25), int(gh * 0.60)), fill=c_a)
    gd.ellipse((int(-gw * 0.25), int(gh * 0.55), int(gw * 0.55), int(gh * 1.40)), fill=c_b)
    gd.ellipse((int(gw * 0.15), int(-gh * 0.35), int(gw * 0.85), int(gh * 0.35)), fill=c_c)
    glow = glow.filter(ImageFilter.GaussianBlur(gw // 9)).resize((w, h), Image.LANCZOS)
    base = Image.blend(base, glow, 0.34)

    vig = Image.new("L", (gw, gh), 0)
    ImageDraw.Draw(vig).ellipse(
        (int(-gw * 0.25), int(-gh * 0.30), int(gw * 1.25), int(gh * 1.30)), fill=255
    )
    vig = vig.filter(ImageFilter.GaussianBlur(gw // 6)).resize((w, h), Image.LANCZOS)
    dark = Image.new("RGB", (w, h), tuple(int(c * 0.45) for c in SS_THEME["stops"][0]))
    base = Image.composite(base, dark, vig.point(lambda v: 120 + int(v * 0.53)))
    _SS_BG_CACHE[(w, h, SS_THEME_VER[0])] = base
    return base.copy()


_SS_DIAMOND_CACHE = {}
SS_SILVER = {"light": (252, 253, 255), "mid": (198, 208, 222),
             "dark": (118, 130, 150), "hi": (255, 255, 255)}
SS_GOLD = {"light": (255, 241, 182), "mid": (234, 188, 88),
           "dark": (146, 100, 28), "hi": (255, 252, 220)}


def _ss_diamond_sprite(size, palette):
    """Faceted gem sprite (crystal look)."""
    key = (size, id(palette))
    cached = _SS_DIAMOND_CACHE.get(key)
    if cached is not None:
        return cached
    ss = 4
    s = size * ss
    img = Image.new("RGBA", (s, s), (0, 0, 0, 0))
    d = ImageDraw.Draw(img)
    cx = cy = s / 2.0
    top, right, bottom, left = (cx, 0), (s - 1, cy), (cx, s - 1), (0, cy)
    d.polygon([top, right, (cx, cy)], fill=palette["mid"] + (255,))
    d.polygon([right, bottom, (cx, cy)], fill=palette["dark"] + (255,))
    d.polygon([bottom, left, (cx, cy)], fill=palette["mid"] + (255,))
    d.polygon([left, top, (cx, cy)], fill=palette["light"] + (255,))
    d.line([left, top, right], fill=palette["hi"] + (235,), width=max(1, int(s * 0.045)))
    d.line([bottom, right], fill=palette["dark"] + (200,), width=max(1, int(s * 0.03)))
    out = img.resize((size, size), Image.LANCZOS)
    _SS_DIAMOND_CACHE[key] = out
    return out


def _ss_roundrect_path(x0, y0, x1, y1, r, spacing):
    """Points along a rounded-rectangle outline."""
    pts = []

    def line(ax, ay, bx, by):
        dist = math.hypot(bx - ax, by - ay)
        n = max(1, int(dist / spacing))
        for i in range(n):
            t = i / float(n)
            pts.append((ax + (bx - ax) * t, ay + (by - ay) * t))

    def arc(cx, cy, rad, a0, a1):
        n = max(1, int(abs(a1 - a0) * rad / spacing))
        for i in range(n):
            a = a0 + (a1 - a0) * i / float(n)
            pts.append((cx + math.cos(a) * rad, cy + math.sin(a) * rad))

    arc(x0 + r, y0 + r, r, math.pi, 1.5 * math.pi)
    line(x0 + r, y0, x1 - r, y0)
    arc(x1 - r, y0 + r, r, 1.5 * math.pi, 2 * math.pi)
    line(x1, y0 + r, x1, y1 - r)
    arc(x1 - r, y1 - r, r, 0, 0.5 * math.pi)
    line(x1 - r, y1, x0 + r, y1)
    arc(x0 + r, y1 - r, r, 0.5 * math.pi, math.pi)
    line(x0, y1 - r, x0, y0 + r)
    return pts


_SS_CRYSTAL_CACHE = {}


def _ss_crystal_border_layer(w, h, radius, palette, width=5, facet=38, sparkle=True):
    """Continuous faceted (crystal) line border, drawn at 2x for clean edges."""
    ckey = (w, h, radius, id(palette), width, facet, sparkle)
    cached = _SS_CRYSTAL_CACHE.get(ckey)
    if cached is not None:
        return cached
    ss = 2
    W, H = w * ss, h * ss
    layer = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    d = ImageDraw.Draw(layer)
    r = radius * ss
    pts = _ss_roundrect_path(0, 0, W - 1, H - 1, r, max(3, int(facet * ss / 6)))
    n = len(pts)
    if n < 8:
        return layer.resize((w, h), Image.LANCZOS)

    total = 0.0
    dists = [0.0]
    for i in range(n):
        ax, ay = pts[i]
        bx, by = pts[(i + 1) % n]
        total += math.hypot(bx - ax, by - ay)
        dists.append(total)

    light = palette["light"]
    mid = palette["mid"]
    dark = palette["dark"]
    facet_len = max(10.0, facet * ss)

    def lerp(c1, c2, t):
        return (int(c1[0] + (c2[0] - c1[0]) * t),
                int(c1[1] + (c2[1] - c1[1]) * t),
                int(c1[2] + (c2[2] - c1[2]) * t))

    lw = max(3, int(width * ss))

    # soft outer glow so the crystal edge pops
    glow = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    gd = ImageDraw.Draw(glow)
    for i in range(n):
        ax, ay = pts[i]
        bx, by = pts[(i + 1) % n]
        gd.line([(ax, ay), (bx, by)], fill=mid + (70,), width=lw * 3)
    layer.alpha_composite(glow.filter(ImageFilter.GaussianBlur(int(4 * ss))))

    for i in range(n):
        ax, ay = pts[i]
        bx, by = pts[(i + 1) % n]
        pos = dists[i] / facet_len
        seg = int(pos)
        t = pos - seg
        # alternate bevel direction so it reads like cut crystal facets
        if seg % 2 == 0:
            col = lerp(dark, light, t)
        else:
            col = lerp(light, dark, t)
        d.line([(ax, ay), (bx, by)], fill=col + (255,), width=lw)
        # bright bevel edge on top of the stroke
        d.line([(ax, ay), (bx, by)], fill=light + (120,), width=max(1, lw // 3))

    # outer highlight + inner shadow = bevel
    d.rounded_rectangle((1, 1, W - 2, H - 2), radius=r, outline=light + (210,), width=max(1, ss))
    d.rounded_rectangle((lw, lw, W - 1 - lw, H - 1 - lw), radius=max(2, r - lw),
                        outline=dark + (170,), width=max(1, ss))

    if sparkle:
        step = max(14, int(facet * ss))
        g = _ss_diamond_sprite(int(11 * ss), palette)
        for i in range(0, n, step):
            x, y = pts[i]
            layer.alpha_composite(g, (int(x) - g.size[0] // 2, int(y) - g.size[1] // 2))

    out = layer.resize((w, h), Image.LANCZOS)
    _SS_CRYSTAL_CACHE[ckey] = out
    return out


def _ss_border_diamonds(img, x0, y0, x1, y1, radius, spacing, size, palette):
    """Kept for compatibility - now draws the continuous crystal line."""
    layer = _ss_crystal_border_layer(x1 - x0, y1 - y0, radius, palette, width=4)
    img.alpha_composite(layer, (x0, y0))


def _ss_diamond_ring(img, cx, cy, radius, count, size, palette):
    sprite = _ss_diamond_sprite(size, palette)
    half = size // 2
    for i in range(count):
        a = 2 * math.pi * i / count
        img.alpha_composite(sprite, (int(cx + math.cos(a) * radius) - half,
                                     int(cy + math.sin(a) * radius) - half))


def _ss_glass(w, h, radius, fill=(255, 240, 220, 18), outline=(255, 205, 130, 60)):
    layer = Image.new("RGBA", (w, h), (0, 0, 0, 0))
    ImageDraw.Draw(layer).rounded_rectangle(
        (0, 0, w - 1, h - 1), radius=radius, fill=fill, outline=outline, width=2
    )
    return layer


def _ss_avatar(src, size):
    """Round avatar (RGBA) from path / bytes / PIL image."""
    key = None
    if isinstance(src, str):
        try:
            key = (src, os.path.getmtime(src))
        except Exception:
            key = None
    if key is not None:
        im = _SS_AVATAR_CACHE.get(key)
        if im is None:
            try:
                im = Image.open(src).convert("RGB")
            except Exception:
                im = None
            _SS_AVATAR_CACHE[key] = im
    elif isinstance(src, bytes):
        try:
            im = Image.open(io.BytesIO(src)).convert("RGB")
        except Exception:
            im = None
    elif isinstance(src, Image.Image):
        im = src.convert("RGB")
    else:
        im = None
    if im is None:
        im = Image.new("RGB", (size, size), (120, 90, 90))

    mask = _SS_MASK_CACHE.get(size)
    if mask is None:
        mask = Image.new("L", (size * 4, size * 4), 0)
        ImageDraw.Draw(mask).ellipse((0, 0, size * 4 - 1, size * 4 - 1), fill=255)
        mask = mask.resize((size, size), Image.LANCZOS)
        _SS_MASK_CACHE[size] = mask
    fitted = ImageOps.fit(im, (size, size), Image.LANCZOS, centering=(0.5, 0.42))
    out = Image.new("RGBA", (size, size), (0, 0, 0, 0))
    out.paste(fitted, (0, 0), mask)
    return out


def _ss_letter_avatar(size, c1=(150, 24, 32), c2=(210, 165, 80)):
    im = Image.new("RGB", (size, size), c1)
    d = ImageDraw.Draw(im)
    for y in range(size):
        f = y / max(1, size - 1)
        d.line((0, y, size, y), fill=tuple(int(c1[i] + (c2[i] - c1[i]) * f) for i in range(3)))
    return im


def _ss_ring(size, width, c_from=SS_C_RED, c_to=SS_C_GOLD, steps=96):
    key = (size, width)
    cached = _SS_RING_CACHE.get(key)
    if cached is not None:
        return cached
    ss = 3
    big = Image.new("RGBA", (size * ss, size * ss), (0, 0, 0, 0))
    d = ImageDraw.Draw(big)
    box = (0, 0, size * ss - 1, size * ss - 1)
    for i in range(steps):
        t = i / steps
        k = 1 - abs(2 * t - 1)
        col = tuple(int(c_from[j] + (c_to[j] - c_from[j]) * k) for j in range(3))
        d.arc(box, start=i * (360 / steps), end=(i + 1) * (360 / steps) + 1.2,
              fill=col + (255,), width=int(width * ss))
    out = big.resize((size, size), Image.LANCZOS)
    _SS_RING_CACHE[key] = out
    return out


def _ss_mic_icon(size, muted=True, color=None):
    if color is None:
        color = SS_C_RED_SOFT if muted else (232, 205, 150)
    key = (size, muted, color)
    cached = _SS_MIC_CACHE.get(key)
    if cached is not None:
        return cached
    ss = 3
    s = size * ss
    icon = Image.new("RGBA", (s, s), (0, 0, 0, 0))
    d = ImageDraw.Draw(icon)
    cw = max(2, int(s * 0.30))
    x0 = (s - cw) // 2
    d.rounded_rectangle((x0, int(s * 0.10), x0 + cw, int(s * 0.56)), radius=cw // 2, fill=color + (255,))
    d.arc((int(s * 0.22), int(s * 0.30), int(s * 0.78), int(s * 0.74)),
          start=0, end=180, fill=color + (255,), width=max(2, int(s * 0.075)))
    d.line((s // 2, int(s * 0.74), s // 2, int(s * 0.88)),
           fill=color + (255,), width=max(2, int(s * 0.075)))
    if muted:
        d.line((int(s * 0.16), int(s * 0.14), int(s * 0.86), int(s * 0.90)),
               fill=(255, 72, 88, 255), width=max(3, int(s * 0.10)))
    out = icon.resize((size, size), Image.LANCZOS)
    _SS_MIC_CACHE[key] = out
    return out


def _ss_live_dot(size, color=SS_C_RED):
    cached = _SS_DOT_CACHE.get(size)
    if cached is not None:
        return cached
    ss = 4
    im = Image.new("RGBA", (size * ss, size * ss), (0, 0, 0, 0))
    ImageDraw.Draw(im).ellipse((0, 0, size * ss - 1, size * ss - 1), fill=color + (255,))
    out = im.resize((size, size), Image.LANCZOS)
    _SS_DOT_CACHE[size] = out
    return out


# ---------------- IMAGE: STATIC BASE ----------------
def _ss_compose_base(title, self_name, self_avatar, participants, w=1280, h=720,
                     muted=False, ui_only=False):
    """Everything that does not change every second (timer text and bars are
    drawn on top by _ss_compose_tick). ui_only=True gives a transparent UI
    layer that is composited over a live video background."""
    participants = participants or []
    s = h / 720.0
    if ui_only:
        img = Image.new("RGBA", (w, h), (0, 0, 0, 0))
    else:
        img = _ss_backdrop(w, h).convert("RGBA")

    pad = int(20 * s)
    gap = int(12 * s)
    side_w = int(360 * s)
    main_w = w - pad * 2 - gap - side_w
    main_h = h - pad * 2
    main_x, main_y = pad, pad
    side_x = main_x + main_w + gap
    radius = int(28 * s)

    custom_bg = bool(ui_only or SS_BG.get("image"))
    img.alpha_composite(_ss_glass(main_w, main_h, radius, (255, 255, 255, 16)), (main_x, main_y))
    img.alpha_composite(
        _ss_glass(side_w, main_h, radius, (235, 240, 250, 30), (210, 222, 240, 70)),
        (side_x, main_y))
    # golden crystal line border on the dp panel, silver one on the list panel
    img.alpha_composite(_ss_crystal_border_layer(main_w, main_h, radius, SS_GOLD, width=5),
                        (main_x, main_y))
    img.alpha_composite(_ss_crystal_border_layer(side_w, main_h, radius, SS_SILVER, width=5),
                        (side_x, main_y))

    ov = Image.new("RGBA", (w, h), (0, 0, 0, 0))
    d = ImageDraw.Draw(ov)

    # ---- top bar ----
    f_title = _ss_font(26 * s, bold=True)
    f_small = _ss_font(18 * s, bold=True)
    pill_h = int(34 * s)
    pill_y = main_y + int(26 * s)
    pill_x = main_x + int(26 * s)
    d.rounded_rectangle((pill_x, pill_y, pill_x + int(96 * s), pill_y + pill_h),
                        radius=pill_h // 2, fill=SS_C_GOLD + (245,))
    img.alpha_composite(_ss_live_dot(int(10 * s)),
                        (pill_x + int(16 * s), pill_y + pill_h // 2 - int(5 * s)))
    d.text((pill_x + int(34 * s), pill_y + pill_h // 2), "LIVE", font=f_small,
           fill=(60, 18, 10, 255), anchor="lm")
    t_title = _ss_ellipsis(d, title or "Voice Chat", f_title, main_w - int(360 * s))
    if custom_bg:
        d.text((pill_x + int(113 * s), pill_y + pill_h // 2 + int(1 * s)), t_title, font=f_title,
               fill=(0, 0, 0, 80), anchor="lm")
    d.text((pill_x + int(112 * s), pill_y + pill_h // 2), t_title, font=f_title,
           fill=SS_C_TEXT + (245,), anchor="lm")

    # timer pill (static shell, text is drawn per tick)
    f_timer = _ss_font(20 * s, bold=True)
    tw = _ss_measure(d, "00:00:00", f_timer)[0]
    tpx1 = main_x + main_w - int(26 * s)
    tpx0 = tpx1 - tw - int(34 * s)
    d.rounded_rectangle((tpx0, pill_y, tpx1, pill_y + pill_h), radius=pill_h // 2,
                        fill=(30, 6, 8, 150), outline=SS_C_GOLD + (110,), width=2)

    # ---- centre avatar ----
    cx = main_x + main_w // 2
    cy = main_y + int(main_h * 0.43)
    dsize = int(min(main_w, main_h) * 0.55)

    glow = Image.new("RGBA", (w, h), (0, 0, 0, 0))
    ImageDraw.Draw(glow).ellipse(
        (cx - dsize // 2 - int(40 * s), cy - dsize // 2 - int(40 * s),
         cx + dsize // 2 + int(40 * s), cy + dsize // 2 + int(40 * s)),
        fill=(255, 176, 84, 125))
    img.alpha_composite(glow.filter(ImageFilter.GaussianBlur(int(38 * s))))

    ring_w = int(6 * s)
    ring_size = dsize + ring_w * 4
    img.alpha_composite(_ss_ring(ring_size, ring_w), (cx - ring_size // 2, cy - ring_size // 2))

    base_av = self_avatar if self_avatar else _ss_letter_avatar(dsize)
    img.alpha_composite(_ss_avatar(base_av, dsize), (cx - dsize // 2, cy - dsize // 2))

    f_name = _ss_font(40 * s, bold=True)
    f_sub = _ss_font(23 * s)
    name = _ss_ellipsis(d, self_name or "Userbot", f_name, main_w - int(120 * s))
    if custom_bg:
        d.text((cx + int(1 * s), cy + dsize // 2 + int(49 * s)), name, font=f_name,
               fill=(0, 0, 0, 70), anchor="mm")
    d.text((cx, cy + dsize // 2 + int(48 * s)), name, font=f_name,
           fill=SS_C_TEXT + (252,), anchor="mm")

    sub_txt = "Sharing screen  |  mic off" if muted else "Sharing screen"
    sub_w = _ss_measure(d, sub_txt, f_sub)[0] + int(52 * s)
    sub_h = int(38 * s)
    sub_y = cy + dsize // 2 + int(88 * s)
    d.rounded_rectangle((cx - sub_w // 2, sub_y - sub_h // 2, cx + sub_w // 2, sub_y + sub_h // 2),
                        radius=sub_h // 2, fill=(255, 190, 90, 65),
                        outline=SS_C_GOLD_SOFT + (110,), width=2)
    d.text((cx, sub_y), sub_txt, font=f_sub, fill=(255, 244, 226, 250), anchor="mm")

    # ---- participants panel ----
    f_head = _ss_font(17 * s, bold=True)
    f_pname = _ss_font(23 * s, bold=True)
    f_count = _ss_font(16 * s, bold=True)
    head_y = main_y + int(46 * s)
    d.text((side_x + int(26 * s), head_y), "PARTICIPANTS", font=f_head,
           fill=(255, 214, 170, 165), anchor="lm")
    ctext = str(len(participants))
    cw_ = _ss_measure(d, ctext, f_count)[0] + int(20 * s)
    cb_x1 = side_x + side_w - int(24 * s)
    d.rounded_rectangle((cb_x1 - cw_, head_y - int(12 * s), cb_x1, head_y + int(12 * s)),
                        radius=int(12 * s), fill=(255, 200, 120, 60))
    d.text((cb_x1 - cw_ // 2, head_y), ctext, font=f_count,
           fill=(255, 236, 205, 230), anchor="mm")

    row_h = int(76 * s)
    av_s = int(52 * s)
    list_top = head_y + int(40 * s)
    avail = (main_y + main_h - int(18 * s)) - list_top
    max_rows = max(1, avail // row_h)
    shown = participants[:max_rows]
    extra = len(participants) - len(shown)
    if extra > 0:
        shown = shown[:max_rows - 1]

    ry = list_top
    for p in shown:
        pname = str(p.get("name") or "User")
        muted = bool(p.get("muted"))
        av_src = p.get("avatar")
        av_img = _ss_avatar(av_src, av_s) if av_src else _ss_avatar(_ss_letter_avatar(av_s), av_s)
        img.alpha_composite(av_img, (side_x + int(24 * s), ry))
        nm = _ss_ellipsis(d, pname, f_pname, side_w - av_s - int(96 * s))
        d.text((side_x + int(24 * s) + av_s + int(16 * s), ry + av_s // 2 - int(9 * s)),
               nm, font=f_pname, fill=SS_C_TEXT + (242,), anchor="lm")
        mic = _ss_mic_icon(int(26 * s), muted=muted)
        img.alpha_composite(mic, (side_x + side_w - int(44 * s), ry + av_s // 2 - int(13 * s)))
        ry += row_h

    if extra > 0:
        d.text((side_x + int(24 * s) + av_s // 2, ry + av_s // 2), "+%d more" % extra,
               font=_ss_font(21 * s, bold=True), fill=(255, 226, 190, 180), anchor="mm")

    out = Image.alpha_composite(img, ov)
    return out if ui_only else out.convert("RGB")


# ---------------- IMAGE: PER-SECOND TICK ----------------
def _ss_sweep_sprite(size=560):
    """Soft highlight that drifts over the background (brightness aware)."""
    bright = max(0.0, float(SS_ANIM.get("bright", 1.0)))
    ckey = (size, round(bright, 2))
    cached = _SS_SWEEP_CACHE.get(ckey)
    if cached is not None:
        return cached
    mask = Image.new("L", (size, size), 0)
    inset = int(size * 0.18)
    ImageDraw.Draw(mask).ellipse((inset, inset, size - 1 - inset, size - 1 - inset), fill=255)
    mask = mask.filter(ImageFilter.GaussianBlur(size // 8))
    mask = mask.point(lambda v: int(min(255, v * 0.13 * bright)))
    tint = SS_THEME["stops"][-1]
    tint = tuple(min(255, int(c * 1.15) + 30) for c in tint)
    sprite = Image.new("RGBA", (size, size), tint + (0,))
    sprite.putalpha(mask)
    _SS_SWEEP_CACHE[ckey] = sprite
    return sprite


def _ss_dim(col, v):
    k = 0.35 + 0.65 * max(0.0, min(1.0, v))
    return (int(col[0] * k), int(col[1] * k), int(col[2] * k))


def _ss_compose_tick(base, elapsed_text, phase=0, w=1280, h=720,
                     level=0.0, bands=None, muted=False, t=None, ui_only=False):
    """Per-frame redraw: drifting background light, timer, avatar spectrum
    rings and the voice-reactive border spectrum."""
    s = h / 720.0
    bands = bands or []
    nb = len(bands) or 1
    t = time.time() if t is None else t
    if ui_only:
        bg = _ss_video_snapshot()
        img = (bg.copy() if bg is not None else _ss_backdrop(w, h))
        img.paste(base, (0, 0), base)
    else:
        img = base.copy()

    # ---- drifting background light (subtle animation) ----
    sprite = _ss_sweep_sprite()
    size = sprite.size[0]
    spd = max(0.0, float(SS_ANIM.get("speed", 1.0)))
    px = int((0.5 + 0.40 * math.sin(t * 0.23 * spd)) * w) - size // 2
    py = int((0.5 + 0.34 * math.cos(t * 0.19 * spd)) * h) - size // 2
    img.paste(sprite, (px, py), sprite)

    d = ImageDraw.Draw(img)

    # ---- border spectrum: smooth bars with a touch of randomness ----
    amp = int(18 * s)
    n_bars = 96
    step_x = w / float(n_bars)
    bw = max(2, int(step_x * 0.62))

    def _band_at(pos):
        t = pos * (nb - 1)
        i0 = int(t)
        i1 = min(nb - 1, i0 + 1)
        f = t - i0
        return bands[i0] * (1 - f) + bands[i1] * f

    def _noise(i):
        return (math.sin(i * 12.9898 + t * 1.7) * 43758.5453) % 1.0

    for i in range(n_bars):
        v = _band_at(i / float(max(1, n_bars - 1)))
        v = max(0.0, min(1.0, v * (0.75 + 0.45 * _noise(i))))
        hh = max(2, int(amp * (0.12 + 0.88 * v)))
        x0 = int(i * step_x)
        mixv = i / float(max(1, n_bars - 1))
        base_c = tuple(int(SS_C_GOLD[k] + (SS_C_RED_SOFT[k] - SS_C_GOLD[k]) * mixv) for k in range(3))
        col = _ss_dim(base_c, 0.55 + 0.45 * v)
        d.rectangle((x0, 0, x0 + bw, hh), fill=col)
        d.rectangle((x0, h - hh, x0 + bw, h), fill=col)

    n_bars_y = 52
    step_y = h / float(n_bars_y)
    bh = max(2, int(step_y * 0.55))
    for i in range(n_bars_y):
        v = _band_at(i / float(max(1, n_bars_y - 1)))
        v = max(0.0, min(1.0, v * (0.75 + 0.45 * _noise(i + 500))))
        hh = max(2, int(amp * (0.12 + 0.88 * v)))
        y0 = int(i * step_y)
        mixv = i / float(max(1, n_bars_y - 1))
        base_c = tuple(int(SS_C_RED_SOFT[k] + (SS_C_GOLD[k] - SS_C_RED_SOFT[k]) * mixv) for k in range(3))
        col = _ss_dim(base_c, 0.55 + 0.45 * v)
        d.rectangle((0, y0, hh, y0 + bh), fill=col)
        d.rectangle((w - hh, y0, w, y0 + bh), fill=col)

    # faint static frame
    edge = int(20 * s)
    d.rectangle((0, 0, w - 1, h - 1), outline=_ss_dim(SS_C_GOLD, 0.30), width=max(1, int(1.5 * s)))

    # ---- timer text ----
    f_timer = _ss_font(20 * s, bold=True)
    pad = int(20 * s)
    gap = int(12 * s)
    side_w = int(360 * s)
    main_w = w - pad * 2 - gap - side_w
    main_x, main_y = pad, pad
    main_h = h - pad * 2
    pill_h = int(34 * s)
    pill_y = main_y + int(26 * s)
    tw_max = _ss_measure(d, "00:00:00", f_timer)[0]
    tpx1 = main_x + main_w - int(26 * s)
    tpx0 = tpx1 - tw_max - int(34 * s)
    d.text(((tpx0 + tpx1) // 2, pill_y + pill_h // 2), elapsed_text, font=f_timer,
           fill=(255, 232, 190), anchor="mm")

    # ---- spectrum rings around the big avatar ----
    cx = main_x + main_w // 2
    cy = main_y + int(main_h * 0.43)
    dsize = int(min(main_w, main_h) * 0.55)
    ring_w = int(6 * s)
    ring_size = dsize + ring_w * 4
    base_r = ring_size // 2 + int(5 * s)
    n_seg = 56
    reach = int(34 * s)
    step_deg = 360.0 / n_seg
    r0 = base_r
    lw = max(3, int(5 * s))
    for i in range(n_seg):
        v = bands[i % nb] if bands else 0.0
        nxt = bands[(i + 1) % nb] if bands else 0.0
        v = max(0.0, min(1.0, v * 0.70 + nxt * 0.30))
        ang = math.radians(i * step_deg - 90)
        ca, sa = math.cos(ang), math.sin(ang)
        r_out = r0 + int(reach * (0.05 + 0.95 * (v ** 1.2)))
        mixv = abs(math.sin(math.pi * i / n_seg))
        col = tuple(int(SS_C_GOLD[k] + (SS_C_RED_SOFT[k] - SS_C_GOLD[k]) * mixv) for k in range(3))
        col = _ss_dim(col, 0.45 + 0.55 * v)
        d.line((cx + ca * r0, cy + sa * r0, cx + ca * r_out, cy + sa * r_out),
               fill=col, width=lw)
        # peak-hold dot (DJ style)
        peak = SS_PEAKS[i] = max(v, SS_PEAKS[i % len(SS_PEAKS)] * 0.955)
        if peak > 0.12:
            rp = r0 + int(reach * (0.05 + 0.95 * (peak ** 1.2))) + max(2, int(2 * s))
            pr = max(2, int(2.4 * s))
            d.ellipse((cx + ca * rp - pr, cy + sa * rp - pr,
                       cx + ca * rp + pr, cy + sa * rp + pr),
                      fill=_ss_dim(SS_C_GOLD_SOFT, 0.95))

    # soft halo pulse with loudness (very light)
    if level > 0.03:
        halo = int((14 + 26 * min(1.0, level)) * s)
        d.ellipse((cx - base_r - halo, cy - base_r - halo,
                   cx + base_r + halo, cy + base_r + halo),
                  outline=_ss_dim(SS_C_GOLD, 0.30 + 0.5 * min(1.0, level)),
                  width=max(1, int(2 * s)))

    # muted badge
    if muted:
        f_mut = _ss_font(19 * s, bold=True)
        txt = "MIC OFF"
        tw = _ss_measure(d, txt, f_mut)[0] + int(30 * s)
        th = int(30 * s)
        my = pill_y
        mx1 = tpx0 - int(12 * s)
        d.rounded_rectangle((mx1 - tw, my, mx1, my + th), radius=th // 2,
                            fill=(70, 8, 12), outline=_ss_dim(SS_C_RED, 0.9), width=2)
        d.text((mx1 - tw // 2, my + th // 2), txt, font=f_mut, fill=(255, 170, 170), anchor="mm")

    return img


def _ss_encode(img):
    buf = io.BytesIO()
    img.save(buf, "JPEG", quality=90)
    return buf.getvalue()


def _ss_save_file(img, path):
    tmp_path = path + ".tmp"
    img.save(tmp_path, "PNG", compress_level=1)
    os.replace(tmp_path, path)
    return path


# ---------------- CUSTOM BACKGROUND (image / video) ----------------
SS_BG = {"image": None, "video": None}
SS_BG_FILE = os.path.join(SS_DIR, "bg.json")
_SS_BG_IMG_CACHE = {}
_SS_VIDEO = {"task": None, "frame": None}


def _ss_save_bg():
    try:
        with open(SS_BG_FILE, "w") as f:
            json.dump({
                "image": SS_BG.get("image"),
                "video": SS_BG.get("video"),
                "theme": SS_THEME.get("name"),
                "stops": [list(c) for c in SS_THEME.get("stops", [])],
                "speed": SS_ANIM.get("speed", 1.0),
                "bright": SS_ANIM.get("bright", 1.0),
            }, f)
    except Exception as e:
        logger.debug("bg save failed: %s", e)


def _ss_load_bg():
    try:
        with open(SS_BG_FILE) as f:
            data = json.load(f) or {}
        img = data.get("image")
        vid = data.get("video")
        SS_BG["image"] = img if img and os.path.exists(img) else None
        SS_BG["video"] = vid if vid and os.path.exists(vid) else None
        stops = data.get("stops")
        if isinstance(stops, list) and len(stops) >= 2:
            SS_THEME["stops"] = [tuple(int(c) for c in s) for s in stops][:6]
            SS_THEME["name"] = data.get("theme") or "custom"
            SS_THEME_VER[0] += 1
        try:
            SS_ANIM["speed"] = float(data.get("speed", 1.0))
            SS_ANIM["bright"] = float(data.get("bright", 1.0))
        except Exception:
            pass
        return SS_BG
    except Exception:
        return SS_BG


def _ss_backdrop_image(path, w, h):
    key = (path, w, h)
    cached = _SS_BG_IMG_CACHE.get(key)
    if cached is not None:
        return cached
    try:
        im = Image.open(path).convert("RGB")
        im = ImageOps.fit(im, (w, h), Image.LANCZOS, centering=(0.5, 0.5))
    except Exception:
        im = _ss_background(w, h)
    _SS_BG_IMG_CACHE[key] = im
    return im


def _ss_backdrop(w, h):
    """Default gradient, or the custom image when one is set."""
    if SS_BG.get("image"):
        return _ss_backdrop_image(SS_BG["image"], w, h)
    return _ss_background(w, h)


def _ss_video_snapshot():
    frame = _SS_VIDEO.get("frame")
    return frame


async def _ss_stop_video():
    task = _SS_VIDEO.get("task")
    _SS_VIDEO["task"] = None
    _SS_VIDEO["frame"] = None
    if task:
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, Exception):
            pass


async def _ss_video_reader(path):
    """Loops the custom video and keeps the newest frame ready for rendering."""
    w = max(320, SS_WIDTH // 2)
    h = max(180, SS_HEIGHT // 2)
    interval = 1.0 / max(1, SS_ANIM_FPS)
    while SS_BG.get("video") == path:
        proc = None
        try:
            proc = await asyncio.create_subprocess_exec(
                "ffmpeg", "-stream_loop", "-1", "-i", path, "-an",
                "-vf", "scale=%d:%d:force_original_aspect_ratio=increase,crop=%d:%d" % (w, h, w, h),
                "-f", "rawvideo", "-pix_fmt", "rgb24", "pipe:1",
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
            )
            size = w * h * 3
            while SS_BG.get("video") == path:
                t0 = time.time()
                try:
                    buf = await proc.stdout.readexactly(size)
                except (asyncio.IncompleteReadError, ValueError):
                    break
                frame = Image.frombytes("RGB", (w, h), buf).resize(
                    (SS_WIDTH, SS_HEIGHT), Image.BILINEAR)
                _SS_VIDEO["frame"] = frame
                await asyncio.sleep(max(0.0, interval - (time.time() - t0)))
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.debug("bg video error: %s", e)
        finally:
            if proc is not None:
                try:
                    proc.kill()
                except Exception:
                    pass
        await asyncio.sleep(0.4)


async def _ss_start_video(path):
    await _ss_stop_video()
    SS_BG["video"] = path
    SS_BG["image"] = None
    _ss_save_bg()
    _SS_VIDEO["task"] = spawn(_ss_video_reader(path), "bg-video")
    for info in screen_shares.values():
        info["base_key"] = None


def _ss_refresh_backgrounds():
    for info in screen_shares.values():
        info["base_key"] = None


# ---------------- DATA HELPERS ----------------
def _ss_fmt_time(seconds):
    seconds = int(max(0, seconds))
    h, rem = divmod(seconds, 3600)
    m, sec = divmod(rem, 60)
    return "%d:%02d:%02d" % (h, m, sec) if h else "%02d:%02d" % (m, sec)


def _ss_name(user):
    if user is None:
        return "User"
    first = getattr(user, "first_name", None) or ""
    last = getattr(user, "last_name", None) or ""
    name = ("%s %s" % (first, last)).strip()
    return name or (getattr(user, "username", None) or "User")


async def _ss_download_avatar(client, user_id):
    path = os.path.join(SS_AVATAR_DIR, "%s.jpg" % user_id)
    try:
        if os.path.exists(path) and (time.time() - os.path.getmtime(path)) < 6 * 3600:
            return path
    except Exception:
        pass
    try:
        async for photo in client.get_chat_photos(user_id, limit=1):
            data = await client.download_media(photo.file_id, in_memory=True)
            if data is None:
                return None
            raw = data.getvalue() if hasattr(data, "getvalue") else bytes(data)
            with open(path, "wb") as f:
                f.write(raw)
            _SS_AVATAR_CACHE.pop(path, None)
            return path
    except Exception as e:
        logger.debug("avatar fetch failed for %s: %s", user_id, e)
    return None


async def _ss_fetch_participants(chat_id, me=None):
    """VC participants (fallback: chat members) with names + cached avatars."""
    muted_map = {}
    ids = []
    try:
        plist = await call_py.get_participants(chat_id)
    except Exception:
        plist = None
    if plist:
        for p in plist:
            uid = getattr(p, "user_id", None)
            if uid and uid > 0:
                ids.append(uid)
                muted_map[uid] = bool(getattr(p, "muted", True))
    if not ids:
        try:
            async for member in user_app.get_chat_members(chat_id, limit=12):
                u = getattr(member, "user", None) or member
                uid = getattr(u, "id", None)
                if uid and uid > 0:
                    ids.append(uid)
                    muted_map.setdefault(uid, True)
        except Exception as e:
            logger.debug("member fallback failed: %s", e)

    my_id = getattr(me, "id", None)
    if my_id:
        ids = [my_id] + [i for i in ids if i != my_id]
    seen = set()
    ids = [i for i in ids if not (i in seen or seen.add(i))][:10]

    users = {}
    if ids:
        try:
            fetched = await user_app.get_users(ids)
            if not isinstance(fetched, (list, tuple)):
                fetched = [fetched]
            for u in fetched:
                users[getattr(u, "id", None)] = u
        except Exception:
            for uid in ids:
                try:
                    users[uid] = await user_app.get_users(uid)
                except Exception:
                    continue

    avatars = await asyncio.gather(
        *[_ss_download_avatar(user_app, uid) for uid in ids], return_exceptions=True
    )
    rows = []
    for uid, av in zip(ids, avatars):
        rows.append({
            "name": _ss_name(users.get(uid)),
            "avatar": av if isinstance(av, str) else None,
            "muted": muted_map.get(uid, True) if uid != my_id else False,
        })
    return rows


def _ss_compress_tick_guard(*args, **kwargs):
    """_ss_compose_tick ka safety wrapper - render fail ho to None."""
    try:
        return _ss_compose_tick(*args, **kwargs)
    except Exception as e:
        logger.debug("frame render failed: %s", e)
        return None


# ---------------- STREAM ----------------
def _ss_fifo_path(chat_id):
    return os.path.join(SS_DIR, "ss_%s.fifo" % abs(int(chat_id)))


def _ss_build_cmd(source_path, live=True):
    reader = "-f image2pipe -framerate %d" % SS_FPS if live else "-loop 1 -framerate %d" % SS_FPS
    return (
        "ffmpeg %s -i %s -v quiet -f rawvideo -r %d "
        "-pix_fmt yuv420p -vf scale=%d:%d pipe:1"
        % (reader, shlex.quote(source_path), SS_FPS, SS_WIDTH, SS_HEIGHT)
    )


async def _ss_play(chat_id, info):
    """Screen (or camera) video + the external microphone, so forwarded voice
    keeps flowing exactly like it does without screen share."""
    mode = info.get("mode", SS_MODE)
    cmd = _ss_build_cmd(info.get("source"), info.get("live", True))
    try:
        params = _SSVideoParameters(SS_WIDTH, SS_HEIGHT, SS_FPS, adjust_by_height=False)
    except Exception:
        params = None

    async def _apply(slot):
        if SS_RAW_OK and params is not None:
            video = _SSRawVideoStream(_SSMediaSource.SHELL, cmd, params)
            mic = _SSRawAudioStream(_SSMediaSource.EXTERNAL, "", AUDIO_PARAMETERS)
            if slot == "screen":
                stream = _SSRawStream(microphone=mic, screen=video)
            else:
                stream = _SSRawStream(microphone=mic, camera=video)
        elif params is not None:
            stream = MediaStream(
                info.get("source"),
                audio_path=ExternalMedia.AUDIO,
                video_parameters=params,
            )
        else:
            stream = MediaStream(
                info.get("source"),
                audio_flags=MediaStream.Flags.IGNORE,
                video_flags=MediaStream.Flags.REQUIRED,
            )
        await call_py.play(chat_id, stream)

    try:
        await _apply("screen" if mode == "screen" else "camera")
        return True, None
    except NoActiveGroupCall:
        return False, "No active voice chat in this group"
    except Exception as e:
        first_err = str(e)
        logger.warning("screenshare %s mode failed: %s", mode, first_err)
        if mode == "screen":
            try:
                await _apply("camera")
                info["mode"] = "camera"
                return True, None
            except NoActiveGroupCall:
                return False, "No active voice chat in this group"
            except Exception as e2:
                return False, "%s / %s" % (first_err, e2)
        return False, first_err


async def _ss_live_loop(chat_id, info):
    """One loop per chat: re-render the animated frame, push it into the live
    pipe at SS_FPS and poll the participant list every SS_POLL seconds."""
    interval = 1.0 / max(1, SS_FPS)
    anim_every = max(1, int(round(SS_FPS / max(1, SS_ANIM_FPS))))
    poll_ticks = max(1, int(round(SS_POLL * SS_FPS))) if SS_POLL > 0 else 0
    fd = None
    tick = 0
    fail_streak = 0
    loop = asyncio.get_event_loop()
    try:
        while chat_id in screen_shares:
            try:
                if tick % anim_every == 0:
                    await _ss_render_chat(chat_id, info, info.get("participants"))

                if poll_ticks and tick and tick % poll_ticks == 0:
                    try:
                        parts = await _ss_fetch_participants(chat_id, info.get("me"))
                        if parts:
                            info["participants"] = parts
                    except Exception as e:
                        logger.debug("screenshare poll error: %s", e)

                data = info.get("frame")
                if data and info.get("live", True):
                    if fd is None:
                        try:
                            fd = os.open(info["source"], os.O_WRONLY | os.O_NONBLOCK)
                            os.set_blocking(fd, True)
                        except OSError:
                            fd = None
                            await asyncio.sleep(0.05)
                            tick += 1
                            continue
                    try:
                        await loop.run_in_executor(SS_WEXEC, os.write, fd, data)
                    except Exception:
                        try:
                            os.close(fd)
                        except Exception:
                            pass
                        fd = None
                        await asyncio.sleep(0.1)
                        tick += 1
                        continue

                tick += 1
                fail_streak = 0
                await asyncio.sleep(interval)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                fail_streak += 1
                logger.debug("screenshare live loop error (%d): %s", fail_streak, e)
                if fail_streak >= 60:
                    logger.error("screenshare live loop in %s failing repeatedly - exiting", chat_id)
                    break
                await asyncio.sleep(min(2.0, 0.2 * fail_streak))
    except asyncio.CancelledError:
        raise
    finally:
        if fd is not None:
            try:
                os.close(fd)
            except Exception:
                pass


async def _ss_render_chat(chat_id, info, participants=None):
    """Redraw the PNG. The static part is cached and only rebuilt when the
    participant list / title changes; the per-second tick is cheap."""
    parts = participants if participants is not None else info.get("participants") or []
    muted = bool(is_muted)
    ui_only = bool(SS_BG.get("video"))
    bg_tag = ("vid:" + str(SS_BG.get("video"))) if ui_only else (
        ("img:" + str(SS_BG.get("image"))) if SS_BG.get("image") else "none")
    key = (
        info.get("title"), info.get("self_name"), info.get("self_avatar"),
        tuple((p.get("name"), p.get("avatar"), bool(p.get("muted"))) for p in parts),
        SS_WIDTH, SS_HEIGHT, muted, bg_tag,
    )
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = asyncio.get_event_loop()

    if info.get("base_key") != key or info.get("base") is None:
        info["base"] = await loop.run_in_executor(
            SS_EXECUTOR, _ss_compose_base, info.get("title") or "Voice Chat",
            info.get("self_name") or "Userbot", info.get("self_avatar"), parts,
            SS_WIDTH, SS_HEIGHT, muted, ui_only,
        )
        info["base_key"] = key

    elapsed = _ss_fmt_time(time.time() - info.get("started", time.time()))
    level, bands = _ss_spectrum_snapshot()
    phase = int(time.time() * 2) % 64
    if info.get("base") is None:
        return info.get("frame") or info.get("image")
    img = await loop.run_in_executor(
        SS_EXECUTOR, _ss_compress_tick_guard, info["base"], elapsed, phase,
        SS_WIDTH, SS_HEIGHT, level, bands, muted, time.time(), ui_only,
    )
    if img is None:
        return info.get("frame") or info.get("image")
    if info.get("live", True):
        info["frame"] = await loop.run_in_executor(SS_EXECUTOR, _ss_encode, img)
    else:
        await loop.run_in_executor(SS_EXECUTOR, _ss_save_file, img, info["image"])
    return info.get("frame") or info.get("image")


async def _ss_enrich(chat_id, info):
    """Second pass: real participants + their DPs, then refresh the frame."""
    try:
        parts = await _ss_fetch_participants(chat_id, info.get("me"))
        if not parts:
            return
        info["participants"] = parts
        await _ss_render_chat(chat_id, info, parts)
        logger.info("screenshare enriched for %s (%d participants)", chat_id, len(parts))
    except Exception as e:
        logger.debug("screenshare enrich error: %s", e)


# per-chat lock: ek hi chat me 2-3 baar /screenshare ya /stopscreenshare
# ek saath aa jaye to bhi ek hi stream banti/bikharati hai
_SS_CHAT_LOCKS = {}


def _ss_chat_lock(chat_id):
    lock = _SS_CHAT_LOCKS.get(chat_id)
    if lock is None:
        lock = asyncio.Lock()
        _SS_CHAT_LOCKS[chat_id] = lock
    return lock


class _SSStartError(Exception):
    """Screenshare start rukne ki wajah (user ko dikhane ke liye)."""


async def _ss_cleanup(chat_id, info, remove_files=True):
    """Tasks + fifo + png saaf karta hai. Idempotent aur kabhi raise nahi."""
    if not info:
        return
    me = None
    try:
        me = asyncio.current_task()
    except Exception:
        pass
    for key in ("task", "writer", "watchdog"):
        task = info.get(key)
        info[key] = None
        if task is None or task is me:
            continue
        try:
            task.cancel()
        except Exception:
            pass
        try:
            await asyncio.wait({task}, timeout=5)
        except Exception:
            pass
    if remove_files:
        for path in (info.get("image"), info.get("fifo")):
            if not path:
                continue
            try:
                os.remove(path)
            except FileNotFoundError:
                pass
            except Exception as e:
                logger.debug("screenshare cleanup %s: %s", path, e)


def _ss_call_alive(chat_id):
    """True = call me hai, False = call chala gaya, None = pata nahi.
    Jaan-boojh kar conservative: sirf tab False jab pakka ho."""
    try:
        calls = getattr(call_py, "calls", None)
    except Exception:
        return None
    if not isinstance(calls, dict):
        return None
    try:
        call = calls.get(chat_id)
        if call is None:
            return False
        status = getattr(call, "status", None)
        name = (getattr(status, "name", None) or str(status or "")).upper()
        if any(k in name for k in ("LEFT", "KICKED", "CLOSED", "NOT_JOINED", "BUSY", "DISCARDED")):
            return False
        return True
    except Exception:
        return None


async def _ss_watchdog(chat_id, info):
    """Screenshare ke saath 24x7 chalta hai. Agar writer mar gaya, call end ho
    gaya ya bot ko VC se nikal diya gaya - to share saaf band karta hai.
    Isi wajah se "screenshare chal raha tha aur leave ho gaya" par bot atakta
    ya crash nahi karta."""
    misses = 0
    try:
        while screen_shares.get(chat_id) is info:
            await asyncio.sleep(SS_WATCHDOG)
            if screen_shares.get(chat_id) is not info:
                return
            writer = info.get("writer")
            if writer is None or writer.done():
                exc = None
                try:
                    if writer is not None and not writer.cancelled():
                        exc = writer.exception()
                except Exception:
                    pass
                logger.error("screenshare writer stopped in %s (%s) - auto cleanup", chat_id, exc)
                await screenshare_stop(chat_id, reason="writer stopped")
                return
            alive = _ss_call_alive(chat_id)
            if alive is False:
                misses += 1
                logger.warning("screenshare: call not found in %s (%d/2)", chat_id, misses)
                if misses >= 2:
                    await screenshare_stop(chat_id, reason="call ended")
                    return
            else:
                misses = 0
    except asyncio.CancelledError:
        raise
    except Exception as e:
        logger.debug("screenshare watchdog error for %s: %s", chat_id, e)


async def screenshare_start(chat_id, mode=None):
    if not PIL_AVAILABLE:
        return False, "Pillow not installed (pip install pillow)"
    mode = (mode or SS_MODE).lower()
    if mode not in ("screen", "camera"):
        mode = "screen"
    if chat_id == RECORD_SOURCE:
        return False, "source VC me screen share nahi hota (sirf target VC me)"

    # poora start ek chat ke liye serialized - double start impossible
    async with _ss_chat_lock(chat_id):
        if chat_id in screen_shares:
            return False, "already running"

        image_path = os.path.join(SS_DIR, "ss_%s.png" % abs(int(chat_id)))
        fifo_path = _ss_fifo_path(chat_id)
        info = {
            "chat_id": chat_id,
            "image": image_path,
            "mode": mode,
            "started": time.time(),
            "participants": [],
            "title": "Voice Chat",
            "self_name": "Userbot",
            "self_avatar": None,
            "task": None,
            "writer": None,
            "watchdog": None,
            "frame": None,
            "is_source_chat": (chat_id == RECORD_SOURCE),
        }

        # live pipe first (UI refreshes every second); plain file as fallback
        info["live"] = True
        try:
            if os.path.exists(fifo_path):
                os.remove(fifo_path)
            os.mkfifo(fifo_path, 0o600)
            info["source"] = fifo_path
            info["fifo"] = fifo_path
        except Exception as e:
            logger.warning("screenshare: fifo unavailable (%s) - using static file", e)
            info["live"] = False
            info["source"] = image_path

        # register turant: dusra /screenshare isi waqt "already running" dekhe
        screen_shares[chat_id] = info

        try:
            if not await cache_chat_info(chat_id):
                raise _SSStartError("Chat not found or inaccessible")

            try:
                chat = await user_app.get_chat(chat_id)
                info["title"] = getattr(chat, "title", None) or "Voice Chat"
            except Exception:
                pass

            try:
                me = await user_app.get_me()
                info["me"] = me
                info["self_name"] = _ss_name(me)
                info["self_avatar"] = await _ss_download_avatar(user_app, me.id)
            except Exception as e:
                logger.debug("screenshare self info failed: %s", e)

            info["participants"] = [{
                "name": info["self_name"],
                "avatar": info["self_avatar"],
                "muted": False,
            }]
            try:
                await _ss_render_chat(chat_id, info, info["participants"])
            except Exception as e:
                raise _SSStartError("Image render failed: %s" % e)

            # pipe writer pehle: ffmpeg fifo open par block karta hai
            info["writer"] = spawn(_ss_live_loop(chat_id, info), "ss-live-%s" % chat_id)
            ok, err = await _ss_play(chat_id, info)
            if not ok:
                raise _SSStartError(err or "stream start failed")
        except _SSStartError as e:
            screen_shares.pop(chat_id, None)
            await _ss_cleanup(chat_id, info)
            logger.warning("screenshare start failed in %s: %s", chat_id, e)
            return False, str(e)
        except Exception as e:
            log_crash("screenshare_start:%s" % chat_id, e)
            screen_shares.pop(chat_id, None)
            await _ss_cleanup(chat_id, info)
            return False, "start failed: %s" % e

        info["watchdog"] = spawn(_ss_watchdog(chat_id, info), "ss-watch-%s" % chat_id)

        if is_muted:
            # flag only - the audio stream must keep running
            try:
                await _ss_set_vc_mic_flag(chat_id, True)
            except Exception as e:
                logger.debug("mic flag on start failed: %s", e)
        spawn(_ss_enrich(chat_id, info), "ss-enrich-%s" % chat_id)

        # recording (playback mode) and screen (capture mode) are separate, but
        # re-arm the record source to be safe when sharing in the record chat
        if info["is_source_chat"] and is_recording:
            try:
                await asyncio.sleep(0.4)
                await call_py.record(chat_id, RecordStream(True, AUDIO_PARAMETERS))
                info["recording_rearmed"] = True
                logger.info("screenshare: recording re-armed on source chat %s", chat_id)
            except Exception as e:
                logger.warning("screenshare: could not re-arm recording: %s", e)

        logger.info("screenshare started in %s (mode=%s, live=%s)", chat_id, mode, info["live"])
        return True, None


async def screenshare_stop(chat_id, reason=None):
    """Idempotent stop: tasks, fifo, png sab saaf; phir audio-only stream
    wapas. Kabhi raise nahi karta - leave/restart ke beech me bhi safe."""
    async with _ss_chat_lock(chat_id):
        info = screen_shares.pop(chat_id, None)
        if info is None:
            return False, "not running"
        if reason:
            logger.info("screenshare stop in %s (reason: %s)", chat_id, reason)

        await _ss_cleanup(chat_id, info)

        if SS_LEAVE_ON_STOP:
            try:
                await call_py.leave_call(chat_id)
            except Exception as e:
                logger.debug("leave after stop failed for %s: %s", chat_id, e)
            forward_chats.discard(chat_id)
        else:
            # back to audio-only, exactly how /join had it
            try:
                await call_py.play(chat_id, MediaStream(ExternalMedia.AUDIO, AUDIO_PARAMETERS))
            except NoActiveGroupCall:
                forward_chats.discard(chat_id)
                logger.warning("screenshare stop: no active call in %s", chat_id)
            except Exception as e:
                logger.debug("restore audio stream failed: %s", e)
                try:
                    await call_py.leave_call(chat_id)
                except Exception:
                    pass
        logger.info("screenshare stopped in %s", chat_id)
        return True, None


async def _ss_prewarm():
    """Warm fonts + self DP so the first /screenshare is instant."""
    if not PIL_AVAILABLE:
        return
    try:
        _ss_font(24, True)
        _ss_font(24)
        _ss_load_bg()
        if SS_BG.get("video"):
            _SS_VIDEO["task"] = spawn(_ss_video_reader(SS_BG["video"]), "bg-video")
            logger.info("custom background video loaded")
        elif SS_BG.get("image"):
            logger.info("custom background image loaded")
        me = await user_app.get_me()
        av = await _ss_download_avatar(user_app, me.id)
        info = {
            "image": os.path.join(SS_DIR, "prewarm.png"),
            "live": False,
            "title": "Voice Chat",
            "self_name": _ss_name(me),
            "self_avatar": av,
            "started": time.time(),
            "participants": [{"name": _ss_name(me), "avatar": av, "muted": False}],
        }
        await _ss_render_chat(0, info, info["participants"])
        logger.info("screenshare prewarm ready")
    except Exception as e:
        logger.debug("screenshare prewarm failed: %s", e)


# ---------------- COMMANDS ----------------
def _ss_parse(message):
    """-> (targets, mode, error). No chat id = every chat joined with /join."""
    tokens = (message.text or "").split()[1:]
    mode = SS_MODE
    chats = []
    for tok in tokens:
        low = tok.strip().lower()
        if low in ("screen", "camera"):
            mode = low
            continue
        chats.append(tok.strip())

    if chats:
        raw = chats[0]
        if raw.startswith("https://t.me/"):
            raw = "@" + raw.rstrip("/").split("/")[-1]
        try:
            return [int(re.sub(r"[^\d-]", "", raw))], mode, None
        except ValueError:
            if raw.startswith("@"):
                return [raw], mode, None
            return [], mode, "Invalid chat id: %s" % raw

    joined = [c for c in forward_chats if c != RECORD_SOURCE]
    if not joined:
        return [], mode, "no-join"
    return joined, mode, None


@bot_app.on_message(pyro_filters.command(["screenshare", "ss", "screen", "share"]) & authorized_only())
@serialized
@safe_handler("cmd_screenshare")
async def cmd_screenshare(client, message):
    targets, mode, err = _ss_parse(message)
    targets = [t for t in targets if t != RECORD_SOURCE]
    if err is None and not targets:
        err = "source"
    if err == "source":
        await message.reply(
            "**Source VC me screen share nahi hota**\n"
            "--------------------\n"
            "Screen share sirf target VC me hota hai - pehle `/join <chat_id>` karo.",
            parse_mode=ParseMode.MARKDOWN,
        )
        return
    if err == "no-join":
        await message.reply(
            "**Screen Share**\n"
            "--------------------\n"
            "Pehle kisi VC me `/join <chat_id>` karo, phir `/screenshare` - "
            "jaha jaha joined ho waha screen share ho jayega.\n\n"
            "**Voice** bhi saath chalti rahegi.",
            parse_mode=ParseMode.MARKDOWN,
        )
        return
    if err:
        await message.reply(
            "**Screen Share**\n"
            "--------------------\n"
            "**Usage:** `/screenshare` (joined VC me)\n"
            "**Optional:** `/screenshare -1001234567890` | `camera`\n"
            "**Stop:** `/stopscreenshare`",
            parse_mode=ParseMode.MARKDOWN,
        )
        return

    status = await message.reply(
        "**Starting screen share...**\n" + "\n".join("`%s`" % t for t in targets[:6]),
        parse_mode=ParseMode.MARKDOWN,
    )
    t0 = time.time()
    done, failed, already = [], [], []
    for target in targets:
        ok, error = await screenshare_start(target, mode)
        if ok:
            done.append(target)
        elif error == "already running":
            already.append(target)
        else:
            failed.append((target, error))
    took = time.time() - t0

    if not done and not already:
        first_err = failed[0][1] if failed else "unknown error"
        await status.edit_text(
            "**Screen share failed**\n"
            "--------------------\n"
            "**Chats:** %s\n"
            "**Error:** `%s`\n\n"
            "**Check:**\n"
            "- Voice chat is active\n"
            "- Userbot is a member of this group\n"
            "- ffmpeg is installed on the server"
            % (", ".join("`%s`" % t for t in targets[:6]), first_err),
            parse_mode=ParseMode.MARKDOWN,
        )
        return

    lines = [
        "**Live screen share started**",
        "--------------------",
        "**Chats:** %s" % ", ".join("`%s`" % c for c in (done + already)[:6]),
        "**Mode:** %s" % ("Screen (presentation)" if mode == "screen" else "Camera"),
        "**Quality:** %dx%d @ %dfps" % (SS_WIDTH, SS_HEIGHT, SS_FPS),
        "**Live UI:** %d fps (voice reactive)" % SS_ANIM_FPS,
        "**Voice:** on (audio forwarding continues)",
        "**Started in:** %.1fs" % took,
    ]
    if already:
        lines.append("**Already running:** %d" % len(already))
    for target, error in failed[:3]:
        lines.append("**Failed:** `%s` - %s" % (target, error))
    lines.append("--------------------")
    lines.append("**Stop:** `/stopscreenshare`  |  **Refresh:** `/ssrefresh`")
    await status.edit_text(
        "\n".join(lines),
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=_ss_panel_keyboard(),
    )


@bot_app.on_message(pyro_filters.command(["stopscreenshare", "stopss", "unshare", "ssoff"]) & authorized_only())
@serialized
@safe_handler("cmd_stop_screenshare")
async def cmd_stop_screenshare(client, message):
    if not screen_shares:
        await message.reply("**No active screen share**", parse_mode=ParseMode.MARKDOWN)
        return
    targets, _mode, err = _ss_parse(message)
    if err or not targets:
        targets = list(screen_shares)
    else:
        targets = [t for t in targets if t in screen_shares] or list(screen_shares)
    stopped, failed = [], []
    for target in targets:
        ok, error = await screenshare_stop(target)
        if ok:
            stopped.append(target)
        else:
            failed.append((target, error))
    await message.reply(
        ("**Screen share stopped**\n--------------------\n**Chats:** %s"
         % ", ".join("`%s`" % c for c in stopped[:6]) if stopped
         else "**Nothing stopped**"),
        parse_mode=ParseMode.MARKDOWN,
    )


@bot_app.on_message(pyro_filters.command(["ssrefresh", "ssupdate"]) & authorized_only())
@serialized
@safe_handler("cmd_ss_refresh")
async def cmd_ss_refresh(client, message):
    if not screen_shares:
        await message.reply("**No active screen share**", parse_mode=ParseMode.MARKDOWN)
        return
    targets, _mode, err = _ss_parse(message)
    if err or not targets:
        targets = list(screen_shares)
    else:
        targets = [t for t in targets if t in screen_shares] or list(screen_shares)
    status = await message.reply("**Refreshing screen...**", parse_mode=ParseMode.MARKDOWN)
    t0 = time.time()
    for target in targets:
        info = screen_shares.get(target)
        if not info:
            continue
        try:
            parts = await _ss_fetch_participants(target, info.get("me"))
            if parts:
                info["participants"] = parts
            await _ss_render_chat(target, info, info.get("participants"))
            if not info.get("live", True):
                await _ss_play(target, info)
        except Exception as e:
            logger.debug("ssrefresh error for %s: %s", target, e)
    await status.edit_text(
        "**Screen refreshed**\n--------------------\n**Chats:** %s\n**Took:** %.1fs"
        % (", ".join("`%s`" % c for c in targets[:6]), time.time() - t0),
        parse_mode=ParseMode.MARKDOWN,
    )


@bot_app.on_message(pyro_filters.command(["ssinfo", "screenshares"]) & authorized_only())
@safe_handler("cmd_ss_info")
async def cmd_ss_info(client, message):
    if not screen_shares:
        await message.reply("**No active screen share**", parse_mode=ParseMode.MARKDOWN)
        return
    lines = []
    for cid, info in screen_shares.items():
        lines.append(
            "`%s` - %s - %s - %d users"
            % (cid, info.get("mode"),
               _ss_fmt_time(time.time() - info.get("started", time.time())),
               len(info.get("participants") or []))
        )
    await message.reply(
        "**Active screen shares**\n--------------------\n" + "\n".join(lines)
        + "\n--------------------\n**Quality:** %dx%d @ %dfps  |  **UI:** %dfps"
        % (SS_WIDTH, SS_HEIGHT, SS_FPS, SS_ANIM_FPS),
        parse_mode=ParseMode.MARKDOWN,
    )




# ---------------- BACKGROUND COMMANDS ----------------
def _ss_pick_media(message, kind):
    """Grab the replied/attached media of the wanted kind."""
    src_msg = message.reply_to_message or message
    if kind == "video":
        if getattr(src_msg, "video", None):
            return src_msg, src_msg.video, "video"
        if getattr(src_msg, "animation", None):
            return src_msg, src_msg.animation, "video"
        doc = getattr(src_msg, "document", None)
        if doc and (doc.mime_type or "").startswith("video"):
            return src_msg, doc, "video"
        return src_msg, None, "video"
    if getattr(src_msg, "photo", None):
        return src_msg, src_msg.photo, "image"
    doc = getattr(src_msg, "document", None)
    if doc and (doc.mime_type or "").startswith("image"):
        return src_msg, doc, "image"
    return src_msg, None, "image"


@bot_app.on_message(pyro_filters.command(["setvid", "setvideo", "setbgvid"]) & authorized_only())
@safe_handler("cmd_setvid")
async def cmd_setvid(client, message):
    src_msg, media, _kind = _ss_pick_media(message, "video")
    if media is None:
        await message.reply(
            "**Background video**\n"
            "--------------------\n"
            "Kisi video par reply karke `/setvid` bhejo (ya video ke caption me likho).\n"
            "Video background me loop me chalega.",
            parse_mode=ParseMode.MARKDOWN,
        )
        return
    size = getattr(media, "file_size", 0) or 0
    if size and size > 80 * 1024 * 1024:
        await message.reply("**Video bahut bada hai** (max 80MB)", parse_mode=ParseMode.MARKDOWN)
        return
    status = await message.reply("**Video download ho raha hai...**", parse_mode=ParseMode.MARKDOWN)
    path = os.path.join(SS_DIR, "bg_video.mp4")
    try:
        got = await client.download_media(src_msg, file_name=path)
    except Exception as e:
        await status.edit_text("**Download fail:** `%s`" % e, parse_mode=ParseMode.MARKDOWN)
        return
    if not got:
        await status.edit_text("**Download fail**", parse_mode=ParseMode.MARKDOWN)
        return
    await _ss_start_video(got)
    await status.edit_text(
        "**Background video set**\n"
        "--------------------\n"
        "**File:** `%s`\n"
        "**Playback:** loop (muted)\n"
        "**Remove:** `/removevid`" % os.path.basename(got),
        parse_mode=ParseMode.MARKDOWN,
    )


@bot_app.on_message(pyro_filters.command(["removevid", "removevideo", "rmvid"]) & authorized_only())
@safe_handler("cmd_removevid")
async def cmd_removevid(client, message):
    if not SS_BG.get("video"):
        await message.reply("**Koi background video nahi hai**", parse_mode=ParseMode.MARKDOWN)
        return
    old_path = SS_BG.get("video")
    await _ss_stop_video()
    SS_BG["video"] = None
    _ss_save_bg()
    _ss_refresh_backgrounds()
    try:
        if old_path and os.path.exists(old_path):
            os.remove(old_path)
    except Exception:
        pass
    await message.reply(
        "**Background video hata diya**\n--------------------\nAb default background chalega.",
        parse_mode=ParseMode.MARKDOWN,
    )


@bot_app.on_message(pyro_filters.command(["setimg", "setimage", "setbgimg", "setbg"]) & authorized_only())
@safe_handler("cmd_setimg")
async def cmd_setimg(client, message):
    src_msg, media, _kind = _ss_pick_media(message, "image")
    if media is None:
        await message.reply(
            "**Background image**\n"
            "--------------------\n"
            "Kisi photo par reply karke `/setimg` bhejo (ya photo ke caption me likho).",
            parse_mode=ParseMode.MARKDOWN,
        )
        return
    status = await message.reply("**Image download ho rahi hai...**", parse_mode=ParseMode.MARKDOWN)
    path = os.path.join(SS_DIR, "bg_image.jpg")
    try:
        got = await client.download_media(src_msg, file_name=path)
    except Exception as e:
        await status.edit_text("**Download fail:** `%s`" % e, parse_mode=ParseMode.MARKDOWN)
        return
    if not got:
        await status.edit_text("**Download fail**", parse_mode=ParseMode.MARKDOWN)
        return
    try:
        Image.open(got).verify()
    except Exception as e:
        await status.edit_text("**Image kharab hai:** `%s`" % e, parse_mode=ParseMode.MARKDOWN)
        return
    await _ss_stop_video()
    SS_BG["image"] = got
    SS_BG["video"] = None
    _ss_save_bg()
    _ss_refresh_backgrounds()
    await status.edit_text(
        "**Background image set**\n"
        "--------------------\n"
        "**File:** `%s`\n"
        "**Remove:** `/removeimg`" % os.path.basename(got),
        parse_mode=ParseMode.MARKDOWN,
    )


@bot_app.on_message(pyro_filters.command(["removeimg", "removeimage", "rmimg"]) & authorized_only())
@safe_handler("cmd_removeimg")
async def cmd_removeimg(client, message):
    if not SS_BG.get("image"):
        await message.reply("**Koi background image nahi hai**", parse_mode=ParseMode.MARKDOWN)
        return
    old_path = SS_BG.get("image")
    SS_BG["image"] = None
    _ss_save_bg()
    _ss_refresh_backgrounds()
    try:
        if old_path and os.path.exists(old_path):
            os.remove(old_path)
    except Exception:
        pass
    await message.reply(
        "**Background image hata di**\n--------------------\nAb default background chalega.",
        parse_mode=ParseMode.MARKDOWN,
    )


# ---------------- THEME / ANIMATION COMMANDS ----------------
def _ss_theme_text():
    stops = SS_THEME.get("stops") or SS_DEFAULT_STOPS
    swatches = " ".join("#%02X%02X%02X" % tuple(c) for c in stops)
    return (
        "**Theme:** %s\n"
        "**Colours:** %s\n"
        "**Anim speed:** x%.1f\n"
        "**Glow brightness:** %d%%"
        % (SS_THEME.get("name") or "custom", swatches,
           SS_ANIM.get("speed", 1.0), int(SS_ANIM.get("bright", 1.0) * 100))
    )


@bot_app.on_message(pyro_filters.command(["setcolor", "setcolour", "bgcolor", "theme"]) & authorized_only())
@safe_handler("cmd_setcolor")
async def cmd_setcolor(client, message):
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2:
        await message.reply(
            "**Background colour**\n"
            "--------------------\n"
            + _ss_theme_text() + "\n"
            "--------------------\n"
            "**Examples:**\n"
            "`/setcolor blue+skyblue`\n"
            "`/setcolor yellow+purple+blue`\n"
            "`/setcolor rgb` (rainbow)\n"
            "`/setcolor #ff0066+#220033`\n"
            "`/setcolor default`",
            parse_mode=ParseMode.MARKDOWN,
        )
        return
    stops, label, err = _ss_parse_colors(parts[1])
    if err:
        await message.reply(
            "**Unknown colour:** `%s`\n"
            "Try: `blue+skyblue`, `yellow+purple+blue`, `rgb`, `default`, ya `#rrggbb`"
            % err,
            parse_mode=ParseMode.MARKDOWN,
        )
        return
    SS_THEME["stops"] = stops
    SS_THEME["name"] = label
    _ss_theme_bump()
    _ss_save_bg()
    await message.reply(
        "**Colour theme set**\n--------------------\n" + _ss_theme_text(),
        parse_mode=ParseMode.MARKDOWN,
    )


@bot_app.on_message(pyro_filters.command(["setspeed", "animspeed", "setanim"]) & authorized_only())
@safe_handler("cmd_setspeed")
async def cmd_setspeed(client, message):
    parts = (message.text or "").split(maxsplit=1)
    named = {"off": 0.0, "stop": 0.0, "slow": 0.4, "normal": 1.0, "fast": 2.0,
             "veryfast": 3.5, "turbo": 5.0}
    if len(parts) < 2:
        await message.reply(
            "**Animation speed**\n"
            "--------------------\n" + _ss_theme_text() + "\n"
            "--------------------\n"
            "`/setspeed slow` | `normal` | `fast` | `off`\n"
            "ya number: `/setspeed 1.5` (0 - 5)",
            parse_mode=ParseMode.MARKDOWN,
        )
        return
    arg = parts[1].strip().lower()
    if arg in named:
        value = named[arg]
    else:
        try:
            value = float(arg)
        except ValueError:
            await message.reply("**Galat value** - `slow`/`normal`/`fast` ya 0-5 number do",
                                parse_mode=ParseMode.MARKDOWN)
            return
    SS_ANIM["speed"] = max(0.0, min(5.0, value))
    _ss_save_bg()
    await message.reply(
        "**Animation speed set**\n--------------------\n" + _ss_theme_text(),
        parse_mode=ParseMode.MARKDOWN,
    )


@bot_app.on_message(pyro_filters.command(["setbright", "brightness", "setglow"]) & authorized_only())
@safe_handler("cmd_setbright")
async def cmd_setbright(client, message):
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2:
        await message.reply(
            "**Glow brightness**\n"
            "--------------------\n" + _ss_theme_text() + "\n"
            "--------------------\n"
            "`/setbright 150` - percent (0 - 300)",
            parse_mode=ParseMode.MARKDOWN,
        )
        return
    try:
        pct = float(parts[1].strip().rstrip("%"))
    except ValueError:
        await message.reply("**Galat value** - 0 se 300 ke beech number do",
                            parse_mode=ParseMode.MARKDOWN)
        return
    SS_ANIM["bright"] = max(0.0, min(3.0, pct / 100.0))
    _SS_SWEEP_CACHE.clear()
    _ss_save_bg()
    await message.reply(
        "**Glow brightness set**\n--------------------\n" + _ss_theme_text(),
        parse_mode=ParseMode.MARKDOWN,
    )


# ---------------- MIC + BUTTON PANEL ----------------
async def _ss_input_group_call(chat_id):
    """InputGroupCall for a chat (needed for the muted flag)."""
    try:
        from pyrogram.raw.functions.channels import GetFullChannel
        from pyrogram.raw.functions.messages import GetFullChat
        from pyrogram.raw.types import InputPeerChannel

        peer = await user_app.resolve_peer(chat_id)
        call = None
        try:
            full = await user_app.invoke(GetFullChannel(channel=peer))
            call = getattr(full.full_chat, "call", None)
        except Exception:
            chat_ref = getattr(peer, "chat_id", None) or abs(int(chat_id))
            full = await user_app.invoke(GetFullChat(chat_id=chat_ref))
            call = getattr(full.full_chat, "call", None)
        return call
    except Exception as e:
        logger.debug("input group call lookup failed for %s: %s", chat_id, e)
        return None


async def _ss_set_vc_mic_flag(chat_id, muted):
    """Only flips the muted flag (others see mic off). Audio keeps flowing -
    the stream is never muted, so forwarded voice is never interrupted."""
    try:
        from pyrogram.raw.functions.phone import EditGroupCallParticipant

        call = await _ss_input_group_call(chat_id)
        if call is None:
            return False
        me = await user_app.get_me()
        peer = await user_app.resolve_peer(me.id)
        await user_app.invoke(EditGroupCallParticipant(
            call=call,
            participant=peer,
            muted=bool(muted),
        ))
        logger.info("mic flag %s set in %s", "off" if muted else "on", chat_id)
        return True
    except Exception as e:
        logger.warning("mic flag %s failed for %s: %s", muted, chat_id, e)
        return False


async def _ss_set_mic(muted):
    """Mic indicator on/off in every TARGET vc (source vc is never touched)."""
    targets = set(forward_chats) | set(screen_shares.keys())
    targets.discard(RECORD_SOURCE)
    ok = 0
    for chat_id in targets:
        if await _ss_set_vc_mic_flag(chat_id, muted):
            ok += 1
    return ok


def _ss_panel_text(chat_id=None):
    joined = len(forward_chats)
    shares = len(screen_shares)
    return (
        "**Control Panel**\n"
        "--------------------\n"
        "**Audio:** Live (never stops)\n"
        "**Mic badge:** %s\n"
        "**Recording:** %s\n"
        "**Joined VCs:** %d\n"
        "**Screen share:** %s\n"
        "**Background:** %s\n"
        "**Theme:** %s (x%.1f, %d%%)\n"
        "**Source:** `%s`"
        % ("On" if not is_muted else "Off (audio still running)",
           "On" if is_recording else "Off",
           joined,
           ("On (%d)" % shares) if shares else "Off",
           ("Video" if SS_BG.get("video") else ("Image" if SS_BG.get("image") else "Default")),
           SS_THEME.get("name") or "custom", SS_ANIM.get("speed", 1.0),
           int(SS_ANIM.get("bright", 1.0) * 100),
           RECORD_SOURCE)
    )


def _ss_panel_keyboard():
    muted = bool(is_muted)
    return build_keyboard([
        ("Leave", "ssb:leave", ButtonStyle.DANGER),
        ("Leave All", "ssb:leaveall", ButtonStyle.DANGER),
        ("Refresh", "ssb:refresh", ButtonStyle.PRIMARY),
        ("Screen Share", "ssb:share", ButtonStyle.SUCCESS),
        ("Stop Share", "ssb:unshare", ButtonStyle.DANGER),
        ("Unmute" if muted else "Mute", "ssb:mute", ButtonStyle.PRIMARY),
    ], row_width=3)


@bot_app.on_message(pyro_filters.command(["menu", "buttons", "control"]) & authorized_only())
@safe_handler("cmd_menu")
async def cmd_menu(client, message):
    await message.reply(
        _ss_panel_text(),
        reply_markup=_ss_panel_keyboard(),
        parse_mode=ParseMode.MARKDOWN,
    )


@bot_app.on_callback_query(pyro_filters.regex(r"^ssb:"))
@serialized
@safe_handler("ss_button_handler")
async def ss_button_handler(client, callback_query: CallbackQuery):
    global is_muted
    user_id = callback_query.from_user.id
    if user_id != OWNER_ID and user_id not in approved_users:
        await callback_query.answer("Unauthorized", show_alert=True)
        return

    action = (callback_query.data or "").split(":", 1)[-1]
    chat_id = callback_query.message.chat.id
    is_group = callback_query.message.chat.type in (
        ChatType.GROUP, ChatType.SUPERGROUP, ChatType.CHANNEL)
    note = "Done"

    try:
        if action == "leave":
            targets = [chat_id] if is_group else list(forward_chats)
            for target in targets:
                if target in screen_shares:
                    await screenshare_stop(target)
                forward_chats.discard(target)
                try:
                    await call_py.leave_call(target)
                except Exception:
                    pass
            note = "Left %d chat(s)" % len(targets)
        elif action == "leaveall":
            targets = set(forward_chats) | set(screen_shares.keys())
            for target in list(targets):
                if target in screen_shares:
                    await screenshare_stop(target)
                forward_chats.discard(target)
                try:
                    await call_py.leave_call(target)
                except Exception:
                    pass
            note = "Left all (%d)" % len(targets)
        elif action == "share":
            # only target VCs - the source VC is never screen shared
            if is_group and chat_id != RECORD_SOURCE:
                targets = [chat_id]
            else:
                targets = [c for c in forward_chats if c != RECORD_SOURCE]
            targets = [t for t in targets if t != RECORD_SOURCE]
            if not targets:
                note = "Koi target VC nahi (pehle /join)"
            else:
                done = 0
                for target in targets:
                    ok, err = await screenshare_start(target)
                    if ok:
                        done += 1
                note = "Screen share on (%d)" % done if done else "Failed"
        elif action == "unshare":
            if not screen_shares:
                note = "Not sharing"
            else:
                for target in list(screen_shares):
                    await screenshare_stop(target)
                note = "Screen share stopped"
        elif action == "mute":
            is_muted = not is_muted
            await _ss_set_mic(is_muted)
            note = "Mic off (audio chalu hai)" if is_muted else "Mic on"
        elif action == "refresh":
            note = "Refreshed"
    except Exception as e:
        note = "Error: %s" % e
        logger.error("ss button %s error: %s", action, e)

    try:
        await callback_query.answer(note[:190])
    except Exception:
        pass
    try:
        await callback_query.edit_message_text(
            _ss_panel_text(chat_id),
            reply_markup=_ss_panel_keyboard(),
            parse_mode=ParseMode.MARKDOWN,
        )
    except Exception as e:
        logger.debug("panel edit failed: %s", e)



@bot_app.on_message(pyro_filters.command(["crashlog", "errors", "botlog"]) & pyro_filters.user(OWNER_ID))
@safe_handler("cmd_crashlog")
async def cmd_crashlog(client, message):
    """Pichli crash/traceback dikhata hai - testing ke liye."""
    try:
        parts = []
        for path, title, limit in ((CRASH_FILE, "Crash log", 60), (LOG_FILE, "Bot log", 25)):
            try:
                if os.path.exists(path):
                    with open(path, "r", encoding="utf-8", errors="replace") as f:
                        tail = "".join(f.readlines()[-limit:])[-3000:]
                    parts.append("**%s**\n```\n%s\n```" % (title, tail))
            except Exception as e:
                parts.append("**%s** read failed: `%s`" % (title, e))
        if not parts:
            await message.reply("**Log khali hai** - ab tak koi crash nahi hua ✅", parse_mode=ParseMode.MARKDOWN)
            return
        await message.reply(
            "**Logs**\n--------------------\n" + "\n".join(parts),
            parse_mode=ParseMode.MARKDOWN,
        )
    except Exception as e:
        logger.error("crashlog command failed: %s", e)


# ==================== MAIN ====================
def _banner():
    print("🎵 Audio Forwarder v7 - Ultra Premium")
    print("✅ Advanced audio processing with ZERO-LATENCY")
    print("✅ Dynamic userbot engine")
    print("✅ Existing core features preserved")
    print("✅ NEW: Overdrive/Distortion, Reverb, Stereo Width")
    print("✅ NEW: /screenshare - live VC screen with participants UI")
    print("✅ NEW: crash-proof layer (bot_crash.log + auto restart)")
    if PYROGRAM_SHIM:
        print("⚠️  pyrogram compat shim active (GroupcallForbidden missing) - OK to run")
    print("✅ Enhanced powerful audio processing with <2.5ms latency\n")
    if SCIPY_AVAILABLE:
        print("✅ Scipy available - powerful audio processing")
    else:
        print("⚠️ Scipy not available - basic processing only")
        print("   Install with: pip install scipy\n")


async def _start_with_retry(label, client, attempts=5):
    """Client start fail ho to bot exit nahi karta - retry karta hai."""
    for attempt in range(1, attempts + 1):
        try:
            await client.start()
            logger.info("%s started", label)
            return True
        except Exception as e:
            log_crash("start:%s" % label, e)
            wait = min(30, 3 * attempt)
            logger.error("%s start failed (%d/%d): %s - retry in %ss", label, attempt, attempts, e, wait)
            try:
                await asyncio.sleep(wait)
            except asyncio.CancelledError:
                raise
    return False


async def _keep_alive():
    """idle() ki jagah: loop ke andar safe wait + connection watchdog.
    Agar bot ka connection chup-chaap mar jaye to supervisor restart karta hai."""
    misses = 0
    while True:
        await asyncio.sleep(10)
        try:
            connected = bool(getattr(bot_app, "is_connected", True))
        except Exception:
            connected = True
        if connected:
            misses = 0
            continue
        misses += 1
        logger.warning("bot client disconnected (%d/3)", misses)
        if misses >= 3:
            raise RuntimeError("bot client disconnected - restart")


async def _run_bot():
    """Poora bot ek hi loop me - sab kuch await ke saath (pehle start()
    await hi nahi ho raha tha, isliye clients kabhi start nahi hote the)."""
    load_state()
    _banner()
    install_crash_guards()

    ok_bot = await _start_with_retry("bot", bot_app)
    ok_user = True
    try:
        if not getattr(user_app, "is_connected", False):
            ok_user = await _start_with_retry("userbot", user_app)
    except Exception as e:
        log_crash("start:userbot", e)
        ok_user = False
    ok_calls = await _start_with_retry("calls", call_py)
    if not ok_bot:
        raise RuntimeError("bot client start nahi hua")
    if not ok_user:
        raise RuntimeError("userbot start nahi hua")
    if not ok_calls:
        raise RuntimeError("PyTgCalls start nahi hua")

    spawn(_ss_prewarm(), "prewarm")
    print("✅ Online! Use /record then /join")
    print("💡 Echo commands: /echo delay <ms>, /echo decay <value>")
    print("💡 Unlimited: /level, /bass, /treble, /gain, /overdrive - NO LIMITS!")
    print("💡 Crash log: /crashlog (owner)")
    await _keep_alive()   # jab tak band na ho, chalta rahega


async def _shutdown():
    """Har cheez band karta hai - har step apne try me, kuch bhi raise nahi."""
    for chat_id in list(screen_shares):
        try:
            await screenshare_stop(chat_id, reason="shutdown")
        except Exception:
            pass
    try:
        await _ss_stop_video()
    except Exception:
        pass
    for chat in list(forward_chats):
        try:
            await call_py.leave_call(chat)
        except Exception:
            pass
    try:
        await call_py.leave_call(RECORD_SOURCE)
    except Exception:
        pass
    for uid in list(dynamic_clients.keys()):
        try:
            await stop_dynamic_client(uid)
        except Exception:
            pass
    for client in (call_py, bot_app, user_app):
        try:
            await client.stop()
        except Exception:
            pass


def main():
    """Supervisor: kuch bhi ho jaye process band nahi hota, restart hota hai."""
    restart_delay = 5
    while True:
        started_at = time.time()
        try:
            asyncio.run(_run_bot())
            break                      # idle() normally return hua = clean stop
        except KeyboardInterrupt:
            print("\n🛑 Shutting down...")
            break
        except Exception as e:
            log_crash("main", e)
            print("❌ Fatal error: %s" % e)
            if time.time() - started_at > 120:
                restart_delay = 5      # lambi chal ke baad crash - phir se chhota delay
            print("🔄 Restarting in %ds (bot band nahi hoga)..." % restart_delay)
            try:
                time.sleep(restart_delay)
            except KeyboardInterrupt:
                break
            restart_delay = min(60, restart_delay * 2)
        finally:
            try:
                asyncio.run(_shutdown())
            except KeyboardInterrupt:
                pass
            except Exception as e:
                log_crash("shutdown", e)
    print("✅ Cleanup completed")


if __name__ == "__main__":
    main()
