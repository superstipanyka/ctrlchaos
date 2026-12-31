# ==============================================================================
# ИНТЕГРИРОВАННАЯ АСИНХРОННАЯ ТОРГОВАЯ СИСТЕМА
# ==============================================================================

import os
import sys
import time
import gc
import json
import io
import ctypes
import pickle
import hashlib
import hmac
import asyncio
import signal
import uuid
import logging
import logging.handlers
import threading
import random
from typing import Dict, List, Optional, Tuple, Any, Callable, Awaitable, Set
from dataclasses import dataclass, field
from collections import OrderedDict, deque, defaultdict
from enum import Enum
import concurrent.futures
from functools import lru_cache
from contextlib import asynccontextmanager
import tempfile

# ==============================================================================
# УСТАНОВКА ГЛУБИНЫ РЕКУРСИИ
# ==============================================================================
sys.setrecursionlimit(10000)

import warnings
warnings.filterwarnings("ignore")


# ==============================================================================
# НАСТРОЙКА ЛОГГЕРА С РОТАЦИЕЙ
# ==============================================================================
def setup_logging():
    """Настройка логгера с ротацией файлов"""
    logger = logging.getLogger()
    logger.setLevel(logging.INFO)

    for handler in logger.handlers[:]:
        logger.removeHandler(handler)

    file_handler = logging.handlers.RotatingFileHandler(
        'trading_bot.log', maxBytes=50*1024*1024, backupCount=5
    )
    file_handler.setLevel(logging.INFO)

    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)

    formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
    file_handler.setFormatter(formatter)
    console_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)


setup_logging()
logger = logging.getLogger(__name__)

import numpy as np
import pandas as pd
from scipy.ndimage import gaussian_filter
from PIL import Image

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

import tensorflow as tf
from tensorflow import keras
from tensorflow.keras import layers, Model

import ccxt
import ccxt.async_support as ccxt_async
import websockets


# ==============================================================================
# УТИЛИТЫ ДЛЯ АТОМАРНОЙ ЗАПИСИ
# ==============================================================================

async def atomic_json_dump(data, path: str) -> None:
    dirname = os.path.dirname(path)
    if dirname:
        os.makedirs(dirname, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode='w', dir=dirname, delete=False, suffix='.tmp') as tf:
        json.dump(data, tf, indent=2, default=str)
        tf.flush()
        os.fsync(tf.fileno())
    os.replace(tf.name, path)

def atomic_json_dump_sync(data, path: str) -> None:
    dirname = os.path.dirname(path)
    if dirname:
        os.makedirs(dirname, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode='w', dir=dirname, delete=False, suffix='.tmp') as tf:
        json.dump(data, tf, indent=2, default=str)
        tf.flush()
        os.fsync(tf.fileno())
    os.replace(tf.name, path)


# ==============================================================================
# УЛУЧШЕННАЯ АТОМАРНАЯ ЗАПИСЬ С БЭКАПАМИ
# ==============================================================================
def atomic_json_dump_with_backup(data, path: str, max_backups=3):
    """Атомарная запись JSON с ротацией бэкапов и логированием ошибок."""
    dirname = os.path.dirname(path)
    if dirname:
        os.makedirs(dirname, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode='w', dir=dirname, delete=False, suffix='.tmp') as tf:
        json.dump(data, tf, indent=2, default=str)
        tf.flush()
        os.fsync(tf.fileno())
    # Ротация бэкапов с логированием
    for i in range(max_backups - 1, -1, -1):
        src = f"{path}.bak{i}" if i > 0 else path
        dst = f"{path}.bak{i+1}"
        if os.path.exists(src):
            try:
                os.replace(src, dst)
            except Exception as e:
                logger.error(f"Ошибка ротации бэкапа {src} -> {dst}: {e}")
    try:
        os.replace(tf.name, path)
    except Exception as e:
        logger.error(f"Ошибка замены файла {tf.name} -> {path}: {e}")
        try:
            import shutil
            shutil.copy2(tf.name, path)
        except Exception as e2:
            logger.critical(f"Критическая ошибка сохранения файла {path}: {e2}")
        raise
    finally:
        if os.path.exists(tf.name):
            os.remove(tf.name)

def safe_json_load(path: str):
    """Загрузка JSON с попыткой чтения из бэкапов при повреждении основного файла."""
    for attempt_path in [path, f"{path}.bak1", f"{path}.bak2"]:
        if os.path.exists(attempt_path):
            try:
                with open(attempt_path, 'r') as f:
                    return json.load(f)
            except Exception:
                continue
    return None

# ---------- АСИНХРОННАЯ ОБЁРТКА ДЛЯ АТОМАРНОЙ ЗАПИСИ ----------
async def async_atomic_json_dump(data, path: str, max_backups=3):
    """Атомарная запись JSON с ротацией бэкапов в отдельном потоке."""
    await asyncio.to_thread(atomic_json_dump_with_backup, data, path, max_backups)


# ==============================================================================
# ШИНА СОБЫТИЙ (EVENT BUS)
# ==============================================================================

class EventBus:
    CRITICAL_EVENTS = frozenset({'trade_closed', 'stop_loss_hit'})

    def __init__(self, max_retries: int = 1):
        self._subscribers: Dict[str, List[Callable[..., Awaitable[None]]]] = defaultdict(list)
        self._max_retries = max_retries
        self._stats = {'published': 0, 'delivered': 0, 'failed': 0}

    def subscribe(self, event_type: str, coro) -> None:
        if coro not in self._subscribers[event_type]:
            self._subscribers[event_type].append(coro)

    def unsubscribe(self, event_type: str, coro) -> None:
        if coro in self._subscribers[event_type]:
            self._subscribers[event_type].remove(coro)

    async def publish(self, event_type: str, **data) -> None:
        self._stats['published'] += 1
        subscribers = list(self._subscribers.get(event_type, []))
        if not subscribers:
            return
        is_critical = event_type in self.CRITICAL_EVENTS
        for coro in subscribers:
            delivered = False
            last_exc = None
            for attempt in range(self._max_retries):
                try:
                    await coro(**data)
                    delivered = True
                    break
                except Exception as e:
                    last_exc = e
                    if attempt < self._max_retries - 1:
                        await asyncio.sleep(0.5 * (attempt + 1))
            if delivered:
                self._stats['delivered'] += 1
            else:
                self._stats['failed'] += 1
                level = logging.CRITICAL if is_critical else logging.ERROR
                logger.log(
                    level,
                    f"🚨 EventBus: {event_type} → "
                    f"{getattr(coro, '__name__', coro)} не доставлено "
                    f"после {self._max_retries} попыток: {last_exc}"
                )

    def get_stats(self) -> Dict:
        return dict(self._stats)


# ==============================================================================
# ГЛОБАЛЬНЫЙ МЕНЕДЖЕР БЛОКИРОВОК (РЕЕНТЕРАБЕЛЬНЫЙ)
# ==============================================================================

class ReentrantLock:
    def __init__(self):
        self._lock = asyncio.Lock()
        self._owner = None
        self._count = 0

    async def acquire(self):
        current = asyncio.current_task()
        if self._owner == current:
            self._count += 1
            return
        await self._lock.acquire()
        self._owner = current
        self._count = 1

    async def release(self):
        current = asyncio.current_task()
        if self._owner != current:
            raise RuntimeError("Lock released by non-owner")
        self._count -= 1
        if self._count == 0:
            self._owner = None
            self._lock.release()

    async def __aenter__(self):
        await self.acquire()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.release()

class GlobalLockManager:
    _locks = {}
    _locks_lock = asyncio.Lock()          # защита создания блокировок
    _order = ['risk', 'positions', 'trades', 'signals', 'capital']

    @classmethod
    async def get_lock(cls, name: str) -> ReentrantLock:
        async with cls._locks_lock:
            if name not in cls._locks:
                cls._locks[name] = ReentrantLock()
            return cls._locks[name]

    @classmethod
    async def acquire(cls, *names: str):
        sorted_names = sorted(names, key=lambda x: cls._order.index(x) if x in cls._order else len(cls._order))
        for name in sorted_names:
            lock = await cls.get_lock(name)
            await lock.acquire()

    @classmethod
    async def release(cls, *names: str):
        sorted_names = sorted(names, key=lambda x: cls._order.index(x) if x in cls._order else len(cls._order), reverse=True)
        for name in sorted_names:
            lock = await cls.get_lock(name)
            await lock.release()

    @classmethod
    @asynccontextmanager
    async def locked(cls, *names: str):
        await cls.acquire(*names)
        try:
            yield
        finally:
            await cls.release(*names)


# ==============================================================================
# ОПРЕДЕЛЕНИЕ УСТРОЙСТВА ДЛЯ ИНФЕРЕНСА
# ==============================================================================

def get_default_device() -> str:
    gpus = tf.config.list_physical_devices('GPU')
    if gpus:
        return '/GPU:0'
    return '/CPU:0'

DEFAULT_DEVICE = get_default_device()
logger.info(f"🔧 TensorFlow будет использовать устройство: {DEFAULT_DEVICE}")

# ==============================================================================
# УНИФИЦИРОВАННЫЙ МЕХАНИЗМ ПОВТОРОВ (RETRY)
# ==============================================================================
async def retry_async(
    func, *args,
    max_attempts: int = 5,
    base_delay: float = 1.0,
    max_delay: float = 10.0,
    retry_exceptions: Tuple = (ccxt.NetworkError, ccxt.RateLimitExceeded, TimeoutError, ConnectionError),
    **kwargs
):
    last_exception = None
    for attempt in range(max_attempts):
        try:
            return await func(*args, **kwargs)
        except retry_exceptions as e:
            last_exception = e
            if attempt == max_attempts - 1:
                raise
            delay = min(max_delay, base_delay * (2 ** attempt))
            jitter = delay * 0.1 * random.random()
            logger.debug(f"Retry {attempt+1}/{max_attempts} for {func.__name__} after {delay:.2f}s")
            await asyncio.sleep(delay + jitter)
    raise last_exception


# ==============================================================================
# УЛУЧШЕННЫЙ ДЕКОРАТОР ПОВТОРНЫХ ПОПЫТОК
# ==============================================================================
def with_retry(
    max_attempts: int = 10,
    base_delay: float = 1.0,
    max_delay: float = 30.0,
    retry_exceptions: Tuple = (ccxt.NetworkError, ccxt.RateLimitExceeded, TimeoutError, ConnectionError),
):
    def decorator(func):
        async def wrapper(*args, **kwargs):
            return await retry_async(
                func, *args,
                max_attempts=max_attempts,
                base_delay=base_delay,
                max_delay=max_delay,
                retry_exceptions=retry_exceptions,
                **kwargs
            )
        return wrapper
    return decorator


# ==============================================================================
# КОНСТАНТЫ
# ==============================================================================

MIN_STOP_INCREMENT_PCT = 0.0010          # 0.1%
MIN_STOP_INCREMENT_ABS = 0.0001          # 0.0001 USDT
MAX_STOP_ABOVE_ENTRY_PCT = 0.003         # 0.3%
MAX_STOP_UPDATE_FAILURES = 3             # попыток обновления стопа
WS_STALE_TIMEOUT = 60                    # секунд бездействия WebSocket
WS_MAX_RECONNECT_ATTEMPTS = 12           # попыток переподключения WS
SNAPSHOT_LOCK_TIMEOUT = 0.5              # секунд на захват блокировки
POSITION_UPDATE_TIMEOUT = 3.0            # секунд на обновление позиции
EMERGENCY_CLOSE_TIMEOUT = 3.0            # секунд на аварийное закрытие

MAX_HOLDING_TIME_HOURS = 6               # часов
MAX_HOLDING_TIME_SECONDS = MAX_HOLDING_TIME_HOURS * 3600  # 21600 сек
MAX_HOLDING_TIME_CHECK_INTERVAL = 60     # секунд между проверками


# ==============================================================================
# ЗАЩИТА МАППИНГА СИМВОЛОВ
# ==============================================================================

def normalize_symbol(symbol: str, add_slash: bool = True) -> str:
    if not symbol:
        return symbol
    if ':' in symbol:
        symbol = symbol.split(':')[0]
    clean = symbol.replace('/', '').upper()

    if clean.endswith('USDT'):
        base = clean[:-4]
        return f"{base}/USDT" if add_slash else clean
    for quote in ('USDC', 'BUSD'):
        if clean.endswith(quote):
            base = clean[:-len(quote)]
            return f"{base}/{quote}" if add_slash else clean
    return clean


@lru_cache(maxsize=500)
def cached_normalize_symbol(symbol: str, add_slash: bool = True) -> str:
    return normalize_symbol(symbol, add_slash)


def clear_symbol_cache():
    cached_normalize_symbol.cache_clear()
    logger.info("Кэш символов очищен")


def get_symbol_cache_stats() -> Dict:
    return {
        'size': cached_normalize_symbol.cache_info().currsize,
        'max_size': cached_normalize_symbol.cache_info().maxsize,
        'hits': cached_normalize_symbol.cache_info().hits,
        'misses': cached_normalize_symbol.cache_info().misses,
        'hit_rate': f"{cached_normalize_symbol.cache_info().hits / max(1, cached_normalize_symbol.cache_info().hits + cached_normalize_symbol.cache_info().misses):.1%}"
    }


def cleanup_symbol_cache():
    stats = get_symbol_cache_stats()
    if stats['size'] > 400:
        logger.debug(f"Symbol cache stats: {stats}")


# ==============================================================================
# КОНСОЛЬНЫЕ ЦВЕТА
# ==============================================================================

class ConsoleColors:
    RESET = "\033[0m"
    GREEN_BRIGHT = "\033[92m"
    GREEN_DIM = "\033[32m"
    RED_BRIGHT = "\033[91m"
    RED_MATTE = "\033[31m"
    YELLOW = "\033[93m"
    BROWN = "\033[33m"
    CYAN = "\033[36m"
    PURPLE_SOFT = "\033[38;5;61m"
    BLUE = "\033[94m"

    @classmethod
    def init_windows(cls):
        if sys.platform == "win32":
            try:
                kernel32 = ctypes.windll.kernel32
                handle = kernel32.GetStdHandle(-11)
                mode = ctypes.c_ulong()
                kernel32.GetConsoleMode(handle, ctypes.byref(mode))
                kernel32.SetConsoleMode(handle, mode.value | 0x0004)
            except Exception:
                pass


# ==============================================================================
# CIRCUIT BREAKER
# ==============================================================================

class CircuitBreaker:
    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        recovery_timeout: int = 60,
        retry_exceptions: Tuple = (ccxt.NetworkError, ccxt.RateLimitExceeded, TimeoutError, ConnectionError)
    ):
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.retry_exceptions = retry_exceptions
        self.failure_count = 0
        self.last_failure_time = 0
        self.state = 'CLOSED'          # CLOSED, OPEN, HALF_OPEN
        self._lock = asyncio.Lock()    # защита от гонок
        self._half_open_probe_taken = False

    async def call(self, func, *args, bypass_open: bool = False, **kwargs):
        async with self._lock:
            if self.state == 'OPEN':
                if bypass_open:
                    pass
                elif time.time() - self.last_failure_time > self.recovery_timeout:
                    self.state = 'HALF_OPEN'
                    self.failure_count = 0
                    self._half_open_probe_taken = False
                    logger.info(f"🔌 Circuit breaker {self.name} → HALF_OPEN")
                else:
                    raise Exception(f"Circuit breaker {self.name} OPEN")

            if self.state == 'HALF_OPEN':
                if bypass_open:
                    pass
                elif getattr(self, '_half_open_probe_taken', False):
                    raise Exception(
                        f"Circuit breaker {self.name} HALF_OPEN (probe in progress)"
                    )
                else:
                    self._half_open_probe_taken = True

        try:
            result = await func(*args, **kwargs)
        except Exception as e:
            if not isinstance(e, self.retry_exceptions):
                async with self._lock:
                    if self.state == 'HALF_OPEN':
                        self._half_open_probe_taken = False
                raise
            async with self._lock:
                self.failure_count += 1
                self.last_failure_time = time.time()
                if self.state == 'HALF_OPEN' or self.failure_count >= self.failure_threshold:
                    self.state = 'OPEN'
                    self.failure_count = max(self.failure_count, self.failure_threshold)
                    self._half_open_probe_taken = False
                    logger.error(
                        f"🔴 Circuit breaker {self.name} разомкнут "
                        f"после {self.failure_count} ошибок"
                    )
            raise

        async with self._lock:
            if self.state == 'HALF_OPEN':
                self.state = 'CLOSED'
                self.failure_count = 0
                self._half_open_probe_taken = False
                logger.info(f"✅ Circuit breaker {self.name} восстановлен")
        return result


# ==============================================================================
# DROPCONNECT LAYER
# ==============================================================================

class DropConnect(layers.Layer):
    def __init__(self, drop_rate=0.08, **kwargs):
        super().__init__(**kwargs)
        self.drop_rate = drop_rate

    def call(self, inputs, training=None):
        if training:
            keep_prob = 1 - self.drop_rate
            mask = tf.cast(tf.random.uniform(tf.shape(inputs)) > self.drop_rate, inputs.dtype)
            return (inputs * mask) / keep_prob
        return inputs

    def get_config(self):
        c = super().get_config()
        c.update({'drop_rate': self.drop_rate})
        return c


# ==============================================================================
# ПЕРСИСТЕНТНЫЙ КЭШ
# ==============================================================================

class PersistentCache:
    def __init__(self, cache_dir='persistent_cache'):
        self.cache_dir = cache_dir
        os.makedirs(cache_dir, exist_ok=True)
        self._memory_cache = {}
        self._locks = {}
        self._locks_lock = asyncio.Lock()

    async def _get_lock(self, key: str) -> asyncio.Lock:
        async with self._locks_lock:
            if key not in self._locks:
                self._locks[key] = asyncio.Lock()
            return self._locks[key]

    def _load_json(self, path):
        with open(path, 'r') as f:
            return json.load(f)

    def _dump_json(self, path, data):
        with open(path, 'w') as f:
            json.dump(data, f)

    async def get_or_fetch(self, key: str, fetcher_func, ttl_seconds: int = 300):
        lock = await self._get_lock(key)
        async with lock:
            disk_path = os.path.join(self.cache_dir, f"{hashlib.md5(key.encode()).hexdigest()}.json")
            if os.path.exists(disk_path):
                age = time.time() - os.path.getmtime(disk_path)
                if age < ttl_seconds:
                    return await asyncio.to_thread(self._load_json, disk_path)
            data = await fetcher_func()
            await asyncio.to_thread(self._dump_json, disk_path, data)
            return data


# ==============================================================================
# КОНФИГУРАЦИЯ
# ==============================================================================

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(BASE_DIR, 'trading_config.json')
DEFAULT_MODEL_PATH = os.path.join(BASE_DIR, 'best_model.keras')

DEFAULT_CONFIG = {
    "model_path": DEFAULT_MODEL_PATH,
    "data_dir": os.path.join(BASE_DIR, 'historical_data_5m_15m_1h_4h'),
    "bull_threshold_strong": 0.55,
    "bull_threshold_watch": 0.42,
    "consensus_min_tf": 3,
}


# ==============================================================================
# FAST CLOSE CONFIG
# ==============================================================================

@dataclass
class FastCloseConfig:
    phase3_close_pct: float = 80.0
    trailing_stop_pct: float = 0.35

    early_exit_return_pct: float = 0.25
    early_exit_max_ms: int = 60_000

    alt_phase1_target_pct: float = 1.0
    # FIX 7: Phase 1 для альтов — 1% за 60 секунд (было 120).
    alt_phase1_max_ms: int = 60_000
    alt_phase2_target_pct: float = 1.0
    alt_phase2_max_ms: int = 60_000
    alt_phase2_fallback_close_pct: float = 70.0
    alt_phase2_fallback_trail_pct: float = 0.25
    alt_phase3_target_pct: float = 1.5
    alt_phase3_max_ms: int = 60_000

    major_phase1_target_pct: float = 0.55
    major_phase1_max_ms: int = 60_000
    major_phase2_target_pct: float = 0.55
    major_phase2_max_ms: int = 60_000
    major_phase2_fallback_close_pct: float = 70.0
    major_phase2_fallback_trail_pct: float = 0.25
    major_phase3_target_pct: float = 1.5
    major_phase3_max_ms: int = 60_000

    phase1_timeout_close_pct: float = 70.0

    def get_config_for_symbol(self, symbol: str, is_top_asset: bool) -> Dict[str, Any]:
        prefix = "major" if is_top_asset else "alt"
        return {
            'phase1_target_pct': getattr(self, f"{prefix}_phase1_target_pct"),
            'phase1_max_ms': getattr(self, f"{prefix}_phase1_max_ms"),
            'phase2_target_pct': getattr(self, f"{prefix}_phase2_target_pct"),
            'phase2_max_ms': getattr(self, f"{prefix}_phase2_max_ms"),
            'phase2_fallback_close_pct': getattr(self, f"{prefix}_phase2_fallback_close_pct"),
            'phase2_fallback_trail_pct': getattr(self, f"{prefix}_phase2_fallback_trail_pct"),
            'phase3_target_pct': getattr(self, f"{prefix}_phase3_target_pct"),
            'phase3_max_ms': getattr(self, f"{prefix}_phase3_max_ms"),
            'phase3_close_pct': self.phase3_close_pct,
            'trailing_stop_pct': self.trailing_stop_pct,
            'early_exit_return_pct': self.early_exit_return_pct,
            'early_exit_max_ms': self.early_exit_max_ms,
            'phase1_timeout_close_pct': self.phase1_timeout_close_pct,
        }

    @classmethod
    def from_integrated_config(cls, config: 'IntegratedConfig') -> 'FastCloseConfig':
        return cls(
            phase3_close_pct=config.fast_close_phase3_close_pct,
            trailing_stop_pct=config.fast_close_trailing_stop_pct,
            early_exit_return_pct=config.fast_close_early_exit_return_pct,
            early_exit_max_ms=config.fast_close_early_exit_max_seconds * 1000,
            alt_phase1_target_pct=config.fast_close_alt_phase1_target_pct,
            alt_phase1_max_ms=config.fast_close_alt_phase1_max_minutes * 60 * 1000,
            alt_phase2_target_pct=config.fast_close_alt_phase2_target_pct,
            alt_phase2_max_ms=config.fast_close_alt_phase2_max_minutes * 60 * 1000,
            alt_phase2_fallback_close_pct=config.fast_close_alt_phase2_fallback_close_pct,
            alt_phase2_fallback_trail_pct=config.fast_close_alt_phase2_fallback_trail_pct,
            alt_phase3_target_pct=config.fast_close_alt_phase3_target_pct,
            alt_phase3_max_ms=config.fast_close_alt_phase3_max_minutes * 60 * 1000,
            major_phase1_target_pct=config.fast_close_major_phase1_target_pct,
            major_phase1_max_ms=config.fast_close_major_phase1_max_minutes * 60 * 1000,
            major_phase2_target_pct=config.fast_close_major_phase2_target_pct,
            major_phase2_max_ms=config.fast_close_major_phase2_max_minutes * 60 * 1000,
            major_phase2_fallback_close_pct=config.fast_close_major_phase2_fallback_close_pct,
            major_phase2_fallback_trail_pct=config.fast_close_major_phase2_fallback_trail_pct,
            major_phase3_target_pct=config.fast_close_major_phase3_target_pct,
            major_phase3_max_ms=config.fast_close_major_phase3_max_minutes * 60 * 1000,
            phase1_timeout_close_pct=config.fast_close_phase1_timeout_close_pct,
        )


# ==============================================================================
# СТАТУСЫ ПОЗИЦИЙ
# ==============================================================================

class PositionStatus(Enum):
    OPEN = "open"
    PARTIAL_TP1 = "partial_tp1"
    TRAILING = "trailing"
    WEAKNESS_CHECK = "weakness_check"
    FAST_CLOSE_PHASE1 = "fast_close_phase1"
    FAST_CLOSE_PHASE2 = "fast_close_phase2"
    FAST_CLOSE_PHASE3 = "fast_close_phase3"
    FAST_CLOSE_TRAILING = "fast_close_trailing"
    FAST_CLOSE_EARLY_EXIT = "fast_close_early_exit"
    CLOSED = "closed"
    ERROR = "error"
    FATAL_ERROR = "fatal_error"


# ==============================================================================
# DATACLASS POSITION
# ==============================================================================

@dataclass
class Position:
    id: str
    symbol: str
    side: str
    entry_price: float
    volume: float
    remaining_volume: float
    stop_loss: float
    take_profit_1: float
    take_profit_2: float
    status: PositionStatus = PositionStatus.OPEN
    created_at: float = field(default_factory=time.time)
    tp1_hit_time: Optional[float] = None
    tp1_hit_price: Optional[float] = None

    weakness_check_started: Optional[float] = None
    weakness_activation_price: Optional[float] = None

    weakness_exited_zone: bool = False
    weakness_return_timer_started: Optional[float] = None

    fast_move_activated: bool = False
    fast_move_start_time: Optional[float] = None
    fast_move_start_price: Optional[float] = None

    fast_close_phase: int = 0
    fast_close_phase_start_time: Optional[float] = None
    fast_close_phase_start_price: Optional[float] = None
    fast_close_phase1_completed: bool = False
    fast_close_phase2_completed: bool = False
    fast_close_phase3_completed: bool = False
    fast_close_initial_target_pct: float = 0.0
    fast_close_fallback_activated: bool = False
    fast_close_trailing_stop: Optional[float] = None
    fast_close_trailing_highest: Optional[float] = None
    fast_close_trailing_lowest: Optional[float] = None

    tp1_hit: bool = False
    tp2_hit: bool = False
    breakeven_activated: bool = False

    stop_order_id: Optional[str] = None
    tp1_order_id: Optional[str] = None
    tp2_order_id: Optional[str] = None
    position_type: str = 'normal'

    last_update_time: float = field(default_factory=time.time)

    _last_trailing_update: float = field(default_factory=time.monotonic, repr=False)
    _last_stop_update_time: float = field(default_factory=time.time, repr=False)
    stop_update_failure_count: int = 0

    max_holding_time_seconds: float = 21600.0
    holding_time_warning_logged: bool = False

    _last_logged_price: Optional[float] = field(default=None, repr=False)
    _last_logged_time: float = field(default_factory=time.time, repr=False)

    _last_holding_check_time: float = field(default=0.0, repr=False)

    exited_with_loss: bool = False

    alt_protection_applied: bool = False
    alt_tp1_tolerance_triggered: bool = False
    alt_tp1_tolerance_timestamp: Optional[float] = None
    alt_early_profit_triggered: bool = False
    alt_early_profit_timestamp: Optional[float] = None
    alt_early_profit_min_move_pct: Optional[float] = None
    alt_post_tp1_stall_triggered: bool = False
    alt_post_tp1_stall_timestamp: Optional[float] = None
    alt_post_tp1_stall_min_move_pct: Optional[float] = None

    entry_zone_touch_count: int = 0
    entry_zone_touch_timestamps: List[float] = field(default_factory=list)
    entry_zone_last_touch_time: Optional[float] = None
    entry_zone_touch_active: bool = False


    _entry_zone_last_touch_monotonic: Optional[float] = field(default=None, repr=False)
    _entry_zone_triggered: bool = field(default=False, repr=False)
    _neutral_close: bool = field(default=False, repr=False)

    _trade_recorded: bool = field(default=False, repr=False)
    _full_trade_recorded: bool = field(default=False, repr=False)
    _recorded_volume: float = field(default=0.0, repr=False)
    _error_info: str = field(default="", repr=False)

    _closing_in_progress: bool = field(default=False, repr=False)
    _error_time: Optional[float] = field(default=None, repr=False)
    _last_error_retry: Optional[float] = field(default=None, repr=False)
    _retry_task_active: bool = field(default=False, repr=False)

    _fast_close_phase_transitioned: bool = field(default=False, repr=False)

    _alt_early_profit_cooldown: Optional[float] = field(default=None, repr=False)
    _alt_tp1_tolerance_cooldown: Optional[float] = field(default=None, repr=False)
    _alt_post_tp1_stall_cooldown: Optional[float] = field(default=None, repr=False)

    fast_close_retry_count: int = 0
    fast_close_last_retry_time: Optional[float] = None

    # Монотонные поля для измерения интервалов
    _created_monotonic: float = field(default_factory=time.monotonic, repr=False)
    _tp1_hit_monotonic: Optional[float] = field(default=None, repr=False)
    _weakness_check_started_monotonic: Optional[float] = field(default=None, repr=False)
    _weakness_return_timer_started_monotonic: Optional[float] = field(default=None, repr=False)
    _fast_close_phase_start_monotonic: Optional[float] = field(default=None, repr=False)
    _entry_zone_touch_timestamps_monotonic: List[float] = field(default_factory=list, repr=False)

    # счётчик для FATAL_ERROR
    _fatal_retry_count: int = field(default=0, repr=False)

    # ID лимитных ордеров на закрытие, которые не удалось отменить
    _orphan_order_ids: List[str] = field(default_factory=list, repr=False)

    # ---- Статический метод для пересчёта монотонных полей ----
    @staticmethod
    def recalc_monotonic_fields(position: 'Position') -> None:
        now = time.time()
        now_mono = time.monotonic()
        # _created_monotonic
        if position.created_at:
            position._created_monotonic = now_mono - (now - position.created_at)
        # _tp1_hit_monotonic
        if position.tp1_hit_time:
            position._tp1_hit_monotonic = now_mono - (now - position.tp1_hit_time)
        # _weakness_check_started_monotonic
        if position.weakness_check_started:
            position._weakness_check_started_monotonic = now_mono - (now - position.weakness_check_started)
        # _weakness_return_timer_started_monotonic
        if position.weakness_return_timer_started:
            position._weakness_return_timer_started_monotonic = now_mono - (now - position.weakness_return_timer_started)
        # _fast_close_phase_start_monotonic
        if position.fast_close_phase_start_time:
            position._fast_close_phase_start_monotonic = now_mono - (now - position.fast_close_phase_start_time)
        # _entry_zone_touch_timestamps_monotonic – пересчитываем из wall-clock
        if position.entry_zone_touch_timestamps:
            new_mono_list = []
            for ts in position.entry_zone_touch_timestamps:
                new_mono_list.append(now_mono - (now - ts))
            position._entry_zone_touch_timestamps_monotonic = new_mono_list
        else:
            position._entry_zone_touch_timestamps_monotonic = []
            position.entry_zone_touch_active = False
            position.entry_zone_touch_count = 0
        # _entry_zone_last_touch_monotonic
        if position.entry_zone_last_touch_time:
            position._entry_zone_last_touch_monotonic = (
                now_mono - (now - position.entry_zone_last_touch_time)
            )

    def get_phase_elapsed_ms(self) -> int:
        if self._fast_close_phase_start_monotonic is None:
            return 0
        return int((time.monotonic() - self._fast_close_phase_start_monotonic) * 1000)

    def is_phase_expired(self, max_ms: int) -> bool:
        if self._fast_close_phase_start_monotonic is None or max_ms <= 0:
            return False
        return self.get_phase_elapsed_ms() >= max_ms

    def start_phase(self, phase: int) -> None:
        self.fast_close_phase = phase
        self.fast_close_phase_start_time = time.time()
        self._fast_close_phase_start_monotonic = time.monotonic()
        self._fast_close_phase_transitioned = False

    def reset_phase_timer(self) -> None:
        self.fast_close_phase_start_time = time.time()
        self._fast_close_phase_start_monotonic = time.monotonic()

    def get_holding_time_seconds(self) -> float:
        return time.monotonic() - self._created_monotonic

    def is_holding_time_exceeded(self) -> bool:
        return self.get_holding_time_seconds() >= self.max_holding_time_seconds

    def get_holding_time_remaining_seconds(self) -> float:
        remaining = self.max_holding_time_seconds - self.get_holding_time_seconds()
        return max(0, remaining)

    def should_log_price_change(self, new_price: float) -> bool:
        if self._last_logged_price is None:
            self._last_logged_price = new_price
            self._last_logged_time = time.time()
            return True
        pct_change = abs(new_price - self._last_logged_price) / self._last_logged_price
        if pct_change > 0.001 or time.time() - self._last_logged_time > 5:
            self._last_logged_price = new_price
            self._last_logged_time = time.time()
            return True
        return False


# ==============================================================================
# DATACLASS TRAILINGPOSITION
# ==============================================================================

@dataclass
class TrailingPosition:
    id: str
    parent_id: str
    symbol: str
    side: str
    entry_price: float
    volume: float
    current_stop: float
    step: float
    highest_price: float
    lowest_price: float
    created_at: float = field(default_factory=time.time)
    trailing_order_id: Optional[str] = None
    closed_at: Optional[float] = None
    last_update_time: float = field(default_factory=time.time)
    update_failure_count: int = 0
    is_closing: bool = False
    last_stop_update_time: float = 0.0
    stop_update_attempts: int = 0
    parent_tp1_hit: bool = False
    parent_tp2_hit: bool = False
    parent_fast_close_phase: int = 0
    close_attempts: int = 0
    _retry_active: bool = field(default=False, repr=False)
    _retry_task: Optional[asyncio.Task] = field(default=None, repr=False)
    _trade_recorded: bool = field(default=False, repr=False)


@dataclass
class TradeRecord:
    timestamp: float
    symbol: str
    side: str
    entry_price: float
    exit_price: float
    volume: float
    pnl_percent: float
    pnl_usdt: float


# ==============================================================================
# ТРЕКЕР ИСТОРИИ СДЕЛОК ПО СИМВОЛАМ
# ==============================================================================

@dataclass
class SymbolTradeRecord:
    timestamp: float
    outcome: str
    pnl_percent: float
    tp1_hit: bool = False
    tp2_hit: bool = False
    breakeven_activated: bool = False
    full_realization: bool = False


class SymbolTradeHistoryTracker:
    STATE_FILE = os.path.join(BASE_DIR, "symbol_trade_history.json")

    def __init__(self, config: Optional['IntegratedConfig'] = None):
        self.config = config
        self.history: Dict[str, List[SymbolTradeRecord]] = {}
        self._lock = None  # будет инициализирован асинхронно
        self._save_pending = False
        self._last_save = 0
        self._save_delay = 5
        self.cooldowns: Dict[str, float] = {}
        self.reduce_volume_flags: Dict[str, bool] = {}
        self.volume_reduction_expiry: Dict[str, float] = {}
        self._save_tasks: List[asyncio.Task] = []
        self._load_state()

    async def _get_lock(self):
        if self._lock is None:
            self._lock = await GlobalLockManager.get_lock('trades')
        return self._lock

    async def _save_state_async(self):
        lock = await self._get_lock()
        async with lock:
            now = time.time()

            for sym in list(self.cooldowns.keys()):
                if self.cooldowns[sym] <= now:
                    del self.cooldowns[sym]
            for sym in list(self.volume_reduction_expiry.keys()):
                if self.volume_reduction_expiry[sym] <= now:
                    del self.volume_reduction_expiry[sym]
                    self.reduce_volume_flags.pop(sym, None)

            state = {}
            for symbol, records in self.history.items():
                state[symbol] = [
                    {
                        'timestamp': r.timestamp,
                        'outcome': r.outcome,
                        'pnl_percent': r.pnl_percent,
                        'tp1_hit': r.tp1_hit,
                        'tp2_hit': r.tp2_hit,
                        'breakeven_activated': r.breakeven_activated,
                        'full_realization': r.full_realization
                    }
                    for r in records[-50:]
                ]
            state['_cooldowns'] = dict(self.cooldowns)
            state['_reduce_volume_flags'] = {sym: flag for sym, flag in self.reduce_volume_flags.items() if flag}
            state['_volume_reduction_expiry'] = dict(self.volume_reduction_expiry)
            await async_atomic_json_dump(state, self.STATE_FILE)

    async def save_state(self):
        await self._save_state_async()

    def _load_state(self):
        state = safe_json_load(self.STATE_FILE)
        if state is None:
            return
        try:
            now = time.time()
            for symbol, records in state.items():
                if symbol.startswith('_'):
                    continue
                self.history[symbol] = []
                for r in records:
                    if now - r['timestamp'] < 48 * 3600:
                        self.history[symbol].append(SymbolTradeRecord(
                            timestamp=r['timestamp'],
                            outcome=r['outcome'],
                            pnl_percent=r['pnl_percent'],
                            tp1_hit=r.get('tp1_hit', False),
                            tp2_hit=r.get('tp2_hit', False),
                            breakeven_activated=r.get('breakeven_activated', False),
                            full_realization=r.get('full_realization', False)
                        ))
            cooldowns = state.get('_cooldowns', {})
            self.cooldowns = {sym: ts for sym, ts in cooldowns.items() if ts > now}
            reduce_flags = state.get('_reduce_volume_flags', {})
            self.reduce_volume_flags = {sym: flag for sym, flag in reduce_flags.items() if flag}
            expiry = state.get('_volume_reduction_expiry', {})
            self.volume_reduction_expiry = {sym: ts for sym, ts in expiry.items() if ts > now}
            for sym in list(self.reduce_volume_flags.keys()):
                if sym not in self.volume_reduction_expiry or self.volume_reduction_expiry[sym] <= now:
                    self.reduce_volume_flags[sym] = False
                    del self.reduce_volume_flags[sym]
        except Exception as e:
            logger.error(f"Ошибка загрузки истории сделок: {e}")

    def _get_trades_last_24h_unlocked(self, symbol: str) -> List[SymbolTradeRecord]:
        now = time.time()
        cutoff = now - 86400
        records = self.history.get(symbol, [])
        return [r for r in records if r.timestamp > cutoff]

    def _has_loss_in_last_24h_unlocked(self, symbol: str) -> bool:
        return any(t.outcome == 'loss' for t in self._get_trades_last_24h_unlocked(symbol))

    async def get_trades_last_24h(self, symbol: str) -> List[SymbolTradeRecord]:
        lock = await self._get_lock()
        async with lock:
            return self._get_trades_last_24h_unlocked(symbol)

    async def has_loss_in_last_24h(self, symbol: str) -> bool:
        lock = await self._get_lock()
        async with lock:
            return self._has_loss_in_last_24h_unlocked(symbol)

    async def get_win_trades_count_last_24h(self, symbol: str) -> int:
        lock = await self._get_lock()
        async with lock:
            trades = self._get_trades_last_24h_unlocked(symbol)
            return sum(1 for t in trades if t.outcome == 'win')

    async def get_loss_trades_count_last_24h(self, symbol: str) -> int:
        lock = await self._get_lock()
        async with lock:
            trades = self._get_trades_last_24h_unlocked(symbol)
            return sum(1 for t in trades if t.outcome == 'loss')

    async def get_total_trades_count_last_24h(self, symbol: str) -> int:
        lock = await self._get_lock()
        async with lock:
            return len(self._get_trades_last_24h_unlocked(symbol))

    async def can_open_new_trade(self, symbol: str) -> Tuple[bool, str, float]:
        lock = await self._get_lock()
        async with lock:
            now = time.time()

            if symbol in self.cooldowns:
                if now < self.cooldowns[symbol]:
                    remaining_min = int((self.cooldowns[symbol] - now) / 60)
                    return False, f"Кулдаун {symbol} (осталось {remaining_min} мин)", 0.0
                else:
                    del self.cooldowns[symbol]

            volume_mult = 1.0
            if symbol in self.volume_reduction_expiry:
                if now < self.volume_reduction_expiry[symbol]:
                    volume_mult = 0.7
                else:
                    del self.volume_reduction_expiry[symbol]
                    self.reduce_volume_flags.pop(symbol, None)

            trades = self._get_trades_last_24h_unlocked(symbol)
            total_trades = len(trades)
            max_per_symbol = (
                getattr(self.config, 'max_trades_per_symbol_24h', 3)
                if self.config is not None else 3
            )
            max_per_symbol_no_loss = (
                getattr(self.config, 'max_trades_per_symbol_no_loss_24h', 2)
                if self.config is not None else 2
            )
            has_loss = any(t.outcome == 'loss' for t in trades)
            limit = max_per_symbol if has_loss else max_per_symbol_no_loss
            if total_trades >= limit:
                if has_loss:
                    return False, (
                        f"Лимит {limit} сделок за 24ч по {symbol} после "
                        f"стоп-лосса (сделок: {total_trades})"
                    ), 0.0
                return False, (
                    f"Лимит {limit} сделок за 24ч по {symbol} для "
                    f"прибыльных серий (сделок: {total_trades})"
                ), 0.0
            return True, "OK", volume_mult

    async def record_trade_opened(self, symbol: str):
        lock = await self._get_lock()
        async with lock:
            logger.debug(f"📝 Записано открытие сделки по {symbol}")

    async def record_trade_closed(self, symbol: str, pnl_percent: float,
                                  tp1_hit: bool = False, tp2_hit: bool = False,
                                  breakeven_activated: bool = False,
                                  full_realization: bool = False):
        lock = await self._get_lock()
        async with lock:
            if symbol not in self.history:
                self.history[symbol] = []
            outcome = 'loss' if pnl_percent < 0 else 'win'
            record = SymbolTradeRecord(
                timestamp=time.time(),
                outcome=outcome,
                pnl_percent=pnl_percent,
                tp1_hit=tp1_hit,
                tp2_hit=tp2_hit,
                breakeven_activated=breakeven_activated,
                full_realization=full_realization
            )
            self.history[symbol].append(record)
            cutoff = time.time() - 48 * 3600
            self.history[symbol] = [r for r in self.history[symbol] if r.timestamp > cutoff]
            if full_realization:
                now = time.time()
                self.cooldowns[symbol] = now + 3 * 3600
                self.volume_reduction_expiry[symbol] = now + 6 * 3600
                self.reduce_volume_flags[symbol] = True
                logger.info(f"⏳ {symbol}: полная реализация, кулдаун 3ч, затем 3ч объём -30%")
            outcome_text = "ПРИБЫЛЬ" if outcome == 'win' else "СТОП-ЛОСС"
            logger.info(f"📊 {symbol}: {outcome_text} {pnl_percent:+.2f}% | TP1:{tp1_hit} TP2:{tp2_hit} BE:{breakeven_activated} Full:{full_realization}")

        task = asyncio.create_task(self._save_state_async())
        self._save_tasks.append(task)
        task.add_done_callback(lambda t: self._save_tasks.remove(t) if t in self._save_tasks else None)

    async def get_stats(self, symbol: str = None) -> Dict:
        lock = await self._get_lock()
        async with lock:
            if symbol:
                trades = self._get_trades_last_24h_unlocked(symbol)
                max_per_symbol = (
                    getattr(self.config, 'max_trades_per_symbol_24h', 3)
                    if self.config is not None else 3
                )
                max_per_symbol_no_loss = (
                    getattr(self.config, 'max_trades_per_symbol_no_loss_24h', 2)
                    if self.config is not None else 2
                )
                has_loss = self._has_loss_in_last_24h_unlocked(symbol)
                limit = max_per_symbol if has_loss else max_per_symbol_no_loss
                can_open = (
                    not (symbol in self.cooldowns and time.time() < self.cooldowns[symbol])
                    and len(trades) < limit
                )
                return {
                    'symbol': symbol,
                    'total_24h': len(trades),
                    'wins_24h': sum(1 for t in trades if t.outcome == 'win'),
                    'losses_24h': sum(1 for t in trades if t.outcome == 'loss'),
                    'has_loss': has_loss,
                    'can_trade': can_open
                }
            else:
                stats = {}
                for sym in self.history:
                    stats[sym] = await self.get_stats(sym)
                return stats

    async def clear_history(self, symbol: str = None):
        lock = await self._get_lock()
        async with lock:
            if symbol:
                self.history.pop(symbol, None)
            else:
                self.history.clear()
            await self._save_state_async()

    async def wait_for_save_tasks(self):
        if self._save_tasks:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*self._save_tasks, return_exceptions=True),
                    timeout=10.0
                )
            except asyncio.TimeoutError:
                logger.warning("Таймаут ожидания задач сохранения истории (10с)")
            for task in self._save_tasks:
                if not task.done():
                    task.cancel()


# ==============================================================================
# КЛАСС ДЕГРАДАЦИИ СИГНАЛОВ
# ==============================================================================

@dataclass
class SignalRecord:
    timestamp: float
    score: float
    side: str
    trust: float


class SignalDegradationTracker:
    STATE_FILE = os.path.join(BASE_DIR, "signal_degradation_state.json")
    AGE_TRUST_LEVELS = [
        (15, 1.00),
        (30, 0.85),
        (45, 0.70),
        (60, 0.50),
        (75, 0.30),
        (90, 0.15),
        (float('inf'), 0.00)
    ]

    def __init__(self, degradation_window_seconds=3600, recovery_window_seconds=3600,
                 min_diff_high=0.16, min_diff_medium=0.14, min_diff_low=0.12,
                 curr_threshold=0.80):
        self.degradation_window = degradation_window_seconds
        self.recovery_window = recovery_window_seconds
        self.min_diff_high = min_diff_high
        self.min_diff_medium = min_diff_medium
        self.min_diff_low = min_diff_low
        self.curr_threshold = curr_threshold
        self.signals: Dict[str, SignalRecord] = {}
        self.peaks: Dict[str, Dict] = {}
        self.signal_history: Dict[str, deque] = {}
        self.degradation_record: Dict[str, Dict] = {}
        self.max_history = 100
        self._lock = None
        self._load_state()

    async def _get_lock(self):
        if self._lock is None:
            self._lock = await GlobalLockManager.get_lock('signals')
        return self._lock

    def _get_min_diff(self, prev: float) -> float:
        if prev >= 0.94:
            return self.min_diff_high
        elif prev >= 0.90:
            return self.min_diff_medium
        else:
            return self.min_diff_low

    def _check_degradation(self, peak: float, curr: float, dt_since_peak: float) -> bool:
        if dt_since_peak > self.degradation_window:
            return False
        if curr > self.curr_threshold:
            return False
        return (peak - curr) >= self._get_min_diff(peak)

    def _check_recovery(self, curr: float, degradation_time: float) -> bool:
        now = time.time()
        if now - degradation_time > self.recovery_window:
            return False
        return curr >= self.curr_threshold

    def _get_trust_coefficient(self, age_seconds: float) -> float:
        age_minutes = age_seconds / 60
        for max_min, coef in self.AGE_TRUST_LEVELS:
            if age_minutes <= max_min:
                return coef
        return 0.00

    async def _save_state(self):
        lock = await self._get_lock()
        async with lock:
            def _sync_save():
                state = {
                    'signals': {
                        sym: {'timestamp': rec.timestamp, 'score': rec.score,
                              'side': rec.side, 'trust': rec.trust}
                        for sym, rec in self.signals.items()
                    },
                    'peaks': self.peaks,
                    'degradation_record': self.degradation_record
                }
                atomic_json_dump_with_backup(state, self.STATE_FILE)
            await asyncio.to_thread(_sync_save)

    def _load_state(self):
        state = safe_json_load(self.STATE_FILE)
        if state is None:
            return
        try:
            now = time.time()
            for sym, data in state.get('signals', {}).items():
                if now - data['timestamp'] < 86400:
                    self.signals[sym] = SignalRecord(
                        timestamp=data['timestamp'],
                        score=data['score'],
                        side=data['side'],
                        trust=data['trust']
                    )
            self.peaks = state.get('peaks', {})
            cutoff = now - self.degradation_window * 2
            self.peaks = {k: v for k, v in self.peaks.items()
                          if v.get('peak_time', 0) > cutoff}
            self.degradation_record = state.get('degradation_record', {})
            cutoff_degrad = now - 7200
            self.degradation_record = {k: v for k, v in self.degradation_record.items()
                                       if v.get('timestamp', 0) > cutoff_degrad}
        except Exception as e:
            logger.error(f"Ошибка загрузки состояния деградации: {e}")

    async def update_signal(self, symbol: str, score: float, side: str) -> float:
        lock = await self._get_lock()
        async with lock:
            return await self._update_signal_unlocked(symbol, score, side)

    async def get_signal_info(self, symbol: str) -> Optional[Dict]:
        lock = await self._get_lock()
        async with lock:
            if symbol not in self.signals:
                return None
            rec = self.signals[symbol]
            age = time.time() - rec.timestamp
            is_degraded = symbol in self.degradation_record
            peak_info = self.peaks.get(symbol, {})
            return {
                'score': rec.score,
                'side': rec.side,
                'trust': rec.trust,
                'age_seconds': age,
                'is_degraded': is_degraded,
                'degradation_info': self.degradation_record.get(symbol),
                'peak': peak_info.get('peak'),
                'peak_time': peak_info.get('peak_time')
            }

    async def get_score_with_trust(self, symbol: str, raw_score: float, side: str) -> Tuple[float, float]:
        lock = await self._get_lock()
        async with lock:
            trust = await self._update_signal_unlocked(symbol, raw_score, side)
            return raw_score * trust, trust

    async def _update_signal_unlocked(self, symbol: str, score: float, side: str) -> float:
        now = time.time()

        if symbol not in self.signal_history:
            self.signal_history[symbol] = deque(maxlen=self.max_history)
        self.signal_history[symbol].append(SignalRecord(now, score, side, 0))

        if symbol not in self.peaks:
            self.peaks[symbol] = {'peak': score, 'peak_time': now}
        else:
            peak_data = self.peaks[symbol]
            if now - peak_data['peak_time'] > self.degradation_window:
                peak_data['peak'] = score
                peak_data['peak_time'] = now
            elif score > peak_data['peak']:
                peak_data['peak'] = score
                peak_data['peak_time'] = now

        current = self.signals.get(symbol)
        if current is None:
            self.signals[symbol] = SignalRecord(now, score, side, 1.0)
            return 1.0

        if current.side != side:
            logger.info(f"🔄 Смена стороны {symbol}: {current.side} → {side}, сброс")
            if symbol in self.degradation_record:
                del self.degradation_record[symbol]
            self.signals[symbol] = SignalRecord(now, score, side, 1.0)
            self.peaks[symbol] = {'peak': score, 'peak_time': now}
            return 1.0

        peak = self.peaks[symbol]['peak']
        peak_time = self.peaks[symbol]['peak_time']
        dt_since_peak = now - peak_time

        if self._check_degradation(peak, score, dt_since_peak):
            self.degradation_record[symbol] = {
                'timestamp': now,
                'peak_before': peak,
                'score_after': score,
                'time_since_peak': dt_since_peak
            }
            logger.warning(f"⚠️ ДЕГРАДАЦИЯ {symbol}: пик {peak:.2%} → {score:.2%} за {dt_since_peak//60} мин")
            self.signals[symbol] = SignalRecord(now, score, side, 0.0)
            return 0.0

        if symbol in self.degradation_record:
            degradation_time = self.degradation_record[symbol]['timestamp']
            if self._check_recovery(score, degradation_time):
                recovery_time = now - degradation_time
                logger.info(f"✅ ВОССТАНОВЛЕНИЕ {symbol}: "
                            f"{self.degradation_record[symbol]['score_after']:.2%} → {score:.2%} "
                            f"за {recovery_time//60} мин")
                del self.degradation_record[symbol]
                age = now - current.timestamp
                trust = self._get_trust_coefficient(age)
                if score - current.score > 0.10 and age < 1800:
                    trust = min(1.0, trust + 0.10)
                self.signals[symbol] = SignalRecord(now, score, side, trust)
                return trust
            else:
                self.signals[symbol] = SignalRecord(now, score, side, 0.0)
                return 0.0

        age = now - current.timestamp
        trust = self._get_trust_coefficient(age)
        if score - current.score > 0.10 and age < 1800:
            trust = min(1.0, trust + 0.10)
        self.signals[symbol] = SignalRecord(now, score, side, trust)
        return trust


# ==============================================================================
# FAST CLOSE MANAGER
# ==============================================================================

class FastCloseManager:

    def __init__(self, config: FastCloseConfig, top_assets: List[str]):
        self.config = config
        self.top_assets_normalized = [cached_normalize_symbol(s) for s in top_assets]
        self.early_exit_return_pct = config.early_exit_return_pct
        self.early_exit_max_ms = config.early_exit_max_ms

    def is_top_asset(self, symbol: str) -> bool:
        return cached_normalize_symbol(symbol) in self.top_assets_normalized

    def get_asset_config(self, symbol: str) -> Dict[str, Any]:
        return self.config.get_config_for_symbol(symbol, self.is_top_asset(symbol))

    def calculate_move_percent(self, entry_price: float, current_price: float, side: str) -> float:
        if side == 'buy':
            return (current_price - entry_price) / entry_price * 100
        else:
            return (entry_price - current_price) / entry_price * 100

    def calculate_move_from_point(self, start_price: float, current_price: float, side: str) -> float:
        if side == 'buy':
            return (current_price - start_price) / start_price * 100
        else:
            return (start_price - current_price) / start_price * 100


    def check_phase2(
        self,
        position: Position,
        current_price: float,
        asset_config: Dict[str, Any]
    ) -> Tuple[bool, bool, Optional[Dict]]:
        if position.fast_close_phase_start_time is None:
            return False, False, None

        elapsed_ms = position.get_phase_elapsed_ms()

        move_pct = self.calculate_move_from_point(
            position.fast_close_phase_start_price,
            current_price,
            position.side
        )

        if move_pct >= asset_config['phase2_target_pct']:
            return True, False, None

        if elapsed_ms >= asset_config['phase2_max_ms']:
            fallback_info = {
                'close_pct': asset_config['phase2_fallback_close_pct'],
                'trail_pct': asset_config['phase2_fallback_trail_pct']
            }
            logger.info(f"⏱️ FAST CLOSE {position.symbol}: Фаза 2 таймаут, активация fallback")
            return False, True, fallback_info

        return False, False, None

    def check_phase3(
        self,
        position: Position,
        current_price: float,
        asset_config: Dict[str, Any]
    ) -> Tuple[bool, Optional[Dict]]:
        if position.fast_close_phase_start_time is None:
            return False, None

        elapsed_ms = position.get_phase_elapsed_ms()

        move_pct = self.calculate_move_from_point(
            position.fast_close_phase_start_price,
            current_price,
            position.side
        )

        if move_pct >= asset_config['phase3_target_pct']:
            close_info = {
                'close_pct': asset_config['phase3_close_pct'],
                'trail_pct': asset_config['trailing_stop_pct']
            }
            total_move = self.calculate_move_percent(position.entry_price, current_price, position.side)
            logger.info(f"🎯 FAST CLOSE {position.symbol}: Фаза 3 цель достигнута! Движение от входа: {total_move:.2f}%")
            return True, close_info

        if elapsed_ms >= asset_config['phase3_max_ms']:
            close_info = {
                'close_pct': asset_config['phase3_close_pct'],
                'trail_pct': asset_config['trailing_stop_pct']
            }
            logger.info(f"⏱️ FAST CLOSE {position.symbol}: Фаза 3 таймаут, фиксация {asset_config['phase3_close_pct']}%")
            return True, close_info

        return False, None

    def update_trailing_stop(
        self,
        position: Position,
        current_price: float,
        trail_pct: float
    ) -> Tuple[bool, Optional[float]]:
        if position.fast_close_trailing_highest is None:
            position.fast_close_trailing_highest = current_price
            position.fast_close_trailing_lowest = current_price

            if position.side == 'buy':
                position.fast_close_trailing_stop = current_price * (1 - trail_pct / 100)
            else:
                position.fast_close_trailing_stop = current_price * (1 + trail_pct / 100)
            return True, position.fast_close_trailing_stop

        if position.side == 'buy':
            if current_price > position.fast_close_trailing_highest:
                position.fast_close_trailing_highest = current_price
                new_stop = current_price * (1 - trail_pct / 100)
                if new_stop > position.fast_close_trailing_stop:
                    position.fast_close_trailing_stop = new_stop
                    return True, position.fast_close_trailing_stop
        else:
            if current_price < position.fast_close_trailing_lowest:
                position.fast_close_trailing_lowest = current_price
                new_stop = current_price * (1 + trail_pct / 100)
                if new_stop < position.fast_close_trailing_stop:
                    position.fast_close_trailing_stop = new_stop
                    return True, position.fast_close_trailing_stop

        return False, position.fast_close_trailing_stop

    def check_early_exit(
        self,
        position: Position,
        current_price: float,
        asset_config: Dict[str, Any]
    ) -> Tuple[bool, Optional[str]]:
        if position.fast_close_phase != 1:
            return False, None

        if position.fast_close_phase_start_time is None:
            return False, None

        elapsed_ms = position.get_phase_elapsed_ms()
        early_exit_max_ms = asset_config.get('early_exit_max_ms', self.early_exit_max_ms)
        if not early_exit_max_ms or early_exit_max_ms <= 0:
            return False, None
        if elapsed_ms >= early_exit_max_ms:
            return False, None

        current_move_pct = self.calculate_move_percent(position.entry_price, current_price, position.side)
        return_pct = asset_config.get('early_exit_return_pct', self.early_exit_return_pct)

        if position.side == 'buy':
            is_in_exit_zone = (current_price >= position.entry_price and
                               current_price <= position.entry_price * (1 + return_pct / 100))
        else:
            is_in_exit_zone = (current_price <= position.entry_price and
                               current_price >= position.entry_price * (1 - return_pct / 100))

        if is_in_exit_zone and current_move_pct > 0:
            return True, f"Ранний выход: движение от входа {current_move_pct:.2f}% (прошло {elapsed_ms:.0f} мс в Фазе 1, лимит {early_exit_max_ms} мс)"
        return False, None

    def get_phase_elapsed_ms_safe(self, position: Position) -> int:
        return position.get_phase_elapsed_ms()

    def is_phase_expired_safe(self, position: Position, max_ms: int) -> bool:
        return position.is_phase_expired(max_ms)


# ==============================================================================
# ЗАЩИТА ОТ ОДНОНАПРАВЛЕННЫХ СИГНАЛОВ (One-Sided Signal Guard)
# ==============================================================================

@dataclass
class SignalDirectionRecord:
    timestamp: float
    side: str
    symbol: str
    score: float


class OneSidedSignalGuard:
    STATE_FILE = os.path.join(BASE_DIR, "one_sided_signal_guard.json")
    LOOKBACK_HOURS = 48
    COOLDOWN_HOURS = 24
    MIN_SIGNALS_TO_TRIGGER = 2
    MIN_SCORE_TO_RECORD = 55.0

    def __init__(self):
        self._lock = None
        self._save_scheduled = False
        self._signal_history: List[SignalDirectionRecord] = []
        self._guard_active = False
        self._guard_activated_at = 0.0
        self._guard_expires_at = 0.0
        self._volume_reduction_active = False
        self._volume_reduction_until = 0.0
        self._last_check_time = 0.0
        self._guard_triggered_signal_info = None
        self._load_state_sync()

    async def _get_lock(self):
        if self._lock is None:
            self._lock = await GlobalLockManager.get_lock('signals')
        return self._lock

    async def _save_state_async(self):
        lock = await self._get_lock()
        async with lock:
            try:
                def _sync_save():
                    state = {
                        'signal_history': [
                            {
                                'timestamp': r.timestamp,
                                'side': r.side,
                                'symbol': r.symbol,
                                'score': r.score
                            }
                            for r in self._signal_history[-500:]
                        ],
                        'guard_active': self._guard_active,
                        'guard_activated_at': self._guard_activated_at,
                        'guard_expires_at': self._guard_expires_at,
                        'volume_reduction_active': self._volume_reduction_active,
                        'volume_reduction_until': self._volume_reduction_until,
                        'guard_triggered_signal_info': self._guard_triggered_signal_info
                    }
                    atomic_json_dump_with_backup(state, self.STATE_FILE)
                await asyncio.to_thread(_sync_save)
            except Exception as e:
                logger.error(f"Ошибка сохранения состояния OneSidedSignalGuard: {e}")

    def _load_state_sync(self):
        state = safe_json_load(self.STATE_FILE)
        if state is None:
            return
        try:
            now = time.time()
            self._signal_history = []
            for r in state.get('signal_history', []):
                self._signal_history.append(SignalDirectionRecord(
                    timestamp=r['timestamp'],
                    side=r['side'],
                    symbol=r['symbol'],
                    score=r['score']
                ))
            self._guard_active = state.get('guard_active', False)
            self._guard_activated_at = state.get('guard_activated_at', 0)
            self._guard_expires_at = state.get('guard_expires_at', 0)
            self._volume_reduction_active = state.get('volume_reduction_active', False)
            self._volume_reduction_until = state.get('volume_reduction_until', 0)
            self._guard_triggered_signal_info = state.get('guard_triggered_signal_info')
        except Exception as e:
            logger.error(f"Ошибка загрузки состояния OneSidedSignalGuard: {e}")

    async def _update_state_unlocked(self) -> bool:
        now = time.time()
        changed = False
        if self._guard_active and now >= self._guard_expires_at:
            self._guard_active = False
            self._volume_reduction_active = True
            self._volume_reduction_until = now + 24 * 3600
            logger.warning(f"🛡️ OneSidedSignalGuard: РЕЖИМ ОЖИДАНИЯ ЗАВЕРШЁН")
            logger.warning(f"🛡️ OneSidedSignalGuard: АКТИВИРОВАНО СНИЖЕНИЕ ОБЪЁМА НА 30%")
            changed = True
        if self._volume_reduction_active and now >= self._volume_reduction_until:
            self._volume_reduction_active = False
            logger.info("🛡️ OneSidedSignalGuard: Снижение объёма завершено")
            changed = True
        return changed

    async def _apply_state_unlocked(self) -> bool:
        return await self._update_state_unlocked()

    async def _clean_old_records(self):
        now = time.time()
        cutoff = now - 96 * 3600
        self._signal_history = [r for r in self._signal_history if r.timestamp > cutoff]

    def _get_directional_stats(self, lookback_hours: int = None):
        if lookback_hours is None:
            lookback_hours = self.LOOKBACK_HOURS
        now = time.time()
        cutoff = now - lookback_hours * 3600
        buy_count = 0
        sell_count = 0
        buy_scores_sum = 0.0
        sell_scores_sum = 0.0
        symbols_seen = set()
        for record in self._signal_history:
            if record.timestamp < cutoff:
                continue
            symbols_seen.add(record.symbol)
            if record.side == 'BUY':
                buy_count += 1
                buy_scores_sum += record.score
            else:
                sell_count += 1
                sell_scores_sum += record.score
        avg_buy = buy_scores_sum / buy_count if buy_count > 0 else 0.0
        avg_sell = sell_scores_sum / sell_count if sell_count > 0 else 0.0
        return buy_count, sell_count, avg_buy, avg_sell, list(symbols_seen)

    async def _check_and_activate_guard(self):
        if self._guard_active:
            return
        now = time.time()
        if now - self._last_check_time < 60:
            return
        self._last_check_time = now
        buy_count, sell_count, avg_buy, avg_sell, symbols = self._get_directional_stats()
        total_signals = buy_count + sell_count
        if total_signals < self.MIN_SIGNALS_TO_TRIGGER:
            return
        if buy_count > 0 and sell_count == 0:
            dominant_side = 'BUY'
        elif sell_count > 0 and buy_count == 0:
            dominant_side = 'SELL'
        else:
            return
        self._guard_active = True
        self._guard_activated_at = now
        self._guard_expires_at = now + self.COOLDOWN_HOURS * 3600
        self._guard_triggered_signal_info = {
            'dominant_side': dominant_side,
            'total_signals': total_signals,
            'avg_score': avg_buy if dominant_side == 'BUY' else avg_sell,
            'timeframe_hours': self.LOOKBACK_HOURS,
            'symbols_affected': symbols,
            'activated_at': now,
            'expires_at': self._guard_expires_at,
            'cooldown_hours': self.COOLDOWN_HOURS
        }
        logger.warning(f"{ConsoleColors.RED_BRIGHT}╔══════════════════════════════════════════════════════════════════╗{ConsoleColors.RESET}")
        logger.warning(f"{ConsoleColors.RED_BRIGHT}║  🛡️ ONE-SIDED SIGNAL GUARD АКТИВИРОВАН!                         ║{ConsoleColors.RESET}")
        logger.warning(f"{ConsoleColors.RED_BRIGHT}║  За последние {self.LOOKBACK_HOURS} ч: {total_signals} сигналов только {dominant_side}       ║{ConsoleColors.RESET}")
        logger.warning(f"{ConsoleColors.RED_BRIGHT}║  Затронутые символы: {len(symbols)} шт                               ║{ConsoleColors.RESET}")
        logger.warning(f"{ConsoleColors.YELLOW}║  ⏸️  РЕЖИМ ОЖИДАНИЯ: {self.COOLDOWN_HOURS} часов                           ║{ConsoleColors.RESET}")
        logger.warning(f"{ConsoleColors.RED_BRIGHT}╚══════════════════════════════════════════════════════════════════╝{ConsoleColors.RESET}")

    async def record_signal(self, symbol: str, side: str, score: float):
        if score < self.MIN_SCORE_TO_RECORD:
            return
        side = side.upper()
        if side not in ('BUY', 'SELL'):
            return
        lock = await self._get_lock()
        need_save = False
        async with lock:
            now = time.time()
            self._signal_history.append(SignalDirectionRecord(
                timestamp=now,
                side=side,
                symbol=symbol,
                score=score
            ))
            self._clean_old_records()
            need_save = True
            if not self._guard_active:
                await self._check_and_activate_guard()
        if need_save:
            await self._save_state_async()

    async def record_signal_async(self, symbol: str, side: str, score: float):
        await self.record_signal(symbol, side, score)

    async def record_signal_batch_async(self, signals: List[Tuple[str, str, float]]):
        if not signals:
            return
        lock = await self._get_lock()
        need_save = False
        async with lock:
            now = time.time()
            for symbol, side, score in signals:
                if score < self.MIN_SCORE_TO_RECORD:
                    continue
                side = side.upper()
                if side not in ('BUY', 'SELL'):
                    continue
                self._signal_history.append(SignalDirectionRecord(
                    timestamp=now,
                    side=side,
                    symbol=symbol,
                    score=score
                ))
            if signals:
                self._clean_old_records()
                need_save = True
                if not self._guard_active:
                    await self._check_and_activate_guard()
        if need_save:
            await self._save_state_async()

    async def can_open_new_position(self) -> Tuple[bool, str]:
        lock = await self._get_lock()
        changed = False
        async with lock:
            changed = await self._update_state_unlocked()
            if self._guard_active:
                remaining_minutes = int((self._guard_expires_at - time.time()) / 60)
                return False, f"OneSidedSignalGuard: режим ожидания (осталось {remaining_minutes} мин)"
        if changed:
            await self._save_state_async()
        return True, "OK"

    async def get_volume_multiplier(self) -> float:
        lock = await self._get_lock()
        changed = False
        async with lock:
            changed = await self._update_state_unlocked()
            if self._guard_active:
                return 0.0
            if self._volume_reduction_active:
                return 0.7
        if changed:
            await self._save_state_async()
        return 1.0

    async def get_state_info(self) -> Dict:
        lock = await self._get_lock()
        async with lock:
            await self._update_state_unlocked()
            now = time.time()
            buy_count, sell_count, avg_buy, avg_sell, symbols = self._get_directional_stats()
            volume_mult = 0.0 if self._guard_active else (0.7 if self._volume_reduction_active else 1.0)
            info = {
                'guard_active': self._guard_active,
                'volume_reduction_active': self._volume_reduction_active,
                'volume_multiplier': volume_mult,
                'stats_48h': {
                    'total_signals': buy_count + sell_count,
                    'buy_signals': buy_count,
                    'sell_signals': sell_count,
                    'avg_buy_score': round(avg_buy, 1),
                    'avg_sell_score': round(avg_sell, 1),
                    'is_one_sided': (buy_count > 0 and sell_count == 0) or (sell_count > 0 and buy_count == 0),
                    'dominant_side': 'BUY' if buy_count > 0 and sell_count == 0 else ('SELL' if sell_count > 0 and buy_count == 0 else None),
                    'symbols_count': len(symbols)
                }
            }
            if self._guard_active:
                info['guard'] = {
                    'status': 'ACTIVE',
                    'remaining_minutes': max(0, int((self._guard_expires_at - now) / 60)),
                    'expires_at': time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(self._guard_expires_at))
                }
            elif self._volume_reduction_active:
                info['guard'] = {
                    'status': 'VOLUME_REDUCTION',
                    'volume_multiplier': 0.7,
                    'remaining_minutes': max(0, int((self._volume_reduction_until - now) / 60))
                }
            else:
                info['guard'] = {'status': 'INACTIVE'}
            return info

    async def reset(self):
        lock = await self._get_lock()
        async with lock:
            self._signal_history.clear()
            self._guard_active = False
            self._guard_activated_at = 0
            self._guard_expires_at = 0
            self._volume_reduction_active = False
            self._volume_reduction_until = 0
            self._guard_triggered_signal_info = None
        await self._save_state_async()
        logger.info("🛡️ OneSidedSignalGuard: Состояние сброшено")

    async def _apply_state(self):
        lock = await self._get_lock()
        changed = False
        async with lock:
            changed = await self._apply_state_unlocked()
        if changed:
            await self._save_state_async()


# ==============================================================================
# INTEGRATED CONFIG
# ==============================================================================

@dataclass
class IntegratedConfig:
    base_dir: str = BASE_DIR
    model_path: str = DEFAULT_MODEL_PATH
    data_dir: str = os.path.join(BASE_DIR, 'historical_data_5m_15m_1h_4h')
    config_path: str = CONFIG_PATH

    window_size_1m: int = 150
    window_size_5m: int = 150
    window_size_15m: int =140
    window_size_1h: int = 130
    window_size_4h: int = 100
    cache_max_size: int = 1000
    cache_ttl_seconds: int = 180
    num_classes: int = 4
    img_size: int = 224

    use_fast_renderer: bool = False
    fast_renderer_cache_dir: str = os.path.join(BASE_DIR, "fast_renderer_cache")
    fast_renderer_max_memory_items: int = 300
    line_width_thick: float = 5.0
    line_width_medium: float = 3.0

    tf_1m: str = '1m'
    tf_5m: str = '5m'
    tf_small: str = '15m'
    tf_hour: str = '1h'
    tf_large: str = '4h'

    bull_threshold_strong: float = 0.55
    bull_threshold_watch: float = 0.42
    consensus_min_tf: int = 3

    trading_mode: str = "futures"

    leverage: int = 2
    margin_mode: str = "ISOLATED"
    position_mode: str = "one-way"

    spot_margin_leverage: int = 3

    futures_symbols: List[str] = field(default_factory=lambda: [
        'BTC/USDT', 'ETH/USDT', 'SOL/USDT', 'DOGE/USDT', 'XRP/USDT',
        'LINK/USDT', 'HYPE/USDT', 'ZEC/USDT', 'DASH/USDT', 'UNI/USDT', 'INJ/USDT', 'STX/USDT', 'SEI/USDT',
        'SUI/USDT', 'NEAR/USDT'
    ])

    top_assets: List[str] = field(default_factory=lambda: [
        'BTC/USDT', 'ETH/USDT', 'SOL/USDT', 'LINK/USDT', 'XRP/USDT','DOGE/USDT'
    ])

    exchange: str = 'bybit'
    api_key: str = os.getenv('BYBIT_API_KEY', '')
    api_secret: str = os.getenv('BYBIT_API_SECRET', '')
    testnet: bool = False

    max_positions_total: int = 4
    max_positions_same_side: int = 3
    max_trades_per_side_24h: int = 10
    max_trades_per_symbol_24h: int = 3
    max_trades_per_symbol_no_loss_24h: int = 2
    symbol_cooldown_minutes: int = 60
    max_open_orders_per_symbol: int = 10
    max_trades_per_24h: int = 12

    stop_loss_top: float = 0.0055
    stop_loss_alt: float = 0.0135

    tp1_top: float = 0.0065
    tp1_close_ratio: float = 0.60
    tp2_top: float = 0.012
    tp2_close_ratio: float = 0.30
    trailing_step_top: float = 0.0034
    breakeven_stop_top: float = 0.0015

    tp1_alt: float = 0.015
    tp2_alt: float = 0.035
    trailing_step_alt: float = 0.012
    breakeven_stop_alt: float = 0.0025

    consecutive_stops_limit: int = 4
    consecutive_stops_window: int = 10800
    stops_in_5h_limit: int = 5
    stops_in_5h_window: int = 18000
    block_duration_series: int = 3600

    max_daily_loss_percent: float = 0.07          # 7% базовый порог
    max_daily_loss_tolerance: float = 0.005       # ±0.5% гистерезис
    daily_loss_block_hours: int = 4
    volume_reduction_after_loss: float = 0.30
    volume_reduction_duration: int = 43200

    min_score_to_open: float = 75.0
    min_score_exception: float = 65.0
    min_trust_for_exception: float = 0.95
    min_trust_normal: float = 0.85

    degradation_window: int = 3600
    degradation_threshold: float = 0.70

    limit_order_offset: float = 0.00012
    limit_order_wait_seconds: int = 5

    weakness_return_threshold: float = 0.0035
    weakness_timer_seconds: int = 120
    weakness_close_offset: float = 0.0002
    weakness_close_wait_seconds: int = 5

    weakness_pre_tp1_enabled: bool = True
    weakness_pre_tp1_return_threshold: float = 0.0035
    weakness_pre_tp1_timer_seconds: int = 900
    weakness_pre_tp1_pull_stop_pct: float = 0.0015

    fast_close_enabled: bool = True
    fast_close_phase3_close_pct: float = 80.0
    fast_close_trailing_stop_pct: float = 0.35

    fast_close_early_exit_return_pct: float = 0.25
    fast_close_early_exit_max_seconds: int = 60

    fast_close_alt_phase1_target_pct: float = 1.0
    fast_close_alt_phase1_max_minutes: int = 1
    fast_close_alt_phase2_target_pct: float = 1.0
    fast_close_alt_phase2_max_minutes: int = 1
    fast_close_alt_phase2_fallback_close_pct: float = 70.0
    fast_close_alt_phase2_fallback_trail_pct: float = 0.15
    fast_close_alt_phase3_target_pct: float = 1.5
    fast_close_alt_phase3_max_minutes: int = 1

    fast_close_major_phase1_target_pct: float = 0.55
    fast_close_major_phase1_max_minutes: int = 1
    fast_close_major_phase2_target_pct: float = 0.55
    fast_close_major_phase2_max_minutes: int = 1
    fast_close_major_phase2_fallback_close_pct: float = 70.0
    fast_close_major_phase2_fallback_trail_pct: float = 0.15
    fast_close_major_phase3_target_pct: float = 1.5
    fast_close_major_phase3_max_minutes: int = 1

    fast_close_phase1_timeout_close_pct: float = 70.0

    max_holding_time_hours: float = 6.0
    max_holding_time_enabled: bool = True

    alt_protection_enabled: bool = True

    alt_tp1_tolerance_pct: float = 0.0012
    alt_tp1_tolerance_timer_seconds: int = 120
    alt_tp1_tolerance_close_pct: float = 60.0

    alt_early_profit_pct: float = 0.012
    alt_early_profit_timer_seconds: int = 420
    alt_early_profit_close_pct: float = 80.0
    alt_early_profit_breakeven_pct: float = 0.0025

    alt_early_profit_pct_top: float = 0.0055
    alt_early_profit_timer_seconds_top: int = 420
    alt_early_profit_close_pct_top: float = 80.0

    alt_post_tp1_stall_pct: float = 0.027
    alt_post_tp1_stall_timer_seconds: int = 2100
    alt_post_tp1_stall_lower_bound_pct: float = 0.012
    alt_post_tp1_stall_hysteresis: float = 0.001
    alt_post_tp1_stall_close_offset: float = 0.001
    alt_post_tp1_stall_close_timeout_seconds: int = 120

    position_size_percent: float = 0.22
    max_total_percent: float = 0.88
    initial_capital: float = 10000.0

    profit_streak_enabled: bool = True
    profit_streak_count_threshold: int = 5
    profit_streak_window_hours: float = 12.0
    profit_streak_stop_loss_limit: int = 1
    profit_streak_block_hours: int = 3
    profit_streak_volume_reduction: float = 0.5
    profit_streak_volume_reduction_duration_hours: int = 12

    series_stops_capital_multiplier: float = 0.7
    series_stops_duration_hours: int = 12

    entry_zone_touch_enabled: bool = True
    entry_zone_touch_window_hours: float = 1.0
    entry_zone_touch_threshold_pct_top: float = 0.0012
    entry_zone_touch_threshold_pct_alt: float = 0.0015
    entry_zone_touch_count_required_top: int = 7
    entry_zone_touch_count_required_alt: int = 5
    entry_zone_touch_grace_seconds: int = 300
    entry_zone_touch_min_interval_seconds: int = 60
    entry_zone_touch_threshold_pct: float = 0.0012
    entry_zone_touch_count_required: int = 7

    inference_batch_size: int = 16

    circuit_breaker_failure_threshold: int = 5
    circuit_breaker_recovery_timeout: int = 60

    _top_assets_normalized = None

    def __post_init__(self):
        self._load_from_file_protected([])

        os.makedirs(self.data_dir, exist_ok=True)
        os.makedirs(os.path.join(self.base_dir, 'logs'), exist_ok=True)

        if not hasattr(self, 'max_holding_time_hours'):
            self.max_holding_time_hours = 6.0
        if not hasattr(self, 'max_holding_time_enabled'):
            self.max_holding_time_enabled = True
        if not hasattr(self, 'max_trades_per_24h'):
            self.max_trades_per_24h = 12
        if not hasattr(self, 'max_trades_per_symbol_no_loss_24h'):
            self.max_trades_per_symbol_no_loss_24h = 2

        if not hasattr(self, 'alt_protection_enabled'):
            self.alt_protection_enabled = True
        if not hasattr(self, 'alt_tp1_tolerance_pct'):
            self.alt_tp1_tolerance_pct = 0.0012
        if not hasattr(self, 'alt_tp1_tolerance_timer_seconds'):
            self.alt_tp1_tolerance_timer_seconds = 120
        if not hasattr(self, 'alt_tp1_tolerance_close_pct'):
            self.alt_tp1_tolerance_close_pct = 60.0
        if not hasattr(self, 'alt_early_profit_pct'):
            self.alt_early_profit_pct = 0.012
        if not hasattr(self, 'alt_early_profit_timer_seconds'):
            self.alt_early_profit_timer_seconds = 420
        if not hasattr(self, 'alt_early_profit_close_pct'):
            self.alt_early_profit_close_pct = 80.0
        if not hasattr(self, 'alt_early_profit_breakeven_pct'):
            self.alt_early_profit_breakeven_pct = 0.0025
        if not hasattr(self, 'alt_early_profit_pct_top'):
            self.alt_early_profit_pct_top = 0.0055
        if not hasattr(self, 'alt_early_profit_timer_seconds_top'):
            self.alt_early_profit_timer_seconds_top = 420
        if not hasattr(self, 'alt_early_profit_close_pct_top'):
            self.alt_early_profit_close_pct_top = 80.0

        if not hasattr(self, 'alt_post_tp1_stall_pct'):
            self.alt_post_tp1_stall_pct = 0.027
        if not hasattr(self, 'alt_post_tp1_stall_timer_seconds'):
            self.alt_post_tp1_stall_timer_seconds = 2100
        if not hasattr(self, 'alt_post_tp1_stall_lower_bound_pct'):
            self.alt_post_tp1_stall_lower_bound_pct = 0.012
        if not hasattr(self, 'alt_post_tp1_stall_hysteresis'):
            self.alt_post_tp1_stall_hysteresis = 0.001
        if not hasattr(self, 'alt_post_tp1_stall_close_offset'):
            self.alt_post_tp1_stall_close_offset = 0.001
        if not hasattr(self, 'alt_post_tp1_stall_close_timeout_seconds'):
            self.alt_post_tp1_stall_close_timeout_seconds = 120

        if not hasattr(self, 'profit_streak_enabled'):
            self.profit_streak_enabled = True
        if not hasattr(self, 'profit_streak_count_threshold'):
            self.profit_streak_count_threshold = 5
        if not hasattr(self, 'profit_streak_window_hours'):
            self.profit_streak_window_hours = 12.0
        if not hasattr(self, 'profit_streak_stop_loss_limit'):
            self.profit_streak_stop_loss_limit = 1
        if not hasattr(self, 'profit_streak_block_hours'):
            self.profit_streak_block_hours = 3
        if not hasattr(self, 'profit_streak_volume_reduction'):
            self.profit_streak_volume_reduction = 0.5
        if not hasattr(self, 'profit_streak_volume_reduction_duration_hours'):
            self.profit_streak_volume_reduction_duration_hours = 12

        if not hasattr(self, 'series_stops_capital_multiplier'):
            self.series_stops_capital_multiplier = 0.7
        if not hasattr(self, 'series_stops_duration_hours'):
            self.series_stops_duration_hours = 12

        if not hasattr(self, 'entry_zone_touch_enabled'):
            self.entry_zone_touch_enabled = True
        if not hasattr(self, 'entry_zone_touch_window_hours'):
            self.entry_zone_touch_window_hours = 1.0
        if not hasattr(self, 'entry_zone_touch_threshold_pct'):
            self.entry_zone_touch_threshold_pct = 0.0012
        else:
            self.entry_zone_touch_threshold_pct = abs(self.entry_zone_touch_threshold_pct)
        if not hasattr(self, 'entry_zone_touch_count_required'):
            self.entry_zone_touch_count_required = 7

        if not hasattr(self, 'entry_zone_touch_threshold_pct_top'):
            self.entry_zone_touch_threshold_pct_top = 0.0012
        if not hasattr(self, 'entry_zone_touch_threshold_pct_alt'):
            self.entry_zone_touch_threshold_pct_alt = 0.0015
        if not hasattr(self, 'entry_zone_touch_count_required_top'):
            self.entry_zone_touch_count_required_top = 7
        if not hasattr(self, 'entry_zone_touch_count_required_alt'):
            self.entry_zone_touch_count_required_alt = 5
        if not hasattr(self, 'entry_zone_touch_grace_seconds'):
            self.entry_zone_touch_grace_seconds = 300
        if not hasattr(self, 'entry_zone_touch_min_interval_seconds'):
            self.entry_zone_touch_min_interval_seconds = 60

        _DEF_TOP_T, _DEF_ALT_T = 0.0012, 0.0015
        _DEF_TOP_N, _DEF_ALT_N = 7, 5
        _DEF_OLD_T = 0.0012
        _DEF_OLD_N = 7
        if (self.entry_zone_touch_threshold_pct != _DEF_OLD_T and self.entry_zone_touch_threshold_pct_top == _DEF_TOP_T and self.entry_zone_touch_threshold_pct_alt == _DEF_ALT_T):
            self.entry_zone_touch_threshold_pct_top = self.entry_zone_touch_threshold_pct
            self.entry_zone_touch_threshold_pct_alt = self.entry_zone_touch_threshold_pct
        if (self.entry_zone_touch_count_required != _DEF_OLD_N and self.entry_zone_touch_count_required_top == _DEF_TOP_N and self.entry_zone_touch_count_required_alt == _DEF_ALT_N):
            self.entry_zone_touch_count_required_top = self.entry_zone_touch_count_required
            self.entry_zone_touch_count_required_alt = self.entry_zone_touch_count_required

        if not hasattr(self, 'circuit_breaker_failure_threshold'):
            self.circuit_breaker_failure_threshold = 5
        if not hasattr(self, 'circuit_breaker_recovery_timeout'):
            self.circuit_breaker_recovery_timeout = 60

        if not hasattr(self, 'fast_close_phase1_timeout_close_pct'):
            self.fast_close_phase1_timeout_close_pct = 70.0


        if getattr(self, 'fast_close_alt_phase1_max_minutes', 1) == 2:
            logger.info(
                " fast_close_alt_phase1_max_minutes=2 → 1 "
                "(Phase 1 альтов 1% за 60 сек)"
            )
            self.fast_close_alt_phase1_max_minutes = 1

        # Гистерезис дневного лимита не может превышать сам порог,
        # иначе lower = pct - tol станет <= 0 и гейт не перевзведётся.
        if self.max_daily_loss_tolerance >= self.max_daily_loss_percent:
            logger.warning(
                f"max_daily_loss_tolerance={self.max_daily_loss_tolerance} "
                f">= max_daily_loss_percent={self.max_daily_loss_percent}, "
                f"обрезаем до 0.5 * порога"
            )
            self.max_daily_loss_tolerance = self.max_daily_loss_percent * 0.5

    @property
    def top_assets_normalized(self):
        if self._top_assets_normalized is None:
            self._top_assets_normalized = [cached_normalize_symbol(s) for s in self.top_assets]
        return self._top_assets_normalized

    @property
    def symbols(self):
        return self.futures_symbols

    def _load_from_file_protected(self, protected_keys=None):
        if protected_keys is None:
            protected_keys = []
        if not os.path.exists(self.config_path):
            return
        try:
            with open(self.config_path, 'r') as f:
                saved = json.load(f)
            for key, value in saved.items():
                if key not in protected_keys and hasattr(self, key):
                    current_value = getattr(self, key)
                    if type(current_value) == type(value) or current_value is None:
                        setattr(self, key, value)
        except Exception as e:
            logger.warning(f"Ошибка загрузки конфига: {e}")

    def save(self):
        with open(self.config_path, 'w') as f:
            json.dump(self.__dict__, f, indent=2, default=str)

    def get_window_size(self, tf: str) -> int:
        return {
            self.tf_1m: self.window_size_1m,
            self.tf_5m: self.window_size_5m,
            self.tf_small: self.window_size_15m,
            self.tf_hour: self.window_size_1h,
            self.tf_large: self.window_size_4h
        }.get(tf, self.window_size_15m)

    def get_min_data_length(self, tf: str) -> int:
        return self.get_window_size(tf)

    def is_top_asset(self, symbol: str) -> bool:
        return cached_normalize_symbol(symbol) in self.top_assets_normalized

    def get_stop_loss(self, symbol: str) -> float:
        return self.stop_loss_top if self.is_top_asset(symbol) else self.stop_loss_alt

    def get_entry_zone_touch_threshold(self, symbol: str) -> float:
        return (self.entry_zone_touch_threshold_pct_top if self.is_top_asset(symbol) else self.entry_zone_touch_threshold_pct_alt)

    def get_entry_zone_touch_count_required(self, symbol: str) -> int:
        return (self.entry_zone_touch_count_required_top if self.is_top_asset(symbol) else self.entry_zone_touch_count_required_alt)

    def get_tp1(self, symbol: str) -> float:
        return self.tp1_top if self.is_top_asset(symbol) else self.tp1_alt

    def get_tp2(self, symbol: str) -> float:
        return self.tp2_top if self.is_top_asset(symbol) else self.tp2_alt

    def get_trailing_step(self, symbol: str) -> float:
        return self.trailing_step_top if self.is_top_asset(symbol) else self.trailing_step_alt

    def get_breakeven_stop(self, symbol: str) -> float:
        return self.breakeven_stop_top if self.is_top_asset(symbol) else self.breakeven_stop_alt

    def is_futures_symbol(self, symbol: str) -> bool:
        norm_sym = cached_normalize_symbol(symbol)
        return norm_sym in [cached_normalize_symbol(s) for s in self.futures_symbols]

    def is_margin_symbol(self, symbol: str) -> bool:
        return False

    def get_symbol_trading_mode(self, symbol: str) -> str:
        return "futures"

    def get_leverage_for_symbol(self, symbol: str) -> int:
        return self.leverage

    def get_max_holding_time_seconds(self) -> float:
        return self.max_holding_time_hours * 3600

    def to_dict(self) -> dict:
        return {k: v for k, v in self.__dict__.items() if not k.startswith('_')}


# ==============================================================================
# ОТСЛЕЖИВАНИЕ ВОЗРАСТА СИГНАЛОВ
# ==============================================================================

class SignalAgeTracker:
    AGE_TRUST_LEVELS = [
        (15, 1.00),
        (30, 0.85),
        (45, 0.70),
        (60, 0.50),
        (75, 0.30),
        (90, 0.15),
        (float('inf'), 0.00)
    ]

    STATE_FILE = os.path.join(BASE_DIR, 'signal_tracker_state.json')

    def __init__(self):
        self.signals = {}
        self._lock = asyncio.Lock()
        self._load_state()

    def _get_zone_type(self, score):
        if score >= 80:
            return "STRONG"
        elif score >= 50:
            return "WEAK"
        else:
            return None

    def _get_trust_coefficient(self, age_minutes):
        for max_min, coef in self.AGE_TRUST_LEVELS:
            if age_minutes <= max_min:
                return coef
        return 0.00

    def _format_age_and_trust(self, age_seconds, trust_coef):
        minutes = int(age_seconds // 60)
        seconds = int(age_seconds % 60)
        if minutes < 60:
            age_str = f"[{minutes:02d}:{seconds:02d}]"
        else:
            hours = minutes // 60
            mins = minutes % 60
            age_str = f"[{hours}h{mins:02d}m]"
        return f"{age_str} ✦{trust_coef:.2f}"

    async def _save_state(self):
        try:
            now = time.time()
            filtered = {}
            for symbol, data in self.signals.items():
                if now - data['start_time'] < 4 * 3600:
                    filtered[symbol] = data
            state = {
                'signals': filtered,
                'saved_at': now
            }
            await async_atomic_json_dump(state, self.STATE_FILE)
        except Exception:
            pass

    def _load_state(self):
        state = safe_json_load(self.STATE_FILE)
        if state is None:
            return
        try:
            now = time.time()
            for symbol, data in state.get('signals', {}).items():
                if now - data['start_time'] < 4 * 3600:
                    self.signals[symbol] = data
        except Exception:
            pass

    async def update(self, symbol: str, side: str, score: float, is_active: bool):
        async with self._lock:
            now = time.time()
            for sym in list(self.signals.keys()):
                if now - self.signals[sym]['start_time'] > 4 * 3600:
                    del self.signals[sym]
            if len(self.signals) > 1000:
                sorted_keys = sorted(self.signals.keys(), key=lambda k: self.signals[k]['start_time'])
                for k in sorted_keys[:len(self.signals)-1000]:
                    del self.signals[k]

            current_zone_type = self._get_zone_type(score)

            if (not is_active) or current_zone_type is None:
                if symbol in self.signals:
                    del self.signals[symbol]
                    await self._save_state()
                return None

            direction = side if side in ("BUY", "SELL") else None
            if direction is None:
                if symbol in self.signals:
                    del self.signals[symbol]
                    await self._save_state()
                return None

            current = self.signals.get(symbol)

            if current and current.get('direction') != direction:
                self.signals[symbol] = {
                    'direction': direction,
                    'zone_type': current_zone_type,
                    'start_time': now,
                    'score': score
                }
                await self._save_state()
                return self._format_age_and_trust(0, 1.00)

            if current and (score - current.get('score', 0) >= 25):
                self.signals[symbol] = {
                    'direction': direction,
                    'zone_type': current_zone_type,
                    'start_time': now,
                    'score': score
                }
                await self._save_state()
                return self._format_age_and_trust(0, 1.00)

            if not current:
                self.signals[symbol] = {
                    'direction': direction,
                    'zone_type': current_zone_type,
                    'start_time': now,
                    'score': score
                }
                await self._save_state()
                return self._format_age_and_trust(0, 1.00)

            age_seconds = now - current['start_time']
            age_minutes = age_seconds / 60
            trust_coef = self._get_trust_coefficient(age_minutes)

            if current.get('zone_type') != current_zone_type:
                current['zone_type'] = current_zone_type
            current['score'] = score
            await self._save_state()

            return self._format_age_and_trust(age_seconds, trust_coef)

    async def get_age_trust_str(self, symbol: str, side: str, score: float, is_active: bool):
        return await self.update(symbol, side, score, is_active)


# ==============================================================================
# WEBSOCKET МЕНЕДЖЕР
# ==============================================================================

@dataclass
class TickerData:
    symbol: str
    bid: float
    ask: float
    last: float
    volume: float
    timestamp: float
    bid_volume: float = 0.0
    ask_volume: float = 0.0


class WebSocketManager:
    def __init__(self, exchange_name: str = 'bybit', testnet: bool = False, exchange=None,
                 callback_timeout: float = 30.0):
        self.exchange_name = (exchange_name or '').lower()
        self.testnet = testnet
        self._websocket = None
        self._running = False
        self._callback_store: Dict[str, Dict[str, Callable]] = {}
        self._next_callback_id: int = 0
        self._latest_prices: Dict[str, TickerData] = {}
        self._lock = asyncio.Lock()
        self._receive_task: Optional[asyncio.Task] = None
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._last_message_ts: float = time.monotonic()
        self._reconnect_cooldown_seconds: int = 10
        self._last_reconnect_ts: float = 0.0
        self._last_restore_attempt: float = 0.0
        self._reconnect_lock = asyncio.Lock()
        self._reconnecting = False
        self._stale_timeout = WS_STALE_TIMEOUT
        self._max_reconnect_attempts = WS_MAX_RECONNECT_ATTEMPTS

        self._use_rest_fallback = False
        self._rest_poll_interval = 5.0
        self._rest_task: Optional[asyncio.Task] = None
        self._exchange = exchange

        self._subscribed_symbols = set()
        self._last_restore_attempt = 0.0

        self._restore_lock = asyncio.Lock()
        self._restoring = False

        self._callback_tasks: Set[asyncio.Task] = set()
        self._callback_semaphore = asyncio.Semaphore(50)

        self._callback_timeout = callback_timeout

        if exchange_name == 'bybit':
            self.ws_url = "wss://stream.bybit.com/v5/public/spot" if not testnet else "wss://stream-testnet.bybit.com/v5/public/spot"
        else:
            self.ws_url = "wss://wss.mexc.com/ws"

    async def subscribe_ticker(self, symbol: str, callback: Callable) -> str:
        normalized = cached_normalize_symbol(symbol, add_slash=True)
        callback_id = f"cb_{self._next_callback_id}"
        self._next_callback_id += 1

        async with self._lock:
            self._subscribed_symbols.add(normalized)
            if normalized not in self._callback_store:
                self._callback_store[normalized] = {}
            self._callback_store[normalized][callback_id] = callback

            if len(self._callback_store[normalized]) == 1 and self._websocket and not self._use_rest_fallback:
                await self._send_subscribe(normalized)

        return callback_id

    async def unsubscribe_ticker(self, symbol: str, callback_id: str):
        normalized = cached_normalize_symbol(symbol, add_slash=True)
        async with self._lock:
            if normalized in self._callback_store:
                if callback_id in self._callback_store[normalized]:
                    del self._callback_store[normalized][callback_id]
                    if not self._callback_store[normalized]:
                        del self._callback_store[normalized]
                        if normalized in self._subscribed_symbols:
                            self._subscribed_symbols.remove(normalized)
                            if self._websocket and not self._use_rest_fallback:
                                symbol_no_slash = cached_normalize_symbol(normalized, add_slash=False)
                                msg = {"op": "unsubscribe", "args": [f"tickers.{symbol_no_slash}"]}
                                await self._websocket.send(json.dumps(msg))
                                logger.info(f"Отписка от {symbol_no_slash}")
                        else:
                            logger.warning(f"Попытка удалить несуществующий символ из _subscribed_symbols: {normalized}")

    async def subscribe_tickers(self, symbols: List[str], callback: Callable) -> List[str]:
        ids = []
        for sym in symbols:
            cid = await self.subscribe_ticker(sym, callback)
            ids.append(cid)
        return ids

    async def _send_subscribe(self, symbol: str):
        symbol_no_slash = cached_normalize_symbol(symbol, add_slash=False)
        msg = {"op": "subscribe", "args": [f"tickers.{symbol_no_slash}"]}
        for attempt in range(3):
            try:
                await self._websocket.send(json.dumps(msg))
                logger.info(f"📤 Подписка на {symbol_no_slash} отправлена")
                return
            except Exception as e:
                logger.warning(f"Ошибка отправки подписки {symbol_no_slash} (попытка {attempt+1}): {e}")
                await asyncio.sleep(0.5 * (attempt + 1))
        logger.error(f"❌ Не удалось отправить подписку на {symbol_no_slash} после 3 попыток")

    async def connect(self):
        async with self._reconnect_lock:
            try:
                self._websocket = await websockets.connect(
                    self.ws_url,
                    ping_interval=20,
                    ping_timeout=10
                )
                self._running = True
                self._last_message_ts = time.monotonic()
                logger.info(f"WebSocket подключен к {self.ws_url}")

                if self._receive_task:
                    self._receive_task.cancel()
                if self._heartbeat_task:
                    self._heartbeat_task.cancel()

                self._receive_task = asyncio.create_task(self._receive_loop())
                self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
            except Exception as e:
                logger.error(f"Ошибка подключения WebSocket: {e}")
                raise

    async def _cleanup_websocket(self):
        for task in self._callback_tasks:
            if not task.done():
                task.cancel()
        if self._callback_tasks:
            await asyncio.gather(*self._callback_tasks, return_exceptions=True)
        self._callback_tasks.clear()

        if self._websocket:
            try:
                await self._websocket.close()
            except:
                pass
            self._websocket = None
        for task in [self._receive_task, self._heartbeat_task]:
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except:
                    pass
        self._receive_task = None
        self._heartbeat_task = None

    async def _try_restore_websocket(self) -> bool:
        async with self._restore_lock:
            if self._restoring:
                return False
            self._restoring = True
        try:
            await self.connect()
            async with self._lock:
                for symbol in self._subscribed_symbols:
                    await self._send_subscribe(symbol)
                self._use_rest_fallback = False
                if self._rest_task and not self._rest_task.done():
                    self._rest_task.cancel()
                self._rest_task = None
            return True
        except Exception as e:
            logger.warning(f"Не удалось восстановить WebSocket: {e}")
            return False
        finally:
            async with self._restore_lock:
                self._restoring = False

    async def _heartbeat_loop(self):
        while self._running and not self._use_rest_fallback:
            try:
                await asyncio.sleep(10)
                if not self._running or self._use_rest_fallback:
                    break
                now = time.monotonic()
                last = self._last_message_ts
                if last and (now - last) > self._stale_timeout:
                    if now - self._last_reconnect_ts < self._reconnect_cooldown_seconds:
                        continue
                    self._last_reconnect_ts = now
                    logger.warning("WebSocket stale: нет сообщений, переподключение...")
                    await self._reconnect()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Критическая ошибка в heartbeat loop: {e}", exc_info=True)
                await asyncio.sleep(5)

    async def _receive_loop(self):
        reconnect_attempts = 0
        max_reconnect_attempts = self._max_reconnect_attempts

        while self._running:
            try:
                if self._websocket is None:
                    await asyncio.sleep(0.5)
                    continue

                message = await self._websocket.recv()
                data = json.loads(message)
                await self._process_message(data)
                reconnect_attempts = 0
            except websockets.exceptions.ConnectionClosed as e:
                reconnect_attempts += 1
                logger.warning(f"WebSocket соединение закрыто: {e}, попытка {reconnect_attempts}")
                if reconnect_attempts > max_reconnect_attempts:
                    logger.critical("WebSocket не восстанавливается, переключаемся на REST fallback")
                    await self._cleanup_websocket()
                    async with self._lock:
                        self._use_rest_fallback = True
                        self._start_rest_polling_locked()
                    break

                if self._websocket is not None:
                    await self._websocket.close()

                delay = min(2 ** reconnect_attempts, 30)
                await asyncio.sleep(delay)

                try:
                    await self._reconnect()
                except Exception as reconnect_error:
                    logger.error(f"Ошибка при реконнекте: {reconnect_error}")

            except asyncio.CancelledError:
                logger.info("WebSocket receive loop cancelled")
                break
            except json.JSONDecodeError as e:
                logger.error(f"Ошибка парсинга JSON: {e}")
                await asyncio.sleep(0.1)
            except Exception as e:
                reconnect_attempts += 1
                logger.error(f"Критическая ошибка в receive_loop: {e}")
                if reconnect_attempts > max_reconnect_attempts:
                    logger.critical("WebSocket не восстанавливается, переключаемся на REST fallback")
                    await self._cleanup_websocket()
                    async with self._lock:
                        self._use_rest_fallback = True
                        self._start_rest_polling_locked()
                    break
                await asyncio.sleep(min(2 ** reconnect_attempts, 30))

    def _start_rest_polling_locked(self):
        if self._rest_task is None or self._rest_task.done():
            self._rest_task = asyncio.create_task(self._rest_poll_loop())
            logger.info("Запущен REST polling fallback")

    async def _rest_poll_loop(self):
        error_count = 0
        max_backoff = 60.0
        while True:
            if not self._running:
                break
            try:
                if self._exchange is None or self._exchange.exchange is None:
                    await asyncio.sleep(5)
                    continue

                async with self._lock:
                    if not self._use_rest_fallback or not self._running:
                        break

                if time.time() - self._last_restore_attempt > 60:
                    self._last_restore_attempt = time.time()
                    if await self._try_restore_websocket():
                        logger.info("WebSocket восстановлен, выходим из REST fallback")
                        break

                try:
                    tickers = await asyncio.wait_for(
                        self._exchange.exchange.fetch_tickers(),
                        timeout=10.0
                    )
                    for symbol, ticker in tickers.items():
                        normalized = cached_normalize_symbol(symbol, add_slash=True)
                        if normalized in self._callback_store:
                            data = {
                                'symbol': normalized,
                                'bid': ticker.get('bid', 0),
                                'ask': ticker.get('ask', 0),
                                'last': ticker.get('last', 0),
                                'volume': ticker.get('quoteVolume', 0),
                                'timestamp': time.time()
                            }
                            await self._process_ticker(data)
                    error_count = 0
                    await asyncio.sleep(self._rest_poll_interval)
                except asyncio.TimeoutError:
                    logger.warning("REST fetch tickers timeout")
                    error_count += 1
                    delay = min(max_backoff, self._rest_poll_interval * (2 ** error_count))
                    await asyncio.sleep(delay)
                    continue
                except Exception as e:
                    logger.error(f"REST poll error: {e}")
                    error_count += 1
                    delay = min(max_backoff, self._rest_poll_interval * (2 ** error_count))
                    await asyncio.sleep(delay)
                    continue

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"REST poll loop error: {e}", exc_info=True)
                await asyncio.sleep(self._rest_poll_interval * 2)
            if not self._running:
                break

    async def _process_message(self, data: Dict):
        self._last_message_ts = time.monotonic()
        if data.get('success') and data.get('ret_msg') == 'subscribe':
            logger.debug(f"✅ Подписка подтверждена: {data.get('req_id', '')}")
            return
        if 'topic' in data and 'data' in data:
            topic = data['topic']
            if topic.startswith('tickers.'):
                await self._process_ticker(data['data'])

    async def _process_ticker(self, ticker_data: Dict):
        symbol_raw = ticker_data.get('symbol')
        if not symbol_raw:
            return

        symbol = cached_normalize_symbol(symbol_raw, add_slash=True)

        def safe_float(value, default=0.0):
            try:
                return float(value)
            except (ValueError, TypeError):
                return default

        bid = safe_float(ticker_data.get('bid1Price', ticker_data.get('bid', 0)))
        ask = safe_float(ticker_data.get('ask1Price', ticker_data.get('ask', 0)))
        last = safe_float(ticker_data.get('lastPrice', ticker_data.get('last', 0)))
        volume = safe_float(ticker_data.get('volume24h', ticker_data.get('volume', 0)))

        ticker = TickerData(
            symbol=symbol,
            bid=bid,
            ask=ask,
            last=last,
            volume=volume,
            timestamp=time.time(),
            bid_volume=safe_float(ticker_data.get('bid1Size', 0)),
            ask_volume=safe_float(ticker_data.get('ask1Size', 0))
        )

        async with self._lock:
            self._latest_prices[symbol] = ticker
            callbacks_dict = self._callback_store.get(symbol, {})
            if not callbacks_dict:
                alt_symbol = cached_normalize_symbol(symbol, add_slash=False)
                callbacks_dict = self._callback_store.get(alt_symbol, {})
            callback_items = list(callbacks_dict.items())

        for cb_id, callback in callback_items:
            task = asyncio.create_task(self._run_callback(cb_id, callback, symbol, ticker))
            self._callback_tasks.add(task)
            task.add_done_callback(self._callback_tasks.discard)

    async def _run_callback(self, cb_id: str, callback: Callable, symbol: str, ticker: TickerData):
        async with self._callback_semaphore:
            async with self._lock:
                if cb_id not in self._callback_store.get(symbol, {}):
                    return
            try:
                if asyncio.iscoroutinefunction(callback):
                    await asyncio.wait_for(callback(ticker), timeout=self._callback_timeout)
                else:
                    await asyncio.wait_for(asyncio.to_thread(callback, ticker), timeout=self._callback_timeout)
            except asyncio.TimeoutError:
                logger.error(f"⏰ Таймаут {self._callback_timeout}с выполнения колбэка для {symbol} (cb_id={cb_id})")
            except Exception as e:
                logger.error(f"❌ Ошибка в колбэке для {symbol}: {e}", exc_info=True)

    async def _reconnect(self):
        current = asyncio.current_task()
        async with self._reconnect_lock:
            if self._reconnecting:
                logger.debug("WebSocket реконнект уже выполняется, пропускаем")
                return

            self._reconnecting = True
            logger.info("WebSocket реконнект...")

            try:
                symbols_to_restore = list(self._callback_store.keys())

                # FIX 1: НЕ трогаем себя. Если _reconnect вызван из
                # _receive_loop, current == self._receive_task — cancel/await
                # себя сломает задачу.
                if (self._receive_task
                        and self._receive_task is not current
                        and not self._receive_task.done()):
                    self._receive_task.cancel()
                    try:
                        await asyncio.wait_for(self._receive_task, timeout=2.0)
                    except (asyncio.TimeoutError, asyncio.CancelledError):
                        pass
                if (self._heartbeat_task
                        and self._heartbeat_task is not current
                        and not self._heartbeat_task.done()):
                    self._heartbeat_task.cancel()
                    try:
                        await asyncio.wait_for(self._heartbeat_task, timeout=2.0)
                    except (asyncio.TimeoutError, asyncio.CancelledError):
                        pass

                await asyncio.sleep(0.5)

                if self._websocket:
                    try:
                        await self._websocket.close()
                    except Exception:
                        pass
                    self._websocket = None

                # FIX 1: inline-подключение. self.connect() брал бы
                # _reconnect_lock повторно (нереентерабельный asyncio.Lock)
                # → вечный дедлок. Плюс спавнил бы receive/heartbeat заново.
                self._websocket = await websockets.connect(
                    self.ws_url, ping_interval=20, ping_timeout=10
                )
                self._running = True
                self._last_message_ts = time.monotonic()
                logger.info(f"WebSocket подключен к {self.ws_url}")

                if self._heartbeat_task is not current and (
                    self._heartbeat_task is None or self._heartbeat_task.done()
                ):
                    self._heartbeat_task = asyncio.create_task(
                        self._heartbeat_loop()
                    )

                if self._receive_task is not current and (
                    self._receive_task is None or self._receive_task.done()
                ):
                    self._receive_task = asyncio.create_task(
                        self._receive_loop()
                    )

                if self._use_rest_fallback:
                    async with self._lock:
                        self._use_rest_fallback = False
                        if self._rest_task and not self._rest_task.done():
                            self._rest_task.cancel()
                            await asyncio.sleep(0)
                        self._rest_task = None
                    logger.info("✅ REST fallback отключён, восстанавливаем WebSocket подписки")

                for symbol in symbols_to_restore:
                    await self._send_subscribe(symbol)

                logger.info(
                    f"✅ WebSocket подписки восстановлены для "
                    f"{len(symbols_to_restore)} символов"
                )

            except Exception as e:
                logger.error(f"Ошибка при реконнекте: {e}")
            finally:
                self._reconnecting = False

    async def get_price(self, symbol: str) -> Optional[TickerData]:
        key = cached_normalize_symbol(symbol, add_slash=True)
        async with self._lock:
            return self._latest_prices.get(key)

    async def close(self):
        self._running = False
        for task in list(self._callback_tasks):
            if not task.done():
                task.cancel()
        if self._callback_tasks:
            await asyncio.gather(*self._callback_tasks, return_exceptions=True)
            self._callback_tasks.clear()

        if self._receive_task:
            self._receive_task.cancel()
            await asyncio.sleep(0)
            try:
                await self._receive_task
            except asyncio.CancelledError:
                pass
        if self._heartbeat_task:
            self._heartbeat_task.cancel()
            try:
                await self._heartbeat_task
            except asyncio.CancelledError:
                pass
        if self._rest_task:
            self._rest_task.cancel()
            try:
                await self._rest_task
            except asyncio.CancelledError:
                pass
        if self._websocket:
            await self._websocket.close()
        logger.info("WebSocket соединение закрыто")


# ==============================================================================
# ПРИВАТНЫЙ WEBSOCKET ДЛЯ ОРДЕРОВ (OrderWebSocketManager)
# ==============================================================================

class OrderWebSocketManager:
    def __init__(self, exchange_name: str, api_key: str, api_secret: str, testnet: bool = False):
        self.exchange_name = exchange_name.lower()
        self.api_key = api_key
        self.api_secret = api_secret
        self.testnet = testnet
        self._websocket = None
        self._running = False
        self._callback = None
        self._receive_task = None
        self._heartbeat_task = None
        self._reconnect_lock = asyncio.Lock()
        self._reconnecting = False
        self._last_message_ts = time.monotonic()
        self._stale_timeout = WS_STALE_TIMEOUT

        self._callback_semaphore = asyncio.Semaphore(50)
        self._active_tasks = set()

        if exchange_name == 'bybit':
            base = "wss://stream.bybit.com/v5/private" if not testnet else "wss://stream-testnet.bybit.com/v5/private"
            self.ws_url = base
        else:
            raise ValueError("Only Bybit supported for private order websocket")

    def set_callback(self, callback: Callable[[Dict], Awaitable[None]]):
        self._callback = callback

    async def connect(self, max_retries: int = 3):
        for attempt in range(max_retries):
            try:
                async with self._reconnect_lock:
                    self._websocket = await websockets.connect(
                        self.ws_url,
                        ping_interval=20,
                        ping_timeout=10
                    )
                    expires = int((time.time() + 30) * 1000)
                    signature_payload = f"GET/realtime{expires}"
                    signature = hmac.new(
                        self.api_secret.encode('utf-8'),
                        signature_payload.encode('utf-8'),
                        hashlib.sha256
                    ).hexdigest()
                    auth_msg = {
                        "op": "auth",
                        "args": [self.api_key, expires, signature]
                    }
                    await self._websocket.send(json.dumps(auth_msg))
                    resp = await asyncio.wait_for(self._websocket.recv(), timeout=5.0)
                    data = json.loads(resp)
                    if not data.get('success'):
                        logger.error(f"❌ Ошибка авторизации приватного WebSocket: {data}")
                        await self._websocket.close()
                        self._websocket = None
                        raise Exception("Auth failed")
                    logger.info("✅ Приватный WebSocket авторизован")

                    sub_success = False
                    for sub_attempt in range(3):
                        sub_msg = {"op": "subscribe", "args": ["order"]}
                        await self._websocket.send(json.dumps(sub_msg))
                        try:
                            sub_resp = await asyncio.wait_for(self._websocket.recv(), timeout=3.0)
                            sub_data = json.loads(sub_resp)
                            if sub_data.get('success'):
                                logger.info("✅ Подписка на канал order подтверждена")
                                sub_success = True
                                break
                            else:
                                logger.warning(f"⚠️ Подписка на order не подтверждена (попытка {sub_attempt+1}): {sub_data}")
                        except asyncio.TimeoutError:
                            logger.warning(f"⏱️ Таймаут подтверждения подписки (попытка {sub_attempt+1})")
                        await asyncio.sleep(1)
                    if not sub_success:
                        raise Exception("Не удалось подписаться на канал order после нескольких попыток")

                    self._running = True
                    self._last_message_ts = time.monotonic()

                    if self._receive_task:
                        self._receive_task.cancel()
                    if self._heartbeat_task:
                        self._heartbeat_task.cancel()
                    self._receive_task = asyncio.create_task(self._receive_loop())
                    self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
                    return
            except Exception as e:
                logger.error(f"Ошибка подключения (попытка {attempt+1}/{max_retries}): {e}")
                if attempt < max_retries - 1:
                    await asyncio.sleep(2 ** attempt)
                else:
                    raise

    async def _receive_loop(self):
        while self._running:
            try:
                if self._websocket is None:
                    await asyncio.sleep(0.5)
                    continue
                message = await self._websocket.recv()
                data = json.loads(message)
                self._last_message_ts = time.monotonic()

                if data.get('success') is False:
                    logger.error(f"Ошибка от сервера: {data}")
                    continue

                if 'topic' in data and data['topic'] == 'order':
                    if self._callback:
                        asyncio.create_task(self._safe_callback(data['data']))
            except websockets.exceptions.ConnectionClosed:
                logger.warning("Приватный WebSocket закрыт, переподключение...")
                await self._reconnect()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Ошибка в receive_loop: {e}")
                await asyncio.sleep(1)

    async def _safe_callback(self, event: Dict):
        if self._callback is None:
            return

        task = asyncio.create_task(self._callback(event))
        self._active_tasks.add(task)

        try:
            async with self._callback_semaphore:
                await asyncio.wait_for(task, timeout=30.0)
        except asyncio.TimeoutError:
            if not task.done():
                task.cancel()
            logger.warning(f"Колбэк OrderWebSocket превысил таймаут 30с (событие: {event.get('orderId')})")
        except Exception as e:
            logger.error(f"Ошибка в колбэке OrderWebSocket: {e}", exc_info=True)
        finally:
            self._active_tasks.discard(task)

    async def _cancel_all_tasks(self):
        if not self._active_tasks:
            return
        for task in list(self._active_tasks):
            if not task.done():
                task.cancel()
        if self._active_tasks:
            await asyncio.gather(*self._active_tasks, return_exceptions=True)
            self._active_tasks.clear()

    async def _heartbeat_loop(self):
        while self._running:
            try:
                await asyncio.sleep(10)
                if not self._running:
                    break
                now = time.monotonic()
                if now - self._last_message_ts > self._stale_timeout:
                    logger.warning("Приватный WebSocket stale, переподключение...")
                    await self._reconnect()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Ошибка heartbeat: {e}")

    async def _reconnect(self):
        current = asyncio.current_task()
        async with self._reconnect_lock:
            if self._reconnecting:
                return
            self._reconnecting = True
            try:
                await self._cancel_all_tasks()

                # FIX 2: НЕ отменяем себя.
                if (self._receive_task
                        and self._receive_task is not current
                        and not self._receive_task.done()):
                    self._receive_task.cancel()
                    try:
                        await asyncio.wait_for(self._receive_task, timeout=2.0)
                    except (asyncio.TimeoutError, asyncio.CancelledError):
                        pass
                if (self._heartbeat_task
                        and self._heartbeat_task is not current
                        and not self._heartbeat_task.done()):
                    self._heartbeat_task.cancel()
                    try:
                        await asyncio.wait_for(self._heartbeat_task, timeout=2.0)
                    except (asyncio.TimeoutError, asyncio.CancelledError):
                        pass

                if self._websocket:
                    try:
                        await self._websocket.close()
                    except Exception:
                        pass
                    self._websocket = None

                # FIX 2: inline-подключение. self.connect() брал бы
                # _reconnect_lock повторно → дедлок.
                attempt = 0
                while self._running:
                    try:
                        await self._connect_inline(current)
                        logger.info("Приватный WebSocket успешно переподключён")
                        break
                    except Exception as e:
                        attempt += 1
                        if attempt > 10:
                            logger.critical(
                                "Приватный WebSocket: превышено число "
                                "попыток реконнекта"
                            )
                            break
                        delay = min(30, 2 ** attempt)
                        logger.error(
                            f"Ошибка переподключения (попытка {attempt}), "
                            f"повтор через {delay}с: {e}"
                        )
                        await asyncio.sleep(delay)
            except Exception as e:
                logger.error(f"Критическая ошибка в _reconnect: {e}")
            finally:
                self._reconnecting = False

    async def _connect_inline(self, current: Optional[asyncio.Task]):
        """FIX 2: коннект + auth + subscribe без повторного захвата
        _reconnect_lock и без спавна уже запущенных receive/heartbeat."""
        if not self._running:
            # Защита от гонки с параллельным close().
            raise RuntimeError("OrderWebSocketManager is shutting down")

        self._websocket = await websockets.connect(
            self.ws_url, ping_interval=20, ping_timeout=10
        )
        expires = int((time.time() + 30) * 1000)
        signature_payload = f"GET/realtime{expires}"
        signature = hmac.new(
            self.api_secret.encode('utf-8'),
            signature_payload.encode('utf-8'),
            hashlib.sha256
        ).hexdigest()
        auth_msg = {"op": "auth", "args": [self.api_key, expires, signature]}
        await self._websocket.send(json.dumps(auth_msg))
        resp = await asyncio.wait_for(self._websocket.recv(), timeout=5.0)
        data = json.loads(resp)
        if not data.get('success'):
            try:
                await self._websocket.close()
            except Exception:
                pass
            self._websocket = None
            raise Exception(f"Auth failed: {data}")

        sub_success = False
        for sub_attempt in range(3):
            sub_msg = {"op": "subscribe", "args": ["order"]}
            await self._websocket.send(json.dumps(sub_msg))
            try:
                sub_resp = await asyncio.wait_for(
                    self._websocket.recv(), timeout=3.0
                )
                sub_data = json.loads(sub_resp)
                if sub_data.get('success'):
                    sub_success = True
                    break
            except asyncio.TimeoutError:
                pass
            await asyncio.sleep(1)
        if not sub_success:
            raise Exception("Не удалось подписаться на канал order")

        self._running = True
        self._last_message_ts = time.monotonic()

        if self._receive_task is not current and (
            self._receive_task is None or self._receive_task.done()
        ):
            self._receive_task = asyncio.create_task(self._receive_loop())
        if self._heartbeat_task is not current and (
            self._heartbeat_task is None or self._heartbeat_task.done()
        ):
            self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

    async def close(self):
        self._running = False
        await self._cancel_all_tasks()
        if self._receive_task:
            self._receive_task.cancel()
        if self._heartbeat_task:
            self._heartbeat_task.cancel()
        if self._websocket:
            await self._websocket.close()
        logger.info("Приватный WebSocket закрыт")


# ==============================================================================
# API АДАПТЕР
# ==============================================================================

class OrderStatus(Enum):
    OPEN = "open"
    CLOSED = "closed"
    CANCELED = "canceled"
    PENDING = "pending"
    REJECTED = "rejected"


@dataclass
class Order:
    id: str
    symbol: str
    side: str
    type: str
    price: float
    amount: float
    filled: float
    status: OrderStatus
    timestamp: float
    stop_price: Optional[float] = None


class ExchangeAdapter:
    FUTURES_TYPE_CANDIDATES = ('swap', 'future', 'linear')

    @staticmethod
    def _resolve_linear_symbol(exchange, symbol: str) -> Optional[str]:
        """Возвращает символ, гарантированно присутствующий в exchange.markets как linear."""
        if not exchange or not exchange.markets:
            return None

        base_symbol = symbol.split(':')[0] if ':' in symbol else symbol
        clean = base_symbol.replace('/', '').upper()

        candidates: List[str] = []
        if '/' in base_symbol:
            parts = base_symbol.split('/')
            if len(parts) >= 2:
                base, quote = parts[0], parts[1]
                candidates.append(f"{base}/{quote}:{quote}")
                candidates.append(f"{base}/{quote}")
        candidates.append(clean)
        if clean.endswith('USDT'):
            b = clean[:-4]
            candidates.append(f"{b}/USDT:USDT")
            candidates.append(f"{b}/USDT")

        seen = set()
        for c in candidates:
            if not c or c in seen:
                continue
            seen.add(c)
            m = exchange.markets.get(c)
            if m and m.get('linear'):
                return c
        return None

    def __init__(self, exchange_name: str, api_key: str, api_secret: str, testnet: bool = False, config = None):
        self.exchange_name = exchange_name.lower()
        self.api_key = api_key
        self.api_secret = api_secret
        self.testnet = testnet
        self.config = config
        self.exchange = None
        self._last_request_time = 0
        self._rate_limit_lock = asyncio.Lock()
        self._leverage_cache: Dict[str, int] = {}
        self._margin_mode_cache: Dict[str, str] = {}
        self._open_orders_count: Dict[str, int] = {}
        self._open_orders_cache: Dict[str, int] = {}
        self._open_orders_cache_ts: Dict[str, float] = {}
        self._open_orders_cache_lock = asyncio.Lock()
        self._orders_lock = asyncio.Lock()
        self._balance_failure_count: Dict[str, int] = {}
        self._balance_last_failure_time: Dict[str, float] = {}
        self._cached_balance: Optional[Dict] = None
        self._balance_lock = asyncio.Lock()
        self.risk_manager = None

        self.circuit_breaker = CircuitBreaker(
            name="exchange_api",
            failure_threshold=getattr(config, 'circuit_breaker_failure_threshold', 5),
            recovery_timeout=getattr(config, 'circuit_breaker_recovery_timeout', 60),
            retry_exceptions=(ccxt.NetworkError, ccxt.RateLimitExceeded, TimeoutError, ConnectionError)
        )

        self._ticker_cache = {}
        self._ticker_cache_ttl = 1.0
        self._ticker_cache_lock = asyncio.Lock()

        self._resolved_default_type = None

    def _round_amount(self, symbol: str, raw_amount: float) -> float:
        if not self.exchange:
            return raw_amount
        try:
            rounded = self.exchange.amount_to_precision(symbol, raw_amount)
            return float(rounded)
        except Exception:
            return raw_amount

    def _usdt_to_contracts(self, symbol: str, amount_usdt: float, price: float) -> float:
        try:
            market = self.exchange.market(symbol)
        except ccxt.BadSymbol:
            raise ValueError(f"Symbol {symbol} not found in exchange markets")
        if not market.get('linear'):
            raise ValueError(f"Symbol {symbol} is not linear futures")
        contract_size = market.get('contractSize', 1.0)
        if contract_size and price and price > 0:
            raw = amount_usdt / (price * contract_size)
            rounded = self._round_amount(symbol, raw)
            min_amount = market.get('limits', {}).get('amount', {}).get('min', 0)
            if min_amount and rounded < min_amount:
                logger.warning(f"Количество {rounded} < минимума {min_amount} для {symbol}")
                return 0.0
            return rounded
        raise ValueError("Only futures are supported")

    def contracts_to_usdt(self, symbol: str, contracts: float, price: float) -> float:
        try:
            market = self.exchange.market(symbol)
        except ccxt.BadSymbol:
            raise ValueError(f"Символ {symbol} не найден")
        if not market.get('linear'):
            raise ValueError("Only futures are supported")
        contract_size = market.get('contractSize', 1.0)
        if contract_size and price and price > 0:
            return round(contracts * price * contract_size, 2)
        return 0.0

    def _round_to_tick(self, symbol: str, price: float) -> float:
        try:
            market = self.exchange.market(symbol)
        except ccxt.BadSymbol:
            raise ValueError(f"Symbol {symbol} not found")
        tick_size = market.get('precision', {}).get('price')
        if tick_size is None:
            tick_size = market.get('info', {}).get('priceFilter', {}).get('tickSize')
            if tick_size is None:
                tick_size = 0.00001
        return round(price / float(tick_size)) * float(tick_size)

    def _amount_to_contracts(self, symbol: str, amount_usdt: float, price: float) -> float:
        return self._usdt_to_contracts(symbol, amount_usdt, price)

    def _validate_order_params(self, symbol: str, side: str, amount: float, price: float = None):
        if amount <= 0:
            raise ValueError(f"Объём {amount} должен быть положительным")
        if side not in ('buy', 'sell'):
            raise ValueError(f"Некорректная сторона: {side}")
        if price is not None and price <= 0:
            raise ValueError(f"Цена {price} должна быть положительной")
        return True

    @with_retry()
    async def connect(self):
        exchange_class = {'bybit': ccxt_async.bybit, 'mexc': ccxt_async.mexc}.get(self.exchange_name)
        if not exchange_class:
            raise ValueError(f"Неподдерживаемая биржа: {self.exchange_name}")

        base_opts = {
            'apiKey': self.api_key,
            'secret': self.api_secret,
            'enableRateLimit': True,
        }
        test_symbol = (
            self.config.futures_symbols[0]
            if self.config and self.config.futures_symbols
            else None
        )
        last_error = None

        for dtype in self.FUTURES_TYPE_CANDIDATES:
            ex = None
            try:
                opts = dict(base_opts)
                opts['options'] = {'defaultType': dtype}
                ex = exchange_class(opts)
                if self.testnet:
                    ex.set_sandbox_mode(True)
                await ex.load_markets()

                ok = False
                resolved = None
                if test_symbol:
                    resolved = self._resolve_linear_symbol(ex, test_symbol)
                    ok = resolved is not None
                else:
                    ok = any(m.get('linear') for m in ex.markets.values())

                if not ok:
                    logger.warning(f"{self.exchange_name} defaultType='{dtype}': {test_symbol} не linear — следующий")
                    try:
                        await ex.close()
                    except Exception:
                        pass
                    continue

                self.exchange = ex
                self._resolved_default_type = dtype
                logger.info(
                    f"✅ {self.exchange_name} futures defaultType='{dtype}', "
                    f"{test_symbol} → '{resolved}'"
                )
                break
            except Exception as e:
                last_error = e
                logger.warning(f"{self.exchange_name} defaultType='{dtype}' не сработал: {e}")
                if ex:
                    try:
                        await ex.close()
                    except Exception:
                        pass
                continue

        if self.exchange is None:
            raise RuntimeError(f"Не удалось определить defaultType: {last_error}")

        if self.config:
            await self._setup_futures_config()

        logger.info(
            f"Подключен к {self.exchange_name}, режим: "
            f"{getattr(self, '_resolved_default_type', 'unknown')}, тестнет: {self.testnet}"
        )

    async def _can_open_new_order(self, symbol: str) -> Tuple[bool, str]:
        if not self.config:
            return True, "OK"
        limit = self.config.max_open_orders_per_symbol
        try:
            async with self._open_orders_cache_lock:
                now = time.time()
                if symbol not in self._open_orders_cache or now - self._open_orders_cache_ts.get(symbol, 0) > 1.0:
                    orders = await self.fetch_open_orders(symbol)
                    self._open_orders_cache[symbol] = len(orders)
                    self._open_orders_cache_ts[symbol] = now
                count = self._open_orders_cache[symbol]
                if count >= limit:
                    return False, f"Превышен лимит ордеров по {symbol}: {count}/{limit}"
                return True, "OK"
        except Exception as e:
            logger.error(f"Ошибка получения открытых ордеров для {symbol}: {e}")
            async with self._orders_lock:
                count = self._open_orders_count.get(symbol, 0)
                if count >= limit:
                    return False, f"Превышен лимит ордеров по {symbol} (кэш): {count}/{limit}"
                return True, "OK"

    async def _increment_orders_count(self, symbol: str):
        async with self._orders_lock:
            self._open_orders_count[symbol] = self._open_orders_count.get(symbol, 0) + 1

    async def _decrement_orders_count(self, symbol: str):
        async with self._orders_lock:
            current = self._open_orders_count.get(symbol, 0)
            if current > 0:
                self._open_orders_count[symbol] = current - 1

    @with_retry()
    async def _setup_futures_config(self):
        try:
            await self.set_position_mode(self.config.position_mode)

            for symbol in self.config.futures_symbols:
                await self.set_leverage(symbol, self.config.leverage)
                await self.set_margin_mode(symbol, self.config.margin_mode)

            logger.info(f"Фьючерсы настроены: плечо {self.config.leverage}x, режим {self.config.margin_mode}")
        except Exception as e:
            logger.error(f"Ошибка настройки фьючерсов: {e}")

    @with_retry()
    async def set_leverage(self, symbol: str, leverage: int):
        await self._rate_limit()
        try:
            if self.exchange_name == 'bybit':
                symbol_clean = cached_normalize_symbol(symbol, add_slash=False)

                params = {
                    'category': 'linear',
                    'symbol': symbol_clean,
                    'buyLeverage': str(leverage),
                    'sellLeverage': str(leverage)
                }

                try:
                    response = await self.exchange.v5_private_post_position_set_leverage(params)
                    self._leverage_cache[symbol] = leverage
                    logger.info(f"Leverage set to {leverage}x for {symbol}")
                except AttributeError:
                    await self.exchange.set_leverage(leverage, symbol)
                    self._leverage_cache[symbol] = leverage
                    logger.info(f"Leverage set to {leverage}x for {symbol} (fallback)")

        except Exception as e:
            if '110043' not in str(e):
                logger.error(f"Ошибка установки плеча для {symbol}: {e}")
                raise
            else:
                logger.debug(f"Leverage already set for {symbol}")

    @with_retry()
    async def set_position_mode(self, mode: str = "one-way"):
        await self._rate_limit()
        try:
            if self.exchange_name == 'bybit':
                params = {
                    'category': 'linear',
                    'mode': 0 if mode == "one-way" else 1
                }

                try:
                    await self.exchange.v5_private_post_position_switch_position_mode(params)
                    logger.info(f"Position mode set to {mode}")
                except AttributeError:
                    if hasattr(self.exchange, 'set_position_mode'):
                        await self.exchange.set_position_mode(mode)
                    logger.warning(f"Could not set position mode to {mode}")

        except Exception as e:
            if 'mode already' not in str(e).lower():
                logger.error(f"Ошибка установки режима позиции: {e}")

    @with_retry()
    async def set_margin_mode(self, symbol: str, margin_mode: str = "ISOLATED"):
        await self._rate_limit()
        try:
            if self.exchange_name == 'bybit':
                symbol_clean = cached_normalize_symbol(symbol, add_slash=False)
                params = {
                    'category': 'linear',
                    'symbol': symbol_clean,
                    'tradeMode': 0 if margin_mode == "CROSS" else 1
                }

                try:
                    await self.exchange.v5_private_post_position_switch_margin_mode(params)
                    self._margin_mode_cache[symbol] = margin_mode
                    logger.info(f"Margin mode set to {margin_mode} for {symbol}")
                except AttributeError:
                    logger.warning(f"Could not set margin mode for {symbol}")

        except Exception as e:
            if 'already' not in str(e).lower():
                logger.error(f"Ошибка установки режима маржи: {e}")

    async def _rate_limit(self):
        async with self._rate_limit_lock:
            now = time.time()
            elapsed = now - self._last_request_time
            if elapsed < 0.1:
                await asyncio.sleep(0.1 - elapsed)
            self._last_request_time = time.time()

    @with_retry()
    async def _fetch_ticker_impl(self, symbol: str) -> Dict:
        await self._rate_limit()
        try:
            ticker = await self.exchange.fetch_ticker(symbol)
            return {
                'symbol': ticker['symbol'],
                'bid': ticker['bid'],
                'ask': ticker['ask'],
                'last': ticker['last'],
                'volume': ticker.get('quoteVolume', 0)
            }
        except ccxt.BadSymbol:
            logger.error(f"Символ {symbol} не найден на бирже")
            return None

    async def _get_ticker_impl(self, symbol: str) -> Dict:
        now = time.time()
        async with self._ticker_cache_lock:
            if symbol in self._ticker_cache and now - self._ticker_cache[symbol]['ts'] < self._ticker_cache_ttl:
                return self._ticker_cache[symbol]['data']
        data = await self.circuit_breaker.call(self._fetch_ticker_impl, symbol)
        if data is not None:
            async with self._ticker_cache_lock:
                self._ticker_cache[symbol] = {'data': data, 'ts': now}
        return data

    async def get_ticker(self, symbol: str) -> Dict:
        return await self._get_ticker_impl(symbol)

    @with_retry()
    async def _get_account_balance_impl(self, currency: str = 'USDT') -> Dict:
        await self._rate_limit()
        balance = await self.exchange.fetch_balance()
        total = balance['total'].get(currency, 0.0)
        free = balance['free'].get(currency, 0.0)
        used = balance['used'].get(currency, 0.0)
        positions = balance.get('info', {}).get('result', {}).get('list', [])
        unrealized_pnl = 0.0
        for pos in positions:
            if pos.get('symbol', '').endswith(currency):
                unrealized_pnl += float(pos.get('unrealisedPnl', 0))
        return {
            'total': total + unrealized_pnl,
            'free': free,
            'used': used,
            'unrealized_pnl': unrealized_pnl
        }

    async def get_account_balance(self, currency: str = 'USDT') -> Dict:
        return await self.circuit_breaker.call(self._get_account_balance_impl, currency)

    async def create_market_order(self, symbol: str, side: str, amount: float,
                                  timeout: int = 10, reduce_only: bool = False) -> Order:
        self._validate_order_params(symbol, side, amount)
        can_open, limit_msg = await self._can_open_new_order(symbol)
        if not can_open:
            raise Exception(f"Превышен лимит ордеров по {symbol}: {limit_msg}")

        params = {}
        if reduce_only:
            params['reduceOnly'] = True

        ticker = await self._get_ticker_impl(symbol)
        if ticker is None:
            raise ccxt.BadSymbol(f"Символ {symbol} не найден")
        price = ticker['last']

        try:
            contracts = self._usdt_to_contracts(symbol, amount, price)
        except ValueError as e:
            logger.error(f"Conversion error: {e}")
            return None

        if contracts == 0:
            raise ValueError(f"Расчётное количество контрактов равно 0 для {symbol} при объёме {amount} USDT (цена {price}).")

        order = None
        order_created = False
        try:
            async def _do_create():
                return await asyncio.wait_for(
                    self.exchange.create_market_order(
                        symbol, side.lower(), contracts, params
                    ),
                    timeout=timeout
                )

            order = await self.circuit_breaker.call(_do_create, bypass_open=reduce_only)
            if order is None:
                return None

            await self._increment_orders_count(symbol)
            order_created = True

            filled_contracts = float(order.get('filled', 0.0))
            avg_price = float(order.get('price', price)) or float(order.get('average', price))
            filled_usdt = self.contracts_to_usdt(symbol, filled_contracts, avg_price)
            amount_usdt_actual = self.contracts_to_usdt(symbol, contracts, avg_price)

            return Order(
                id=order['id'],
                symbol=order['symbol'],
                side=side,
                type='market',
                price=avg_price,
                amount=amount_usdt_actual,
                filled=filled_usdt,
                status=OrderStatus(order['status']),
                timestamp=time.time()
            )
        except Exception as e:
            if order_created:
                await self._decrement_orders_count(symbol)
            logger.error(f"Ошибка создания рыночного ордера: {e}")
            return None

    async def create_limit_order(
        self,
        symbol: str,
        side: str,
        amount_usdt: float,
        price: Optional[float] = None,
        timeout: int = 5,
        reduce_only: bool = False
    ) -> Optional[Order]:
        self._validate_order_params(symbol, side, amount_usdt, price)
        can, msg = await self._can_open_new_order(symbol)
        if not can:
            logger.warning(f"Не удалось создать ордер: {msg}")
            return None

        await self._rate_limit()
        side_lower = side.lower()
        if side_lower not in ['buy', 'sell']:
            raise ValueError(f"Некорректная сторона: {side}")

        order = None
        order_created = False
        try:
            if price is None:
                ticker = await self.get_ticker(symbol)
                if ticker is None:
                    logger.error(f"Не удалось получить тикер для {symbol}")
                    return None
                price = ticker['bid'] if side_lower == 'buy' else ticker['ask']

            price = self._round_to_tick(symbol, price)

            try:
                contracts = self._usdt_to_contracts(symbol, amount_usdt, price)
            except ValueError as e:
                logger.error(f"Conversion error: {e}")
                return None

            if contracts == 0:
                logger.warning(f"Нулевое количество контрактов для {symbol} при объёме {amount_usdt} USDT")
                return None

            params = {}
            if reduce_only:
                params['reduceOnly'] = True

            order = await asyncio.wait_for(
                self.exchange.create_limit_order(symbol, side_lower, contracts, price, params),
                timeout=timeout
            )
            if order is None:
                return None

            await self._increment_orders_count(symbol)
            order_created = True

            filled_contracts = float(order.get('filled', 0.0))
            avg_price = float(order.get('price', price)) or float(order.get('average', price))
            filled_usdt = self.contracts_to_usdt(symbol, filled_contracts, avg_price)
            amount_usdt_actual = self.contracts_to_usdt(symbol, contracts, avg_price)

            order_obj = Order(
                id=order['id'],
                symbol=symbol,
                side=side,
                type='limit',
                price=avg_price,
                amount=amount_usdt_actual,
                filled=filled_usdt,
                status=OrderStatus(order['status']),
                timestamp=time.time()
            )

            start_time = time.time()
            while time.time() - start_time < timeout:
                await asyncio.sleep(0.5)
                status = await self.get_order_status(order['id'], symbol)
                if status and status.status == OrderStatus.CLOSED:
                    order_obj.status = OrderStatus.CLOSED
                    order_obj.filled = status.filled
                    return order_obj
                elif status and status.status == OrderStatus.CANCELED:
                    break

            if order and order_obj.status == OrderStatus.OPEN and order_obj.filled > 0:
                logger.warning(f"Лимитный ордер {order.id} частично исполнен на {order_obj.filled}, отменяем остаток")
                cancelled = False
                try:
                    await self.cancel_order(order.id, symbol)
                    cancelled = True
                except Exception as e:
                    logger.warning(f"Не удалось отменить лимитный ордер {order.id}: {e}")

                if not cancelled and order_obj.filled > 0:
                    logger.warning(f"⚠️ {symbol}: не удалось отменить остаток лимитного ордера {order.id}, возвращаем OPEN")
                    return Order(
                        id=order.id,
                        symbol=symbol,
                        side=side,
                        type='limit',
                        price=order_obj.price,
                        amount=order_obj.filled,
                        filled=order_obj.filled,
                        status=OrderStatus.OPEN,
                        timestamp=time.time()
                    )

                if cancelled:
                    return Order(
                        id=order.id,
                        symbol=symbol,
                        side=side,
                        type='limit',
                        price=order_obj.price,
                        amount=order_obj.filled,
                        filled=order_obj.filled,
                        status=OrderStatus.CLOSED,
                        timestamp=time.time()
                    )

            if order:
                status = await self.get_order_status(order.id, symbol)
                filled = status.filled if status else 0
                remaining = amount_usdt - filled
                if remaining > 0:
                    cancelled = False
                    for attempt in range(3):
                        if await self.cancel_order(order.id, symbol):
                            cancelled = True
                            break
                        await asyncio.sleep(0.5)
                    if not cancelled:
                        if filled > 0:
                            return Order(
                                id=order.id,
                                symbol=symbol,
                                side=side,
                                type='limit',
                                price=avg_price,
                                amount=filled,
                                filled=filled,
                                status=OrderStatus.OPEN,
                                timestamp=time.time()
                            )
                        return None

                    if remaining > 0:
                        try:
                            market_order = await self.create_market_order(symbol, side, remaining, timeout=2, reduce_only=reduce_only)
                            if market_order and market_order.status == OrderStatus.CLOSED:
                                total_filled = filled + market_order.filled
                                total_cost = filled * avg_price + market_order.price * market_order.filled
                                avg_price_final = total_cost / total_filled if total_filled > 0 else avg_price
                                return Order(
                                    id=order.id,
                                    symbol=symbol,
                                    side=side,
                                    type='limit',
                                    price=avg_price_final,
                                    amount=total_filled,
                                    filled=total_filled,
                                    status=OrderStatus.CLOSED,
                                    timestamp=time.time()
                                )
                            else:
                                status_order = await self.get_order_status(order.id, symbol)
                                filled_actual = status_order.filled if status_order else filled
                                amount_actual = status_order.amount if status_order else filled
                                return Order(
                                    id=order.id,
                                    symbol=symbol,
                                    side=side,
                                    type='limit',
                                    price=avg_price,
                                    amount=amount_actual,
                                    filled=filled_actual,
                                    status=OrderStatus.OPEN,
                                    timestamp=time.time()
                                )
                        except Exception:
                            status_order = await self.get_order_status(order.id, symbol)
                            filled_actual = status_order.filled if status_order else filled
                            amount_actual = status_order.amount if status_order else filled
                            return Order(
                                id=order.id,
                                symbol=symbol,
                                side=side,
                                type='limit',
                                price=avg_price,
                                amount=amount_actual,
                                filled=filled_actual,
                                status=OrderStatus.OPEN,
                                timestamp=time.time()
                            )
                else:
                    order_obj.status = OrderStatus.CLOSED
                    order_obj.filled = filled
                    return order_obj

            return None

        except Exception as e:
            if order_created:
                await self._decrement_orders_count(symbol)
            logger.error(f"Ошибка создания лимитного ордера: {e}")
            return None

    async def create_stop_loss_order(
        self,
        symbol: str,
        side: str,
        amount_usdt: float,
        stop_price: float,
        timeout: int = 10,
        reduce_only: bool = True
    ) -> Optional[Order]:
        self._validate_order_params(symbol, side, amount_usdt, stop_price)
        can, msg = await self._can_open_new_order(symbol)
        if not can:
            logger.warning(f"Не удалось создать ордер: {msg}")
            return None

        await self._rate_limit()
        stop_price = self._round_to_tick(symbol, stop_price)
        contracts = self._usdt_to_contracts(symbol, amount_usdt, stop_price)

        if contracts == 0:
            logger.warning(f"Нулевое количество контрактов для {symbol} при объёме {amount_usdt} USDT (цена {stop_price})")
            return None

        order = None
        order_created = False
        try:
            client_order_id = f"sl_{symbol}_{int(time.time())}_{uuid.uuid4().hex[:6]}"
            if self.exchange_name == 'bybit':
                # Bybit v5: standalone условный ордер требует triggerPrice
                # + triggerBy + orderFilter=StopOrder. Использование
                # stopLossPrice здесь привязывает SL к другой сущности
                # (order-attached SL) и не создаёт standalone conditional.
                params = {
                    'category': 'linear',
                    'triggerPrice': stop_price,
                    'triggerBy': 'LastPrice',
                    'reduceOnly': reduce_only,
                    'clientOrderId': client_order_id,
                    'orderFilter': 'StopOrder',
                }
            else:
                # Универсальный путь (MEXC и др.): legacy stopLossPrice.
                params = {}
                if reduce_only:
                    params['reduceOnly'] = True
                params['clientOrderId'] = client_order_id
                params['stopLossPrice'] = stop_price

            async def _do_create_sl():
                return await asyncio.wait_for(
                    self.exchange.create_order(
                        symbol, 'market', side.lower(), contracts, None, params
                    ),
                    timeout=timeout
                )

            try:
                order = await self.circuit_breaker.call(_do_create_sl, bypass_open=True)
            except Exception as e:
                if 'reduceOnly' in str(e).lower():
                    logger.warning(f"Попытка создать reduceOnly стоп-ордер для {symbol} без позиции: {e}")
                    return None
                logger.error(f"Ошибка создания стоп-лосс ордера: {e}")
                return None

            if order is None:
                return None

            await self._increment_orders_count(symbol)
            order_created = True

            filled_contracts = float(order.get('filled', 0.0))
            avg_price = float(order.get('price', stop_price)) or float(order.get('average', stop_price))
            filled_usdt = self.contracts_to_usdt(symbol, filled_contracts, avg_price)
            amount_usdt_actual = self.contracts_to_usdt(symbol, contracts, avg_price)

            result = Order(
                id=order['id'],
                symbol=symbol,
                side=side,
                type='stop_market',
                price=0,
                amount=amount_usdt_actual,
                filled=filled_usdt,
                status=OrderStatus.PENDING,
                timestamp=time.time(),
                stop_price=stop_price
            )
            return result

        except Exception as e:
            if order_created:
                await self._decrement_orders_count(symbol)
            logger.error(f"Ошибка создания стоп-лосс ордера: {e}")
            return None

    @with_retry()
    async def _cancel_order_impl(self, order_id: str, symbol: str) -> bool:
        await self._rate_limit()
        await self.exchange.cancel_order(order_id, symbol)
        await self._decrement_orders_count(symbol)
        return True

    async def cancel_order(self, order_id: str, symbol: str) -> bool:
        return await asyncio.wait_for(
            self.circuit_breaker.call(self._cancel_order_impl, order_id, symbol),
            timeout=10.0
        )

    @with_retry()
    async def _fetch_open_orders_impl(self, symbol: str) -> List[Dict]:
        await self._rate_limit()
        return await self.exchange.fetch_open_orders(symbol)

    async def fetch_open_orders(self, symbol: str) -> List[Dict]:
        return await asyncio.wait_for(
            self.circuit_breaker.call(self._fetch_open_orders_impl, symbol),
            timeout=10.0
        )

    async def get_account_balance_with_retry(
        self,
        currency: str = 'USDT',
        max_retries: int = 3,
        base_delay: float = 1.0
    ) -> Optional[Dict]:
        last_error = None

        for attempt in range(max_retries):
            try:
                result = await self.get_account_balance(currency)
                async with self._balance_lock:
                    self._balance_failure_count[currency] = 0
                    self._balance_last_failure_time.pop(currency, None)
                    self._cached_balance = result
                return result
            except Exception as e:
                last_error = e
                async with self._balance_lock:
                    self._balance_failure_count[currency] = self._balance_failure_count.get(currency, 0) + 1
                    self._balance_last_failure_time[currency] = time.time()

                delay = base_delay * (2 ** attempt)
                delay = delay * (0.8 + 0.4 * random.random())

                if attempt < max_retries - 1:
                    logger.warning(f"⚠️ Ошибка получения баланса {currency} (попытка {attempt + 1}/{max_retries}): {e}")
                    await asyncio.sleep(delay)
                else:
                    logger.error(f"❌ Не удалось получить баланс {currency} после {max_retries} попыток")

        if last_error:
            raise last_error
        return None

    async def get_account_balance_safe(self, currency: str = 'USDT') -> Dict:
        try:
            return await self.get_account_balance_with_retry(currency)
        except Exception as e:
            logger.error(f"❌ Ошибка получения баланса {currency}, возвращаем кэш")
            async with self._balance_lock:
                if self._cached_balance:
                    logger.warning(f"   Используем кэш: {self._cached_balance.get('total', 0):.2f} {currency}")
                    return self._cached_balance
            try:
                balance = await self.get_account_balance(currency)
                async with self._balance_lock:
                    self._cached_balance = balance
                return balance
            except Exception as e2:
                logger.error(f"❌ Критическая ошибка: не удалось получить баланс: {e2}")
                if hasattr(self, 'risk_manager') and self.risk_manager is not None:
                    try:
                        fallback = self.risk_manager.get_current_capital()
                        logger.warning(f"   Используем fallback капитал из risk_manager: {fallback:.2f} {currency}")
                        return {'total': fallback, 'free': fallback, 'used': 0.0, 'unrealized_pnl': 0.0}
                    except Exception:
                        pass
                logger.critical("Нет кэша и fallback, возвращаем 0")
                return {'total': 0.0, 'free': 0.0, 'used': 0.0, 'unrealized_pnl': 0.0}

    @with_retry()
    async def create_take_profit_order(
        self,
        symbol: str,
        side: str,
        amount_usdt: float,
        price: float,
        reduce_only: bool = True
    ) -> Optional[Order]:
        self._validate_order_params(symbol, side, amount_usdt, price)
        price = self._round_to_tick(symbol, price)
        return await self.create_limit_order(symbol, side, amount_usdt, price, reduce_only=reduce_only)

    @with_retry()
    async def create_or_update_stop_loss(
        self,
        symbol: str,
        side: str,
        amount: float,
        stop_price: float,
        existing_order_id: Optional[str] = None,
        reduce_only: bool = True
    ) -> Optional[Order]:
        await self._rate_limit()
        stop_price = self._round_to_tick(symbol, stop_price)
        original_order_id = existing_order_id

        if existing_order_id:
            try:
                status = await self.get_order_status(existing_order_id, symbol)
                if status and status.status in (OrderStatus.OPEN, OrderStatus.PENDING):
                    success = await self.amend_stop_loss(symbol, existing_order_id, stop_price)
                    if success:
                        updated = await self.get_order_status(existing_order_id, symbol)
                        if updated:
                            logger.debug(f"Стоп-ордер {existing_order_id} обновлён до {stop_price} для {symbol}")
                            return updated
                    # Amend не удался, но ордер ещё активен — принудительно отменяем,
                    # иначе далее будет создан ВТОРОЙ стоп-ордер (гонка/дубликат).
                    logger.warning(
                        f"Amend стоп-ордера {existing_order_id} не удался, "
                        f"принудительно отменяем перед созданием нового"
                    )
                    cancelled = await self._force_cancel_orders(
                        symbol, [existing_order_id], max_retries=5
                    )
                    if not cancelled:
                        logger.warning(
                            f"Не удалось отменить {existing_order_id}, "
                            f"пробуем cancel_all_orders перед созданием нового стопа"
                        )
                        try:
                            await self.cancel_all_orders(symbol)
                        except Exception as e:
                            logger.error(f"cancel_all_orders для {symbol} не удался: {e}")
                    existing_order_id = None
                else:
                    existing_order_id = None
            except Exception as e:
                logger.warning(f"Ошибка при amend стоп-ордера {existing_order_id}: {e}")
                existing_order_id = None

        try:
            open_orders = await self.fetch_open_orders(symbol)
            # Bybit v5 отдаёт триггерную цену в info.triggerPrice,
            # признак условного ордера — в info.stopOrderType.
            def _is_stop_order(o: Dict) -> bool:
                if o.get('stopPrice') is not None or o.get('stopLossPrice') is not None:
                    return True
                info = o.get('info') or {}
                if info.get('triggerPrice') is not None:
                    return True
                if info.get('stopOrderType'):
                    return True
                return False

            stop_orders = [o for o in open_orders if _is_stop_order(o)]
            cancel_ids = [o['id'] for o in stop_orders if o['id'] != existing_order_id]
            if cancel_ids:
                cancelled = await self._force_cancel_orders(symbol, cancel_ids, max_retries=5)
                if not cancelled:
                    logger.warning(f"Не удалось отменить стоп-ордера {cancel_ids}, отменяем все ордера для {symbol}")
                    await self.cancel_all_orders(symbol)
                    open_orders_after = await self.fetch_open_orders(symbol)
                    if any(_is_stop_order(o) for o in open_orders_after):
                        logger.error(f"Не удалось отменить стоп-ордера для {symbol} даже после cancel_all_orders")
                        return None
        except Exception as e:
            logger.error(f"Ошибка при отмене стоп-ордеров: {e}")
            return None

        order = await self.create_stop_loss_order(symbol, side, amount, stop_price, reduce_only=reduce_only)
        if order:
            logger.info(f"Новый стоп-ордер создан для {symbol}: {order.id} по цене {stop_price}")
        return order

    @with_retry()
    async def amend_stop_loss(
        self,
        symbol: str,
        order_id: str,
        new_stop_price: float
    ) -> bool:
        await self._rate_limit()
        new_stop_price = self._round_to_tick(symbol, new_stop_price)
        try:
            if self.exchange_name == 'bybit':
                params = {
                    'category': 'linear',
                    'orderId': order_id,
                    'symbol': cached_normalize_symbol(symbol, add_slash=False),
                    'triggerPrice': str(new_stop_price),
                }
                await self.exchange.v5_private_post_order_amend(params)
                logger.debug(f"Stop loss amended for {symbol}: {new_stop_price}")
                return True
            else:
                await self.exchange.edit_order(order_id, symbol, 'stop_market', None, None, {'stopPrice': new_stop_price})
                return True
        except Exception as e:
            logger.error(f"Ошибка изменения стоп-лосса: {e}")
            return False

    @with_retry()
    async def get_order_status(self, order_id: str, symbol: str) -> Optional[Order]:
        await self._rate_limit()
        try:
            order = await asyncio.wait_for(
                self.exchange.fetch_order(order_id, symbol),
                timeout=10.0
            )
            price = float(order.get('price', 0)) or float(order.get('average', 0))
            filled_contracts = float(order.get('filled', 0.0))
            amount_contracts = float(order.get('amount', 0.0))
            filled_usdt = self.contracts_to_usdt(symbol, filled_contracts, price)
            amount_usdt = self.contracts_to_usdt(symbol, amount_contracts, price)
            return Order(
                id=order['id'],
                symbol=order['symbol'],
                side=order['side'],
                type=order['type'],
                price=price,
                amount=amount_usdt,
                filled=filled_usdt,
                status=OrderStatus(order['status']),
                timestamp=order['timestamp'],
                stop_price=order.get('stopPrice')
            )
        except Exception as e:
            logger.error(f"Ошибка получения статуса ордера: {e}")
            return None

    @with_retry()
    async def cancel_all_orders(self, symbol: str) -> int:
        await self._rate_limit()
        try:
            cancelled = await self.exchange.cancel_all_orders(symbol)
            async with self._orders_lock:
                self._open_orders_count[symbol] = 0
            return cancelled
        except Exception as e:
            logger.error(f"Ошибка отмены всех ордеров: {e}")
            return 0

    @with_retry()
    async def close_position(self, symbol: str, amount: float, side: str = 'sell') -> bool:
        try:
            order = await self.create_market_order(symbol, side, amount, reduce_only=True)
            return order is not None and order.status == OrderStatus.CLOSED
        except Exception:
            return False

    @with_retry()
    async def get_positions(self, symbol: Optional[str] = None) -> List[Dict]:
        await self._rate_limit()
        try:
            if hasattr(self.exchange, 'fetch_positions'):
                positions = await self.exchange.fetch_positions([symbol] if symbol else None)
                return [{
                    'symbol': p['symbol'],
                    'side': p['side'],
                    'contracts': p['contracts'],
                    'entry_price': p['entryPrice'],
                    'mark_price': p['markPrice'],
                    'unrealized_pnl': p['unrealizedPnl'],
                    'percentage': p['percentage']
                } for p in positions if float(p['contracts']) > 0]
        except Exception as e:
            logger.error(f"Ошибка получения позиций: {e}")
        return []

    async def sync_open_orders_count(self, symbols: List[str]):
        async with self._orders_lock:
            for symbol in symbols:
                try:
                    orders = await self.fetch_open_orders(symbol)
                    self._open_orders_count[symbol] = len(orders)
                except Exception:
                    pass

    async def disconnect(self):
        if self.exchange:
            await self.exchange.close()
        logger.info("Соединение с биржей закрыто")

    async def __aenter__(self):
        await self.connect()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.disconnect()

    async def _force_cancel_orders(self, symbol: str, order_ids: List[Optional[str]], max_retries: int = 5) -> bool:
        failed = []
        for order_id in order_ids:
            if not order_id:
                continue
            success = False
            for attempt in range(max_retries):
                try:
                    result = await self.cancel_order(order_id, symbol)
                    if result:
                        success = True
                        break
                except Exception as e:
                    if 'not found' in str(e).lower() or 'already canceled' in str(e).lower():
                        success = True
                        break
                    logger.warning(f"Попытка {attempt+1}/{max_retries} отмены ордера {order_id} для {symbol}: {e}")
                    await asyncio.sleep(0.5 * (attempt + 1))
            if not success:
                failed.append(order_id)
        if failed:
            logger.error(f"❌ Не удалось отменить ордера {failed} для {symbol} после {max_retries} попыток")
            return False
        return True


# ==============================================================================
# КЭШ ИЗОБРАЖЕНИЙ И РЕНДЕРЕР
# ==============================================================================

import sys

class ImageCacheManager:
    def __init__(self, cache_dir="image_cache", max_memory_items=200, max_memory_bytes=200*1024*1024, max_cache_age_days=7):
        self.cache_dir = cache_dir
        os.makedirs(cache_dir, exist_ok=True)
        self._memory_cache = {}
        self.max_memory_items = max_memory_items
        self.max_memory_bytes = max_memory_bytes
        self._memory_size = 0
        self.max_cache_age_days = max_cache_age_days
        self._lock = asyncio.Lock()
        self._last_cleanup_ts = 0.0
        self.cleanup_every_n_seconds = 30

    def _load_pickle(self, path):
        with open(path, 'rb') as f:
            return pickle.load(f)

    def _save_pickle(self, path, data):
        with open(path, 'wb') as f:
            pickle.dump(data, f)

    async def _cleanup_disk_cache(self):
        async with self._lock:
            await asyncio.to_thread(self._sync_cleanup_disk_cache)

    def _sync_cleanup_disk_cache(self):
        try:
            now = time.time()
            max_age_seconds = self.max_cache_age_days * 86400
            deleted = 0

            for filename in os.listdir(self.cache_dir):
                if not filename.endswith('.pkl'):
                    continue

                filepath = os.path.join(self.cache_dir, filename)
                try:
                    file_age = now - os.path.getmtime(filepath)
                    if file_age > max_age_seconds:
                        os.remove(filepath)
                        deleted += 1
                except OSError as e:
                    logger.warning(f"Не удалось удалить {filepath}: {e}")

            if deleted > 0:
                logger.info(f"Очистка кэша изображений: удалено {deleted} старых файлов")

            if len(self._memory_cache) > self.max_memory_items * 0.8:
                gc.collect()

        except Exception as e:
            logger.error(f"Ошибка очистки дискового кэша: {e}", exc_info=True)

    def _generate_cache_key(self, prices, timeframe, line_width_1, line_width_2):
        return hashlib.md5(
            f"{timeframe}_{line_width_1}_{line_width_2}_{tuple(prices[-200:].tolist())}".encode()
        ).hexdigest()

    def _get_size(self, arr):
        return arr.nbytes if hasattr(arr, 'nbytes') else sys.getsizeof(arr)

    async def get_images(self, prices, timeframe, line_width_1, line_width_2):
        now = time.time()
        if now - self._last_cleanup_ts >= self.cleanup_every_n_seconds:
            self._last_cleanup_ts = now
            await self._cleanup_disk_cache()
        key = self._generate_cache_key(prices, timeframe, line_width_1, line_width_2)
        async with self._lock:
            if key in self._memory_cache:
                return self._memory_cache[key]
        path = os.path.join(self.cache_dir, f"{key}.pkl")
        if os.path.exists(path):
            try:
                cached = await asyncio.to_thread(self._load_pickle, path)
                async with self._lock:
                    self._memory_cache[key] = cached
                    self._memory_size += self._get_size(cached[0]) + self._get_size(cached[1])
                return cached
            except Exception:
                pass
        return None, None

    async def cache_images(self, prices, timeframe, line_width_1, line_width_2, arr1, arr2):
        key = self._generate_cache_key(prices, timeframe, line_width_1, line_width_2)
        size = self._get_size(arr1) + self._get_size(arr2)
        async with self._lock:
            if key in self._memory_cache:
                old_arr1, old_arr2 = self._memory_cache[key]
                self._memory_size -= (self._get_size(old_arr1) + self._get_size(old_arr2))
            self._memory_cache[key] = (arr1, arr2)
            self._memory_size += size
            while (self._memory_size > self.max_memory_bytes or len(self._memory_cache) > self.max_memory_items) and len(self._memory_cache) > 1:
                oldest_key = next(iter(self._memory_cache))
                old_arr1, old_arr2 = self._memory_cache.pop(oldest_key)
                self._memory_size -= (self._get_size(old_arr1) + self._get_size(old_arr2))
        try:
            await asyncio.to_thread(self._save_pickle, os.path.join(self.cache_dir, f"{key}.pkl"), (arr1, arr2))
        except Exception:
            pass

    async def clear_cache(self):
        async with self._lock:
            self._memory_cache.clear()
            self._memory_size = 0
        try:
            for f in os.listdir(self.cache_dir):
                if f.endswith('.pkl'):
                    os.remove(os.path.join(self.cache_dir, f))
        except:
            pass


class FastChartRenderer:
    def __init__(self, img_size=224, line_width=5):
        self.img_size = img_size
        self.line_width = line_width

    def render_line_chart(self, prices, line_width=None):
        width = line_width or self.line_width
        min_p, max_p = prices.min(), prices.max()
        if max_p - min_p < 1e-10:
            normalized = np.full_like(prices, 0.5, dtype=np.float32)
        else:
            normalized = (prices - min_p) / (max_p - min_p)
        img = np.zeros((self.img_size, self.img_size), dtype=np.float32)
        x_coords = np.linspace(0, self.img_size - 1, len(prices))
        y_coords = (1 - normalized) * (self.img_size - 1)
        for i in range(len(prices) - 1):
            self._draw_thick_line(img, int(round(x_coords[i])), int(round(y_coords[i])),
                                  int(round(x_coords[i+1])), int(round(y_coords[i+1])), width, 255.0)
        img = img + np.linspace(0, 30, self.img_size, dtype=np.float32)[np.newaxis, :]
        return np.clip(img, 0, 255).astype(np.uint8)

    def _draw_thick_line(self, img, x1, y1, x2, y2, width, value):
        dx, dy = abs(x2 - x1), abs(y2 - y1)
        sx, sy = (1 if x1 < x2 else -1), (1 if y1 < y2 else -1)
        err = dx - dy
        x, y, half = x1, y1, width // 2
        while True:
            for dx_w in range(-half, half + 1):
                for dy_w in range(-half, half + 1):
                    px, py = x + dx_w, y + dy_w
                    if 0 <= px < self.img_size and 0 <= py < self.img_size:
                        if value > img[py, px]:
                            img[py, px] = value
            if x == x2 and y == y2:
                break
            e2 = 2 * err
            if e2 > -dy:
                err -= dy
                x += sx
            if e2 < dx:
                err += dx
                y += sy

    def create_chart_pair(self, prices):
        return self.render_line_chart(prices, 5), self.render_line_chart(prices, 3)


class ChartCreator:
    def __init__(self, config):
        self.config = config
        self.use_fast_renderer = config.use_fast_renderer
        self._buffer_pool = []
        self._max_pool_size = 10
        self._pool_lock = threading.Lock()

        if self.use_fast_renderer:
            self.image_cache = ImageCacheManager(config.fast_renderer_cache_dir, config.fast_renderer_max_memory_items)
            self.fast_renderer = FastChartRenderer(img_size=config.img_size)
        else:
            self.image_cache = None
            self.fast_renderer = None

    def _get_buffer(self):
        with self._pool_lock:
            if self._buffer_pool:
                buf = self._buffer_pool.pop()
                buf.seek(0)
                buf.truncate(0)
                return buf
        return io.BytesIO()

    def _return_buffer(self, buf):
        with self._pool_lock:
            if len(self._buffer_pool) < self._max_pool_size:
                self._buffer_pool.append(buf)
                return
        try:
            buf.close()
        except:
            pass

    async def create_chart(self, prices, timeframe):
        if self.use_fast_renderer and self.fast_renderer:
            return await self._create_chart_fast(prices, timeframe)
        img = await asyncio.to_thread(self._create_chart_matplotlib, prices)
        if img is None:
            return None, None
        return img, img.copy()

    async def _create_chart_fast(self, prices, timeframe):
        try:
            if self.image_cache:
                c1, c2 = await self.image_cache.get_images(
                    prices, timeframe,
                    self.config.line_width_thick,
                    self.config.line_width_medium,
                )
                if c1 is not None:
                    return Image.fromarray(c1, mode='L'), Image.fromarray(c2, mode='L')
            i1, i2 = self.fast_renderer.create_chart_pair(prices)
            if self.image_cache:
                await self.image_cache.cache_images(
                    prices, timeframe,
                    self.config.line_width_thick,
                    self.config.line_width_medium,
                    i1, i2,
                )
            return Image.fromarray(i1, mode='L'), Image.fromarray(i2, mode='L')
        except Exception as e:
            logger.warning(f"Fast renderer failed, fallback to matplotlib: {e}")
            img = self._create_chart_matplotlib(prices)
            if img is None:
                return None, None
            return img, img.copy()

    def _create_chart_matplotlib(self, prices):
        fig = None
        buf = None
        try:
            fig = plt.figure(figsize=(2.24, 2.24), dpi=100, facecolor='black')
            ax = fig.add_axes([0, 0, 1, 1], facecolor='black')
            ax.plot(prices, color='white', linewidth=self.config.line_width_thick, solid_capstyle='round')
            ax.axis('off')

            buf = self._get_buffer()
            fig.savefig(buf, format='png', pad_inches=0, dpi=100, facecolor='black')
            buf.seek(0)

            img = Image.open(buf).convert('L')
            img.load()
            return img
        except Exception as e:
            logger.error(f"Matplotlib error: {e}")
            return None
        finally:
            if fig is not None:
                plt.close(fig)
            if buf is not None:
                self._return_buffer(buf)

    def cleanup(self):
        with self._pool_lock:
            for buf in self._buffer_pool:
                try:
                    buf.close()
                except:
                    pass
            self._buffer_pool.clear()
        plt.close('all')

    def preprocess_for_model(self, chart):
        try:
            chart_gray = chart.convert('L') if chart.mode != 'L' else chart
            chart_res = chart_gray.resize((self.config.img_size, self.config.img_size), Image.BILINEAR)
            return np.array(chart_res, dtype=np.float32).reshape((1, self.config.img_size, self.config.img_size, 1))
        except:
            return np.zeros((1, self.config.img_size, self.config.img_size, 1), dtype=np.float32)


# ==============================================================================
# КЭШ ПРЕДСКАЗАНИЙ
# ==============================================================================

class PredictionCacheManager:
    def __init__(self, config):
        self.cache = OrderedDict()
        self.timestamps = {}
        self.max_size = config.cache_max_size
        self.ttl_seconds = config.cache_ttl_seconds
        self.hits = 0
        self.misses = 0
        self._lock = asyncio.Lock()
        self._last_cleanup = time.time()
        self._cleanup_interval = 60
        self._last_full_cleanup = time.time()
        self._full_cleanup_interval = 3600
        self._memory_size = 0

    def _generate_cache_key(self, symbol: str, timeframe: str, prices_hash: str) -> str:
        return f"{symbol}_{timeframe}_{prices_hash}"

    async def get(self, symbol: str, timeframe: str, prices_hash: str):
        key = self._generate_cache_key(symbol, timeframe, prices_hash)
        async with self._lock:
            await self._clean_expired()
            v = self.cache.get(key)
            if v is not None:
                self.hits += 1
                self.cache.move_to_end(key)
                self.timestamps[key] = time.time()
            else:
                self.misses += 1
            return v

    async def set(self, key: str, value):
        async with self._lock:
            await self._clean_expired()
            size_est = sys.getsizeof(value) + len(key) * 2
            if key in self.cache:
                old_val = self.cache[key]
                old_size = sys.getsizeof(old_val) + len(key) * 2
                self._memory_size -= old_size
            self.cache[key] = value
            self.timestamps[key] = time.time()
            self._memory_size += size_est
            while len(self.cache) > self.max_size or self._memory_size > self.max_size * 1024 * 1024:
                oldest_key = next(iter(self.cache))
                old_val = self.cache.pop(oldest_key)
                self._memory_size -= (sys.getsizeof(old_val) + len(oldest_key) * 2)
                self.timestamps.pop(oldest_key, None)

    async def _clean_expired(self):
        now = time.time()
        if now - self._last_cleanup < self._cleanup_interval:
            return
        self._last_cleanup = now
        expired_keys = []
        for k, ts in self.timestamps.items():
            if now - ts > self.ttl_seconds:
                expired_keys.append(k)
        for k in expired_keys:
            self.cache.pop(k, None)
            self.timestamps.pop(k, None)
            self._memory_size -= (sys.getsizeof(k) + 2)
        if now - self._last_full_cleanup > self._full_cleanup_interval:
            self._last_full_cleanup = now
            if len(self.cache) > self.max_size * 1.2:
                self._trim_to_size(self.max_size)

    def _trim_to_size(self, target_size: int):
        while len(self.cache) > target_size:
            oldest_key = next(iter(self.cache))
            old_val = self.cache.pop(oldest_key)
            self._memory_size -= (sys.getsizeof(old_val) + len(oldest_key) * 2)
            self.timestamps.pop(oldest_key, None)
        logger.debug(f"Prediction cache trimmed to {len(self.cache)} entries")

    async def clear(self):
        async with self._lock:
            self.cache.clear()
            self.timestamps.clear()
            self._memory_size = 0

    def get_stats(self):
        with self._lock:
            return {
                'size': len(self.cache),
                'max_size': self.max_size,
                'hits': self.hits,
                'misses': self.misses,
                'hit_rate': self.hits / max(1, self.hits + self.misses)
            }


# ==============================================================================
# МОДЕЛЬ
# ==============================================================================

class ModelLoader:
    def __init__(self, config, device: str = None):
        self.config = config
        self.device = device if device is not None else DEFAULT_DEVICE
        self.model = None
        self._predict_lock = threading.Lock()
        self._load_model()

    def _load_model(self):
        path = self.config.model_path
        if not os.path.exists(path):
            logger.error(f"Модель не найдена: {path}")
            self.model = None
            return
        try:
            with tf.device(self.device):
                self.model = keras.models.load_model(
                    path,
                    custom_objects={'DropConnect': DropConnect},
                    compile=False
                )
                self.model.trainable = False
                dummy = np.random.randn(1, self.config.img_size, self.config.img_size, 1).astype(np.float32)
                _ = self.model(dummy, training=False)
                logger.info(f"✅ Модель загружена: {path} на {self.device}")
        except Exception as e:
            logger.error(f"Ошибка загрузки модели: {e}")
            self.model = None

    def predict(self, batch):
        if self.model is None:
            raise RuntimeError("Модель не загружена. Проверьте путь к модели.")
        with self._predict_lock:
            try:
                return self.model(batch, training=False).numpy()
            except Exception as e:
                logger.error(f"Ошибка предсказания: {e}")
                raise

    def get_model(self):
        return self.model


# ==============================================================================
# ЗАГРУЗЧИК ДАННЫХ
# ==============================================================================

class DataFetcher:
    def __init__(self, config):
        self.config = config
        self.exchange = None
        self.exchange_futures = None
        self._resolved_default_type = None
        self._exchange_lock = asyncio.Lock()

    async def _ensure_futures_exchange(self):
        if self.exchange_futures is not None:
            return
        async with self._exchange_lock:
            if self.exchange_futures is not None:
                return
            test_symbol = self.config.futures_symbols[0]
            last_error = None
            for dtype in ('swap', 'future', 'linear'):
                ex = None
                try:
                    ex = ccxt_async.bybit({
                        'enableRateLimit': True,
                        'options': {'defaultType': dtype},
                        'timeout': 20000,
                    })
                    await ex.load_markets()
                    resolved = ExchangeAdapter._resolve_linear_symbol(ex, test_symbol)
                    if resolved is None:
                        try:
                            await ex.close()
                        except Exception:
                            pass
                        continue
                    self.exchange_futures = ex
                    self._resolved_default_type = dtype
                    logger.info(
                        f"DataFetcher: defaultType='{dtype}', "
                        f"{test_symbol} → '{resolved}'"
                    )
                    return
                except Exception as e:
                    last_error = e
                    if ex:
                        try:
                            await ex.close()
                        except Exception:
                            pass
            raise RuntimeError(f"DataFetcher: не удалось инициализировать futures: {last_error}")

    def _is_retryable(self, e):
        return any(kw in str(e).lower() for kw in ['rate limit', '429', 'timeout', 'network', 'connection', 'gateway'])

    async def _fetch_with_retry_async(self, exchange, symbol, timeframe, limit, max_retries=4):
        for attempt in range(max_retries):
            try:
                return await exchange.fetch_ohlcv(symbol, timeframe, limit=limit)
            except Exception as e:
                if not self._is_retryable(e):
                    return None
                if attempt < max_retries - 1:
                    delay = (2 ** attempt) * 1.0
                    await asyncio.sleep(delay)
        return None

    async def _fetch_single_async(self, symbol, timeframe, is_futures=False):
        await self._ensure_futures_exchange()
        limits = {
            self.config.tf_1m: 300,
            self.config.tf_5m: 500,
            self.config.tf_small: 700,
            self.config.tf_hour: 350,
            self.config.tf_large: 300,
        }
        limit = limits.get(timeframe, 200)
        ex = self.exchange_futures
        ex.timeout = 30000

        candidates: List[str] = []
        resolved = ExchangeAdapter._resolve_linear_symbol(ex, symbol)
        if resolved:
            candidates.append(resolved)
        if symbol not in candidates:
            candidates.append(symbol)
        slashless = cached_normalize_symbol(symbol, add_slash=False)
        if slashless not in candidates:
            candidates.append(slashless)

        for req_sym in candidates:
            ohlcv = await self._fetch_with_retry_async(ex, req_sym, timeframe, limit)
            if ohlcv and len(ohlcv) > 0:
                return ohlcv
        return None

    def _save_csv_sync(self, symbol, timeframe, ohlcv, is_futures, final_path, tmp_path):
        df = pd.DataFrame(ohlcv, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
        df.to_csv(tmp_path, index=False)
        os.replace(tmp_path, final_path)

    async def _save_atomic(self, symbol: str, timeframe: str, ohlcv: List, is_futures: bool = False, max_retries: int = 3) -> bool:
        safe = cached_normalize_symbol(symbol, add_slash=False)
        data_dir = os.path.join(self.config.data_dir, 'futures' if is_futures else '')
        os.makedirs(data_dir, exist_ok=True)
        final_path = os.path.join(data_dir, f"{safe}_{timeframe}.csv")
        tmp_path = os.path.join(data_dir, f"{safe}_{timeframe}.tmp")
        for attempt in range(max_retries):
            try:
                await asyncio.to_thread(self._save_csv_sync, symbol, timeframe, ohlcv, is_futures, final_path, tmp_path)
                return True
            except Exception as e:
                logger.warning(f"⚠️ Ошибка сохранения {symbol} {timeframe} (попытка {attempt+1}/{max_retries}): {e}")
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
                if attempt < max_retries - 1:
                    await asyncio.sleep((2 ** attempt) * 0.5)
        return False

    async def fetch_all_async(self, timeout_seconds=120, max_concurrent_tasks=8):
        os.makedirs(os.path.join(self.config.data_dir, 'futures'), exist_ok=True)

        tasks = []
        for s in self.config.futures_symbols:
            for tf in [self.config.tf_1m, self.config.tf_5m, self.config.tf_small,
                       self.config.tf_hour, self.config.tf_large]:
                tasks.append((s, tf, True))

        start_time = time.time()
        successful = 0
        completed_tasks = set()
        sem = asyncio.Semaphore(max_concurrent_tasks)

        async def _run_one(sym: str, tf: str, is_futures: bool):
            nonlocal successful
            data = None
            async with sem:
                if time.time() - start_time > timeout_seconds:
                    return
                try:
                    data = await self._fetch_single_async(sym, tf, is_futures)
                    if data and len(data) > 20:
                        await self._save_atomic(sym, tf, data, is_futures)
                        successful += 1
                        completed_tasks.add(f"{sym}_{tf}")
                except asyncio.CancelledError:
                    if data and len(data) > 20:
                        try:
                            await self._save_atomic(sym, tf, data, is_futures)
                            successful += 1
                            completed_tasks.add(f"{sym}_{tf}")
                        except Exception as save_err:
                            logger.warning(f"Не удалось сохранить данные при отмене {sym} {tf}: {save_err}")
                    raise
                except Exception as e:
                    logger.error(f"Ошибка fetch_all_async для {sym} {tf}: {e}")

        pending = {asyncio.create_task(_run_one(s, tf, f)) for (s, tf, f) in tasks}
        done, pending = await asyncio.wait(pending, timeout=timeout_seconds, return_when=asyncio.ALL_COMPLETED)

        if pending:
            for task in pending:
                task.cancel()
            await asyncio.wait(pending, timeout=5)

        expected_tasks = {f"{s}_{tf}" for s, tf, _ in tasks}
        missing = expected_tasks - completed_tasks
        if missing:
            logger.warning(f"Не загружены данные для {len(missing)} таймфреймов")
            for miss in list(missing)[:10]:
                logger.debug(f"  Пропущен: {miss}")

        return successful > len(tasks) * 0.8

    def load_csv(self, symbol, timeframe, is_futures=False):
        safe = cached_normalize_symbol(symbol, add_slash=False)
        d = os.path.join(self.config.data_dir, 'futures' if is_futures else '')
        path = os.path.join(d, f"{safe}_{timeframe}.csv")
        return pd.read_csv(path) if os.path.exists(path) else None

    async def close(self):
        if self.exchange_futures:
            await self.exchange_futures.close()
        if self.exchange:
            try:
                await self.exchange.close()
            except Exception:
                pass


# ==============================================================================
# ИНДИКАТОРЫ
# ==============================================================================

class IndicatorCalculator:
    @staticmethod
    def calculate_vai(df):
        try:
            if df is None or len(df) == 0:
                return None
            if 'volume' not in df.columns:
                return None
            volume_series = df['volume'].dropna()
            if len(volume_series) == 0:
                return None
            cv = float(volume_series.iloc[-1])
            if len(volume_series) >= 48:
                av = float(volume_series.tail(min(480, len(volume_series))).mean())
            else:
                av = float(volume_series.mean())

            if av is None or np.isnan(av) or av <= 1e-10:
                return None
            if cv is None or np.isnan(cv) or cv <= 0:
                return None

            result = (cv / av) * 100
            if np.isinf(result) or np.isnan(result):
                return None

            return int(round(result))
        except Exception as e:
            logger.debug(f"VAI calculation error: {e}")
            return None

    @staticmethod
    def get_vai_color(v):
        if v is None or not isinstance(v, (int, float)):
            return ConsoleColors.BROWN
        if v < 80:
            return ConsoleColors.YELLOW
        if v < 120:
            return ConsoleColors.GREEN_DIM
        if v < 180:
            return ConsoleColors.BLUE
        return ConsoleColors.RED_BRIGHT

    @staticmethod
    def analyze_trend(df):
        if df is None or len(df) < 50:
            return "НЕТ ДАННЫХ"
        try:
            c = df['close'].dropna()
            if len(c) < 50:
                return "НЕТ ДАННЫХ"
            s20 = c.tail(20).mean()
            s50 = c.tail(50).mean()
            if len(c) >= 200:
                s200 = c.tail(200).mean()
            else:
                s200 = c.mean()
            cur = c.iloc[-1]
            if np.isnan(cur) or np.isnan(s20) or np.isnan(s50) or np.isnan(s200):
                return "НЕТ ДАННЫХ"
            if cur > s20 > s50 > s200:
                return "UP"
            if cur < s20 < s50 < s200:
                return "DOWN"
            return "FLAT"
        except:
            return "НЕТ ДАННЫХ"


# ==============================================================================
# ПРЕДИКТОР
# ==============================================================================

class Predictor:
    def __init__(self, config, model_loader, chart_creator):
        self.config = config
        self.model_loader = model_loader
        self.chart_creator = chart_creator
        self.cache_manager = PredictionCacheManager(config)
        self.batch_size = getattr(config, 'inference_batch_size', 8)

    def _compute_prices_hash(self, prices):
        recent = prices[-10:]
        return hashlib.md5(recent.tobytes()).hexdigest()[:16]

    def _predict_batch_sync(self, batch: np.ndarray) -> np.ndarray:
        if self.model_loader.model is None:
            raise RuntimeError("Модель не загружена")
        with tf.device(self.model_loader.device):
            return self.model_loader.model(batch, training=False).numpy()

    async def get_prediction_batched(self, dfs, timeframe, symbols):
        if not self.model_loader.model:
            logger.error("Модель не загружена, предсказания невозможны")
            return [None] * len(dfs)

        results = [None] * len(dfs)
        window = self.config.get_window_size(timeframe)

        uncached_indices = []
        prices_list = []
        for i, df in enumerate(dfs):
            if df is None or len(df) < window:
                continue
            prices = df['close'].tail(window).values
            phash = self._compute_prices_hash(prices)
            cached = await self.cache_manager.get(symbols[i], timeframe, phash)
            if cached is not None:
                results[i] = cached
            else:
                uncached_indices.append(i)
                prices_list.append(prices)

        if not uncached_indices:
            return results

        async def gen_one(prices):
            img1, img2 = await self.chart_creator.create_chart(prices, timeframe)
            if img1 is not None and img2 is not None:
                return self.chart_creator.preprocess_for_model(img1), self.chart_creator.preprocess_for_model(img2)
            return None, None

        gen_tasks = [gen_one(prices) for prices in prices_list]
        gen_results = await asyncio.gather(*gen_tasks, return_exceptions=True)

        batch_images1 = []
        batch_images2 = []
        batch_indices = []
        for idx, (img1, img2) in zip(uncached_indices, gen_results):
            if isinstance(img1, Exception) or img1 is None:
                logger.warning(f"Ошибка генерации изображений для {symbols[idx]}")
                continue
            batch_images1.append(img1)
            batch_images2.append(img2)
            batch_indices.append(idx)

        if not batch_indices:
            return results

        for start in range(0, len(batch_indices), self.batch_size):
            end = min(start + self.batch_size, len(batch_indices))
            idx_slice = batch_indices[start:end]
            arr1 = np.concatenate(batch_images1[start:end], axis=0).astype(np.float32)
            arr2 = np.concatenate(batch_images2[start:end], axis=0).astype(np.float32)

            try:
                pred1, pred2 = await asyncio.to_thread(self._predict_batch, arr1, arr2)
                for j, idx in enumerate(idx_slice):
                    avg = (pred1[j] + pred2[j]) / 2.0
                    results[idx] = avg
                    prices = prices_list[uncached_indices.index(idx)]
                    phash = self._compute_prices_hash(prices)
                    key = self.cache_manager._generate_cache_key(symbols[idx], timeframe, phash)
                    await self.cache_manager.set(key, avg)
            except Exception as e:
                logger.error(f"Ошибка инференса батча: {e}")

        return results

    def _predict_batch(self, arr1, arr2):
        with tf.device(self.model_loader.device):
            pred1 = self.model_loader.model(arr1, training=False).numpy()
            pred2 = self.model_loader.model(arr2, training=False).numpy()
        return pred1, pred2


# ==============================================================================
# АНАЛИЗ СИМВОЛОВ
# ==============================================================================
class SymbolAnalyzer:
    CLASS_NAMES = {0: "BUY", 1: "NOT_BUY", 2: "NOT_SELL", 3: "SELL"}
    CONF_TOLERANCE = 0.02

    def __init__(self, config, data_fetcher, predictor):
        self.config = config
        self.data_fetcher = data_fetcher
        self.predictor = predictor
        self.indicators = IndicatorCalculator()
        self.signal_tracker = SignalAgeTracker()
        self.signal_degradation_tracker = None

    def set_signal_tracker(self, tracker):
        self.signal_degradation_tracker = tracker

    def _check_pure_conflict_signal(self, verdicts, confs):
        if (verdicts['1m'] == "BUY" and confs['1m'] >= 0.70 and
            verdicts['5m'] == "BUY" and confs['5m'] >= 0.70 and
            verdicts['15m'] == "BUY" and confs['15m'] >= 0.72 and
            verdicts['1h'] == "BUY" and confs['1h'] >= 0.54 and
            verdicts['4h'] == "SELL" and confs['4h'] <= 0.62):
            score = min(100, int((confs['1m'] + confs['5m'] + confs['15m'] + confs['1h']) / 4 * 100))
            return True, "BUY", score

        if (verdicts['1m'] == "BUY" and confs['1m'] >= 0.75 and
            verdicts['5m'] == "BUY" and confs['5m'] >= 0.82 and
            verdicts['15m'] == "BUY" and confs['15m'] >= 0.73 and
            verdicts['1h'] == "BUY" and confs['1h'] >= 0.37 and
            verdicts['4h'] == "SELL" and confs['4h'] <= 0.62):
            score = min(100, int((confs['1m'] + confs['5m'] + confs['15m']) / 3 * 100))
            return True, "BUY", score

        if (verdicts['1m'] == "BUY" and confs['1m'] >= 0.60 and
            verdicts['5m'] == "BUY" and confs['5m'] >= 0.82 and
            verdicts['15m'] == "BUY" and confs['15m'] >= 0.72 and
            verdicts['1h'] == "BUY" and confs['1h'] >= 0.59 and
            verdicts['4h'] == "SELL" and confs['4h'] <= 0.62):
            score = min(100, int((confs['1m'] + confs['5m'] + confs['15m'] + confs['1h']) / 4 * 100))
            return True, "BUY", score

        if (verdicts['1m'] == "BUY" and confs['1m'] >= 0.70 and
            verdicts['5m'] == "BUY" and confs['5m'] >= 0.60 and
            verdicts['15m'] == "BUY" and confs['15m'] >= 0.70 and
            verdicts['1h'] == "BUY" and confs['1h'] >= 0.75 and
            verdicts['4h'] == "SELL" and confs['4h'] <= 0.45):
            score = min(100, int((confs['1m'] + confs['5m'] + confs['15m'] + confs['1h']) / 4 * 100))
            return True, "BUY", score

        if (verdicts['1m'] == "BUY" and confs['1m'] >= 0.85 and
            verdicts['5m'] == "BUY" and confs['5m'] >= 0.54 and
            verdicts['15m'] == "BUY" and confs['15m'] >= 0.53 and
            verdicts['1h'] == "BUY" and confs['1h'] >= 0.71 and
            verdicts['4h'] == "SELL" and confs['4h'] <= 0.52):
            score = min(100, int((confs['1m'] + confs['5m'] + confs['15m'] + confs['1h']) / 4 * 100))
            return True, "BUY", score

        if (verdicts['1m'] == "BUY" and confs['1m'] >= 0.83 and
            verdicts['5m'] == "BUY" and confs['5m'] >= 0.86 and
            verdicts['15m'] == "BUY" and confs['15m'] >= 0.63 and
            verdicts['1h'] == "BUY" and confs['1h'] >= 0.70 and
            verdicts['4h'] == "SELL" and confs['4h'] <= 0.49):
            score = min(100, int((confs['1m'] + confs['5m'] + confs['15m'] + confs['1h']) / 4 * 100))
            return True, "BUY", score

        if (verdicts['1m'] == "BUY" and confs['1m'] >= 0.73 and
            verdicts['5m'] == "BUY" and confs['5m'] >= 0.69 and
            verdicts['15m'] == "BUY" and confs['15m'] >= 0.63 and
            verdicts['1h'] == "BUY" and confs['1h'] >= 0.79 and
            verdicts['4h'] == "SELL" and confs['4h'] <= 0.49):
            score = min(100, int((confs['1m'] + confs['5m'] + confs['15m'] + confs['1h']) / 4 * 100))
            return True, "BUY", score

        if (verdicts['1m'] == "SELL" and confs['1m'] >= 0.70 and
            verdicts['5m'] == "SELL" and confs['5m'] >= 0.70 and
            verdicts['15m'] == "SELL" and confs['15m'] >= 0.72 and
            verdicts['1h'] == "SELL" and confs['1h'] >= 0.54 and
            verdicts['4h'] == "BUY" and confs['4h'] <= 0.62):
            score = min(100, int((confs['1m'] + confs['5m'] + confs['15m'] + confs['1h']) / 4 * 100))
            return True, "SELL", score

        if (verdicts['1m'] == "SELL" and confs['1m'] >= 0.75 and
            verdicts['5m'] == "SELL" and confs['5m'] >= 0.82 and
            verdicts['15m'] == "SELL" and confs['15m'] >= 0.73 and
            verdicts['1h'] == "SELL" and confs['1h'] >= 0.37 and
            verdicts['4h'] == "BUY" and confs['4h'] <= 0.62):
            score = min(100, int((confs['1m'] + confs['5m'] + confs['15m']) / 3 * 100))
            return True, "SELL", score

        if (verdicts['1m'] == "SELL" and confs['1m'] >= 0.60 and
            verdicts['5m'] == "SELL" and confs['5m'] >= 0.82 and
            verdicts['15m'] == "SELL" and confs['15m'] >= 0.72 and
            verdicts['1h'] == "SELL" and confs['1h'] >= 0.59 and
            verdicts['4h'] == "BUY" and confs['4h'] <= 0.62):
            score = min(100, int((confs['1m'] + confs['5m'] + confs['15m'] + confs['1h']) / 4 * 100))
            return True, "SELL", score

        if (verdicts['1m'] == "SELL" and confs['1m'] >= 0.70 and
            verdicts['5m'] == "SELL" and confs['5m'] >= 0.60 and
            verdicts['15m'] == "SELL" and confs['15m'] >= 0.70 and
            verdicts['1h'] == "SELL" and confs['1h'] >= 0.75 and
            verdicts['4h'] == "BUY" and confs['4h'] <= 0.45):
            score = min(100, int((confs['1m'] + confs['5m'] + confs['15m'] + confs['1h']) / 4 * 100))
            return True, "SELL", score

        if (verdicts['1m'] == "SELL" and confs['1m'] >= 0.85 and
            verdicts['5m'] == "SELL" and confs['5m'] >= 0.54 and
            verdicts['15m'] == "SELL" and confs['15m'] >= 0.53 and
            verdicts['1h'] == "SELL" and confs['1h'] >= 0.71 and
            verdicts['4h'] == "BUY" and confs['4h'] <= 0.52):
            score = min(100, int((confs['1m'] + confs['5m'] + confs['15m'] + confs['1h']) / 4 * 100))
            return True, "SELL", score

        if (verdicts['1m'] == "SELL" and confs['1m'] >= 0.83 and
            verdicts['5m'] == "SELL" and confs['5m'] >= 0.86 and
            verdicts['15m'] == "SELL" and confs['15m'] >= 0.63 and
            verdicts['1h'] == "SELL" and confs['1h'] >= 0.70 and
            verdicts['4h'] == "BUY" and confs['4h'] <= 0.49):
            score = min(100, int((confs['1m'] + confs['5m'] + confs['15m'] + confs['1h']) / 4 * 100))
            return True, "SELL", score

        if (verdicts['1m'] == "SELL" and confs['1m'] >= 0.73 and
            verdicts['5m'] == "SELL" and confs['5m'] >= 0.69 and
            verdicts['15m'] == "SELL" and confs['15m'] >= 0.63 and
            verdicts['1h'] == "SELL" and confs['1h'] >= 0.79 and
            verdicts['4h'] == "BUY" and confs['4h'] <= 0.49):
            score = min(100, int((confs['1m'] + confs['5m'] + confs['15m'] + confs['1h']) / 4 * 100))
            return True, "SELL", score

        if (verdicts['1m'] == "SELL" and confs['1m'] >= 0.80 and
            verdicts['5m'] == "SELL" and confs['5m'] >= 0.75 and
            verdicts['15m'] == "SELL" and confs['15m'] >= 0.78 and
            verdicts['1h'] == "NOT_BUY" and confs['1h'] >= 0.67 and
            verdicts['4h'] == "BUY" and confs['4h'] <= 0.53):
            score = min(100, int((confs['1m'] + confs['5m'] + confs['15m'] + confs['1h']) / 4 * 100))
            return True, "SELL", score

        if (verdicts['1m'] == "SELL" and confs['1m'] >= 0.88 and
            verdicts['5m'] == "SELL" and confs['5m'] >= 0.70 and
            verdicts['15m'] == "SELL" and confs['15m'] >= 0.58 and
            verdicts['1h'] == "BUY" and confs['1h'] <= 0.45 and
            verdicts['4h'] == "SELL" and confs['4h'] >= 0.32):
            score = min(100, int((confs['1m'] + confs['5m'] + confs['15m'] + confs['1h']) / 4 * 100))
            return True, "SELL", score

        if (verdicts['1m'] == "BUY" and confs['1m'] >= 0.67 and
            verdicts['5m'] == "SELL" and confs['5m'] <= 0.46 and
            verdicts['15m'] == "NOT_BUY" and confs['15m'] <= 0.41 and
            verdicts['1h'] == "BUY" and confs['1h'] >= 0.74 and
            verdicts['4h'] == "SELL" and confs['4h'] <= 0.68):
            score = min(100, int((confs['1m'] + confs['5m'] + confs['15m'] + confs['1h']) / 4 * 100))
            return True, "BUY", score

        return False, None, 0

    def _determine_zone(self, v4, v1, verdicts=None, confs=None, bull_count=None, bear_count=None):
        if (bull_count is not None and bull_count == 4 and
            v4 == "NOT_BUY" and v1 == "BUY" and
            confs and confs.get('4h', 0) <= 0.44 and
            all(confs.get(tf, 0) >= 0.62 for tf in ['1m','5m','15m','1h']) and
            all(verdicts.get(tf) in ("BUY","NOT_SELL") for tf in ['1m','5m','15m','1h'])):
            return "BULL"

        if (bear_count is not None and bear_count == 4 and
            v4 == "NOT_SELL" and v1 == "SELL" and
            confs and confs.get('4h', 0) <= 0.44 and
            all(confs.get(tf, 0) >= 0.62 for tf in ['1m','5m','15m','1h']) and
            all(verdicts.get(tf) in ("SELL","NOT_BUY") for tf in ['1m','5m','15m','1h'])):
            return "BEAR"

        if v4 in ("BUY","NOT_SELL") and v1 in ("BUY","NOT_SELL"):
            return "BULL"
        if v4 in ("SELL","NOT_BUY") and v1 in ("SELL","NOT_BUY"):
            return "BEAR"
        if v4 in ("NOT_BUY","NOT_SELL") and v1 in ("NOT_BUY","NOT_SELL"):
            return "NEUTRAL"
        return "CONFL"

    def _count_bull_tf(self, verdicts, confs):
        return sum(1 for tf, v in verdicts.items() if v in ("BUY", "NOT_SELL") and confs[tf] >= 0.42)

    def _count_bear_tf(self, verdicts, confs):
        return sum(1 for tf, v in verdicts.items() if v in ("SELL", "NOT_BUY") and confs[tf] >= 0.42)

    def _get_max_confidence(self, confs, verdicts, zone):
        if zone == "BULL":
            rel = [confs[tf] for tf, v in verdicts.items() if v in ("BUY", "NOT_SELL")]
        elif zone == "BEAR":
            rel = [confs[tf] for tf, v in verdicts.items() if v in ("SELL", "NOT_BUY")]
        else:
            rel = list(confs.values())
        return max(rel) if rel else 0.0

    def _calc_penalty(self, zone, verdict_1m, conf_1m, verdict_5m, conf_5m, conf_4h, conf_1h, conf_15m,
                      verdict_1h=None, verdict_4h=None, verdict_15m=None, bull_count=None, bear_count=None):
        conf_1m = round(conf_1m, 2)
        conf_5m = round(conf_5m, 2)
        conf_15m = round(conf_15m, 2)
        conf_1h = round(conf_1h, 2)
        conf_4h = round(conf_4h, 2)
        penalty = 0

        extra_compensation = 0
        skip_4h_penalty = False

        if (zone == "BULL" and
            bull_count is not None and bull_count == 4 and
            verdict_1m == "BUY" and conf_1m >= 0.47 and
            verdict_5m == "BUY" and conf_5m >= 0.52 and
            verdict_15m == "BUY" and conf_15m >= 0.57 and
            verdict_1h == "BUY" and conf_1h >= 0.65 and
            verdict_4h == "NOT_SELL" and conf_4h >= 0.42):
            skip_4h_penalty = True
            extra_compensation = -3

        for tf_name, conf in [('1m', conf_1m), ('5m', conf_5m), ('15m', conf_15m), ('1h', conf_1h), ('4h', conf_4h)]:
            if conf < 0.55:
                if tf_name == '4h' and skip_4h_penalty:
                    continue
                penalty += 5

        penalty += extra_compensation

        if zone == "BULL":
            if conf_1m >= 0.55 and verdict_1m == "SELL":
                penalty += 20
            elif conf_1m >= 0.42 and verdict_1m == "SELL":
                penalty += 15
            elif conf_1m >= 0.42 and verdict_1m == "NOT_BUY":
                penalty += 10
            if conf_5m >= 0.55 and verdict_5m == "SELL":
                penalty += 20
            elif conf_5m >= 0.42 and verdict_5m == "SELL":
                penalty += 15
            elif conf_5m >= 0.42 and verdict_5m == "NOT_BUY":
                penalty += 10
            if conf_1m >= 0.42 and conf_5m >= 0.42:
                if (verdict_1m == "SELL" and verdict_5m == "NOT_SELL") or (verdict_1m == "NOT_SELL" and verdict_5m == "SELL"):
                    penalty += 25
                if (verdict_1m == "BUY" and verdict_5m == "NOT_BUY") or (verdict_1m == "NOT_BUY" and verdict_5m == "BUY"):
                    penalty += 25
        elif zone == "BEAR":
            if conf_1m >= 0.55 and verdict_1m == "BUY":
                penalty += 20
            elif conf_1m >= 0.42 and verdict_1m == "BUY":
                penalty += 15
            elif conf_1m >= 0.42 and verdict_1m == "NOT_SELL":
                penalty += 10
            if conf_5m >= 0.55 and verdict_5m == "BUY":
                penalty += 20
            elif conf_5m >= 0.42 and verdict_5m == "BUY":
                penalty += 15
            elif conf_5m >= 0.42 and verdict_5m == "NOT_SELL":
                penalty += 10
            if conf_1m >= 0.42 and conf_5m >= 0.42:
                if (verdict_1m == "SELL" and verdict_5m == "NOT_SELL") or (verdict_1m == "NOT_SELL" and verdict_5m == "SELL"):
                    penalty += 25
                if (verdict_1m == "BUY" and verdict_5m == "NOT_BUY") or (verdict_1m == "NOT_BUY" and verdict_5m == "BUY"):
                    penalty += 25

        return penalty

    def _get_decision(self, zone, bull_count, bear_count, max_conf, trend, div_5tf_score, div_idx,
                      verdict_1m, conf_1m, verdict_5m, conf_5m, verdict_4h, conf_4h,
                      verdict_1h, conf_1h, verdict_15m, conf_15m):

        force_active = False
        profile = "WAIT"

        if zone == "NEUTRAL":
            decision = "🟡 НЕЙТРАЛЬНО"
            dec_color = ConsoleColors.YELLOW
            score = 0.0
            profile = "NEUTRAL"
            return decision, dec_color, profile, score, False

        if zone == "BULL":
            if (verdict_1m == "SELL" and abs(conf_1m - 0.75) < self.CONF_TOLERANCE and
                verdict_5m == "SELL" and abs(conf_5m - 0.66) < self.CONF_TOLERANCE and
                verdict_15m == "NOT_BUY" and abs(conf_15m - 0.56) < self.CONF_TOLERANCE and
                verdict_1h == "BUY" and abs(conf_1h - 0.56) < self.CONF_TOLERANCE and
                verdict_4h == "NOT_SELL" and abs(conf_4h - 0.42) < self.CONF_TOLERANCE):
                score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                return f"✅ SELL {score:.0f}%", ConsoleColors.RED_BRIGHT, profile, score, True
            if (verdict_1m == "SELL" and abs(conf_1m - 0.77) < self.CONF_TOLERANCE and
                verdict_5m == "SELL" and abs(conf_5m - 0.74) < self.CONF_TOLERANCE and
                verdict_15m == "NOT_BUY" and abs(conf_15m - 0.52) < self.CONF_TOLERANCE and
                verdict_1h == "BUY" and abs(conf_1h - 0.59) < self.CONF_TOLERANCE and
                verdict_4h == "NOT_SELL" and abs(conf_4h - 0.42) < self.CONF_TOLERANCE):
                score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                return f"✅ SELL {score:.0f}%", ConsoleColors.RED_BRIGHT, profile, score, True
            if (verdict_1m == "SELL" and abs(conf_1m - 0.78) < self.CONF_TOLERANCE and
                verdict_5m == "SELL" and abs(conf_5m - 0.72) < self.CONF_TOLERANCE and
                verdict_15m == "NOT_BUY" and abs(conf_15m - 0.58) < self.CONF_TOLERANCE and
                verdict_1h == "BUY" and abs(conf_1h - 0.61) < self.CONF_TOLERANCE and
                verdict_4h == "NOT_SELL" and abs(conf_4h - 0.42) < self.CONF_TOLERANCE):
                score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                return f"✅ SELL {score:.0f}%", ConsoleColors.RED_BRIGHT, profile, score, True
            if (verdict_1m == "SELL" and abs(conf_1m - 0.77) < self.CONF_TOLERANCE and
                verdict_5m == "SELL" and abs(conf_5m - 0.68) < self.CONF_TOLERANCE and
                verdict_15m == "NOT_BUY" and abs(conf_15m - 0.66) < self.CONF_TOLERANCE and
                verdict_1h == "BUY" and abs(conf_1h - 0.61) < self.CONF_TOLERANCE and
                verdict_4h == "NOT_SELL" and abs(conf_4h - 0.42) < self.CONF_TOLERANCE):
                score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                return f"✅ SELL {score:.0f}%", ConsoleColors.RED_BRIGHT, profile, score, True
            if (verdict_1m == "SELL" and abs(conf_1m - 0.77) < self.CONF_TOLERANCE and
                verdict_5m == "SELL" and abs(conf_5m - 0.75) < self.CONF_TOLERANCE and
                verdict_15m == "NOT_BUY" and abs(conf_15m - 0.68) < self.CONF_TOLERANCE and
                verdict_1h == "BUY" and abs(conf_1h - 0.48) < self.CONF_TOLERANCE and
                verdict_4h == "NOT_SELL" and abs(conf_4h - 0.41) < self.CONF_TOLERANCE):
                score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                return f"✅ SELL {score:.0f}%", ConsoleColors.RED_BRIGHT, profile, score, True

            elif (verdict_1m == "SELL" and conf_1m >= 0.65 and
                  verdict_5m == "SELL" and conf_5m >= 0.85 and
                  verdict_15m == "SELL" and conf_15m >= 0.57 and
                  verdict_1h == "BUY" and conf_1h <= 0.60 and
                  verdict_4h == "BUY" and conf_4h <= 0.57):
                score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                return f"✅ SELL {score:.0f}%", ConsoleColors.RED_BRIGHT, profile, score, True
            elif (verdict_1m == "SELL" and conf_1m >= 0.56 and
                  verdict_5m == "SELL" and conf_5m >= 0.72 and
                  verdict_15m == "SELL" and conf_15m >= 0.49 and
                  verdict_1h == "BUY" and conf_1h <= 0.59 and
                  verdict_4h == "BUY" and conf_4h <= 0.57):
                score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                return f"✅ SELL {score:.0f}%", ConsoleColors.RED_BRIGHT, profile, score, True
            elif (verdict_1m == "SELL" and conf_1m >= 0.69 and
                  verdict_5m == "SELL" and conf_5m >= 0.40 and
                  verdict_15m == "BUY" and conf_15m <= 0.59 and
                  verdict_1h == "BUY" and conf_1h <= 0.54 and
                  verdict_4h == "BUY" and conf_4h <= 0.50):
                score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                return f"✅ SELL {score:.0f}%", ConsoleColors.RED_BRIGHT, profile, score, True
            elif (verdict_1m == "SELL" and conf_1m >= 0.68 and
                  verdict_5m == "SELL" and conf_5m >= 0.44 and
                  verdict_15m == "BUY" and conf_15m <= 0.54 and
                  verdict_1h == "BUY" and conf_1h <= 0.57 and
                  verdict_4h == "BUY" and conf_4h <= 0.48):
                score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                return f"✅ SELL {score:.0f}%", ConsoleColors.RED_BRIGHT, profile, score, True

            elif (verdict_1m == "NOT_BUY" and conf_1m >= 0.44 and
                  verdict_5m == "SELL" and conf_5m >= 0.75 and
                  verdict_15m == "SELL" and conf_15m >= 0.84 and
                  verdict_1h == "BUY" and conf_1h <= 0.35 and
                  verdict_4h == "BUY" and conf_4h <= 0.55):
                score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h + conf_4h) / 5 * 100))
                return f"✅ SELL {score:.0f}%", ConsoleColors.RED_BRIGHT, profile, score, True

            elif (verdict_1m == "SELL" and conf_1m >= 0.52 and
                  verdict_5m == "SELL" and conf_5m >= 0.66 and
                  verdict_15m == "SELL" and conf_15m >= 0.60 and
                  verdict_1h == "BUY" and conf_1h <= 0.45 and
                  verdict_4h == "BUY" and conf_4h <= 0.36):
                score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                return f"✅ SELL {score:.0f}%", ConsoleColors.RED_BRIGHT, profile, score, True

            elif (verdict_1m == "SELL" and conf_1m >= 0.73 and
                  verdict_5m == "SELL" and conf_5m >= 0.72 and
                  verdict_15m == "SELL" and conf_15m >= 0.87 and
                  verdict_1h == "NOT_SELL" and conf_1h <= 0.51 and
                  verdict_4h == "BUY" and conf_4h <= 0.52):
                score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                return f"✅ SELL {score:.0f}%", ConsoleColors.RED_BRIGHT, profile, score, True

        if zone == "BEAR":
            if (verdict_1m == "BUY" and conf_1m >= 0.66 and
                verdict_5m == "BUY" and conf_5m >= 0.50 and
                verdict_15m == "SELL" and conf_15m <= 0.51 and
                verdict_1h == "SELL" and conf_1h <= 0.54 and
                verdict_4h == "SELL" and conf_4h <= 0.44):
                score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                return f"✅ BUY {score:.0f}%", ConsoleColors.GREEN_BRIGHT, profile, score, True
            if (verdict_1m == "BUY" and conf_1m >= 0.70 and
                verdict_5m == "BUY" and conf_5m >= 0.78 and
                verdict_15m == "NOT_SELL" and conf_15m >= 0.49 and
                verdict_1h == "SELL" and conf_1h <= 0.63 and
                verdict_4h == "SELL" and conf_4h <= 0.44):
                score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                return f"✅ BUY {score:.0f}%", ConsoleColors.GREEN_BRIGHT, profile, score, True
            if (verdict_1m == "BUY" and conf_1m >= 0.85 and
                verdict_5m == "BUY" and conf_5m >= 0.82 and
                verdict_15m == "BUY" and conf_15m >= 0.80 and
                verdict_1h == "SELL" and conf_1h <= 0.47 and
                verdict_4h == "SELL" and conf_4h <= 0.63):
                score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                return f"✅ BUY {score:.0f}%", ConsoleColors.GREEN_BRIGHT, profile, score, True

            if (verdict_1m == "SELL" and conf_1m >= 0.71 and
                verdict_5m == "SELL" and conf_5m >= 0.55 and
                verdict_15m == "SELL" and conf_15m >= 0.59 and
                verdict_1h == "SELL" and conf_1h >= 0.51 and
                verdict_4h == "NOT_BUY" and conf_4h >= 0.36):
                score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                return f"✅ SELL {score:.0f}%", ConsoleColors.RED_BRIGHT, profile, score, True

            if (verdict_1m == "NOT_BUY" and conf_1m >= 0.52 and
                verdict_5m == "SELL" and conf_5m >= 0.71 and
                verdict_15m == "NOT_BUY" and conf_15m >= 0.51 and
                verdict_1h == "NOT_BUY" and conf_1h >= 0.59 and
                verdict_4h == "NOT_BUY" and conf_4h >= 0.59):
                score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                return f"✅ SELL {score:.0f}%", ConsoleColors.RED_BRIGHT, profile, score, True

        patch_applied = False
        patch_decision = None
        patch_dec_color = None
        patch_score = 0.0

        if zone == "BULL" and (verdict_1m == "SELL" and conf_1m >= 0.42):
            patch_applied = True
            patch_decision = "🔴 НЕТ"
            patch_dec_color = ConsoleColors.BROWN
            patch_score = 0.0
        elif zone == "BEAR" and (verdict_1m == "BUY" and conf_1m >= 0.42):
            patch_applied = True
            patch_decision = "🔴 НЕТ"
            patch_dec_color = ConsoleColors.BROWN
            patch_score = 0.0

        elif zone == "BULL" and (verdict_1m == "BUY" and conf_1m >= 0.76 and verdict_5m == "BUY" and conf_5m >= 0.55 and
              verdict_15m == "BUY" and conf_15m >= 0.55 and verdict_1h == "BUY" and conf_1h >= 0.73 and
              verdict_4h == "NOT_SELL"):
            patch_applied = True
            patch_score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
            patch_decision = f"✅ BUY {patch_score:.0f}%"
            patch_dec_color = ConsoleColors.GREEN_BRIGHT

        elif zone == "BULL" and (verdict_1m == "BUY" and conf_1m >= 0.65 and verdict_5m == "BUY" and conf_5m >= 0.83 and
              verdict_15m == "BUY" and conf_15m >= 0.61 and verdict_1h == "NOT_SELL" and conf_1h >= 0.29 and
              verdict_4h == "NOT_BUY" and conf_4h <= 0.37):
            patch_applied = True
            patch_score = min(100, int((conf_1m + conf_5m + conf_15m) / 3 * 100))
            patch_decision = f"✅ BUY {patch_score:.0f}%"
            patch_dec_color = ConsoleColors.GREEN_BRIGHT

        elif zone == "BEAR" and (verdict_1m == "SELL" and conf_1m >= 0.76 and verdict_5m == "SELL" and conf_5m >= 0.55 and
              verdict_15m == "SELL" and conf_15m >= 0.55 and verdict_1h == "SELL" and conf_1h >= 0.73 and
              verdict_4h == "NOT_BUY"):
            patch_applied = True
            patch_score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
            patch_decision = f"✅ SELL {patch_score:.0f}%"
            patch_dec_color = ConsoleColors.RED_BRIGHT

        elif zone == "BEAR" and (verdict_1m == "SELL" and conf_1m >= 0.65 and verdict_5m == "SELL" and conf_5m >= 0.83 and
              verdict_15m == "SELL" and conf_15m >= 0.61 and verdict_1h == "NOT_BUY" and conf_1h >= 0.29 and
              verdict_4h == "NOT_SELL" and conf_4h <= 0.37):
            patch_applied = True
            patch_score = min(100, int((conf_1m + conf_5m + conf_15m) / 3 * 100))
            patch_decision = f"✅ SELL {patch_score:.0f}%"
            patch_dec_color = ConsoleColors.RED_BRIGHT

        if max_conf > 0.62 and (bull_count >= 4 or bear_count >= 4):
            profile = "STRONG"
        elif trend == "UP" and max_conf > 0.52:
            profile = "PLATO"
        elif div_5tf_score < 0.05:
            profile = "FLAT"
        elif div_5tf_score > 0.25:
            profile = "EXPAN"
        elif div_idx < -0.10:
            profile = "COMPR"
        elif abs(div_idx) > 0.08 and max_conf > 0.40:
            profile = "MOVE"
        else:
            profile = "WAIT"

        if zone == "CONFL":
            patch_applied = False
            patch_decision = None
            patch_dec_color = None
            patch_score = 0.0
            force_active_patch = False

            while True:
                is_pure, side, pure_score = self._check_pure_conflict_signal(
                    {'1m': verdict_1m, '5m': verdict_5m, '15m': verdict_15m,
                     '1h': verdict_1h, '4h': verdict_4h},
                    {'1m': conf_1m, '5m': conf_5m, '15m': conf_15m,
                     '1h': conf_1h, '4h': conf_4h}
                )
                if is_pure and side == "BUY":
                    patch_applied = True
                    patch_decision = f"✅ BUY {pure_score:.0f}%"
                    patch_dec_color = ConsoleColors.GREEN_BRIGHT
                    patch_score = pure_score
                    force_active_patch = True
                    break
                elif is_pure and side == "SELL":
                    patch_applied = True
                    patch_decision = f"✅ SELL {pure_score:.0f}%"
                    patch_dec_color = ConsoleColors.RED_BRIGHT
                    patch_score = pure_score
                    force_active_patch = True
                    break

                if (verdict_1m == "SELL" and conf_1m >= 0.93 and
                    verdict_5m == "SELL" and conf_5m >= 0.74 and
                    verdict_15m == "NOT_BUY" and conf_15m >= 0.45 and
                    verdict_1h == "BUY" and conf_1h <= 0.53 and
                    verdict_4h == "NOT_BUY" and conf_4h >= 0.49):
                    score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                    patch_applied = True
                    patch_decision = f"✅ SELL {score:.0f}%"
                    patch_dec_color = ConsoleColors.RED_BRIGHT
                    patch_score = score
                    force_active_patch = True
                    break

                if (verdict_1m == "SELL" and conf_1m >= 0.82 and
                    verdict_5m == "SELL" and conf_5m >= 0.77 and
                    verdict_15m == "NOT_BUY" and conf_15m >= 0.43 and
                    verdict_1h == "BUY" and conf_1h <= 0.83 and
                    verdict_4h == "BUY" and conf_4h <= 0.64):
                    score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                    patch_applied = True
                    patch_decision = f"✅ SELL {score:.0f}%"
                    patch_dec_color = ConsoleColors.RED_BRIGHT
                    patch_score = score
                    force_active_patch = True
                    break

                if (verdict_1m == "BUY" and conf_1m >= 0.67 and
                    verdict_5m == "BUY" and conf_5m >= 0.64 and
                    verdict_15m == "NOT_SELL" and conf_15m >= 0.51 and
                    verdict_1h == "SELL" and conf_1h <= 0.56 and
                    verdict_4h == "NOT_SELL" and conf_4h >= 0.40):
                    score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                    patch_applied = True
                    patch_decision = f"✅ BUY {score:.0f}%"
                    patch_dec_color = ConsoleColors.GREEN_BRIGHT
                    patch_score = score
                    force_active_patch = True
                    break

                if (verdict_1m == "BUY" and conf_1m >= 0.82 and
                    verdict_5m == "BUY" and conf_5m >= 0.82 and
                    verdict_15m == "BUY" and conf_15m >= 0.78 and
                    verdict_1h == "BUY" and conf_1h >= 0.52 and
                    verdict_4h == "SELL" and conf_4h <= 0.71):
                    score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                    patch_applied = True
                    patch_decision = f"✅ BUY {score:.0f}%"
                    patch_dec_color = ConsoleColors.GREEN_BRIGHT
                    patch_score = score
                    force_active_patch = True
                    break

                if (verdict_1m == "SELL" and conf_1m >= 0.82 and
                    verdict_5m == "SELL" and conf_5m >= 0.82 and
                    verdict_15m == "SELL" and conf_15m >= 0.78 and
                    verdict_1h == "SELL" and conf_1h >= 0.52 and
                    verdict_4h == "BUY" and conf_4h <= 0.71):
                    score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                    patch_applied = True
                    patch_decision = f"✅ SELL {score:.0f}%"
                    patch_dec_color = ConsoleColors.RED_BRIGHT
                    patch_score = score
                    force_active_patch = True
                    break

                if (verdict_1m == "SELL" and conf_1m >= 0.66 and
                    verdict_5m == "NOT_BUY" and conf_5m >= 0.54 and
                    verdict_15m == "NOT_BUY" and conf_15m >= 0.52 and
                    verdict_1h == "BUY" and conf_1h <= 0.59 and
                    verdict_4h == "SELL" and conf_4h >= 0.40):
                    score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                    patch_applied = True
                    patch_decision = f"✅ SELL {score:.0f}%"
                    patch_dec_color = ConsoleColors.RED_BRIGHT
                    patch_score = score
                    force_active_patch = True
                    break

                if (verdict_1m == "SELL" and conf_1m >= 0.71 and
                    verdict_5m == "SELL" and conf_5m >= 0.67 and
                    verdict_15m == "NOT_BUY" and conf_15m >= 0.40 and
                    verdict_1h == "BUY" and conf_1h <= 0.73 and
                    verdict_4h == "SELL" and conf_4h >= 0.40):
                    score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                    patch_applied = True
                    patch_decision = f"✅ SELL {score:.0f}%"
                    patch_dec_color = ConsoleColors.RED_BRIGHT
                    patch_score = score
                    force_active_patch = True
                    break

                if (verdict_1m == "SELL" and conf_1m >= 0.65 and
                    verdict_5m == "NOT_BUY" and conf_5m >= 0.40 and
                    verdict_15m == "BUY" and conf_15m <= 0.58 and
                    verdict_1h == "BUY" and conf_1h <= 0.50 and
                    verdict_4h == "SELL" and conf_4h >= 0.42):
                    score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                    patch_applied = True
                    patch_decision = f"✅ SELL {score:.0f}%"
                    patch_dec_color = ConsoleColors.RED_BRIGHT
                    patch_score = score
                    force_active_patch = True
                    break

                if (verdict_1m == "SELL" and conf_1m >= 0.69 and
                    verdict_5m == "NOT_BUY" and conf_5m >= 0.50 and
                    verdict_15m == "BUY" and conf_15m <= 0.58 and
                    verdict_1h == "BUY" and conf_1h <= 0.50 and
                    verdict_4h == "SELL" and conf_4h >= 0.39):
                    score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                    patch_applied = True
                    patch_decision = f"✅ SELL {score:.0f}%"
                    patch_dec_color = ConsoleColors.RED_BRIGHT
                    patch_score = score
                    force_active_patch = True
                    break

                if (verdict_1m == "BUY" and conf_1m >= 0.80 and
                    verdict_5m == "BUY" and conf_5m >= 0.46 and
                    verdict_15m == "SELL" and conf_15m <= 0.48 and
                    verdict_1h == "NOT_BUY" and conf_1h <= 0.49 and
                    verdict_4h == "BUY" and conf_4h >= 0.54):
                    score = min(100, int((conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100))
                    patch_applied = True
                    patch_decision = f"✅ BUY {score:.0f}%"
                    patch_dec_color = ConsoleColors.GREEN_BRIGHT
                    patch_score = score
                    force_active_patch = True
                    break

                if (verdict_1m == "SELL" and conf_1m >= 0.80 and
                    verdict_5m == "SELL" and conf_5m >= 0.74 and
                    verdict_15m == "SELL" and conf_15m >= 0.73 and
                    verdict_1h == "NOT_SELL" and conf_1h <= 0.46 and
                    verdict_4h == "SELL" and conf_4h >= 0.56):
                    base = (conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100
                    bonus = 15 if base < 65 else 0
                    score = min(100, int(base) + bonus)
                    patch_applied = True
                    patch_decision = f"✅ SELL {score:.0f}%"
                    patch_dec_color = ConsoleColors.RED_BRIGHT
                    patch_score = score
                    force_active_patch = True
                    break

                if (verdict_1m == "SELL" and conf_1m >= 0.38 and
                    verdict_5m == "SELL" and conf_5m >= 0.75 and
                    verdict_15m == "SELL" and conf_15m >= 0.74 and
                    verdict_1h == "BUY" and conf_1h <= 0.39 and
                    verdict_4h == "SELL" and conf_4h >= 0.36):
                    base = (conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100
                    bonus = 15 if base < 65 else 0
                    score = min(100, int(base) + bonus)
                    patch_applied = True
                    patch_decision = f"✅ SELL {score:.0f}%"
                    patch_dec_color = ConsoleColors.RED_BRIGHT
                    patch_score = score
                    force_active_patch = True
                    break

                if (verdict_1m == "BUY" and conf_1m >= 0.80 and
                    verdict_5m == "BUY" and conf_5m >= 0.74 and
                    verdict_15m == "BUY" and conf_15m >= 0.73 and
                    verdict_1h == "NOT_BUY" and conf_1h <= 0.46 and
                    verdict_4h == "BUY" and conf_4h >= 0.56):
                    base = (conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100
                    bonus = 15 if base < 65 else 0
                    score = min(100, int(base) + bonus)
                    patch_applied = True
                    patch_decision = f"✅ BUY {score:.0f}%"
                    patch_dec_color = ConsoleColors.GREEN_BRIGHT
                    patch_score = score
                    force_active_patch = True
                    break

                if (verdict_1m == "BUY" and conf_1m >= 0.38 and
                    verdict_5m == "BUY" and conf_5m >= 0.75 and
                    verdict_15m == "BUY" and conf_15m >= 0.74 and
                    verdict_1h == "SELL" and conf_1h <= 0.39 and
                    verdict_4h == "BUY" and conf_4h >= 0.36):
                    base = (conf_1m + conf_5m + conf_15m + conf_1h) / 4 * 100
                    bonus = 15 if base < 65 else 0
                    score = min(100, int(base) + bonus)
                    patch_applied = True
                    patch_decision = f"✅ BUY {score:.0f}%"
                    patch_dec_color = ConsoleColors.GREEN_BRIGHT
                    patch_score = score
                    force_active_patch = True
                    break

                if (verdict_1m == "SELL" and conf_1m <= 0.70 and
                    verdict_5m == "NOT_BUY" and conf_5m <= 0.35 and
                    verdict_15m == "BUY" and conf_15m >= 0.77 and
                    verdict_1h == "NOT_SELL" and conf_1h >= 0.40 and
                    verdict_4h == "SELL" and conf_4h <= 0.72):

                    base_score = (conf_15m + conf_1h) / 2 * 100
                    score = int(round(base_score))
                    if score < 65:
                        score = min(100, score + 15)

                    patch_applied = True
                    patch_decision = f"✅ BUY {score:.0f}%"
                    patch_dec_color = ConsoleColors.GREEN_BRIGHT
                    patch_score = score
                    force_active_patch = True
                    break

                break

            if patch_applied:
                return patch_decision, patch_dec_color, profile, patch_score, force_active_patch

            if conf_5m >= 0.70:
                strong_conflict = False
                if verdict_5m in ("BUY","NOT_SELL") and verdict_4h in ("SELL","NOT_BUY") and conf_4h >= 0.75:
                    strong_conflict = True
                elif verdict_5m in ("SELL","NOT_BUY") and verdict_4h in ("BUY","NOT_SELL") and conf_4h >= 0.75:
                    strong_conflict = True
                if not strong_conflict:
                    avg_conf = (conf_1m + conf_5m) / 2 * 100
                    if verdict_5m in ("BUY","NOT_SELL"):
                        return f"🟡 ЖДИ (BUY {avg_conf:.0f}%)", ConsoleColors.YELLOW, profile, 0.0, False
                    elif verdict_5m in ("SELL","NOT_BUY"):
                        return f"🟡 ЖДИ (SELL {avg_conf:.0f}%)", ConsoleColors.YELLOW, profile, 0.0, False

            return "🔴 НЕТ", ConsoleColors.BROWN, profile, 0.0, False

        conf_4h_ok = False

        if zone == "BULL":
            if (verdict_4h == "BUY" and conf_4h >= 0.42) or (verdict_4h == "NOT_SELL" and conf_4h >= 0.65):
                conf_4h_ok = True
            elif (verdict_1h == "BUY" and conf_1h >= 0.65) or (verdict_1h == "NOT_SELL" and conf_1h >= 0.65):
                conf_4h_ok = True
            elif conf_1m >= 0.80 and verdict_1m in ("BUY","NOT_SELL"):
                conf_4h_ok = True
            elif conf_15m >= 0.82 and verdict_15m in ("BUY","NOT_SELL"):
                conf_4h_ok = True

            if not conf_4h_ok and bull_count == 5 and verdict_4h == "NOT_SELL" and conf_4h >= 0.44:
                if (verdict_1m == "BUY" and conf_1m >= 0.72 and
                    verdict_5m == "BUY" and conf_5m >= 0.55 and
                    verdict_15m == "BUY" and conf_15m >= 0.60 and
                    verdict_1h == "BUY" and conf_1h >= 0.60):
                    conf_4h_ok = True

            if not conf_4h_ok and bull_count == 4 and verdict_4h == "NOT_BUY" and conf_4h <= 0.44:
                confs_local = {'1m': conf_1m, '5m': conf_5m, '15m': conf_15m, '1h': conf_1h}
                if all(confs_local[tf] >= 0.62 for tf in ['1m','5m','15m','1h']):
                    conf_4h_ok = True

        elif zone == "BEAR":
            if (verdict_4h == "SELL" and conf_4h >= 0.42) or (verdict_4h == "NOT_BUY" and conf_4h >= 0.65):
                conf_4h_ok = True
            elif (verdict_1h == "SELL" and conf_1h >= 0.65) or (verdict_1h == "NOT_BUY" and conf_1h >= 0.65):
                conf_4h_ok = True
            elif conf_1m >= 0.80 and verdict_1m in ("SELL","NOT_BUY"):
                conf_4h_ok = True
            elif conf_15m >= 0.82 and verdict_15m in ("SELL","NOT_BUY"):
                conf_4h_ok = True

            if not conf_4h_ok and bear_count == 5 and verdict_4h == "NOT_BUY" and conf_4h >= 0.44:
                if (verdict_1m == "SELL" and conf_1m >= 0.72 and
                    verdict_5m == "SELL" and conf_5m >= 0.55 and
                    verdict_15m == "SELL" and conf_15m >= 0.60 and
                    verdict_1h == "SELL" and conf_1h >= 0.60):
                    conf_4h_ok = True

            if not conf_4h_ok and bear_count == 4 and verdict_4h == "NOT_SELL" and conf_4h <= 0.44:
                confs_local = {'1m': conf_1m, '5m': conf_5m, '15m': conf_15m, '1h': conf_1h}
                if all(confs_local[tf] >= 0.62 for tf in ['1m','5m','15m','1h']):
                    conf_4h_ok = True

        if not conf_4h_ok:
            if zone == "BULL" and bull_count >= 3:
                base = (bull_count / 5) * 100
                penalty = self._calc_penalty(
                    zone, verdict_1m, conf_1m, verdict_5m, conf_5m,
                    conf_4h, conf_1h, conf_15m,
                    verdict_1h, verdict_4h, verdict_15m, bull_count, bear_count
                )
                score = min(100, max(0, base - penalty))
                if bull_count >= 5 and conf_1m < 0.75:
                    score = max(0, score - 10)
                if score >= 50:
                    decision, dec_color = f"🟡 ЖДИ (BUY {score:.0f}%)", ConsoleColors.YELLOW
                else:
                    decision, dec_color = "🟡 ЖДИ", ConsoleColors.YELLOW
            elif zone == "BEAR" and bear_count >= 3:
                base = (bear_count / 5) * 100
                penalty = self._calc_penalty(
                    zone, verdict_1m, conf_1m, verdict_5m, conf_5m,
                    conf_4h, conf_1h, conf_15m,
                    verdict_1h, verdict_4h, verdict_15m, bull_count, bear_count
                )
                score = min(100, max(0, base - penalty))
                if bear_count >= 5 and conf_1m < 0.75:
                    score = max(0, score - 10)
                if score >= 50:
                    decision, dec_color = f"🟡 ЖДИ (SELL {score:.0f}%)", ConsoleColors.YELLOW
                else:
                    decision, dec_color = "🟡 ЖДИ", ConsoleColors.YELLOW
            elif conf_1m >= 0.80:
                base = (bull_count / 5) * 100 if zone == "BULL" else (bear_count / 5) * 100
                penalty = self._calc_penalty(
                    zone, verdict_1m, conf_1m, verdict_5m, conf_5m,
                    conf_4h, conf_1h, conf_15m,
                    verdict_1h, verdict_4h, verdict_15m, bull_count, bear_count
                )
                score = min(100, max(0, base - penalty))
                hint = "BUY" if zone == "BULL" else "SELL"
                if score >= 50:
                    decision, dec_color = f"🟡 ЖДИ ({hint} {score:.0f}%)", ConsoleColors.YELLOW
                else:
                    decision, dec_color = "🟡 ЖДИ", ConsoleColors.YELLOW
            else:
                decision, dec_color = "🟡 ЖДИ", ConsoleColors.YELLOW
        else:
            if zone == "BULL":
                base = (bull_count / 5) * 100
                penalty = self._calc_penalty(
                    zone, verdict_1m, conf_1m, verdict_5m, conf_5m,
                    conf_4h, conf_1h, conf_15m,
                    verdict_1h, verdict_4h, verdict_15m, bull_count, bear_count
                )
                pure = not any(v == "NOT_SELL" and c < 0.65 for v, c in [(verdict_1m, conf_1m), (verdict_5m, conf_5m)])
                if not pure and bull_count >= 5:
                    base = min(base, 80)
                score = min(100, max(0, base - penalty))
                if bull_count >= 5 and conf_1m < 0.75:
                    score = max(0, score - 10)
                if conf_1h < 0.55:
                    score = max(0, score - 10)
            elif zone == "BEAR":
                base = (bear_count / 5) * 100
                penalty = self._calc_penalty(
                    zone, verdict_1m, conf_1m, verdict_5m, conf_5m,
                    conf_4h, conf_1h, conf_15m,
                    verdict_1h, verdict_4h, verdict_15m, bull_count, bear_count
                )
                pure = not any(v == "NOT_BUY" and c < 0.65 for v, c in [(verdict_1m, conf_1m), (verdict_5m, conf_5m)])
                if not pure and bear_count >= 5:
                    base = min(base, 80)
                score = min(100, max(0, base - penalty))
                if bear_count >= 5 and conf_1m < 0.75:
                    score = max(0, score - 10)
                if conf_1h < 0.55:
                    score = max(0, score - 10)
            else:
                base = max(bull_count, bear_count) / 5 * 100
                score = min(100, base)
                if bull_count >= 4:
                    decision, dec_color = f"🟡 ПЕРЕХОД В BUY {score:.0f}%", ConsoleColors.CYAN
                elif bear_count >= 4:
                    decision, dec_color = f"🟡 ПЕРЕХОД В SELL {score:.0f}%", ConsoleColors.CYAN
                else:
                    decision, dec_color = f"🔵 БОКОВИК {score:.0f}%", ConsoleColors.CYAN

            if score >= 80:
                v = "BUY" if zone == "BULL" else "SELL"
                c = ConsoleColors.GREEN_BRIGHT if zone == "BULL" else ConsoleColors.RED_BRIGHT
                decision, dec_color = f"✅ {v} {score:.0f}%", c
            elif score >= 55:
                v = "BUY" if zone == "BULL" else "SELL"
                c = ConsoleColors.GREEN_BRIGHT if zone == "BULL" else ConsoleColors.RED_BRIGHT
                decision, dec_color = f"✅ {v} {score:.0f}%", c
            elif score >= 50:
                v = "BUY" if zone == "BULL" else "SELL"
                decision, dec_color = f"🟡 {v} {score:.0f}%", ConsoleColors.YELLOW
            else:
                decision, dec_color = "🟡 ЖДИ", ConsoleColors.YELLOW

        if patch_applied:
            if patch_decision == "🔴 НЕТ":
                return patch_decision, patch_dec_color, profile, patch_score, False
            else:
                if patch_score > score:
                    return patch_decision, patch_dec_color, profile, patch_score, False

        return decision, dec_color, profile, score, force_active

    async def analyze_symbols_optimized(self, symbols, is_futures=False):
        if not symbols:
            return []
        tfs = [self.config.tf_large, self.config.tf_hour, self.config.tf_small, self.config.tf_5m, self.config.tf_1m]
        raw_data = {}

        sem = asyncio.Semaphore(8)

        async def load_one(sym):
            async with sem:
                data = await asyncio.to_thread(self._load_all_tfs, sym, tfs, is_futures)
                return sym, data

        tasks = [load_one(sym) for sym in symbols]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        for res in results:
            if isinstance(res, Exception):
                logger.warning(f"Ошибка загрузки: {res}")
                continue
            sym, data = res
            if data and all(d is not None for d in data):
                raw_data[sym] = data

        if not raw_data:
            return []

        min_lens = {'4h': self.config.get_min_data_length(self.config.tf_large),
                    '1h': self.config.get_min_data_length(self.config.tf_hour),
                    '15m': self.config.get_min_data_length(self.config.tf_small),
                    '5m': self.config.get_min_data_length(self.config.tf_5m),
                    '1m': self.config.get_min_data_length(self.config.tf_1m)}
        dfs_by_tf = {tf: [] for tf in min_lens}
        valid_symbols = []

        for sym in symbols:
            if sym not in raw_data:
                continue
            dfs = raw_data[sym]
            if all(len(df) >= min_lens[tf] for df, tf in zip(dfs, min_lens.keys())):
                for i, tf in enumerate(min_lens.keys()):
                    dfs_by_tf[tf].append(dfs[i].tail(min_lens[tf]).reset_index(drop=True))
                valid_symbols.append(sym)

        if not valid_symbols:
            return []
        predictions = {}
        for tn, tc in [('4h', self.config.tf_large), ('1h', self.config.tf_hour),
                       ('15m', self.config.tf_small), ('5m', self.config.tf_5m),
                       ('1m', self.config.tf_1m)]:
            predictions[tn] = await self.predictor.get_prediction_batched(dfs_by_tf[tn], tc, valid_symbols)
        results = []
        for i, sym in enumerate(valid_symbols):
            r4 = predictions['4h'][i]
            r1h = predictions['1h'][i]
            r15 = predictions['15m'][i]
            r5 = predictions['5m'][i]
            r1 = predictions['1m'][i]
            if any(r is None for r in [r4, r1h, r15, r5, r1]):
                continue
            verdicts = {'4h': self.CLASS_NAMES[r4.argmax()], '1h': self.CLASS_NAMES[r1h.argmax()],
                        '15m': self.CLASS_NAMES[r15.argmax()], '5m': self.CLASS_NAMES[r5.argmax()],
                        '1m': self.CLASS_NAMES[r1.argmax()]}
            confs = {'4h': float(r4.max()), '1h': float(r1h.max()), '15m': float(r15.max()),
                     '5m': float(r5.max()), '1m': float(r1.max())}
            bull_count = self._count_bull_tf(verdicts, confs)
            bear_count = self._count_bear_tf(verdicts, confs)
            zone = self._determine_zone(
                verdicts['4h'], verdicts['1h'],
                verdicts=verdicts, confs=confs,
                bull_count=bull_count, bear_count=bear_count
            )
            max_conf = self._get_max_confidence(confs, verdicts, zone)
            div_value = float(r4[r4.argmax()] - r15[r15.argmax()])
            if abs(div_value) < 0.001:
                div_value = float(r4.mean() - r15.mean())
            div_5tf = abs(float(r4[r4.argmax()] - r1[r1.argmax()]))
            df_15m_full = raw_data[sym][2]
            vai = self.indicators.calculate_vai(df_15m_full)
            trend = self.indicators.analyze_trend(df_15m_full)

            decision, dec_color, profile, score, force_active = self._get_decision(
                zone, bull_count, bear_count, max_conf, trend, div_5tf, div_value,
                verdicts['1m'], confs['1m'], verdicts['5m'], confs['5m'],
                verdicts['4h'], confs['4h'], verdicts['1h'], confs['1h'],
                verdicts['15m'], confs['15m']
            )

            side = None
            if zone == "BULL":
                side = "BUY"
            elif zone == "BEAR":
                side = "SELL"
            elif force_active and "BUY" in decision:
                side = "BUY"
            elif force_active and "SELL" in decision:
                side = "SELL"

            is_active = ("✅" in decision) or force_active
            if "ЖДИ" in decision:
                is_active = False

            age_str = await self.signal_tracker.get_age_trust_str(sym, side, score, is_active)
            if age_str and is_active:
                decision = f"{decision} {age_str}"

            if self.signal_degradation_tracker:
                signal_info = await self.signal_degradation_tracker.get_signal_info(sym)
                trust = signal_info['trust'] if signal_info else 1.0
                is_degraded = signal_info['is_degraded'] if signal_info else False
            else:
                trust = 1.0
                is_degraded = False

            if zone == "BULL":
                cs = f"BULL {bull_count}/5"
            elif zone == "BEAR":
                cs = f"BEAR {bear_count}/5"
            else:
                cs = f"MIX {bull_count}B/{bear_count}S"
            results.append({
                'name': sym,
                'zone': zone,
                'consensus': cs,
                'bull_count': bull_count,
                'bear_count': bear_count,
                'max_conf': max_conf,
                'verdict_1m': verdicts['1m'],
                'verdict_5m': verdicts['5m'],
                'verdict_15m': verdicts['15m'],
                'verdict_1h': verdicts['1h'],
                'verdict_4h': verdicts['4h'],
                'conf_1m': confs['1m'],
                'conf_5m': confs['5m'],
                'conf_15m': confs['15m'],
                'conf_1h': confs['1h'],
                'conf_4h': confs['4h'],
                'div_idx': round(div_value, 4),
                'div_5tf_score': round(div_5tf, 3),
                'vai': vai,
                'trend': trend,
                'profile': profile,
                'decision': decision,
                'dec_color': dec_color,
                'score': score,
                'is_futures': is_futures,
                'trust': trust,
                'is_degraded': is_degraded,
                'is_active': is_active,
            })
        return results

    def _load_all_tfs(self, symbol, tfs, is_futures):
        return tuple(self.data_fetcher.load_csv(symbol, tf, is_futures) for tf in tfs)


# ==============================================================================
# РИСК-МЕНЕДЖЕР
# ==============================================================================

class TradingState(Enum):
    NORMAL = "normal"
    REDUCED_VOLUME = "reduced_volume"
    BLOCKED_STOPS = "blocked_stops"
    BLOCKED_DAILY_LOSS = "blocked_daily_loss"
    COOLDOWN = "cooldown"


@dataclass
class StopLossRecord:
    timestamp: float
    symbol: str
    loss_percent: float


class RiskManager:
    STATE_FILE = os.path.join(BASE_DIR, "risk_manager_state.json")

    def __init__(self, config: IntegratedConfig, capital_manager: 'CapitalManager'):
        self.config = config
        self.capital_manager = capital_manager
        self.top_assets = config.top_assets
        self._state_lock = None
        self.stop_losses: deque = deque(maxlen=100)
        self.consecutive_stops = 0
        self.last_stop_time = 0
        self.stops_in_5h: deque = deque(maxlen=20)
        self.is_blocked = False
        self.block_until = 0
        self.block_reason = ""
        self.block_type: Optional[str] = None
        self.trading_state = TradingState.NORMAL

        # Гистерезис дневного гейта: после срабатывания блока повторно
        # взводимся только когда убыток опустится ниже lower = pct - tol.
        self._daily_loss_block_armed: bool = True
        self.volume_multiplier = 1.0
        self.volume_reduction_until = 0
        self.trades_per_symbol_24h: Dict[str, List[float]] = {}
        self.trades_per_side_24h: Dict[str, List[float]] = {'BUY': [], 'SELL': []}
        self.symbol_cooldown: Dict[str, float] = {}
        self.all_trades_timestamps = []
        self._total_allocated_volume = 0.0
        self._normal_positions_count = 0
        self._trailing_positions_count = 0
        self.profit_events: deque = deque()
        self.stop_events_12h: deque = deque()
        self.profit_streak_block_active = False
        self.profit_streak_block_until = 0.0
        self.profit_streak_volume_reduction_active = False
        self.profit_streak_volume_reduction_until = 0.0
        self._save_tasks: List[asyncio.Task] = []
        self._load_state()

    async def _get_lock(self):
        if self._state_lock is None:
            self._state_lock = await GlobalLockManager.get_lock('risk')
        return self._state_lock

    async def _save_state(self):
        lock = await self._get_lock()
        async with lock:
            def _sync_save():
                now = time.time()
                state = {
                    'consecutive_stops': self.consecutive_stops,
                    'last_stop_time': self.last_stop_time,
                    'is_blocked': self.is_blocked,
                    'block_until': self.block_until,
                    'block_reason': self.block_reason,
                    'block_type': self.block_type,
                    '_daily_loss_block_armed': self._daily_loss_block_armed,
                    'trading_state': self.trading_state.value,
                    'volume_multiplier': self.volume_multiplier,
                    'volume_reduction_until': self.volume_reduction_until,
                    'stop_losses': [(s.timestamp, s.symbol, s.loss_percent) for s in self.stop_losses],
                    'normal_positions_count': self._normal_positions_count,
                    'trailing_positions_count': self._trailing_positions_count,
                    'all_trades_timestamps': [ts for ts in self.all_trades_timestamps if now - ts < 86400],
                    'profit_events': [(ts, typ) for ts, typ in self.profit_events],
                    'stop_events_12h': list(self.stop_events_12h),
                    'profit_streak_block_active': self.profit_streak_block_active,
                    'profit_streak_block_until': self.profit_streak_block_until,
                    'profit_streak_volume_reduction_active': self.profit_streak_volume_reduction_active,
                    'profit_streak_volume_reduction_until': self.profit_streak_volume_reduction_until,
                    'trades_per_symbol_24h': {
                        sym: [ts for ts in timestamps if now - ts < 86400]
                        for sym, timestamps in self.trades_per_symbol_24h.items()
                    },
                    'trades_per_side_24h': {
                        side: [ts for ts in timestamps if now - ts < 86400]
                        for side, timestamps in self.trades_per_side_24h.items()
                    },
                }
                atomic_json_dump_with_backup(state, self.STATE_FILE)
            await asyncio.to_thread(_sync_save)

    async def save_state(self):
        lock = await self._get_lock()
        async with lock:
            await self._save_state()

    def _load_state(self):
        state = safe_json_load(self.STATE_FILE)
        if state is None:
            return
        try:
            now = time.time()
            self.consecutive_stops = state.get('consecutive_stops', 0)
            self.last_stop_time = state.get('last_stop_time', 0)
            self.is_blocked = state.get('is_blocked', False)
            self.block_until = state.get('block_until', 0)
            self.block_reason = state.get('block_reason', "")
            self.block_type = state.get('block_type', None)
            self._daily_loss_block_armed = state.get('_daily_loss_block_armed', True)
            self.trading_state = TradingState(state.get('trading_state', 'normal'))
            self.volume_multiplier = state.get('volume_multiplier', 1.0)
            self.volume_reduction_until = state.get('volume_reduction_until', 0)
            self._normal_positions_count = state.get('normal_positions_count', 0)
            self._trailing_positions_count = state.get('trailing_positions_count', 0)

            self.trades_per_symbol_24h = {
                sym: [ts for ts in timestamps if now - ts < 86400]
                for sym, timestamps in state.get('trades_per_symbol_24h', {}).items()
            }
            self.trades_per_side_24h = {
                side: [ts for ts in timestamps if now - ts < 86400]
                for side, timestamps in state.get('trades_per_side_24h', {}).items()
            }
            if 'trades_per_side_24h' not in state:
                self.trades_per_side_24h = {'BUY': [], 'SELL': []}
            if 'all_trades_timestamps' in state:
                self.all_trades_timestamps = [ts for ts in state.get('all_trades_timestamps', []) if now - ts < 86400]
            else:
                self.all_trades_timestamps = []

            for ts, sym, loss in state.get('stop_losses', []):
                self.stop_losses.append(StopLossRecord(ts, sym, loss))

            self.profit_events = deque([(ts, typ) for ts, typ in state.get('profit_events', [])])
            self.stop_events_12h = deque(state.get('stop_events_12h', []))
            self.profit_streak_block_active = state.get('profit_streak_block_active', False)
            self.profit_streak_block_until = state.get('profit_streak_block_until', 0)
            self.profit_streak_volume_reduction_active = state.get('profit_streak_volume_reduction_active', False)
            self.profit_streak_volume_reduction_until = state.get('profit_streak_volume_reduction_until', 0)

        except Exception as e:
            logger.error(f"Ошибка загрузки состояния: {e}")

    async def _set_volume_reduction_locked(self, reduction_pct: float, duration_seconds: int, reason: str):
        self.volume_multiplier = 1.0 - reduction_pct
        self.volume_reduction_until = time.time() + duration_seconds
        self.trading_state = TradingState.REDUCED_VOLUME
        logger.info(f"📉 Объём снижен на {reduction_pct*100:.0f}% на {duration_seconds//3600} часов ({reason})")

    async def _apply_volume_reduction_locked(self):
        await self._set_volume_reduction_locked(
            reduction_pct=self.config.volume_reduction_after_loss,
            duration_seconds=self.config.volume_reduction_duration,
            reason="стоп-лосс серия"
        )

    async def _apply_volume_reduction_no_state_locked(self):
        reduction_pct = 1.0 - self.config.series_stops_capital_multiplier
        await self._set_volume_reduction_locked(
            reduction_pct=reduction_pct,
            duration_seconds=self.config.series_stops_duration_hours * 3600,
            reason="серийные стопы"
        )

    async def _apply_block_locked(self, duration: int, reason: str, block_type: str = "stops"):
        if self.is_blocked:
            remaining = self.block_until - time.time()
            if duration > remaining:
                self.block_until = time.time() + duration
                self.block_reason = reason
                self.block_type = block_type
                logger.warning(f"🔴 БЛОКИРОВКА ПРОДЛЕНА: {reason} ещё на {duration//60} мин")
            return
        self.is_blocked = True
        self.block_until = time.time() + duration
        self.block_reason = reason
        self.block_type = block_type
        self.trading_state = TradingState.BLOCKED_STOPS
        logger.warning(f"🔴 БЛОКИРОВКА ТОРГОВЛИ: {reason} на {duration//60} минут")

    async def _check_block_conditions_locked(self):
        now = time.time()
        if self.consecutive_stops >= self.config.consecutive_stops_limit:
            recent_stops = [s for s in self.stop_losses if now - s.timestamp <= self.config.consecutive_stops_window]
            if len(recent_stops) >= self.config.consecutive_stops_limit:
                await self._apply_block_locked(self.config.block_duration_series, f"{self.config.consecutive_stops_limit} стопов подряд")
                await self._apply_volume_reduction_no_state_locked()
                return

        stops_5h = [s for s in self.stop_losses if now - s.timestamp <= self.config.stops_in_5h_window]
        if len(stops_5h) >= self.config.stops_in_5h_limit:
            await self._apply_block_locked(self.config.block_duration_series, f"{self.config.stops_in_5h_limit} стопов за 5ч")
            await self._apply_volume_reduction_no_state_locked()

    async def _check_profit_streak_condition_locked(self):
        if not self.config.profit_streak_enabled:
            return
        if self.profit_streak_block_active:
            return
        await self._clean_profit_events()
        await self._clean_stop_events_12h()
        profit_count = len(self.profit_events)
        stop_count = len(self.stop_events_12h)
        if profit_count >= self.config.profit_streak_count_threshold and stop_count <= self.config.profit_streak_stop_loss_limit:
            self.profit_streak_block_active = True
            self.profit_streak_block_until = time.time() + self.config.profit_streak_block_hours * 3600
            self.profit_streak_volume_reduction_active = True
            self.profit_streak_volume_reduction_until = time.time() + self.config.profit_streak_volume_reduction_duration_hours * 3600
            logger.warning(f"{ConsoleColors.RED_BRIGHT}╔══════════════════════════════════════════════════════════════════╗{ConsoleColors.RESET}")
            logger.warning(f"{ConsoleColors.RED_BRIGHT}║  🛑 PROFIT STREAK LIMIT АКТИВИРОВАН!                            ║{ConsoleColors.RESET}")
            logger.warning(f"{ConsoleColors.RED_BRIGHT}║  {profit_count} прибыльных событий за {self.config.profit_streak_window_hours:.0f}ч  ║{ConsoleColors.RESET}")
            logger.warning(f"{ConsoleColors.RED_BRIGHT}║  Стоп-лоссов: {stop_count} (лимит {self.config.profit_streak_stop_loss_limit})                ║{ConsoleColors.RESET}")
            logger.warning(f"{ConsoleColors.YELLOW}║  ⏸️  БЛОКИРОВКА НОВЫХ СДЕЛОК на {self.config.profit_streak_block_hours} часа                ║{ConsoleColors.RESET}")
            logger.warning(f"{ConsoleColors.YELLOW}║  📉 СНИЖЕНИЕ ОБЪЁМА НА {self.config.profit_streak_volume_reduction*100:.0f}% на {self.config.profit_streak_volume_reduction_duration_hours}ч      ║{ConsoleColors.RESET}")
            logger.warning(f"{ConsoleColors.RED_BRIGHT}╚══════════════════════════════════════════════════════════════════╝{ConsoleColors.RESET}")

    async def apply_volume_reduction(self):
        lock = await self._get_lock()
        async with lock:
            await self._apply_volume_reduction_locked()
        await self.save_state()

    async def record_stop_loss(self, symbol: str, loss_percent: float):
        lock = await self._get_lock()
        async with lock:
            now = time.time()
            record = StopLossRecord(now, symbol, loss_percent)
            self.stop_losses.append(record)
            self.stops_in_5h.append(now)
            if now - self.last_stop_time < 3600:
                self.consecutive_stops += 1
            else:
                self.consecutive_stops = 1
            self.last_stop_time = now
            await self._check_block_conditions_locked()
            if self.config.profit_streak_enabled:
                self.stop_events_12h.append(now)
                await self._clean_stop_events_12h()
                await self._check_profit_streak_condition_locked()
        await self.save_state()

    async def record_profit_event(self, event_type: str):
        lock = await self._get_lock()
        async with lock:
            if not self.config.profit_streak_enabled:
                return
            now = time.time()
            self.profit_events.append((now, event_type))
            await self._clean_profit_events()
            await self._check_profit_streak_condition_locked()
        await self.save_state()

    async def check_volume_recovery(self) -> bool:
        need_save = False
        lock = await self._get_lock()
        async with lock:
            now = time.time()
            if self.volume_multiplier < 1.0 and now >= self.volume_reduction_until:
                self.volume_multiplier = 1.0
                self.trading_state = TradingState.NORMAL
                logger.info("📈 Объём восстановлен до 100%")
                need_save = True
        if need_save:
            await self.save_state()
        return need_save

    async def _compute_daily_loss(self) -> Tuple[float, float, float]:
        """Единая точка расчёта дневного убытка.

        Возвращает (loss_fraction, capital_24h_ago, current_capital).
        loss_fraction > 0 — убыток, < 0 — прибыль.
        Источник — CapitalManager.capital_history (персистится), НЕ self.daily_stats.

        Порядок локов: 'risk' -> 'capital' (см. GlobalLockManager._order) — безопасен.
        """
        lock = await self._get_lock()
        async with lock:
            capital_24h_ago = await self.capital_manager.get_capital_24h_ago()
            current = self.capital_manager.current_capital
            if capital_24h_ago <= 0:
                return 0.0, capital_24h_ago, current
            return (capital_24h_ago - current) / capital_24h_ago, capital_24h_ago, current

    async def check_daily_loss(self, current_capital: float, capital_24h_ago: float) -> bool:
        """Гейт дневного лимита с гистерезисом ±tolerance.

        Активация:  loss >= upper = max_pct + tolerance
        Перевзвод:  loss <  lower = max_pct - tolerance
                    (после перевзвода гейт может сработать снова)
        """
        need_save = False
        lock = await self._get_lock()
        async with lock:
            if capital_24h_ago <= 0:
                return False

            loss = (capital_24h_ago - current_capital) / capital_24h_ago
            upper = self.config.max_daily_loss_percent + self.config.max_daily_loss_tolerance
            lower = self.config.max_daily_loss_percent - self.config.max_daily_loss_tolerance

            # Уже заблокированы по дневному лимиту — не продлеваем
            if self.is_blocked and self.block_type == "daily_loss":
                # Досрочное снятие при восстановлении (гистерезис)
                if loss < lower:
                    self.is_blocked = False
                    self.block_type = None
                    self.block_reason = ""
                    self.trading_state = TradingState.NORMAL
                    self._daily_loss_block_armed = True
                    logger.info(
                        f"✅ Дневной лимит восстановлен: loss={loss:.2%} < {lower:.2%}, "
                        f"разблокировка"
                    )
                    need_save = True
                return need_save

            # Перевзвод гейта: убыток ушёл ниже нижней границы
            if loss < lower and not self._daily_loss_block_armed:
                self._daily_loss_block_armed = True
                logger.info(
                    f"🔓 Дневной лимит: loss={loss:.2%} < {lower:.2%}, "
                    f"гейт перевзведён"
                )
                need_save = True

            # Активация блока
            if loss >= upper and self._daily_loss_block_armed:
                self.is_blocked = True
                self.block_until = time.time() + self.config.daily_loss_block_hours * 3600
                self.block_type = "daily_loss"
                self.block_reason = (
                    f"Дневной лимит потерь: {loss:.2%} "
                    f"(порог {upper:.2%}, база 24ч: {capital_24h_ago:.2f}, "
                    f"сейчас: {current_capital:.2f})"
                )
                self.trading_state = TradingState.BLOCKED_DAILY_LOSS
                self._daily_loss_block_armed = False
                logger.warning(
                    f"🔴 БЛОКИРОВКА: {self.block_reason} "
                    f"на {self.config.daily_loss_block_hours}ч"
                )
                need_save = True

        if need_save:
            await self.save_state()
        return need_save

    async def update_position_counts(self, normal_positions: int, trailing_positions: int):
        lock = await self._get_lock()
        async with lock:
            self._normal_positions_count = normal_positions
            self._trailing_positions_count = trailing_positions
        await self.save_state()

    async def can_trade(self) -> Tuple[bool, str]:
        lock = await self._get_lock()
        async with lock:
            now = time.time()
            if hasattr(self.capital_manager, '_balance_sync_critical') and self.capital_manager._balance_sync_critical:
                return False, "Остановка торговли из-за проблем с балансом"
            if self.profit_streak_block_active and now < self.profit_streak_block_until:
                remaining = int(self.profit_streak_block_until - now)
                return False, f"Profit streak block: {remaining//60} мин осталось"
            if self.profit_streak_block_active and now >= self.profit_streak_block_until:
                self.profit_streak_block_active = False
            if self.is_blocked and now < self.block_until:
                remaining = int(self.block_until - now)
                return False, f"Блокировка: {self.block_reason} (осталось {remaining//60} мин)"
            if self.is_blocked:
                self.is_blocked = False
                self.block_type = None
                self.block_reason = ""
                self.trading_state = TradingState.NORMAL
            return True, "OK"

    async def check_trade_limits(self, symbol: str, side: str, current_normal_positions: int,
                                 current_trailing_positions: int, same_side_positions: int,
                                 new_position_volume: float = 0, new_is_trailing: bool = False) -> Tuple[bool, str]:
        lock = await self._get_lock()
        async with lock:
            if new_is_trailing:
                return True, "OK (трейлинговая позиция)"
            if current_normal_positions >= self.config.max_positions_total:
                return False, f"Лимит обычных позиций: {self.config.max_positions_total} (трейлинговых: {current_trailing_positions})"
            if same_side_positions >= self.config.max_positions_same_side:
                return False, f"Лимит {self.config.max_positions_same_side} позиций в сторону {side}"
            capital = self.capital_manager.current_capital * self.volume_multiplier
            max_total = capital * self.config.max_total_percent
            total_allocated = self._total_allocated_volume
            if total_allocated + new_position_volume > max_total:
                return False, f"Превышение лимита капитала: {total_allocated + new_position_volume:.0f} > {max_total:.0f} USDT"
            now = time.time()
            if symbol in self.symbol_cooldown and now < self.symbol_cooldown[symbol]:
                remaining = int(self.symbol_cooldown[symbol] - now)
                return False, f"Кулдаун символа: {remaining} сек"
            elif symbol in self.symbol_cooldown:
                del self.symbol_cooldown[symbol]
            side_upper = side.upper()
            if side_upper not in self.trades_per_side_24h:
                self.trades_per_side_24h[side_upper] = []
            cutoff = now - 86400
            self.trades_per_side_24h[side_upper] = [t for t in self.trades_per_side_24h[side_upper] if t > cutoff]
            if len(self.trades_per_side_24h[side_upper]) >= self.config.max_trades_per_side_24h:
                return False, f"Лимит {self.config.max_trades_per_side_24h} сделок в сторону {side_upper} за 24ч"
            self.all_trades_timestamps = [t for t in self.all_trades_timestamps if t > cutoff]
            if len(self.all_trades_timestamps) >= self.config.max_trades_per_24h:
                return False, f"Лимит {self.config.max_trades_per_24h} сделок ВСЕГО за 24ч (сделано: {len(self.all_trades_timestamps)})"
            return True, "OK"

    async def update_total_allocated_volume(self, total_volume: float):
        lock = await self._get_lock()
        async with lock:
            self._total_allocated_volume = total_volume
        await self.save_state()

    async def record_trade(self, symbol: str, side: str):
        lock = await self._get_lock()
        async with lock:
            now = time.time()
            if symbol not in self.trades_per_symbol_24h:
                self.trades_per_symbol_24h[symbol] = []
            self.trades_per_symbol_24h[symbol].append(now)
            self.trades_per_side_24h[side].append(now)
            self.all_trades_timestamps.append(now)
        await self.save_state()


    async def record_trade_exit(self, symbol: str, side: str, exited_with_loss: bool):
        lock = await self._get_lock()
        async with lock:
            now = time.time()
            self.symbol_cooldown[symbol] = now + self.config.symbol_cooldown_minutes * 60
            await self.save_state()
            if exited_with_loss:
                logger.debug(f"📉 Записан выход в убыток по {symbol}")

    async def check_signal_quality(self, score: float, trust: float, is_degraded: bool = False) -> Tuple[bool, str]:
        lock = await self._get_lock()
        async with lock:
            if is_degraded:
                return False, "Сигнал деградировал"
            if score is None:
                return False, "Score is None"
            if 0 <= score <= 1:
                score = score * 100.0
            score = float(score)
            trust = float(trust) if trust is not None else 0.0
            if score < 0 or score > 100:
                logger.warning(f"Некорректный score: {score}, нормализация")
                score = max(0, min(100, score))
            if score >= self.config.min_score_to_open:
                if trust < self.config.min_trust_normal:
                    return False, f"Trust {trust:.2f} < {self.config.min_trust_normal}"
                return True, "OK"
            if score >= self.config.min_score_exception and trust >= self.config.min_trust_for_exception:
                return True, "OK (исключение)"
            return False, f"Score {score:.1f}% < {self.config.min_score_to_open:.1f}%"

    async def get_daily_loss_percent(self) -> float:
        """Убыток за 24ч. Источник — CapitalManager.capital_history,
        НЕ self.daily_stats (тот теряется при рестарте)."""
        loss, _, _ = await self._compute_daily_loss()
        return loss

    async def get_current_capital(self) -> float:
        return self.capital_manager.current_capital

    async def set_current_capital(self, capital: float):
        pass

    async def calculate_position_size(
        self,
        entry_price: float = None,
        stop_loss_price: float = None,
        risk_percent: float = None
    ) -> float:
        lock = await self._get_lock()
        async with lock:
            capital = self.capital_manager.current_capital
            position_size = capital * self.config.position_size_percent
            min_position = 11
            if position_size < min_position:
                logger.debug(f"Размер позиции слишком мал: {position_size:.2f} USDT < {min_position}")
                return 0
            position_size = round(position_size, 2)
            logger.debug(
                f"Position size calc: capital={capital:.0f}, "
                f"percent={self.config.position_size_percent*100:.0f}%, "
                f"result={position_size:.2f} USDT"
            )
            return position_size

    async def get_volume_multiplier(self) -> float:
        lock = await self._get_lock()
        async with lock:
            base = 1.0
            if self.volume_multiplier < 1.0:
                base = self.volume_multiplier
            if self.profit_streak_volume_reduction_active:
                now = time.time()
                if now < self.profit_streak_volume_reduction_until:
                    base *= self.config.profit_streak_volume_reduction
                else:
                    self.profit_streak_volume_reduction_active = False
            return base

    async def get_consecutive_stops(self) -> int:
        lock = await self._get_lock()
        async with lock:
            return self.consecutive_stops

    async def get_state_info(self) -> Dict:
        lock = await self._get_lock()
        async with lock:
            now = time.time()

            capital_24h_ago = await self.capital_manager.get_capital_24h_ago()
            current = self.capital_manager.current_capital
            if capital_24h_ago > 0:
                daily_loss = (capital_24h_ago - current) / capital_24h_ago
            else:
                daily_loss = 0.0

            upper = self.config.max_daily_loss_percent + self.config.max_daily_loss_tolerance
            lower = self.config.max_daily_loss_percent - self.config.max_daily_loss_tolerance

            return {
                'state': self.trading_state.value,
                'volume_multiplier': self.volume_multiplier,
                'is_blocked': self.is_blocked,
                'block_type': self.block_type,
                'block_reason': self.block_reason,
                'block_remaining': max(0, int(self.block_until - now)) if self.is_blocked else 0,
                'consecutive_stops': self.consecutive_stops,
                'stops_5h': len([s for s in self.stop_losses if now - s.timestamp <= self.config.stops_in_5h_window]),
                'daily_loss': daily_loss,
                'daily_loss_upper': upper,
                'daily_loss_lower': lower,
                'daily_loss_armed': self._daily_loss_block_armed,
                'capital_24h_ago': capital_24h_ago,
                'current_capital': current,
                'total_allocated_volume': self._total_allocated_volume,
                'max_allowed_volume': current * self.volume_multiplier * self.config.max_total_percent,
                'normal_positions': self._normal_positions_count,
                'trailing_positions': self._trailing_positions_count,
                'total_trades_24h': len(self.all_trades_timestamps),
                'max_trades_per_24h': self.config.max_trades_per_24h
            }

    def get_position_counts(self) -> Dict[str, int]:
        return {
            'normal': self._normal_positions_count,
            'trailing': self._trailing_positions_count
        }

    def get_stop_loss(self, symbol: str) -> float:
        return self.config.get_stop_loss(symbol)

    async def wait_for_save_tasks(self):
        if self._save_tasks:
            await asyncio.gather(*self._save_tasks, return_exceptions=True)

    async def _clean_profit_events(self):
        now = time.time()
        cutoff = now - self.config.profit_streak_window_hours * 3600
        while self.profit_events and self.profit_events[0][0] < cutoff:
            self.profit_events.popleft()

    async def _clean_stop_events_12h(self):
        now = time.time()
        cutoff = now - self.config.profit_streak_window_hours * 3600
        while self.stop_events_12h and self.stop_events_12h[0] < cutoff:
            self.stop_events_12h.popleft()


# =============================================================================
# УПРАВЛЕНИЕ ПОЗИЦИЯМИ
# =============================================================================

class PositionManager:
    def __init__(self, exchange, config: IntegratedConfig, event_bus: EventBus):
        self.exchange = exchange
        self.event_bus = event_bus
        self.stop_orders: Dict[str, Order] = {}
        self.config = config
        self.top_assets = config.top_assets

        self.weakness_return_threshold = config.weakness_return_threshold
        self.weakness_timer_seconds = config.weakness_timer_seconds
        self.weakness_close_offset = config.weakness_close_offset
        self.weakness_close_wait_seconds = config.weakness_close_wait_seconds

        self.weakness_pre_tp1_enabled = config.weakness_pre_tp1_enabled
        self.weakness_pre_tp1_return_threshold = config.weakness_pre_tp1_return_threshold
        self.weakness_pre_tp1_timer_seconds = config.weakness_pre_tp1_timer_seconds
        self.weakness_pre_tp1_pull_stop_pct = config.weakness_pre_tp1_pull_stop_pct

        self.limit_order_offset = config.limit_order_offset
        self.limit_order_wait_seconds = config.limit_order_wait_seconds
        self.positions: Dict[str, Position] = {}
        self.trailing_positions: Dict[str, TrailingPosition] = {}
        self._state_lock = None
        self.symbol_trade_tracker: Optional[SymbolTradeHistoryTracker] = None

        self.fast_close_config = FastCloseConfig.from_integrated_config(config)
        self._fast_close_manager = FastCloseManager(self.fast_close_config, config.top_assets)

        self.fast_close_enabled = config.fast_close_enabled
        self.risk_manager = None

        # _last_entry_price_for_symbol хранит (price, timestamp)
        self._last_entry_price_for_symbol: Dict[str, Tuple[float, float]] = {}
        self._entry_price_guard_window: float = 60.0  # секунд

        self._background_tasks: List[asyncio.Task] = []
        self.running = True

        self._update_lock = asyncio.Lock()

        self._last_trail_sync = 0

        self._absence_counter: Dict[str, int] = {}
        self._absence_threshold = 3
        self._last_full_sync_time = 0.0
        self._full_sync_interval = 120.0

    async def _get_lock(self):
        if self._state_lock is None:
            self._state_lock = await GlobalLockManager.get_lock('positions')
        return self._state_lock

    async def _sync_position_volume(self, position: Position) -> None:
        if position is None:
            return
        lock = await self._get_lock()
        async with lock:
            if position.id not in self.positions:
                return
        try:
            real_positions = await self.exchange.get_positions(position.symbol)
            for p in real_positions:
                if p['symbol'] == position.symbol and p['side'] == position.side:
                    real_volume = self.exchange.contracts_to_usdt(
                        position.symbol, float(p['contracts']), float(p['mark_price'])
                    )
                    if abs(position.remaining_volume - real_volume) > 0.01:
                        logger.warning(
                            f"Корректировка остатка {position.symbol}: "
                            f"{position.remaining_volume:.2f} -> {real_volume:.2f} USDT"
                        )
                        position.remaining_volume = real_volume
                    break
        except Exception as e:
            logger.error(f"Ошибка синхронизации объёма {position.symbol}: {e}")

    async def _close_volume_universal(
        self,
        symbol: str,
        side: str,
        volume: float,
        position: Optional[Position] = None,
        reduce_only: bool = True,
        max_attempts: int = 3,
        timeout: float = 2.0,
        limit_offset: float = 0.001
    ) -> float:
        if volume <= 0:
            return 0.0

        ticker = await self.exchange.get_ticker(symbol)
        if ticker is None or ticker.get('last') is None:
            logger.error(f"Не удалось получить цену для {symbol} при закрытии объёма")
            return 0.0
        price = ticker['last']

        closed = 0.0
        remaining = volume

        for attempt in range(max_attempts):
            if remaining <= 0:
                break

            try:
                order = await self._safe_market_order(symbol, side, remaining, reduce_only=reduce_only, timeout=timeout)
                if order:
                    filled = getattr(order, 'filled', 0.0)
                    if filled > 0:
                        closed += filled
                        remaining -= filled
                    if order.status == OrderStatus.CLOSED or filled >= volume * 0.99:
                        break
            except Exception as e:
                logger.warning(f"Рыночное закрытие {symbol}, попытка {attempt+1}: {e}")

            if remaining > 0 and remaining < volume * 0.5:
                await asyncio.sleep(0.2 * (attempt + 1))
                try:
                    if side == 'sell':
                        limit_price = price * (1 - limit_offset)
                    else:
                        limit_price = price * (1 + limit_offset)

                    limit_order = await self.exchange.create_limit_order(
                        symbol, side, remaining, limit_price, timeout=timeout+2, reduce_only=reduce_only
                    )
                    if limit_order is None:
                        continue
                    filled = getattr(limit_order, 'filled', 0.0)
                    if filled > 0:
                        closed += filled
                        remaining -= filled
                    if limit_order.status != OrderStatus.CLOSED and limit_order.id:
                        cancelled = await self.exchange._force_cancel_orders(symbol, [limit_order.id], max_retries=5)
                        if not cancelled:
                            logger.warning(f"Не удалось отменить лимитный ордер {limit_order.id} для {symbol}, переходим к рыночному закрытию остатка")
                            market_closed = await self._close_market_partial(
                                symbol, side, remaining, reduce_only=reduce_only, timeout=timeout
                            )
                            if market_closed > 0:
                                closed += market_closed
                                remaining -= market_closed
                            continue
                    if remaining <= 0:
                        break
                except Exception as e:
                    logger.warning(f"Лимитное закрытие {symbol}, попытка {attempt+1}: {e}")

            if remaining > 0 and position is not None:
                await self._sync_position_volume(position)

            if attempt == max_attempts - 1 and remaining > 0:
                logger.error(f"Не удалось закрыть остаток {remaining} для {symbol} после {max_attempts} попыток")
                break

            await asyncio.sleep(0.5 * (attempt + 1))

        if remaining > 0:
            logger.warning(f"Не удалось закрыть {remaining} из {volume} для {symbol}")

        return closed

    async def _close_market_partial(
        self,
        symbol: str,
        side: str,
        volume: float,
        reduce_only: bool = True,
        timeout: float = 3.0,
        max_attempts: int = 3,
    ) -> float:
        return await self._close_volume_universal(
            symbol, side, volume,
            position=None,
            reduce_only=reduce_only,
            max_attempts=max_attempts,
            timeout=timeout
        )

    async def _close_position_with_retry(
        self,
        position: Position,
        current_price: float,
        reason: str,
        max_retries: int = 3,
        retry_delay: float = 1.0
    ) -> bool:
        try:
            if position.remaining_volume <= 0:
                return True

            lock = await self._get_symbol_lock(position.symbol)
            async with lock:
                if position._closing_in_progress:
                    logger.debug(f"Позиция {position.symbol} уже закрывается, пропускаем")
                    return
                position._closing_in_progress = True

            try:
                # Включаем в отмену осиротевшие ID от предыдущих неудачных
                # лимитных закрытий.
                to_cancel = [
                    position.stop_order_id,
                    position.tp1_order_id,
                    position.tp2_order_id,
                ] + list(getattr(position, '_orphan_order_ids', []))

                cancelled = False
                for attempt in range(5):
                    cancelled = await self._force_cancel_orders(
                        position.symbol, to_cancel, max_retries=10
                    )
                    if cancelled:
                        if getattr(position, '_orphan_order_ids', None):
                            position._orphan_order_ids.clear()
                        break
                    logger.warning(f"Попытка {attempt+1}/5 отмены ордеров для {position.symbol} не удалась")
                    await asyncio.sleep(1 * (attempt + 1))
                if not cancelled:
                    try:
                        await self.exchange.cancel_all_orders(position.symbol)
                        logger.info(f"Все ордера для {position.symbol} отменены через cancel_all")
                    except Exception as e:
                        logger.error(f"Не удалось отменить все ордера для {position.symbol}: {e}")
                        logger.warning(f"Не удалось отменить ордера для {position.symbol}, принудительное закрытие")
                        await self._close_position_immediate(position, current_price)
                        return position.id not in self.positions or position.status == PositionStatus.CLOSED
                open_orders = await self.exchange.fetch_open_orders(position.symbol)
                if any(o.get('stopPrice') is not None for o in open_orders):
                    logger.error(f"Стоп-ордер для {position.symbol} не удалось отменить!")
                    position.status = PositionStatus.FATAL_ERROR
                    return False
                else:
                    cancelled = True

                position.stop_order_id = None
                position.tp1_order_id = None
                position.tp2_order_id = None

                for attempt in range(max_retries):
                    await self._sync_position_volume(position)
                    if position.remaining_volume <= 0:
                        return True

                    try:
                        closed = await asyncio.wait_for(
                            self._close_volume_universal(
                                position.symbol,
                                'sell' if position.side == 'buy' else 'buy',
                                position.remaining_volume,
                                position=position,
                                reduce_only=True,
                                timeout=2.0,
                                max_attempts=3
                            ),
                            timeout=20.0
                        )
                        if closed > 0:
                            position.remaining_volume -= closed
                            if position.remaining_volume <= 0:
                                await self._cleanup_closed_position(position, current_price, reason, closed)
                                return True
                        await self._sync_position_volume(position)
                        if position.remaining_volume <= 0:
                            return True
                    except asyncio.TimeoutError:
                        logger.warning(f"Таймаут закрытия {position.symbol}, попытка {attempt+1}")
                        continue

                    await asyncio.sleep(retry_delay)

                if position.remaining_volume > 0:
                    logger.error(f"❌ Не удалось закрыть остаток {position.symbol} ({position.remaining_volume:.2f} USDT)")
                    position.status = PositionStatus.ERROR
                    position._error_info = f"Остаток {position.remaining_volume} не закрыт"
                    position._error_time = time.time()
                    if not position._retry_task_active:
                        position._retry_task_active = True
                        asyncio.create_task(self._retry_close_error_position(position))
                    return False
                return True
            except Exception as e:
                logger.error(f"Ошибка в _close_position_with_retry: {e}")
                position.status = PositionStatus.ERROR
                position._error_time = time.time()
                position._error_info = str(e)
                raise
            finally:
                async with lock:
                    if position.id in self.positions and position.status != PositionStatus.CLOSED:
                        position._closing_in_progress = False

        except asyncio.CancelledError:
            logger.warning(f"Задача закрытия {position.symbol} отменена, выполняем аварийное завершение")
            await self._force_cancel_orders(
                position.symbol,
                [position.stop_order_id, position.tp1_order_id, position.tp2_order_id]
            )
            position.stop_order_id = None
            position.tp1_order_id = None
            position.tp2_order_id = None
            if position.remaining_volume > 0:
                position.status = PositionStatus.ERROR
                position._error_info = "cancelled_during_close"
                position._error_time = time.time()
                if not position._retry_task_active:
                    position._retry_task_active = True
                    asyncio.create_task(self._retry_close_error_position(position))
            raise

    async def _close_position(self, position: Position, current_price: float, reason: str):
        if position.id not in self.positions or self.positions[position.id].status == PositionStatus.CLOSED:
            return

        if position._closing_in_progress:
            logger.debug(f"Позиция {position.symbol} уже закрывается, пропускаем")
            return

        try:
            await asyncio.wait_for(
                self._close_position_with_retry(position, current_price, reason),
                timeout=10.0
            )
        except asyncio.TimeoutError:
            logger.error(f"Таймаут закрытия {position.symbol} (10с), перевод в ERROR")
            position.status = PositionStatus.ERROR
            position._error_time = time.time()
            position._error_info = "close_timeout"
            if not position._retry_task_active:
                position._retry_task_active = True
                asyncio.create_task(self._retry_close_error_position(position))
        except Exception as e:
            logger.error(f"Ошибка закрытия {position.symbol}: {e}")

    async def _update_positions_internal(self, prices: Dict[str, float]) -> None:
        active = await self.get_all_active_positions_safe()
        trailing = await self.get_trailing_positions_safe()

        if not active and not trailing:
            return
        
        for position in active:
            if position.status == PositionStatus.CLOSED:
                continue
            symbol = position.symbol
            price = prices.get(symbol)
            if price is None:
                alt = cached_normalize_symbol(symbol, add_slash=False)
                price = prices.get(alt)
            if price is None:
                continue
            lock = await self._get_symbol_lock(symbol)
            async with lock:
                if position.id not in self.positions or self.positions[position.id].status == PositionStatus.CLOSED:
                    continue
                try:
                    await self._update_single_position(position, price)
                except Exception as e:
                    logger.error(f"Ошибка обновления позиции {symbol}: {e}", exc_info=True)

        for trail in trailing:
            if trail.closed_at is not None:
                continue
            symbol = cached_normalize_symbol(trail.symbol, add_slash=True)
            price = prices.get(symbol)
            if price is None:
                alt = cached_normalize_symbol(trail.symbol, add_slash=False)
                price = prices.get(alt)
            if price is None:
                continue
            lock = await self._get_symbol_lock(trail.symbol)
            async with lock:
                if trail.id not in self.trailing_positions or self.trailing_positions[trail.id].closed_at is not None:
                    continue
                try:
                    await self._update_trailing_position(trail, price)
                except Exception as e:
                    logger.error(f"Ошибка обновления трейлинга {trail.symbol}: {e}", exc_info=True)

    async def update_positions(self, prices: Dict[str, float]) -> None:
        async with GlobalLockManager.locked('risk', 'positions'):
            await self._update_positions_internal(prices)

    def _normalize_symbol(self, symbol: str) -> str:
        return cached_normalize_symbol(symbol, add_slash=True)

    async def _cleanup_closed_position(
        self,
        position: Position,
        current_price: float,
        reason: str,
        closed_volume: Optional[float] = None
    ) -> None:
        if position.status == PositionStatus.CLOSED:
            return

        await self._cancel_order_safe(position.stop_order_id, position.symbol, "stop_loss")
        await self._cancel_order_safe(position.tp1_order_id, position.symbol, "TP1")
        await self._cancel_order_safe(position.tp2_order_id, position.symbol, "TP2")
        position.stop_order_id = None
        position.tp1_order_id = None
        position.tp2_order_id = None

        if closed_volume is None:
            closed_volume = position.remaining_volume

        if closed_volume > 0 and not getattr(position, '_full_trade_recorded', False):
            is_neutral = getattr(position, '_neutral_close', False)
            position._neutral_close = False
            await self._record_trade_if_needed(
                position, current_price, closed_volume, full_realization=not is_neutral
            )

        trailing_to_close = []
        lock = await self._get_lock()
        async with lock:
            for tid, trail in list(self.trailing_positions.items()):
                if trail.parent_id == position.id and trail.closed_at is None:
                    if trail._retry_task and not trail._retry_task.done():
                        trail._retry_task.cancel()
                        try:
                            await trail._retry_task
                        except asyncio.CancelledError:
                            pass
                        trail._retry_task = None
                        trail._retry_active = False
                    trailing_to_close.append(trail)

        for trail in trailing_to_close:
            try:
                await self.force_close_trailing(trail, current_price)
            except Exception as e:
                logger.error(f"Не удалось закрыть трейлинг {trail.symbol}: {e}")
                if not trail._retry_active:
                    trail._retry_active = True
                    asyncio.create_task(self._retry_close_error_trailing(trail))

        lock = await self._get_lock()
        async with lock:
            remaining_trails = [
                t for t in self.trailing_positions.values()
                if t.parent_id == position.id and t.closed_at is None
            ]
            if not remaining_trails:
                position.status = PositionStatus.CLOSED
                position.remaining_volume = 0.0
                self._last_entry_price_for_symbol.pop(position.symbol, None)
                position._retry_task_active = False
                if position.id in self.positions:
                    del self.positions[position.id]
                logger.info(f"🔒 Позиция {position.symbol} полностью закрыта по {reason} | Цена: {current_price:.6f}")
            else:
                position.status = PositionStatus.TRAILING
                position.remaining_volume = 0.0
                position.volume = 0.0
                logger.info(f"🔒 Позиция {position.symbol} переведена в TRAILING (осталось {len(remaining_trails)} трейлингов)")

        await self._update_allocated_volume()
        if self.risk_manager:
            normal = await self.get_normal_positions_count()
            trailing = await self.get_trailing_positions_count()
            await self.risk_manager.update_position_counts(normal, trailing)

    def set_trade_tracker(self, tracker: SymbolTradeHistoryTracker):
        self.symbol_trade_tracker = tracker

    async def _with_position_lock(self, symbol: str, coro):
        lock = await self._get_symbol_lock(symbol)
        async with lock:
            return await coro

    def _is_top_asset(self, symbol: str) -> bool:
        return self.config.is_top_asset(symbol)

    def _get_trading_mode(self, symbol: str) -> str:
        return 'futures'

    def _calculate_stop_loss(self, entry: float, side: str, symbol: str) -> float:
        sl_percent = float(self.config.get_stop_loss(symbol))
        sl_percent = abs(sl_percent)
        if sl_percent <= 0:
            return entry
        if side == 'buy':
            return entry * (1 - sl_percent)
        return entry * (1 + sl_percent)

    def _calculate_tp1(self, entry: float, side: str, symbol: str) -> float:
        tp_percent = self.config.get_tp1(symbol)
        if side == 'buy':
            return entry * (1 + tp_percent)
        return entry * (1 - tp_percent)

    def _calculate_tp2(self, entry: float, side: str, symbol: str) -> float:
        tp_percent = self.config.get_tp2(symbol)
        if side == 'buy':
            return entry * (1 + tp_percent)
        return entry * (1 - tp_percent)

    def _get_breakeven_stop(self, symbol: str) -> float:
        return self.config.get_breakeven_stop(symbol)

    def _get_trailing_step(self, symbol: str) -> float:
        return self.config.get_trailing_step(symbol)

    async def _get_active_trailing_for_parent(self, parent_id: str) -> Optional['TrailingPosition']:
        # Без глобального лока: этот вызов происходит из _ensure_stop_order,
        # который удерживает symbol-лок. Глобал-лок создал бы порядок
        # symbol → positions, конфликтующий с update_positions
        # (positions → symbol). Итерация без await — атомарна.
        for trail in self.trailing_positions.values():
            if trail.parent_id == parent_id and trail.closed_at is None:
                return trail
        return None

    async def get_total_allocated_volume(self) -> float:
        lock = await self._get_lock()
        async with lock:
            total = 0.0
            for pos in self.positions.values():
                if pos.status not in (PositionStatus.CLOSED, PositionStatus.TRAILING):
                    total += pos.remaining_volume
            for trail in self.trailing_positions.values():
                if trail.closed_at is None:
                    total += trail.volume
            return total

    async def get_normal_positions_count(self) -> int:
        lock = await self._get_lock()
        async with lock:
            return len([p for p in self.positions.values()
                        if p.status not in (PositionStatus.CLOSED, PositionStatus.TRAILING)])

    async def get_trailing_positions_count(self) -> int:
        lock = await self._get_lock()
        async with lock:
            return len([t for t in self.trailing_positions.values()
                        if t.closed_at is None])

    async def get_positions_by_type(self) -> Dict[str, int]:
        normal = await self.get_normal_positions_count()
        trailing = await self.get_trailing_positions_count()
        return {
            'normal': normal,
            'trailing': trailing,
            'total': normal + trailing,
            'normal_limit': self.config.max_positions_total
        }

    async def get_positions_by_side(self, side: str) -> List[Position]:
        lock = await self._get_lock()
        async with lock:
            return [p for p in self.positions.values()
                    if p.side == side and p.status not in (PositionStatus.CLOSED, PositionStatus.TRAILING)]

    async def get_trailing_positions_by_side(self, side: str) -> List[TrailingPosition]:
        lock = await self._get_lock()
        async with lock:
            return [t for t in self.trailing_positions.values()
                    if t.closed_at is None and t.side == side]

    async def get_all_active_positions_safe(self) -> List[Position]:
        lock = await self._get_lock()
        async with lock:
            return [p for p in self.positions.values() if p.status not in (PositionStatus.CLOSED, PositionStatus.TRAILING)]

    async def get_trailing_positions_safe(self) -> List[TrailingPosition]:
        lock = await self._get_lock()
        async with lock:
            return [t for t in self.trailing_positions.values() if t.closed_at is None]

    async def _get_symbol_lock(self, symbol: str) -> ReentrantLock:
        return await GlobalLockManager.get_lock(f"symbol_{symbol}")

    def _get_move_percent_from_entry(self, position: Position, current_price: float) -> float:
        if position.side == 'buy':
            return (current_price - position.entry_price) / position.entry_price * 100
        else:
            return (position.entry_price - current_price) / position.entry_price * 100

    async def _apply_partial_close_with_be(
        self, position: Position, close_percent: float, current_price: float, reason: str,
        set_tp2: bool = True
    ) -> bool:
        close_volume = position.remaining_volume * close_percent / 100.0
        if close_volume <= 0:
            return False

        close_side = 'sell' if position.side == 'buy' else 'buy'

        actual_closed = await self._close_market_partial(
            position.symbol, close_side, close_volume, reduce_only=True, timeout=2
        )
        if actual_closed <= 0:
            logger.warning(f"⚠️ {position.symbol}: Не удалось закрыть {close_percent}% по {reason}")
            return False

        position.remaining_volume -= actual_closed
        await self._record_trade_if_needed(
            position, current_price, actual_closed, full_realization=False
        )

        be_percent = self._get_breakeven_stop(position.symbol)
        if position.side == 'buy':
            new_stop = position.entry_price * (1 + be_percent)
        else:
            new_stop = position.entry_price * (1 - be_percent)

        stop_side = 'sell' if position.side == 'buy' else 'buy'
        new_stop_order = None
        for attempt in range(3):
            try:
                new_stop_order = await asyncio.wait_for(
                    retry_async(
                        self.exchange.create_or_update_stop_loss,
                        symbol=position.symbol,
                        side=stop_side,
                        amount=position.remaining_volume,
                        stop_price=new_stop,
                        existing_order_id=position.stop_order_id,
                        max_attempts=3,
                        base_delay=0.5
                    ),
                    timeout=10.0
                )
                if new_stop_order:
                    position.stop_order_id = new_stop_order.id
                    position.stop_loss = new_stop
                    break
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.warning(f"Попытка {attempt+1}/3 обновления стопа для {position.symbol}: {e}")
                await asyncio.sleep(0.5 * (attempt + 1))
        if not new_stop_order:
            logger.error(f"❌ {position.symbol}: Не удалось обновить стоп после 3 попыток – закрываем остаток")
            await self._close_fast_close_remainder(position, current_price, "partial_close_be_failed")
            return False

        if set_tp2 and not position.tp2_order_id:
            tp2_price = self._calculate_tp2(position.entry_price, position.side, position.symbol)
            tp2_side = 'sell' if position.side == 'buy' else 'buy'
            tp2_volume = position.remaining_volume
            tp2_order = await self.exchange.create_take_profit_order(
                position.symbol, tp2_side, tp2_volume, tp2_price
            )
            if tp2_order:
                position.tp2_order_id = tp2_order.id

        if not position.tp1_hit:
            position.tp1_hit = True
            position.tp1_hit_time = time.time()
            position._tp1_hit_monotonic = time.monotonic()
            position.tp1_hit_price = current_price
        position.status = PositionStatus.PARTIAL_TP1

        logger.info(f"✅ {position.symbol}: {reason} – закрыто {close_percent}% ({actual_closed:.2f} USDT), "
                    f"остаток {position.remaining_volume:.2f} USDT переведён в безубыток ({new_stop:.6f})")
        return True

    async def _check_alt_tp1_tolerance(self, position: Position, current_price: float):
        if not self.config.alt_protection_enabled:
            return
        if position.alt_protection_applied or position.tp1_hit:
            return

        tp1_price = position.take_profit_1
        tolerance = self.config.alt_tp1_tolerance_pct
        if position.side == 'buy':
            in_zone = (tp1_price * (1 - tolerance) <= current_price <= tp1_price)
        else:
            in_zone = (tp1_price <= current_price <= tp1_price * (1 + tolerance))

        now = time.time()
        hysteresis = tolerance * 0.05
        if in_zone:
            if not position.alt_tp1_tolerance_triggered:
                if hasattr(position, '_alt_tp1_tolerance_cooldown') and now - position._alt_tp1_tolerance_cooldown < 30:
                    return
                position.alt_tp1_tolerance_triggered = True
                position.alt_tp1_tolerance_timestamp = now
                logger.debug(f"🔍 {position.symbol}: Механизм 3 активирован (допуск TP1)")
            elif now - position.alt_tp1_tolerance_timestamp >= self.config.alt_tp1_tolerance_timer_seconds:
                logger.info(f"🎯 {position.symbol}: Механизм 3 – допуск TP1 истёк, фиксация {self.config.alt_tp1_tolerance_close_pct}%")
                if position.tp1_order_id:
                    await self._cancel_order_safe(position.tp1_order_id, position.symbol, "TP1")
                    position.tp1_order_id = None
                success = await self._apply_partial_close_with_be(
                    position, self.config.alt_tp1_tolerance_close_pct, current_price,
                    "Механизм 3 (допуск TP1)", set_tp2=True
                )
                if success:
                    position.alt_protection_applied = True
        else:
            if position.alt_tp1_tolerance_triggered:
                lower_bound = tp1_price * (1 - tolerance - hysteresis) if position.side == 'buy' else tp1_price * (1 + tolerance + hysteresis)
                if (position.side == 'buy' and current_price < lower_bound) or (position.side == 'sell' and current_price > lower_bound):
                    position.alt_tp1_tolerance_triggered = False
                    position.alt_tp1_tolerance_timestamp = None
                    position._alt_tp1_tolerance_cooldown = now
                    logger.debug(f"🔄 {position.symbol}: Механизм 3 сброшен (выход из зоны допуска)")

    async def _check_alt_early_profit(self, position: Position, current_price: float):
        if not self.config.alt_protection_enabled:
            return
        if position.alt_protection_applied or position.tp1_hit:
            return

        if self._is_top_asset(position.symbol):
            threshold = self.config.alt_early_profit_pct_top
            timer_seconds = self.config.alt_early_profit_timer_seconds_top
            close_pct = self.config.alt_early_profit_close_pct_top
        else:
            threshold = self.config.alt_early_profit_pct
            timer_seconds = self.config.alt_early_profit_timer_seconds
            close_pct = self.config.alt_early_profit_close_pct

        move_pct = self._get_move_percent_from_entry(position, current_price)
        now = time.time()
        hysteresis = threshold * 0.05

        if move_pct >= threshold:
            if not position.alt_early_profit_triggered:
                if hasattr(position, '_alt_early_profit_cooldown') and now - position._alt_early_profit_cooldown < 30:
                    return
                position.alt_early_profit_triggered = True
                position.alt_early_profit_timestamp = now
                position.alt_early_profit_min_move_pct = move_pct
                logger.debug(f"🔍 {position.symbol}: Механизм 1 активирован ({move_pct:.2f}% >= {threshold*100:.2f}%)")
            else:
                if move_pct < position.alt_early_profit_min_move_pct:
                    position.alt_early_profit_min_move_pct = move_pct

                if position.alt_early_profit_min_move_pct < threshold - hysteresis:
                    logger.debug(f"🔄 {position.symbol}: Механизм 1 сброшен (минимум {position.alt_early_profit_min_move_pct:.2f}% < {threshold-hysteresis:.2f}%)")
                    position.alt_early_profit_triggered = False
                    position.alt_early_profit_timestamp = None
                    position.alt_early_profit_min_move_pct = None
                    position._alt_early_profit_cooldown = now
                    return

                elapsed = now - position.alt_early_profit_timestamp
                if elapsed >= timer_seconds:
                    tp1_price = position.take_profit_1
                    if (position.side == 'buy' and current_price < tp1_price) or \
                       (position.side == 'sell' and current_price > tp1_price):
                        logger.info(f"⏰ {position.symbol}: Механизм 1 – таймер {elapsed//60} мин, фиксация {close_pct}%")
                        if position.tp1_order_id:
                            await self._cancel_order_safe(position.tp1_order_id, position.symbol, "TP1")
                            position.tp1_order_id = None
                        success = await self._apply_partial_close_with_be(
                            position, close_pct, current_price,
                            "Механизм 1 (ранняя прибыль)", set_tp2=True
                        )
                        if success:
                            position.alt_protection_applied = True
        else:
            if position.alt_early_profit_triggered:
                if move_pct < threshold - hysteresis:
                    position.alt_early_profit_triggered = False
                    position.alt_early_profit_timestamp = None
                    position.alt_early_profit_min_move_pct = None
                    position._alt_early_profit_cooldown = now
                    logger.debug(f"🔄 {position.symbol}: Механизм 1 сброшен (падение ниже порога)")

    async def _close_with_limit_and_timeout(
        self,
        position: Position,
        current_price: float,
        reason: str,
        offset: float,
        timeout_seconds: int = 120
    ) -> None:
        if position._closing_in_progress:
            return
        position._closing_in_progress = True
        try:
            if position.id not in self.positions or self.positions[position.id].status == PositionStatus.CLOSED:
                return

            await self._cancel_order_safe(position.stop_order_id, position.symbol, "stop_loss")
            await self._cancel_order_safe(position.tp1_order_id, position.symbol, "TP1")
            await self._cancel_order_safe(position.tp2_order_id, position.symbol, "TP2")
            position.stop_order_id = None
            position.tp1_order_id = None
            position.tp2_order_id = None

            volume = position.remaining_volume
            close_side = 'sell' if position.side == 'buy' else 'buy'

            if close_side == 'sell':
                limit_price = current_price * (1 - offset)
            else:
                limit_price = current_price * (1 + offset)

            limit_price = self.exchange._round_to_tick(position.symbol, limit_price)

            logger.info(f"🔒 {position.symbol}: Выставляем лимитный ордер на закрытие {volume:.2f} USDT по цене {limit_price:.6f} (офсет {offset*100:.2f}%), ожидание {timeout_seconds} сек")

            limit_order = await self.exchange.create_limit_order(
                symbol=position.symbol,
                side=close_side,
                amount=volume,
                price=limit_price,
                timeout=timeout_seconds + 5,
                reduce_only=True
            )

            if limit_order is None:
                logger.warning(f"⚠️ {position.symbol}: Не удалось создать лимитный ордер, закрываем рыночным")
                actual_closed = await self._close_market_partial(
                    position.symbol, close_side, volume,
                    reduce_only=True, timeout=3
                )
                if actual_closed > 0:
                    position.remaining_volume -= actual_closed
                    if position.remaining_volume <= 0:
                        await self._cleanup_closed_position(position, current_price, reason, actual_closed)
                    else:
                        position.status = PositionStatus.ERROR
                        position._error_info = "limit_order_failed_market_close"
                        position._error_time = time.time()
                        if not position._retry_task_active:
                            position._retry_task_active = True
                            asyncio.create_task(self._retry_close_error_position(position))
                else:
                    position.status = PositionStatus.ERROR
                    position._error_info = "limit_order_failed_no_close"
                    position._error_time = time.time()
                    if not position._retry_task_active:
                        position._retry_task_active = True
                        asyncio.create_task(self._retry_close_error_position(position))
                return

            order_id = limit_order.id
            logger.info(f"📋 {position.symbol}: Лимитный ордер {order_id} создан, ждём исполнения")

            start_time = time.time()
            filled_total = 0.0
            filled_value = 0.0

            while time.time() - start_time < timeout_seconds:
                await asyncio.sleep(2)
                status = await self.exchange.get_order_status(order_id, position.symbol)
                if status is None:
                    continue

                filled = status.filled if status.filled else 0.0
                if filled > filled_total:
                    delta = filled - filled_total
                    exec_price = status.price if status.price else limit_price
                    filled_value += delta * exec_price
                    filled_total = filled
                    position.remaining_volume -= delta
                    logger.debug(
                        f"📊 {position.symbol}: Исполнено {filled:.2f} USDT из {volume}, "
                        f"остаток {position.remaining_volume:.2f}"
                    )

                if status.status == OrderStatus.CLOSED or filled >= volume * 0.999:
                    avg_price = (
                        filled_value / filled_total if filled_total > 0 else current_price
                    )
                    logger.info(
                        f"✅ {position.symbol}: Лимитный ордер полностью исполнен, "
                        f"закрыто {filled:.2f} USDT по средней {avg_price:.6f}"
                    )
                    await self._record_trade_if_needed(
                        position, avg_price, filled, full_realization=True
                    )
                    await self._cleanup_closed_position(position, avg_price, reason, filled)
                    return

                if status.status in (OrderStatus.CANCELED, OrderStatus.REJECTED):
                    logger.warning(
                        f"⚠️ {position.symbol}: Ордер {order_id} {status.status}, "
                        f"переходим к рыночному закрытию"
                    )
                    break

            remaining = position.remaining_volume
            if remaining > 0:
                logger.info(
                    f"⏰ {position.symbol}: Ожидание истекло, закрываем остаток "
                    f"{remaining:.2f} USDT рыночным ордером"
                )

                cancel_ok = False
                cancel_error: Optional[Exception] = None
                try:
                    cancel_ok = await self.exchange.cancel_order(order_id, position.symbol)
                except Exception as e:
                    cancel_error = e
                    logger.warning(
                        f"⚠️ {position.symbol}: ошибка отмены лимитного "
                        f"ордера {order_id}: {e}"
                    )

                if not cancel_ok:
                    # Проверяем, что реально произошло с ордером:
                    # 1) успел исполниться (CLOSED) — учитываем добор;
                    # 2) уже отменён/не найден (CANCELED или ошибка вида
                    #    "not found"/"already canceled") — считаем отмену успешной;
                    # 3) всё ещё активен/неизвестно — ERROR и retry.
                    status_after = None
                    try:
                        status_after = await self.exchange.get_order_status(
                            order_id, position.symbol
                        )
                    except Exception as e:
                        logger.error(
                            f"Не удалось проверить {order_id} после неудачной отмены: {e}"
                        )

                    error_msg = str(cancel_error).lower() if cancel_error else ""
                    cancel_already_done = (
                        "not found" in error_msg
                        or "already canceled" in error_msg
                        or "already cancelled" in error_msg
                        or "order does not exist" in error_msg
                    )

                    if status_after and status_after.status == OrderStatus.CLOSED:
                        extra_filled = max(
                            0.0, (status_after.filled or 0.0) - filled_total
                        )
                        if extra_filled > 0:
                            exec_price = status_after.price or current_price
                            position.remaining_volume = max(
                                0.0, position.remaining_volume - extra_filled
                            )
                            filled_total += extra_filled
                            filled_value += extra_filled * exec_price
                            logger.info(
                                f"✅ {position.symbol}: ордер {order_id} успел "
                                f"исполниться на {extra_filled:.2f} USDT"
                            )
                    elif (
                        (status_after and status_after.status == OrderStatus.CANCELED)
                        or cancel_already_done
                    ):
                        logger.info(
                            f"ℹ️ {position.symbol}: лимитный ордер {order_id} "
                            f"уже отменён/не существует — продолжаем закрытие остатка"
                        )
                    else:
                        logger.error(
                            f"❌ {position.symbol}: лимитный ордер {order_id} "
                            f"не отменён и не закрыт "
                            f"(status={getattr(status_after, 'status', None)}) "
                            f"— переводим в ERROR"
                        )
                        # Сохраняем ID, чтобы следующая попытка закрытия его тоже отменила.
                        if order_id and order_id not in position._orphan_order_ids:
                            position._orphan_order_ids.append(order_id)
                        position.status = PositionStatus.ERROR
                        position._error_info = f"limit_order_orphan_{order_id}"
                        position._error_time = time.time()
                        if not position._retry_task_active:
                            position._retry_task_active = True
                            asyncio.create_task(
                                self._retry_close_error_position(position)
                            )
                        return

                if position.remaining_volume <= 0:
                    avg_price = (
                        filled_value / filled_total if filled_total > 0 else current_price
                    )
                    await self._record_trade_if_needed(
                        position, avg_price, filled_total, full_realization=True
                    )
                    await self._cleanup_closed_position(
                        position, avg_price, reason, filled_total
                    )
                    return

                actual_market = await self._close_market_partial(
                    position.symbol, close_side, position.remaining_volume,
                    reduce_only=True, timeout=3
                )
                if actual_market > 0:
                    market_price = current_price
                    position.remaining_volume -= actual_market
                    total_volume = filled_total + actual_market
                    total_value = filled_value + actual_market * market_price
                    avg_price = (
                        total_value / total_volume if total_volume > 0 else current_price
                    )

                    if position.remaining_volume <= 0:
                        await self._record_trade_if_needed(
                            position, avg_price, total_volume, full_realization=True
                        )
                        await self._cleanup_closed_position(
                            position, avg_price, reason, total_volume
                        )
                    else:
                        position.status = PositionStatus.ERROR
                        position._error_info = "partial_close_after_timeout"
                        position._error_time = time.time()
                        if not position._retry_task_active:
                            position._retry_task_active = True
                            asyncio.create_task(self._retry_close_error_position(position))
                else:
                    position.status = PositionStatus.ERROR
                    position._error_info = "market_close_after_timeout_failed"
                    position._error_time = time.time()
                    if not position._retry_task_active:
                        position._retry_task_active = True
                        asyncio.create_task(self._retry_close_error_position(position))

        except Exception as e:
            logger.error(f"❌ Ошибка в _close_with_limit_and_timeout для {position.symbol}: {e}", exc_info=True)
            position.status = PositionStatus.ERROR
            position._error_info = f"close_with_limit_timeout_exception: {e}"
            position._error_time = time.time()
            if not position._retry_task_active:
                position._retry_task_active = True
                asyncio.create_task(self._retry_close_error_position(position))
        finally:
            if position.id in self.positions and position.status != PositionStatus.CLOSED:
                position._closing_in_progress = False

    async def _check_alt_post_tp1_stall(self, position: Position, current_price: float):
        if not self.config.alt_protection_enabled:
            return
        if position.alt_protection_applied or not position.tp1_hit or position.remaining_volume <= 0:
            return

        move_pct = self._get_move_percent_from_entry(position, current_price)
        threshold_high = self.config.alt_post_tp1_stall_pct
        threshold_low = self.config.alt_post_tp1_stall_lower_bound_pct
        timer_seconds = self.config.alt_post_tp1_stall_timer_seconds
        hysteresis = self.config.alt_post_tp1_stall_hysteresis
        now = time.time()

        if not position.alt_post_tp1_stall_triggered:
            if move_pct >= threshold_high:
                position.alt_post_tp1_stall_triggered = True
                position.alt_post_tp1_stall_timestamp = now
                position.alt_post_tp1_stall_min_move_pct = move_pct
                logger.debug(f"🔍 {position.symbol}: Механизм 2 активирован (движение {move_pct:.2f}% >= {threshold_high*100:.2f}%)")
            return

        tp2_reached = (position.side == 'buy' and current_price >= position.take_profit_2) or \
                      (position.side == 'sell' and current_price <= position.take_profit_2)
        if tp2_reached:
            position.alt_post_tp1_stall_triggered = False
            position.alt_post_tp1_stall_timestamp = None
            position.alt_protection_applied = True
            logger.debug(f"✅ {position.symbol}: Механизм 2 отключён (TP2 достигнут)")
            return

        if move_pct < threshold_low - hysteresis:
            logger.info(f"📉 {position.symbol}: Механизм 2 – движение упало ниже {threshold_low*100:.2f}% (факт {move_pct:.2f}%), закрываем остаток")
            if position.id in self.positions and position.status != PositionStatus.CLOSED:
                await self._close_with_limit_and_timeout(
                    position,
                    current_price,
                    "alt_post_tp1_stall_low_exit",
                    self.config.alt_post_tp1_stall_close_offset,
                    self.config.alt_post_tp1_stall_close_timeout_seconds
                )
            position.alt_post_tp1_stall_triggered = False
            position.alt_post_tp1_stall_timestamp = None
            position.alt_protection_applied = True
            return

        elapsed = now - position.alt_post_tp1_stall_timestamp
        if elapsed >= timer_seconds:
            logger.info(f"⏰ {position.symbol}: Механизм 2 – таймер {elapsed//60} мин истёк, закрываем остаток")
            if position.id in self.positions and position.status != PositionStatus.CLOSED:
                await self._close_with_limit_and_timeout(
                    position,
                    current_price,
                    "alt_post_tp1_stall_timeout",
                    self.config.alt_post_tp1_stall_close_offset,
                    self.config.alt_post_tp1_stall_close_timeout_seconds
                )
            position.alt_post_tp1_stall_triggered = False
            position.alt_post_tp1_stall_timestamp = None
            position.alt_protection_applied = True
            return

        if move_pct < position.alt_post_tp1_stall_min_move_pct:
            position.alt_post_tp1_stall_min_move_pct = move_pct

    async def _check_entry_zone_touches(self, position: Position, current_price: float):
        if not self.config.entry_zone_touch_enabled:
            return
        if position.status == PositionStatus.CLOSED:
            return
        if position._entry_zone_triggered:
            return
        if time.monotonic() - position._created_monotonic < self.config.entry_zone_touch_grace_seconds:
            return
        threshold_pct = self.config.get_entry_zone_touch_threshold(position.symbol)
        required = self.config.get_entry_zone_touch_count_required(position.symbol)
        hysteresis = threshold_pct * 0.1
        entry = position.entry_price
        if position.side == 'buy':
            if current_price >= entry * (1 + 3 * threshold_pct):
                if position._entry_zone_touch_timestamps_monotonic:
                    logger.info(
                        f"🔄 {position.symbol}: Entry Zone Touch сброшен — "
                        f"прорыв в профит >{(3 * threshold_pct) * 100:.3f}%"
                    )
                    position._entry_zone_touch_timestamps_monotonic.clear()
                    position.entry_zone_touch_timestamps.clear()
                    position.entry_zone_touch_count = 0
                    position.entry_zone_touch_active = False
                return
        else:
            if current_price <= entry * (1 - 3 * threshold_pct):
                if position._entry_zone_touch_timestamps_monotonic:
                    logger.info(
                        f"🔄 {position.symbol}: Entry Zone Touch сброшен — "
                        f"прорыв в профит >{(3 * threshold_pct) * 100:.3f}%"
                    )
                    position._entry_zone_touch_timestamps_monotonic.clear()
                    position.entry_zone_touch_timestamps.clear()
                    position.entry_zone_touch_count = 0
                    position.entry_zone_touch_active = False
                return

        if position.side == 'buy':
            upper_in = entry * (1 + threshold_pct)
            upper_out = entry * (1 + threshold_pct + hysteresis)
            if position.entry_zone_touch_active:
                is_in_zone = (entry <= current_price <= upper_out)
            else:
                is_in_zone = (entry <= current_price <= upper_in)
        else:
            lower_in = entry * (1 - threshold_pct)
            lower_out = entry * (1 - threshold_pct - hysteresis)
            if position.entry_zone_touch_active:
                is_in_zone = (lower_out <= current_price <= entry)
            else:
                is_in_zone = (lower_in <= current_price <= entry)

        now_mono = time.monotonic()
        now_wall = time.time()
        window_seconds = self.config.entry_zone_touch_window_hours * 3600

        cutoff = now_mono - window_seconds
        position._entry_zone_touch_timestamps_monotonic = [
            ts for ts in position._entry_zone_touch_timestamps_monotonic if ts > cutoff
        ]
        position.entry_zone_touch_timestamps = [
            ts for ts in position.entry_zone_touch_timestamps if now_wall - ts <= window_seconds
        ]
        position.entry_zone_touch_count = len(position._entry_zone_touch_timestamps_monotonic)

        min_interval = self.config.entry_zone_touch_min_interval_seconds

        if is_in_zone:
            if not position.entry_zone_touch_active:
                last_ts = position._entry_zone_touch_timestamps_monotonic[-1] \
                    if position._entry_zone_touch_timestamps_monotonic else -10**9
                position.entry_zone_touch_active = True
                if now_mono - last_ts >= min_interval:
                    position.entry_zone_last_touch_time = now_wall
                    position._entry_zone_last_touch_monotonic = now_mono
                    position.entry_zone_touch_timestamps.append(now_wall)
                    position._entry_zone_touch_timestamps_monotonic.append(now_mono)
                    position.entry_zone_touch_count = len(position._entry_zone_touch_timestamps_monotonic)
                    if position.side == 'buy':
                        zone_desc = f"[{entry:.6f}, {entry * (1 + threshold_pct):.6f}]"
                    else:
                        zone_desc = f"[{entry * (1 - threshold_pct):.6f}, {entry:.6f}]"
                    logger.debug(
                        f"🔄 {position.symbol}: КАСАНИЕ #{position.entry_zone_touch_count} "
                        f"зоны входа {zone_desc} (цена: {current_price:.6f})"
                    )
                else:
                    logger.debug(
                        f"⏭️ {position.symbol}: касание проигнорировано "
                        f"(с прошлого {now_mono - last_ts:.1f}с < {min_interval}с)"
                    )
        else:
            if position.entry_zone_touch_active:
                position.entry_zone_touch_active = False
                logger.debug(f"📤 {position.symbol}: Выход из зоны входа")

        touch_count = position.entry_zone_touch_count
        recent_touch = (
            bool(position._entry_zone_touch_timestamps_monotonic) and
            now_mono - position._entry_zone_touch_timestamps_monotonic[-1] <= 60.0
        )

        if touch_count >= required and (is_in_zone or recent_touch):
            oldest = min(position._entry_zone_touch_timestamps_monotonic)
            newest = max(position._entry_zone_touch_timestamps_monotonic)
            span_minutes = (newest - oldest) / 60
            logger.warning(
                f"{ConsoleColors.YELLOW}⚠️ {position.symbol}: "
                f"МЕХАНИЗМ {touch_count} КАСАНИЙ АКТИВИРОВАН!{ConsoleColors.RESET}"
            )
            logger.info(
                f"   Касаний: {touch_count} за {span_minutes:.1f} мин "
                f"(окно: {window_seconds // 60:.0f} мин, порог: {required})"
            )
            logger.info(f"   Цена болтается в зоне входа — закрываем ПОЛНУЮ позицию!")

            position._entry_zone_touch_timestamps_monotonic.clear()
            position.entry_zone_touch_timestamps.clear()
            position.entry_zone_touch_count = 0
            position.entry_zone_touch_active = False

            position._entry_zone_triggered = True
            position._neutral_close = True
            await self._close_position(
                position, current_price, f"{required}_touches_entry_zone"
            )

    async def try_open_position(self, symbol: str, side: str, volume: float, use_limit: bool = True,
                                score: float = None, trust: float = None, is_degraded: bool = False) -> Tuple[bool, Optional[Position], str]:
        async with GlobalLockManager.locked('risk', 'positions', 'trades', 'signals', 'capital'):
            lock = await self._get_symbol_lock(symbol)
            async with lock:
                return await self._open_position_internal(symbol, side, volume, use_limit,
                                                          score=score, trust=trust, is_degraded=is_degraded)

    async def _open_position_internal(self, symbol: str, side: str, volume: float, use_limit: bool = True,
                                      score: float = None, trust: float = None, is_degraded: bool = False) -> Tuple[bool, Optional[Position], str]:
        if score is not None:
            can_open, reason = await self.risk_manager.check_signal_quality(score, trust, is_degraded)
            if not can_open:
                return False, None, reason

        if volume <= 0:
            return False, None, "Объём позиции должен быть положительным"

        normal_positions = await self.get_normal_positions_count()
        if normal_positions >= self.config.max_positions_total:
            return False, None, f"Лимит обычных позиций: {self.config.max_positions_total}"

        same_side = len(await self.get_positions_by_side(side))
        if same_side >= self.config.max_positions_same_side:
            return False, None, f"Лимит {self.config.max_positions_same_side} позиций в сторону {side}"

        normal_positions = await self.get_normal_positions_count()
        trailing_positions = await self.get_trailing_positions_count()
        can_open, limit_msg = await self.risk_manager.check_trade_limits(
            symbol=symbol,
            side=side,
            current_normal_positions=normal_positions,
            current_trailing_positions=trailing_positions,
            same_side_positions=same_side,
            new_position_volume=volume,
            new_is_trailing=False
        )
        if not can_open:
            return False, None, limit_msg

        if self.symbol_trade_tracker:
            can_open, msg, vol_mult = await self.symbol_trade_tracker.can_open_new_trade(symbol)
            if not can_open:
                return False, None, msg

        if self.risk_manager:
            can_trade, msg = await self.risk_manager.can_trade()
            if not can_trade:
                return False, None, msg

        if volume <= 0:
            return False, None, "Объём позиции должен быть положительным"

        active = [p for p in self.positions.values()
                 if p.symbol == symbol and p.status != PositionStatus.CLOSED]
        trailing = [t for t in self.trailing_positions.values()
                   if t.closed_at is None and t.symbol == symbol]
        if active or trailing:
            return False, None, f"Позиция по {symbol} уже активна"

        try:
            ticker = await self.exchange.get_ticker(symbol)
            if ticker is None:
                return False, None, f"Не удалось получить тикер для {symbol}"
            market_price = ticker.get('last')
            if market_price is None or market_price <= 0:
                return False, None, f"Некорректная цена {market_price} для {symbol}"

            # Учитываем временное окно для защиты от резкого изменения цены
            now_ts = time.time()
            prev = self._last_entry_price_for_symbol.get(symbol)
            if prev is not None:
                prev_price, prev_ts = prev
                if (now_ts - prev_ts) < self._entry_price_guard_window and prev_price > 0:
                    change = abs(market_price - prev_price) / prev_price
                    if change > 0.01:
                        return False, None, (
                            f"Цена изменилась более чем на 1% за "
                            f"{now_ts - prev_ts:.0f}с "
                            f"(было {prev_price}, сейчас {market_price})"
                        )
            self._last_entry_price_for_symbol[symbol] = (market_price, now_ts)

            active = [p for p in self.positions.values()
                     if p.symbol == symbol and p.status != PositionStatus.CLOSED]
            trailing = [t for t in self.trailing_positions.values()
                       if t.closed_at is None and t.symbol == symbol]
            if active or trailing:
                return False, None, f"Позиция по {symbol} открыта между проверками"

            mode = self._get_trading_mode(symbol)
            entry_price = market_price
            order = None

            if use_limit:
                if side == 'buy':
                    limit_price = market_price * (1 - self.limit_order_offset)
                else:
                    limit_price = market_price * (1 + self.limit_order_offset)
                order = await self.exchange.create_limit_order(
                    symbol, side, volume, limit_price, self.limit_order_wait_seconds
                )
                if order is None:
                    return False, None, "Не удалось создать лимитный ордер"
                if order.status == OrderStatus.CLOSED:
                    actual_volume = order.filled if order.filled > 0 else order.amount
                else:
                    # Безопасная обработка частичного исполнения лимитного входа
                    if order.filled > 0:
                        actual_volume = order.filled
                        logger.info(
                            f"Лимитный ордер для {symbol} исполнен частично: "
                            f"{actual_volume} USDT"
                        )

                        cancel_ok = False
                        if order.id:
                            cancel_ok = await self._cancel_order_safe(
                                order.id, symbol, "limit_entry"
                            )

                        if not cancel_ok:
                            try:
                                await self.exchange.cancel_all_orders(symbol)
                            except Exception as e:
                                logger.error(
                                    f"cancel_all_orders для {symbol} не удался: {e}"
                                )

                            still_open = False
                            try:
                                left = await self.exchange.fetch_open_orders(symbol)
                                still_open = any(
                                    o.get('id') == order.id for o in left
                                )
                            except Exception as e:
                                logger.error(
                                    f"Не удалось проверить открытые ордера "
                                    f"для {symbol}: {e}"
                                )
                                still_open = True

                            if still_open:
                                logger.error(
                                    f"❌ {symbol}: остаток лимитного ордера "
                                    f"не отменён, откатываем исполненный объём "
                                    f"{actual_volume:.2f} USDT и блокируем символ"
                                )
                                close_side = 'sell' if side == 'buy' else 'buy'
                                rolled_back = await self._close_volume_universal(
                                    symbol, close_side, actual_volume,
                                    position=None, reduce_only=True,
                                    max_attempts=3, timeout=2
                                )
                                if rolled_back < actual_volume * 0.99:
                                    logger.critical(
                                        f"🚨 {symbol}: не удалось откатить "
                                        f"{actual_volume:.2f} USDT "
                                        f"(закрыто {rolled_back:.2f})"
                                    )
                                    temp_pos = Position(
                                        id=f"error_{symbol}_{int(time.time())}",
                                        symbol=symbol,
                                        side=side,
                                        entry_price=order.price or 0.0,
                                        volume=actual_volume,
                                        remaining_volume=actual_volume - rolled_back,
                                        stop_loss=0.0,
                                        take_profit_1=0.0,
                                        take_profit_2=0.0,
                                        status=PositionStatus.FATAL_ERROR,
                                        created_at=time.time(),
                                    )
                                    temp_pos._error_info = "limit_entry_cancel_failed_unrolled"
                                    temp_pos._error_time = time.time()
                                    lock = await self._get_lock()
                                    async with lock:
                                        self.positions[temp_pos.id] = temp_pos
                                if self.risk_manager:
                                    self.risk_manager.symbol_cooldown[symbol] = (
                                        time.time() + 3600
                                    )
                                return False, None, "limit_entry_remainder_unclosed"
                    else:
                        if order.id:
                            await self._cancel_order_safe(order.id, symbol, "limit_entry")
                        return False, None, "Лимитный ордер не исполнился"
            else:
                try:
                    order = await self._safe_market_order(symbol, side, volume, reduce_only=False, timeout=2)
                    if order is None:
                        raise Exception("Рыночный ордер не создан")
                except Exception as e:
                    return False, None, str(e)
                if order.status != OrderStatus.CLOSED:
                    return False, None, "Не удалось открыть рыночный ордер"
                actual_volume = order.filled if order.filled > 0 else order.amount
            if actual_volume <= 0:
                return False, None, "Фактический объём равен 0"
            entry_price = order.price or ticker['last']

            active = [p for p in self.positions.values()
                     if p.symbol == symbol and p.status != PositionStatus.CLOSED]
            trailing = [t for t in self.trailing_positions.values()
                       if t.closed_at is None and t.symbol == symbol]
            if active or trailing:
                if order:
                    try:
                        close_side = 'sell' if side == 'buy' else 'buy'
                        await self._safe_market_order(symbol, close_side, actual_volume, reduce_only=True, timeout=2)
                    except Exception as e:
                        logger.error(f"Не удалось закрыть конфликтную позицию {symbol}: {e}")
                return False, None, "Конкуренция: позиция открыта после исполнения"

            if self.risk_manager:
                capital = await self.risk_manager.get_current_capital()
                max_volume = capital * self.config.max_total_percent
                total_allocated = await self.get_total_allocated_volume()
                if total_allocated + actual_volume > max_volume:
                    try:
                        close_side = 'sell' if side == 'buy' else 'buy'
                        await self._safe_market_order(symbol, close_side, actual_volume, reduce_only=True, timeout=2)
                    except:
                        pass
                    return False, None, "Превышение лимита капитала (повторная проверка)"

            # ---- БЛОК ТРАНЗАКЦИОННОГО ОТКРЫТИЯ ----
            position = Position(
                id=f"{symbol}_{side}_{int(time.time())}_{uuid.uuid4().hex[:8]}",
                symbol=symbol,
                side=side,
                entry_price=entry_price,
                volume=actual_volume,
                remaining_volume=actual_volume,
                stop_loss=self._calculate_stop_loss(entry_price, side, symbol),
                take_profit_1=self._calculate_tp1(entry_price, side, symbol),
                take_profit_2=self._calculate_tp2(entry_price, side, symbol),
                position_type='normal',
                weakness_exited_zone=False,
                weakness_return_timer_started=None,
                weakness_check_started=None,
                weakness_activation_price=None,
                max_holding_time_seconds=(
                    self.config.get_max_holding_time_seconds()
                    if self.config.max_holding_time_enabled
                    else float('inf')
                ),
                entry_zone_touch_count=0,
                entry_zone_touch_timestamps=[],
                entry_zone_last_touch_time=None,
                entry_zone_touch_active=False,
                _created_monotonic=time.monotonic(),
            )
            position.created_at = time.time()

            stop_side = 'sell' if side == 'buy' else 'buy'

            trades_recorded = False
            position_inserted = False
            stop_order = None
            tp1_order = None

            try:
                stop_order = await retry_async(
                    self.exchange.create_stop_loss_order,
                    symbol, stop_side, actual_volume, position.stop_loss,
                    max_attempts=5, base_delay=1.0
                )
                if not stop_order:
                    raise Exception("Не удалось создать стоп-ордер")

                tp1_volume = actual_volume * self.config.tp1_close_ratio
                tp1_order = await retry_async(
                    self.exchange.create_take_profit_order,
                    symbol, stop_side, tp1_volume, position.take_profit_1,
                    max_attempts=5, base_delay=1.0
                )
                if not tp1_order:
                    raise Exception("Не удалось создать TP1")

                position.stop_order_id = stop_order.id
                position.tp1_order_id = tp1_order.id

                await self.risk_manager.record_trade(symbol, side.upper())
                trades_recorded = True
                if self.symbol_trade_tracker:
                    await self.symbol_trade_tracker.record_trade_opened(symbol)

                lock = await self._get_lock()
                async with lock:
                    self.positions[position.id] = position
                position_inserted = True

                await self._update_allocated_volume()

                return True, position, "OK"

            except Exception as e:
                logger.error(f"Ошибка открытия {symbol}: {e}. Откат...")

                if position_inserted:
                    lock = await self._get_lock()
                    async with lock:
                        self.positions.pop(position.id, None)

                if trades_recorded:
                    try:
                        await self.risk_manager.record_trade_exit(
                            symbol, side.upper(), exited_with_loss=False
                        )
                    except Exception as re:
                        logger.error(f"Не удалось откатить trade-записи: {re}")

                if stop_order:
                    await self._cancel_order_safe(stop_order.id, symbol, "stop_loss")
                if tp1_order:
                    await self._cancel_order_safe(tp1_order.id, symbol, "TP1")

                close_side = 'sell' if side == 'buy' else 'buy'
                closed = await self._close_volume_universal(
                    symbol, close_side, actual_volume,
                    position=None, reduce_only=True, max_attempts=3, timeout=2
                )
                if closed < actual_volume * 0.99:
                    temp_pos = Position(
                        id=f"error_{symbol}_{int(time.time())}",
                        symbol=symbol,
                        side=side,
                        entry_price=entry_price,
                        volume=actual_volume,
                        remaining_volume=actual_volume - closed,
                        stop_loss=0,
                        take_profit_1=0,
                        take_profit_2=0,
                        status=PositionStatus.ERROR,
                        created_at=time.time(),
                    )
                    temp_pos._error_info = "transaction_rollback_failed"
                    temp_pos._error_time = time.time()
                    lock = await self._get_lock()
                    async with lock:
                        self.positions[temp_pos.id] = temp_pos
                    if not temp_pos._retry_task_active:
                        temp_pos._retry_task_active = True
                        asyncio.create_task(self._retry_close_error_position(temp_pos))
                    return False, None, "Откат неполный, ERROR-позиция"

                return False, None, f"Откат выполнен: {e}"

        except Exception as e:
            logger.error(f"Ошибка открытия позиции {symbol}: {e}")
            return False, None, str(e)

    async def open_position(self, symbol: str, side: str, volume: float, use_limit: bool = True,
                            score: float = None, trust: float = None, is_degraded: bool = False,
                            locks_held: bool = False) -> Tuple[bool, Optional[Position], str]:
        if locks_held:
            return await self._open_position_internal(symbol, side, volume, use_limit,
                                                      score=score, trust=trust, is_degraded=is_degraded)
        else:
            lock = await self._get_symbol_lock(symbol)
            async with lock:
                async with GlobalLockManager.locked('risk', 'positions', 'trades', 'signals', 'capital'):
                    return await self._open_position_internal(symbol, side, volume, use_limit,
                                                              score=score, trust=trust, is_degraded=is_degraded)

    async def _cancel_order_safe(self, order_id: Optional[str], symbol: str, order_type: str) -> bool:
        if not order_id:
            return True

        last_error = None
        for attempt in range(3):
            try:
                await asyncio.wait_for(
                    self.exchange.cancel_order(order_id, symbol),
                    timeout=10.0
                )
                logger.debug(f"✅ {symbol}: {order_type} ордер {order_id} отменён")
                return True
            except Exception as e:
                error_msg = str(e).lower()
                if 'not found' in error_msg or 'already canceled' in error_msg:
                    logger.debug(f"ℹ️ {symbol}: {order_type} ордер {order_id} уже отменён или не найден")
                    return True
                last_error = e
                if attempt < 2:
                    logger.warning(f"⚠️ Попытка {attempt + 1}/3 отмены {order_type} ордера {order_id}: {e}")
                    await asyncio.sleep(0.5 * (attempt + 1))

        logger.error(f"❌ {symbol}: НЕ УДАЛОСЬ ОТМЕНИТЬ {order_type} ордер {order_id} после 3 попыток: {last_error}")
        return False

    async def _force_cancel_orders(self, symbol: str, order_ids: List[Optional[str]], max_retries: int = 5) -> bool:
        failed = []
        for order_id in order_ids:
            if not order_id:
                continue
            success = False
            for attempt in range(max_retries):
                try:
                    result = await self.exchange.cancel_order(order_id, symbol)
                    if result:
                        success = True
                        break
                except Exception as e:
                    if 'not found' in str(e).lower() or 'already canceled' in str(e).lower():
                        success = True
                        break
                    logger.warning(f"Попытка {attempt+1}/{max_retries} отмены ордера {order_id} для {symbol}: {e}")
                    await asyncio.sleep(0.5 * (attempt + 1))
            if not success:
                failed.append(order_id)
        if failed:
            logger.error(f"❌ Не удалось отменить ордера {failed} для {symbol} после {max_retries} попыток")
            return False
        return True

    async def _activate_fast_close(self, position: Position, current_price: float, asset_config: Dict, from_tp1: bool = False):
        if position.fast_close_phase > 0:
            return

        position.status = PositionStatus.FAST_CLOSE_PHASE1
        position.start_phase(1)
        position.fast_close_phase_start_price = current_price

        tp1_cancelled = await self._force_cancel_orders(position.symbol, [position.tp1_order_id], max_retries=10)
        tp2_cancelled = await self._force_cancel_orders(position.symbol, [position.tp2_order_id], max_retries=10)

        if not tp1_cancelled or not tp2_cancelled:
            logger.error(f"⚠️ FAST CLOSE {position.symbol}: Не удалось отменить TP ордера после перехода в Fast Close! Закрываем позицию.")
            await self._close_position(position, current_price, "fast_close_cancel_failed")
            return

        position.tp1_order_id = None
        position.tp2_order_id = None

        move_from_entry = self._fast_close_manager.calculate_move_percent(
            position.entry_price, current_price, position.side
        )

        if from_tp1:
            move_from_tp1 = self._fast_close_manager.calculate_move_from_point(
                position.tp1_hit_price, current_price, position.side
            )
            logger.info(f"⚡ FAST CLOSE {position.symbol}: Активация ФАЗЫ 1 из PARTIAL_TP1! Движение от TP1: {move_from_tp1:.2f}%")
        else:
            logger.info(f"⚡ FAST CLOSE {position.symbol}: Активация ФАЗЫ 1! Движение от входа: {move_from_entry:.2f}%")

    async def _sync_volume_for_position(self, position: Position) -> None:
        if position is None or position.status in (PositionStatus.CLOSED, PositionStatus.TRAILING):
            return
        try:
            real_positions = await self.exchange.get_positions(position.symbol)
            for p in real_positions:
                if p['symbol'] == position.symbol and p['side'] == position.side:
                    real_volume = self.exchange.contracts_to_usdt(
                        position.symbol, float(p['contracts']), float(p['mark_price'])
                    )
                    if abs(position.remaining_volume - real_volume) > 0.01:
                        logger.info(f"Корректировка объёма {position.symbol}: {position.remaining_volume:.2f} -> {real_volume:.2f} USDT")
                        position.remaining_volume = real_volume
                    break
        except Exception as e:
            logger.error(f"Ошибка синхронизации объёма для {position.symbol}: {e}")

    async def _health_check_positions(self):
        now = time.time()
        if now - self._last_trail_sync > 30:
            await self._sync_trailing_with_exchange()

        if now - self._last_full_sync_time > self._full_sync_interval:
            await self._sync_normal_positions_with_exchange()
            self._last_full_sync_time = now

        try:
            positions = await self.get_all_active_positions_safe()
            for pos in positions:
                if pos.status == PositionStatus.CLOSED:
                    continue
                # Позиции, ожидающие retry-записи после стоп-филла,
                # не трогаем.
                if pos._closing_in_progress:
                    continue
                if pos.status == PositionStatus.FATAL_ERROR:
                    pos._fatal_retry_count += 1
                    if pos._fatal_retry_count > 5:
                        logger.critical(f"🚨 Позиция {pos.symbol} не закрывается после 5 попыток в FATAL_ERROR, УДАЛЯЕМ из словаря (требуется ручное вмешательство)")
                        lock = await self._get_lock()
                        async with lock:
                            if pos.id in self.positions:
                                del self.positions[pos.id]
                        for tid, trail in list(self.trailing_positions.items()):
                            if trail.parent_id == pos.id:
                                del self.trailing_positions[tid]
                        continue
                    ticker = await self.exchange.get_ticker(pos.symbol)
                    await self._close_position_immediate(pos, ticker['last'])
                    continue

                await self._sync_volume_for_position(pos)

                lock = await self._get_symbol_lock(pos.symbol)
                async with lock:
                    try:
                        await self._ensure_stop_order(pos)
                    except Exception as e:
                        logger.error(f"Health check: ошибка восстановления стопа для {pos.symbol}: {e}")
                    try:
                        await self._ensure_tp_orders(pos)
                    except Exception as e:
                        logger.error(f"Health check: ошибка восстановления TP для {pos.symbol}: {e}")

            trailing = await self.get_trailing_positions_safe()
            for trail in trailing:
                if trail.closed_at is not None:
                    continue
                # Без symbol-лока: _ensure_trailing_stop_order внутри
                # вызывает recreate_trailing_stop / finalize_trailing_on_stop_fill,
                # которые берут глобальный 'positions'. Это дало бы порядок
                # symbol → positions, конфликтующий с update_positions
                # (positions → symbol). Небольшая гонка с _update_trailing_position
                # допустима: create_or_update_stop_loss идемпотентен.
                try:
                    await self._ensure_trailing_stop_order(trail)
                except Exception as e:
                    logger.error(f"Health check: ошибка восстановления стопа трейлинга {trail.symbol}: {e}")
        except Exception as e:
            logger.error(f"Ошибка в health check: {e}", exc_info=True)

    # ==================== finalize_trailing_on_stop_fill и force_close_trailing ====================

    async def finalize_trailing_on_stop_fill(
        self,
        trail: TrailingPosition,
        exec_price: float,
        filled_volume: Optional[float] = None,
    ) -> None:
        """Стоп исполнился на бирже. Учёт + снятие с трекинга. Без вызовов биржи
        на закрытие (позиция уже закрыта стопом)."""
        if getattr(trail, '_trade_recorded', False) and trail.volume <= 0:
            return

        volume_to_record = (
            filled_volume if filled_volume is not None else trail.volume
        )
        volume_to_record = min(max(0.0, volume_to_record), trail.volume)
        if volume_to_record <= 0:
            return

        dust_threshold = max(0.01, trail.volume * 0.001)
        if filled_volume is not None and (trail.volume - volume_to_record) > dust_threshold:
            try:
                await self._record_trade_for_trailing(trail, exec_price, volume_to_record)
            except Exception as e:
                logger.error(f"Ошибка записи частичной сделки трейлинга {trail.symbol}: {e}")

            trail.volume -= volume_to_record
            logger.warning(
                f"⚠️ Трейлинг {trail.symbol}: стоп исполнился ЧАСТИЧНО "
                f"({volume_to_record:.2f} USDT), остаток {trail.volume:.2f} USDT "
                f"— переводим в retry"
            )
            if not trail._retry_active:
                trail._retry_active = True
                task = asyncio.create_task(self._retry_close_error_trailing(trail))
                self._background_tasks.append(task)
                task.add_done_callback(
                    lambda t: self._background_tasks.remove(t)
                    if t in self._background_tasks else None
                )
            return

        try:
            await self._record_trade_for_trailing(trail, exec_price, volume_to_record)
            trail._trade_recorded = True
        except Exception as e:
            logger.error(f"Ошибка записи сделки трейлинга {trail.symbol}: {e}")
            return

        lock = await self._get_lock()
        async with lock:
            self.trailing_positions.pop(trail.id, None)
            trail.closed_at = time.time()
            trail.volume = 0.0
            parent = self.positions.get(trail.parent_id)
            if parent:
                remaining = [
                    t for t in self.trailing_positions.values()
                    if t.parent_id == trail.parent_id and t.closed_at is None
                ]
                if not remaining:
                    self.positions.pop(trail.parent_id, None)

        await self._update_allocated_volume()
        if self.risk_manager:
            normal = await self.get_normal_positions_count()
            trailing = await self.get_trailing_positions_count()
            await self.risk_manager.update_position_counts(normal, trailing)

        logger.info(
            f"✅ Трейлинг {trail.symbol} финализирован @ {exec_price:.6f} "
            f"({volume_to_record:.2f} USDT)"
        )

    async def force_close_trailing(
        self, trail: TrailingPosition, current_price: float
    ) -> None:
        """Мы сами инициируем закрытие (max holding, shutdown, cleanup, retry).
        Один market-order, без цикла."""
        if trail.volume <= 0:
            return
        if trail.is_closing:
            return

        trail.is_closing = True
        try:
            if trail.trailing_order_id:
                await self._cancel_order_safe(
                    trail.trailing_order_id, trail.symbol, "trailing_stop"
                )
                trail.trailing_order_id = None

            close_side = 'sell' if trail.side == 'buy' else 'buy'
            volume_to_close = trail.volume

            actual = await self._close_market_partial(
                trail.symbol, close_side, volume_to_close,
                reduce_only=True, timeout=3
            )

            if actual <= 0:
                logger.error(f"❌ Не удалось закрыть трейлинг {trail.symbol}")
                if not trail._retry_active:
                    trail._retry_active = True
                    task = asyncio.create_task(self._retry_close_error_trailing(trail))
                    self._background_tasks.append(task)
                    task.add_done_callback(
                        lambda t: self._background_tasks.remove(t)
                        if t in self._background_tasks else None
                    )
                return

            try:
                await self._record_trade_for_trailing(trail, current_price, actual)
            except Exception as e:
                logger.error(f"Ошибка записи сделки трейлинга {trail.symbol}: {e}")

            trail.volume -= actual
            dust_threshold = max(0.01, volume_to_close * 0.001)

            if trail.volume > dust_threshold:
                logger.warning(
                    f"⚠️ Трейлинг {trail.symbol}: частичное закрытие "
                    f"{actual:.2f}/{volume_to_close:.2f}, остаток {trail.volume:.2f} "
                    f"— переводим в retry"
                )
                if not trail._retry_active:
                    trail._retry_active = True
                    task = asyncio.create_task(self._retry_close_error_trailing(trail))
                    self._background_tasks.append(task)
                    task.add_done_callback(
                        lambda t: self._background_tasks.remove(t)
                        if t in self._background_tasks else None
                    )
                return

            trail.volume = 0.0
            trail._trade_recorded = True

            lock = await self._get_lock()
            async with lock:
                trail.closed_at = time.time()
                self.trailing_positions.pop(trail.id, None)
                parent = self.positions.get(trail.parent_id)
                if parent:
                    remaining = [
                        t for t in self.trailing_positions.values()
                        if t.parent_id == trail.parent_id and t.closed_at is None
                    ]
                    if not remaining:
                        self.positions.pop(trail.parent_id, None)

            await self._update_allocated_volume()
            if self.risk_manager:
                normal = await self.get_normal_positions_count()
                trailing = await self.get_trailing_positions_count()
                await self.risk_manager.update_position_counts(normal, trailing)

            logger.info(
                f"🔒 Трейлинг {trail.symbol} закрыт @ {current_price:.6f} "
                f"({actual:.2f} USDT)"
            )
        finally:
            trail.is_closing = False


    async def _sync_trailing_with_exchange(self):
        try:
            real_positions = await self.exchange.get_positions()
            if not real_positions:
                return
            real_symbols = {
                pos['symbol'] for pos in real_positions
                if float(pos.get('contracts', 0)) > 0
            }
        except Exception as e:
            logger.error(f"Ошибка получения позиций: {e}")
            return

        orphaned_trails: List[TrailingPosition] = []

        # --- Phase A: обнаружение осиротевших трейлингов (без I/O) ---
        lock = await self._get_lock()
        async with lock:
            for trail_id, trail in list(self.trailing_positions.items()):
                if trail.closed_at is not None:
                    continue
                if trail.symbol not in real_symbols:
                    orphaned_trails.append(trail)
                    trail.closed_at = time.time()
                    self.trailing_positions.pop(trail_id, None)
                    parent = self.positions.get(trail.parent_id)
                    if parent and parent.status == PositionStatus.TRAILING:
                        parent._retry_task_active = False
                        remaining = [
                            t for t in self.trailing_positions.values()
                            if t.parent_id == trail.parent_id and t.closed_at is None
                        ]
                        if not remaining:
                            self.positions.pop(trail.parent_id, None)

        # --- Phase B: I/O по каждому трейлингу БЕЗ глобального лока ---
        # Гонка с update_positions возможна, но она приводит лишь к
        # возможному дублирующему вызову recreate_trailing_stop, а
        # create_or_update_stop_loss идемпотентен (отменяет старые стопы
        # перед созданием нового).
        snapshot = await self.get_trailing_positions_safe()
        for trail in snapshot:
            if trail.closed_at is not None or trail.symbol not in real_symbols:
                continue
            if trail.id not in self.trailing_positions:
                continue

            try:
                real_pos = next(
                    (p for p in real_positions
                     if p['symbol'] == trail.symbol and
                     ((p['side'] == 'long' and trail.side == 'buy') or
                      (p['side'] == 'short' and trail.side == 'sell'))),
                    None
                )
                if real_pos:
                    real_volume = self.exchange.contracts_to_usdt(
                        trail.symbol, float(real_pos['contracts']),
                        float(real_pos.get('mark_price', 0))
                    )
                    if abs(trail.volume - real_volume) > 0.01:
                        trail.volume = real_volume
            except Exception as e:
                logger.error(f"Ошибка sync объёма {trail.symbol}: {e}")

            if trail.trailing_order_id:
                try:
                    order = await asyncio.wait_for(
                        self.exchange.get_order_status(
                            trail.trailing_order_id, trail.symbol
                        ),
                        timeout=10.0
                    )
                except Exception as e:
                    logger.warning(
                        f"Не удалось получить статус трейлинг-стопа "
                        f"{trail.symbol}: {e}"
                    )
                    order = None

                if order is None:
                    await self.recreate_trailing_stop(trail)
                elif order.status == OrderStatus.CLOSED:
                    try:
                        exec_price = order.price or float(
                            order.stop_price or trail.current_stop
                        )
                    except (TypeError, ValueError):
                        exec_price = trail.current_stop
                    logger.info(
                        f"✅ Трейлинг-стоп {trail.symbol} исполнен по "
                        f"{exec_price:.6f}, финализация"
                    )
                    await self.finalize_trailing_on_stop_fill(trail, exec_price)
                elif order.status in (OrderStatus.CANCELED, OrderStatus.REJECTED):
                    await self.recreate_trailing_stop(trail)
            else:
                await self.recreate_trailing_stop(trail)

        for trail in orphaned_trails:
            try:
                ticker = await self.exchange.get_ticker(trail.symbol)
                if ticker and ticker.get('last'):
                    await self.finalize_trailing_on_stop_fill(trail, ticker['last'])
            except Exception as e:
                logger.error(f"Не удалось финализировать {trail.symbol}: {e}")

        await self._update_allocated_volume()
        if self.risk_manager:
            normal = await self.get_normal_positions_count()
            trailing = await self.get_trailing_positions_count()
            await self.risk_manager.update_position_counts(normal, trailing)
        self._last_trail_sync = time.time()

    async def _update_trailing_position(self, trail_pos: TrailingPosition, current_price: float):
        lock = await self._get_symbol_lock(trail_pos.symbol)
        async with lock:
            if trail_pos.trailing_order_id:
                try:
                    order = await asyncio.wait_for(
                        self.exchange.get_order_status(trail_pos.trailing_order_id, trail_pos.symbol),
                        timeout=10.0
                    )
                    if order is None or order.status not in (OrderStatus.OPEN, OrderStatus.PENDING):
                        trail_pos.trailing_order_id = None
                        logger.warning(f"Трейлинг-стоп {trail_pos.symbol} неактивен, будет пересоздан")
                except Exception:
                    trail_pos.trailing_order_id = None

            try:
                if trail_pos.trailing_order_id is None:
                    logger.warning(f"⚠️ Трейлинг {trail_pos.symbol}: trailing_order_id = None, пытаемся восстановить")
                    stop_side = 'sell' if trail_pos.side == 'buy' else 'buy'
                    new_order = await asyncio.wait_for(
                        retry_async(
                            self.exchange.create_stop_loss_order,
                            symbol=trail_pos.symbol,
                            side=stop_side,
                            amount=trail_pos.volume,
                            stop_price=trail_pos.current_stop,
                            max_attempts=3,
                            base_delay=0.5
                        ),
                        timeout=10.0
                    )
                    if new_order and new_order.id:
                        trail_pos.trailing_order_id = new_order.id
                        trail_pos.update_failure_count = 0
                        logger.info(f"✅ Трейлинг {trail_pos.symbol}: стоп-лосс восстановлен")
                    else:
                        trail_pos.update_failure_count += 1
                        if trail_pos.update_failure_count >= MAX_STOP_UPDATE_FAILURES:
                            await self._emergency_close_remainder_for_trail(trail_pos, current_price)
                        return

                parent_position = self.positions.get(trail_pos.parent_id)
                if parent_position and parent_position.is_holding_time_exceeded():
                    elapsed_minutes = parent_position.get_holding_time_seconds() // 60
                    logger.warning(f"⏰ МАКСИМАЛЬНОЕ ВРЕМЯ УДЕРЖАНИЯ для трейлинга {trail_pos.symbol} "
                                  f"(родитель: {elapsed_minutes} мин / {self.config.max_holding_time_hours:.0f} ч)")
                    await self.force_close_trailing(trail_pos, current_price)
                    return

                if trail_pos.side == 'buy':
                    if current_price > trail_pos.highest_price:
                        trail_pos.highest_price = current_price
                        new_stop = current_price * (1 - trail_pos.step)
                        old_stop = trail_pos.current_stop
                        if new_stop > old_stop:
                            trail_pos.current_stop = new_stop
                            try:
                                new_order = await asyncio.wait_for(
                                    retry_async(
                                        self.exchange.create_or_update_stop_loss,
                                        symbol=trail_pos.symbol,
                                        side='sell',
                                        amount=trail_pos.volume,
                                        stop_price=new_stop,
                                        existing_order_id=trail_pos.trailing_order_id,
                                        max_attempts=3,
                                        base_delay=0.5
                                    ),
                                    timeout=10.0
                                )
                                if new_order:
                                    trail_pos.trailing_order_id = new_order.id
                                    trail_pos.update_failure_count = 0
                                    parent = self.positions.get(trail_pos.parent_id)
                                    if parent and parent.status != PositionStatus.CLOSED:
                                        parent.stop_order_id = new_order.id
                                        parent.stop_loss = new_stop
                                    if new_stop > trail_pos.current_stop * (1 + 0.001):
                                        logger.debug(f"📈 Трейлинг {trail_pos.symbol}: стоп обновлён до {new_stop:.6f}")
                                else:
                                    trail_pos.current_stop = old_stop
                                    logger.warning(f"⚠️ Не удалось обновить стоп для {trail_pos.symbol}, пересоздаём...")
                                    await self.recreate_trailing_stop(trail_pos)
                                    return
                            except Exception as e:
                                trail_pos.current_stop = old_stop
                                logger.error(f"Ошибка обновления стопа для {trail_pos.symbol}: {e}")
                                await self.recreate_trailing_stop(trail_pos)
                                return

                else:  # side == 'sell'
                    if current_price < trail_pos.lowest_price:
                        trail_pos.lowest_price = current_price
                        new_stop = current_price * (1 + trail_pos.step)
                        old_stop = trail_pos.current_stop
                        if new_stop < old_stop:
                            trail_pos.current_stop = new_stop
                            try:
                                new_order = await asyncio.wait_for(
                                    retry_async(
                                        self.exchange.create_or_update_stop_loss,
                                        symbol=trail_pos.symbol,
                                        side='buy',
                                        amount=trail_pos.volume,
                                        stop_price=new_stop,
                                        existing_order_id=trail_pos.trailing_order_id,
                                        max_attempts=3,
                                        base_delay=0.5
                                    ),
                                    timeout=10.0
                                )
                                if new_order:
                                    trail_pos.trailing_order_id = new_order.id
                                    trail_pos.update_failure_count = 0
                                    parent = self.positions.get(trail_pos.parent_id)
                                    if parent and parent.status != PositionStatus.CLOSED:
                                        parent.stop_order_id = new_order.id
                                        parent.stop_loss = new_stop
                                    if new_stop < trail_pos.current_stop * (1 - 0.001):
                                        logger.debug(f"📈 Трейлинг {trail_pos.symbol}: стоп обновлён до {new_stop:.6f}")
                                else:
                                    trail_pos.current_stop = old_stop
                                    logger.warning(f"⚠️ Не удалось обновить стоп для {trail_pos.symbol}, пересоздаём...")
                                    await self.recreate_trailing_stop(trail_pos)
                                    return
                            except Exception as e:
                                trail_pos.current_stop = old_stop
                                logger.error(f"Ошибка обновления стопа для {trail_pos.symbol}: {e}")
                                await self.recreate_trailing_stop(trail_pos)
                                return
                    # Касание стопа не проверяем — см. комментарий в buy-ветке.
                    # Финализация: WS (_on_order_event) + _sync_trailing_with_exchange.

            except Exception as e:
                trail_pos.update_failure_count += 1
                logger.error(f"Ошибка обновления трейлинга {trail_pos.symbol}: {e}")
                if trail_pos.update_failure_count >= 20:
                    logger.critical(f"🚨 Трейлинг {trail_pos.symbol} не обновлялся 20 раз подряд, аварийное закрытие")
                    await self._emergency_close_remainder_for_trail(trail_pos, current_price)
                    lock_pos = await self._get_lock()
                    async with lock_pos:
                        if trail_pos.id in self.trailing_positions:
                            del self.trailing_positions[trail_pos.id]
                    return
                elif trail_pos.update_failure_count >= MAX_STOP_UPDATE_FAILURES:
                    await self._emergency_close_remainder_for_trail(trail_pos, current_price)

    async def recreate_trailing_stop(self, trail_pos: TrailingPosition):
        if trail_pos.volume <= 0:
            return
        stop_side = 'sell' if trail_pos.side == 'buy' else 'buy'
        try:
            new_order = await asyncio.wait_for(
                retry_async(
                    self.exchange.create_or_update_stop_loss,
                    symbol=trail_pos.symbol,
                    side=stop_side,
                    amount=trail_pos.volume,
                    stop_price=trail_pos.current_stop,
                    existing_order_id=trail_pos.trailing_order_id,
                    max_attempts=3,
                    base_delay=1.0
                ),
                timeout=10.0
            )
            if new_order:
                trail_pos.trailing_order_id = new_order.id
                parent = self.positions.get(trail_pos.parent_id)
                if parent and parent.status != PositionStatus.CLOSED:
                    parent.stop_order_id = new_order.id
                logger.info(f"Трейлинг-стоп восстановлен для {trail_pos.symbol} (id={new_order.id})")
            else:
                logger.error(f"Не удалось восстановить трейлинг-стоп для {trail_pos.symbol}")
        except Exception as e:
            logger.exception(f"Ошибка восстановления трейлинг-стопа для {trail_pos.symbol}")

    async def _record_trade_for_trailing(self, trail: TrailingPosition, current_price: float, closed_volume: float):
        if closed_volume <= 0:
            return
        if trail.side == 'buy':
            pnl_percent = (current_price - trail.entry_price) / trail.entry_price * 100
        else:
            pnl_percent = (trail.entry_price - current_price) / trail.entry_price * 100
        pnl_usdt = (pnl_percent / 100.0) * closed_volume
        trade = TradeRecord(
            timestamp=time.time(),
            symbol=trail.symbol,
            side=trail.side,
            entry_price=trail.entry_price,
            exit_price=current_price,
            volume=closed_volume,
            pnl_percent=pnl_percent,
            pnl_usdt=pnl_usdt
        )
        if self.event_bus:
            await self.event_bus.publish('trade_closed', trade=trade)
        if self.symbol_trade_tracker:
            await self.symbol_trade_tracker.record_trade_closed(
                symbol=trail.symbol,
                pnl_percent=pnl_percent,
                tp1_hit=trail.parent_tp1_hit,
                tp2_hit=trail.parent_tp2_hit,
                breakeven_activated=False,
                full_realization=True
            )
        if self.risk_manager:
            await self.risk_manager.record_trade_exit(trail.symbol, trail.side, pnl_percent < 0)
            if pnl_percent > 0:
                await self.risk_manager.record_profit_event('trailing_closed_win')

    async def _record_trade_if_needed(
        self,
        position: Position,
        current_price: float,
        closed_volume: float = None,
        full_realization: bool = False
    ) -> None:
        if full_realization and getattr(position, '_full_trade_recorded', False):
            return

        if closed_volume is None:
            closed_volume = position.remaining_volume

        if full_realization:
            total_closed = max(0.0, position.volume - position.remaining_volume)
            already_recorded = getattr(position, '_recorded_volume', 0.0)
            delta_to_record = total_closed - already_recorded
            if delta_to_record <= 0 and closed_volume is not None and closed_volume > 0:
                max_recordable = max(0.0, position.volume - already_recorded)
                delta_to_record = min(float(closed_volume), max_recordable)
            if delta_to_record <= 0:
                position._full_trade_recorded = True
                return
        else:
            if closed_volume <= 0:
                return
            delta_to_record = closed_volume

        if position.side == 'buy':
            pnl_percent = (current_price - position.entry_price) / position.entry_price * 100
        else:
            pnl_percent = (position.entry_price - current_price) / position.entry_price * 100
        pnl_usdt = (pnl_percent / 100.0) * delta_to_record

        # === ШАГ 1 publish → CapitalManager.record_trade_result.
        if self.event_bus:
            trade = TradeRecord(
                timestamp=time.time(),
                symbol=position.symbol,
                side=position.side,
                entry_price=position.entry_price,
                exit_price=current_price,
                volume=delta_to_record,
                pnl_percent=pnl_percent,
                pnl_usdt=pnl_usdt
            )
            await self.event_bus.publish('trade_closed', trade=trade)

        position._recorded_volume = min(
            getattr(position, "_recorded_volume", 0.0) + delta_to_record,
            position.volume,
        )
        position._trade_recorded = True
        if full_realization:
            position._full_trade_recorded = True

        # === ШАГ 2 (BEST-EFFORT): история по символу. Падение
        # статистики не должно откатывать учёт PnL и не должно провоцировать
        # повторный publish. ===
        if self.symbol_trade_tracker:
            try:
                breakeven_activated = False
                if position.side == 'buy':
                    if position.stop_loss > position.entry_price:
                        breakeven_activated = True
                else:
                    if position.stop_loss < position.entry_price:
                        breakeven_activated = True

                await self.symbol_trade_tracker.record_trade_closed(
                    symbol=position.symbol,
                    pnl_percent=pnl_percent,
                    tp1_hit=position.tp1_hit,
                    tp2_hit=position.tp2_hit,
                    breakeven_activated=breakeven_activated,
                    full_realization=full_realization
                )
            except Exception as e:
                logger.error(
                    f"symbol_trade_tracker.record_trade_closed упал для "
                    f"{position.symbol} (PnL уже зафиксирован): {e}"
                )

        # === ШАГ 3 (BEST-EFFORT): risk-manager. Аналогично. ===
        if self.risk_manager:
            try:
                await self.risk_manager.record_trade_exit(
                    position.symbol, position.side, pnl_percent < 0
                )
                if pnl_percent > 0:
                    await self.risk_manager.record_profit_event('closed_win')
            except Exception as e:
                logger.error(
                    f"risk_manager.record_trade_exit упал для "
                    f"{position.symbol} (PnL уже зафиксирован): {e}"
                )

    async def _execute_fast_close_fallback(self, position: Position, current_price: float, fallback_info: Dict):
        if position._closing_in_progress:
            return
        position._closing_in_progress = True
        try:
            close_pct = fallback_info['close_pct']
            trail_pct = fallback_info['trail_pct']

            await self._cancel_order_safe(position.stop_order_id, position.symbol, "stop_loss")
            await self._cancel_order_safe(position.tp1_order_id, position.symbol, "TP1")
            await self._cancel_order_safe(position.tp2_order_id, position.symbol, "TP2")
            position.stop_order_id = None
            position.tp1_order_id = None
            position.tp2_order_id = None

            close_volume = position.remaining_volume * close_pct / 100
            remaining_volume = position.remaining_volume - close_volume

            close_side = 'sell' if position.side == 'buy' else 'buy'

            actual_closed = await self._close_market_partial(
                position.symbol, close_side, close_volume,
                reduce_only=True, timeout=2
            )

            if actual_closed > 0:
                await self._record_trade_if_needed(position, current_price, actual_closed, full_realization=False)
                position.remaining_volume -= actual_closed
                position._trade_recorded = True

                move_from_entry_percent = self._fast_close_manager.calculate_move_percent(
                    position.entry_price, current_price, position.side
                )
                logger.info(f"⚠️ FAST CLOSE {position.symbol}: Fallback - закрыто {close_pct}% ({actual_closed:.2f} USDT) "
                           f"по {current_price:.6f} | PnL: {move_from_entry_percent:+.2f}%")

                if position.remaining_volume <= 0:
                    await self._cleanup_closed_position(position, current_price, "fast_close_fallback_full", actual_closed)
                    await self._update_allocated_volume()
                    return
                else:
                    position.status = PositionStatus.FAST_CLOSE_TRAILING
                    position.fast_close_fallback_activated = True
                    if position.side == 'buy':
                        position.fast_close_trailing_stop = current_price * (1 - trail_pct / 100)
                        position.fast_close_trailing_highest = current_price
                    else:
                        position.fast_close_trailing_stop = current_price * (1 + trail_pct / 100)
                        position.fast_close_trailing_lowest = current_price

                    stop_side = 'sell' if position.side == 'buy' else 'buy'
                    new_stop_order = await asyncio.wait_for(
                        retry_async(
                            self.exchange.create_or_update_stop_loss,
                            symbol=position.symbol,
                            side=stop_side,
                            amount=position.remaining_volume,
                            stop_price=position.fast_close_trailing_stop,
                            existing_order_id=position.stop_order_id,
                            max_attempts=3,
                            base_delay=0.5
                        ),
                        timeout=10.0
                    )
                    if new_stop_order:
                        position.stop_order_id = new_stop_order.id
                        position.stop_loss = position.fast_close_trailing_stop
                    else:
                        # Принудительное рыночное закрытие остатка
                        logger.error(
                            f"❌ FAST CLOSE {position.symbol}: НЕ УДАЛОСЬ СОЗДАТЬ ТРЕЙЛИНГ СТОП! "
                            f"Принудительно закрываем остаток"
                        )
                        await self._force_market_close_remainder(
                            position, current_price, "fallback_no_stop"
                        )
                        await self._update_allocated_volume()
                        return
                    logger.info(f"📈 FAST CLOSE {position.symbol}: Активирован мягкий трейлинг для остатка, стоп: {position.fast_close_trailing_stop:.6f}")
                    if self.risk_manager:
                        await self.risk_manager.record_profit_event('trailing_started')
                await self._update_allocated_volume()
            else:
                logger.error(f"Fast close fallback order not closed for {position.symbol}")
                position.status = PositionStatus.ERROR
                position._error_info = "Fast close fallback order not closed"
                position._error_time = time.time()
                if not position._retry_task_active:
                    position._retry_task_active = True
                    asyncio.create_task(self._retry_close_error_position(position))
        finally:
            if position.id in self.positions and position.status != PositionStatus.CLOSED:
                position._closing_in_progress = False

    async def _execute_fast_close_phase3(self, position: Position, current_price: float, close_info: Dict):
        if position._closing_in_progress:
            return
        position._closing_in_progress = True
        try:
            close_pct = close_info['close_pct']
            trail_pct = close_info['trail_pct']

            await self._cancel_order_safe(position.stop_order_id, position.symbol, "stop_loss")
            await self._cancel_order_safe(position.tp1_order_id, position.symbol, "TP1")
            await self._cancel_order_safe(position.tp2_order_id, position.symbol, "TP2")
            position.stop_order_id = None
            position.tp1_order_id = None
            position.tp2_order_id = None

            close_volume = position.remaining_volume * close_pct / 100
            remaining_volume = position.remaining_volume - close_volume

            close_side = 'sell' if position.side == 'buy' else 'buy'

            actual_closed = await self._close_market_partial(
                position.symbol, close_side, close_volume,
                reduce_only=True, timeout=2
            )

            if actual_closed > 0:
                await self._record_trade_if_needed(position, current_price, actual_closed, full_realization=False)
                position.remaining_volume -= actual_closed
                position._trade_recorded = True

                total_move_percent = self._fast_close_manager.calculate_move_percent(
                    position.entry_price, current_price, position.side
                )
                pnl_usdt_closed = (total_move_percent / 100.0) * actual_closed
                logger.info(f"💰 FAST CLOSE {position.symbol}: ФАЗА 3 - зафиксировано {close_pct}% ({actual_closed:.2f} USDT) | Цена: {current_price:.6f} | PnL: {total_move_percent:+.2f}% ({pnl_usdt_closed:+.2f} USDT)")

                if position.remaining_volume <= 0:
                    await self._cleanup_closed_position(position, current_price, "fast_close_phase3_full", actual_closed)
                    await self._update_allocated_volume()
                    return
                else:
                    position.status = PositionStatus.FAST_CLOSE_TRAILING
                    position.fast_close_phase3_completed = True
                    if position.side == 'buy':
                        position.fast_close_trailing_stop = current_price * (1 - trail_pct / 100)
                        position.fast_close_trailing_highest = current_price
                    else:
                        position.fast_close_trailing_stop = current_price * (1 + trail_pct / 100)
                        position.fast_close_trailing_lowest = current_price

                    stop_side = 'sell' if position.side == 'buy' else 'buy'
                    new_stop_order = await asyncio.wait_for(
                        retry_async(
                            self.exchange.create_or_update_stop_loss,
                            symbol=position.symbol,
                            side=stop_side,
                            amount=position.remaining_volume,
                            stop_price=position.fast_close_trailing_stop,
                            existing_order_id=position.stop_order_id,
                            max_attempts=3,
                            base_delay=0.5
                        ),
                        timeout=10.0
                    )
                    if new_stop_order:
                        position.stop_order_id = new_stop_order.id
                        position.stop_loss = position.fast_close_trailing_stop
                    else:
                        # Принудительное рыночное закрытие остатка
                        logger.error(
                            f"❌ FAST CLOSE {position.symbol}: НЕ УДАЛОСЬ СОЗДАТЬ ТРЕЙЛИНГ СТОП! "
                            f"Принудительно закрываем остаток"
                        )
                        await self._force_market_close_remainder(
                            position, current_price, "phase3_no_stop"
                        )
                        await self._update_allocated_volume()
                        return
                    logger.info(f"📈 FAST CLOSE {position.symbol}: Активирован трейлинг для остатка ({position.remaining_volume:.2f} USDT), стоп: {position.fast_close_trailing_stop:.6f}")
                    if self.risk_manager:
                        await self.risk_manager.record_profit_event('trailing_started')
                await self._update_allocated_volume()
            else:
                logger.error(f"Fast close phase3 order not closed for {position.symbol}")
                position.status = PositionStatus.ERROR
                position._error_info = "Fast close phase3 order not closed"
                position._error_time = time.time()
                if not position._retry_task_active:
                    position._retry_task_active = True
                    asyncio.create_task(self._retry_close_error_position(position))
        finally:
            if position.id in self.positions and position.status != PositionStatus.CLOSED:
                position._closing_in_progress = False

    async def _close_fast_close_remainder(self, position: Position, current_price: float, reason: str):
        if position._closing_in_progress:
            return
        position._closing_in_progress = True
        try:
            await self._cancel_order_safe(position.stop_order_id, position.symbol, "stop_loss")
            await self._cancel_order_safe(position.tp1_order_id, position.symbol, "TP1")
            await self._cancel_order_safe(position.tp2_order_id, position.symbol, "TP2")
            position.stop_order_id = None
            position.tp1_order_id = None
            position.tp2_order_id = None

            close_side = 'sell' if position.side == 'buy' else 'buy'
            volume_before = position.remaining_volume

            actual_closed = await self._close_market_partial(
                position.symbol, close_side, volume_before,
                reduce_only=True, timeout=2
            )

            if actual_closed > 0:
                position.remaining_volume -= actual_closed
                if position.remaining_volume < 0:
                    position.remaining_volume = 0.0

                dust_threshold = max(0.01, volume_before * 0.001)

                if position.remaining_volume <= dust_threshold:
                    position.remaining_volume = 0.0
                    await self._cleanup_closed_position(
                        position, current_price,
                        f"fast_close_remainder_{reason}", actual_closed
                    )
                else:
                    position.status = PositionStatus.ERROR
                    position._error_info = f"partial_close_remainder_{reason}"
                    position._error_time = time.time()
                    if not position._retry_task_active:
                        position._retry_task_active = True
                        asyncio.create_task(self._retry_close_error_position(position))
                    logger.warning(
                        f"Частичное закрытие остатка {position.symbol}: "
                        f"закрыто {actual_closed:.2f}, остаток {position.remaining_volume:.2f}"
                    )
            else:
                logger.error(f"Close remainder order not closed for {position.symbol}")
                position.status = PositionStatus.ERROR
                position._error_info = "Close remainder order not closed"
                position._error_time = time.time()
                if not position._retry_task_active:
                    position._retry_task_active = True
                    asyncio.create_task(self._retry_close_error_position(position))
        finally:
            if position.id in self.positions and position.status != PositionStatus.CLOSED:
                position._closing_in_progress = False

    # ==========================================================================
    # Принудительное рыночное закрытие остатка
    # ==========================================================================
    async def _force_market_close_remainder(
        self, position: Position, current_price: float, reason: str
    ) -> None:
        """
        Принудительное рыночное закрытие остатка позиции.
        Вызывается изнутри уже закрывающих методов, где _closing_in_progress=True,
        поэтому не использует _close_position / _close_fast_close_remainder.
        При неудаче переводит позицию в FATAL_ERROR (подхватит health_check).
        """
        if position.remaining_volume <= 0:
            return

        await self._cancel_order_safe(position.stop_order_id, position.symbol, "stop_loss")
        await self._cancel_order_safe(position.tp1_order_id, position.symbol, "TP1")
        await self._cancel_order_safe(position.tp2_order_id, position.symbol, "TP2")
        position.stop_order_id = None
        position.tp1_order_id = None
        position.tp2_order_id = None

        close_side = 'sell' if position.side == 'buy' else 'buy'
        volume_before = position.remaining_volume

        try:
            actual = await self._close_market_partial(
                position.symbol, close_side, volume_before,
                reduce_only=True, timeout=3, max_attempts=5
            )
        except Exception as e:
            logger.error(f"❌ {position.symbol}: force_market_close_remainder exception: {e}")
            actual = 0.0

        if actual > 0:
            position.remaining_volume = max(0.0, position.remaining_volume - actual)

        dust_threshold = max(0.01, volume_before * 0.001)

        if position.remaining_volume <= dust_threshold:
            position.remaining_volume = 0.0
            if actual > 0:
                await self._record_trade_if_needed(
                    position, current_price, actual, full_realization=True
                )
            await self._cleanup_closed_position(
                position, current_price, f"force_market_close_{reason}", actual
            )
        else:
            if actual > 0:
                await self._record_trade_if_needed(
                    position, current_price, actual, full_realization=False
                )
            logger.critical(
                f"🚨 {position.symbol}: остаток {position.remaining_volume:.2f} USDT "
                f"не закрыт принудительно ({reason}) — FATAL_ERROR"
            )
            position.status = PositionStatus.FATAL_ERROR
            position._error_info = f"force_market_close_failed_{reason}"
            position._error_time = time.time()

    async def _retry_close_error_position(self, position: Position):
        # Инвариант — цикл работает только для ERROR-статуса.
        if position.status != PositionStatus.ERROR:
            if position.id not in self.positions:
                logger.debug(
                    f"_retry_close_error_position: {position.symbol} не в positions, выход"
                )
                return
            if position.status == PositionStatus.CLOSED:
                logger.debug(
                    f"_retry_close_error_position: {position.symbol} уже CLOSED, выход"
                )
                return
            if position.status == PositionStatus.FATAL_ERROR:
                logger.warning(
                    f"_retry_close_error_position: {position.symbol} в FATAL_ERROR, "
                    f"оставляем для health_check"
                )
                return
            logger.warning(
                f"_retry_close_error_position вызван для {position.symbol} "
                f"со статусом {position.status.value} — принудительно переводим в ERROR"
            )
            position.status = PositionStatus.ERROR
            if not position._error_time:
                position._error_time = time.time()
            if not position._error_info:
                position._error_info = "retry_invariant_forced"

        task = asyncio.current_task()
        if task:
            self._background_tasks.append(task)
        try:
            attempt = 0
            max_attempts = 20
            while self.running and position.id in self.positions and position.status == PositionStatus.ERROR:
                attempt += 1
                if attempt > max_attempts:
                    logger.critical(f"🚨 КРИТИЧЕСКАЯ ОШИБКА: не удалось закрыть позицию {position.symbol} после {max_attempts} попыток! Требуется ручное вмешательство.")
                    position.status = PositionStatus.FATAL_ERROR
                    break
                delay = min(300, 30 * (2 ** min(attempt, 5)))
                logger.warning(f"Попытка {attempt}/{max_attempts} закрытия ERROR-позиции {position.symbol} через {delay} сек")
                await asyncio.sleep(delay)
                try:
                    ticker = await retry_async(self.exchange.get_ticker, position.symbol, max_attempts=3)
                    if ticker is None:
                        logger.warning(f"Не удалось получить цену для {position.symbol}, повтор через 60 сек")
                        await asyncio.sleep(60)
                        continue
                    current_price = ticker['last']
                    success = await self._close_position_with_retry(
                        position, current_price, "error_retry",
                        max_retries=3, retry_delay=1.0
                    )
                    if success:
                        logger.info(f"✅ ERROR-позиция {position.symbol} успешно закрыта")
                        break
                except Exception as e:
                    logger.error(f"Ошибка при повторной попытке закрытия {position.symbol}: {e}")
        finally:
            position._retry_task_active = False
            if task and task in self._background_tasks:
                self._background_tasks.remove(task)

    async def _retry_close_error_trailing(self, trail: TrailingPosition):
        task = asyncio.current_task()
        trail._retry_task = task
        if task:
            self._background_tasks.append(task)
            def remove_task(t):
                if t in self._background_tasks:
                    self._background_tasks.remove(t)
            task.add_done_callback(remove_task)

        try:
            attempt = 0
            max_attempts = 10
            while self.running and trail.id in self.trailing_positions and trail.closed_at is None:
                attempt += 1
                if attempt > max_attempts:
                    logger.critical(f"🚨 КРИТИЧЕСКАЯ ОШИБКА: не удалось закрыть трейлинг {trail.symbol} после {max_attempts} попыток!")
                    if trail.trailing_order_id:
                        try:
                            await self.exchange.cancel_order(trail.trailing_order_id, trail.symbol)
                        except:
                            pass
                    lock = await self._get_lock()
                    async with lock:
                        if trail.id in self.trailing_positions:
                            del self.trailing_positions[trail.id]
                    logger.error(f"Трейлинг {trail.symbol} удалён без закрытия")
                    break
                delay = min(120, 30 * (2 ** min(attempt, 5)))
                logger.warning(f"Попытка {attempt}/{max_attempts} закрытия трейлинга {trail.symbol} через {delay} сек")
                await asyncio.sleep(delay)
                try:
                    ticker = await retry_async(self.exchange.get_ticker, trail.symbol, max_attempts=3)
                    if ticker is None:
                        logger.warning(f"Не удалось получить цену для {trail.symbol}, повтор через 60 сек")
                        await asyncio.sleep(60)
                        continue
                    current_price = ticker['last']
                    await self.force_close_trailing(trail, current_price)
                    break
                except Exception as e:
                    logger.error(f"Ошибка при повторной попытке закрытия трейлинга {trail.symbol}: {e}")
        finally:
            trail._retry_task = None
            trail._retry_active = False
            if task and task in self._background_tasks:
                self._background_tasks.remove(task)

    async def _execute_early_exit(self, position: Position, current_price: float, reason: str):
        if position._closing_in_progress:
            return
        position._closing_in_progress = True
        try:
            await self._cancel_order_safe(position.stop_order_id, position.symbol, "stop_loss")
            await self._cancel_order_safe(position.tp1_order_id, position.symbol, "TP1")
            await self._cancel_order_safe(position.tp2_order_id, position.symbol, "TP2")
            position.stop_order_id = None
            position.tp1_order_id = None
            position.tp2_order_id = None

            volume_to_close = position.remaining_volume
            close_side = 'sell' if position.side == 'buy' else 'buy'

            if position.side == 'buy':
                pnl_percent = (current_price - position.entry_price) / position.entry_price * 100
            else:
                pnl_percent = (position.entry_price - current_price) / position.entry_price * 100

            pnl_usdt = (pnl_percent / 100.0) * volume_to_close
            position.exited_with_loss = (pnl_percent < 0)

            logger.info(f"{ConsoleColors.YELLOW}💰 FAST CLOSE РАННИЙ ВЫХОД {position.symbol}: {reason}{ConsoleColors.RESET}")
            logger.info(f"   Объём: {volume_to_close:.2f} USDT | Цена: {current_price:.6f} | Движение: +{pnl_percent:.2f}%")

            actual_closed = await self._close_volume_universal(
                position.symbol, close_side, volume_to_close,
                position=position,
                reduce_only=True, timeout=2, max_attempts=3
            )

            if actual_closed > 0:
                position.remaining_volume -= actual_closed
                if position.remaining_volume <= 0:
                    await self._cleanup_closed_position(position, current_price, "early_exit", actual_closed)
                else:
                    position.status = PositionStatus.ERROR
                    position._error_info = "early_exit_partial"
                    position._error_time = time.time()
                    if not position._retry_task_active:
                        position._retry_task_active = True
                        asyncio.create_task(self._retry_close_error_position(position))
            else:
                logger.error(f"Не удалось закрыть объём для раннего выхода {position.symbol}")
                position.status = PositionStatus.ERROR
                position._error_info = "early_exit_no_close"
                position._error_time = time.time()
                if not position._retry_task_active:
                    position._retry_task_active = True
                    asyncio.create_task(self._retry_close_error_position(position))
        finally:
            if position.id in self.positions and position.status != PositionStatus.CLOSED:
                position._closing_in_progress = False

    async def _safe_market_order(
        self,
        symbol: str,
        side: str,
        amount: float,
        reduce_only: bool = True,
        timeout: float = 3.0,
        max_attempts: int = 3,
        base_delay: float = 0.5
    ) -> Optional[Order]:
        if amount <= 0:
            return None

        async def _execute():
            return await asyncio.wait_for(
                self.exchange.create_market_order(
                    symbol, side, amount,
                    timeout=timeout,
                    reduce_only=reduce_only
                ),
                timeout=timeout + 1.0
            )

        try:
            order = await retry_async(
                _execute,
                max_attempts=max_attempts,
                base_delay=base_delay,
                max_delay=5.0,
                retry_exceptions=(ccxt.NetworkError, ccxt.RateLimitExceeded,
                                  TimeoutError, ConnectionError, asyncio.TimeoutError)
            )
            if order and order.status == OrderStatus.REJECTED:
                logger.error(f"Ордер {order.id} отклонён")
                return None
            return order
        except Exception as e:
            logger.error(f"_safe_market_order failed for {symbol}: {e}")
            return None

    async def _call_exchange_with_timeout(self, func, timeout=10, *args, **kwargs):
        return await asyncio.wait_for(func(*args, **kwargs), timeout=timeout)

    async def _ensure_tp_orders(self, position: Position):
        if position.remaining_volume <= 0:
            return
        # Во время Fast Close TP-ордера отменяются намеренно.
        # Health check НЕ должен их восстанавливать.
        if position.fast_close_phase > 0:
            return
        if position.status in (PositionStatus.FAST_CLOSE_TRAILING,
                               PositionStatus.FAST_CLOSE_PHASE1,
                               PositionStatus.FAST_CLOSE_PHASE2,
                               PositionStatus.FAST_CLOSE_PHASE3):
            return

        if not position.tp1_hit:
            if position.tp1_order_id is None:
                await self._recreate_tp1(position)
            else:
                try:
                    order = await self.exchange.get_order_status(position.tp1_order_id, position.symbol)
                    if order is None or order.status not in (OrderStatus.OPEN, OrderStatus.PENDING):
                        await self._recreate_tp1(position)
                except Exception:
                    await self._recreate_tp1(position)

        if position.tp1_hit and not position.tp2_hit and position.remaining_volume > 0:
            if position.tp2_order_id is None:
                await self._recreate_tp2(position)
            else:
                try:
                    order = await self.exchange.get_order_status(position.tp2_order_id, position.symbol)
                    if order is None or order.status not in (OrderStatus.OPEN, OrderStatus.PENDING):
                        await self._recreate_tp2(position)
                except Exception:
                    await self._recreate_tp2(position)

    async def _recreate_tp1(self, position: Position):
        if position.remaining_volume <= 0 or position.tp1_hit:
            return
        if position.fast_close_phase > 0:
            return
        tp1_volume = min(position.volume * self.config.tp1_close_ratio, position.remaining_volume)
        if tp1_volume <= 0:
            return
        if position.tp1_order_id:
            await self._cancel_order_safe(position.tp1_order_id, position.symbol, "TP1")
            position.tp1_order_id = None
        tp1_side = 'sell' if position.side == 'buy' else 'buy'
        try:
            new_order = await asyncio.wait_for(
                retry_async(
                    self.exchange.create_take_profit_order,
                    position.symbol, tp1_side, tp1_volume, position.take_profit_1,
                    max_attempts=3, base_delay=0.5
                ),
                timeout=10.0
            )
            if new_order:
                position.tp1_order_id = new_order.id
                logger.info(f"TP1 ордер восстановлен для {position.symbol} (id={new_order.id})")
        except Exception as e:
            logger.exception(f"Ошибка восстановления TP1 для {position.symbol}")

    async def _recreate_tp2(self, position: Position):
        if position.remaining_volume <= 0 or position.tp2_hit:
            return
        if position.fast_close_phase > 0:
            return
        tp2_volume = min(position.volume * self.config.tp2_close_ratio, position.remaining_volume)
        if tp2_volume <= 0:
            return
        if position.tp2_order_id:
            await self._cancel_order_safe(position.tp2_order_id, position.symbol, "TP2")
            position.tp2_order_id = None
        tp2_side = 'sell' if position.side == 'buy' else 'buy'
        try:
            new_order = await asyncio.wait_for(
                retry_async(
                    self.exchange.create_take_profit_order,
                    position.symbol, tp2_side, tp2_volume, position.take_profit_2,
                    max_attempts=3, base_delay=0.5
                ),
                timeout=10.0
            )
            if new_order:
                position.tp2_order_id = new_order.id
                logger.info(f"TP2 ордер восстановлен для {position.symbol} (id={new_order.id})")
        except Exception as e:
            logger.exception(f"Ошибка восстановления TP2 для {position.symbol}")

    async def _recreate_stop_order(self, position: Position):
        if position.remaining_volume <= 0:
            return
        stop_side = 'sell' if position.side == 'buy' else 'buy'

        existing_id = None
        if position.stop_order_id:
            try:
                order = await asyncio.wait_for(
                    self.exchange.get_order_status(position.stop_order_id, position.symbol),
                    timeout=5.0
                )
                if order and order.status in (OrderStatus.OPEN, OrderStatus.PENDING):
                    existing_id = position.stop_order_id
            except Exception:
                pass

        try:
            new_order = await asyncio.wait_for(
                retry_async(
                    self.exchange.create_or_update_stop_loss,
                    symbol=position.symbol,
                    side=stop_side,
                    amount=position.remaining_volume,
                    stop_price=position.stop_loss,
                    existing_order_id=existing_id,
                    max_attempts=3,
                    base_delay=1.0
                ),
                timeout=10.0
            )
            if new_order:
                position.stop_order_id = new_order.id
                logger.info(f"Стоп-ордер восстановлен для {position.symbol} (id={new_order.id})")
            else:
                logger.error(f"Не удалось восстановить стоп-ордер для {position.symbol}")
        except Exception as e:
            logger.exception(f"Ошибка восстановления стоп-ордера для {position.symbol}")

    async def _ensure_stop_order(self, position: Position):
        if position.remaining_volume <= 0:
            return
        if position.status == PositionStatus.FAST_CLOSE_TRAILING:
            ticker = await self.exchange.get_ticker(position.symbol)
            current_price = ticker['last']
            asset_config = self._fast_close_manager.get_asset_config(position.symbol)
            await self._update_fast_close_trailing_safe(position, current_price, asset_config)
            return

        trail = await self._get_active_trailing_for_parent(position.id)
        if trail:
            if position.stop_order_id != trail.trailing_order_id:
                position.stop_order_id = trail.trailing_order_id
                position.stop_loss = trail.current_stop
                logger.debug(f"Синхронизирован stop_order_id и stop_loss с трейлингом для {position.symbol}")
            if trail.trailing_order_id:
                try:
                    order = await asyncio.wait_for(
                        self.exchange.get_order_status(trail.trailing_order_id, trail.symbol),
                        timeout=10.0
                    )
                    if order and order.status in (OrderStatus.OPEN, OrderStatus.PENDING):
                        return
                except:
                    pass
            stop_side = 'sell' if position.side == 'buy' else 'buy'
            new_order = await self._recreate_stop_order_with_price(position, trail.current_stop, stop_side)
            if new_order:
                trail.trailing_order_id = new_order.id
                position.stop_order_id = new_order.id
                position.stop_loss = trail.current_stop
            return

        if position.stop_order_id is None:
            await self._recreate_stop_order(position)
            return

        try:
            order = await asyncio.wait_for(
                self.exchange.get_order_status(position.stop_order_id, position.symbol),
                timeout=10.0
            )
            if order is None or order.status not in (OrderStatus.OPEN, OrderStatus.PENDING):
                await self._recreate_stop_order(position)
        except Exception:
            await self._recreate_stop_order(position)

    async def _recreate_stop_order_with_price(self, position, stop_price, stop_side):
        try:
            new_order = await asyncio.wait_for(
                retry_async(
                    self.exchange.create_or_update_stop_loss,
                    symbol=position.symbol,
                    side=stop_side,
                    amount=position.remaining_volume,
                    stop_price=stop_price,
                    existing_order_id=None,
                    max_attempts=3,
                    base_delay=1.0
                ),
                timeout=10.0
            )
            return new_order
        except Exception as e:
            logger.error(f"Не удалось создать стоп-ордер для {position.symbol}: {e}")
            return None

    async def _ensure_trailing_stop_order(self, trail: TrailingPosition):
        if trail.volume <= 0:
            return
        if trail.trailing_order_id is None:
            logger.warning(f"Health check: у трейлинга {trail.symbol} отсутствует trailing_order_id")
            await self.recreate_trailing_stop(trail)
            return
        try:
            order = await asyncio.wait_for(
                self.exchange.get_order_status(trail.trailing_order_id, trail.symbol),
                timeout=10.0
            )
        except Exception:
            order = None

        if order is None:
            logger.warning(
                f"Health check: статус трейлинг-стопа {trail.symbol} неизвестен, пересоздаём"
            )
            await self.recreate_trailing_stop(trail)
        elif order.status == OrderStatus.CLOSED:
            try:
                exec_price = order.price or float(
                    order.stop_price or trail.current_stop
                )
            except (TypeError, ValueError):
                exec_price = trail.current_stop
            logger.info(
                f"✅ Health check: трейлинг-стоп {trail.symbol} исполнен, финализация"
            )
            await self.finalize_trailing_on_stop_fill(trail, exec_price)
        elif order.status in (OrderStatus.CANCELED, OrderStatus.REJECTED):
            await self.recreate_trailing_stop(trail)
        # OPEN/PENDING — ничего не делаем

    async def _sync_normal_positions_with_exchange(self):
        try:
            real_positions = await self.exchange.get_positions()
            real_symbols = {
                pos['symbol'] for pos in real_positions
                if float(pos.get('contracts', 0)) > 0
            }
        except Exception as e:
            logger.error(f"Ошибка получения позиций: {e}")
            return

        orphaned: List[Position] = []

        # --- Phase A: только детект. НЕ удаляем из self.positions ---
        lock = await self._get_lock()
        async with lock:
            for pos_id, position in list(self.positions.items()):
                if position.status in (PositionStatus.CLOSED, PositionStatus.TRAILING):
                    continue
                if position._closing_in_progress:
                    continue
                # Уже в обработке как orphan — не дублируем.
                if getattr(position, '_orphan_record_pending', False):
                    continue

                if position.symbol not in real_symbols:
                    self._absence_counter[pos_id] = (
                        self._absence_counter.get(pos_id, 0) + 1
                    )
                    if self._absence_counter[pos_id] >= self._absence_threshold:
                        position._orphan_record_pending = True
                        orphaned.append(position)
                else:
                    self._absence_counter.pop(pos_id, None)

            # Мёртвые TRAILING-родители без активных трейлингов — удаляем
            # сразу, они уже полностью закрыты и записаны.
            for pos_id, position in list(self.positions.items()):
                if (position.status == PositionStatus.TRAILING
                        and position.remaining_volume <= 0):
                    has_active = any(
                        t.parent_id == pos_id and t.closed_at is None
                        for t in self.trailing_positions.values()
                    )
                    if not has_active:
                        del self.positions[pos_id]

        # --- Phase B: I/O по каждому orphan, БЕЗ глобального лока ---
        for position in orphaned:
            record_ok = False
            try:
                # 1. Отменяем все связанные ордера.
                try:
                    await self._force_cancel_orders(
                        position.symbol,
                        [position.stop_order_id,
                         position.tp1_order_id,
                         position.tp2_order_id],
                        max_retries=3,
                    )
                except Exception as e:
                    logger.error(
                        f"Не удалось отменить ордера осиротевшей позиции "
                        f"{position.symbol}: {e}"
                    )

                # 2. Лимитные ордера на закрытие (если были).
                for orphan_id in list(getattr(position, '_orphan_order_ids', [])):
                    try:
                        await self._cancel_order_safe(
                            orphan_id, position.symbol, "orphan_limit"
                        )
                    except Exception:
                        pass
                if getattr(position, '_orphan_order_ids', None):
                    position._orphan_order_ids.clear()

                # 3. Пишем сделку ДО удаления из словаря.
                ticker = await self.exchange.get_ticker(position.symbol)
                if ticker and ticker.get('last'):
                    await self._record_trade_if_needed(
                        position, ticker['last'],
                        closed_volume=position.remaining_volume,
                        full_realization=True,
                    )
                    record_ok = True
                else:
                    logger.warning(
                        f"Нет тикера для {position.symbol}, откладываем запись"
                    )
            except Exception as e:
                logger.error(f"Не удалось записать сделку {position.symbol}: {e}")

            if record_ok:
                # Удаляем только после успешной записи.
                async with lock:
                    self.positions.pop(position.id, None)
                    for tid in [
                        tid for tid, t in self.trailing_positions.items()
                        if t.parent_id == position.id
                    ]:
                        self.trailing_positions.pop(tid, None)
                    self._absence_counter.pop(position.id, None)
            else:
                # Оставляем в словаре. ERROR + retry-таск — health check
                # тоже подхватит. _orphan_record_pending сбрасываем, чтобы
                # следующий проход мог задетектить позицию снова.
                position.status = PositionStatus.ERROR
                position._error_info = "orphan_record_failed"
                position._error_time = time.time()
                position._orphan_record_pending = False
                if not position._retry_task_active:
                    position._retry_task_active = True
                    asyncio.create_task(
                        self._retry_close_error_position(position)
                    )

        await self._update_allocated_volume()
        if self.risk_manager:
            normal = await self.get_normal_positions_count()
            trailing = await self.get_trailing_positions_count()
            await self.risk_manager.update_position_counts(normal, trailing)

    async def _update_allocated_volume(self):
        if self.risk_manager:
            await self.risk_manager.update_total_allocated_volume(
                await self.get_total_allocated_volume()
            )

    async def cleanup_closed_positions(self):
        lock = await self._get_lock()
        async with lock:
            closed_ids = [pid for pid, p in self.positions.items()
                          if p.status == PositionStatus.CLOSED]
            for pid in closed_ids:
                del self.positions[pid]

            trailing_dead_ids = [pid for pid, p in self.positions.items()
                                 if p.status == PositionStatus.TRAILING and p.remaining_volume <= 0]
            for pid in trailing_dead_ids:
                del self.positions[pid]
                logger.debug(f"Удалена мёртвая родительская позиция {pid}")

            closed_trail_ids = [tid for tid, t in self.trailing_positions.items()
                                if t.closed_at is not None]
            for tid in closed_trail_ids:
                del self.trailing_positions[tid]

            if closed_ids or closed_trail_ids or trailing_dead_ids:
                logger.debug(f"Очищено {len(closed_ids)} позиций, {len(trailing_dead_ids)} мёртвых родителей и {len(closed_trail_ids)} трейлингов")

    async def get_position_summary(self) -> Dict:
        lock = await self._get_lock()
        async with lock:
            positions_list = [
                {'symbol': p.symbol, 'side': p.side, 'entry': p.entry_price, 'volume': p.remaining_volume, 'status': p.status.value}
                for p in self.positions.values() if p.status != PositionStatus.CLOSED
            ]
            return {
                'total_positions': len([p for p in self.positions.values() if p.status != PositionStatus.CLOSED]),
                'trailing_positions': len([t for t in self.trailing_positions.values() if t.closed_at is None]),
                'buy_positions': len([p for p in self.positions.values() if p.side == 'buy' and p.status != PositionStatus.CLOSED]),
                'sell_positions': len([p for p in self.positions.values() if p.side == 'sell' and p.status != PositionStatus.CLOSED]),
                'positions': positions_list
            }

    async def _cancel_all_stop_orders_safe(self, symbol: str, max_retries: int = 10) -> bool:
        try:
            for attempt in range(max_retries):
                try:
                    await asyncio.wait_for(
                        self.exchange.cancel_all_orders(symbol),
                        timeout=10.0
                    )
                    break
                except Exception as e:
                    if attempt == max_retries - 1:
                        raise
                    logger.warning(f"Попытка {attempt+1} отмены всех ордеров {symbol}: {e}")
                    await asyncio.sleep(1 * (attempt + 1))

            open_orders = await asyncio.wait_for(
                self.exchange.fetch_open_orders(symbol),
                timeout=10.0
            )
            stop_orders = [o for o in open_orders if o.get('stopPrice') is not None or o.get('stopLossPrice') is not None]
            if not stop_orders:
                return True

            for order in stop_orders:
                for attempt in range(max_retries):
                    try:
                        await asyncio.wait_for(
                            self.exchange.cancel_order(order['id'], symbol),
                            timeout=10.0
                        )
                        break
                    except Exception as e:
                        if 'not found' in str(e).lower() or 'already canceled' in str(e).lower():
                            break
                        if attempt == max_retries - 1:
                            logger.error(f"Не удалось отменить стоп-ордер {order['id']} для {symbol}")
                            return False
                        await asyncio.sleep(1 * (attempt + 1))

            open_orders_after = await asyncio.wait_for(
                self.exchange.fetch_open_orders(symbol),
                timeout=10.0
            )
            if any(o.get('stopPrice') is not None or o.get('stopLossPrice') is not None for o in open_orders_after):
                logger.error(f"❌ Не удалось отменить стоп-ордера для {symbol} даже после всех попыток")
                return False
            return True
        except Exception as e:
            logger.error(f"Ошибка в _cancel_all_stop_orders_safe для {symbol}: {e}")
            return False

    async def _close_position_immediate(self, position: Position, current_price: float):
        if position.remaining_volume <= 0:
            return

        if not await self._cancel_all_stop_orders_safe(position.symbol, max_retries=10):
            logger.error(f"❌ Не удалось отменить стоп-ордера для {position.symbol}, переводим в FATAL_ERROR")
            position.status = PositionStatus.FATAL_ERROR
            return

        position.stop_order_id = None
        position.tp1_order_id = None
        position.tp2_order_id = None

        close_side = 'sell' if position.side == 'buy' else 'buy'
        volume_before = position.remaining_volume

        actual = await self._close_volume_universal(
            position.symbol, close_side, volume_before,
            position=position, reduce_only=True, timeout=2, max_attempts=5
        )

        if actual > 0:
            position.remaining_volume -= actual
            if position.remaining_volume < 0:
                position.remaining_volume = 0.0

            dust_threshold = max(0.01, volume_before * 0.001)
            if position.remaining_volume <= dust_threshold:
                position.remaining_volume = 0.0
                await self._cleanup_closed_position(
                    position, current_price, "immediate_close", actual
                )
            else:
                logger.error(
                    f"⚠️ {position.symbol}: immediate_close частично закрыл "
                    f"{actual:.2f} из {volume_before:.2f}, "
                    f"остаток {position.remaining_volume:.2f} → ERROR"
                )
                position.status = PositionStatus.ERROR
                position._error_time = time.time()
                position._error_info = "immediate_close_partial"
                if not position._retry_task_active:
                    position._retry_task_active = True
                    asyncio.create_task(self._retry_close_error_position(position))
        else:
            logger.error(f"❌ Не удалось немедленно закрыть {position.symbol}")
            position.status = PositionStatus.ERROR
            position._error_time = time.time()
            position._error_info = "immediate_close_failed"
            if not position._retry_task_active:
                position._retry_task_active = True
                asyncio.create_task(self._retry_close_error_position(position))

    async def _cleanup_orphan_stop_orders(self, max_cancel_per_run: int = 20) -> int:
        cancelled = 0
        try:
            all_symbols = set(p.symbol for p in self.positions.values() if p.status != PositionStatus.CLOSED)
            all_symbols.update(t.symbol for t in self.trailing_positions.values() if t.closed_at is None)

            for symbol in all_symbols:
                if cancelled >= max_cancel_per_run:
                    break
                open_orders = await asyncio.wait_for(
                    self.exchange.fetch_open_orders(symbol),
                    timeout=5.0
                )
                stop_orders = [o for o in open_orders if o.get('stopPrice') is not None or o.get('stopLossPrice') is not None]
                if not stop_orders:
                    continue

                real_positions = await self.exchange.get_positions(symbol)
                has_real_position = any(float(p.get('contracts', 0)) > 0 for p in real_positions)
                if has_real_position:
                    continue

                for order in stop_orders:
                    if cancelled >= max_cancel_per_run:
                        break
                    logger.warning(f"🔄 ВИСЯЧИЙ СТОП-ОРДЕР: {symbol} ордер {order['id']} без позиции, отменяем")
                    try:
                        await asyncio.wait_for(
                            self.exchange.cancel_order(order['id'], symbol),
                            timeout=5.0
                        )
                        cancelled += 1
                        logger.info(f"✅ Висячий ордер {order['id']} для {symbol} отменён")
                    except Exception as e:
                        logger.error(f"❌ Не удалось отменить ордер {order['id']} для {symbol}: {e}")
        except Exception as e:
            logger.error(f"Ошибка в _cleanup_orphan_stop_orders: {e}")
        return cancelled

    async def _handle_fast_close_phase1(self, position: Position, current_price: float, asset_config: Dict):
        if position.fast_close_phase != 1 or position._fast_close_phase_transitioned:
            return
        if position.fast_close_phase_start_time is None:
            position.start_phase(1)
            position.fast_close_phase_start_price = current_price
            return

        elapsed_ms = position.get_phase_elapsed_ms()
        max_ms = asset_config.get('phase1_max_ms', 120_000)

        move_from_phase1 = self._fast_close_manager.calculate_move_from_point(
            position.fast_close_phase_start_price, current_price, position.side
        )

        target_pct = asset_config.get('phase1_target_pct', 1.0)

        if move_from_phase1 >= target_pct:
            position._fast_close_phase_transitioned = True
            position.status = PositionStatus.FAST_CLOSE_PHASE2
            position.fast_close_phase = 2
            position.fast_close_phase1_completed = True
            position.start_phase(2)
            position.fast_close_phase_start_price = current_price

            logger.info(f"⚡ FAST CLOSE {position.symbol}: ФАЗА 1 → ФАЗА 2! Доп. движение: {move_from_phase1:.2f}%")
            return

        if elapsed_ms >= max_ms:
            close_pct = asset_config.get('phase1_timeout_close_pct', self.config.fast_close_phase1_timeout_close_pct)
            logger.info(f"⏱️ FAST CLOSE {position.symbol}: ФАЗА 1 таймаут ({elapsed_ms/1000:.1f} сек), фиксация {close_pct}%")

            close_volume = position.remaining_volume * close_pct / 100
            remaining_volume = position.remaining_volume - close_volume

            close_side = 'sell' if position.side == 'buy' else 'buy'
            actual_closed = await self._close_market_partial(
                position.symbol, close_side, close_volume, reduce_only=True, timeout=2
            )

            if actual_closed > 0:

                dust_threshold = max(0.01, position.remaining_volume * 0.001)
                will_be_final = (
                    position.remaining_volume - actual_closed
                ) <= dust_threshold

                await self._record_trade_if_needed(
                    position, current_price, actual_closed,
                    full_realization=will_be_final
                )
                position.remaining_volume -= actual_closed
                total_move = self._fast_close_manager.calculate_move_percent(
                    position.entry_price, current_price, position.side
                )
                logger.info(f"💰 FAST CLOSE {position.symbol}: Фиксация {close_pct}% после таймаута ФАЗЫ 1, PnL: {total_move:+.2f}%")

                if not will_be_final:
                    # Остаток имеет смысл — переводим в трейлинг.
                    position.status = PositionStatus.FAST_CLOSE_TRAILING
                    trail_pct = asset_config.get('trailing_stop_pct', 0.7)
                    if position.side == 'buy':
                        position.fast_close_trailing_stop = current_price * (1 - trail_pct / 100)
                        position.fast_close_trailing_highest = current_price
                    else:
                        position.fast_close_trailing_stop = current_price * (1 + trail_pct / 100)
                        position.fast_close_trailing_lowest = current_price

                    stop_side = 'sell' if position.side == 'buy' else 'buy'
                    new_stop_order = await asyncio.wait_for(
                        retry_async(
                            self.exchange.create_or_update_stop_loss,
                            symbol=position.symbol,
                            side=stop_side,
                            amount=position.remaining_volume,
                            stop_price=position.fast_close_trailing_stop,
                            existing_order_id=position.stop_order_id,
                            max_attempts=3,
                            base_delay=0.5
                        ),
                        timeout=10.0
                    )
                    if new_stop_order:
                        position.stop_order_id = new_stop_order.id
                        position.stop_loss = position.fast_close_trailing_stop
                    else:
                        # Принудительное рыночное закрытие остатка
                        logger.error(
                            f"❌ FAST CLOSE {position.symbol}: Не удалось создать стоп "
                            f"после таймаута, закрываем остаток по рынку"
                        )
                        if not position._closing_in_progress:
                            position._closing_in_progress = True
                            try:
                                await self._force_market_close_remainder(
                                    position, current_price, "phase1_timeout_no_stop"
                                )
                            finally:
                                if (position.id in self.positions and
                                        position.status != PositionStatus.CLOSED):
                                    position._closing_in_progress = False
                        return
                    logger.info(f"📈 FAST CLOSE {position.symbol}: Трейлинг для остатка, стоп: {position.fast_close_trailing_stop:.6f}")
                else:
                    # remaining_volume уже обнулён строкой выше (либо <= dust_threshold),
                    # поэтому передаём actual_closed — иначе _cleanup_closed_position
                    # получит closed_volume=0 и НЕ запишет сделку как
                    # полностью реализованную.
                    await self._cleanup_closed_position(
                        position, current_price, "fast_close_final", actual_closed
                    )
                return

            logger.error(f"❌ FAST CLOSE {position.symbol}: Не удалось закрыть {close_pct}% при таймауте")
            position.fast_close_retry_count += 1
            position.fast_close_last_retry_time = time.time()
            if position.fast_close_retry_count >= 3:
                logger.error(f"❌ FAST CLOSE {position.symbol}: превышено число попыток закрытия (3), переводим в ERROR")
                position.status = PositionStatus.ERROR
                position._error_info = "fast_close_phase1_retry_exceeded"
                position._error_time = time.time()
                if not position._retry_task_active:
                    position._retry_task_active = True
                    asyncio.create_task(self._retry_close_error_position(position))
                return
            return

    async def _handle_fast_close_phase2(self, position: Position, current_price: float, asset_config: Dict):
        if position.fast_close_phase != 2 or position._fast_close_phase_transitioned:
            return
        should_phase3, is_timeout, fallback_info = self._fast_close_manager.check_phase2(
            position, current_price, asset_config
        )

        if should_phase3:
            position._fast_close_phase_transitioned = True
            position.status = PositionStatus.FAST_CLOSE_PHASE3
            position.fast_close_phase = 3
            position.start_phase(3)
            position.fast_close_phase_start_price = current_price
            return

        if is_timeout and fallback_info:
            await self._execute_fast_close_fallback(position, current_price, fallback_info)
            # Не переводим в трейлинг, если fallback оставил позицию в ERROR:
            # иначе поля fast_close_trailing_highest/_lowest останутся None
            # и упадёт _update_fast_close_trailing_safe.
            if (position.status != PositionStatus.ERROR
                    and position.remaining_volume > 0
                    and position.fast_close_trailing_stop is not None):
                position.status = PositionStatus.FAST_CLOSE_TRAILING
                position.fast_close_phase = 4

    async def _handle_fast_close_phase3(self, position: Position, current_price: float, asset_config: Dict):
        if position.fast_close_phase != 3 or position._fast_close_phase_transitioned:
            return
        should_close, close_info = self._fast_close_manager.check_phase3(position, current_price, asset_config)

        if should_close and close_info:
            position._fast_close_phase_transitioned = True
            await self._execute_fast_close_phase3(position, current_price, close_info)

    async def _handle_fast_close_trailing(self, position: Position, current_price: float, asset_config: Dict):
        await self._update_fast_close_trailing_safe(position, current_price, asset_config)

    async def _update_fast_close_trailing_safe(
        self,
        position: Position,
        current_price: float,
        asset_config: Dict[str, Any]
    ) -> None:
        trail_pct = asset_config.get('trailing_stop_pct', 0.35)

        # Защита от None: если по какой-то причине поля не инициализированы,
        # инициализируем их здесь по текущей цене и стоп-лоссу.
        if position.fast_close_trailing_stop is None:
            if position.side == 'buy':
                position.fast_close_trailing_stop = current_price * (1 - trail_pct / 100)
            else:
                position.fast_close_trailing_stop = current_price * (1 + trail_pct / 100)
        if position.fast_close_trailing_highest is None:
            position.fast_close_trailing_highest = current_price
        if position.fast_close_trailing_lowest is None:
            position.fast_close_trailing_lowest = current_price

        if position.side == 'buy':
            if current_price > position.fast_close_trailing_highest:
                position.fast_close_trailing_highest = current_price
                new_stop = current_price * (1 - trail_pct / 100)
                if new_stop > position.fast_close_trailing_stop:
                    position.fast_close_trailing_stop = new_stop
                    stop_side = 'sell'
                    new_order = await retry_async(
                        self.exchange.create_or_update_stop_loss,
                        symbol=position.symbol,
                        side=stop_side,
                        amount=position.remaining_volume,
                        stop_price=new_stop,
                        existing_order_id=position.stop_order_id,
                        max_attempts=3,
                        base_delay=0.5
                    )
                    if new_order:
                        position.stop_order_id = new_order.id
                        position.stop_loss = new_stop
                        trail = await self._get_active_trailing_for_parent(position.id)
                        if trail:
                            trail.trailing_order_id = new_order.id
                    else:
                        logger.error(f"Не удалось обновить стоп Fast Close для {position.symbol}")
            if current_price <= position.fast_close_trailing_stop:
                logger.info(f"🔔 FAST CLOSE {position.symbol}: цена достигла стопа {position.fast_close_trailing_stop:.6f}, ожидаем событие от биржи")
                return
        else:
            if current_price < position.fast_close_trailing_lowest:
                position.fast_close_trailing_lowest = current_price
                new_stop = current_price * (1 + trail_pct / 100)
                if new_stop < position.fast_close_trailing_stop:
                    position.fast_close_trailing_stop = new_stop
                    stop_side = 'buy'
                    new_order = await retry_async(
                        self.exchange.create_or_update_stop_loss,
                        symbol=position.symbol,
                        side=stop_side,
                        amount=position.remaining_volume,
                        stop_price=new_stop,
                        existing_order_id=position.stop_order_id,
                        max_attempts=3,
                        base_delay=0.5
                    )
                    if new_order:
                        position.stop_order_id = new_order.id
                        position.stop_loss = new_stop
                        trail = await self._get_active_trailing_for_parent(position.id)
                        if trail:
                            trail.trailing_order_id = new_order.id
                    else:
                        logger.error(f"Не удалось обновить стоп Fast Close для {position.symbol}")
            if current_price >= position.fast_close_trailing_stop:
                logger.info(f"🔔 FAST CLOSE {position.symbol}: цена достигла стопа {position.fast_close_trailing_stop:.6f}, ожидаем событие от биржи")
                return

    async def _check_fast_close(self, position: Position, current_price: float):

        asset_config = self._fast_close_manager.get_asset_config(position.symbol)

        if position.status == PositionStatus.FAST_CLOSE_PHASE1:
            should_early_exit, reason = self._fast_close_manager.check_early_exit(position, current_price, asset_config)
            if should_early_exit:
                await self._execute_early_exit(position, current_price, reason)
                return

        if position.status == PositionStatus.FAST_CLOSE_PHASE1:
            await self._handle_fast_close_phase1(position, current_price, asset_config)
            return
        elif position.status == PositionStatus.FAST_CLOSE_PHASE2:
            await self._handle_fast_close_phase2(position, current_price, asset_config)
            return
        elif position.status == PositionStatus.FAST_CLOSE_PHASE3:
            await self._handle_fast_close_phase3(position, current_price, asset_config)
            return
        elif position.status == PositionStatus.FAST_CLOSE_TRAILING:
            await self._handle_fast_close_trailing(position, current_price, asset_config)
            return

        if position.status == PositionStatus.OPEN:
            move_from_entry = self._fast_close_manager.calculate_move_percent(
                position.entry_price, current_price, position.side
            )
            elapsed_since_entry = time.time() - position.created_at

            max_time_seconds = asset_config['phase1_max_ms'] / 1000.0
            target_pct = asset_config['phase1_target_pct']
            if move_from_entry >= target_pct and elapsed_since_entry <= max_time_seconds:
                logger.info(f"⚡ FAST CLOSE АКТИВАЦИЯ {position.symbol}: "
                           f"движение {move_from_entry:.2f}% за {elapsed_since_entry:.1f}с "
                           f"(лимит: {target_pct}% за {max_time_seconds}с)")
                await self._activate_fast_close(position, current_price, asset_config, from_tp1=False)

    async def _check_weakness_after_tp1(self, position: Position, current_price: float):
        if not position.tp1_hit_time:
            return

        entry = position.entry_price
        threshold = self.weakness_return_threshold

        if position.side == 'buy':
            is_near_entry = (current_price >= entry and
                            current_price <= entry * (1 + threshold))
        else:
            is_near_entry = (current_price <= entry and
                            current_price >= entry * (1 - threshold))

        if not is_near_entry:
            if position.weakness_check_started is not None:
                logger.debug(f"⚠️ {position.symbol}: Цена вышла из зоны входа, сброс слабости")
                position.weakness_check_started = None
                position._weakness_check_started_monotonic = None
                position.weakness_activation_price = None
            return

        if position.weakness_check_started is None:
            position.weakness_check_started = time.time()
            position._weakness_check_started_monotonic = time.monotonic()
            position.weakness_activation_price = current_price

            logger.warning(f"{ConsoleColors.YELLOW}⚠️ СЛАБОСТЬ (после TP1) {position.symbol}: АКТИВАЦИЯ!{ConsoleColors.RESET}")
            logger.info(f"   Цена входа: {entry:.6f}, таймер: {self.weakness_timer_seconds} сек")
            return

        elapsed = time.monotonic() - position._weakness_check_started_monotonic
        if elapsed >= self.weakness_timer_seconds:
            logger.warning(f"{ConsoleColors.RED_BRIGHT}⏰ {position.symbol}: Цена в зоне {elapsed:.1f} сек! Закрытие по слабости!{ConsoleColors.RESET}")
            await self._close_with_weakness(position, current_price)

    async def _check_weakness_before_tp1(self, position: Position, current_price: float):
        if not self.weakness_pre_tp1_enabled:
            return

        entry = position.entry_price
        threshold = self.weakness_pre_tp1_return_threshold

        if position.side == 'buy':
            is_in_entry_zone = (current_price >= entry and
                                current_price <= entry * (1 + threshold))
        else:
            is_in_entry_zone = (current_price <= entry and
                                current_price >= entry * (1 - threshold))

        if not is_in_entry_zone:
            position.weakness_exited_zone = True
            position.weakness_return_timer_started = None
            position._weakness_return_timer_started_monotonic = None
            return

        if not position.weakness_exited_zone:
            if position.weakness_return_timer_started is not None:
                position.weakness_return_timer_started = None
                position._weakness_return_timer_started_monotonic = None
            return

        if position.weakness_return_timer_started is None:
            position.weakness_return_timer_started = time.time()
            position._weakness_return_timer_started_monotonic = time.monotonic()

            logger.warning(f"{ConsoleColors.CYAN}⚠️ СЛАБОСТЬ (до TP1) {position.symbol}: ВОЗВРАТ В ЗОНУ!{ConsoleColors.RESET}")
            logger.info(f"   Таймер: {self.weakness_pre_tp1_timer_seconds // 60} минут до подтяжки стопа")
            return

        elapsed = time.monotonic() - position._weakness_return_timer_started_monotonic

        if elapsed >= self.weakness_pre_tp1_timer_seconds:
            logger.warning(f"{ConsoleColors.YELLOW}📉 {position.symbol}: ЗАСТОЙ {elapsed//60:.0f} мин! Подтягиваем стоп-лосс{ConsoleColors.RESET}")
            await self._pull_stop_loss_closer(position, current_price)

            position.weakness_exited_zone = False
            position.weakness_return_timer_started = None
            position._weakness_return_timer_started_monotonic = None
            return

        remaining = int(self.weakness_pre_tp1_timer_seconds - elapsed)
        if remaining > 0 and (remaining % 60 == 0 or remaining < 30):
            logger.debug(f"⏱️ {position.symbol}: До подтяжки стопа: {remaining//60} мин")

    def _validate_stop_update(self, current_stop: float, new_stop: float, side: str, entry_price: float, current_price: float) -> Tuple[bool, str]:
        # Нет старого стопа (первый BE/подтяжка) — это CREATE, а не UPDATE.
        # Проверяем только базовые инварианты, не сравниваем с нулём.
        if current_stop <= 0:
            if new_stop <= 0:
                return False, f"Новый стоп должен быть положительным: {new_stop}"
            min_distance = 0.001
            if side == 'buy':
                if new_stop >= current_price * (1 - min_distance):
                    return False, f"Новый стоп {new_stop:.6f} слишком близко к текущей цене {current_price:.6f} (мин. дистанция {min_distance*100:.2f}%)"
                if new_stop >= current_price:
                    return False, "Стоп-лосс не может быть выше или равен текущей цене для BUY"
                if new_stop > entry_price * (1 + MAX_STOP_ABOVE_ENTRY_PCT):
                    return False, f"Стоп-лосс слишком высок: {new_stop:.6f} > {entry_price * (1 + MAX_STOP_ABOVE_ENTRY_PCT):.6f}"
            else:
                if new_stop <= current_price * (1 + min_distance):
                    return False, f"Новый стоп {new_stop:.6f} слишком близко к текущей цене {current_price:.6f} (мин. дистанция {min_distance*100:.2f}%)"
                if new_stop <= current_price:
                    return False, "Стоп-лосс не может быть ниже или равен текущей цене для SELL"
                if new_stop < entry_price * (1 - MAX_STOP_ABOVE_ENTRY_PCT):
                    return False, f"Стоп-лосс слишком низок: {new_stop:.6f} < {entry_price * (1 - MAX_STOP_ABOVE_ENTRY_PCT):.6f}"
            return True, "OK (create)"

        # Старый стоп существует — стандартная ветка UPDATE.
        if abs(new_stop - current_stop) < MIN_STOP_INCREMENT_ABS:
            return False, f"Изменение слишком мало: {abs(new_stop - current_stop):.6f} < {MIN_STOP_INCREMENT_ABS}"
        pct_change = abs(new_stop - current_stop) / current_stop
        if pct_change < MIN_STOP_INCREMENT_PCT:
            return False, f"Процентное изменение слишком мало: {pct_change:.4%} < {MIN_STOP_INCREMENT_PCT:.4%}"

        min_distance = 0.001
        if side == 'buy':
            if new_stop >= current_price * (1 - min_distance):
                return False, f"Новый стоп {new_stop:.6f} слишком близко к текущей цене {current_price:.6f} (мин. дистанция {min_distance*100:.2f}%)"
            if new_stop >= current_price:
                return False, f"Стоп-лосс не может быть выше или равен текущей цене для BUY"
            if new_stop > entry_price * (1 + MAX_STOP_ABOVE_ENTRY_PCT):
                return False, f"Стоп-лосс слишком высок: {new_stop:.6f} > {entry_price * (1 + MAX_STOP_ABOVE_ENTRY_PCT):.6f}"
            if new_stop <= current_stop:
                return False, f"Новый стоп не лучше старого: {new_stop:.6f} <= {current_stop:.6f}"
        else:
            if new_stop <= current_price * (1 + min_distance):
                return False, f"Новый стоп {new_stop:.6f} слишком близко к текущей цене {current_price:.6f} (мин. дистанция {min_distance*100:.2f}%)"
            if new_stop <= current_price:
                return False, f"Стоп-лосс не может быть ниже или равен текущей цене для SELL"
            if new_stop < entry_price * (1 - MAX_STOP_ABOVE_ENTRY_PCT):
                return False, f"Стоп-лосс слишком низок: {new_stop:.6f} < {entry_price * (1 - MAX_STOP_ABOVE_ENTRY_PCT):.6f}"
            if new_stop >= current_stop:
                return False, f"Новый стоп не лучше старого: {new_stop:.6f} >= {current_stop:.6f}"
        return True, "OK"

    async def _update_stop_to_breakeven(self, position: Position, current_price: float) -> bool:
        # Возвращает True, если стоп на BE либо изменений не требуется
        # (старый стоп уже защищает позицию). Возвращает False ТОЛЬКО
        # когда мы попытались выставить/обновить стоп на бирже и
        # получили ошибку — тогда позиция фактически без защиты и
        # вызывающий код обязан перевести её в ERROR + retry.
        if position.remaining_volume <= 0:
            return True
        be_percent = self._get_breakeven_stop(position.symbol)
        if position.side == 'buy':
            new_stop = position.entry_price * (1 + be_percent)
        else:
            new_stop = position.entry_price * (1 - be_percent)

        # Различаем две ситуации:
        #   1) stop_order_id есть — реально "улучшаем" существующий стоп,
        #      применяем валидатор инкремента, старый стоп защищает.
        #   2) stop_order_id нет — ордер отсутствует на бирже (health-check
        #      не успел), валидатор не применяем (сравнивать не с чем),
        #      просто проверяем адекватность нового стопа и создаём его.
        has_live_stop = bool(position.stop_order_id)

        if has_live_stop:
            is_valid, msg = self._validate_stop_update(
                position.stop_loss, new_stop, position.side,
                position.entry_price, current_price
            )
            if not is_valid:
                # Валидатор отклонил перенос (например: новый стоп не лучше
                # старого, или шаг меньше минимального). Старый стоп жив —
                # позиция защищена, это НЕ повод для ERROR.
                logger.warning(f"Пропуск обновления стопа до безубытка для {position.symbol}: {msg}")
                return True
        else:
            # Нет живого стопа: проверяем только, что BE-стоп вообще
            # выставляем (не выше/ниже текущей цены).
            if position.side == 'buy' and new_stop >= current_price:
                logger.error(
                    f"❌ {position.symbol}: BE-стоп {new_stop:.6f} >= текущей цены "
                    f"{current_price:.6f}, выставить нельзя"
                )
                return False
            if position.side == 'sell' and new_stop <= current_price:
                logger.error(
                    f"❌ {position.symbol}: BE-стоп {new_stop:.6f} <= текущей цены "
                    f"{current_price:.6f}, выставить нельзя"
                )
                return False
            logger.warning(
                f"⚠️ {position.symbol}: stop_order_id отсутствует — "
                f"создаём BE-стоп с нуля @ {new_stop:.6f}"
            )

        stop_side = 'sell' if position.side == 'buy' else 'buy'
        try:
            new_order = await retry_async(
                self.exchange.create_or_update_stop_loss,
                symbol=position.symbol,
                side=stop_side,
                amount=position.remaining_volume,
                stop_price=new_stop,
                existing_order_id=position.stop_order_id,
                max_attempts=3,
                base_delay=0.5
            )
            if new_order and new_order.id:
                position.stop_order_id = new_order.id
                position.stop_loss = new_stop
                logger.info(f"✅ {position.symbol}: Стоп-лосс обновлён до безубытка {new_stop:.6f}")
                return True
            else:
                logger.error(
                    f"❌ {position.symbol}: Не удалось обновить стоп до "
                    f"безубытка, create_or_update_stop_loss вернул None"
                )
                return False
        except Exception as e:
            logger.error(f"❌ {position.symbol}: Ошибка обновления стопа до безубытка: {e}")
            return False

    async def _handle_partial_take_profit(
        self,
        position: Position,
        order_id: Optional[str],
        target_volume: float,
        current_price: float,
        is_tp1: bool
    ) -> bool:
        if not order_id or target_volume <= 0 or position.remaining_volume <= 0:
            return False

        try:
            order_status = await self.exchange.get_order_status(order_id, position.symbol)
        except Exception as e:
            logger.error(f"Ошибка получения статуса ордера {order_id} для {position.symbol}: {e}")
            return False

        if order_status is None:
            logger.warning(f"Ордер {order_id} не найден, пропускаем обработку")
            return False

        if order_status.status == OrderStatus.CLOSED:
            if order_status.filled and order_status.filled > 0:
                filled = order_status.filled
            elif getattr(order_status, "amount", None) and order_status.amount > 0:
                filled = order_status.amount
            else:
                filled = target_volume
                logger.warning(
                    f"⚠️ {position.symbol}: ордер {order_id} CLOSED без filled/amount, "
                    f"используем target_volume={target_volume:.4f}"
                )
            filled = min(filled, target_volume, position.remaining_volume)
            if filled <= 0:
                return False
            position.remaining_volume -= filled
            if filled > 0:
                await self._record_trade_if_needed(position, current_price, filled, full_realization=False)
            logger.info(f"✅ {position.symbol}: Ордер {order_id} полностью исполнен, закрыто {filled:.2f} USDT")

            if is_tp1:
                position.tp1_hit = True
                position.tp1_hit_time = time.time()
                position._tp1_hit_monotonic = time.monotonic()
                position.tp1_hit_price = current_price
                position.status = PositionStatus.PARTIAL_TP1
                be_ok = await self._update_stop_to_breakeven(position, current_price)
                if not be_ok:
                    logger.error(
                        f"❌ {position.symbol}: не удалось обновить стоп "
                        f"до безубытка после TP1 (CLOSED) — ERROR"
                    )
                    position.status = PositionStatus.ERROR
                    position._error_info = (
                        "tp1_breakeven_update_failed_in_partial_handler"
                    )
                    position._error_time = time.time()
                    if not position._retry_task_active:
                        position._retry_task_active = True
                        asyncio.create_task(
                            self._retry_close_error_position(position)
                        )
                    # remaining_volume уже уменьшен — обновляем аллокацию
                    await self._update_allocated_volume()
                    return False
            else:
                position.tp2_hit = True
                if position.remaining_volume > 0:
                    await self._activate_trailing(position, current_price)
                else:
                    await self._cleanup_closed_position(position, current_price, "TP2_full_after_order", filled)
            await self._update_allocated_volume()
            return True

        if order_status.status in (OrderStatus.OPEN, OrderStatus.PENDING):
            filled = order_status.filled if order_status.filled is not None else 0.0
            if filled > 0:
                if filled > position.remaining_volume:
                    filled = position.remaining_volume
                position.remaining_volume -= filled
                if filled > 0:
                    await self._record_trade_if_needed(position, current_price, filled, full_realization=False)
                logger.info(f"📊 {position.symbol}: Частичное исполнение {order_id}: {filled:.2f} USDT, остаток {position.remaining_volume:.2f}")

                cancel_ok = await self._cancel_order_safe(
                    order_id, position.symbol, "TP_partial"
                )
                if not cancel_ok:
                    logger.error(
                        f"❌ {position.symbol}: не удалось отменить частично "
                        f"исполненный TP-ордер {order_id} — переводим в ERROR"
                    )
                    position.status = PositionStatus.ERROR
                    position._error_info = f"tp_partial_cancel_failed_{order_id}"
                    position._error_time = time.time()
                    if not position._retry_task_active:
                        position._retry_task_active = True
                        asyncio.create_task(self._retry_close_error_position(position))
                    await self._update_allocated_volume()
                    return False

                actual_closed = 0.0  # явная инициализация
                remaining_target = target_volume - filled
                if remaining_target > 0 and position.remaining_volume > 0:
                    close_side = 'sell' if position.side == 'buy' else 'buy'
                    actual_closed = await self._close_market_partial(
                        position.symbol, close_side, min(remaining_target, position.remaining_volume),
                        reduce_only=True, timeout=2
                    )
                    if actual_closed > 0:
                        position.remaining_volume -= actual_closed
                        if actual_closed > 0:
                            await self._record_trade_if_needed(position, current_price, actual_closed, full_realization=False)
                        logger.info(f"💰 {position.symbol}: Добивка рыночным ордером закрыла {actual_closed:.2f} USDT")
                    else:
                        logger.error(
                            f"❌ {position.symbol}: не удалось добить остаток TP "
                            f"({remaining_target:.2f} USDT) — переводим в ERROR"
                        )
                        position.status = PositionStatus.ERROR
                        position._error_info = "tp_partial_dobivka_failed"
                        position._error_time = time.time()
                        if not position._retry_task_active:
                            position._retry_task_active = True
                            asyncio.create_task(
                                self._retry_close_error_position(position)
                            )
                        await self._update_allocated_volume()
                        return False

                if is_tp1:
                    position.tp1_hit = True
                    position.tp1_hit_time = time.time()
                    position._tp1_hit_monotonic = time.monotonic()
                    position.tp1_hit_price = current_price
                    position.status = PositionStatus.PARTIAL_TP1
                    be_ok = await self._update_stop_to_breakeven(position, current_price)
                    if not be_ok:
                        logger.error(
                            f"❌ {position.symbol}: не удалось обновить стоп "
                            f"до безубытка после TP1 (OPEN) — ERROR"
                        )
                        position.status = PositionStatus.ERROR
                        position._error_info = (
                            "tp1_breakeven_update_failed_in_partial_handler"
                        )
                        position._error_time = time.time()
                        if not position._retry_task_active:
                            position._retry_task_active = True
                            asyncio.create_task(
                                self._retry_close_error_position(position)
                            )
                        await self._update_allocated_volume()
                        return False
                else:
                    position.tp2_hit = True
                    if position.remaining_volume > 0:
                        await self._activate_trailing(position, current_price)
                    else:
                        total_closed = filled + actual_closed
                        await self._cleanup_closed_position(
                            position, current_price,
                            "TP2_full_after_partial", total_closed
                        )
                await self._update_allocated_volume()
                return True
            else:
                return True

        logger.warning(f"Ордер {order_id} для {position.symbol} имеет статус {order_status.status}, пропускаем")
        return False

    async def _pull_stop_loss_closer(self, position: Position, current_price: float):
        pull_pct = self.weakness_pre_tp1_pull_stop_pct
        old_stop = position.stop_loss

        if position.side == 'buy':
            new_stop_loss = position.entry_price * (1 - pull_pct)
        else:
            new_stop_loss = position.entry_price * (1 + pull_pct)

        is_valid, validation_msg = self._validate_stop_update(
            old_stop, new_stop_loss, position.side, position.entry_price, current_price
        )
        if not is_valid:
            logger.debug(f"ℹ️ {position.symbol}: Пропускаем подтяжку стоп-лосса: {validation_msg}")
            return

        position.stop_loss = new_stop_loss

        stop_side = 'sell' if position.side == 'buy' else 'buy'
        try:
            new_stop_order = await asyncio.wait_for(
                retry_async(
                    self.exchange.create_or_update_stop_loss,
                    symbol=position.symbol,
                    side=stop_side,
                    amount=position.remaining_volume,
                    stop_price=new_stop_loss,
                    existing_order_id=position.stop_order_id,
                    max_attempts=3,
                    base_delay=0.5
                ),
                timeout=10.0
            )
            if new_stop_order:
                position.stop_order_id = new_stop_order.id
                logger.info(f"✅ {position.symbol}: Стоп-лосс успешно обновлён")
            else:
                position.stop_loss = old_stop
                logger.error(f"❌ {position.symbol}: Не удалось обновить стоп-лосс, откат к {old_stop:.6f}")
                position.status = PositionStatus.ERROR
                position._error_info = "pull_stop_loss_closer_failed"
                position._error_time = time.time()
                if not position._retry_task_active:
                    position._retry_task_active = True
                    asyncio.create_task(self._retry_close_error_position(position))
        except Exception as e:
            position.stop_loss = old_stop
            logger.error(f"❌ Исключение при обновлении стопа для {position.symbol}: {e}")
            position.status = PositionStatus.ERROR
            position._error_info = f"pull_stop_loss_exception: {e}"
            position._error_time = time.time()
            if not position._retry_task_active:
                position._retry_task_active = True
                asyncio.create_task(self._retry_close_error_position(position))

    async def _close_with_weakness(self, position: Position, current_price: float):
        await self._cancel_order_safe(position.stop_order_id, position.symbol, "stop_loss")
        await self._cancel_order_safe(position.tp1_order_id, position.symbol, "TP1")
        await self._cancel_order_safe(position.tp2_order_id, position.symbol, "TP2")
        position.stop_order_id = None
        position.tp1_order_id = None
        position.tp2_order_id = None

        volume = position.remaining_volume
        close_side = 'sell' if position.side == 'buy' else 'buy'

        if position.side == 'buy':
            limit_price = current_price * (1 - self.weakness_close_offset)
        else:
            limit_price = current_price * (1 + self.weakness_close_offset)

        logger.info(f"🔒 СЛАБОСТЬ {position.symbol}: Попытка закрытия {volume:.2f} USDT")
        logger.info(f"   Лимитный ордер: {close_side} {limit_price:.6f}")

        closed_volume = await self._close_volume_universal(
            position.symbol, close_side, volume,
            position=position,
            reduce_only=True, timeout=2, limit_offset=self.weakness_close_offset
        )

        if closed_volume > 0:
            position.remaining_volume -= closed_volume

        if closed_volume >= volume * 0.99:
            logger.info(f"✅ {position.symbol}: Позиция полностью закрыта (лимитный + добивание)")
            await self._finalize_weakness_close(position, current_price, closed_volume)
        else:
            if closed_volume > 0:
                logger.warning(f"⚠️ {position.symbol}: Частичное закрытие по слабости: закрыто {closed_volume:.2f}, осталось {position.remaining_volume:.2f} USDT")
            else:
                logger.warning(f"⚠️ {position.symbol}: Не удалось закрыть ни одного USDT по слабости")

            if position.remaining_volume > 0:
                stop_side = 'sell' if position.side == 'buy' else 'buy'
                new_stop = await self.exchange.create_stop_loss_order(
                    position.symbol, stop_side, position.remaining_volume, position.stop_loss
                )
                if new_stop:
                    position.stop_order_id = new_stop.id
                position.status = PositionStatus.OPEN
            else:
                await self._finalize_weakness_close(position, current_price, closed_volume)

    async def _record_weakness_close(self, position: Position, current_price: float, closed_volume: float):
        if position.side == 'buy':
            pnl_percent = (current_price - position.entry_price) / position.entry_price * 100
        else:
            pnl_percent = (position.entry_price - current_price) / position.entry_price * 100

        pnl_usdt = (pnl_percent / 100) * closed_volume

        trade = TradeRecord(
            timestamp=time.time(),
            symbol=position.symbol,
            side=position.side,
            entry_price=position.entry_price,
            exit_price=current_price,
            volume=closed_volume,
            pnl_percent=pnl_percent,
            pnl_usdt=pnl_usdt
        )

        if self.event_bus:
            await self.event_bus.publish('trade_closed', trade=trade)

        if self.symbol_trade_tracker:
            breakeven_activated = False
            if position.side == 'buy':
                if position.stop_loss > position.entry_price:
                    breakeven_activated = True
            else:
                if position.stop_loss < position.entry_price:
                    breakeven_activated = True

            await self.symbol_trade_tracker.record_trade_closed(
                symbol=position.symbol,
                pnl_percent=pnl_percent,
                tp1_hit=position.tp1_hit,
                tp2_hit=position.tp2_hit,
                breakeven_activated=breakeven_activated,
                full_realization=False
            )

        if self.risk_manager:
            await self.risk_manager.record_trade_exit(position.symbol, position.side, pnl_percent < 0)

    async def _finalize_weakness_close(self, position: Position, current_price: float, closed_volume: float):
        await self._cleanup_closed_position(position, current_price, "weakness_close", closed_volume)

    async def _update_single_position(self, position: Position, current_price: float):
        if position.status in (PositionStatus.CLOSED, PositionStatus.TRAILING):
            return

        if position._closing_in_progress:
            logger.debug(f"Позиция {position.symbol} уже закрывается, пропускаем")
            return

        if position.status == PositionStatus.FATAL_ERROR:
            try:
                await self._close_position_immediate(position, current_price)
                lock = await self._get_lock()
                async with lock:
                    if position.id not in self.positions:
                        return
                if position.status in (PositionStatus.CLOSED, PositionStatus.ERROR):
                    return
            except Exception as e:
                logger.critical(f"Не удалось закрыть {position.symbol} даже в FATAL_ERROR: {e}")
                lock = await self._get_lock()
                async with lock:
                    if position.id in self.positions:
                        del self.positions[position.id]
                for tid, trail in list(self.trailing_positions.items()):
                    if trail.parent_id == position.id:
                        del self.trailing_positions[tid]
                logger.error(f"Позиция {position.symbol} удалена без закрытия (требуется ручное вмешательство)")
            return

        try:
            if position.status == PositionStatus.ERROR:
                if position._error_time is None:
                    position._error_time = time.time()
                if time.time() - position._error_time > 300:
                    logger.warning(f"Позиция {position.symbol} в ERROR более 5 минут, переводим в FATAL_ERROR")
                    position.status = PositionStatus.FATAL_ERROR
                    if not position._retry_task_active:
                        position._retry_task_active = True
                        asyncio.create_task(self._retry_close_error_position(position))
                return
            
            if self.fast_close_enabled and position.fast_close_phase > 0:
                await self._check_fast_close(position, current_price)
                return

            if self.fast_close_enabled and position.status == PositionStatus.OPEN:
                await self._check_fast_close(position, current_price)
                if position.fast_close_phase > 0:
                    return

            if position.status == PositionStatus.OPEN:
                await self._check_weakness_before_tp1(position, current_price)

            if position.status == PositionStatus.OPEN:
                if (position.side == 'buy' and current_price >= position.take_profit_1) or \
                   (position.side == 'sell' and current_price <= position.take_profit_1):
                    await self._on_tp1_hit(position, current_price)
                    return

            if position.status == PositionStatus.PARTIAL_TP1:
                if (position.side == 'buy' and current_price >= position.take_profit_2) or \
                   (position.side == 'sell' and current_price <= position.take_profit_2):
                    await self._on_tp2_hit(position, current_price)
                    return

            if position.status == PositionStatus.PARTIAL_TP1:
                await self._check_weakness_after_tp1(position, current_price)

            if not position.tp1_hit and self.config.alt_protection_enabled:
                await self._check_alt_early_profit(position, current_price)
                await self._check_alt_tp1_tolerance(position, current_price)

            if position.tp1_hit and self.config.alt_protection_enabled and position.remaining_volume > 0:
                await self._check_alt_post_tp1_stall(position, current_price)

            await self._check_entry_zone_touches(position, current_price)

            if time.time() - position._last_holding_check_time >= MAX_HOLDING_TIME_CHECK_INTERVAL:
                await self._check_max_holding_time(position, current_price)
                position._last_holding_check_time = time.time()

            if (position.tp1_hit and
                not position.alt_post_tp1_stall_triggered and
                not position.alt_protection_applied and
                position.remaining_volume > 0):

                move_pct = self._get_move_percent_from_entry(position, current_price)
                threshold_high = self.config.alt_post_tp1_stall_pct

                if move_pct >= threshold_high:
                    position.alt_post_tp1_stall_triggered = True
                    position.alt_post_tp1_stall_timestamp = time.time()
                    position.alt_post_tp1_stall_min_move_pct = move_pct
                    logger.info(f"🔄 {position.symbol}: Механизм 2 (post-TP1 stall) повторно активирован при загрузке")

        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"❌ Критическая ошибка при обновлении позиции {position.symbol}: {e}", exc_info=True)
            if position.status != PositionStatus.CLOSED and position.status != PositionStatus.ERROR:
                position.status = PositionStatus.ERROR
                position._error_info = f"update_position_exception: {e}"
                position._error_time = time.time()
                if not position._retry_task_active:
                    position._retry_task_active = True
                    asyncio.create_task(self._retry_close_error_position(position))

    async def _check_max_holding_time(self, position: Position, current_price: float):
        if not self.config.max_holding_time_enabled:
            return

        if position.status == PositionStatus.CLOSED:
            return

        if not position.is_holding_time_exceeded():
            remaining_seconds = position.get_holding_time_remaining_seconds()
            if remaining_seconds <= 600 and remaining_seconds > 0 and not position.holding_time_warning_logged:
                position.holding_time_warning_logged = True
                remaining_minutes = int(remaining_seconds // 60)
                elapsed_minutes = int(position.get_holding_time_seconds() // 60)
                logger.warning(f"⏰ {position.symbol}: До принудительного закрытия осталось {remaining_minutes} мин "
                              f"(время в позиции: {elapsed_minutes} мин / {self.config.max_holding_time_hours:.0f} ч)")
            return

        elapsed_minutes = position.get_holding_time_seconds() // 60
        logger.warning(f"{ConsoleColors.YELLOW}⏰ МАКСИМАЛЬНОЕ ВРЕМЯ УДЕРЖАНИЯ ПРЕВЫШЕНО для {position.symbol}!{ConsoleColors.RESET}")
        logger.info(f"   Время в позиции: {elapsed_minutes:.0f} мин / {self.config.max_holding_time_hours:.0f} ч лимит")
        logger.info(f"   Текущая цена: {current_price:.6f}, закрытие по рынку...")

        await self._close_position(position, current_price, "max_holding_time")

    async def _on_tp1_hit(self, position: Position, current_price: float):
        if position.status != PositionStatus.OPEN:
            logger.debug(f"TP1 для {position.symbol} пропущен - статус {position.status}")
            return

        if position.tp1_hit:
            return

        if position.tp1_order_id:
            target_volume = min(position.volume * self.config.tp1_close_ratio, position.remaining_volume)
            success = await self._handle_partial_take_profit(
                position, position.tp1_order_id, target_volume, current_price, is_tp1=True
            )
            if success:
                return
            # Если _handle_partial_take_profit перевёл позицию в ERROR
            # (не удалось отменить частично исполненный ордер), НЕ продолжаем
            # рыночное закрытие — этим уже занимается _retry_close_error_position.
            if position.status == PositionStatus.ERROR:
                logger.warning(
                    f"⚠️ {position.symbol}: позиция в ERROR после TP1-обработки, "
                    f"пропускаем рыночное закрытие (retry уже запущен)"
                )
                return
            await self._cancel_order_safe(position.tp1_order_id, position.symbol, "TP1")
            position.tp1_order_id = None

        close_volume = min(position.volume * self.config.tp1_close_ratio, position.remaining_volume)
        if close_volume <= 0:
            return

        close_side = 'sell' if position.side == 'buy' else 'buy'
        actual_closed = await self._close_market_partial(
            position.symbol, close_side, close_volume, reduce_only=True, timeout=2
        )
        if actual_closed <= 0:
            logger.warning(f"⚠️ {position.symbol}: Не удалось закрыть TP1 часть")
            return

        position.remaining_volume -= actual_closed

        if actual_closed > 0:
            if position.remaining_volume > 0:
                await self._record_trade_if_needed(
                    position, current_price, actual_closed, full_realization=False
                )
            else:
                await self._record_trade_if_needed(
                    position, current_price, actual_closed, full_realization=True
                )

        position.tp1_hit = True
        position.tp1_hit_time = time.time()
        position._tp1_hit_monotonic = time.monotonic()
        position.tp1_hit_price = current_price
        position.status = PositionStatus.PARTIAL_TP1

        success = await self._update_stop_to_breakeven(position, current_price)
        if not success:
            logger.error(f"❌ {position.symbol}: Не удалось обновить стоп до безубытка при TP1")
            position.status = PositionStatus.ERROR
            position._error_info = "tp1_breakeven_update_failed"
            position._error_time = time.time()
            if not position._retry_task_active:
                position._retry_task_active = True
                asyncio.create_task(self._retry_close_error_position(position))
            return

        if position.remaining_volume <= 0:
            await self._cleanup_closed_position(position, current_price, "TP1_full", actual_closed)

        logger.info(f"🎯 TP1 сработал для {position.symbol} | Цена: {current_price:.4f} | Закрыто: {actual_closed:.2f} | Остаток: {position.remaining_volume:.2f}")
        await self._update_allocated_volume()

    async def _on_tp2_hit(self, position: Position, current_price: float):
        if position.status != PositionStatus.PARTIAL_TP1:
            logger.debug(f"TP2 для {position.symbol} пропущен - статус {position.status}")
            return

        if position.tp2_hit:
            return

        if position.tp2_order_id:
            target_volume = min(position.volume * self.config.tp2_close_ratio, position.remaining_volume)
            success = await self._handle_partial_take_profit(
                position, position.tp2_order_id, target_volume, current_price, is_tp1=False
            )
            if success:
                return
            if position.status == PositionStatus.ERROR:
                logger.warning(
                    f"⚠️ {position.symbol}: позиция в ERROR после TP2-обработки, "
                    f"пропускаем рыночное закрытие (retry уже запущен)"
                )
                return
            await self._cancel_order_safe(position.tp2_order_id, position.symbol, "TP2")
            position.tp2_order_id = None

        close_volume = min(position.volume * self.config.tp2_close_ratio, position.remaining_volume)
        if close_volume <= 0:
            if position.remaining_volume > 0:
                await self._activate_trailing(position, current_price)
            else:
                await self._cleanup_closed_position(position, current_price, "TP2_no_volume", 0)
            return

        close_side = 'sell' if position.side == 'buy' else 'buy'
        actual_closed = await self._close_market_partial(
            position.symbol, close_side, close_volume, reduce_only=True, timeout=2
        )
        if actual_closed <= 0:
            logger.warning(f"⚠️ {position.symbol}: Не удалось закрыть TP2 часть")
            return

        position.remaining_volume -= actual_closed

        if actual_closed > 0:
            if position.remaining_volume > 0:
                await self._record_trade_if_needed(
                    position, current_price, actual_closed, full_realization=False
                )
            else:
                await self._record_trade_if_needed(
                    position, current_price, actual_closed, full_realization=True
                )

        position.tp2_hit = True

        if position.remaining_volume > 0:
            await self._activate_trailing(position, current_price)
        else:
            await self._cleanup_closed_position(
                position, current_price, "TP2_full_market", actual_closed
            )

        logger.info(f"🎯 TP2 сработал для {position.symbol} | Цена: {current_price:.4f} | Закрыто: {actual_closed:.2f} | Остаток: {position.remaining_volume:.2f}")
        await self._update_allocated_volume()

    async def _activate_trailing(self, position: Position, current_price: float):
        if position.remaining_volume <= 0:
            logger.debug(f"Пропуск активации трейлинга для {position.symbol}: объём = 0")
            return

        old_order_id = position.stop_order_id
        if old_order_id:
            cancelled = await self._force_cancel_orders(position.symbol, [old_order_id])
            if not cancelled:
                logger.warning(f"Не удалось отменить стоп-ордер {old_order_id} для {position.symbol}, отменяем все ордера")
                try:
                    await self.exchange.cancel_all_orders(position.symbol)
                    logger.info(f"Все ордера для {position.symbol} отменены")
                except Exception as e:
                    logger.error(f"Не удалось отменить все ордера для {position.symbol}: {e}")
                    position.status = PositionStatus.ERROR
                    position._error_info = f"cancel_all_failed: {e}"
                    position._error_time = time.time()
                    if not position._retry_task_active:
                        position._retry_task_active = True
                        asyncio.create_task(self._retry_close_error_position(position))
                    return
        else:
            try:
                await self.exchange.cancel_all_orders(position.symbol)
                logger.info(f"Все ордера для {position.symbol} отменены (при активации трейлинга)")
            except Exception as e:
                logger.warning(f"Не удалось отменить все ордера для {position.symbol}: {e}")

        lock = await self._get_lock()
        async with lock:
            for t in self.trailing_positions.values():
                if t.parent_id == position.id and t.closed_at is None:
                    logger.warning(f"⚠️ Трейлинг для {position.symbol} уже существует, пропуск")
                    return

        step = self._get_trailing_step(position.symbol)

        if position.side == 'buy':
            current_stop = current_price * (1 - step)
            highest_price = current_price
            lowest_price = position.entry_price
        else:
            current_stop = current_price * (1 + step)
            highest_price = position.entry_price
            lowest_price = current_price

        stop_side = 'sell' if position.side == 'buy' else 'buy'

        stop_order = None
        try:
            stop_order = await asyncio.wait_for(
                retry_async(
                    self.exchange.create_or_update_stop_loss,
                    symbol=position.symbol,
                    side=stop_side,
                    amount=position.remaining_volume,
                    stop_price=current_stop,
                    existing_order_id=None,
                    max_attempts=3,
                    base_delay=0.5
                ),
                timeout=10.0
            )
        except Exception as e:
            logger.error(f"❌ Ошибка создания стоп-лосса для трейлинга {position.symbol}: {e}")
            await self._close_fast_close_remainder(position, current_price, "trailing_stop_create_failed")
            return

        if not stop_order or not stop_order.id:
            logger.error(f"❌ Не удалось создать стоп-лосс для трейлинга {position.symbol}")
            await self._close_fast_close_remainder(position, current_price, "trailing_stop_create_failed")
            return

        async with lock:
            for t in self.trailing_positions.values():
                if t.parent_id == position.id and t.closed_at is None:
                    logger.warning(f"⚠️ Трейлинг для {position.symbol} уже существует (двойная проверка), пропуск")
                    return

            trailing_pos = TrailingPosition(
                id=f"trail_{position.id}_{int(time.time())}_{uuid.uuid4().hex[:4]}",
                parent_id=position.id,
                symbol=position.symbol,
                side=position.side,
                entry_price=position.entry_price,
                volume=position.remaining_volume,
                current_stop=current_stop,
                step=step,
                highest_price=highest_price,
                lowest_price=lowest_price,
                trailing_order_id=stop_order.id,
                parent_tp1_hit=position.tp1_hit,
                parent_tp2_hit=position.tp2_hit,
                parent_fast_close_phase=position.fast_close_phase
            )

            position.stop_loss = current_stop
            self.trailing_positions[trailing_pos.id] = trailing_pos

            position.remaining_volume = 0
            position.volume = 0
            position.status = PositionStatus.TRAILING
            position._trade_recorded = True
            position.stop_order_id = None
            position.tp1_order_id = None
            position.tp2_order_id = None
            position.stop_loss = current_stop

        if self.risk_manager:
            await self.risk_manager.record_profit_event('trailing_started')

        logger.info(f"📈 Активирован трейлинг для {position.symbol} | Стоп: {current_stop:.6f} | Order ID: {stop_order.id}")

    async def _emergency_close_remainder_for_trail(self, trail_pos: TrailingPosition, current_price: float):
        if trail_pos.is_closing:
            return

        # Единый symbol-лок с _update_trailing_position (вместо trail_{id}),
        # чтобы исключить гонку при параллельном health-check.
        lock = await self._get_symbol_lock(trail_pos.symbol)
        async with lock:
            trail_pos.is_closing = True
            try:
                if trail_pos.trailing_order_id:
                    await self._cancel_order_safe(trail_pos.trailing_order_id, trail_pos.symbol, "trailing_stop")
                    trail_pos.trailing_order_id = None

                logger.warning(f"🚨 Аварийное закрытие трейлинга {trail_pos.symbol} ({trail_pos.volume:.2f} USDT)")

                close_side = 'sell' if trail_pos.side == 'buy' else 'buy'
                actual = await self._close_market_partial(
                    trail_pos.symbol, close_side, trail_pos.volume,
                    reduce_only=True, timeout=2
                )
                if actual > 0:
                    logger.info(f"✅ Трейлинг {trail_pos.symbol} аварийно закрыт")
                    trail_pos.closed_at = time.time()
                    await self._record_trade_for_trailing(trail_pos, current_price, actual)
                    self.trailing_positions.pop(trail_pos.id, None)
                    parent = self.positions.get(trail_pos.parent_id)
                    if parent and parent.status == PositionStatus.TRAILING:
                        parent._retry_task_active = False
                        logger.debug(f"Родитель {parent.symbol} ожидает удаления")
                else:
                    logger.error(f"❌ Не удалось аварийно закрыть трейлинг {trail_pos.symbol}!")
            except Exception as e:
                logger.error(f"❌ Ошибка в _emergency_close_remainder_for_trail для {trail_pos.symbol}: {e}")
            finally:
                trail_pos.is_closing = False


# ==============================================================================
# УПРАВЛЕНИЕ КАПИТАЛОМ
# ==============================================================================

@dataclass
class CapitalSnapshot:
    timestamp: float
    capital: float
    equity: float


class CapitalManager:
    STATE_FILE = os.path.join(BASE_DIR, "capital_manager_state.json")
    HISTORY_FILE = os.path.join(BASE_DIR, "capital_history.json")
    HISTORY_HOURS = 48

    def __init__(self, exchange, initial_capital: float = None):
        self.exchange = exchange
        self.initial_capital = initial_capital
        self.current_capital = initial_capital
        self.current_equity = initial_capital
        self.capital_history: deque = deque(maxlen=2400)
        self.equity_history: deque = deque(maxlen=2400)
        self._last_snapshot_time: float = 0
        self._snapshot_interval: float = 60.0
        self.trade_history: List[TradeRecord] = []
        self.calendar_stats: Dict[str, Dict] = {}
        self._lock = None
        self._load_state()
        self._load_history()
        self._sync_failure_count = 0
        self._last_sync_time = 0
        self._sync_backoff_seconds = 1.0
        self._max_backoff_seconds = 120
        self._last_successful_sync = time.time()
        self._cached_balance = {'total': initial_capital or 0, 'free': initial_capital or 0, 'used': 0, 'unrealized_pnl': 0}
        self._balance_sync_critical = False

    async def _get_lock(self):
        if self._lock is None:
            self._lock = await GlobalLockManager.get_lock('capital')
        return self._lock

    async def _save_state(self):
        state = {
            'current_capital': self.current_capital,
            'initial_capital': self.initial_capital,
            'trade_history': [{'timestamp': t.timestamp, 'symbol': t.symbol, 'side': t.side, 'pnl_percent': t.pnl_percent, 'pnl_usdt': t.pnl_usdt} for t in self.trade_history[-100:]]
        }
        await async_atomic_json_dump(state, self.STATE_FILE)

    def _save_state_sync(self):
        state = {
            'current_capital': self.current_capital,
            'initial_capital': self.initial_capital,
            'trade_history': [{'timestamp': t.timestamp, 'symbol': t.symbol, 'side': t.side, 'pnl_percent': t.pnl_percent, 'pnl_usdt': t.pnl_usdt} for t in self.trade_history[-100:]]
        }
        atomic_json_dump_with_backup(state, self.STATE_FILE)

    def _load_state(self):
        state = safe_json_load(self.STATE_FILE)
        if state is None:
            return
        try:
            self.current_capital = state.get('current_capital', self.initial_capital)
            self.initial_capital = state.get('initial_capital', self.initial_capital)
            for t in state.get('trade_history', []):
                self.trade_history.append(TradeRecord(
                    timestamp=t.get('timestamp', time.time()),
                    symbol=t.get('symbol', ''),
                    side=t.get('side', ''),
                    entry_price=0.0,
                    exit_price=0.0,
                    volume=0.0,
                    pnl_percent=float(t.get('pnl_percent', 0.0)),
                    pnl_usdt=float(t.get('pnl_usdt', 0.0))
                ))
        except (json.JSONDecodeError, KeyError, ValueError) as e:
            logger.error(f"Ошибка загрузки состояния капитала: {e}. Будут использованы значения по умолчанию.")
            self.current_capital = self.initial_capital
            self.trade_history = []
            try:
                os.rename(self.STATE_FILE, self.STATE_FILE + '.corrupted')
                logger.warning(f"Повреждённый файл переименован в {self.STATE_FILE}.corrupted")
            except Exception:
                pass
        except Exception as e:
            logger.error(f"Неизвестная ошибка загрузки состояния: {e}")
            self.current_capital = self.initial_capital
            self.trade_history = []

    def _save_history_sync(self):
        for attempt in range(3):
            try:
                state = {
                    'capital_history': [(ts, cap) for ts, cap in self.capital_history],
                    'equity_history': [(ts, eq) for ts, eq in self.equity_history],
                    'last_snapshot_time': self._last_snapshot_time,
                }
                atomic_json_dump_with_backup(state, self.HISTORY_FILE)
                return
            except Exception as e:
                logger.error(f"Ошибка сохранения истории капитала (попытка {attempt+1}): {e}")
                time.sleep(1 * (attempt + 1))
        logger.error("Не удалось сохранить историю капитала после 3 попыток")

    def _load_history(self):
        state = safe_json_load(self.HISTORY_FILE)
        if state is None:
            return
        try:
            self.capital_history = deque(state.get('capital_history', []), maxlen=2400)
            self.equity_history = deque(state.get('equity_history', []), maxlen=2400)
            self._last_snapshot_time = state.get('last_snapshot_time', 0)
            logger.info(f"Загружена история капитала: {len(self.capital_history)} записей")
        except Exception as e:
            logger.error(f"Ошибка загрузки истории капитала: {e}")

    async def _update_capital_snapshot_async(self):
        now = time.time()
        if now - self._last_snapshot_time < self._snapshot_interval:
            return
        self._last_snapshot_time = now
        self.capital_history.append((now, self.current_capital))
        self.equity_history.append((now, self.current_equity))
        cutoff = now - self.HISTORY_HOURS * 3600
        while self.capital_history and self.capital_history[0][0] < cutoff:
            self.capital_history.popleft()
        while self.equity_history and self.equity_history[0][0] < cutoff:
            self.equity_history.popleft()
        await asyncio.to_thread(self._save_history_sync)

    async def sync_with_exchange(self):
        lock = await self._get_lock()
        need_save = False
        async with lock:
            now = time.time()
            if self._sync_failure_count > 0 and now - self._last_successful_sync > 3600:
                logger.warning("Кэш баланса устарел (более 1 часа), принудительный запрос...")
                try:
                    balance = await asyncio.wait_for(
                        self.exchange.get_account_balance(),
                        timeout=30.0
                    )
                    if balance and balance.get('total', 0) > 0:
                        old = self.current_capital
                        self.current_capital = balance['total']
                        self._cached_balance = balance
                        self._last_successful_sync = now
                        self._sync_failure_count = 0
                        self._sync_backoff_seconds = 1.0
                        self._balance_sync_critical = False
                        need_save = True
                        logger.info("Баланс успешно обновлён принудительно")
                    else:
                        raise RuntimeError("Balance sync critical: unable to fetch balance, no fresh balance for over 1 hour")
                except Exception as e:
                    logger.error(f"Принудительный запрос баланса не удался: {e}")
                    self._sync_failure_count = 999
                    self._balance_sync_critical = True
                    raise RuntimeError("Balance sync critical: no fresh balance for over 1 hour")

            if self._sync_failure_count > 0:
                if now - self._last_sync_time < self._sync_backoff_seconds:
                    logger.debug(f"Пропуск синхронизации: backoff активен ({self._sync_backoff_seconds:.1f}с)")
                    return
            self._last_sync_time = now
            try:
                if hasattr(self.exchange, 'get_account_balance_safe'):
                    balance = await self.exchange.get_account_balance_safe()
                else:
                    balance = await self.exchange.get_account_balance()
                if balance and balance.get('total', 0) > 0:
                    old_failure_count = self._sync_failure_count
                    old_capital = self.current_capital
                    self._sync_failure_count = 0
                    self._sync_backoff_seconds = 1.0
                    self.current_capital = balance['total']
                    self._cached_balance = balance
                    self._last_successful_sync = now
                    self._balance_sync_critical = False
                    if abs(self.current_capital - old_capital) > 0.01:
                        need_save = True
                    if old_failure_count > 0:
                        logger.info(f"✅ Синхронизация баланса восстановлена после {old_failure_count} ошибок")
                    await self._update_capital_snapshot_async()
                    self._update_calendar_stats()
                    if old_capital > 0 and abs(self.current_capital - old_capital) > old_capital * 0.05:
                        logger.info(
                            f"💰 Значительное изменение баланса: {old_capital:.2f} → "
                            f"{self.current_capital:.2f} USDT"
                        )
                else:
                    self._sync_failure_count += 1
                    self._sync_backoff_seconds = min(self._max_backoff_seconds, self._sync_backoff_seconds * 1.5)
                    if self._sync_failure_count >= 5 and self._cached_balance.get('total', 0) > 0:
                        logger.warning(f"⚠️ {self._sync_failure_count} ошибок, продолжаем с кэшем: {self._cached_balance.get('total', 0):.2f} USDT")
                        self._sync_failure_count = 5
            except Exception as e:
                await self._handle_sync_error(str(e))
        if need_save:
            await self._save_state()

    async def _handle_sync_error(self, error_msg: str, balance=None):
        lock = await self._get_lock()
        async with lock:
            self._sync_failure_count += 1
            self._sync_backoff_seconds = min(
                self._max_backoff_seconds,
                self._sync_backoff_seconds * 2
            )
            logger.error(f"❌ Ошибка синхронизации баланса (попытка {self._sync_failure_count}): {error_msg}")
            logger.warning(f"   Следующая синхронизация не ранее чем через {self._sync_backoff_seconds:.0f} секунд")
            if self._sync_failure_count >= 3:
                logger.warning(f"⚠️ Используем кэшированный баланс от {time.strftime('%H:%M:%S', time.localtime(self._last_successful_sync))}")
                logger.warning(f"   Кэшированный баланс: {self._cached_balance.get('total', 0):.2f} USDT")
            if self._sync_failure_count >= 5:
                self._balance_sync_critical = True
                logger.error(f"⚠️ КРИТИЧЕСКО: {self._sync_failure_count} ошибок синхронизации подряд!")
                logger.error(f"   Бот продолжает работу с последним известным балансом: {self.current_capital:.2f} USDT")
                stale_seconds = time.time() - self._last_successful_sync
                if stale_seconds > 3600:
                    logger.error(f"🚨 БАЛАНС НЕ ОБНОВЛЯЛСЯ {stale_seconds//60:.0f} МИНУТ!")
                    logger.error(f"   Возможно, биржа недоступна. Проверьте соединение и API ключи.")
                    raise RuntimeError("balance sync critical")
                raise RuntimeError("balance sync critical")

    async def update_cached_balance(self, balance: Dict):
        lock = await self._get_lock()
        async with lock:
            self._cached_balance = balance
            self.current_capital = balance.get('total', self.current_capital)

    async def get_balance_safe(self) -> Dict:
        lock = await self._get_lock()
        async with lock:
            if self._sync_failure_count == 0:
                return {
                    'total': self.current_capital,
                    'cached': False,
                    'age_seconds': 0
                }
            else:
                age_seconds = time.time() - self._last_successful_sync
                return {
                    'total': self.current_capital,
                    'cached': True,
                    'age_seconds': age_seconds,
                    'warning': age_seconds > 300
                }

    async def update_equity(self, unrealized_pnl: float):
        lock = await self._get_lock()
        async with lock:
            self.current_equity = self.current_capital + unrealized_pnl
            await self._update_capital_snapshot_async()

    async def record_trade_result(self, trade: TradeRecord):
        lock = await self._get_lock()
        async with lock:
            self.trade_history.append(trade)
            self.current_capital += trade.pnl_usdt
            self._cached_balance['total'] = self.current_capital
            self._update_calendar_stats()
        await self._save_state()
        logger.info(f"📊 Сделка {trade.symbol}: PnL {trade.pnl_percent:+.2f}% | Капитал: {self.current_capital:.2f}")

    def _update_calendar_stats(self):
        """Обновляет календарную сводку капитала.

        Пишет start_capital (на момент первого касания даты) и end_capital
        (текущий). Сводка — только для будущей отчётности (например, «PnL
        по календарным дням»). Гейт дневного лимита её НЕ читает.
        """
        date = time.strftime("%Y-%m-%d")
        if date not in self.calendar_stats:
            prev_capital = self.current_capital
            if self.calendar_stats:
                last_date = max(self.calendar_stats.keys())
                prev_capital = self.calendar_stats[last_date].get(
                    'end_capital', self.current_capital
                )
            self.calendar_stats[date] = {
                'start_capital': prev_capital,
                'end_capital': self.current_capital,
                'trades': 0,
            }
        else:
            self.calendar_stats[date]['end_capital'] = self.current_capital

    async def get_capital_24h_ago(self) -> float:
        """Реализованный капитал 24ч назад из capital_history.

        Используется гейтом дневного лимита потерь (см. RiskManager).
        НЕ возвращает equity — см. комментарий в __init__."""
        lock = await self._get_lock()
        async with lock:
            now = time.time()
            cutoff = now - 86400
            found = None
            for ts, cap in self.capital_history:
                if ts <= cutoff:
                    found = cap
                else:
                    break
            if found is not None:
                return found
            # Истории за 24ч ещё нет — используем самую старую запись,
            # а не initial_capital (который может быть из другой эпохи).
            if self.capital_history:
                return self.capital_history[0][1]
            return self.initial_capital or 0.0

    async def get_daily_loss_percent(self) -> float:
        lock = await self._get_lock()
        async with lock:
            capital_24h_ago = await self.get_capital_24h_ago()
            if capital_24h_ago <= 0:
                return 0.0
            return (capital_24h_ago - self.current_capital) / capital_24h_ago

    async def get_total_pnl_percent(self) -> float:
        lock = await self._get_lock()
        async with lock:
            if self.initial_capital <= 0:
                return 0.0
            return (self.current_capital - self.initial_capital) / self.initial_capital

    async def get_win_rate(self) -> float:
        lock = await self._get_lock()
        async with lock:
            if not self.trade_history:
                return 0.0
            wins = sum(1 for t in self.trade_history if t.pnl_percent > 0)
            return wins / len(self.trade_history)

    async def get_max_drawdown(self) -> float:
        lock = await self._get_lock()
        async with lock:
            if self.initial_capital is None or self.initial_capital <= 0:
                return 0.0
            peak = self.initial_capital
            max_dd = 0.0
            for ts, equity in self.equity_history:
                if peak <= 0:
                    continue
                if equity > peak:
                    peak = equity
                dd = (peak - equity) / peak
                if dd > max_dd:
                    max_dd = dd
            return max_dd

    async def get_stats_summary(self) -> Dict:
        lock = await self._get_lock()
        async with lock:
            stats = {
                'initial_capital': self.initial_capital,
                'current_capital': self.current_capital,
                'current_equity': self.current_equity,
                'total_pnl_percent': await self.get_total_pnl_percent(),
                'total_pnl_usdt': self.current_capital - self.initial_capital,
                'total_trades': len(self.trade_history),
                'win_rate': await self.get_win_rate(),
                'daily_loss_percent': await self.get_daily_loss_percent(),
                'max_drawdown': await self.get_max_drawdown(),
                'balance_sync': {
                    'failure_count': self._sync_failure_count,
                    'backoff_seconds': self._sync_backoff_seconds if self._sync_failure_count > 0 else 0,
                    'last_successful_sync_ago': time.time() - self._last_successful_sync if self._last_successful_sync else 0,
                    'is_cached': self._sync_failure_count > 0,
                    'is_critical': self._balance_sync_critical
                }
            }
            return stats


# ==============================================================================
# ВЫВОД РЕЗУЛЬТАТОВ
# ==============================================================================

class ResultPrinter:
    @staticmethod
    def print_results(results):
        if not results:
            return
        top_coins = ['BTC/USDT', 'ETH/USDT', 'SOL/USDT', 'DOGE/USDT', 'XRP/USDT',
                     'LINK/USDT', 'HYPE/USDT', 'ZEC/USDT']
        fixed_order = ['DASH/USDT', 'UNI/USDT', 'INJ/USDT', 'STX/USDT', 'SEI/USDT',
                       'SUI/USDT', 'NEAR/USDT']
        top = [r for r in results if r['name'] in top_coins]
        other = [r for r in results if r['name'] not in top_coins]
        st = [r for coin in top_coins for r in top if r['name'] == coin]
        so = [r for sym in fixed_order for r in other if r['name'] == sym]
        final = st + so
        lines = []
        lines.append(f"{'СИМВОЛ':<10} {'ЗОНА':<6} {'КОНСЕНСУС':<11} {'1m':<8} {'5m':<8} {'15m':<8} {'1h':<8} {'4h':<8} {'СИЛА':<6} {'РЕШЕНИЕ':<45} {'ПРОФИЛЬ':<8}")
        lines.append("-" * 125)
        for r in final:
            lines.append(ResultPrinter._format_row(r))
        for line in lines:
            logger.info(line)

    @staticmethod
    def _format_row(r):
        def fmt_tf(verdict, conf):
            if conf >= 0.55:
                if verdict == "BUY":
                    color = ConsoleColors.GREEN_BRIGHT
                elif verdict == "SELL":
                    color = ConsoleColors.RED_BRIGHT
                elif verdict == "NOT_SELL":
                    color = ConsoleColors.CYAN
                else:
                    color = ConsoleColors.PURPLE_SOFT
            elif conf >= 0.42:
                if verdict == "BUY":
                    color = ConsoleColors.GREEN_DIM
                elif verdict == "SELL":
                    color = ConsoleColors.RED_MATTE
                elif verdict == "NOT_SELL":
                    color = ConsoleColors.CYAN
                else:
                    color = ConsoleColors.PURPLE_SOFT
            else:
                if verdict == "NOT_SELL":
                    color = ConsoleColors.CYAN
                elif verdict == "NOT_BUY":
                    color = ConsoleColors.PURPLE_SOFT
                else:
                    color = ConsoleColors.BROWN
            short = verdict.replace('NOT_', 'N')
            short = f"{short} {conf*100:.0f}"
            return f"{color}{short:<8}{ConsoleColors.RESET}"

        zone_colors = {"BULL": ConsoleColors.GREEN_BRIGHT, "BEAR": ConsoleColors.RED_BRIGHT,
                       "NEUTRAL": ConsoleColors.YELLOW, "CONFL": ConsoleColors.BROWN}
        zc = zone_colors.get(r['zone'], ConsoleColors.RESET)
        sym_raw = r['name'].replace('/USDT', '').replace('USDT', '')
        sym = sym_raw[:9]

        decision_text = r['decision']
        dec_color = r['dec_color']
        decision_display = f"{dec_color}{decision_text}{ConsoleColors.RESET}"

        return f"{sym:<10} {zc}{r['zone']:<6}{ConsoleColors.RESET} {r['consensus']:<11} " \
               f"{fmt_tf(r['verdict_1m'], r['conf_1m'])} {fmt_tf(r['verdict_5m'], r['conf_5m'])} " \
               f"{fmt_tf(r['verdict_15m'], r['conf_15m'])} {fmt_tf(r['verdict_1h'], r['conf_1h'])} " \
               f"{fmt_tf(r['verdict_4h'], r['conf_4h'])} {r['max_conf']*100:.0f}%{'':<3}" \
               f"{decision_display:<45} {r['profile']:<8}"


# ==============================================================================
# АСИНХРОННЫЙ ТОРГОВЫЙ БОТ
# ==============================================================================

class TradingBotAsync:
    def __init__(self, config: IntegratedConfig = None):
        self.config = config or IntegratedConfig()
        ConsoleColors.init_windows()
        gpus = tf.config.list_physical_devices('GPU')
        if gpus:
            for gpu in gpus:
                tf.config.experimental.set_memory_growth(gpu, True)
        self.model_loader = ModelLoader(self.config)
        self.chart_creator = ChartCreator(self.config)
        self.data_fetcher = DataFetcher(self.config)
        self.predictor = Predictor(self.config, self.model_loader, self.chart_creator)
        self.symbol_analyzer = SymbolAnalyzer(self.config, self.data_fetcher, self.predictor)

        self.exchange = ExchangeAdapter(
            self.config.exchange,
            self.config.api_key,
            self.config.api_secret,
            testnet=self.config.testnet,
            config=self.config
        )

        self.ws_manager = WebSocketManager(self.config.exchange, self.config.testnet, exchange=self.exchange)
        self.capital_manager = CapitalManager(self.exchange, self.config.initial_capital)
        self.risk_manager = RiskManager(self.config, self.capital_manager)
        self.exchange.risk_manager = self.risk_manager
        self.signal_tracker = SignalDegradationTracker()
        self.symbol_trade_tracker = SymbolTradeHistoryTracker(self.config)
        self.one_sided_signal_guard = OneSidedSignalGuard()

        self.event_bus = EventBus()
        self.event_bus.subscribe('stop_loss_hit', self._on_stop_loss)
        self.event_bus.subscribe('trade_closed', self._on_trade_closed)

        self.position_manager = PositionManager(self.exchange, self.config, self.event_bus)
        self.symbol_analyzer.set_signal_tracker(self.signal_tracker)
        self.position_manager.set_trade_tracker(self.symbol_trade_tracker)
        self.position_manager.risk_manager = self.risk_manager
        self.running = True

        self._task_failure_counts: Dict[str, int] = {}
        self._task_failure_reset_time: Dict[str, float] = {}
        self.MAX_TASK_FAILURES = 5
        self.TASK_FAILURE_WINDOW = 60

        self._shutting_down = False

        self.current_prices: Dict[str, float] = {}
        self._prices_lock = asyncio.Lock()
        self._last_prices_snapshot: Dict[str, float] = {}
        self._last_snapshot_time = 0
        self.analysis_results = []
        self._snapshot_update_interval_normal = 0.2
        self._snapshot_update_interval_fast = 0.5
        self._snapshot_update_interval = self._snapshot_update_interval_normal
        self._last_snapshot_update = 0.0
        self._pending_price_updates_write: Dict[str, float] = {}
        self._pending_price_updates_read: Dict[str, float] = {}
        self._fast_close_check_interval = 0.5

        self._last_ws_update: float = time.time()

        self._rest_fetch_task: Optional[asyncio.Task] = None
        self._rest_fetch_in_progress = False
        self._rest_fetch_lock = asyncio.Lock()
        self._rest_fetch_tasks: Set[asyncio.Task] = set()

        self._price_update_event = asyncio.Event()
        self._cache_cleanup_task: Optional[asyncio.Task] = None

        self._state_saved = False

        self.order_ws = None
        self._order_event_handled = OrderedDict()
        self._order_event_maxsize = 10000
        self._cached_risk_state = None
        self._cached_capital_stats = None
        self._cached_guard_state = None
        self._analysis_lock = asyncio.Lock()
        self._analysis_in_progress = False

    async def _acquire_locks(self, *names):
        order = ['risk', 'positions', 'trades', 'signals', 'capital']
        sorted_names = sorted(names, key=lambda x: order.index(x) if x in order else len(order))
        for name in sorted_names:
            await GlobalLockManager.get_lock(name).acquire()

    async def _release_locks(self, *names):
        order = ['risk', 'positions', 'trades', 'signals', 'capital']
        sorted_names = sorted(names, key=lambda x: order.index(x) if x in order else len(order), reverse=True)
        for name in sorted_names:
            await GlobalLockManager.get_lock(name).release()

    @asynccontextmanager
    async def _locked(self, *names):
        await self._acquire_locks(*names)
        try:
            yield
        finally:
            await self._release_locks(*names)

    def _signal_handler(self, signum, frame):
        logger.info("Получен сигнал остановки...")
        self.running = False

    async def _on_price_update(self, ticker: TickerData):
        if ticker.last is None or ticker.last <= 0:
            return
        normalized_symbol = cached_normalize_symbol(ticker.symbol, add_slash=True)

        async with self._prices_lock:
            self.current_prices[normalized_symbol] = ticker.last
            self._pending_price_updates_write[normalized_symbol] = ticker.last
            self._last_ws_update = time.time()
            self._price_update_event.set()

    async def _has_active_fast_close(self) -> bool:
        active = await self.position_manager.get_all_active_positions_safe()
        return any(p.fast_close_phase > 0 for p in active)

    async def _adjust_snapshot_interval(self):
        has_fast_close = await self._has_active_fast_close()

        if has_fast_close and self._snapshot_update_interval != self._snapshot_update_interval_fast:
            self._snapshot_update_interval = self._snapshot_update_interval_fast
            logger.debug(f"⚡ SNAPSHOT: Ускоренный режим активирован (интервал = {self._snapshot_update_interval * 1000:.0f} мс) - Fast Close активен")
        elif not has_fast_close and self._snapshot_update_interval != self._snapshot_update_interval_normal:
            self._snapshot_update_interval = self._snapshot_update_interval_normal
            logger.debug(f"🐢 SNAPSHOT: Обычный режим восстановлен (интервал = {self._snapshot_update_interval * 1000:.0f} мс)")

    async def _adjust_interval_task(self):
        while self.running:
            try:
                await self._adjust_snapshot_interval()
                await asyncio.sleep(1.0)
                if not self.running:
                    break
            except ccxt.AuthenticationError as e:
                logger.critical(f"Фатальная ошибка аутентификации в _adjust_interval_task: {e}. Остановка бота.")
                self.running = False
                break
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Ошибка в _adjust_interval_task: {e}", exc_info=True)
                await asyncio.sleep(5.0)
                if not self.running:
                    break

    async def _fetch_prices_via_rest(self):
        async with self._rest_fetch_lock:
            if self._rest_fetch_in_progress:
                return
            self._rest_fetch_in_progress = True
        try:
            logger.warning("Загрузка цен через REST из-за отсутствия WS обновлений")
            sem = asyncio.Semaphore(10)
            async def fetch_one(symbol):
                async with sem:
                    try:
                        ticker = await self.exchange.get_ticker(symbol)
                        await self._on_price_update(TickerData(
                            symbol=symbol,
                            bid=ticker.get('bid', 0),
                            ask=ticker.get('ask', 0),
                            last=ticker.get('last', 0),
                            volume=ticker.get('quoteVolume', 0),
                            timestamp=time.time()
                        ))
                    except Exception as e:
                        logger.error(f"REST fetch error for {symbol}: {e}")
            tasks = [fetch_one(symbol) for symbol in self.config.futures_symbols]
            await asyncio.gather(*tasks)
        finally:
            async with self._rest_fetch_lock:
                self._rest_fetch_in_progress = False

    async def _calculate_unrealized_pnl_with_prices(self, prices_snapshot: Dict[str, float]) -> float:
        total_pnl = 0.0
        lock = await self.position_manager._get_lock()
        async with lock:
            positions_snapshot = [p for p in self.position_manager.positions.values()
                                  if p.status not in (PositionStatus.CLOSED, PositionStatus.TRAILING)]
        for position in positions_snapshot:
            current_price = prices_snapshot.get(cached_normalize_symbol(position.symbol, add_slash=True))
            if current_price is None:
                current_price = prices_snapshot.get(cached_normalize_symbol(position.symbol, add_slash=False))
            if current_price and current_price > 0 and position.entry_price > 0:
                if position.side == 'buy':
                    pnl = (current_price - position.entry_price) / position.entry_price * position.remaining_volume
                else:
                    pnl = (position.entry_price - current_price) / position.entry_price * position.remaining_volume
                total_pnl += pnl

        async with lock:
            trailing_snapshot = [t for t in self.position_manager.trailing_positions.values() if t.closed_at is None]
        for trail in trailing_snapshot:
            current_price = prices_snapshot.get(cached_normalize_symbol(trail.symbol, add_slash=True))
            if current_price is None:
                current_price = prices_snapshot.get(cached_normalize_symbol(trail.symbol, add_slash=False))
            if current_price and current_price > 0 and trail.entry_price > 0:
                if trail.side == 'buy':
                    pnl = (current_price - trail.entry_price) / trail.entry_price * trail.volume
                else:
                    pnl = (trail.entry_price - current_price) / trail.entry_price * trail.volume
                total_pnl += pnl

        return total_pnl

    async def _periodic_snapshot_flush(self):
        while self.running:
            try:
                await asyncio.wait_for(self._price_update_event.wait(), timeout=max(1.0, self._snapshot_update_interval))
            except asyncio.TimeoutError:
                pass
            if not self.running:
                break
            self._price_update_event.clear()
            async with self._prices_lock:
                if self._pending_price_updates_write:
                    prices_to_process = self._pending_price_updates_write
                    self._pending_price_updates_write = {}
                    for sym, price in prices_to_process.items():
                        self._last_prices_snapshot[sym] = price
                elif self._last_prices_snapshot:
                    prices_to_process = self._last_prices_snapshot.copy()
                else:
                    continue
            if time.time() - self._last_ws_update > 10:
                task = asyncio.create_task(self._fetch_prices_via_rest())
                if not hasattr(self, '_rest_fetch_tasks'):
                    self._rest_fetch_tasks: Set[asyncio.Task] = set()
                self._rest_fetch_tasks.add(task)
                task.add_done_callback(self._rest_fetch_tasks.discard)
            if prices_to_process:
                # Глобальные локи захватываются внутри update_positions
                # (в этом же task'е). Дочерние таски не создаются.
                await self.position_manager.update_positions(prices_to_process)
                unrealized_pnl = await self._calculate_unrealized_pnl_with_prices(self._last_prices_snapshot)
                await self.capital_manager.update_equity(unrealized_pnl)

    async def _on_stop_loss(self, symbol: str, loss_percent: float):
        await self.risk_manager.record_stop_loss(symbol, loss_percent)

    async def _on_trade_closed(self, trade: TradeRecord):
        await self.capital_manager.record_trade_result(trade)

    async def _analyze_symbols(self):
        symbols = self.config.futures_symbols
        results = await self.symbol_analyzer.analyze_symbols_optimized(symbols, True)
        for result in results:
            await self._process_signal(result)
        self.analysis_results = results
        return results

    async def _process_signal(self, signal: Dict):
        try:
            if not self.running:
                return

            symbol = signal.get('name', '')
            decision = signal.get('decision', '')
            score_raw = signal.get('score')

            lock = await self.position_manager._get_lock()
            async with lock:
                if any(p.symbol == symbol and p.status != PositionStatus.CLOSED
                       for p in self.position_manager.positions.values()):
                    logger.debug(f"⏸️ {symbol}: позиция уже активна, пропускаем сигнал")
                    return
                if any(t.symbol == symbol and t.closed_at is None
                       for t in self.position_manager.trailing_positions.values()):
                    logger.debug(f"⏸️ {symbol}: трейлинг уже активен, пропускаем сигнал")
                    return

            is_active = signal.get('is_active', False)
            if not is_active:
                logger.debug(f"⏸️ {symbol}: сигнал неактивен (ЖДИ), пропускаем")
                return

            if score_raw is None:
                return
            try:
                score = float(score_raw)
            except (TypeError, ValueError):
                logger.warning(f"Некорректный score для {symbol}: {score_raw}")
                return

            if score < 55:
                return

            is_buy = (score >= 55) and (("BUY" in decision) or ("✅ BUY" in decision))
            is_sell = (score >= 55) and (("SELL" in decision) or ("✅ SELL" in decision))
            if not (is_buy or is_sell):
                return

            side = "buy" if is_buy else "sell"
            side_hint = "BUY" if is_buy else "SELL"

            await self.one_sided_signal_guard.record_signal(symbol, side_hint, score)

            can_open, guard_msg = await self.one_sided_signal_guard.can_open_new_position()
            if not can_open:
                logger.debug(f"⏸️ {symbol}: {guard_msg}")
                return

            ticker = await self.exchange.get_ticker(symbol)
            if ticker is None:
                logger.warning(f"Не удалось получить тикер для {symbol}, пропускаем сигнал")
                return
            entry_price = ticker['last']
            if entry_price is None or entry_price <= 0:
                logger.warning(f"Некорректная цена входа для {symbol}: {entry_price}")
                return

            base_volume = await self.risk_manager.calculate_position_size(entry_price)
            guard_volume_multiplier = await self.one_sided_signal_guard.get_volume_multiplier()
            risk_volume_multiplier = await self.risk_manager.get_volume_multiplier()

            if guard_volume_multiplier <= 0 or risk_volume_multiplier <= 0:
                logger.debug(f"⏸️ {symbol}: множитель объёма = 0")
                return

            can_open, limit_msg, volume_mult = await self.symbol_trade_tracker.can_open_new_trade(symbol)
            if not can_open:
                logger.debug(f"❌ {symbol}: {limit_msg}")
                return

            volume = base_volume * guard_volume_multiplier * volume_mult * risk_volume_multiplier

            if volume <= 0:
                logger.warning(f"❌ {symbol}: Объём позиции равен 0, пропускаем")
                return

            success, position, msg = await self.position_manager.try_open_position(
                symbol, side, volume, use_limit=True,
                score=score, trust=signal.get('trust', 1.0), is_degraded=signal.get('is_degraded', False)
            )
            if success:
                new_normal = await self.position_manager.get_normal_positions_count()
                new_trailing = await self.position_manager.get_trailing_positions_count()
                await self.risk_manager.update_position_counts(new_normal, new_trailing)

                mode = self.config.get_symbol_trading_mode(symbol) if hasattr(self.config, 'get_symbol_trading_mode') else self.config.trading_mode
                color = ConsoleColors.GREEN_BRIGHT if side == 'buy' else ConsoleColors.RED_BRIGHT
                leverage = self.config.get_leverage_for_symbol(symbol) if hasattr(self.config, 'get_leverage_for_symbol') else 1
                leverage_str = f" | Плечо: {leverage}x" if mode != 'spot' else ""

                logger.info(f"{color}✅ ОТКРЫТА {mode.upper()} {side.upper()}: {symbol} | Score: {score:.1f}% | Объём: {volume:.2f} USDT{leverage_str}")
                logger.info(f"📊 Состояние после открытия: Обычных={new_normal}/4, Трейлинговых={new_trailing}{ConsoleColors.RESET}")
            else:
                logger.error(f"❌ Ошибка открытия {symbol}: {msg}")
        except Exception as e:
            logger.error(f"Ошибка при обработке сигнала для {signal.get('name', 'unknown')}: {e}", exc_info=True)

    async def _update_risk_state(self):
        await self.capital_manager.sync_with_exchange()

        # Дневной лимит потерь — единая точка расчёта, тот же источник,
        # что и внутри RiskManager.check_daily_loss (capital_history).
        loss, capital_24h_ago, current = await self.risk_manager._compute_daily_loss()
        if capital_24h_ago > 0:
            upper = (self.config.max_daily_loss_percent
                     + self.config.max_daily_loss_tolerance)
            # Внешний гейт чуть мягче внутреннего (upper), чтобы hysteresis
            # работал полностью внутри check_daily_loss и в лог не сыпались
            # лишние вызовы. Дополнительно дёргаем при уже активном
            # daily_loss-блоке, чтобы дать шанс досрочному снятию.
            if loss >= upper or (self.risk_manager.is_blocked
                                 and self.risk_manager.block_type == "daily_loss"):
                await self.risk_manager.check_daily_loss(current, capital_24h_ago)

        await self.risk_manager.check_volume_recovery()
        total_allocated = await self.position_manager.get_total_allocated_volume()
        await self.risk_manager.update_total_allocated_volume(total_allocated)
        normal_positions = await self.position_manager.get_normal_positions_count()
        trailing_positions = await self.position_manager.get_trailing_positions_count()
        await self.risk_manager.update_position_counts(normal_positions, trailing_positions)
        await self.symbol_trade_tracker.save_state()
        await self.exchange.sync_open_orders_count(self.config.futures_symbols)

    async def _data_refresh_loop(self):
        while self.running:
            try:
                if not self._analysis_in_progress:
                    async with self._analysis_lock:
                        self._analysis_in_progress = True
                        try:
                            success = await self.data_fetcher.fetch_all_async(timeout_seconds=120)
                            if success:
                                self.analysis_results = await self._analyze_symbols()
                                ResultPrinter.print_results(self.analysis_results)
                        finally:
                            self._analysis_in_progress = False
                for _ in range(120):
                    if not self.running:
                        return
                    await asyncio.sleep(1)
            except ccxt.AuthenticationError as e:
                logger.critical(f"Фатальная ошибка аутентификации в _data_refresh_loop: {e}. Остановка бота.")
                self.running = False
                break
            except asyncio.CancelledError:
                logger.info("Цикл обновления данных отменён")
                break
            except Exception as e:
                logger.error(f"Ошибка в цикле обновления данных: {e}", exc_info=True)
                logger.warning(f"Перезапуск _data_refresh_loop через 30 секунд...")
                for _ in range(30):
                    if not self.running:
                        return
                    await asyncio.sleep(1)

    async def _status_print_loop(self):
        while self.running:
            try:
                await self._print_status()
                for _ in range(30):
                    if not self.running:
                        return
                    await asyncio.sleep(1)
            except ccxt.AuthenticationError as e:
                logger.critical(f"Фатальная ошибка аутентификации в _status_print_loop: {e}. Остановка бота.")
                self.running = False
                break
            except asyncio.CancelledError:
                logger.info("Цикл вывода статуса отменён")
                break
            except Exception as e:
                logger.error(f"Ошибка в _status_print_loop: {e}", exc_info=True)
                logger.warning(f"Перезапуск _status_print_loop через 5 секунд...")
                for _ in range(5):
                    if not self.running:
                        return
                    await asyncio.sleep(1)

    async def _risk_update_loop(self):
        while self.running:
            try:
                await self._update_risk_state()
                for _ in range(30):
                    if not self.running:
                        return
                    await asyncio.sleep(1)
            except RuntimeError as e:
                if "balance sync critical" in str(e):
                    logger.critical(f"Критическая ошибка синхронизации баланса: {e}. Переход в режим ожидания.")
                    self.capital_manager._balance_sync_critical = True
                    for _ in range(300):
                        if not self.running:
                            break
                        await asyncio.sleep(1)
                    self.capital_manager._balance_sync_critical = False
                    continue
                else:
                    logger.error(f"Ошибка в _risk_update_loop: {e}", exc_info=True)
                    await asyncio.sleep(10)
            except ccxt.AuthenticationError as e:
                logger.critical(f"Фатальная ошибка аутентификации в _risk_update_loop: {e}. Остановка бота.")
                self.running = False
                break
            except asyncio.CancelledError:
                logger.info("Цикл обновления риска отменён")
                break
            except Exception as e:
                logger.error(f"Ошибка в _risk_update_loop: {e}", exc_info=True)
                logger.warning(f"Перезапуск _risk_update_loop через 10 секунд...")
                for _ in range(10):
                    if not self.running:
                        return
                    await asyncio.sleep(1)

    async def _cleanup_loop(self):
        while self.running:
            try:
                for _ in range(3600):
                    if not self.running:
                        break
                    await asyncio.sleep(1)

                cleanup_symbol_cache()

                if hasattr(self.chart_creator, 'image_cache') and self.chart_creator.image_cache:
                    await self.chart_creator.image_cache._cleanup_disk_cache()
                    if len(self.chart_creator.image_cache._memory_cache) > self.chart_creator.image_cache.max_memory_items * 1.2:
                        self.chart_creator.image_cache._memory_cache.clear()
                        self.chart_creator.image_cache._memory_size = 0
                        gc.collect()

                if hasattr(self.chart_creator, 'cleanup'):
                    self.chart_creator.cleanup()

                if hasattr(self.predictor, 'cache_manager'):
                    await self.predictor.cache_manager.clear()

                await self.position_manager.cleanup_closed_positions()

                clear_symbol_cache()

                if gc.get_count()[0] > 700:
                    gc.collect(1)
                    if gc.get_count()[1] > 100:
                        gc.collect(2)

                logger.info("🧹 Выполнена плановая очистка ресурсов")

            except ccxt.AuthenticationError as e:
                logger.critical(f"Фатальная ошибка аутентификации в _cleanup_loop: {e}. Остановка бота.")
                self.running = False
                break
            except asyncio.CancelledError:
                logger.info("Цикл очистки отменён")
                break
            except Exception as e:
                logger.error(f"Ошибка в цикле очистки: {e}", exc_info=True)
                logger.warning(f"Перезапуск _cleanup_loop через 60 секунд...")
                for _ in range(60):
                    if not self.running:
                        return
                    await asyncio.sleep(1)

    async def _health_check_loop(self):
        HEALTH_CHECK_INTERVAL = 10
        ORPHAN_CHECK_INTERVAL = 60
        last_orphan_check = 0
        while self.running:
            await asyncio.sleep(HEALTH_CHECK_INTERVAL)
            if not self.running:
                break
            try:
                await self.position_manager._health_check_positions()
                if time.time() - last_orphan_check >= ORPHAN_CHECK_INTERVAL:
                    await self.position_manager._cleanup_orphan_stop_orders(max_cancel_per_run=20)
                    last_orphan_check = time.time()
                active = await self.position_manager.get_all_active_positions_safe()
                for pos in active:
                    if pos.status not in (PositionStatus.CLOSED, PositionStatus.TRAILING):
                        await self._sync_orders_for_position(pos)
            except ccxt.AuthenticationError as e:
                logger.critical(f"Фатальная ошибка аутентификации в _health_check_loop: {e}. Остановка бота.")
                self.running = False
                break
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Ошибка в health check: {e}", exc_info=True)

    async def _save_state_loop(self):
        while self.running:
            await asyncio.sleep(120)
            if not self.running:
                break
            try:
                if self.running:
                    await asyncio.shield(
                        asyncio.wait_for(self._save_all_state(), timeout=10.0)
                    )
                    logger.debug("💾 Состояние позиций сохранено (периодическое)")
            except asyncio.TimeoutError:
                logger.error("Сохранение состояния заняло более 10 секунд")
            except ccxt.AuthenticationError as e:
                logger.critical(f"Фатальная ошибка аутентификации в _save_state_loop: {e}. Остановка бота.")
                self.running = False
                break
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Ошибка в _save_state_loop: {e}", exc_info=True)

    async def _cache_cleanup_loop(self):
        while self.running:
            await asyncio.sleep(60)
            if not self.running:
                break
            try:
                await self.predictor.cache_manager._clean_expired()
            except ccxt.AuthenticationError as e:
                logger.critical(f"Фатальная ошибка аутентификации в _cache_cleanup_loop: {e}. Остановка бота.")
                self.running = False
                break
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Ошибка при очистке кэша предсказаний: {e}", exc_info=True)

    async def _clean_one_sided_guard_loop(self):
        while self.running:
            await asyncio.sleep(3600)
            if not self.running:
                break
            try:
                await self.one_sided_signal_guard._clean_old_records()
            except Exception as e:
                logger.error(f"Ошибка очистки OneSidedSignalGuard: {e}")

    async def _update_status_cache(self):
        while self.running:
            try:
                self._cached_risk_state = await self.risk_manager.get_state_info()
                self._cached_capital_stats = await self.capital_manager.get_stats_summary()
                self._cached_guard_state = await self.one_sided_signal_guard.get_state_info()
                for _ in range(5):
                    if not self.running:
                        break
                    await asyncio.sleep(1)
            except Exception as e:
                logger.error(f"Ошибка обновления кэша статуса: {e}")
                await asyncio.sleep(5)

    async def _print_status(self):
        ConsoleColors.init_windows()
        print("\033[H\033[J", end="")
        print(f"{ConsoleColors.CYAN}╔═════════════════════════════════════════{ConsoleColors.RESET}")
        print(f"{ConsoleColors.CYAN}║     🤖 CTRLCHAOS TRADING BOT           ║{ConsoleColors.RESET}")
        print(f"{ConsoleColors.CYAN}╚═════════════════════════════════════════{ConsoleColors.RESET}")

        mode_display = {
            'spot': '💰 СПОТ',
            'margin': '📊 МАРЖА',
            'futures': '⚡ ФЬЮЧЕРСЫ'
        }.get(self.config.trading_mode, '💰 СПОТ')

        print(f"Режим: {mode_display}")
        if self.config.trading_mode == 'futures':
            print(f"Плечо: {self.config.leverage}x | Маржа: {self.config.margin_mode}")

        risk_info = self._cached_risk_state or await self.risk_manager.get_state_info()
        print(f"Состояние: {risk_info['state']} | Объём: {risk_info['volume_multiplier']*100:.0f}%")
        if risk_info['is_blocked']:
            print(f"{ConsoleColors.RED_BRIGHT}⚠️ БЛОКИРОВКА: {risk_info['block_reason']} | Осталось: {risk_info['block_remaining']//60} мин{ConsoleColors.RESET}")

        guard_info = self._cached_guard_state or await self.one_sided_signal_guard.get_state_info()
        if guard_info['guard_active']:
            print(f"{ConsoleColors.RED_BRIGHT}🛡️ ONE-SIDED GUARD: АКТИВЕН (режим ожидания) - НОВЫЕ СДЕЛКИ ЗАПРЕЩЕНЫ{ConsoleColors.RESET}")
            print(f"   Осталось: {guard_info['guard']['remaining_minutes']} мин | Объём: 0%")
        elif guard_info['volume_reduction_active']:
            print(f"{ConsoleColors.YELLOW}🛡️ ONE-SIDED GUARD: СНИЖЕНИЕ ОБЪЁМА -30% | Объём: 70%{ConsoleColors.RESET}")
            print(f"   Осталось: {guard_info['guard']['remaining_minutes']} мин")

        stats = self._cached_capital_stats or await self.capital_manager.get_stats_summary()
        print(f"\n{ConsoleColors.CYAN}📊 КАПИТАЛ{ConsoleColors.RESET}")
        print(f"  Текущий: {stats['current_capital']:.2f} USDT")
        print(f"  PnL: {stats['total_pnl_percent']:+.2f}% | {stats['total_pnl_usdt']:+.2f} USDT")
        print(f"  Сделок: {stats['total_trades']} | Винрейт: {stats['win_rate']:.1%}")

        upper = risk_info.get('daily_loss_upper', self.config.max_daily_loss_percent
                              + self.config.max_daily_loss_tolerance)
        lower = risk_info.get('daily_loss_lower', self.config.max_daily_loss_percent
                              - self.config.max_daily_loss_tolerance)
        armed = risk_info.get('daily_loss_armed', True)

        daily_pct = risk_info.get('daily_loss', 0.0)
        if daily_pct >= upper:
            c = ConsoleColors.RED_BRIGHT
            tag = "🚨 ВЫШЕ ВЕРХНЕЙ ГРАНИЦЫ"
        elif daily_pct >= lower:
            c = ConsoleColors.YELLOW
            tag = "⚠️ ЗОНА ДОПУСКА"
        else:
            c = ConsoleColors.GREEN_DIM
            tag = "OK"

        arm_tag = "" if armed else " [гейт разряжен]"
        print(f"  Дневной PnL: {c}{daily_pct:+.2%}{ConsoleColors.RESET} "
              f"(порог {self.config.max_daily_loss_percent:.1%}±"
              f"{self.config.max_daily_loss_tolerance:.1%}, "
              f"{tag}{arm_tag})")

        print(f"  Макс. просадка: {stats['max_drawdown']:.2%}")

        balance_sync = stats.get('balance_sync', {})
        if balance_sync.get('is_cached', False):
            age_seconds = balance_sync.get('last_successful_sync_ago', 0)
            print(f"  {ConsoleColors.YELLOW}⚠️ БАЛАНС ИЗ КЭША (обновлён {age_seconds//60:.0f} мин назад){ConsoleColors.RESET}")
        if balance_sync.get('is_critical', False):
            print(f"  {ConsoleColors.RED_BRIGHT}🚨 КРИТИЧЕСКАЯ ОШИБКА СИНХРОНИЗАЦИИ БАЛАНСА! ТОРГОВЛЯ ОСТАНОВЛЕНА{ConsoleColors.RESET}")

        pos_summary = await self.position_manager.get_position_summary()
        normal_count = await self.position_manager.get_normal_positions_count()
        trailing_count = await self.position_manager.get_trailing_positions_count()

        if normal_count > 0 or trailing_count > 0:
            print(f"\n{ConsoleColors.CYAN}📈 АКТИВНЫЕ ПОЗИЦИИ{ConsoleColors.RESET}")
            print(f"  Обычных: {normal_count}/4 | Трейлинговых: {trailing_count} | Всего: {normal_count + trailing_count}")

            if normal_count >= 4:
                print(f"  {ConsoleColors.YELLOW}⚠️ Лимит обычных позиций достигнут (4/4){ConsoleColors.RESET}")
                print(f"  {ConsoleColors.GREEN_DIM}💡 Новые позиции могут открываться только после закрытия обычных{ConsoleColors.RESET}")
            elif trailing_count > 0:
                trail_symbols = sorted({
                    t.symbol.replace('/USDT', '')
                    for t in self.position_manager.trailing_positions.values()
                    if t.closed_at is None
                })
                shown = ', '.join(trail_symbols[:5]) + ('…' if len(trail_symbols) > 5 else '')
                print(
                    f"  {ConsoleColors.GREEN_DIM}💡 Трейлинговых: {trailing_count} ({shown}) — "
                    f"слоты лимита обычных не занимают, но по своим символам новые сделки запрещены"
                    f"{ConsoleColors.RESET}"
                )

            async with self._prices_lock:
                prices_for_display = self.current_prices.copy()

            positions_list = pos_summary.get('positions', [])
            for p in positions_list:
                symbol = p.get('symbol', '')
                if not symbol:
                    continue

                normalized_symbol = cached_normalize_symbol(symbol, add_slash=True)
                current_price = prices_for_display.get(normalized_symbol, 0)
                if current_price == 0:
                    alt_symbol = cached_normalize_symbol(symbol, add_slash=False)
                    current_price = prices_for_display.get(alt_symbol, 0)

                entry_price = p.get('entry', 0)
                side = p.get('side', '')

                if current_price and current_price > 0 and entry_price > 0:
                    if side == 'buy':
                        pnl = (current_price - entry_price) / entry_price * 100
                    else:
                        pnl = (entry_price - current_price) / entry_price * 100
                    color = ConsoleColors.GREEN_BRIGHT if pnl > 0 else ConsoleColors.RED_BRIGHT
                    print(f"  {symbol}: {side.upper()} | Вход: {entry_price:.2f} | PnL: {color}{pnl:+.2f}%{ConsoleColors.RESET}")

        print(f"\n{ConsoleColors.CYAN}📋 ЛИМИТЫ ПО СИМВОЛАМ (24ч){ConsoleColors.RESET}")

        stats_by_symbol = await self.symbol_trade_tracker.get_stats()
        if stats_by_symbol:
            sorted_stats = sorted(stats_by_symbol.items(), key=lambda x: x[1]['total_24h'], reverse=True)[:10]
            for sym, stat in sorted_stats:
                if stat['total_24h'] > 0:
                    limit_status = "❌ ДОСТИГНУТ" if not stat['can_trade'] else "✅ ДОСТУПЕН"
                    color = ConsoleColors.RED_BRIGHT if not stat['can_trade'] else ConsoleColors.GREEN_BRIGHT
                    print(f"  {sym[:12]}: {stat['total_24h']} сделок | "
                          f"W:{stat['wins_24h']} L:{stat['losses_24h']} | "
                          f"{color}{limit_status}{ConsoleColors.RESET}")
        else:
            print(f"  {ConsoleColors.GREEN_DIM}Нет истории сделок за последние 24 часа{ConsoleColors.RESET}")

        guard_stats = guard_info.get('stats_48h', {})
        if guard_stats.get('total_signals', 0) > 0:
            print(f"\n{ConsoleColors.CYAN}🛡️ СТАТИСТИКА СИГНАЛОВ (48ч){ConsoleColors.RESET}")
            print(f"  Всего: {guard_stats['total_signals']} | BUY: {guard_stats['buy_signals']} | SELL: {guard_stats['sell_signals']}")
            if guard_stats['is_one_sided']:
                print(f"  {ConsoleColors.YELLOW}⚠️ Обнаружена ОДНОНАПРАВЛЕННОСТЬ! Доминирует: {guard_stats['dominant_side']}{ConsoleColors.RESET}")

        risk_state = await self.risk_manager.get_state_info()
        print(f"\n{ConsoleColors.CYAN}📊 ГЛОБАЛЬНЫЕ ЛИМИТЫ СДЕЛОК (24ч){ConsoleColors.RESET}")
        print(f"  Всего сделок: {risk_state.get('total_trades_24h', 0)}/{risk_state.get('max_trades_per_24h', 12)}")

        if self.analysis_results:
            print(f"\n{ConsoleColors.CYAN}🎯 ТОП СИГНАЛЫ{ConsoleColors.RESET}")
            top_signals = sorted([r for r in self.analysis_results if "✅" in r.get('decision', '')], key=lambda x: x.get('score', 0), reverse=True)[:5]
            for r in top_signals:
                sym = r['name'].replace('/USDT', '')[:10]
                print(f"  {sym}: {r['decision']}")
        print()

    async def _create_position_from_exchange_data(self, pos_data: Dict) -> Optional[Position]:
        try:
            symbol = pos_data['symbol']
            side = 'buy' if pos_data['side'] == 'long' else 'sell'
            contracts = float(pos_data['contracts'])
            if contracts <= 0:
                return None
            entry_price = float(pos_data['entry_price'])
            price = float(pos_data.get('mark_price', entry_price))

            volume_usdt = self.exchange.contracts_to_usdt(symbol, contracts, price)
            if volume_usdt <= 0:
                logger.warning(f"Нулевой объём для {symbol}, пропускаем")
                return None

            pos_id = f"{symbol}_{side}_{int(time.time())}_{uuid.uuid4().hex[:8]}"

            stop_loss = self.position_manager._calculate_stop_loss(entry_price, side, symbol)
            tp1 = self.position_manager._calculate_tp1(entry_price, side, symbol)
            tp2 = self.position_manager._calculate_tp2(entry_price, side, symbol)

            position = Position(
                id=pos_id,
                symbol=symbol,
                side=side,
                entry_price=entry_price,
                volume=volume_usdt,
                remaining_volume=volume_usdt,
                stop_loss=stop_loss,
                take_profit_1=tp1,
                take_profit_2=tp2,
                status=PositionStatus.OPEN,
                created_at=time.time(),
            )

            if (side == 'buy' and price >= tp1) or (side == 'sell' and price <= tp1):
                position.status = PositionStatus.PARTIAL_TP1
                position.tp1_hit = True
                position.tp1_hit_time = time.time()
                position.tp1_hit_price = price
                position.tp1_order_id = None

                if (side == 'buy' and price >= tp2) or (side == 'sell' and price <= tp2):
                    position.tp2_hit = True
                    position.tp2_order_id = None

            Position.recalc_monotonic_fields(position)
            return position
        except (KeyError, ValueError, TypeError) as e:
            logger.error(f"Ошибка создания позиции из данных биржи: {e}")
            return None

    @staticmethod
    def _safe_position_status(raw) -> PositionStatus:
        if isinstance(raw, PositionStatus):
            return raw
        try:
            return PositionStatus(raw)
        except (ValueError, TypeError):
            logger.warning(f"Неизвестный статус позиции {raw!r}, используем OPEN")
            return PositionStatus.OPEN

    async def _load_active_positions(self):
        state_file = 'active_positions.json'
        loaded_from_file = False
        state = None

        if os.path.exists(state_file):
            try:
                state = await asyncio.to_thread(self._load_positions_sync, state_file)
                if state is not None:
                    timestamp = state.get('timestamp', 0)
                    if time.time() - timestamp <= 3600:
                        loaded_from_file = True
                        logger.info(f"Загружено {len(state.get('positions', []))} позиций из локального файла")
                    else:
                        logger.warning(f"Локальный файл устарел, игнорируем")
            except Exception as e:
                logger.error(f"Ошибка чтения локального файла: {e}")

        try:
            real_positions = await self.exchange.get_positions()
            real_symbols = {pos['symbol'] for pos in real_positions if float(pos.get('contracts', 0)) > 0}
            logger.info(f"Получено {len(real_positions)} активных позиций с биржи")
        except Exception as e:
            logger.error(f"Не удалось получить позиции с биржи: {e}")
            real_positions = []
            real_symbols = set()

        current_prices: Dict[str, float] = {}
        for attempt in range(5):
            try:
                tickers = await asyncio.wait_for(
                    self.exchange.exchange.fetch_tickers(),
                    timeout=15.0
                )
                if tickers:
                    for symbol in self.config.futures_symbols:
                        if symbol in tickers and tickers[symbol].get('last'):
                            current_prices[symbol] = tickers[symbol]['last']
                    if current_prices:
                        logger.info(f"Цены получены через REST (попытка {attempt+1})")
                        break
            except Exception as e:
                logger.warning(f"Попытка {attempt+1}/5 получения цен не удалась: {e}")
                await asyncio.sleep(2 ** attempt)

        if not current_prices:
            async with self._prices_lock:
                if self._last_prices_snapshot:
                    current_prices = self._last_prices_snapshot.copy()
                    logger.warning("Используем последний снепшот цен")
                else:
                    logger.error("Не удалось получить цены для синхронизации позиций!")

        lock = await self.position_manager._get_lock()
        async with lock:
            if loaded_from_file and state is not None:
                for pos_data in state.get('positions', []):
                    try:
                        symbol = pos_data['symbol']
                        side = pos_data['side']
                        real_match = None
                        for rp in real_positions:
                            if rp['symbol'] == symbol and ((rp['side'] == 'long' and side == 'buy') or (rp['side'] == 'short' and side == 'sell')):
                                real_match = rp
                                break
                        if real_match:
                            contracts = float(real_match['contracts'])
                            entry_price = float(real_match['entry_price'])
                            price = float(real_match.get('mark_price', entry_price))
                            volume_usdt = self.exchange.contracts_to_usdt(symbol, contracts, price)
                            if volume_usdt > 0:
                                _sl  = pos_data.get('stop_loss')
                                _tp1 = pos_data.get('take_profit_1')
                                _tp2 = pos_data.get('take_profit_2')

                                # Исходный объём входа берём из сохранённого состояния,
                                # а не с биржи. Остаток синхронизируем с биржей.
                                saved_volume = pos_data.get('volume', volume_usdt)
                                remaining_volume = min(volume_usdt, saved_volume)

                                position = Position(
                                    id=pos_data['id'],
                                    symbol=symbol,
                                    side=side,
                                    entry_price=entry_price,
                                    volume=saved_volume,
                                    remaining_volume=remaining_volume,
                                    stop_loss=_sl if _sl is not None else self.position_manager._calculate_stop_loss(entry_price, side, symbol),
                                    take_profit_1=_tp1 if _tp1 is not None else self.position_manager._calculate_tp1(entry_price, side, symbol),
                                    take_profit_2=_tp2 if _tp2 is not None else self.position_manager._calculate_tp2(entry_price, side, symbol),
                                    status=self._safe_position_status(pos_data.get('status')),

                                    created_at=pos_data['created_at'],
                                    tp1_hit_time=pos_data.get('tp1_hit_time'),
                                    tp1_hit_price=pos_data.get('tp1_hit_price'),

                                    fast_move_activated=pos_data.get('fast_move_activated', False),
                                    fast_move_start_time=pos_data.get('fast_move_start_time'),
                                    fast_move_start_price=pos_data.get('fast_move_start_price'),
                                    fast_close_phase=pos_data.get('fast_close_phase', 0),
                                    fast_close_phase_start_time=pos_data.get('fast_close_phase_start_time'),
                                    fast_close_phase_start_price=pos_data.get('fast_close_phase_start_price'),
                                    fast_close_phase1_completed=pos_data.get('fast_close_phase1_completed', False),
                                    fast_close_phase2_completed=pos_data.get('fast_close_phase2_completed', False),
                                    fast_close_phase3_completed=pos_data.get('fast_close_phase3_completed', False),
                                    fast_close_initial_target_pct=pos_data.get('fast_close_initial_target_pct', 0.0),
                                    fast_close_fallback_activated=pos_data.get('fast_close_fallback_activated', False),
                                    fast_close_trailing_stop=pos_data.get('fast_close_trailing_stop'),
                                    fast_close_trailing_highest=pos_data.get('fast_close_trailing_highest'),
                                    fast_close_trailing_lowest=pos_data.get('fast_close_trailing_lowest'),
                                    fast_close_retry_count=pos_data.get('fast_close_retry_count', 0),
                                    fast_close_last_retry_time=pos_data.get('fast_close_last_retry_time'),

                                    weakness_check_started=pos_data.get('weakness_check_started'),
                                    weakness_activation_price=pos_data.get('weakness_activation_price'),
                                    weakness_exited_zone=pos_data.get('weakness_exited_zone', False),
                                    weakness_return_timer_started=pos_data.get('weakness_return_timer_started'),

                                    tp1_hit=pos_data.get('tp1_hit', False),
                                    tp2_hit=pos_data.get('tp2_hit', False),
                                    breakeven_activated=pos_data.get('breakeven_activated', False),
                                    stop_order_id=pos_data.get('stop_order_id'),
                                    tp1_order_id=pos_data.get('tp1_order_id'),
                                    tp2_order_id=pos_data.get('tp2_order_id'),
                                    position_type=pos_data.get('position_type', 'normal'),
                                    max_holding_time_seconds=pos_data.get(
                                        'max_holding_time_seconds',
                                        self.config.get_max_holding_time_seconds()
                                    ),
                                    holding_time_warning_logged=pos_data.get('holding_time_warning_logged', False),
                                    exited_with_loss=pos_data.get('exited_with_loss', False),

                                    alt_protection_applied=pos_data.get('alt_protection_applied', False),
                                    alt_tp1_tolerance_triggered=pos_data.get('alt_tp1_tolerance_triggered', False),
                                    alt_tp1_tolerance_timestamp=pos_data.get('alt_tp1_tolerance_timestamp'),
                                    alt_early_profit_triggered=pos_data.get('alt_early_profit_triggered', False),
                                    alt_early_profit_timestamp=pos_data.get('alt_early_profit_timestamp'),
                                    alt_early_profit_min_move_pct=pos_data.get('alt_early_profit_min_move_pct'),
                                    alt_post_tp1_stall_triggered=pos_data.get('alt_post_tp1_stall_triggered', False),
                                    alt_post_tp1_stall_timestamp=pos_data.get('alt_post_tp1_stall_timestamp'),
                                    alt_post_tp1_stall_min_move_pct=pos_data.get('alt_post_tp1_stall_min_move_pct'),

                                    entry_zone_touch_count=pos_data.get('entry_zone_touch_count', 0),
                                    entry_zone_touch_timestamps=pos_data.get('entry_zone_touch_timestamps', []),
                                    entry_zone_last_touch_time=pos_data.get('entry_zone_last_touch_time'),
                                    entry_zone_touch_active=pos_data.get('entry_zone_touch_active', False),

                                    _trade_recorded=pos_data.get('_trade_recorded', False),
                                    _recorded_volume=pos_data.get('_recorded_volume', 0.0),
                                    _full_trade_recorded=pos_data.get('_full_trade_recorded', False),
                                    _neutral_close=pos_data.get('_neutral_close', False),
                                    _entry_zone_triggered=pos_data.get('_entry_zone_triggered', False),
                                    _orphan_order_ids=list(pos_data.get('_orphan_order_ids', [])),

                                    _error_info=pos_data.get('_error_info', ''),
                                    _error_time=pos_data.get('_error_time'),
                                    _retry_task_active=pos_data.get('_retry_task_active', False),

                                    _alt_early_profit_cooldown=pos_data.get('_alt_early_profit_cooldown'),
                                    _alt_tp1_tolerance_cooldown=pos_data.get('_alt_tp1_tolerance_cooldown'),
                                    _alt_post_tp1_stall_cooldown=pos_data.get('_alt_post_tp1_stall_cooldown'),
                                    _last_holding_check_time=pos_data.get('_last_holding_check_time', 0.0),
                                    _fast_close_phase_transitioned=pos_data.get('_fast_close_phase_transitioned', False),
                                )
                                Position.recalc_monotonic_fields(position)

                                if symbol in current_prices:
                                    price = current_prices[symbol]

                                    if not position.tp1_hit and (
                                        (side == 'buy' and price >= position.take_profit_1) or
                                        (side == 'sell' and price <= position.take_profit_1)
                                    ):
                                        position.status = PositionStatus.PARTIAL_TP1
                                        position.tp1_hit = True
                                        position.tp1_hit_time = time.time()
                                        position._tp1_hit_monotonic = time.monotonic()
                                        position.tp1_hit_price = price
                                        position.tp1_order_id = None

                                    if position.tp1_hit and position.remaining_volume > 0:
                                        if not position.tp2_hit and (
                                            (side == 'buy' and price >= position.take_profit_2) or
                                            (side == 'sell' and price <= position.take_profit_2)
                                        ):
                                            position.tp2_hit = True
                                            position.tp2_order_id = None

                                self.position_manager.positions[position.id] = position
                                logger.info(f"Восстановлена позиция {symbol} из файла с обновлением данных биржи")
                        else:
                            logger.warning(f"Позиция {symbol} из файла не найдена на бирже, пропускаем")
                    except Exception as e:
                        logger.error(f"Пропуск повреждённой позиции из файла: {pos_data.get('id')}: {e}")
                        continue
                for t_data in state.get('trailing_positions', []):
                    try:
                        parent = self.position_manager.positions.get(t_data['parent_id'])
                        if not parent or parent.status == PositionStatus.CLOSED:
                            continue
                        if t_data['id'] in self.position_manager.trailing_positions:
                            continue
                        trailing = TrailingPosition(
                            id=t_data['id'],
                            parent_id=t_data['parent_id'],
                            symbol=t_data['symbol'],
                            side=t_data['side'],
                            entry_price=t_data['entry_price'],
                            volume=t_data['volume'],
                            current_stop=t_data['current_stop'],
                            step=t_data['step'],
                            highest_price=t_data['highest_price'],
                            lowest_price=t_data['lowest_price'],
                            created_at=t_data.get('created_at', time.time()),
                            trailing_order_id=t_data.get('trailing_order_id'),
                            parent_tp1_hit=t_data.get('parent_tp1_hit', False),
                            parent_tp2_hit=t_data.get('parent_tp2_hit', False),
                            parent_fast_close_phase=t_data.get('parent_fast_close_phase', 0),
                            close_attempts=t_data.get('close_attempts', 0),
                            _retry_active=False,
                        )
                        self.position_manager.trailing_positions[trailing.id] = trailing
                        logger.info(f"Восстановлен трейлинг {trailing.symbol}")
                    except Exception as e:
                        logger.error(f"Пропуск повреждённого трейлинга: {t_data.get('id')}: {e}")
                        continue

            for pos_data in real_positions:
                try:
                    symbol = pos_data['symbol']
                    side = 'buy' if pos_data['side'] == 'long' else 'sell'
                    exists = any(p.symbol == symbol and p.side == side and p.status != PositionStatus.CLOSED
                                 for p in self.position_manager.positions.values())
                    if not exists:
                        position = await self._create_position_from_exchange_data(pos_data)
                        if position:
                            self.position_manager.positions[position.id] = position
                            logger.info(f"Восстановлена новая позиция с биржи: {symbol} {side} по цене {position.entry_price}")
                except Exception as e:
                    logger.error(f"Ошибка восстановления позиции с биржи {pos_data.get('symbol')}: {e}")
                    continue

        if current_prices:
            await self.position_manager.update_positions(current_prices)
            logger.info("Синхронизация с биржей выполнена успешно")

        for trail in self.position_manager.trailing_positions.values():
            if trail.closed_at is None:
                try:
                    await self.position_manager._ensure_trailing_stop_order(trail)
                except Exception as e:
                    logger.error(f"Не удалось восстановить стоп для трейлинга {trail.symbol}: {e}")

        await self.position_manager._update_allocated_volume()
        normal_count = await self.position_manager.get_normal_positions_count()
        trailing_count = await self.position_manager.get_trailing_positions_count()
        await self.risk_manager.update_position_counts(normal_count, trailing_count)
        await self.capital_manager.sync_with_exchange()

        await self.position_manager._health_check_positions()
        logger.info("Загрузка активных позиций завершена")

    def _load_positions_sync(self, state_file):
        return safe_json_load(state_file)

    async def _sync_orders_for_position(self, position: Position):
        if position.stop_order_id:
            try:
                order = await asyncio.wait_for(
                    self.exchange.get_order_status(position.stop_order_id, position.symbol),
                    timeout=10.0
                )
                if order is None or order.status not in (OrderStatus.OPEN, OrderStatus.PENDING):
                    position.stop_order_id = None
            except Exception:
                position.stop_order_id = None
        if position.stop_order_id is None and position.remaining_volume > 0:
            await self.position_manager._recreate_stop_order(position)

        if position.tp1_order_id:
            try:
                order = await asyncio.wait_for(
                    self.exchange.get_order_status(position.tp1_order_id, position.symbol),
                    timeout=10.0
                )
                if order is None or order.status not in (OrderStatus.OPEN, OrderStatus.PENDING):
                    position.tp1_order_id = None
            except Exception:
                position.tp1_order_id = None
        if position.tp1_order_id is None and not position.tp1_hit and position.remaining_volume > 0:
            await self.position_manager._recreate_tp1(position)

        if position.tp2_order_id:
            try:
                order = await asyncio.wait_for(
                    self.exchange.get_order_status(position.tp2_order_id, position.symbol),
                    timeout=10.0
                )
                if order is None or order.status not in (OrderStatus.OPEN, OrderStatus.PENDING):
                    position.tp2_order_id = None
            except Exception:
                position.tp2_order_id = None
        if position.tp2_order_id is None and position.tp1_hit and not position.tp2_hit and position.remaining_volume > 0:
            await self.position_manager._recreate_tp2(position)

    async def _save_all_state(self):
        try:
            await self._save_active_positions()
        except Exception as e:
            logger.error(f"Ошибка сохранения позиций: {e}")
        try:
            await self.risk_manager.save_state()
        except Exception as e:
            logger.error(f"Ошибка сохранения состояния риска: {e}")
        try:
            await self.symbol_trade_tracker.save_state()
        except Exception as e:
            logger.error(f"Ошибка сохранения истории сделок: {e}")
        try:
            await self.one_sided_signal_guard._save_state_async()
        except Exception as e:
            logger.error(f"Ошибка сохранения состояния OneSidedSignalGuard: {e}")
        try:
            await self.signal_tracker._save_state()
        except Exception as e:
            logger.error(f"Ошибка сохранения состояния деградации сигналов: {e}")

    async def _save_active_positions(self):
        positions = await self.position_manager.get_all_active_positions_safe()
        trailing = await self.position_manager.get_trailing_positions_safe()
        state = {
            'positions': [
                {
                    'id': p.id, 'symbol': p.symbol, 'side': p.side,
                    'entry_price': p.entry_price, 'volume': p.volume, 'remaining_volume': p.remaining_volume,
                    'stop_loss': p.stop_loss, 'status': p.status.value,
                    'position_type': p.position_type, 'created_at': p.created_at,
                    'tp1_hit': p.tp1_hit, 'tp2_hit': p.tp2_hit, 'breakeven_activated': p.breakeven_activated,
                    'tp1_hit_time': p.tp1_hit_time, 'tp1_hit_price': p.tp1_hit_price,
                    'stop_update_failure_count': p.stop_update_failure_count,
                    'fast_close_phase': p.fast_close_phase,
                    'fast_close_phase_start_time': p.fast_close_phase_start_time,
                    'fast_close_phase_start_price': p.fast_close_phase_start_price,
                    'fast_close_phase1_completed': p.fast_close_phase1_completed,
                    'fast_close_phase2_completed': p.fast_close_phase2_completed,
                    'fast_close_phase3_completed': p.fast_close_phase3_completed,
                    'fast_close_initial_target_pct': p.fast_close_initial_target_pct,
                    'fast_close_fallback_activated': p.fast_close_fallback_activated,
                    'fast_close_trailing_stop': p.fast_close_trailing_stop,
                    'fast_close_trailing_highest': p.fast_close_trailing_highest,
                    'fast_close_trailing_lowest': p.fast_close_trailing_lowest,
                    'fast_move_activated': p.fast_move_activated,
                    'fast_move_start_time': p.fast_move_start_time,
                    'fast_move_start_price': p.fast_move_start_price,
                    'weakness_check_started': p.weakness_check_started,
                    'weakness_activation_price': p.weakness_activation_price,
                    'weakness_exited_zone': p.weakness_exited_zone,
                    'weakness_return_timer_started': p.weakness_return_timer_started,
                    'alt_protection_applied': p.alt_protection_applied,
                    'alt_tp1_tolerance_triggered': p.alt_tp1_tolerance_triggered,
                    'alt_tp1_tolerance_timestamp': p.alt_tp1_tolerance_timestamp,
                    'alt_early_profit_triggered': p.alt_early_profit_triggered,
                    'alt_early_profit_timestamp': p.alt_early_profit_timestamp,
                    'alt_early_profit_min_move_pct': p.alt_early_profit_min_move_pct,
                    'alt_post_tp1_stall_triggered': p.alt_post_tp1_stall_triggered,
                    'alt_post_tp1_stall_timestamp': p.alt_post_tp1_stall_timestamp,
                    'alt_post_tp1_stall_min_move_pct': p.alt_post_tp1_stall_min_move_pct,
                    'entry_zone_touch_count': p.entry_zone_touch_count,
                    'entry_zone_touch_timestamps': p.entry_zone_touch_timestamps,
                    'entry_zone_last_touch_time': p.entry_zone_last_touch_time,
                    'entry_zone_touch_active': p.entry_zone_touch_active,
                    '_entry_zone_last_touch_monotonic': p._entry_zone_last_touch_monotonic,
                    '_entry_zone_triggered': p._entry_zone_triggered,
                    '_neutral_close': p._neutral_close,
                    '_trade_recorded': p._trade_recorded,
                    '_recorded_volume': p._recorded_volume,
                    '_full_trade_recorded': p._full_trade_recorded,
                    'exited_with_loss': p.exited_with_loss,
                    'holding_time_warning_logged': p.holding_time_warning_logged,
                    'max_holding_time_seconds': p.max_holding_time_seconds,
                    'stop_order_id': p.stop_order_id,
                    'tp1_order_id': p.tp1_order_id,
                    'tp2_order_id': p.tp2_order_id,
                    'take_profit_1': p.take_profit_1,
                    'take_profit_2': p.take_profit_2,
                    'fast_close_retry_count': p.fast_close_retry_count,
                    'fast_close_last_retry_time': p.fast_close_last_retry_time,
                    '_alt_early_profit_cooldown': getattr(p, '_alt_early_profit_cooldown', None),
                    '_alt_tp1_tolerance_cooldown': getattr(p, '_alt_tp1_tolerance_cooldown', None),
                    '_alt_post_tp1_stall_cooldown': getattr(p, '_alt_post_tp1_stall_cooldown', None),
                    '_created_monotonic': p._created_monotonic,
                    '_fast_close_phase_start_monotonic': p._fast_close_phase_start_monotonic,
                    '_weakness_check_started_monotonic': p._weakness_check_started_monotonic,
                    '_weakness_return_timer_started_monotonic': p._weakness_return_timer_started_monotonic,
                    '_tp1_hit_monotonic': p._tp1_hit_monotonic,
                    '_entry_zone_touch_timestamps_monotonic': p._entry_zone_touch_timestamps_monotonic,
                    '_fast_close_phase_transitioned': p._fast_close_phase_transitioned,
                    '_last_holding_check_time': p._last_holding_check_time,
                    '_orphan_order_ids': list(getattr(p, '_orphan_order_ids', [])),
                }
                for p in positions
            ],
            'trailing_positions': [
                {
                    'id': t.id, 'parent_id': t.parent_id, 'symbol': t.symbol,
                    'side': t.side, 'entry_price': t.entry_price,
                    'volume': t.volume, 'current_stop': t.current_stop,
                    'step': t.step, 'highest_price': t.highest_price,
                    'lowest_price': t.lowest_price, 'created_at': t.created_at,
                    'trailing_order_id': t.trailing_order_id,
                    'parent_tp1_hit': t.parent_tp1_hit,
                    'parent_tp2_hit': t.parent_tp2_hit,
                    'parent_fast_close_phase': t.parent_fast_close_phase,
                    'close_attempts': t.close_attempts,
                    '_retry_active': t._retry_active,
                }
                for t in trailing
            ],
            'timestamp': time.time()
        }
        try:
            await asyncio.to_thread(self._save_positions_sync, state)
            logger.info(f"💾 Сохранено {len(state['positions'])} обычных и {len(state['trailing_positions'])} трейлинговых позиций")
        except Exception as e:
            logger.error(f"❌ Ошибка сохранения позиций: {e}")

    def _save_positions_sync(self, state):
        base_dir = os.path.dirname(os.path.abspath(__file__)) or '.'
        final_path = os.path.join(base_dir, 'active_positions.json')
        tmp_path = None
        try:
            with tempfile.NamedTemporaryFile(
                mode='w', dir=base_dir, delete=False, suffix='.tmp'
            ) as tf:
                json.dump(state, tf, indent=2, default=str)
                tf.flush()
                os.fsync(tf.fileno())
                tmp_path = tf.name
            os.replace(tmp_path, final_path)
        except Exception as e:
            logger.error(f"Ошибка сохранения active_positions.json: {e}")
            if tmp_path and os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except Exception:
                    pass
            raise

    async def _on_order_event(self, event: Dict):
        try:
            order_type = (event.get('orderType') or '').lower()
            stop_order_type = (event.get('stopOrderType') or '').lower()
            order_status = event.get('orderStatus', '')
            symbol_raw = event.get('symbol')
            if not symbol_raw:
                return
            symbol = cached_normalize_symbol(symbol_raw, add_slash=True)
            order_id = event.get('orderId')

            if order_id:
                now = time.time()
                if len(self._order_event_handled) >= self._order_event_maxsize:
                    for _ in range(self._order_event_maxsize // 5):
                        self._order_event_handled.popitem(last=False)
                if order_id in self._order_event_handled:
                    if now - self._order_event_handled[order_id] > 300:
                        del self._order_event_handled[order_id]
                    else:
                        return
                self._order_event_handled[order_id] = now

            if order_status in ('Filled', 'Closed'):
                await self.exchange._decrement_orders_count(symbol)

            is_stop_event = (
                'stop' in order_type
                or 'stop' in stop_order_type
            )
            is_tp_event = (
                'takeprofit' in stop_order_type
                or 'take_profit' in stop_order_type
            )

            if not (is_stop_event or is_tp_event):
                return
            if order_status not in ('Filled', 'Closed'):
                return

            if is_tp_event and not is_stop_event:
                await self._handle_tp_event_from_ws(symbol, event, order_id)
                return

            logger.info(
                f"📨 Стоп исполнен: {symbol} {order_status} (orderId={order_id})"
            )

            exec_price = None
            for key in ('avgPrice', 'execPrice', 'lastPrice', 'price'):
                v = event.get(key)
                if v:
                    try:
                        exec_price = float(v)
                        break
                    except (TypeError, ValueError):
                        continue
            if not exec_price:
                async with self._prices_lock:
                    exec_price = self.current_prices.get(symbol)
            if not exec_price:
                ticker = await self.exchange.get_ticker(symbol)
                exec_price = ticker['last'] if ticker else None
            if not exec_price:
                logger.warning(f"Нет цены для {symbol}, стоп-обработка пропущена")
                return

            # Снимок под локом (коротко, без I/O).
            async with GlobalLockManager.locked('risk', 'positions'):
                affected_snapshot = [
                    p for p in self.position_manager.positions.values()
                    if p.symbol == symbol
                    and p.status not in (PositionStatus.CLOSED, PositionStatus.TRAILING)
                ]
                trails_snapshot = [
                    t for t in self.position_manager.trailing_positions.values()
                    if t.symbol == symbol and t.closed_at is None
                ]

            # Обработка нормальных позиций.
            # ВАЖНО: порядок локов  risk -> positions -> symbol_X
            # совпадает с update_positions — это исключает AB-BA
            # deadlock с _update_single_position.
            for pos in affected_snapshot:
                should_retry = False
                volume_closed = 0.0
                try:
                    async with GlobalLockManager.locked('risk', 'positions'):
                        sym_lock = await self.position_manager._get_symbol_lock(pos.symbol)
                        async with sym_lock:
                            if (pos.id not in self.position_manager.positions
                                    or pos.status in (PositionStatus.CLOSED, PositionStatus.TRAILING)
                                    or getattr(pos, '_full_trade_recorded', False)
                                    or pos._closing_in_progress):
                                continue

                            pos._closing_in_progress = True
                            volume_closed = pos.remaining_volume

                            if pos.side == 'buy':
                                loss_pct = (exec_price - pos.entry_price) / pos.entry_price * 100
                            else:
                                loss_pct = (pos.entry_price - exec_price) / pos.entry_price * 100
                            if loss_pct < 0:
                                await self.event_bus.publish(
                                    'stop_loss_hit', symbol=symbol, loss_percent=loss_pct
                                )

                            await self.position_manager._cancel_order_safe(
                                pos.stop_order_id, pos.symbol, "stop_loss"
                            )
                            await self.position_manager._cancel_order_safe(
                                pos.tp1_order_id, pos.symbol, "TP1"
                            )
                            await self.position_manager._cancel_order_safe(
                                pos.tp2_order_id, pos.symbol, "TP2"
                            )
                            pos.stop_order_id = None
                            pos.tp1_order_id = None
                            pos.tp2_order_id = None

                            try:
                                await self.position_manager._record_trade_if_needed(
                                    pos, exec_price,
                                    closed_volume=volume_closed,
                                    full_realization=True,
                                )
                                record_ok = True
                            except Exception as e:
                                logger.error(
                                    f"❌ Ошибка записи сделки {symbol} при стоп-филле: {e}",
                                    exc_info=True
                                )
                                record_ok = False

                            if record_ok:
                                pos.status = PositionStatus.CLOSED
                                pos.remaining_volume = 0.0
                                self.position_manager.positions.pop(pos.id, None)
                                pos._closing_in_progress = False
                            else:
                                should_retry = True
                                pos._error_info = f"record_failed_on_stop_fill: {pos._error_info}"
                                pos._error_time = time.time()
                                pos._retry_task_active = True
                                # _closing_in_progress оставляем True —
                                # _update_single_position не будет трогать.

                            await self.position_manager._update_allocated_volume()
                            if self.risk_manager:
                                normal = await self.position_manager.get_normal_positions_count()
                                trailing = await self.position_manager.get_trailing_positions_count()
                                await self.risk_manager.update_position_counts(normal, trailing)

                            logger.info(
                                f"✅ Позиция {symbol} финализирована по стоп-филлу "
                                f"@ {exec_price:.6f}"
                            )
                except Exception as e:
                    logger.error(
                        f"Ошибка финализации {symbol} по стоп-филлу: {e}",
                        exc_info=True
                    )

                if should_retry:
                    asyncio.create_task(
                        self._retry_record_trade_after_stop(
                            pos, exec_price, volume_closed
                        )
                    )

            for trail in trails_snapshot:
                if trail.side == 'buy':
                    loss_pct = (exec_price - trail.entry_price) / trail.entry_price * 100
                else:
                    loss_pct = (trail.entry_price - exec_price) / trail.entry_price * 100
                if loss_pct < 0:
                    await self.event_bus.publish(
                        'stop_loss_hit', symbol=symbol, loss_percent=loss_pct
                    )

            for trail in trails_snapshot:
                if trail.trailing_order_id == order_id:
                    await self.position_manager.finalize_trailing_on_stop_fill(
                        trail, exec_price
                    )
                    break
                else:
                    try:
                        order = await asyncio.wait_for(
                            self.exchange.get_order_status(
                                trail.trailing_order_id, trail.symbol
                            ),
                            timeout=5.0
                        )
                        if order is None or order.status not in (
                            OrderStatus.OPEN, OrderStatus.PENDING
                        ):
                            await self.position_manager.finalize_trailing_on_stop_fill(
                                trail, exec_price
                            )
                            break
                    except Exception as e:
                        logger.warning(
                            f"Не удалось проверить стоп {trail.trailing_order_id}: {e}"
                        )

        except Exception as e:
            logger.error(f"Ошибка обработки события: {e}", exc_info=True)

    async def _retry_record_trade_after_stop(
        self, position: Position, exec_price: float, volume_closed: float
    ):
        """Повторная запись сделки, если первая попытка на стоп-филле упала.
        Позиция уже закрыта на бирже, но PnL не записан — добиваемся
        успешной записи, не теряя капитал.

        Пока идёт retry, _closing_in_progress = True, поэтому
        _update_single_position и _sync_normal_positions_with_exchange
        не трогают эту позицию."""
        task = asyncio.current_task()
        bg = self.position_manager._background_tasks
        if task:
            bg.append(task)

        def _cleanup(t):
            if t in bg:
                bg.remove(t)

        if task:
            task.add_done_callback(_cleanup)

        success = False
        try:
            for attempt in range(20):
                if not self.running:
                    break

                if getattr(position, '_full_trade_recorded', False):
                    success = True
                    break

                if (getattr(position, '_recorded_volume', 0.0)
                        >= position.volume - 1e-9):
                    position._full_trade_recorded = True
                    success = True
                    break
                delay = min(300, 10 * (2 ** min(attempt, 5)))
                await asyncio.sleep(delay)
                try:
                    await self.position_manager._record_trade_if_needed(
                        position, exec_price,
                        closed_volume=volume_closed,
                        full_realization=True,
                    )
                    success = True
                    logger.info(
                        f"✅ Сделка {position.symbol} записана после retry "
                        f"(попытка {attempt + 1})"
                    )
                    break
                except Exception as e:
                    logger.warning(
                        f"Повтор записи сделки {position.symbol} "
                        f"({attempt + 1}/20): {e}"
                    )
            if not success:
                logger.critical(
                    f"🚨 {position.symbol}: PnL не записан после "
                    f"20 попыток. Применяем аварийный fallback-путь "
                    f"(volume={position.volume}, "
                    f"_recorded_volume={getattr(position, '_recorded_volume', 0.0)}, "
                    f"remaining={position.remaining_volume})"
                )

                try:
                    already_recorded = getattr(position, '_recorded_volume', 0.0)
                    remaining_to_record = max(
                        0.0, position.volume - already_recorded
                    )
                    delta = min(float(volume_closed), remaining_to_record)

                    if delta <= 0:
                        logger.warning(
                            f"Fallback: {position.symbol} уже учтён "
                            f"(_recorded_volume={already_recorded:.4f}, "
                            f"volume={position.volume:.4f}), пропускаем запись"
                        )
                    else:
                        if position.side == 'buy':
                            pnl_percent = (
                                (exec_price - position.entry_price)
                                / position.entry_price * 100
                            )
                        else:
                            pnl_percent = (
                                (position.entry_price - exec_price)
                                / position.entry_price * 100
                            )
                        pnl_usdt = (pnl_percent / 100.0) * delta

                        trade = TradeRecord(
                            timestamp=time.time(),
                            symbol=position.symbol,
                            side=position.side,
                            entry_price=position.entry_price,
                            exit_price=exec_price,
                            volume=delta,
                            pnl_percent=pnl_percent,
                            pnl_usdt=pnl_usdt,
                        )

                        # 1. Капитал — критично.
                        await self.capital_manager.record_trade_result(trade)

                        # 2. История по символу — best-effort.
                        if self.symbol_trade_tracker:
                            try:
                                await self.symbol_trade_tracker.record_trade_closed(
                                    symbol=position.symbol,
                                    pnl_percent=pnl_percent,
                                    tp1_hit=position.tp1_hit,
                                    tp2_hit=position.tp2_hit,
                                    breakeven_activated=False,
                                    full_realization=True,
                                )
                            except Exception as e:
                                logger.error(
                                    f"Fallback: ошибка записи в "
                                    f"symbol_trade_tracker "
                                    f"{position.symbol}: {e}"
                                )

                        # 3. Risk-manager — best-effort.
                        if self.risk_manager:
                            try:
                                await self.risk_manager.record_trade_exit(
                                    position.symbol, position.side,
                                    pnl_percent < 0
                                )
                                if pnl_percent > 0:
                                    await self.risk_manager.record_profit_event(
                                        'closed_win_fallback'
                                    )
                            except Exception as e:
                                logger.error(
                                    f"Fallback: ошибка "
                                    f"risk_manager.record_trade_exit "
                                    f"{position.symbol}: {e}"
                                )

                        position._recorded_volume = min(
                            getattr(position, "_recorded_volume", 0.0) + delta,
                            position.volume,
                        )

                        logger.warning(
                            f"⚠️ PnL для {position.symbol} зафиксирован через "
                            f"аварийный fallback: {pnl_percent:+.2f}% "
                            f"({pnl_usdt:+.2f} USDT, объём {delta:.2f})"
                        )

                except Exception as e:
                    logger.critical(
                        f"🚨🚨 Не удалось зафиксировать PnL для "
                        f"{position.symbol} даже через fallback-путь: {e}. "
                        f"ТРЕБУЕТСЯ РУЧНАЯ ПРОВЕРКА."
                    )

                # После любой попытки фолбэка — закрываем позицию локально.
                async with GlobalLockManager.locked('positions'):
                    position.status = PositionStatus.CLOSED
                    position.remaining_volume = 0.0
                    position._full_trade_recorded = True
                    position._error_info = (
                        "record_trade_after_stop_failed_forced_close"
                    )
                    position._error_time = time.time()
                    position._closing_in_progress = False
                    position._retry_task_active = False
                    self.position_manager.positions.pop(position.id, None)

                try:
                    await self.position_manager._update_allocated_volume()
                    if self.risk_manager:
                        normal = await self.position_manager.get_normal_positions_count()
                        trailing = await self.position_manager.get_trailing_positions_count()
                        await self.risk_manager.update_position_counts(
                            normal, trailing
                        )
                except Exception as e:
                    logger.error(
                        f"Ошибка обновления счётчиков после "
                        f"форс-финализации {position.symbol}: {e}"
                    )
        finally:
            if success:
                async with GlobalLockManager.locked('positions'):
                    position.status = PositionStatus.CLOSED
                    position.remaining_volume = 0.0
                    self.position_manager.positions.pop(position.id, None)
                position._closing_in_progress = False
                position._retry_task_active = False
                try:
                    await self.position_manager._update_allocated_volume()
                    if self.risk_manager:
                        normal = await self.position_manager.get_normal_positions_count()
                        trailing = await self.position_manager.get_trailing_positions_count()
                        await self.risk_manager.update_position_counts(normal, trailing)
                except Exception:
                    pass

    async def _handle_tp_event_from_ws(
        self, symbol: str, event: Dict, order_id: Optional[str]
    ) -> None:
        """
        Обработка TP-филла из приватного WS.
        Маршрутизирует в TP1/TP2-логику, чтобы не финализировать
        позицию целиком при частичном исполнении тейк-профита.
        """
        try:
            exec_price = None
            for key in ('avgPrice', 'execPrice', 'lastPrice', 'price'):
                v = event.get(key)
                if v:
                    try:
                        exec_price = float(v)
                        break
                    except (TypeError, ValueError):
                        continue
            if not exec_price:
                async with self._prices_lock:
                    exec_price = self.current_prices.get(symbol)
            if not exec_price:
                ticker = await self.exchange.get_ticker(symbol)
                exec_price = ticker['last'] if ticker else None
            if not exec_price:
                logger.warning(f"Нет цены для {symbol}, TP-обработка пропущена")
                return

            lock = await self.position_manager._get_lock()
            async with lock:
                affected = [
                    p for p in self.position_manager.positions.values()
                    if p.symbol == symbol
                    and p.status not in (PositionStatus.CLOSED, PositionStatus.TRAILING)
                ]

            for pos in affected:
                # Порядок локов ОБЯЗАН совпадать с update_positions
                # (risk → positions → symbol_X), иначе возможен AB-BA
                # deadlock:
                #   - update_positions держит risk+positions и ждёт symbol_X;
                #   - этот обработчик держал symbol_X и внутри
                #     _update_allocated_volume / _activate_trailing /
                #     _record_trade_if_needed (→ RiskManager) ждал
                #     positions / risk.
                # Тот же порядок уже используется в _on_order_event.
                async with GlobalLockManager.locked('risk', 'positions'):
                    sym_lock = await self.position_manager._get_symbol_lock(pos.symbol)
                    async with sym_lock:
                        if (
                            pos.id not in self.position_manager.positions
                            or pos.status in (PositionStatus.CLOSED, PositionStatus.TRAILING)
                        ):
                            continue

                        is_tp1 = (pos.tp1_order_id == order_id) and not pos.tp1_hit
                        is_tp2 = (
                            pos.tp2_order_id == order_id
                            and pos.tp1_hit
                            and not pos.tp2_hit
                        )
                        if not (is_tp1 or is_tp2):
                            continue

                        ratio = (
                            self.config.tp1_close_ratio if is_tp1
                            else self.config.tp2_close_ratio
                        )
                        target_volume = min(pos.volume * ratio, pos.remaining_volume)
                        if target_volume <= 0:
                            continue

                        try:
                            await self.position_manager._handle_partial_take_profit(
                                pos, order_id, target_volume, exec_price, is_tp1=is_tp1
                            )
                            logger.info(
                                f"📨 TP{'1' if is_tp1 else '2'} обработан из WS: "
                                f"{symbol} @ {exec_price:.6f}"
                            )
                        except Exception as e:
                            logger.error(
                                f"Ошибка обработки TP{'1' if is_tp1 else '2'} "
                                f"из WS для {symbol}: {e}",
                                exc_info=True,
                            )
                        return
        except Exception as e:
            logger.error(
                f"Ошибка _handle_tp_event_from_ws для {symbol}: {e}",
                exc_info=True,
            )

    async def _cleanup_order_event_ids(self):
        while self.running:
            await asyncio.sleep(3600)
            now = time.time()
            keys_to_remove = [k for k, v in self._order_event_handled.items() if now - v > 3600]
            for k in keys_to_remove:
                del self._order_event_handled[k]
            logger.debug(f"Очищены устаревшие ID, осталось {len(self._order_event_handled)}")

    async def _monitor_order_ws(self):
        while self.running:
            await asyncio.sleep(30)
            if not self.running:
                break
            try:
                if self.order_ws is None or not self.order_ws._running:
                    logger.warning("Приватный WebSocket неактивен, пытаемся перезапустить...")
                    if not self.running:
                        break
                    if self.order_ws:
                        await self.order_ws.close()
                    self.order_ws = OrderWebSocketManager(
                        exchange_name=self.config.exchange,
                        api_key=self.config.api_key,
                        api_secret=self.config.api_secret,
                        testnet=self.config.testnet
                    )
                    self.order_ws.set_callback(self._on_order_event)
                    await self.order_ws.connect()
                    logger.info("Приватный WebSocket успешно перезапущен")
                elif self.order_ws._websocket is None:
                    logger.warning(
                        "Приватный WS: _running=True, но _websocket=None, "
                        "форсируем реконнект"
                    )
                    try:
                        await self.order_ws._reconnect()
                    except Exception as e:
                        logger.error(f"Форсированный реконнект не удался: {e}")
            except Exception as e:
                logger.error(f"Ошибка мониторинга приватного WebSocket: {e}")

    async def _run_with_restart(
        self,
        coro_func,
        name: str,
        restart_delay: float = 5.0,
        max_restarts: int = 5,
        failure_window: float = 600.0,
    ):
        attempts = 0
        last_failure_ts = 0.0
        while self.running:
            try:
                await coro_func()
                logger.info(f"Задача {name} завершилась штатно, прекращаем перезапуски.")
                break
            except asyncio.CancelledError:
                raise
            except (ccxt.AuthenticationError, ccxt.BadSymbol, ccxt.AccountSuspended) as e:
                logger.critical(f"🚨 ФАТАЛЬНАЯ ОШИБКА в задаче {name}: {e}. Остановка бота.")
                self.running = False
                break
            except RuntimeError as e:
                if "balance sync critical" in str(e):
                    logger.critical(f"🚨 КРИТИЧЕСКАЯ ОШИБКА СИНХРОНИЗАЦИИ БАЛАНСА в задаче {name}: {e}. Остановка бота.")
                    self.running = False
                    break
                now = time.time()
                if now - last_failure_ts > failure_window:
                    attempts = 0
                attempts += 1
                last_failure_ts = now
                if attempts >= max_restarts:
                    logger.critical(f"🚨 ЗАДАЧА {name} ПЕРЕЗАПУЩЕНА {max_restarts} РАЗ ПОДРЯД. ОСТАНОВКА БОТА.")
                    self.running = False
                    break
                logger.error(f"Задача {name} упала (попытка {attempts}/{max_restarts}): {e}. Перезапуск через {restart_delay}с...")
                await asyncio.sleep(restart_delay)
            except Exception as e:
                now = time.time()
                if now - last_failure_ts > failure_window:
                    attempts = 0
                attempts += 1
                last_failure_ts = now
                if attempts >= max_restarts:
                    logger.critical(f"🚨 ЗАДАЧА {name} ПЕРЕЗАПУЩЕНА {max_restarts} РАЗ ПОДРЯД. ОСТАНОВКА БОТА.")
                    self.running = False
                    break
                logger.error(f"Задача {name} упала (попытка {attempts}/{max_restarts}): {e}. Перезапуск через {restart_delay}с...")
                await asyncio.sleep(restart_delay)

    async def shutdown(self):
        if hasattr(self, '_shutting_down') and self._shutting_down:
            return
        self._shutting_down = True
        self.running = False
        self.position_manager.running = False

        logger.info("🛑 Начало graceful shutdown...")

        if not hasattr(self, '_state_saved') or not self._state_saved:
            await asyncio.shield(self._save_all_state())
            self._state_saved = True

        if hasattr(self, 'symbol_trade_tracker'):
            await self.symbol_trade_tracker.wait_for_save_tasks()

        max_attempts = 10
        for attempt in range(max_attempts):
            async with GlobalLockManager.locked('risk', 'positions'):
                active_positions = await self.position_manager.get_all_active_positions_safe()
                if not active_positions:
                    break
                logger.info(f"Попытка {attempt+1}/{max_attempts} закрытия {len(active_positions)} позиций...")
                async with self._prices_lock:
                    prices_snapshot = self.current_prices.copy()
                for position in active_positions:
                    try:
                        current_price = prices_snapshot.get(position.symbol)
                        if current_price:
                            await asyncio.wait_for(
                                self.position_manager._close_position_with_retry(
                                    position, current_price, "shutdown", max_retries=5, retry_delay=2.0
                                ),
                                timeout=20.0
                            )
                    except Exception as e:
                        logger.error(f"Ошибка закрытия {position.symbol}: {e}")
            await asyncio.sleep(2)

        trailing_positions = await self.position_manager.get_trailing_positions_safe()
        if trailing_positions:
            logger.info(f"Закрытие {len(trailing_positions)} трейлинговых позиций...")
            async with self._prices_lock:
                prices_snapshot = self.current_prices.copy()
            for trail in trailing_positions:
                try:
                    current_price = prices_snapshot.get(trail.symbol)
                    if current_price:
                        await asyncio.wait_for(
                            self.position_manager.force_close_trailing(trail, current_price),
                            timeout=15.0
                        )
                except Exception as e:
                    logger.error(f"Ошибка закрытия трейлинга {trail.symbol}: {e}")

        remaining = await self.position_manager.get_all_active_positions_safe()
        if remaining:
            logger.warning(f"Осталось {len(remaining)} открытых позиций, принудительное закрытие по рынку")
            async with self._prices_lock:
                prices = self.current_prices.copy()
            for pos in remaining:
                try:
                    await asyncio.wait_for(
                        self.position_manager._close_position_with_retry(
                            pos, prices.get(pos.symbol, 0), "force_shutdown", max_retries=10, retry_delay=1.0
                        ),
                        timeout=30.0
                    )
                except Exception as e:
                    logger.error(f"Не удалось принудительно закрыть {pos.symbol}: {e}")

        if hasattr(self.position_manager, '_background_tasks'):
            for task in self.position_manager._background_tasks:
                if not task.done():
                    task.cancel()
            if self.position_manager._background_tasks:
                await asyncio.gather(*self.position_manager._background_tasks, return_exceptions=True)

        if getattr(self, '_rest_fetch_tasks', None):
            for t in list(self._rest_fetch_tasks):
                if not t.done():
                    t.cancel()
            await asyncio.gather(*self._rest_fetch_tasks, return_exceptions=True)
            self._rest_fetch_tasks.clear()

        if self.order_ws:
            await self.order_ws.close()

        await self.ws_manager.close()
        await self.data_fetcher.close()
        await self.exchange.disconnect()

        logger.info("✅ Бот полностью остановлен")

    async def run(self):
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

        try:
            logger.info("🚀 Запуск TradingBotAsync...")

            await self.exchange.connect()
            logger.info("✅ Подключение к бирже установлено")

            await self.ws_manager.connect()
            for symbol in self.config.futures_symbols:
                await self.ws_manager.subscribe_ticker(symbol, self._on_price_update)
            logger.info(f"✅ WebSocket подписан на {len(self.config.futures_symbols)} символов")

            await self._load_active_positions()
            logger.info("✅ Активные позиции загружены")

            if self.config.api_key and self.config.api_secret:
                self.order_ws = OrderWebSocketManager(
                    exchange_name=self.config.exchange,
                    api_key=self.config.api_key,
                    api_secret=self.config.api_secret,
                    testnet=self.config.testnet
                )
                self.order_ws.set_callback(self._on_order_event)
                await self.order_ws.connect()
                logger.info("✅ Приватный WebSocket ордеров подключён")

            tasks = [
                asyncio.create_task(self._run_with_restart(self._periodic_snapshot_flush, "snapshot_flush")),
                asyncio.create_task(self._run_with_restart(self._adjust_interval_task, "adjust_interval")),
                asyncio.create_task(self._run_with_restart(self._data_refresh_loop, "data_refresh")),
                asyncio.create_task(self._run_with_restart(self._status_print_loop, "status_print")),
                asyncio.create_task(self._run_with_restart(self._risk_update_loop, "risk_update")),
                asyncio.create_task(self._run_with_restart(self._health_check_loop, "health_check")),
                asyncio.create_task(self._run_with_restart(self._save_state_loop, "save_state")),
                asyncio.create_task(self._run_with_restart(self._cache_cleanup_loop, "cache_cleanup")),
                asyncio.create_task(self._run_with_restart(self._cleanup_loop, "cleanup")),
                asyncio.create_task(self._run_with_restart(self._monitor_order_ws, "monitor_order_ws")),
                asyncio.create_task(self._run_with_restart(self._cleanup_order_event_ids, "cleanup_order_ids")),
                asyncio.create_task(self._run_with_restart(self._clean_one_sided_guard_loop, "clean_one_sided_guard")),
                asyncio.create_task(self._run_with_restart(self._update_status_cache, "update_status_cache")),
            ]

            while self.running:
                await asyncio.sleep(1)

            logger.info("🛑 Получен сигнал остановки, завершаем фоновые задачи...")

            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

        except asyncio.CancelledError:
            logger.info("Бот отменён")
        except Exception as e:
            logger.critical(f"Критическая ошибка в run(): {e}", exc_info=True)
        finally:
            await self.shutdown()


# ==============================================================================
# ЗАПУСК
# ==============================================================================

async def main():
    config = IntegratedConfig()

    if os.path.exists(CONFIG_PATH):
        try:
            with open(CONFIG_PATH, 'r') as f:
                saved_config = json.load(f)
                for key, value in saved_config.items():
                    if hasattr(config, key):
                        setattr(config, key, value)
            logger.info(f"Загружена конфигурация из {CONFIG_PATH}")
        except Exception as e:
            logger.warning(f"Ошибка загрузки конфига: {e}")

    if not config.api_key or not config.api_secret:
        print(f"{ConsoleColors.RED_BRIGHT}❌ API ключи не найдены!{ConsoleColors.RESET}")
        print("Установите переменные окружения BYBIT_API_KEY и BYBIT_API_SECRET")
        print("ИЛИ укажите их в файле trading_config.json")
        return

    bot = TradingBotAsync(config)
    await bot.run()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print(f"\n{ConsoleColors.YELLOW}👋 Выход по запросу пользователя...{ConsoleColors.RESET}")
    except Exception as e:
        print(f"{ConsoleColors.RED_BRIGHT}❌ Критическая ошибка: {e}{ConsoleColors.RESET}")
        import traceback
        traceback.print_exc()