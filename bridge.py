#!/usr/bin/env python3
"""WeChat ClawBot (iLink) bridge for Muse.

Secrets policy: bot_token / context_token / qrcode values are never printed
to stdout, never logged, and only stored under state/ with mode 0600
(directories 0700). Status output contains booleans and metadata only.
"""
import argparse
import contextlib
import base64
import ctypes
import fcntl
import hashlib
import json
import mimetypes
import os
import queue
import re
import secrets
import select
import shutil
import signal
import sqlite3
import sys
import threading
import time
import uuid
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
STATE = ROOT / "state"
SESSION_FILE = STATE / "session.json"
PENDING_FILE = STATE / "pending_qr.json"
LOGIN_STATUS_FILE = STATE / "login_status.json"
VERIFY_CODE_FILE = STATE / "verify_code.txt"
QR_PNG = STATE / "qr.png"

DEFAULT_BASE = "https://ilinkai.weixin.qq.com"
CHANNEL_VERSION = "1.0.0"
# iLink-App-ClientVersion: version encoded 0x00MMNNPP as decimal (1.0.0).
CLIENT_VERSION = str(0x00010000)
CDN_BASE = "https://novac2c.cdn.weixin.qq.com/c2c"
INBOX = ROOT / "inbox"
OUTBOX = ROOT / "outbox"
ATTACHMENTS = ROOT / "attachments"
CONTEXTS = STATE / "contexts"
MEDIA_JOBS = STATE / "media_jobs"      # secret download params, 0700/0600
MEDIA_STATUS = STATE / "media_status"  # non-secret progress, agent-readable
QUOTA_FILE = STATE / "quota.json"
CURSOR_FILE = STATE / "cursor.json"
SEEN_FILE = STATE / "seen.json"
HEARTBEAT_FILE = STATE / "heartbeat.json"
PID_FILE = STATE / "bridge.pid"
LOCK_FILE = STATE / "bridge.lock"
AUTH_EXPIRED_FILE = STATE / "auth_expired.json"
LOG_FILE = ROOT / "logs" / "bridge.log"
# Defaults; every value below is overridable in config.json (same key
# names, snake_case) and falls back to these when missing/invalid.
CONFIG_DEFAULTS = {
    "text_chunk_chars": 500,
    "segment_interval_secs": 1,
    "bot_agent": "Muse/1.0",
    "client_id_prefix": "muse:",
    "quota_per_inbound": 10,
    "quota_window_secs": 24 * 3600,
    "proactive_min_interval_secs": 120,
    "media_chunk_bytes": 8 * 1024 * 1024,
    "media_chunk_attempts": 8,
    "media_download_deadline_secs": 1800,
    "media_workers": 2,
    "media_queue_max": 100,
    "media_max_attempts": 3,
    "media_retry_delays_secs": [30, 120],
    "media_failed_secret_retention_secs": 7 * 24 * 3600,
    "outbox_max_attempts": 3,
    "outbox_retry_delays_secs": [30, 120],
    "outbox_claim_timeout_secs": 120,
    "health_getupdates_stale_secs": 90,
    "health_outbox_stale_secs": 600,
    "health_inbox_stale_secs": 3600,
}
INBOX_SEQ_FILE = STATE / "inbox_seq.json"
INBOUND_DB = STATE / "inbound.db"


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def ensure_dirs() -> None:
    for d in (ROOT, STATE, INBOX, OUTBOX, ATTACHMENTS, CONTEXTS,
              MEDIA_JOBS, MEDIA_STATUS, ROOT / "logs"):
        d.mkdir(parents=True, exist_ok=True)
        os.chmod(d, 0o700)


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def atomic_write_json(path: Path, data: dict, mode: int = 0o600) -> None:
    ensure_dirs()
    path.parent.mkdir(parents=True, exist_ok=True)
    # Unique tmp name: main thread, download workers and CLI may write
    # neighbouring state files concurrently.
    tmp = path.parent / (f".{path.name}.{os.getpid()}."
                         f"{threading.get_ident()}.{uuid.uuid4().hex}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    os.chmod(tmp, mode)
    os.replace(tmp, path)
    os.chmod(path, mode)
    _fsync_dir(path.parent)


def write_json_if_absent(path: Path, data: dict,
                         mode: int = 0o600) -> bool:
    """Atomically create path only if absent. Returns True if created.

    Used for media completion notifications: deterministic filename +
    no-overwrite create makes crash/recovery idempotent and preserves
    an agent ack already written into the file.
    """
    ensure_dirs()
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        return False
    tmp = path.parent / (f".{path.name}.{os.getpid()}."
                         f"{threading.get_ident()}.{uuid.uuid4().hex}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, mode)
        try:
            os.link(tmp, path)  # atomic, fails if dest appeared
        except FileExistsError:
            return False
        os.chmod(path, mode)
        _fsync_dir(path.parent)
        return True
    finally:
        tmp.unlink(missing_ok=True)


def read_json(path: Path) -> dict | None:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def load_config() -> dict:
    cfg = dict(CONFIG_DEFAULTS)
    try:
        raw = json.loads((ROOT / "config.json").read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            cfg.update(raw)
    except Exception:
        pass
    return cfg


def cfg_num(key: str, cast=float):
    try:
        return cast(load_config().get(key, CONFIG_DEFAULTS[key]))
    except (TypeError, ValueError):
        return cast(CONFIG_DEFAULTS[key])


def cfg_delays(key: str) -> tuple:
    raw = load_config().get(key, CONFIG_DEFAULTS[key])
    try:
        vals = tuple(float(x) for x in raw)
        return vals or tuple(CONFIG_DEFAULTS[key])
    except (TypeError, ValueError):
        return tuple(CONFIG_DEFAULTS[key])


def safe_id_component(value) -> str:
    """Filesystem-safe component for server-supplied ids.

    Prevents path traversal via a crafted message_id (../, slashes,
    NUL) in inbox/context/attachment paths. Normal numeric ids are
    unchanged."""
    safe = re.sub(r"[^A-Za-z0-9_-]", "_", str(value or ""))
    return safe or "_"


_seq_lock = threading.Lock()


def allocate_inbox_seq() -> int:
    """Local monotonic inbox sequence, durable across restarts.

    Allocated under a file lock before the inbox entry is written;
    a crash may leave a gap, never a duplicate or reordering."""
    ensure_dirs()
    with _seq_lock:
        fd = os.open(STATE / ".inbox_seq.lock",
                     os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            cur = read_json(INBOX_SEQ_FILE) or {}
            seq = int(cur.get("next_seq") or 1)
            atomic_write_json(INBOX_SEQ_FILE, {"next_seq": seq + 1})
            return seq
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)


def inbox_sort_key(entry: dict):
    seq = entry.get("seq")
    return (0, int(seq), "") if isinstance(seq, int) else (
        -1, 0, str(entry.get("received_at") or entry.get("create_time_ms")
                   or entry.get("message_id") or ""))


# ---------------------------------------------------------- inbound ledger --
# SQLite WAL is the authoritative inbound acceptance ledger: message_id,
# monotonic seq, seen and the inbox payload commit in ONE transaction,
# and the getupdates cursor commits with the payload's last message, so
# the cursor can never advance past an uncommitted message. inbox/*.json
# files are a materialized view written after commit (sentinel/agent
# interface unchanged, no-overwrite so acks survive). Legacy cursor /
# seen / seq files are migrated in on first use, backed up, and kept
# mirrored for rollback to the previous bridge version.
_ledger_lock = threading.Lock()


def _ledger_conn() -> sqlite3.Connection:
    ensure_dirs()
    conn = sqlite3.connect(INBOUND_DB, timeout=30.0)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, "
        "value TEXT)")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS messages ("
        "message_id TEXT PRIMARY KEY, seq INTEGER UNIQUE, "
        "kind TEXT NOT NULL, payload_json TEXT, "
        "materialized INTEGER NOT NULL DEFAULT 0, "
        "accepted_at TEXT NOT NULL)")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS seen ("
        "message_id TEXT PRIMARY KEY, accepted_at TEXT NOT NULL)")
    conn.commit()
    for suffix in ("", "-wal", "-shm"):
        try:
            os.chmod(str(INBOUND_DB) + suffix, 0o600)
        except OSError:
            pass
    return conn


def _ledger_meta_get(conn, key):
    row = conn.execute("SELECT value FROM meta WHERE key=?",
                       (key,)).fetchone()
    return row[0] if row else None


def _ledger_meta_set(conn, key, value):
    conn.execute("INSERT INTO meta(key,value) VALUES(?,?) "
                 "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                 (key, str(value)))


def ledger_init() -> None:
    """Create/migrate the ledger once; safe to call on every start."""
    with _ledger_lock:
        conn = _ledger_conn()
        try:
            if _ledger_meta_get(conn, "migrated_at"):
                return
            backup = STATE / "legacy-backup-advanced-20261228"
            backup.mkdir(parents=True, exist_ok=True)
            os.chmod(backup, 0o700)
            for legacy in (CURSOR_FILE, SEEN_FILE, INBOX_SEQ_FILE):
                if legacy.exists() and not (backup / legacy.name).exists():
                    shutil.copy2(legacy, backup / legacy.name)
                    os.chmod(backup / legacy.name, 0o600)
            conn.execute("BEGIN IMMEDIATE")
            cursor = (read_json(CURSOR_FILE) or {}).get(
                "get_updates_buf", "")
            if cursor:
                _ledger_meta_set(conn, "cursor", cursor)
            next_seq = int((read_json(INBOX_SEQ_FILE) or {}).get(
                "next_seq") or 1)
            for mid in (read_json(SEEN_FILE) or {}).get("ids", []):
                conn.execute(
                    "INSERT OR IGNORE INTO seen VALUES(?,?)",
                    (str(mid), now_iso()))
            for path in sorted(INBOX.glob("*.json")):
                entry = read_json(path)
                if not entry or not entry.get("message_id"):
                    continue
                seq = entry.get("seq")
                if not isinstance(seq, int) or conn.execute(
                        "SELECT 1 FROM messages WHERE seq=?",
                        (seq,)).fetchone():
                    seq = next_seq
                    next_seq += 1
                    entry = dict(entry, seq=seq)
                else:
                    next_seq = max(next_seq, seq + 1)
                conn.execute(
                    "INSERT OR IGNORE INTO messages VALUES(?,?,?,?,1,?)",
                    (str(entry["message_id"]), seq, "inbound",
                     json.dumps(entry, ensure_ascii=False), now_iso()))
                conn.execute(
                    "INSERT OR IGNORE INTO seen VALUES(?,?)",
                    (str(entry["message_id"]), now_iso()))
            _ledger_meta_set(conn, "next_seq", next_seq)
            _ledger_meta_set(conn, "migrated_at", now_iso())
            conn.commit()
            log("ledger_migrated", next_seq=next_seq)
        finally:
            conn.close()


def ledger_accept(message_id: str, entry: dict | None,
                  kind: str = "inbound",
                  cursor: str | None = None):
    """Atomically accept one message (+seen+seq, +cursor if given).

    Returns (seq, is_new, payload). Duplicate message_ids return the
    originally committed payload and never create a second row/seq."""
    ledger_init()
    with _ledger_lock:
        conn = _ledger_conn()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT seq, payload_json FROM messages "
                "WHERE message_id=?", (message_id,)).fetchone()
            if row is not None or conn.execute(
                    "SELECT 1 FROM seen WHERE message_id=?",
                    (message_id,)).fetchone():
                if cursor:
                    _ledger_meta_set(conn, "cursor", cursor)
                conn.commit()
                payload = (json.loads(row[1])
                           if row and row[1] else None)
                return (row[0] if row else None), False, payload
            seq, payload = None, None
            if entry is not None:
                next_seq = int(_ledger_meta_get(conn, "next_seq") or 1)
                wanted = entry.get("seq")
                if isinstance(wanted, int) and not conn.execute(
                        "SELECT 1 FROM messages WHERE seq=?",
                        (wanted,)).fetchone():
                    seq = wanted
                else:
                    seq = next_seq
                next_seq = max(next_seq, seq + 1)
                _ledger_meta_set(conn, "next_seq", next_seq)
                payload = dict(entry, seq=seq)
            conn.execute(
                "INSERT INTO messages VALUES(?,?,?,?,0,?)",
                (message_id, seq, kind,
                 json.dumps(payload, ensure_ascii=False)
                 if payload else None, now_iso()))
            conn.execute("INSERT INTO seen VALUES(?,?)",
                         (message_id, now_iso()))
            if cursor:
                _ledger_meta_set(conn, "cursor", cursor)
            conn.commit()
            return seq, True, payload
        finally:
            conn.close()


def ledger_set_cursor(cursor: str) -> None:
    ledger_init()
    with _ledger_lock:
        conn = _ledger_conn()
        try:
            conn.execute("BEGIN IMMEDIATE")
            _ledger_meta_set(conn, "cursor", cursor)
            conn.commit()
        finally:
            conn.close()


def ledger_cursor() -> str:
    ledger_init()
    with _ledger_lock:
        conn = _ledger_conn()
        try:
            return _ledger_meta_get(conn, "cursor") or ""
        finally:
            conn.close()


def ledger_is_seen(message_id: str) -> bool:
    if not INBOUND_DB.exists():
        return False
    ledger_init()
    with _ledger_lock:
        conn = _ledger_conn()
        try:
            return conn.execute(
                "SELECT 1 FROM seen WHERE message_id=?",
                (message_id,)).fetchone() is not None
        finally:
            conn.close()


def ledger_all_seen() -> list:
    ledger_init()
    with _ledger_lock:
        conn = _ledger_conn()
        try:
            return [r[0] for r in conn.execute(
                "SELECT message_id FROM seen ORDER BY rowid")]
        finally:
            conn.close()


def ledger_materialize(payload: dict) -> bool:
    """Write the inbox JSON view (no-overwrite) and mark materialized.
    Returns True if this call created the file."""
    path = INBOX / f"{safe_id_component(payload['message_id'])}.json"
    created = write_json_if_absent(path, payload)
    with _ledger_lock:
        conn = _ledger_conn()
        try:
            conn.execute(
                "UPDATE messages SET materialized=1 WHERE message_id=?",
                (str(payload["message_id"]),))
            conn.commit()
        finally:
            conn.close()
    return created


def ledger_reconcile() -> int:
    """Startup recovery: import stray inbox files, then materialize
    committed-but-unmaterialized payloads (crash after DB commit)."""
    ledger_init()
    with _ledger_lock:
        conn = _ledger_conn()
        try:
            known = {r[0] for r in conn.execute(
                "SELECT message_id FROM messages")}
        finally:
            conn.close()
    for path in sorted(INBOX.glob("*.json")):
        entry = read_json(path)
        if entry and entry.get("message_id") \
                and str(entry["message_id"]) not in known:
            _seq, _new, payload = ledger_accept(
                str(entry["message_id"]), entry)
            if payload:
                ledger_materialize(payload)
    with _ledger_lock:
        conn = _ledger_conn()
        try:
            rows = conn.execute(
                "SELECT payload_json FROM messages WHERE "
                "materialized=0 AND payload_json IS NOT NULL "
                "ORDER BY seq").fetchall()
        finally:
            conn.close()
    count = 0
    for (payload_json,) in rows:
        if ledger_materialize(json.loads(payload_json)):
            count += 1
    if count:
        log("ledger_reconciled", materialized=count)
    return count


def ledger_mark_processed(message_id: str) -> None:
    if not INBOUND_DB.exists():
        return
    with _ledger_lock:
        conn = _ledger_conn()
        try:
            row = conn.execute(
                "SELECT payload_json FROM messages WHERE message_id=?",
                (message_id,)).fetchone()
            if row and row[0]:
                payload = json.loads(row[0])
                payload["processed"] = True
                payload["processed_at"] = now_iso()
                conn.execute(
                    "UPDATE messages SET payload_json=? "
                    "WHERE message_id=?",
                    (json.dumps(payload, ensure_ascii=False), message_id))
                conn.commit()
        finally:
            conn.close()


def ledger_mirror_legacy() -> None:
    """Mirror DB cursor/seen/next_seq to legacy files for rollback.
    Best-effort: the DB stays authoritative if a mirror write fails."""
    try:
        with _ledger_lock:
            conn = _ledger_conn()
            try:
                cursor = _ledger_meta_get(conn, "cursor") or ""
                next_seq = int(_ledger_meta_get(conn, "next_seq") or 1)
                seen_ids = [r[0] for r in conn.execute(
                    "SELECT message_id FROM seen ORDER BY rowid")]
            finally:
                conn.close()
        if cursor:
            atomic_write_json(CURSOR_FILE,
                              {"get_updates_buf": cursor})
        atomic_write_json(SEEN_FILE, {"ids": seen_ids[-1000:]})
        atomic_write_json(INBOX_SEQ_FILE, {"next_seq": next_seq})
    except Exception as e:
        log("ledger_mirror_failed", error=type(e).__name__)


def sanitize_error_detail(text, limit: int = 160) -> str:
    """Redacted exception detail for logs: no URLs, query strings,
    long hex/base64 blobs (possible secrets), or whitespace breaks."""
    out = str(text or "")
    out = re.sub(r"https?://\S+", "<url>", out)
    out = re.sub(r"[A-Za-z0-9_\-]{24,}", "<redacted>", out)
    out = re.sub(r"\s+", "_", out).strip("_")
    return out[:limit] or "-"


# Functional health, surfaced in heartbeat.json (sentinel only needs
# "at"; extra fields are backward compatible).
_health = {"getupdates_last_ok_at": None,
           "getupdates_consecutive_failures": 0,
           "outbox_last_loop_at": None,
           "started_at": time.time()}
_health_lock = threading.Lock()


def health_update(**kw) -> None:
    with _health_lock:
        _health.update(kw)


# Boot identity for restart forensics: after a natural restart the
# sentinel/agent compares boot_id_hash before vs after to tell a plain
# process restart (same boot) from a VM reboot / machine migration
# (different boot, uptime resets). Only the sha256 prefix is recorded;
# the raw boot_id never leaves /proc. None on non-Linux / unreadable.
_boot_id_hash_cache: str | None = None
_boot_id_hash_read = False


def boot_id_hash() -> str | None:
    global _boot_id_hash_cache, _boot_id_hash_read
    if not _boot_id_hash_read:
        _boot_id_hash_read = True
        try:
            raw = Path("/proc/sys/kernel/random/boot_id") \
                .read_text(encoding="utf-8").strip()
            if raw:
                _boot_id_hash_cache = hashlib.sha256(
                    raw.encode("utf-8")).hexdigest()[:16]
        except OSError:
            _boot_id_hash_cache = None
    return _boot_id_hash_cache


def uptime_secs() -> float | None:
    try:
        return round(float(Path("/proc/uptime")
                           .read_text(encoding="utf-8").split()[0]), 1)
    except (OSError, ValueError, IndexError):
        return None


def app_headers() -> dict:
    return {
        "iLink-App-Id": "bot",
        "iLink-App-ClientVersion": CLIENT_VERSION,
    }


def random_uin_header() -> str:
    value = secrets.randbits(32)
    return base64.b64encode(str(value).encode("utf-8")).decode("ascii")


def http_json(method: str, url: str, headers: dict,
              body: dict | None = None, timeout: float = 15.0):
    """Return (http_status, parsed_json_or_None, error_str_or_None)."""
    data = None
    hdrs = dict(headers)
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            status = resp.status
    except urllib.error.HTTPError as e:
        raw = e.read()
        status = e.code
    except (urllib.error.URLError, TimeoutError, OSError) as e:
        return None, None, f"{type(e).__name__}: {e}"
    try:
        return status, json.loads(raw.decode("utf-8")), None
    except (ValueError, UnicodeDecodeError):
        return status, None, f"non-JSON response ({len(raw)} bytes)"


def fetch_qrcode(method: str, base: str = DEFAULT_BASE):
    """Fetch a binding QR code via GET or POST. Returns (summary, payload).

    summary never contains the qrcode value or the QR content URL.
    """
    url = f"{base}/ilink/bot/get_bot_qrcode?bot_type=3"
    if method == "GET":
        status, payload, err = http_json("GET", url, app_headers())
    elif method == "POST":
        headers = app_headers()
        headers["AuthorizationType"] = "ilink_bot_token"
        headers["X-WECHAT-UIN"] = random_uin_header()
        status, payload, err = http_json(
            "POST", url, headers, body={"local_token_list": []})
    else:
        raise ValueError(method)
    payload = payload if isinstance(payload, dict) else {}
    summary = {
        "method": method,
        "http_status": status,
        "error": err,
        "has_qrcode": bool(payload.get("qrcode")),
        "has_qrcode_img_content": bool(payload.get("qrcode_img_content")),
        "ret": payload.get("ret"),
        "errmsg": payload.get("errmsg"),
    }
    summary["ok"] = bool(
        status == 200 and summary["has_qrcode"]
        and summary["has_qrcode_img_content"])
    return summary, payload


def render_qr_png(content: str) -> None:
    import qrcode  # venv dependency

    ensure_dirs()
    img = qrcode.make(content)
    tmp = QR_PNG.with_suffix(".png.tmp")
    img.save(tmp)
    os.chmod(tmp, 0o600)
    os.replace(tmp, QR_PNG)
    os.chmod(QR_PNG, 0o600)


def cmd_login_start(_args) -> int:
    """Probe GET and POST, keep the working one (POST preferred per the
    current Tencent plugin protocol), render its QR image, save pending
    state. Prints only a non-secret summary and the QR PNG path; the
    qrcode value / QR content are never printed (open-source hygiene:
    stdout ends up in logs)."""
    ensure_dirs()
    results = {}
    payloads = {}
    for method in ("POST", "GET"):
        summary, payload = fetch_qrcode(method)
        results[method] = summary
        payloads[method] = payload
    chosen = None
    for method in ("POST", "GET"):
        if results[method]["ok"]:
            chosen = method
            break
    out = {"probe": results, "chosen_method": chosen}
    if not chosen:
        out["ok"] = False
        print(json.dumps(out, ensure_ascii=False))
        return 1
    payload = payloads[chosen]
    render_qr_png(payload["qrcode_img_content"])
    atomic_write_json(PENDING_FILE, {
        "qrcode": payload["qrcode"],
        "method": chosen,
        "base": DEFAULT_BASE,
        "created_at": now_iso(),
        "refresh_count": 0,
    })
    atomic_write_json(LOGIN_STATUS_FILE, {
        "status": "wait", "updated_at": now_iso(), "method": chosen,
    })
    out["ok"] = True
    out["qr_png"] = str(QR_PNG)
    print(json.dumps(out, ensure_ascii=False))
    return 0


def set_login_status(status: str, **extra) -> None:
    data = {"status": status, "updated_at": now_iso()}
    data.update(extra)
    atomic_write_json(LOGIN_STATUS_FILE, data)


def poll_qrcode_status(base: str, qrcode_value: str,
                       verify_code: str | None = None):
    params = {"qrcode": qrcode_value}
    if verify_code:
        params["verify_code"] = verify_code
    url = f"{base}/ilink/bot/get_qrcode_status?" + urllib.parse.urlencode(params)
    # 35s server long-poll; client timeout a bit above it. A client-side
    # timeout is treated as "wait" by the official client.
    status, payload, err = http_json("GET", url, app_headers(), timeout=40.0)
    if err or not isinstance(payload, dict):
        return {"status": "wait", "_poll_error": err or f"http {status}"}
    return payload


def wait_for_verify_code(deadline: float) -> str | None:
    """Wait until the owner relays the phone digits via verify_code.txt."""
    while time.time() < deadline:
        try:
            code = VERIFY_CODE_FILE.read_text(encoding="utf-8").strip()
        except OSError:
            code = ""
        if code:
            VERIFY_CODE_FILE.unlink(missing_ok=True)
            return code
        time.sleep(2)
    return None


def cmd_login_poll(args) -> int:
    """Poll until confirmed / expired / blocked / deadline.

    On confirmed: persist session.json (0600), remove pending + QR image.
    Prints a single non-secret JSON line as the final result.
    """
    ensure_dirs()
    pending = read_json(PENDING_FILE)
    if not pending or not pending.get("qrcode"):
        print(json.dumps({"ok": False, "status": "no_pending_qr"}))
        return 1
    base = pending.get("base") or DEFAULT_BASE
    qrcode_value = pending["qrcode"]
    deadline = time.time() + args.timeout_secs
    verify_code = None
    last_status = None
    while time.time() < deadline:
        resp = poll_qrcode_status(base, qrcode_value, verify_code)
        verify_code = None  # a code is sent on exactly one poll
        status = resp.get("status") or "wait"
        if status != last_status:
            set_login_status(status)
            last_status = status
        if status in ("wait", "scaned"):
            continue
        if "need_verifycode" in status:
            set_login_status("need_verifycode")
            last_status = "need_verifycode"
            code = wait_for_verify_code(deadline)
            if code is None:
                break
            verify_code = code
            continue
        if status == "scaned_but_redirect":
            host = resp.get("redirect_host") or ""
            if host.endswith(".weixin.qq.com") or host == "weixin.qq.com":
                base = f"https://{host}"
                pending["base"] = base
                atomic_write_json(PENDING_FILE, pending)
                continue
            set_login_status("redirect_rejected")
            print(json.dumps({"ok": False, "status": "redirect_rejected"}))
            return 1
        if status == "confirmed":
            session = {
                "bot_token": resp.get("bot_token"),
                "ilink_bot_id": resp.get("ilink_bot_id"),
                "ilink_user_id": resp.get("ilink_user_id"),
                "baseurl": resp.get("baseurl") or base,
                "saved_at": now_iso(),
            }
            if not all(session[k] for k in
                       ("bot_token", "ilink_bot_id", "ilink_user_id")):
                set_login_status("confirmed_missing_fields",
                                 fields=sorted(k for k, v in session.items() if v))
                print(json.dumps({"ok": False,
                                  "status": "confirmed_missing_fields"}))
                return 1
            atomic_write_json(SESSION_FILE, session, mode=0o600)
            PENDING_FILE.unlink(missing_ok=True)
            QR_PNG.unlink(missing_ok=True)
            set_login_status("confirmed")
            print(json.dumps({
                "ok": True, "status": "confirmed", "logged_in": True,
                "baseurl": session["baseurl"],
                "session_file_mode": oct(SESSION_FILE.stat().st_mode & 0o777),
            }))
            return 0
        if status in ("expired", "verify_code_blocked", "binded_redirect"):
            set_login_status(status)
            print(json.dumps({"ok": False, "status": status,
                              "refresh_count": pending.get("refresh_count", 0)}))
            return 2
        # Unknown status: record its name only, keep polling briefly.
        set_login_status(f"unknown:{status}")
        time.sleep(2)
    set_login_status("poll_timeout")
    print(json.dumps({"ok": False, "status": "poll_timeout"}))
    return 3


def cmd_status(_args) -> int:
    ensure_dirs()
    session = read_json(SESSION_FILE) or {}
    login = read_json(LOGIN_STATUS_FILE) or {}
    out = {
        "logged_in": bool(session.get("bot_token")
                          and session.get("ilink_bot_id")
                          and session.get("ilink_user_id")),
        "has_bot_token": bool(session.get("bot_token")),
        "has_ilink_bot_id": bool(session.get("ilink_bot_id")),
        "has_ilink_user_id": bool(session.get("ilink_user_id")),
        "baseurl": session.get("baseurl"),
        "saved_at": session.get("saved_at"),
        "login_status": login.get("status"),
        "pending_qr": PENDING_FILE.exists(),
    }
    if SESSION_FILE.exists():
        out["session_file_mode"] = oct(SESSION_FILE.stat().st_mode & 0o777)
        out["state_dir_mode"] = oct(STATE.stat().st_mode & 0o777)
    print(json.dumps(out, ensure_ascii=False))
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("login-start").set_defaults(fn=cmd_login_start)
    p = sub.add_parser("login-poll")
    p.add_argument("--timeout-secs", type=int, default=900)
    p.set_defaults(fn=cmd_login_poll)
    sub.add_parser("status").set_defaults(fn=cmd_status)
    sub.add_parser("run").set_defaults(fn=cmd_run)
    sub.add_parser("quota").set_defaults(fn=cmd_quota)
    sub.add_parser("inbox-list").set_defaults(fn=cmd_inbox_list)
    sub.add_parser("downloads").set_defaults(fn=cmd_downloads)
    p = sub.add_parser("retry-download")
    p.add_argument("job_id")
    p.set_defaults(fn=cmd_retry_download)
    p = sub.add_parser("ack")
    p.add_argument("message_id")
    p.set_defaults(fn=cmd_ack)
    p = sub.add_parser("queue-reply")
    p.add_argument("--to", required=True, help="inbox message_id to reply to")
    p.add_argument("--media", help="path to media file to send")
    p.add_argument("--kind", choices=["image", "video", "file"],
                   help="media kind (default: guess from extension)")
    p.set_defaults(fn=cmd_queue_reply)
    p = sub.add_parser("outbox-retry")
    p.add_argument("outbox_id")
    p.set_defaults(fn=cmd_outbox_retry)
    p = sub.add_parser("queue-proactive")
    p.add_argument("--media", help="path to media file to send")
    p.add_argument("--kind", choices=["image", "video", "file"])
    p.set_defaults(fn=cmd_queue_proactive)
    args = parser.parse_args()
    return args.fn(args)


# ---------------------------------------------------------------- daemon ---

_log_lock = threading.Lock()
_quota_lock = threading.Lock()
_stop = threading.Event()


def log(event: str, **kw) -> None:
    """Append a redacted log line. Never pass tokens or message text."""
    ensure_dirs()
    parts = [now_iso(), event] + [f"{k}={v}" for k, v in kw.items()]
    with _log_lock:
        try:
            if LOG_FILE.exists() and LOG_FILE.stat().st_size > 5_000_000:
                LOG_FILE.replace(LOG_FILE.with_suffix(".log.1"))
            with open(LOG_FILE, "a", encoding="utf-8") as f:
                f.write(" ".join(parts) + "\n")
            os.chmod(LOG_FILE, 0o600)
        except OSError:
            pass


# ------------------------------------------------------- media download ---
# 2026-12-28: a 551MB inbound PDF truncated at 367/253/178MB across three
# sends and was still accepted as "decrypted". Root causes: (1) file_item
# "len" arrives as a string (our own outbound code writes str(len(raw))),
# so the isinstance(int) expected-length check never fired; (2) the
# decrypt fallback accepted truncated plaintext when the magic matched.
# Fix: probe with Range, download in fixed chunks to a temp file (never
# whole-file in memory), verify every chunk and the final size, and treat
# any shortfall as incomplete -- never as success.



class IncompleteDownload(Exception):
    """Download finished short of the expected/declared total."""

    def __init__(self, expected: int, actual: int, range_supported):
        super().__init__(f"incomplete download: {actual}/{expected}")
        self.expected = expected
        self.actual = actual
        self.range_supported = range_supported


def parse_len_field(value) -> int:
    """file_item len may be int or digit string; anything else -> 0."""
    if isinstance(value, bool):
        return 0
    if isinstance(value, int):
        return value if value > 0 else 0
    if isinstance(value, str) and value.strip().isdigit():
        return int(value.strip())
    return 0


def _range_total(content_range: str | None) -> int:
    """Total from 'bytes 0-0/12345'; 0 when absent or '*'."""
    if not content_range or "/" not in content_range:
        return 0
    tail = content_range.rsplit("/", 1)[1].strip()
    return int(tail) if tail.isdigit() else 0


def _range_start(content_range: str | None) -> int:
    if not content_range:
        return -1
    m = re.match(r"bytes (\d+)-", content_range.strip())
    return int(m.group(1)) if m else -1


def download_url_to_file(url: str, dest: Path, expected_total: int = 0,
                         chunk_bytes: int | None = None,
                         attempts: int | None = None,
                         timeout: float = 120.0,
                         deadline_secs: float | None = None,
                         sleep=time.sleep, opener=None,
                         progress_cb=None) -> dict:
    """Download url to dest in Range chunks; raise IncompleteDownload if
    the result is short of the server-declared or expected total.

    Returns {bytes, total, range_supported, chunks, retries}.
    Never logs the URL (it carries an encrypted query param).
    """
    chunk_bytes = int(chunk_bytes or cfg_num("media_chunk_bytes", int))
    attempts = int(attempts or cfg_num("media_chunk_attempts", int))
    deadline_secs = float(
        deadline_secs or cfg_num("media_download_deadline_secs"))
    opener = opener or urllib.request.urlopen
    started = time.monotonic()
    info = {"bytes": 0, "total": 0, "range_supported": None,
            "chunks": 0, "retries": 0}

    def request(range_header: str | None):
        headers = {"Accept-Encoding": "identity",
                   "User-Agent": "Mozilla/5.0"}
        if range_header:
            headers["Range"] = range_header
        return urllib.request.Request(url, method="GET", headers=headers)

    def report_progress(offset: int, total: int) -> None:
        if progress_cb is not None:
            try:
                progress_cb(offset, total)
            except Exception:
                pass

    def stream_body(resp, fh, counter: list,
                    base_offset: int = 0, total_hint: int = 0) -> int:
        # counter[0] tracks bytes written even if read() raises mid-body,
        # so a dropped connection never desyncs file offset vs. counter.
        while True:
            block = resp.read(262144)
            if not block:
                break
            fh.write(block)
            counter[0] += len(block)
            report_progress(base_offset + counter[0], total_hint)
        return counter[0]

    def check_deadline():
        if time.monotonic() - started > deadline_secs:
            raise IncompleteDownload(expected_total or info["total"],
                                     info["bytes"],
                                     info["range_supported"])

    # Probe: Range bytes=0-0 tells us total size and Range support.
    total = 0
    probe_error = None
    for probe_try in range(attempts):
        check_deadline()
        try:
            with opener(request("bytes=0-0"), timeout=timeout) as resp:
                status = resp.status
                if status == 206:
                    info["range_supported"] = True
                    info["accept_ranges"] = resp.headers.get(
                        "Accept-Ranges")
                    total = _range_total(resp.headers.get("Content-Range"))
                    resp.read()
                    break
                if status == 200:
                    info["range_supported"] = False
                    # No Range: stream this very response to disk.
                    length = parse_len_field(
                        resp.headers.get("Content-Length"))
                    want = expected_total or length
                    counter = [0]
                    try:
                        with open(dest, "wb") as fh:
                            got = stream_body(resp, fh, counter,
                                              total_hint=want)
                    except Exception:
                        got = counter[0]
                    info.update(bytes=got, total=want, chunks=1)
                    if want and got < want:
                        probe_error = IncompleteDownload(want, got, False)
                        info["retries"] += 1
                        sleep(min(2 ** probe_try, 30))
                        continue  # retry whole download
                    return info
                probe_error = OSError(f"http_{status}")
        except IncompleteDownload:
            raise
        except Exception as e:  # connection drop, timeout, HTTPError...
            probe_error = e
        info["retries"] += 1
        sleep(min(2 ** probe_try, 30))
    if info["range_supported"] is False:
        # Whole-download retries exhausted while short.
        raise probe_error if isinstance(probe_error, IncompleteDownload) \
            else IncompleteDownload(expected_total, info["bytes"], False)
    if not info["range_supported"]:
        raise IncompleteDownload(expected_total, 0, None) \
            from probe_error

    if not total:
        total = expected_total
    if not total:
        # 206 but no total anywhere: chunk until a short read / 416.
        total = -1
    info["total"] = total if total > 0 else expected_total

    # Manifest resume: a previous interrupted attempt (bridge restart,
    # deadline) leaves dest + manifest; resume from the recorded offset
    # when the server total still matches. Sequential chunks only.
    manifest_path = Path(str(dest) + ".manifest.json")
    offset = 0
    if total > 0 and dest.exists():
        man = read_json(manifest_path) or {}
        man_offset = man.get("offset")
        if (man.get("total") == total
                and isinstance(man_offset, int)
                and 0 < man_offset <= total
                and dest.stat().st_size >= man_offset):
            offset = man_offset
            info["resumed_from"] = offset
            with open(dest, "r+b") as fh:
                fh.truncate(offset)
    info["bytes"] = offset
    report_progress(offset, total if total > 0 else expected_total)
    no_progress = 0
    with open(dest, "ab" if offset else "wb") as fh:
        while total < 0 or offset < total:
            check_deadline()
            end = offset + chunk_bytes - 1
            if total > 0:
                end = min(end, total - 1)
            got = 0
            counter = [0]
            try:
                with opener(request(f"bytes={offset}-{end}"),
                            timeout=timeout) as resp:
                    if resp.status == 416 and total < 0 and offset > 0:
                        break  # past EOF: done, total was unknown
                    if resp.status != 206:
                        raise OSError(f"http_{resp.status}_for_range")
                    start = _range_start(
                        resp.headers.get("Content-Range"))
                    if start not in (-1, offset):
                        raise OSError("content_range_start_mismatch")
                    got = stream_body(resp, fh, counter,
                                      base_offset=offset,
                                      total_hint=total if total > 0
                                      else expected_total)
            except urllib.error.HTTPError as e:
                if e.code == 416 and total < 0 and offset > 0:
                    break
                got = counter[0]
            except Exception:
                got = counter[0]
            if got > 0:
                fh.flush()
                os.fsync(fh.fileno())
                offset += got
                info["bytes"] = offset
                info["chunks"] += 1
                no_progress = 0
                try:
                    atomic_write_json(manifest_path, {
                        "total": total, "offset": offset,
                        "expected_total": expected_total,
                        "updated_at": now_iso()})
                except OSError:
                    pass
                report_progress(offset, total if total > 0
                                else expected_total)
                if total < 0 and got < chunk_bytes:
                    break  # short final chunk, unknown total
            else:
                no_progress += 1
                info["retries"] += 1
                if no_progress >= attempts:
                    raise IncompleteDownload(
                        total if total > 0 else expected_total,
                        offset, True)
                sleep(min(2 ** no_progress, 30))
    want = total if total > 0 else expected_total
    if want and offset < want:
        raise IncompleteDownload(want, offset, True)
    if expected_total and offset < expected_total:
        raise IncompleteDownload(expected_total, offset, True)
    info["bytes"] = offset
    if info["total"] <= 0:
        info["total"] = offset
    manifest_path.unlink(missing_ok=True)
    return info



# ---------------------------------------------------- async media jobs ---
# 2026-12-28: media used to download synchronously inside the getupdates
# loop (a 551MB file blocked text messages for ~6 minutes and WeChat
# showed "cannot connect"), and the original download parameters were
# never persisted, so an interrupted download could only be fixed by
# asking the owner to resend. Now: handle_message durably persists a
# secret job (state/media_jobs/, 0600) + a non-secret status
# (state/media_status/) + the inbox entry (attachment marked
# "downloading") before the cursor advances, and bounded worker threads
# download in the background. Terminal state creates exactly one
# deterministic completion inbox entry; success purges the secret job,
# failure keeps it (state=failed) for retry for
# MEDIA_FAILED_SECRET_RETENTION_SECS, then a scanner purges the secret
# while the non-secret status remains.

MEDIA_TERMINAL_STATUSES = ("completed", "failed", "incomplete",
                           "decrypt_failed")

_media_state_lock = threading.Lock()


def media_job_id(msg_id: str, idx: int) -> str:
    safe = re.sub(r"[^A-Za-z0-9_-]", "_", str(msg_id))
    return f"{safe}_{idx}"


def media_completion_id(msg_id: str, idx: int, cycle: int = 1) -> str:
    # Deterministic per download cycle: crash recovery reuses the same
    # id (exactly one notice), a manual retry after terminal failure
    # bumps the cycle so its outcome gets a fresh notice.
    safe = re.sub(r"[^A-Za-z0-9_-]", "_", str(msg_id))
    suffix = f"-{cycle}" if cycle and int(cycle) > 1 else ""
    return f"{safe}-media-{idx}-done{suffix}"


def _media_job_path(job_id: str) -> Path:
    return MEDIA_JOBS / f"{job_id}.json"


def _media_status_path(job_id: str) -> Path:
    return MEDIA_STATUS / f"{job_id}.json"


@contextlib.contextmanager
def _media_job_file_lock():
    """Serialize secret-job state transitions across bridge + CLI."""
    ensure_dirs()
    fd = os.open(MEDIA_JOBS / ".lock", os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


def media_summary(msg_id: str, idx: int, item: dict) -> dict:
    """Non-secret attachment placeholder/summary for inbox + status."""
    type_map = {2: "image_item", 3: "voice_item",
                4: "file_item", 5: "video_item"}
    sub = item.get(type_map.get(item.get("type"), ""), {}) or {}
    expected_plain = parse_len_field(sub.get("len"))
    cipher_hint = 0
    for field in ("mid_size", "video_size", "hd_size", "thumb_size"):
        cipher_hint = parse_len_field(sub.get(field))
        if cipher_hint:
            break
    expected_cipher = ((expected_plain // 16 + 1) * 16
                       if expected_plain else cipher_hint)
    return {
        "job_id": media_job_id(msg_id, idx),
        "item_type": item.get("type"),
        "file_name": sub.get("file_name"),
        "status": "downloading",
        "download_complete": False,
        "decrypted": False,
        "expected_plain_bytes": expected_plain or None,
        "expected_cipher_bytes": expected_cipher or None,
        "offset": 0,
        "total": expected_cipher or None,
    }


def _write_media_status(job_id: str, **fields) -> dict:
    with _media_state_lock:
        cur = read_json(_media_status_path(job_id)) or {"job_id": job_id}
        cur.update(fields)
        cur["updated_at"] = now_iso()
        atomic_write_json(_media_status_path(job_id), cur)
        return cur


def _completion_entry(status: dict) -> dict:
    result = status.get("result") or {}
    ok = status.get("status") == "completed"
    name = status.get("file_name") or result.get("file_name") or "媒体文件"
    label = "下载完成" if ok else "下载失败"
    return {
        "message_id": media_completion_id(
            status["message_id"], status["index"],
            int(status.get("cycle") or 1)),
        "kind": "media_download_complete" if ok
                else "media_download_failed",
        "synthetic": True,
        "original_message_id": status["message_id"],
        "reply_to_message_id": status["message_id"],
        "job_id": status["job_id"],
        "received_at": now_iso(),
        "completed_at": status.get("completed_at") or now_iso(),
        "create_time_ms": status.get("create_time_ms"),
        "text": f"【桥通知】媒体{label}：{name}",
        "voice_text": "",
        "item_types": [status.get("item_type")],
        "attachments": [result] if result else [],
        "processed": False,
    }


def _ensure_completion_inbox(status: dict) -> bool:
    entry = _completion_entry(status)
    _seq, is_new, payload = ledger_accept(
        entry["message_id"], entry, kind="completion")
    if payload:
        created = ledger_materialize(payload)
        return bool(is_new and created)
    return False


def _reconcile_terminal_job(job_id: str) -> bool:
    """If status is terminal, ensure completion inbox exists exactly
    once and apply secret retention. Returns True if terminal."""
    status = read_json(_media_status_path(job_id)) or {}
    if status.get("status") not in MEDIA_TERMINAL_STATUSES:
        return False
    _ensure_completion_inbox(status)
    with _media_job_file_lock():
        job = read_json(_media_job_path(job_id))
        if job is None:
            return True
        if status.get("status") == "completed":
            _media_job_path(job_id).unlink(missing_ok=True)
            _fsync_dir(MEDIA_JOBS)
        elif job.get("state") != "failed":
            job["state"] = "failed"
            job.setdefault("failed_at", status.get("completed_at")
                           or now_iso())
            job.setdefault(
                "purge_after",
                time.time() + cfg_num("media_failed_secret_retention_secs"))
            atomic_write_json(_media_job_path(job_id), job)
    return True


def classify_send_receipt(status, payload, err):
    """Classify a sendmessage receipt: (outcome, code).

    outcome is "sent" | "failed" | "unknown"; code is ("ret", n) /
    ("errcode", n) for definitive rejections, else a reason string.

    Measured receipts: a real delivery returns only
    {"message_id": ...} (ret absent). Account-level silent drops
    return HTTP 200 {"ret": 0} with no message_id and the phone
    never receives anything, so HTTP 200 / ret==0 alone must never
    count as sent. Anything ambiguous is "unknown": the outbox
    retries with the same persisted client_id (server dedupes),
    and quota is only consumed on a confirmed "sent".
    """
    if not isinstance(payload, dict):
        return "unknown", err or f"http={status} non-dict receipt"
    ret = payload.get("ret")
    errcode = payload.get("errcode")
    if isinstance(ret, int) and ret != 0:
        return "failed", ("ret", ret)
    if isinstance(errcode, int) and errcode != 0:
        return "failed", ("errcode", errcode)
    if status == 200 and payload.get("message_id") and not err:
        return "sent", None
    return "unknown", (f"http={status} ret={ret} errcode={errcode} "
                       f"has_message_id={bool(payload.get('message_id'))} "
                       f"err={err}")


class Bridge:
    def __init__(self, session: dict):
        self.token = session["bot_token"]
        self.bot_id = session["ilink_bot_id"]
        self.user_id = session["ilink_user_id"]
        self.base = (session.get("baseurl") or DEFAULT_BASE).rstrip("/")
        self.typing_ticket = None
        self.typing_ticket_at = 0.0
        self._typing_active = False
        self.media_manager = MediaDownloadManager(self)

    # -- transport ------------------------------------------------------
    def api_post(self, path: str, body: dict, timeout: float = 15.0):
        headers = app_headers()
        headers["AuthorizationType"] = "ilink_bot_token"
        headers["Authorization"] = f"Bearer {self.token}"
        headers["X-WECHAT-UIN"] = random_uin_header()
        payload = dict(body)
        payload["base_info"] = {"channel_version": CHANNEL_VERSION,
                                "bot_agent": str(load_config().get("bot_agent") or "Muse/1.0")}
        return http_json("POST", f"{self.base}{path}", headers,
                         body=payload, timeout=timeout)

    # -- quota ledger ---------------------------------------------------
    def quota_reset_on_inbound(self, context_token: str) -> None:
        with _quota_lock:
            prev = read_json(QUOTA_FILE) or {}
            atomic_write_json(QUOTA_FILE, {
                "remaining": int(cfg_num("quota_per_inbound", int)),
                "expires_at": time.time() + cfg_num("quota_window_secs"),
                "context_token": context_token,
                "to_user_id": self.user_id,
                "last_inbound_at": time.time(),
                "last_send_at": prev.get("last_send_at"),
                "exhausted": False,
            })

    def quota_snapshot(self) -> dict:
        return read_json(QUOTA_FILE) or {}

    def quota_consume(self, n: int = 1) -> None:
        with _quota_lock:
            q = read_json(QUOTA_FILE) or {}
            q["remaining"] = max(0, int(q.get("remaining", 0)) - n)
            q["last_send_at"] = time.time()
            atomic_write_json(QUOTA_FILE, q)

    def quota_mark_exhausted(self) -> None:
        with _quota_lock:
            q = read_json(QUOTA_FILE) or {}
            q["remaining"] = 0
            q["exhausted"] = True
            atomic_write_json(QUOTA_FILE, q)

    # -- typing ---------------------------------------------------------
    def _get_typing_ticket(self, context_token: str | None):
        if self.typing_ticket and time.time() - self.typing_ticket_at < 3600:
            return self.typing_ticket
        body = {"ilink_user_id": self.user_id}
        if context_token:
            body["context_token"] = context_token
        status, payload, err = self.api_post("/ilink/bot/getconfig", body)
        if isinstance(payload, dict) and payload.get("typing_ticket"):
            self.typing_ticket = payload["typing_ticket"]
            self.typing_ticket_at = time.time()
            return self.typing_ticket
        log("getconfig_failed", http=status, ret=(payload or {}).get("ret"))
        return None

    def send_typing(self, status_value: int,
                    context_token: str | None = None) -> None:
        ticket = self._get_typing_ticket(context_token)
        if not ticket:
            return
        self.api_post("/ilink/bot/sendtyping", {
            "ilink_user_id": self.user_id,
            "typing_ticket": ticket,
            "status": status_value,
        }, timeout=10.0)
        self._typing_active = status_value == 1

    # -- sending --------------------------------------------------------
    def send_item(self, to_user_id: str, context_token: str,
                  item: dict, client_id: str | None = None
                  ) -> tuple[bool, object]:
        status, payload, err = self.api_post("/ilink/bot/sendmessage", {
            "msg": {
                "from_user_id": "",
                "to_user_id": to_user_id,
                # Server dedupes by client_id (verified: same ID resent
                # 3x delivered once), so callers persist one ID per
                # segment before sending and reuse it on every retry.
                "client_id": client_id or (
                    f"{load_config().get('client_id_prefix') or 'muse:'}"
                    f"{int(time.time()*1000)}-{uuid.uuid4().hex[:8]}"),
                "message_type": 2,
                "message_state": 2,
                "context_token": context_token,
                "item_list": [item],
            },
        }, timeout=20.0)
        outcome, code = classify_send_receipt(status, payload, err)
        # Receipt fingerprint only; never log tokens or content.
        log("send_receipt", http=status, outcome=outcome,
            has_message_id=bool(isinstance(payload, dict)
                                and payload.get("message_id")),
            ret=payload.get("ret") if isinstance(payload, dict) else None,
            errcode=(payload.get("errcode")
                     if isinstance(payload, dict) else None))
        return outcome == "sent", code

    def upload_media(self, path: Path, kind: str, to_user_id: str):
        """Return (item_dict, cipher_len) or raise RuntimeError."""
        from Crypto.Cipher import AES
        from Crypto.Util.Padding import pad

        media_type = {"image": 1, "video": 2, "file": 3}[kind]
        raw = path.read_bytes()
        aes_key = secrets.token_bytes(16)
        cipher = AES.new(aes_key, AES.MODE_ECB).encrypt(pad(raw, 16))
        filekey = secrets.token_hex(16)
        status, payload, err = self.api_post("/ilink/bot/getuploadurl", {
            "filekey": filekey,
            "media_type": media_type,
            "to_user_id": to_user_id,
            "rawsize": len(raw),
            "rawfilemd5": hashlib.md5(raw).hexdigest(),
            "filesize": len(cipher),
            "no_need_thumb": True,
            "aeskey": aes_key.hex(),
        }, timeout=20.0)
        payload = payload if isinstance(payload, dict) else {}
        upload_param = payload.get("upload_param")
        upload_url = payload.get("upload_full_url")
        if not upload_url:
            if not upload_param:
                raise RuntimeError(
                    f"getuploadurl failed http={status} ret={payload.get('ret')}")
            upload_url = (f"{CDN_BASE}/upload?encrypted_query_param="
                          f"{urllib.parse.quote(upload_param)}&filekey={filekey}")
        encrypted_param = None
        last_err = None
        for _ in range(3):
            req = urllib.request.Request(
                upload_url, data=cipher, method="POST",
                headers={"Content-Type": "application/octet-stream"})
            try:
                with urllib.request.urlopen(req, timeout=60.0) as resp:
                    resp.read()
                    encrypted_param = resp.headers.get("x-encrypted-param")
                    if resp.status == 200 and encrypted_param:
                        break
                    last_err = f"cdn http={resp.status} param={bool(encrypted_param)}"
                    if 400 <= resp.status < 500:
                        break
            except urllib.error.HTTPError as e:
                last_err = f"cdn http={e.code}"
                if 400 <= e.code < 500:
                    break
            except (urllib.error.URLError, TimeoutError, OSError) as e:
                last_err = f"cdn {type(e).__name__}"
            time.sleep(2)
        if not encrypted_param:
            raise RuntimeError(f"cdn upload failed: {last_err}")
        media = {
            "encrypt_query_param": encrypted_param,
            # Official client writes aes_key as base64(hex-string).
            "aes_key": base64.b64encode(aes_key.hex().encode()).decode(),
            "encrypt_type": 1,
        }
        if kind == "image":
            item = {"type": 2, "image_item": {
                "media": media, "mid_size": len(cipher)}}
        elif kind == "video":
            item = {"type": 5, "video_item": {
                "media": media, "video_size": len(cipher)}}
        else:
            item = {"type": 4, "file_item": {
                "media": media, "file_name": path.name,
                "md5": hashlib.md5(raw).hexdigest(), "len": str(len(raw))}}
        return item

    # -- receiving ------------------------------------------------------
    def download_media(self, msg_id: str, idx: int, item: dict,
                       progress_cb=None) -> dict | None:
        """Download + decrypt inbound media, trying every source/key combo.

        Observed failure mode: some images' full_url payload does not
        decrypt with either advertised key, while others do. So try, in
        order: CDN-constructed URL and full_url for the main media, then
        the thumbnail media as a readable fallback; for each payload try
        every key candidate and plausible ciphertext slice lengths.
        """
        from Crypto.Cipher import AES
        from Crypto.Util.Padding import unpad

        type_map = {2: "image_item", 3: "voice_item",
                    4: "file_item", 5: "video_item"}
        sub = item.get(type_map.get(item.get("type"), ""), {}) or {}
        media = sub.get("media") or {}
        thumb = sub.get("thumb_media") or {}

        def decode_key(raw):
            if not raw:
                return None
            try:
                decoded = base64.b64decode(raw)
            except ValueError:
                return None
            if len(decoded) == 16:
                return decoded
            if len(decoded) == 32:
                try:
                    return bytes.fromhex(decoded.decode("ascii"))
                except (ValueError, UnicodeDecodeError):
                    return None
            return None

        key_candidates = []
        for cand in (decode_key(media.get("aes_key")),
                     decode_key(thumb.get("aes_key"))):
            if cand and cand not in key_candidates:
                key_candidates.append(cand)
        if sub.get("aeskey"):
            try:
                cand = bytes.fromhex(sub["aeskey"])
                if cand not in key_candidates:
                    key_candidates.append(cand)
            except ValueError:
                pass

        def urls_for(m):
            urls = []
            if m.get("encrypt_query_param"):
                urls.append(
                    f"{CDN_BASE}/download?encrypted_query_param="
                    f"{urllib.parse.quote(m['encrypt_query_param'], safe='')}")
            if m.get("full_url"):
                urls.append(m["full_url"])
            return urls

        sources = [("media", u) for u in urls_for(media)]
        sources += [("thumb", u) for u in urls_for(thumb)]
        if not sources:
            return None

        magics = (b"\xff\xd8\xff", b"\x89PNG", b"GIF8", b"RIFF",
                  b"#!OPUS", b"\x02#!SILK", b"ID3", b"OggS", b"%PDF",
                  b"\x00\x00\x00\x18ftyp", b"\x00\x00\x00\x20ftyp")

        def try_decrypt(data: bytes):
            if data.startswith(magics):
                return data  # already plaintext
            sizes = {len(data)}
            for field in ("mid_size", "hd_size", "thumb_size", "video_size"):
                v = sub.get(field)
                if isinstance(v, int) and 0 < v <= len(data):
                    sizes.add(v - v % 16)
                    sizes.add(((v + 15) // 16) * 16
                              if ((v + 15) // 16) * 16 <= len(data) else v)
            for size in sorted(sizes, reverse=True):
                if size % 16 or size == 0:
                    continue
                blob = data[:size]
                for key in key_candidates:
                    plain = AES.new(key, AES.MODE_ECB).decrypt(blob)
                    try:
                        out = unpad(plain, 16)
                    except ValueError:
                        # Magic-only acceptance is how truncated files
                        # passed as decrypted; never when length is known.
                        if not expected_plain and plain.startswith(magics):
                            return plain.rstrip(b"\x00")
                        continue
                    if expected_plain and len(out) != expected_plain:
                        continue
                    return out
            return None

        # Expected sizes. file_item len is plaintext length and may be a
        # string; image/video size fields are ciphertext lengths.
        expected_plain = parse_len_field(sub.get("len"))
        cipher_hint = 0
        for field in ("mid_size", "video_size", "hd_size", "thumb_size"):
            cipher_hint = parse_len_field(sub.get(field))
            if cipher_hint:
                break
        if expected_plain:
            expected_cipher = (expected_plain // 16 + 1) * 16
        else:
            expected_cipher = cipher_hint
        expected_md5 = (sub.get("md5") or "").lower() or None

        ext = {2: ".jpg", 3: ".silk", 4: "", 5: ".mp4"}.get(
            item.get("type"), "")
        name = sub.get("file_name") or f"item{idx}{ext}"
        name = re.sub(r"[^\w.\- ]", "_", Path(name).name) or f"item{idx}{ext}"
        dest_dir = ATTACHMENTS / safe_id_component(msg_id)
        dest_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(dest_dir, 0o700)
        dest = dest_dir / name

        def decrypt_file(cipher_path: Path, cipher_size: int):
            """Stream-decrypt cipher_path to dest. Returns (ok, plain_len,
            md5_hex). ok requires valid PKCS#7 unpad and, when known,
            plaintext length == expected_plain. Plaintext payloads
            (magic header, size == expected_plain) are copied as-is."""
            with open(cipher_path, "rb") as fh:
                head = fh.read(16)
            if head.startswith(magics) and (
                    not expected_plain or cipher_size == expected_plain):
                digest = hashlib.md5()
                with open(cipher_path, "rb") as src, open(dest, "wb") as out:
                    while True:
                        block = src.read(1024 * 1024)
                        if not block:
                            break
                        digest.update(block)
                        out.write(block)
                os.chmod(dest, 0o600)
                return True, cipher_size, digest.hexdigest()
            if cipher_size % 16 or cipher_size == 0:
                return False, 0, None
            with open(cipher_path, "rb") as fh:
                fh.seek(cipher_size - 16)
                last_block = fh.read(16)
            for key in key_candidates:
                tail = AES.new(key, AES.MODE_ECB).decrypt(last_block)
                try:
                    plain_tail = unpad(tail, 16)
                except ValueError:
                    continue
                plain_len = cipher_size - 16 + len(plain_tail)
                if expected_plain and plain_len != expected_plain:
                    continue
                digest = hashlib.md5()
                cipher = AES.new(key, AES.MODE_ECB)
                remaining = cipher_size
                with open(cipher_path, "rb") as src, open(dest, "wb") as out:
                    while remaining > 16:
                        take = min(1024 * 1024, remaining - 16)
                        block = cipher.decrypt(src.read(take))
                        digest.update(block)
                        out.write(block)
                        remaining -= take
                    digest.update(plain_tail)
                    out.write(plain_tail)
                os.chmod(dest, 0o600)
                return True, plain_len, digest.hexdigest()
            # Small/unknown-size media: legacy in-memory multi-slice try,
            # still bound by expected_plain when known.
            if cipher_size <= 64 * 1024 * 1024:
                plain = try_decrypt(cipher_path.read_bytes())
                if plain is not None and (
                        not expected_plain or len(plain) == expected_plain):
                    dest.write_bytes(plain)
                    os.chmod(dest, 0o600)
                    return True, len(plain), hashlib.md5(plain).hexdigest()
            return False, 0, None

        attempts = []
        incomplete = None   # (expected, actual, label, partial_path)
        fallback_raw = None  # (cipher_path, size, label) complete but
        #                      undecryptable; kept raw, decrypted=False
        for label, url in sources:
            tmp = dest_dir / f".tmp-{idx}-{label}"
            # Older builds renamed an incomplete tmp to <name>.partial
            # (orphaning its manifest). Restore it so Range resume can
            # continue from the recorded offset instead of restarting.
            legacy_partial = dest_dir / (name + ".partial")
            if (not tmp.exists() and legacy_partial.exists()
                    and Path(str(tmp) + ".manifest.json").exists()):
                os.replace(legacy_partial, tmp)
            try:
                info = download_url_to_file(
                    url, tmp, expected_total=expected_cipher,
                    chunk_bytes=int(cfg_num("media_chunk_bytes", int)),
                    attempts=int(cfg_num("media_chunk_attempts", int)),
                    progress_cb=progress_cb)
            except IncompleteDownload as e:
                attempts.append({
                    "source": label, "download_complete": False,
                    "expected": e.expected, "actual": e.actual,
                    "range_supported": e.range_supported})
                log("media_download_incomplete", message_id=msg_id,
                    item_type=item.get("type"), source=label,
                    expected=e.expected, actual=e.actual,
                    range_supported=e.range_supported)
                if incomplete is None:
                    incomplete = (e.expected, e.actual, label, tmp)
                continue
            except Exception as e:
                attempts.append({"source": label,
                                 "download_complete": False,
                                 "error": type(e).__name__})
                continue
            cipher_size = info["bytes"]
            ok, plain_len, md5_hex = decrypt_file(tmp, cipher_size)
            md5_ok = (expected_md5 is None or md5_hex == expected_md5)
            attempts.append({
                "source": label, "download_complete": True,
                "cipher_bytes": cipher_size, "total": info["total"],
                "range_supported": info["range_supported"],
                "chunks": info["chunks"], "retries": info["retries"],
                "decrypt_ok": ok, "plain_bytes": plain_len,
                "md5_ok": md5_ok if ok else None})
            if ok and md5_ok:
                tmp.unlink(missing_ok=True)
                return {"path": str(dest), "bytes": plain_len,
                        "file_name": sub.get("file_name"),
                        "decrypted": True, "download_complete": True,
                        "decrypt_ok": True,
                        "source": label,
                        "debug": {
                            "sub_keys": sorted(sub.keys()),
                            "media_keys": sorted(media.keys()),
                            "aeskey_len": len(sub.get("aeskey") or ""),
                            "media_aes_key_len":
                                len(media.get("aes_key") or ""),
                            "encrypt_type": media.get("encrypt_type"),
                            "mid_size": sub.get("mid_size"),
                            "hd_size": sub.get("hd_size"),
                            "thumb_size": sub.get("thumb_size"),
                            "expected_plain": expected_plain,
                            "key_candidates": len(key_candidates),
                            "attempts": attempts,
                        }}
            if ok and not md5_ok:
                log("media_md5_mismatch", message_id=msg_id,
                    item_type=item.get("type"), source=label,
                    plain_bytes=plain_len)
                dest.unlink(missing_ok=True)
                if incomplete is None:
                    incomplete = (expected_plain or cipher_size,
                                  plain_len, label, tmp)
                continue
            if fallback_raw is None:
                fallback_raw = (tmp, cipher_size, label)
            else:
                tmp.unlink(missing_ok=True)

        if fallback_raw is not None and incomplete is None:
            tmp, cipher_size, label = fallback_raw
            os.replace(tmp, dest)
            os.chmod(dest, 0o600)
            log("media_decrypt_failed_raw_kept", message_id=msg_id,
                item_type=item.get("type"), bytes=cipher_size,
                attempts=len(attempts))
            return {"path": str(dest), "bytes": cipher_size,
                    "file_name": sub.get("file_name"),
                    "decrypted": False, "download_complete": True,
                    "decrypt_ok": False, "source": label,
                    "debug": {"expected_plain": expected_plain,
                              "attempts": attempts}}
        if incomplete is not None:
            if fallback_raw is not None:
                fallback_raw[0].unlink(missing_ok=True)
            expected, actual, label, tmp = incomplete
            partial = dest_dir / (name + ".partial")
            if tmp.exists():
                # Keep tmp + manifest in place for Range resume on the
                # next attempt/restart; expose .partial as a hardlink
                # (same inode) so the partial bytes are inspectable
                # without destroying resumability.
                partial.unlink(missing_ok=True)
                try:
                    os.link(tmp, partial)
                except OSError:
                    try:
                        partial.symlink_to(tmp.name)
                    except OSError:
                        partial = tmp
                os.chmod(tmp, 0o600)
            log("media_incomplete_kept_partial", message_id=msg_id,
                item_type=item.get("type"), expected=expected,
                actual=actual)
            return {"path": str(partial), "bytes": actual,
                    "file_name": sub.get("file_name"),
                    "decrypted": False, "download_complete": False,
                    "decrypt_ok": False, "incomplete": True,
                    "expected_bytes": expected, "actual_bytes": actual,
                    "source": label,
                    "debug": {"expected_plain": expected_plain,
                              "attempts": attempts}}
        raise RuntimeError("all media download sources failed")
    def handle_message(self, msg: dict, seen: set,
                       cursor: str | None = None) -> bool:
        """Durably accept one inbound message; never download inline.

        Returns True when the message is durably accepted in the
        SQLite ledger (or durably skipped as non-owner/group/non-user);
        when cursor is given (payload's last message) it commits in the
        same transaction. Media items are persisted
        as secret jobs + non-secret status + an inbox entry marked
        "downloading" before returning; workers download async and a
        separate completion inbox entry reports the terminal result.
        """
        msg_id = str(msg.get("message_id") or "")
        if not msg_id:
            if cursor:
                ledger_set_cursor(cursor)
            return True
        if msg.get("from_user_id") != self.user_id or msg.get("group_id"):
            log("skip_non_owner_or_group", message_id=msg_id)
            ledger_accept(msg_id, None, kind="skipped", cursor=cursor)
            seen.add(msg_id)
            return True
        if msg.get("message_type") not in (1, None):
            log("skip_non_user_type", message_id=msg_id,
                message_type=msg.get("message_type"))
            ledger_accept(msg_id, None, kind="skipped", cursor=cursor)
            seen.add(msg_id)
            return True
        inbox_path = INBOX / f"{safe_id_component(msg_id)}.json"
        if msg_id in seen or ledger_is_seen(msg_id):
            # Duplicate redelivery: commit cursor if needed, make sure
            # the materialized view exists, never overwrite ack/quota.
            existing = read_json(inbox_path)
            _seq, _new, payload = ledger_accept(
                msg_id, existing, cursor=cursor)
            if payload:
                ledger_materialize(payload)
            seen.add(msg_id)
            return True
        if inbox_path.exists():
            existing = read_json(inbox_path)
            _seq, _new, payload = ledger_accept(
                msg_id, existing, cursor=cursor)
            if payload:
                ledger_materialize(payload)
            seen.add(msg_id)
            return True
        # Crash after job persist but before inbox: recover from job.
        safe = safe_id_component(msg_id)
        existing_jobs = sorted(MEDIA_JOBS.glob(f"{safe}_*.json"))
        if existing_jobs:
            for job_path in existing_jobs:
                job = read_json(job_path) or {}
                entry = job.get("inbox_entry")
                if entry:
                    _seq, _new, payload = ledger_accept(
                        msg_id, entry, cursor=cursor)
                    if payload:
                        ledger_materialize(payload)
                    break
            else:
                ledger_accept(msg_id, None, kind="skipped",
                              cursor=cursor)
            for job_path in existing_jobs:
                self.media_manager.enqueue(job_path.stem)
            seen.add(msg_id)
            return True
        context_token = msg.get("context_token")
        if context_token:
            self.quota_reset_on_inbound(context_token)
            atomic_write_json(CONTEXTS / f"{safe_id_component(msg_id)}.json", {
                "context_token": context_token,
                "to_user_id": self.user_id,
            })
        texts, attachments, voice_texts, kinds = [], [], [], []
        media_items = []
        for idx, item in enumerate(msg.get("item_list") or []):
            t = item.get("type")
            kinds.append(t)
            if t == 1:
                texts.append((item.get("text_item") or {}).get("text", ""))
            elif t in (2, 3, 4, 5):
                if t == 3:
                    vt = (item.get("voice_item") or {}).get("text")
                    if vt:
                        voice_texts.append(vt)
                summary = media_summary(msg_id, idx, item)
                attachments.append(summary)
                media_items.append((idx, item, summary))
        # Inbox deliberately excludes context_token/user ids/secrets.
        inbox_entry = {
            "message_id": msg_id,
            "received_at": now_iso(),
            "create_time_ms": msg.get("create_time_ms"),
            "text": "\n".join(x for x in texts if x),
            "voice_text": "\n".join(voice_texts),
            "item_types": kinds,
            "attachments": attachments,
            "processed": False,
        }
        # Persist secret jobs BEFORE inbox/cursor: after this point a
        # crash/restart resumes downloads without owner resending.
        for idx, item, summary in media_items:
            job_id = summary["job_id"]
            write_json_if_absent(_media_job_path(job_id), {
                "version": 1,
                "job_id": job_id,
                "message_id": msg_id,
                "index": idx,
                "item": item,
                "create_time_ms": msg.get("create_time_ms"),
                "inbox_entry": inbox_entry,
                "state": "pending",
                "attempts": 0,
                "cycle": 1,
                "created_at": now_iso(),
            })
            if not _media_status_path(job_id).exists():
                _write_media_status(
                    job_id, message_id=msg_id, index=idx,
                    item_type=summary["item_type"],
                    file_name=summary["file_name"],
                    create_time_ms=msg.get("create_time_ms"),
                    status="queued", offset=0,
                    total=summary["total"],
                    expected_plain_bytes=summary["expected_plain_bytes"],
                    expected_cipher_bytes=summary["expected_cipher_bytes"],
                    attempts=0, cycle=1, created_at=now_iso())
        # Atomic acceptance: seq+seen+payload(+cursor) one transaction,
        # then materialize the inbox JSON view.
        _seq, _is_new, payload = ledger_accept(
            msg_id, inbox_entry, cursor=cursor)
        if payload:
            ledger_materialize(payload)
        seen.add(msg_id)
        for _idx, _item, summary in media_items:
            self.media_manager.enqueue(summary["job_id"])
        log("inbox", message_id=msg_id, item_types=kinds,
            attachments=len(attachments))
        # Typing is best-effort; never block the getupdates loop on it.
        threading.Thread(
            target=lambda: self._typing_quiet(context_token),
            daemon=True).start()
        return True

    def _typing_quiet(self, context_token) -> None:
        try:
            self.send_typing(1, context_token)
        except Exception:
            pass


class MediaDownloadManager:
    """Bounded async media download workers + recovery scanner."""

    def __init__(self, bridge: "Bridge"):
        self.bridge = bridge
        self.queue: queue.Queue = queue.Queue(
            maxsize=int(cfg_num("media_queue_max", int)))
        self._lock = threading.Lock()
        self._queued: set = set()
        self._active: set = set()
        self._started = False

    def start(self) -> int:
        with self._lock:
            if self._started:
                return 0
            self._started = True
        workers = max(1, int(cfg_num("media_workers", int)))
        for i in range(workers):
            threading.Thread(target=self._worker_loop,
                             name=f"media-worker-{i}",
                             daemon=True).start()
        threading.Thread(target=self._scanner_loop,
                         name="media-scanner", daemon=True).start()
        recovered = self.scan_and_enqueue()
        log("media_workers_started", workers=workers,
            recovered=recovered)
        return recovered

    def enqueue(self, job_id: str) -> bool:
        with self._lock:
            if job_id in self._queued or job_id in self._active:
                return False
            try:
                self.queue.put_nowait(job_id)
            except queue.Full:
                # Job stays durably pending; scanner retries enqueue.
                log("media_queue_full", job_id=job_id)
                return False
            self._queued.add(job_id)
            return True

    def scan_and_enqueue(self) -> int:
        ensure_dirs()
        count = 0
        # Terminal statuses: ensure completion once even if secret gone.
        for status_path in sorted(MEDIA_STATUS.glob("*.json")):
            try:
                if _reconcile_terminal_job(status_path.stem):
                    continue
            except Exception as e:
                log("media_reconcile_error", job_id=status_path.stem,
                    error=type(e).__name__)
        for job_path in sorted(MEDIA_JOBS.glob("*.json")):
            job_id = job_path.stem
            try:
                if _reconcile_terminal_job(job_id):
                    continue
                job = read_json(job_path) or {}
                entry = job.get("inbox_entry")
                msg_id = job.get("message_id")
                if entry and msg_id:
                    write_json_if_absent(
                        INBOX / f"{safe_id_component(msg_id)}.json", entry)
                state = job.get("state")
                if state == "failed":
                    purge_after = job.get("purge_after") or 0
                    if purge_after and time.time() >= purge_after:
                        with _media_job_file_lock():
                            cur = read_json(job_path) or {}
                            if (cur.get("state") == "failed"
                                    and time.time()
                                    >= (cur.get("purge_after") or 0)):
                                job_path.unlink(missing_ok=True)
                                _fsync_dir(MEDIA_JOBS)
                                _write_media_status(
                                    job_id, secret_purged=True)
                                log("media_secret_purged", job_id=job_id)
                    continue
                if state == "retry_wait" and \
                        time.time() < (job.get("next_retry_at") or 0):
                    continue
                if state in ("pending", "running", "retry_wait"):
                    if self.enqueue(job_id):
                        count += 1
            except Exception as e:
                log("media_scan_error", job_id=job_id,
                    error=type(e).__name__)
        return count

    def _scanner_loop(self) -> None:
        while not _stop.is_set():
            _stop.wait(5)
            if _stop.is_set():
                break
            try:
                self.scan_and_enqueue()
            except Exception as e:
                log("media_scanner_error", error=type(e).__name__)

    def _worker_loop(self) -> None:
        while not _stop.is_set():
            try:
                job_id = self.queue.get(timeout=1)
            except queue.Empty:
                continue
            with self._lock:
                self._queued.discard(job_id)
                self._active.add(job_id)
            try:
                self._process(job_id)
            except Exception as e:
                log("media_worker_error", job_id=job_id,
                    error=type(e).__name__)
            finally:
                with self._lock:
                    self._active.discard(job_id)
                self.queue.task_done()

    def _process(self, job_id: str) -> None:
        if _reconcile_terminal_job(job_id):
            return
        with _media_job_file_lock():
            job = read_json(_media_job_path(job_id))
            if not job or job.get("state") == "failed":
                return
            if job.get("state") == "retry_wait" and \
                    time.time() < (job.get("next_retry_at") or 0):
                return
            attempts = int(job.get("attempts") or 0) + 1
            job.update(state="running", attempts=attempts,
                       started_at=now_iso())
            atomic_write_json(_media_job_path(job_id), job)
        msg_id = job["message_id"]
        idx = int(job["index"])
        item = job["item"]
        _write_media_status(job_id, status="downloading",
                            attempts=attempts, started_at=now_iso(),
                            cycle=int(job.get("cycle") or 1),
                            error=None)
        log("media_job_started", job_id=job_id, message_id=msg_id,
            attempt=attempts)
        last_report = [0.0]

        def progress_cb(offset, total):
            now = time.monotonic()
            if now - last_report[0] < 2 and offset != total:
                return
            last_report[0] = now
            _write_media_status(job_id, status="downloading",
                                offset=int(offset or 0),
                                total=int(total) if total else None)

        result = None
        error = None
        try:
            result = self.bridge.download_media(
                msg_id, idx, item, progress_cb=progress_cb)
            if result is None:
                error = "no_media_sources"
        except Exception as e:
            error = type(e).__name__
        # Classify. Incomplete/exception = retryable; complete+decrypted
        # = success; complete but undecryptable = terminal failure.
        if result and result.get("download_complete") \
                and result.get("decrypted"):
            terminal = "completed"
        elif result and result.get("download_complete") \
                and not result.get("decrypted"):
            terminal = "decrypt_failed"
        elif result and result.get("incomplete"):
            terminal = "incomplete"
        elif error == "no_media_sources":
            terminal = "failed"
        else:
            terminal = "failed"
        retryable = terminal in ("incomplete",) or (
            terminal == "failed" and error not in (None,
                                                   "no_media_sources"))
        if result is not None:
            result = dict(result)
            result["job_id"] = job_id
            result["status"] = terminal
        if retryable and attempts < int(cfg_num("media_max_attempts", int)):
            delays = cfg_delays("media_retry_delays_secs")
            delay = delays[min(attempts - 1, len(delays) - 1)]
            with _media_job_file_lock():
                cur = read_json(_media_job_path(job_id)) or job
                cur.update(state="retry_wait",
                           next_retry_at=time.time() + delay,
                           last_error=error or terminal)
                atomic_write_json(_media_job_path(job_id), cur)
            _write_media_status(
                job_id, status="retry_wait", attempts=attempts,
                error=error or terminal, result=result,
                offset=(result or {}).get("actual_bytes")
                       or (read_json(_media_status_path(job_id))
                           or {}).get("offset", 0),
                total=(result or {}).get("expected_bytes")
                      or (read_json(_media_status_path(job_id))
                          or {}).get("total"))
            log("media_job_retry_wait", job_id=job_id, attempt=attempts,
                delay_secs=delay, error=error or terminal)
            return
        # Terminal: status first, then exactly-one completion inbox,
        # then secret cleanup/retention (reconcile). Any crash between
        # steps is healed by scanner/startup reconcile without
        # re-downloading or duplicating the completion notice.
        status = _write_media_status(
            job_id, status=terminal, attempts=attempts, error=error,
            result=result, completed_at=now_iso(),
            offset=(result or {}).get("bytes")
                   or (read_json(_media_status_path(job_id))
                       or {}).get("offset", 0))
        _ensure_completion_inbox(status)
        _reconcile_terminal_job(job_id)
        log("media_job_terminal", job_id=job_id, status=terminal,
            attempt=attempts)


def chunk_text(text: str) -> list[str]:
    """Paragraph-aware segments, each <= config text_chunk_chars."""
    limit = max(50, int(load_config()["text_chunk_chars"]))
    if len(text) <= limit:
        return [text]
    chunks, cur = [], ""
    for para in text.split("\n\n"):
        para = para.strip("\n")
        if not para:
            continue
        while len(para) > limit:
            cut = para.rfind("\n", 0, limit)
            if cut < limit // 2:
                cut = max(para.rfind(c, 0, limit) for c in "。！？；")
            if cut < limit // 2:
                cut = limit
            else:
                cut += 1
            if cur:
                chunks.append(cur)
                cur = ""
            chunks.append(para[:cut].rstrip())
            para = para[cut:].lstrip("\n")
        if cur and len(cur) + 2 + len(para) > limit:
            chunks.append(cur)
            cur = para
        else:
            cur = f"{cur}\n\n{para}" if cur else para
    if cur:
        chunks.append(cur)
    return chunks or [""]


def _outbox_persist(path: Path, entry: dict) -> None:
    entry["updated_at"] = now_iso()
    atomic_write_json(path, entry)


def _outbox_retry_or_fail(path: Path, entry: dict, reason: str,
                          log_event: str, **log_kw) -> None:
    """Retryable failure: resume from next_item_index after backoff,
    or terminal-fail when attempts are exhausted."""
    attempts = int(entry.get("attempts") or 0)
    max_attempts = max(1, int(cfg_num("outbox_max_attempts", int)))
    entry["last_error"] = reason
    entry.pop("in_flight_index", None)
    if attempts < max_attempts:
        delays = cfg_delays("outbox_retry_delays_secs")
        delay = delays[min(max(attempts - 1, 0), len(delays) - 1)]
        entry.update(state="retry_wait", failed=False,
                     next_retry_at=time.time() + delay)
        log(log_event, outbox=path.stem, attempt=attempts,
            retry_in_secs=delay, **log_kw)
    else:
        entry.update(state="failed", failed=True, fail_reason=reason,
                     failed_at=now_iso())
        log(log_event, outbox=path.stem, attempt=attempts,
            terminal=True, **log_kw)
    _outbox_persist(path, entry)


def process_outbox_once(bridge: Bridge) -> None:
    """Persistent outbox state machine.

    Entry states: queued -> sending -> sent | retry_wait (resume from
    next_item_index, already-sent segments never resent) | failed
    (terminal) | unknown outcomes auto-retry with backoff reusing the
    persisted per-segment client_id (server dedupes by it) | deferred_quota (waits for the
    next inbound quota window, segments already sent stay sent).
    Claims are persisted with an expiry: a crashed/restarted bridge
    reclaims expired claims; if a segment was in flight at crash time
    its outcome is unknown, so the entry is parked as unknown rather
    than risking a duplicate send. sent/failed booleans are kept for
    backward compatibility with agent-side checks.
    """
    claim_timeout = cfg_num("outbox_claim_timeout_secs")
    for path in sorted(OUTBOX.glob("*.json")):
        entry = read_json(path)
        if not entry or entry.get("sent") or entry.get("failed"):
            continue
        state = entry.get("state") or "queued"
        if state in ("sent", "failed", "unknown"):
            continue
        now = time.time()
        if state in ("retry_wait", "deferred_quota") and now < float(
                entry.get("next_retry_at") or 0):
            continue
        with _outbox_claim_lock:
            if path.stem in _outbox_claimed:
                continue
            claim = entry.get("claim") or {}
            if state == "sending" and float(
                    claim.get("expires_at") or 0) > now:
                continue  # another (live) claim owns it
            _outbox_claimed.add(path.stem)
        try:
            if state == "sending" and entry.get(
                    "in_flight_index") is not None:
                # Previous owner died mid-send: outcome unclear, but the
                # segment's client_id was persisted before sending and
                # the server dedupes by it, so resending is safe.
                _outbox_retry_or_fail(
                    path, entry, "claim_expired_in_flight",
                    "outbox_unknown_retry",
                    sent_items=entry.get("sent_items", 0))
                continue
            quota = bridge.quota_snapshot()
            remaining = int(quota.get("remaining", 0))
            expires_at = float(quota.get("expires_at", 0))
            if entry.get("proactive") and quota.get("last_send_at"):
                wait = cfg_num("proactive_min_interval_secs") - (
                    now - float(quota["last_send_at"]))
                if wait > 0:
                    continue  # defer; claim released in finally
            # Resolve routing without exposing the token to the agent.
            context_token = quota.get("context_token")
            to_user_id = quota.get("to_user_id") or bridge.user_id
            if entry.get("reply_to"):
                safe_reply = safe_id_component(entry["reply_to"])
                ctx = read_json(CONTEXTS / f"{safe_reply}.json") or {}
                if not ctx:
                    inbox_entry = read_json(
                        INBOX / f"{safe_reply}.json") or {}
                    original = (inbox_entry.get("reply_to_message_id")
                                or inbox_entry.get("original_message_id"))
                    if original:
                        ctx = read_json(
                            CONTEXTS
                            / f"{safe_id_component(original)}.json") or {}
                context_token = ctx.get("context_token") or context_token
                to_user_id = ctx.get("to_user_id") or to_user_id
            text = (entry.get("text") or "").strip()
            chunks = chunk_text(text) if text else []
            total_items = len(chunks) + (1 if entry.get("media_path")
                                         else 0)
            next_idx = int(entry.get("next_item_index")
                           or entry.get("sent_items") or 0)
            if total_items == 0:
                entry.update(state="failed", failed=True,
                             fail_reason="empty_entry",
                             failed_at=now_iso())
                _outbox_persist(path, entry)
                continue
            if not context_token or remaining <= 0 or now > expires_at:
                if next_idx >= total_items and total_items:
                    entry.update(state="sent", sent=True,
                                 sent_at=now_iso(),
                                 sent_items=next_idx)
                else:
                    entry.update(state="deferred_quota", failed=False,
                                 next_retry_at=now + 60,
                                 last_error="quota_exhausted_or_expired")
                    log("outbox_deferred_quota", outbox=path.stem,
                        remaining=remaining, sent_items=next_idx,
                        total_items=total_items)
                _outbox_persist(path, entry)
                continue
            # Claim durably before any send.
            entry.update(
                state="sending", failed=False, total_items=total_items,
                next_item_index=next_idx,
                attempts=int(entry.get("attempts") or 0) + 1,
                claim={"owner_pid": os.getpid(),
                       "token": uuid.uuid4().hex,
                       "claimed_at": now,
                       "expires_at": now + claim_timeout})
            _outbox_persist(path, entry)
            # Prepare only the items not yet sent (segment resume).
            items = []  # (global_index, item)
            try:
                for i in range(next_idx, len(chunks)):
                    chunk = chunks[i]
                    # Prompt for a fresh quota window on the last
                    # segment this window can carry.
                    if remaining - (i - next_idx) == 1 and (
                            i < len(chunks) - 1
                            or entry.get("media_path")):
                        chunk += "\n回个 1 我就能继续主动找你"
                    items.append((i, {"type": 1,
                                      "text_item": {"text": chunk}}))
                if entry.get("media_path") and next_idx <= len(chunks):
                    kind = entry.get("media_kind") or "file"
                    items.append((len(chunks), bridge.upload_media(
                        Path(entry["media_path"]), kind, to_user_id)))
            except Exception as e:
                expected = None
                if entry.get("media_path"):
                    try:
                        expected = Path(
                            entry["media_path"]).stat().st_size
                    except OSError:
                        expected = None
                _outbox_retry_or_fail(
                    path, entry,
                    f"prepare:{type(e).__name__}:"
                    f"{sanitize_error_detail(e)}",
                    "outbox_prepare_failed",
                    error=type(e).__name__,
                    detail=sanitize_error_detail(e),
                    expected_bytes=expected)
                continue
            interval = float(load_config()["segment_interval_secs"])
            sent_this_run = 0
            outcome = None  # None=all prepared sent
            for global_idx, item in items:
                if remaining - sent_this_run <= 0:
                    outcome = "deferred_quota"
                    break
                if sent_this_run and interval > 0:
                    time.sleep(interval)
                entry["in_flight_index"] = global_idx
                entry["claim"]["expires_at"] = (
                    time.time() + claim_timeout)
                client_ids = entry.setdefault("client_ids", {})
                seg_client_id = client_ids.get(str(global_idx))
                if not seg_client_id:
                    seg_client_id = (
                        f"{load_config().get('client_id_prefix') or 'muse:'}"
                        f"{path.stem}-{global_idx}-"
                        f"{uuid.uuid4().hex[:12]}")
                    client_ids[str(global_idx)] = seg_client_id
                _outbox_persist(path, entry)
                ok, ret = bridge.send_item(to_user_id, context_token,
                                           item,
                                           client_id=seg_client_id)
                entry.pop("in_flight_index", None)
                if ok:
                    sent_this_run += 1
                    next_idx = global_idx + 1
                    entry.update(next_item_index=next_idx,
                                 sent_items=next_idx)
                    bridge.quota_consume(1)
                    _outbox_persist(path, entry)
                    continue
                if ret == ("ret", -2):
                    bridge.quota_mark_exhausted()
                    entry.update(state="failed", failed=True,
                                 fail_reason="send_ret=-2",
                                 sent_items=next_idx,
                                 failed_at=now_iso())
                    _outbox_persist(path, entry)
                    log("outbox_send_failed", outbox=path.stem, ret=ret,
                        sent_items=next_idx, terminal=True)
                    outcome = "failed"
                elif isinstance(ret, tuple):
                    # Definitive server rejection: safe to retry the
                    # same segment later.
                    _outbox_retry_or_fail(
                        path, entry, f"send_{ret[0]}={ret[1]}",
                        "outbox_send_failed", ret=ret[1],
                        sent_items=next_idx)
                    outcome = "retry"
                else:
                    # Network error mid-send: server may have accepted
                    # it, but the persisted client_id dedupes server
                    # side, so auto-retry with backoff is safe and no
                    # manual confirmation is needed.
                    _outbox_retry_or_fail(
                        path, entry,
                        f"send_unknown:{sanitize_error_detail(ret)}",
                        "outbox_unknown_retry",
                        error=sanitize_error_detail(ret),
                        sent_items=next_idx)
                    outcome = "retry"
                break
            if outcome is None:
                if next_idx >= total_items:
                    entry.update(state="sent", sent=True,
                                 sent_at=now_iso(),
                                 sent_items=next_idx)
                    log("outbox_sent", outbox=path.stem,
                        items=next_idx,
                        proactive=bool(entry.get("proactive")))
                else:
                    entry.update(state="deferred_quota", failed=False,
                                 next_retry_at=time.time() + 60,
                                 last_error="quota_exhausted_or_expired")
                    log("outbox_deferred_quota", outbox=path.stem,
                        sent_items=next_idx, total_items=total_items)
                _outbox_persist(path, entry)
            elif outcome == "deferred_quota":
                entry.update(state="deferred_quota", failed=False,
                             next_retry_at=time.time() + 60,
                             last_error="quota_exhausted_or_expired",
                             sent_items=next_idx)
                _outbox_persist(path, entry)
                log("outbox_deferred_quota", outbox=path.stem,
                    sent_items=next_idx, total_items=total_items)
            try:
                bridge.send_typing(2, context_token)
            except Exception:
                pass
        finally:
            with _outbox_claim_lock:
                _outbox_claimed.discard(path.stem)


def _entry_age_secs(entry: dict, path: Path, now: float) -> float:
    for key in ("received_at", "created_at"):
        raw = entry.get(key)
        if isinstance(raw, str):
            try:
                return max(0.0, now - datetime.fromisoformat(
                    raw).timestamp())
            except ValueError:
                pass
    try:
        return max(0.0, now - path.stat().st_mtime)
    except OSError:
        return 0.0


def queue_lag_snapshot(now: float | None = None) -> dict:
    """Oldest queued ages for health. deferred_quota, retry_wait not
    yet due, unknown/failed/sent and live-claim sending are not lag;
    proactive entries only count past the stale threshold, which is
    well beyond the proactive interval, so interval deferral alone
    never trips it."""
    now = time.time() if now is None else now
    inbox_oldest, inbox_count = 0.0, 0
    for path in INBOX.glob("*.json"):
        entry = read_json(path)
        if entry and not entry.get("processed"):
            inbox_count += 1
            inbox_oldest = max(inbox_oldest,
                               _entry_age_secs(entry, path, now))
    outbox_oldest, outbox_count = 0.0, 0
    for path in OUTBOX.glob("*.json"):
        entry = read_json(path)
        if not entry or entry.get("sent") or entry.get("failed"):
            continue
        state = entry.get("state") or "queued"
        if state in ("sent", "failed", "unknown", "deferred_quota"):
            continue
        if state == "retry_wait" and now < float(
                entry.get("next_retry_at") or 0):
            continue
        if state == "sending" and float(
                (entry.get("claim") or {}).get("expires_at") or 0) > now:
            continue
        outbox_count += 1
        outbox_oldest = max(outbox_oldest,
                            _entry_age_secs(entry, path, now))
    return {"inbox_unprocessed_count": inbox_count,
            "inbox_oldest_unprocessed_age_secs": round(inbox_oldest, 1),
            "outbox_pending_count": outbox_count,
            "outbox_oldest_queued_age_secs": round(outbox_oldest, 1)}


def heartbeat_loop() -> None:
    while not _stop.is_set():
        now = time.time()
        with _health_lock:
            health = dict(_health)
        last_ok = health.get("getupdates_last_ok_at")
        # Healthy = getupdates succeeded recently (or startup grace),
        # outbox loop ticking, and no queue lag beyond thresholds.
        # Sentinel restarts on sustained healthy=false (180s, at most
        # once per 30min), so thresholds stay well above normal waits.
        lag = queue_lag_snapshot(now)
        gu_stale = cfg_num("health_getupdates_stale_secs")
        outbox_loop_at = health.get("outbox_last_loop_at")
        healthy = bool(
            ((last_ok and now - last_ok < gu_stale)
             or (not last_ok and now - health["started_at"] < gu_stale))
            and (outbox_loop_at is None
                 or now - outbox_loop_at < 30
                 or now - health["started_at"] < gu_stale)
            and lag["outbox_oldest_queued_age_secs"]
                < cfg_num("health_outbox_stale_secs")
            and lag["inbox_oldest_unprocessed_age_secs"]
                < cfg_num("health_inbox_stale_secs"))
        media_alive = sum(1 for t in threading.enumerate()
                          if t.name.startswith("media-worker-")
                          and t.is_alive())
        atomic_write_json(HEARTBEAT_FILE, {
            "pid": os.getpid(), "at": now, "iso": now_iso(),
            "healthy": healthy,
            "boot_id_hash": boot_id_hash(),
            "uptime_secs": uptime_secs(),
            "getupdates_last_ok_at": last_ok,
            "getupdates_consecutive_failures":
                health.get("getupdates_consecutive_failures", 0),
            "outbox_last_loop_at": health.get("outbox_last_loop_at"),
            "media_workers_alive": media_alive,
            "media_workers_configured":
                max(1, int(cfg_num("media_workers", int))),
            **lag,
        })
        _stop.wait(5)


class DirWatcher:
    """inotify file watcher (stdlib ctypes); falls back to timed poll."""

    def __init__(self, *dirs: Path):
        self.fd = None
        try:
            libc = ctypes.CDLL("libc.so.6", use_errno=True)
            fd = libc.inotify_init1(0o4000)  # IN_NONBLOCK
            if fd < 0:
                return
            mask = 0x00000100 | 0x00000008 | 0x00000080  # CREATE|CLOSE_WRITE|MOVED_TO
            for d in dirs:
                d.mkdir(parents=True, exist_ok=True)
                if libc.inotify_add_watch(fd, str(d).encode(), mask) < 0:
                    os.close(fd)
                    return
            self.fd = fd
        except Exception:
            self.fd = None

    def wait(self, timeout: float) -> bool:
        """True if a file event arrived, False on timeout/fallback."""
        if self.fd is None:
            _stop.wait(timeout)
            return False
        try:
            r, _, _ = select.select([self.fd], [], [], timeout)
            if r:
                os.read(self.fd, 65536)
                return True
            return False
        except Exception:
            self.fd = None
            _stop.wait(timeout)
            return False


_outbox_claimed: set = set()
_outbox_claim_lock = threading.Lock()


def outbox_loop(bridge: Bridge) -> None:
    last_typing = 0.0
    watcher = DirWatcher(OUTBOX)
    log("outbox_watcher", mode="inotify" if watcher.fd is not None else "poll3s")
    while not _stop.is_set():
        health_update(outbox_last_loop_at=time.time())
        try:
            process_outbox_once(bridge)
            # Keep "typing" alive while an inbox message is unprocessed.
            pending = [p for p in INBOX.glob("*.json")
                       if not (read_json(p) or {}).get("processed")]
            if pending and time.time() - last_typing > 8:
                q = bridge.quota_snapshot()
                bridge.send_typing(1, q.get("context_token"))
                last_typing = time.time()
        except Exception as e:
            log("outbox_loop_error", error=type(e).__name__)
        watcher.wait(3)  # instant on new outbox file; 3s poll fallback



def process_updates_payload(bridge: Bridge, payload: dict,
                            seen: set, seen_list: list) -> bool:
    """Handle one getupdates payload. Each message commits atomically
    in the SQLite ledger (seq+seen+payload); the new cursor commits in
    the same transaction as the payload's last message, so a crash
    redelivers at worst and ledger dedup prevents duplicates. Legacy
    cursor/seen/seq files are mirrored after success for rollback."""
    msgs = payload.get("msgs") or []
    new_cursor = payload.get("get_updates_buf") or None
    for i, msg in enumerate(msgs):
        msg_id = str(msg.get("message_id") or "")
        try:
            accepted = bridge.handle_message(
                msg, seen,
                cursor=new_cursor if i == len(msgs) - 1 else None)
        except Exception as e:
            log("handle_message_error", message_id=msg_id,
                error=type(e).__name__)
            return False
        if not accepted:
            return False
        if msg_id and msg_id not in seen_list:
            seen_list.append(msg_id)
            del seen_list[:-1000]
    if not msgs and new_cursor:
        ledger_set_cursor(new_cursor)
    ledger_mirror_legacy()
    return True

def cmd_run(_args) -> int:
    ensure_dirs()
    session = read_json(SESSION_FILE)
    if not session or not session.get("bot_token"):
        print(json.dumps({"ok": False, "status": "not_logged_in"}))
        return 1
    lock_fd = os.open(LOCK_FILE, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print(json.dumps({"ok": False, "status": "already_running"}))
        return 0
    AUTH_EXPIRED_FILE.unlink(missing_ok=True)
    PID_FILE.write_text(str(os.getpid()), encoding="utf-8")
    os.chmod(PID_FILE, 0o600)
    bridge = Bridge(session)

    def on_signal(_sig, _frame):
        _stop.set()

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)
    # Previous heartbeat (pre-restart) for boot comparison in the
    # bridge_start log line; read before heartbeat_loop overwrites it.
    prev_hb = read_json(HEARTBEAT_FILE) or {}
    threading.Thread(target=heartbeat_loop, daemon=True).start()
    threading.Thread(target=outbox_loop, args=(bridge,), daemon=True).start()
    bridge.media_manager.start()  # recover pending downloads async
    status, payload, err = bridge.api_post("/ilink/bot/msg/notifystart", {})
    log("bridge_start", pid=os.getpid(), notifystart_http=status,
        notifystart_ret=(payload or {}).get("ret"),
        boot_id_hash=boot_id_hash(), uptime_secs=uptime_secs(),
        prev_boot_id_hash=prev_hb.get("boot_id_hash"),
        prev_uptime_secs=prev_hb.get("uptime_secs"),
        same_boot=(prev_hb.get("boot_id_hash") == boot_id_hash()
                   if prev_hb.get("boot_id_hash") and boot_id_hash()
                   else None))
    ledger_init()
    ledger_reconcile()
    cursor = ledger_cursor() or (read_json(CURSOR_FILE) or {}).get(
        "get_updates_buf", "")
    seen_list = ledger_all_seen()[-1000:]
    seen = set(ledger_all_seen())
    failures = 0
    exit_code = 0
    while not _stop.is_set():
        status, payload, err = bridge.api_post(
            "/ilink/bot/getupdates", {"get_updates_buf": cursor},
            timeout=40.0)
        if _stop.is_set():
            break
        if err or not isinstance(payload, dict):
            failures += 1
            health_update(getupdates_consecutive_failures=failures)
            log("getupdates_error", failures=failures,
                error=(err or f"http={status}").split(":")[0])
            _stop.wait(2 if failures < 3 else 30)
            continue
        ret = payload.get("ret")
        errcode = payload.get("errcode")
        if ret == -14 or errcode == -14:
            atomic_write_json(AUTH_EXPIRED_FILE, {
                "at": now_iso(), "ret": ret, "errcode": errcode})
            log("auth_expired", ret=ret, errcode=errcode)
            exit_code = 14
            break
        if ret not in (0, None):
            failures += 1
            health_update(getupdates_consecutive_failures=failures)
            log("getupdates_ret", ret=ret, errcode=errcode,
                failures=failures)
            _stop.wait(2 if failures < 3 else 30)
            continue
        failures = 0
        health_update(getupdates_last_ok_at=time.time(),
                      getupdates_consecutive_failures=0)
        if process_updates_payload(bridge, payload, seen, seen_list):
            if payload.get("get_updates_buf"):
                cursor = payload["get_updates_buf"]
        else:
            # Cursor NOT advanced: server redelivers; dedup by existing
            # inbox/pending job makes reprocessing idempotent.
            _stop.wait(2)
    try:
        bridge.api_post("/ilink/bot/msg/notifystop", {}, timeout=10.0)
    except Exception:
        pass
    log("bridge_stop", exit_code=exit_code)
    return exit_code


# ------------------------------------------------------------------- CLI ---

def cmd_quota(_args) -> int:
    q = read_json(QUOTA_FILE) or {}
    expires_at = q.get("expires_at")
    out = {
        "remaining": int(q.get("remaining", 0)),
        "expires_at_iso": (datetime.fromtimestamp(
            expires_at, timezone.utc).isoformat() if expires_at else None),
        "expired": bool(expires_at and time.time() > expires_at),
        "exhausted": bool(q.get("exhausted")),
        "has_context": bool(q.get("context_token")),
        "last_inbound_at": q.get("last_inbound_at"),
        "last_send_at": q.get("last_send_at"),
    }
    print(json.dumps(out, ensure_ascii=False))
    return 0


def cmd_inbox_list(_args) -> int:
    ensure_dirs()
    if INBOUND_DB.exists():
        try:
            ledger_reconcile()
        except Exception:
            pass
    items = []
    for path in INBOX.glob("*.json"):
        entry = read_json(path)
        if entry and not entry.get("processed"):
            items.append(entry)
    items.sort(key=inbox_sort_key)
    print(json.dumps(items, ensure_ascii=False))
    return 0



def cmd_downloads(_args) -> int:
    """Non-secret media download progress (offset/total/status)."""
    ensure_dirs()
    items = []
    for path in sorted(MEDIA_STATUS.glob("*.json")):
        entry = read_json(path)
        if entry:
            items.append(entry)
    print(json.dumps(items, ensure_ascii=False))
    return 0


def cmd_retry_download(args) -> int:
    """Requeue a failed/retry-wait job whose secret params are retained.
    Output contains no secret material."""
    ensure_dirs()
    job_id = re.sub(r"[^A-Za-z0-9_-]", "_", args.job_id)
    with _media_job_file_lock():
        job = read_json(_media_job_path(job_id))
        if not job:
            print(json.dumps({"ok": False,
                              "status": "no_retained_job"}))
            return 1
        if job.get("state") == "running":
            print(json.dumps({"ok": False, "status": "already_running"}))
            return 1
        cycle = int(job.get("cycle") or 1) + 1
        job.update(state="pending", attempts=0, next_retry_at=0,
                   cycle=cycle)
        job.pop("purge_after", None)
        atomic_write_json(_media_job_path(job_id), job)
    _write_media_status(job_id, status="queued", attempts=0, error=None,
                        cycle=cycle, secret_purged=False)
    print(json.dumps({"ok": True, "job_id": job_id,
                      "status": "queued_for_retry"}))
    return 0


def cmd_ack(args) -> int:
    path = INBOX / f"{safe_id_component(args.message_id)}.json"
    entry = read_json(path)
    if not entry:
        print(json.dumps({"ok": False, "status": "not_found"}))
        return 1
    entry["processed"] = True
    entry["processed_at"] = now_iso()
    atomic_write_json(path, entry)
    try:
        ledger_mark_processed(str(entry.get("message_id")
                                    or args.message_id))
    except Exception:
        pass
    print(json.dumps({"ok": True, "message_id": args.message_id}))
    return 0


def _queue(entry: dict) -> int:
    ensure_dirs()
    text = sys.stdin.read() if not sys.stdin.isatty() else ""
    if text.strip():
        entry["text"] = text.strip()
    if entry.get("media_path"):
        media = Path(entry["media_path"]).expanduser()
        if not media.is_file():
            print(json.dumps({"ok": False, "status": "media_not_found"}))
            return 1
        entry["media_path"] = str(media.resolve())
        if not entry.get("media_kind"):
            mime = mimetypes.guess_type(media.name)[0] or ""
            entry["media_kind"] = ("image" if mime.startswith("image/")
                                   else "video" if mime.startswith("video/")
                                   else "file")
    if not entry.get("text") and not entry.get("media_path"):
        print(json.dumps({"ok": False, "status": "empty_message"}))
        return 1
    entry.update(id=uuid.uuid4().hex[:16], sent=False, failed=False,
                 state="queued", sent_items=0, next_item_index=0,
                 attempts=0, created_at=now_iso())
    atomic_write_json(OUTBOX / f"{entry['id']}.json", entry)
    print(json.dumps({"ok": True, "outbox_id": entry["id"]}))
    return 0


def cmd_outbox_retry(args) -> int:
    """Manually requeue an unknown/failed/deferred outbox entry.
    Resumes from next_item_index; already-sent segments never resent.
    Use for unknown entries only after checking whether the owner
    actually received the in-flight segment."""
    ensure_dirs()
    path = OUTBOX / f"{safe_id_component(args.outbox_id)}.json"
    entry = read_json(path)
    if not entry:
        print(json.dumps({"ok": False, "status": "not_found"}))
        return 1
    if entry.get("sent"):
        print(json.dumps({"ok": False, "status": "already_sent"}))
        return 1
    entry.update(state="queued", failed=False, unknown=False,
                 attempts=0, next_retry_at=0)
    entry.pop("in_flight_index", None)
    entry.pop("claim", None)
    _outbox_persist(path, entry)
    print(json.dumps({"ok": True, "outbox_id": path.stem,
                      "status": "queued",
                      "resume_from": entry.get("next_item_index", 0)}))
    return 0


def cmd_queue_reply(args) -> int:
    return _queue({"reply_to": args.to, "proactive": False,
                   "media_path": args.media, "media_kind": args.kind})


def cmd_queue_proactive(args) -> int:
    return _queue({"proactive": True,
                   "media_path": args.media, "media_kind": args.kind})


if __name__ == "__main__":
    sys.exit(main())
