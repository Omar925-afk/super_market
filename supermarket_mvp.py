"""
نظام إدارة السوبر ماركت ثنائي النطاق (MVP) - Offline-First
يربط الكاشير بالمخزن الخلفي وصالة العرض مع رادار الصلاحية المتدرج (FEFO) وتحليل الأرباح.
يعتمد على مكتبات بايثون القياسية فقط (لا يحتاج تثبيت أي مكتبات خارجية).

طريقة التشغيل في VS Code / Visual Studio:
    python supermarket_mvp.py
ثم افتح المتصفح على: http://127.0.0.1:8000
"""

from datetime import date, datetime, timedelta
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import csv
import hashlib
import hmac
import io
import json
import logging
import math
import os
import re
import secrets
import socket
import ssl
import sqlite3
import sys
import tempfile
import threading
import time
from collections.abc import Generator
import urllib.error
import urllib.parse
import urllib.request
import uuid
import webbrowser
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP

def resolve_database_path() -> str:
    configured_directory = os.environ.get("SUPERMARKET_DATA_DIR")
    if configured_directory:
        os.makedirs(configured_directory, exist_ok=True)
        return os.path.join(os.path.abspath(configured_directory), "supermarket.db")

    if getattr(sys, "frozen", False):
        executable_directory = os.path.dirname(os.path.abspath(sys.executable))
        try:
            with tempfile.NamedTemporaryFile(dir=executable_directory, delete=True):
                pass
            return os.path.join(executable_directory, "supermarket.db")
        except OSError:
            local_app_data = os.environ.get("LOCALAPPDATA") or os.path.join(
                os.path.expanduser("~"), "AppData", "Local"
            )
            data_directory = os.path.join(local_app_data, "SuperMarketPOS")
            os.makedirs(data_directory, exist_ok=True)
            return os.path.join(data_directory, "supermarket.db")

    return os.path.join(os.path.dirname(os.path.abspath(__file__)), "supermarket.db")


DB_PATH = resolve_database_path()
PORT = int(os.environ.get("SUPERMARKET_PORT", "8000"))
MAX_REQUEST_BYTES = 2 * 1024 * 1024
LOGIN_RATE_LIMIT = 5
LOGIN_RATE_WINDOW_SECONDS = 60
PIN_ITERATIONS = 260_000
logger = logging.getLogger(__name__)
_LOGIN_FAILURES: dict[tuple[str, str], list[float]] = {}
_LOGIN_FAILURES_LOCK = threading.Lock()


def _login_rate_key(client_ip: str, username: object) -> tuple[str, str]:
    return client_ip[:64], str(username or "").strip().casefold()[:128]


def is_login_rate_limited(client_ip: str, username: object) -> bool:
    key = _login_rate_key(client_ip, username)
    now = time.monotonic()
    with _LOGIN_FAILURES_LOCK:
        recent = [
            attempt
            for attempt in _LOGIN_FAILURES.get(key, [])
            if now - attempt < LOGIN_RATE_WINDOW_SECONDS
        ]
        if recent:
            _LOGIN_FAILURES[key] = recent
        else:
            _LOGIN_FAILURES.pop(key, None)
        return len(recent) >= LOGIN_RATE_LIMIT


def record_login_failure(client_ip: str, username: object) -> None:
    key = _login_rate_key(client_ip, username)
    now = time.monotonic()
    with _LOGIN_FAILURES_LOCK:
        attempts = [
            attempt
            for attempt in _LOGIN_FAILURES.get(key, [])
            if now - attempt < LOGIN_RATE_WINDOW_SECONDS
        ]
        if len(_LOGIN_FAILURES) >= 10_000 and key not in _LOGIN_FAILURES:
            for stale_key, stale_attempts in list(_LOGIN_FAILURES.items()):
                if not stale_attempts or now - stale_attempts[-1] >= LOGIN_RATE_WINDOW_SECONDS:
                    _LOGIN_FAILURES.pop(stale_key, None)
                if len(_LOGIN_FAILURES) < 10_000:
                    break
            if len(_LOGIN_FAILURES) >= 10_000:
                _LOGIN_FAILURES.pop(next(iter(_LOGIN_FAILURES)))
        attempts.append(now)
        _LOGIN_FAILURES[key] = attempts


def clear_login_failures(client_ip: str, username: object) -> None:
    with _LOGIN_FAILURES_LOCK:
        _LOGIN_FAILURES.pop(_login_rate_key(client_ip, username), None)


def create_tls_context() -> ssl.SSLContext | None:
    cert_path = os.environ.get("SUPERMARKET_TLS_CERT", "").strip()
    key_path = os.environ.get("SUPERMARKET_TLS_KEY", "").strip()
    if bool(cert_path) != bool(key_path):
        raise ValueError(
            "Set both SUPERMARKET_TLS_CERT and SUPERMARKET_TLS_KEY, or leave both unset."
        )
    if not cert_path:
        return None
    if not os.path.isfile(cert_path) or not os.path.isfile(key_path):
        raise ValueError("The configured TLS certificate or key file does not exist.")

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    try:
        context.load_cert_chain(certfile=cert_path, keyfile=key_path)
    except (OSError, ssl.SSLError):
        raise ValueError(
            "Could not load the TLS certificate/key. Check the files and private key."
        ) from None
    return context


class ConflictError(Exception):
    pass


class LicenseError(Exception):
    pass


class LicenseServiceUnavailable(LicenseError):
    pass


@contextmanager
def get_conn() -> Generator[sqlite3.Connection, None, None]:
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON;")
    conn.execute("PRAGMA journal_mode = WAL;")
    try:
        with conn:
            yield conn
    finally:
        conn.close()


def migrate_purchase_orders(conn: sqlite3.Connection) -> None:
    columns = {
        row["name"]: row
        for row in conn.execute("PRAGMA table_info(purchase_orders)")
    }
    required_columns = {
        "item_name",
        "barcode",
        "cost_price",
        "sell_price",
        "base_unit",
        "pack_unit",
        "units_per_pack",
    }
    if "product_id" not in columns:
        return
    if not columns["product_id"]["notnull"] and required_columns.issubset(columns):
        return

    def old_value(column: str, fallback: str) -> str:
        return f"po.{column}" if column in columns else fallback

    product_id = (
        "CASE WHEN p.id IS NOT NULL THEN po.product_id ELSE NULL END"
    )
    item_name = old_value("item_name", "NULL")
    barcode = old_value("barcode", "NULL")
    cost_price = old_value("cost_price", "NULL")
    sell_price = old_value("sell_price", "NULL")
    base_unit = old_value("base_unit", "NULL")
    pack_unit = old_value("pack_unit", "NULL")
    units_per_pack = old_value("units_per_pack", "NULL")
    packs_ordered = old_value("packs_ordered", "1")
    supplier_name = old_value("supplier_name", "NULL")
    notes = old_value("notes", "NULL")
    status = old_value("status", "'PENDING'")
    created_at = old_value("created_at", "CURRENT_TIMESTAMP")
    received_at = old_value("received_at", "NULL")

    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            """
            CREATE TABLE purchase_orders_migrated (
              id TEXT PRIMARY KEY,
              product_id TEXT REFERENCES products(id),
              packs_ordered INTEGER NOT NULL,
              supplier_name TEXT,
              notes TEXT,
              status TEXT NOT NULL DEFAULT 'PENDING',
              created_at TEXT NOT NULL,
              received_at TEXT,
              item_name TEXT NOT NULL,
              barcode TEXT,
              cost_price REAL,
              sell_price REAL,
              base_unit TEXT DEFAULT 'قطعة',
              pack_unit TEXT DEFAULT 'كرتونة',
              units_per_pack INTEGER DEFAULT 1
            )
            """
        )
        conn.execute(
            f"""
            INSERT INTO purchase_orders_migrated (
              id, product_id, packs_ordered, supplier_name, notes, status,
              created_at, received_at, item_name, barcode, cost_price, sell_price,
              base_unit, pack_unit, units_per_pack
            )
            SELECT po.id, {product_id}, {packs_ordered}, {supplier_name}, {notes},
                   {status}, {created_at}, {received_at},
                   COALESCE(NULLIF({item_name}, ''), p.name, 'صنف غير معروف'),
                   COALESCE({barcode}, p.barcode),
                   COALESCE({cost_price}, p.cost_price),
                   COALESCE({sell_price}, p.sell_price),
                   COALESCE({base_unit}, p.base_unit, 'قطعة'),
                   COALESCE({pack_unit}, p.pack_unit, 'كرتونة'),
                   COALESCE({units_per_pack}, p.units_per_pack, 1)
            FROM purchase_orders po
            LEFT JOIN products p ON p.id = po.product_id
            """
        )
        conn.execute("DROP TABLE purchase_orders")
        conn.execute("ALTER TABLE purchase_orders_migrated RENAME TO purchase_orders")
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def init_db() -> None:
    with get_conn() as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS products (
              id TEXT PRIMARY KEY,
              barcode TEXT UNIQUE NOT NULL,
              name TEXT NOT NULL,
              cost_price REAL NOT NULL,
              sell_price REAL NOT NULL,
              base_unit TEXT DEFAULT 'قطعة',
              pack_unit TEXT DEFAULT 'كرتونة',
              units_per_pack INTEGER NOT NULL DEFAULT 1,
              min_floor_qty INTEGER NOT NULL DEFAULT 5,
              min_wh_qty INTEGER NOT NULL DEFAULT 10,
              is_perishable INTEGER NOT NULL DEFAULT 1
            );

            CREATE TABLE IF NOT EXISTS batches (
              id TEXT PRIMARY KEY,
              product_id TEXT NOT NULL REFERENCES products(id),
              expiry_date TEXT,
              wh_qty INTEGER NOT NULL DEFAULT 0,
              floor_qty INTEGER NOT NULL DEFAULT 0,
              received_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS inventory_ledger (
              id TEXT PRIMARY KEY,
              batch_id TEXT NOT NULL REFERENCES batches(id),
              product_id TEXT NOT NULL REFERENCES products(id),
              location TEXT NOT NULL,
              move_type TEXT NOT NULL,
              qty_delta INTEGER NOT NULL,
              note TEXT,
              created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS sales (
              id TEXT PRIMARY KEY,
              total_amount REAL NOT NULL,
              subtotal REAL NOT NULL DEFAULT 0,
              vat_amount REAL NOT NULL DEFAULT 0,
              total_cost REAL NOT NULL,
              created_at TEXT NOT NULL,
              status TEXT NOT NULL DEFAULT 'COMPLETED',
              voided_at TEXT,
              user_id TEXT REFERENCES users(id)
            );

            CREATE TABLE IF NOT EXISTS sale_items (
              id TEXT PRIMARY KEY,
              sale_id TEXT NOT NULL REFERENCES sales(id),
              product_id TEXT NOT NULL REFERENCES products(id),
              batch_id TEXT NOT NULL REFERENCES batches(id),
              qty INTEGER NOT NULL,
              unit_price REAL NOT NULL,
              unit_cost REAL NOT NULL
            );

            CREATE TABLE IF NOT EXISTS purchase_orders (
              id TEXT PRIMARY KEY,
              product_id TEXT REFERENCES products(id),
              packs_ordered INTEGER NOT NULL,
              supplier_name TEXT,
              notes TEXT,
              status TEXT NOT NULL DEFAULT 'PENDING',
              created_at TEXT NOT NULL,
              received_at TEXT,
              item_name TEXT NOT NULL,
              barcode TEXT,
              cost_price REAL,
              sell_price REAL,
              base_unit TEXT DEFAULT 'قطعة',
              pack_unit TEXT DEFAULT 'كرتونة',
              units_per_pack INTEGER DEFAULT 1
            );

            CREATE TABLE IF NOT EXISTS workers (
              id TEXT PRIMARY KEY,
              name TEXT NOT NULL COLLATE NOCASE UNIQUE,
              monthly_salary REAL NOT NULL CHECK(monthly_salary > 0),
              created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS worker_payments (
              id TEXT PRIMARY KEY,
              worker_id TEXT NOT NULL REFERENCES workers(id),
              amount REAL NOT NULL CHECK(amount > 0),
              note TEXT NOT NULL DEFAULT '',
              created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS users (
              id TEXT PRIMARY KEY,
              username TEXT NOT NULL UNIQUE,
              pin_hash TEXT NOT NULL,
              role TEXT NOT NULL CHECK(role IN ('ADMIN', 'CASHIER', 'WORKER')),
              is_active INTEGER NOT NULL DEFAULT 1,
              must_change_pin INTEGER NOT NULL DEFAULT 0,
              created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS sessions (
              token_hash TEXT PRIMARY KEY,
              user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
              role TEXT NOT NULL CHECK(role IN ('ADMIN', 'CASHIER', 'WORKER')),
              created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS store_settings (
              setting_key TEXT PRIMARY KEY,
              setting_value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS license_state (
              singleton_id INTEGER PRIMARY KEY CHECK(singleton_id = 1),
              license_key TEXT NOT NULL DEFAULT '',
              instance_id TEXT NOT NULL,
              status TEXT NOT NULL DEFAULT 'TRIAL',
              last_verified_at TEXT,
              trial_started_at TEXT NOT NULL
            );
            """
        )

        migrate_purchase_orders(conn)

        sales_columns = {row["name"] for row in conn.execute("PRAGMA table_info(sales)")}
        if "payment_type" not in sales_columns:
            conn.execute("ALTER TABLE sales ADD COLUMN payment_type TEXT NOT NULL DEFAULT 'cash'")
        if "status" not in sales_columns:
            conn.execute("ALTER TABLE sales ADD COLUMN status TEXT NOT NULL DEFAULT 'COMPLETED'")
        if "voided_at" not in sales_columns:
            conn.execute("ALTER TABLE sales ADD COLUMN voided_at TEXT")
        if "subtotal" not in sales_columns:
            conn.execute("ALTER TABLE sales ADD COLUMN subtotal REAL NOT NULL DEFAULT 0")
            conn.execute("UPDATE sales SET subtotal = total_amount")
        if "vat_amount" not in sales_columns:
            conn.execute("ALTER TABLE sales ADD COLUMN vat_amount REAL NOT NULL DEFAULT 0")
        if "user_id" not in sales_columns:
            conn.execute("ALTER TABLE sales ADD COLUMN user_id TEXT REFERENCES users(id)")

        conn.executemany(
            "INSERT OR IGNORE INTO store_settings (setting_key, setting_value) VALUES (?, ?)",
            (
                ("store_name", "السوبر ماركت"),
                ("vat_percent", "0"),
                ("receipt_width", "80mm"),
                ("language", "ar"),
                ("currency_code", "EGP"),
                ("setup_completed", "0"),
            ),
        )
        migrate_must_change_pin(conn)
        conn.execute(
            """
            INSERT OR IGNORE INTO license_state (
              singleton_id, license_key, instance_id, status, trial_started_at
            ) VALUES (1, '', ?, 'TRIAL', ?)
            """,
            (str(uuid.uuid4()), datetime.now().isoformat(timespec="seconds")),
        )

        if conn.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 0:
            configured_pin = os.environ.get("SUPERMARKET_ADMIN_PIN", "").strip()
            admin_pin = configured_pin or "admin"
            admin = create_user(conn, "admin", admin_pin, "ADMIN")
            conn.execute(
                "UPDATE users SET must_change_pin = 1 WHERE id = ?", (admin["id"],)
            )
            if not configured_pin:
                print("First-run login: admin / admin (change this immediately)", flush=True)

def hash_pin(pin: str) -> str:
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", pin.encode("utf-8"), salt, PIN_ITERATIONS)
    return f"{PIN_ITERATIONS}${salt.hex()}${digest.hex()}"


def verify_pin(pin: str, stored_hash: str) -> bool:
    try:
        iterations_text, salt_hex, digest_hex = stored_hash.split("$", 2)
        digest = hashlib.pbkdf2_hmac(
            "sha256", pin.encode("utf-8"), bytes.fromhex(salt_hex), int(iterations_text)
        )
        return hmac.compare_digest(digest.hex(), digest_hex)
    except (ValueError, TypeError):
        return False


def migrate_must_change_pin(conn: sqlite3.Connection) -> None:
    user_columns = {row["name"] for row in conn.execute("PRAGMA table_info(users)")}
    if "must_change_pin" in user_columns:
        return
    conn.execute(
        "ALTER TABLE users ADD COLUMN must_change_pin INTEGER NOT NULL DEFAULT 0"
    )
    default_admins = conn.execute(
        "SELECT id, username, pin_hash FROM users WHERE role = 'ADMIN'"
    ).fetchall()
    for existing_admin in default_admins:
        if (
            existing_admin["username"].casefold() == "admin"
            and verify_pin("admin", existing_admin["pin_hash"])
        ):
            conn.execute(
                "UPDATE users SET must_change_pin = 1 WHERE id = ?",
                (existing_admin["id"],),
            )


def create_user(
    conn: sqlite3.Connection, username: str, pin: str, role: str
) -> dict:
    clean_username = str(username or "").strip()
    if not re.fullmatch(r"[A-Za-z0-9_.-]{3,40}", clean_username):
        raise ValueError("اسم المستخدم يجب أن يتكون من 3 إلى 40 حرفاً أو رقماً")
    if not isinstance(pin, str) or len(pin) < 4 or len(pin) > 128:
        raise ValueError("رمز الدخول يجب أن يتكون من 4 أحرف على الأقل")
    if not isinstance(role, str) or role not in {"ADMIN", "CASHIER", "WORKER"}:
        raise ValueError("الدور غير صحيح")
    user_id = str(uuid.uuid4())
    conn.execute(
        "INSERT INTO users (id, username, pin_hash, role, created_at) VALUES (?, ?, ?, ?, ?)",
        (user_id, clean_username, hash_pin(pin), role, datetime.now().isoformat(timespec="seconds")),
    )
    return {"id": user_id, "username": clean_username, "role": role}


def create_managed_user(username: str, pin: str, role: str) -> dict:
    if not isinstance(role, str) or role not in {"CASHIER", "WORKER"}:
        raise ValueError("يمكن إنشاء حساب كاشير أو عامل فقط")
    with get_conn() as conn:
        if conn.execute(
            "SELECT 1 FROM users WHERE username = ?", (str(username or "").strip(),)
        ).fetchone():
            raise ValueError("اسم المستخدم مسجل بالفعل")
        return create_user(conn, username, pin, role)


def update_admin_credentials(
    user_id: str,
    username: object,
    pin: object,
    session_token: str,
) -> dict:
    clean_username = str(username or "").strip()
    if not re.fullmatch(r"[A-Za-z0-9_.-]{3,40}", clean_username):
        raise ValueError("اسم المستخدم يجب أن يتكون من 3 إلى 40 حرفاً أو رقماً")
    if not isinstance(pin, str) or not pin.strip() or len(pin) < 4 or len(pin) > 128:
        raise ValueError("رمز الدخول يجب أن يتكون من 4 إلى 128 حرفاً")
    if pin.strip().casefold() == "admin":
        raise ValueError("اختر رمز دخول مختلفاً عن admin")
    token_hash = hashlib.sha256(session_token.encode("utf-8")).hexdigest()
    with get_conn() as conn:
        admin = conn.execute(
            "SELECT id, must_change_pin FROM users "
            "WHERE id = ? AND role = 'ADMIN' AND is_active = 1",
            (user_id,),
        ).fetchone()
        if not admin:
            raise ValueError("يجب تسجيل الدخول بحساب مدير لتغيير بيانات الدخول")
        if admin["must_change_pin"] and clean_username.casefold() == "admin":
            raise ValueError("اختر اسم مستخدم مختلفاً عن admin قبل استخدام النظام")
        current_session = conn.execute(
            "SELECT 1 FROM sessions WHERE token_hash = ? AND user_id = ? AND role = 'ADMIN'",
            (token_hash, user_id),
        ).fetchone()
        if not current_session:
            raise ValueError("جلسة المدير غير صالحة")
        duplicate = conn.execute(
            "SELECT 1 FROM users WHERE username = ? AND id <> ?",
            (clean_username, user_id),
        ).fetchone()
        if duplicate:
            raise ValueError("اسم المستخدم مسجل بالفعل")
        conn.execute(
            "UPDATE users SET username = ?, pin_hash = ?, must_change_pin = 0 WHERE id = ?",
            (clean_username, hash_pin(pin), user_id),
        )
        conn.execute(
            "DELETE FROM sessions WHERE user_id = ? AND token_hash <> ?",
            (user_id, token_hash),
        )
    return {"username": clean_username}


def authenticate_user(username: str, pin: str) -> dict | None:
    with get_conn() as conn:
        user = conn.execute(
            "SELECT id, username, pin_hash, role, must_change_pin "
            "FROM users WHERE username = ? AND is_active = 1",
            (str(username or "").strip(),),
        ).fetchone()
        if not user or not verify_pin(str(pin or ""), user["pin_hash"]):
            return None
        token = secrets.token_urlsafe(32)
        conn.execute(
            "INSERT INTO sessions (token_hash, user_id, role, created_at) VALUES (?, ?, ?, ?)",
            (
                hashlib.sha256(token.encode("ascii")).hexdigest(),
                user["id"],
                user["role"],
                datetime.now().isoformat(timespec="seconds"),
            ),
        )
        return {
            "token": token,
            "user_id": user["id"],
            "username": user["username"],
            "role": user["role"],
            "must_change_pin": bool(user["must_change_pin"]),
        }


def get_session(token: str) -> dict | None:
    if not token:
        return None
    token_hash = hashlib.sha256(token.encode("utf-8")).hexdigest()
    with get_conn() as conn:
        session = conn.execute(
            """
            SELECT s.user_id, u.username, u.role, u.must_change_pin
            FROM sessions s JOIN users u ON u.id = s.user_id
            WHERE s.token_hash = ? AND u.is_active = 1 AND s.role = u.role
            """,
            (token_hash,),
        ).fetchone()
        return dict(session) if session else None


def revoke_session(token: str) -> None:
    token_hash = hashlib.sha256(token.encode("utf-8")).hexdigest()
    with get_conn() as conn:
        conn.execute("DELETE FROM sessions WHERE token_hash = ?", (token_hash,))


def seed_demo_data(conn: sqlite3.Connection) -> None:
    today = date.today()
    now_iso = datetime.now().isoformat(timespec="seconds")
    products = [
        ("p1", "6221001", "لبن جهينة 1 لتر", 36.0, 44.0, "علبة", "كرتونة", 12, 6, 12, 1),
        ("p2", "6221002", "مكرونة الملكة 400 جم", 12.5, 16.0, "كيس", "كرتونة", 20, 10, 20, 1),
        ("p3", "6221003", "زيت عافية 800 مل", 72.0, 85.0, "زجاجة", "كرتونة", 12, 4, 10, 1),
        ("p4", "6221004", "شيبسي عائلي", 11.0, 15.0, "كيس", "كرتونة", 24, 8, 24, 1),
        ("p5", "6221005", "عصير بيتي مانجو", 9.0, 13.0, "علبة", "كرتونة", 27, 6, 15, 1),
    ]
    conn.executemany(
        """
        INSERT INTO products (
            id, barcode, name, cost_price, sell_price,
            base_unit, pack_unit, units_per_pack,
            min_floor_qty, min_wh_qty, is_perishable
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        products,
    )

    batches = [
        ("b1", "p1", (today + timedelta(days=1)).isoformat(), 0, 4, now_iso),   # خطر: باقي يوم
        ("b2", "p1", (today + timedelta(days=20)).isoformat(), 24, 8, now_iso), # تنبيه 30 يوم
        ("b3", "p2", (today + timedelta(days=180)).isoformat(), 40, 15, now_iso),
        ("b4", "p3", (today + timedelta(days=5)).isoformat(), 12, 3, now_iso),  # برتقالي: باقي 5 أيام
        ("b5", "p4", (today + timedelta(days=90)).isoformat(), 48, 12, now_iso),
        ("b6", "p5", (today + timedelta(days=25)).isoformat(), 27, 5, now_iso), # أصفر: باقي 25 يوم
    ]
    conn.executemany(
        """
        INSERT INTO batches (id, product_id, expiry_date, wh_qty, floor_qty, received_at)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        batches,
    )


def validate_expiry_date(expiry_date: str | None) -> str | None:
    clean_expiry = str(expiry_date or "").strip() or None
    if clean_expiry is None:
        return None
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", clean_expiry):
        raise ValueError("تاريخ الصلاحية يجب أن يكون بصيغة YYYY-MM-DD")
    try:
        parsed_date = date.fromisoformat(clean_expiry)
    except ValueError as exc:
        raise ValueError("تاريخ الصلاحية غير صحيح") from exc
    if parsed_date.isoformat() != clean_expiry:
        raise ValueError("تاريخ الصلاحية يجب أن يكون بصيغة YYYY-MM-DD")
    return clean_expiry


def require_positive_integer(value: object, message: str) -> int:
    if type(value) is not int or value <= 0:
        raise ValueError(message)
    return value


def receive_to_warehouse(barcode: str, packs: int, expiry_date: str | None) -> dict:
    packs = require_positive_integer(packs, "عدد الكراتين يجب أن يكون عدداً صحيحاً أكبر من صفر")
    clean_expiry = validate_expiry_date(expiry_date)
    now_iso = datetime.now().isoformat(timespec="seconds")
    with get_conn() as conn:
        prod = conn.execute("SELECT * FROM products WHERE barcode = ?", (barcode.strip(),)).fetchone()
        if not prod:
            raise ValueError(f"الباركود {barcode} غير مسجل في النظام")

        qty = packs * prod["units_per_pack"]
        batch_id = str(uuid.uuid4())
        conn.execute(
            "INSERT INTO batches (id, product_id, expiry_date, wh_qty, floor_qty, received_at) VALUES (?, ?, ?, ?, 0, ?)",
            (batch_id, prod["id"], clean_expiry, qty, now_iso),
        )
        conn.execute(
            """
            INSERT INTO inventory_ledger (id, batch_id, product_id, location, move_type, qty_delta, note, created_at)
            VALUES (?, ?, ?, 'WH_BACK', 'IN_PURCHASE', ?, ?, ?)
            """,
            (str(uuid.uuid4()), batch_id, prod["id"], qty, f"استلام {packs} {prod['pack_unit']}", now_iso),
        )
        return {"message": f"تم استلام {qty} {prod['base_unit']} من ({prod['name']}) في المخزن الخلفي"}


def create_purchase_order(
    product_id: str | None,
    packs_ordered: object,
    supplier_name: str | None = None,
    notes: str | None = None,
    item_name: str | None = None,
    barcode: str | None = None,
    cost_price: float | None = None,
    sell_price: float | None = None,
    base_unit: str = "قطعة",
    pack_unit: str = "كرتونة",
    units_per_pack: object = 1,
) -> dict:
    packs_ordered = require_positive_integer(
        packs_ordered,
        "عدد الكراتين يجب أن يكون عدداً صحيحاً أكبر من صفر",
    )

    clean_product_id = str(product_id or "").strip() or None
    clean_supplier = str(supplier_name or "").strip() or None
    clean_notes = str(notes or "").strip() or None
    clean_barcode = str(barcode or "").strip() or None
    order_id = str(uuid.uuid4())
    now_iso = datetime.now().isoformat(timespec="seconds")
    with get_conn() as conn:
        if clean_product_id:
            product = conn.execute(
                "SELECT id, name, barcode, cost_price, sell_price, base_unit, pack_unit, units_per_pack "
                "FROM products WHERE id = ?",
                (clean_product_id,),
            ).fetchone()
            if not product:
                raise ValueError("الصنف غير مسجل")
            values = (
                product["name"],
                product["barcode"],
                product["cost_price"],
                product["sell_price"],
                product["base_unit"],
                product["pack_unit"],
                product["units_per_pack"],
            )
            order_name = product["name"]
        else:
            clean_name = str(item_name or "").strip()
            if not clean_name:
                raise ValueError("اسم الصنف الجديد مطلوب")
            units_per_pack = require_positive_integer(
                units_per_pack,
                "عدد الوحدات في الكرتونة يجب أن يكون عدداً صحيحاً أكبر من صفر",
            )
            if (
                isinstance(cost_price, bool)
                or not isinstance(cost_price, (int, float))
                or not math.isfinite(cost_price)
                or cost_price <= 0
            ):
                raise ValueError("سعر التكلفة يجب أن يكون رقماً أكبر من صفر")
            if (
                isinstance(sell_price, bool)
                or not isinstance(sell_price, (int, float))
                or not math.isfinite(sell_price)
                or sell_price <= 0
            ):
                raise ValueError("سعر البيع يجب أن يكون رقماً أكبر من صفر")
            clean_base_unit = str(base_unit or "").strip() or "قطعة"
            clean_pack_unit = str(pack_unit or "").strip() or "كرتونة"
            values = (
                clean_name,
                clean_barcode,
                cost_price,
                sell_price,
                clean_base_unit,
                clean_pack_unit,
                units_per_pack,
            )
            order_name = clean_name

        conn.execute(
            """
            INSERT INTO purchase_orders (
                id, product_id, packs_ordered, supplier_name, notes, status, created_at,
                item_name, barcode, cost_price, sell_price, base_unit, pack_unit, units_per_pack
            ) VALUES (?, ?, ?, ?, ?, 'PENDING', ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                order_id, clean_product_id, packs_ordered, clean_supplier, clean_notes,
                now_iso, *values,
            ),
        )
    return {"order_id": order_id, "message": f"تم إنشاء طلبية {order_name} وهي قيد الانتظار"}


def receive_purchase_order(
    order_id: str,
    expiry_date: str | None = None,
    barcode: str | None = None,
) -> dict:
    clean_order_id = str(order_id or "").strip()
    if not clean_order_id:
        raise ValueError("الطلبية غير محددة")
    clean_expiry = validate_expiry_date(expiry_date)

    now_iso = datetime.now().isoformat(timespec="seconds")
    with get_conn() as conn:
        order = conn.execute(
            """
            SELECT po.*, p.name AS product_name,
                   COALESCE(p.units_per_pack, po.units_per_pack) AS units_per_pack,
                   COALESCE(p.base_unit, po.base_unit) AS base_unit,
                   COALESCE(p.pack_unit, po.pack_unit) AS pack_unit
            FROM purchase_orders po
            LEFT JOIN products p ON p.id = po.product_id
            WHERE po.id = ?
            """,
            (clean_order_id,),
        ).fetchone()
        if not order:
            raise ValueError("الطلبية غير موجودة")
        if order["status"] != "PENDING":
            raise ValueError("تم استلام هذه الطلبية بالفعل")
        packs_ordered = require_positive_integer(
            order["packs_ordered"],
            "عدد الكراتين يجب أن يكون عدداً صحيحاً أكبر من صفر",
        )
        units_per_pack = require_positive_integer(
            order["units_per_pack"],
            "عدد الوحدات في الكرتونة غير صحيح",
        )
        product_id = order["product_id"]
        product_name = order["product_name"] or order["item_name"]
        pack_unit = order["pack_unit"] or "كرتونة"
        base_unit = order["base_unit"] or "قطعة"
        if product_id is None:
            clean_name = str(order["item_name"] or "").strip()
            if not clean_name:
                raise ValueError("اسم الصنف الجديد مطلوب")
            requested_barcode = str(barcode or "").strip() or None
            order_barcode = str(order["barcode"] or "").strip() or None
            if order_barcode and requested_barcode and order_barcode != requested_barcode:
                raise ValueError("لا يمكن تغيير باركود الصنف المحدد في الطلبية")
            product_barcode = order_barcode or requested_barcode
            if product_barcode:
                duplicate = conn.execute(
                    "SELECT 1 FROM products WHERE barcode = ?",
                    (product_barcode,),
                ).fetchone()
                if duplicate:
                    raise ValueError("الباركود مسجل لصنف آخر")
            else:
                while True:
                    product_barcode = f"AUTO-{uuid.uuid4().hex[:12]}"
                    duplicate = conn.execute(
                        "SELECT 1 FROM products WHERE barcode = ?",
                        (product_barcode,),
                    ).fetchone()
                    if not duplicate:
                        break

            product_id = str(uuid.uuid4())
            conn.execute(
                """
                INSERT INTO products (
                    id, barcode, name, cost_price, sell_price,
                    base_unit, pack_unit, units_per_pack
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    product_id, product_barcode, clean_name, order["cost_price"],
                    order["sell_price"], base_unit, pack_unit, units_per_pack,
                ),
            )
            product_name = clean_name

        quantity = packs_ordered * units_per_pack
        updated = conn.execute(
            """
            UPDATE purchase_orders
            SET product_id = ?, status = 'RECEIVED', received_at = ?
            WHERE id = ? AND status = 'PENDING'
            """,
            (product_id, now_iso, clean_order_id),
        )
        if updated.rowcount != 1:
            raise ValueError("تم استلام هذه الطلبية بالفعل")

        batch_id = str(uuid.uuid4())
        conn.execute(
            """
            INSERT INTO batches (id, product_id, expiry_date, wh_qty, floor_qty, received_at)
            VALUES (?, ?, ?, ?, 0, ?)
            """,
            (batch_id, product_id, clean_expiry, quantity, now_iso),
        )
        conn.execute(
            """
            INSERT INTO inventory_ledger (
                id, batch_id, product_id, location, move_type, qty_delta, note, created_at
            ) VALUES (?, ?, ?, 'WH_BACK', 'IN_PURCHASE', ?, ?, ?)
            """,
            (
                str(uuid.uuid4()),
                batch_id,
                product_id,
                quantity,
                f"استلام طلبية {packs_ordered} {pack_unit}",
                now_iso,
            ),
        )

    return {
        "message": f"تم استلام {packs_ordered} {pack_unit} ({quantity} {base_unit}) من ({product_name})",
        "quantity": quantity,
    }


def transfer_to_floor(barcode: str, quantity: int, unit_type: str = "pack") -> dict:
    quantity = require_positive_integer(quantity, "الكمية يجب أن تكون عدداً صحيحاً أكبر من صفر")
    if unit_type not in {"unit", "pack"}:
        raise ValueError("نوع الوحدة غير صحيح")
    now_iso = datetime.now().isoformat(timespec="seconds")
    cutoff_block = (date.today() + timedelta(days=1)).isoformat()
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        prod = conn.execute("SELECT * FROM products WHERE barcode = ?", (barcode.strip(),)).fetchone()
        if not prod:
            raise ValueError(f"الباركود {barcode} غير مسجل")
        if type(prod["units_per_pack"]) is not int or prod["units_per_pack"] <= 0:
            raise ValueError("عدد الوحدات في الكرتونة غير صحيح")

        qty_needed = quantity * prod["units_per_pack"] if unit_type == "pack" else quantity
        # سحب من المخزن الخلفي بنظام FEFO (الأقرب انتهاءً أولاً)
        batches = conn.execute(
            """
            SELECT * FROM batches
            WHERE product_id = ? AND wh_qty > 0
              AND (expiry_date IS NULL OR expiry_date > ?)
            ORDER BY CASE WHEN expiry_date IS NULL THEN 1 ELSE 0 END, expiry_date ASC
            """,
            (prod["id"], cutoff_block),
        ).fetchall()

        total_wh = sum(b["wh_qty"] for b in batches)
        if total_wh < qty_needed:
            raise ValueError(f"الرصيد في المخزن الخلفي ({total_wh}) غير كافٍ لتحويل ({qty_needed})")

        remaining = qty_needed
        for b in batches:
            if remaining <= 0:
                break
            take = min(b["wh_qty"], remaining)
            updated = conn.execute(
                """
                UPDATE batches
                SET wh_qty = wh_qty - ?, floor_qty = floor_qty + ?
                WHERE id = ? AND wh_qty >= ?
                """,
                (take, take, b["id"], take),
            )
            if updated.rowcount != 1:
                raise ValueError("تغير رصيد المخزن؛ حدّث البيانات وحاول مرة أخرى")
            conn.execute(
                "INSERT INTO inventory_ledger (id, batch_id, product_id, location, move_type, qty_delta, note, created_at) VALUES (?, ?, ?, 'WH_BACK', 'TRANSFER_TO_FLOOR', ?, 'تحويل للصالة', ?)",
                (str(uuid.uuid4()), b["id"], prod["id"], -take, now_iso),
            )
            conn.execute(
                "INSERT INTO inventory_ledger (id, batch_id, product_id, location, move_type, qty_delta, note, created_at) VALUES (?, ?, ?, 'FLOOR_DISPLAY', 'TRANSFER_TO_FLOOR', ?, 'استلام من المخزن', ?)",
                (str(uuid.uuid4()), b["id"], prod["id"], take, now_iso),
            )
            remaining -= take

        if unit_type == "pack":
            message = f"تم نقل {quantity} {prod['pack_unit']} ({qty_needed} {prod['base_unit']}) من ({prod['name']}) إلى صالة العرض"
        else:
            message = f"تم نقل {quantity} {prod['base_unit']} من ({prod['name']}) إلى صالة العرض"
        return {"message": message}


def process_sale(
    items: list[dict], payment_type: str = "cash", user_id: str | None = None
) -> dict:
    if not items:
        raise ValueError("الفاتورة فارغة")
    if payment_type not in {"cash", "credit"}:
        raise ValueError("طريقة الدفع غير صحيحة")
    validated_items = []
    total_sold = 0
    for item in items:
        try:
            qty = item["qty"]
        except (KeyError, TypeError) as exc:
            raise ValueError("كمية الصنف غير صحيحة") from exc
        qty = require_positive_integer(qty, "كمية كل صنف يجب أن تكون عدداً صحيحاً أكبر من صفر")
        validated_items.append((item, qty))
        total_sold += qty
    if total_sold <= 0:
        raise ValueError("لا يمكن تسجيل فاتورة بدون أصناف بكمية أكبر من صفر")

    now_iso = datetime.now().isoformat(timespec="seconds")
    cutoff_block = (date.today() + timedelta(days=1)).isoformat()
    sale_id = str(uuid.uuid4())
    subtotal = Decimal("0.00")
    total_cost = 0.0
    receipt_items = []

    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        settings = get_store_settings(conn)
        try:
            vat_percent = Decimal(settings["vat_percent"])
        except (InvalidOperation, KeyError) as exc:
            raise ValueError("إعداد نسبة الضريبة غير صالح") from exc
        if not vat_percent.is_finite() or vat_percent < 0 or vat_percent > 100:
            raise ValueError("إعداد نسبة الضريبة غير صالح")
        conn.execute(
            """
            INSERT INTO sales (
              id, total_amount, subtotal, vat_amount, total_cost,
              payment_type, created_at, user_id
            ) VALUES (?, 0, 0, 0, 0, ?, ?, ?)
            """,
            (sale_id, payment_type, now_iso, user_id),
        )
        for item, qty in validated_items:
            barcode = str(item["barcode"]).strip()
            prod = conn.execute("SELECT * FROM products WHERE barcode = ?", (barcode,)).fetchone()
            if not prod:
                raise ValueError(f"الباركود {barcode} غير موجود")

            # اختيار الدفعات الصالحة للبيع في الصالة (FEFO) واستبعاد المنتهي أو المتبقي له <= 1 يوم
            valid_batches = conn.execute(
                """
                SELECT * FROM batches
                WHERE product_id = ?
                  AND (expiry_date IS NULL OR expiry_date > ?)
                ORDER BY CASE WHEN expiry_date IS NULL THEN 1 ELSE 0 END, expiry_date ASC
                """,
                (prod["id"], cutoff_block),
            ).fetchall()

            available_floor = sum(max(0, batch["floor_qty"]) for batch in valid_batches)
            if not valid_batches:
                raise ValueError(f"الصنف ({prod['name']}) محظور بيعه لانتهاء أو قرب انتهاء صلاحيته خلال 24 ساعة")
            if available_floor < qty:
                raise ValueError(
                    f"رصيد الصالة الصالح للبيع من ({prod['name']}) غير كافٍ "
                    f"(المتاح {available_floor}، المطلوب {qty})"
                )

            remaining = qty
            for b in valid_batches:
                if remaining <= 0:
                    break
                if b["floor_qty"] <= 0:
                    continue
                take = min(b["floor_qty"], remaining)
                updated = conn.execute(
                    "UPDATE batches SET floor_qty = floor_qty - ? WHERE id = ? AND floor_qty >= ?",
                    (take, b["id"], take),
                )
                if updated.rowcount != 1:
                    raise ValueError("تغير رصيد الصالة؛ حدّث البيانات وحاول مرة أخرى")
                conn.execute(
                    "INSERT INTO inventory_ledger (id, batch_id, product_id, location, move_type, qty_delta, note, created_at) VALUES (?, ?, ?, 'FLOOR_DISPLAY', 'SALE_OUT', ?, 'بيع كاشير', ?)",
                    (str(uuid.uuid4()), b["id"], prod["id"], -take, now_iso),
                )
                conn.execute(
                    "INSERT INTO sale_items (id, sale_id, product_id, batch_id, qty, unit_price, unit_cost) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (str(uuid.uuid4()), sale_id, prod["id"], b["id"], take, prod["sell_price"], prod["cost_price"]),
                )
                subtotal += Decimal(str(prod["sell_price"])) * take
                total_cost += take * prod["cost_price"]
                remaining -= take
            receipt_items.append({
                "name": prod["name"],
                "barcode": prod["barcode"],
                "qty": qty,
                "unit_price": round(float(prod["sell_price"]), 2),
                "line_total": round(float(Decimal(str(prod["sell_price"])) * qty), 2),
            })

        subtotal = subtotal.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        vat_amount = (subtotal * vat_percent / Decimal("100")).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        total_amount = (subtotal + vat_amount).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        conn.execute(
            """
            UPDATE sales
            SET subtotal = ?, vat_amount = ?, total_amount = ?, total_cost = ?,
                status = 'COMPLETED'
            WHERE id = ?
            """,
            (
                float(subtotal),
                float(vat_amount),
                float(total_amount),
                round(total_cost, 2),
                sale_id,
            ),
        )

    return {
        "sale_id": sale_id,
        "subtotal": float(subtotal),
        "vat_amount": float(vat_amount),
        "total_amount": float(total_amount),
        "profit": round(float(subtotal) - total_cost, 2),
        "items": receipt_items,
        "payment_type": payment_type,
        "created_at": now_iso,
        "store": settings,
    }


def void_sale(sale_id: str) -> dict:
    clean_sale_id = str(sale_id or "").strip()
    if not clean_sale_id:
        raise ValueError("رقم الفاتورة مطلوب")
    now_iso = datetime.now().isoformat(timespec="seconds")
    with get_conn() as conn:
        sale = conn.execute("SELECT * FROM sales WHERE id = ?", (clean_sale_id,)).fetchone()
        if not sale:
            raise ValueError("الفاتورة غير موجودة")
        if sale["status"] == "VOIDED":
            raise ValueError("الفاتورة ملغاة بالفعل")

        sale_items = conn.execute(
            "SELECT * FROM sale_items WHERE sale_id = ? ORDER BY id", (clean_sale_id,)
        ).fetchall()
        for item in sale_items:
            updated = conn.execute(
                "UPDATE batches SET floor_qty = floor_qty + ? WHERE id = ? AND product_id = ?",
                (item["qty"], item["batch_id"], item["product_id"]),
            )
            if updated.rowcount != 1:
                raise ValueError("دفعة أحد أصناف الفاتورة غير موجودة")
            conn.execute(
                """
                INSERT INTO inventory_ledger
                    (id, batch_id, product_id, location, move_type, qty_delta, note, created_at)
                VALUES (?, ?, ?, 'FLOOR_DISPLAY', 'SALE_VOID', ?, 'إلغاء فاتورة', ?)
                """,
                (str(uuid.uuid4()), item["batch_id"], item["product_id"], item["qty"], now_iso),
            )

        conn.execute(
            "UPDATE sales SET status = 'VOIDED', voided_at = ? WHERE id = ? AND status <> 'VOIDED'",
            (now_iso, clean_sale_id),
        )
        return {"sale_id": clean_sale_id, "status": "VOIDED", "voided_at": now_iso}


def get_dashboard_data() -> dict:
    today = date.today()
    payroll_period = today.strftime("%Y-%m")
    with get_conn() as conn:
        products = conn.execute(
            """
            SELECT p.*,
                   COALESCE(SUM(b.wh_qty), 0) AS wh_total,
                   COALESCE(SUM(b.floor_qty), 0) AS floor_total
            FROM products p
            LEFT JOIN batches b ON b.product_id = p.id
            GROUP BY p.id
            ORDER BY p.name
            """
        ).fetchall()

        batches = conn.execute(
            """
            SELECT b.*, p.name AS product_name, p.barcode, p.base_unit, p.pack_unit, p.units_per_pack
            FROM batches b
            JOIN products p ON p.id = b.product_id
            WHERE (b.wh_qty > 0 OR b.floor_qty > 0) AND b.expiry_date IS NOT NULL
            ORDER BY b.expiry_date ASC
            """
        ).fetchall()

        sales_summary = conn.execute(
            """
            SELECT COUNT(*) AS count,
                   COALESCE(SUM(total_amount), 0) AS revenue,
                   COALESCE(SUM(total_cost), 0) AS cost,
                   COALESCE(SUM(CASE WHEN payment_type = 'cash' THEN total_amount ELSE 0 END), 0) AS cash_revenue,
                   COALESCE(SUM(CASE WHEN payment_type = 'credit' THEN total_amount ELSE 0 END), 0) AS credit_revenue
            FROM sales
            WHERE status = 'COMPLETED'
            """
        ).fetchone()

        top_products = conn.execute(
            """
             SELECT p.name,
                    COALESCE(SUM(CASE WHEN s.id IS NOT NULL THEN si.qty ELSE 0 END), 0) AS sold_qty,
                    COALESCE(SUM(CASE WHEN s.id IS NOT NULL THEN si.qty * (si.unit_price - si.unit_cost) ELSE 0 END), 0) AS net_profit
            FROM products p
             LEFT JOIN sale_items si ON si.product_id = p.id
             LEFT JOIN sales s ON s.id = si.sale_id AND s.status = 'COMPLETED'
            GROUP BY p.id
            ORDER BY net_profit DESC, sold_qty DESC
            """
        ).fetchall()

        recent_sales = conn.execute(
            """
            SELECT id, total_amount, total_cost, payment_type, created_at, status, voided_at
            FROM sales
            ORDER BY created_at DESC
            LIMIT 50
            """
        ).fetchall()

        purchase_orders = conn.execute(
            """
            SELECT po.*,
                   COALESCE(p.name, po.item_name) AS product_name,
                   COALESCE(p.barcode, po.barcode) AS barcode,
                   COALESCE(p.pack_unit, po.pack_unit) AS pack_unit,
                   COALESCE(p.units_per_pack, po.units_per_pack) AS units_per_pack
            FROM purchase_orders po
            LEFT JOIN products p ON p.id = po.product_id
            ORDER BY CASE WHEN po.status = 'PENDING' THEN 0 ELSE 1 END, po.created_at DESC
            """
        ).fetchall()
        supplier_rows = conn.execute(
            """
            SELECT product_id, supplier_name
            FROM purchase_orders
            WHERE supplier_name IS NOT NULL AND trim(supplier_name) <> ''
            ORDER BY created_at DESC
            """
        ).fetchall()

        worker_rows = conn.execute(
            """
            SELECT w.id, w.name, w.monthly_salary,
                   COALESCE(SUM(
                       CASE WHEN substr(wp.created_at, 1, 7) = ? THEN wp.amount ELSE 0 END
                   ), 0) AS paid_this_month
            FROM workers w
            LEFT JOIN worker_payments wp ON wp.worker_id = w.id
            GROUP BY w.id
            ORDER BY w.name COLLATE NOCASE
            """,
            (payroll_period,),
        ).fetchall()
        worker_payment_rows = conn.execute(
            """
            SELECT wp.id, w.name AS worker_name, wp.amount, wp.note, wp.created_at
            FROM worker_payments wp
            JOIN workers w ON w.id = wp.worker_id
            ORDER BY wp.created_at DESC
            LIMIT 100
            """
        ).fetchall()

    expiry_alerts = {"red": [], "orange": [], "yellow": []}
    for b in batches:
        try:
            exp_d = date.fromisoformat(b["expiry_date"])
        except (TypeError, ValueError):
            continue
        days_left = (exp_d - today).days
        entry = {
            "batch_id": b["id"],
            "product_name": b["product_name"],
            "barcode": b["barcode"],
            "expiry_date": b["expiry_date"],
            "days_left": days_left,
            "wh_qty": b["wh_qty"],
            "floor_qty": b["floor_qty"],
            "base_unit": b["base_unit"],
            "pack_unit": b["pack_unit"],
            "units_per_pack": b["units_per_pack"],
        }
        if days_left <= 1:
            expiry_alerts["red"].append(entry)
        elif days_left <= 7:
            expiry_alerts["orange"].append(entry)
        elif days_left <= 30:
            expiry_alerts["yellow"].append(entry)

    last_supplier_by_product = {}
    for row in supplier_rows:
        last_supplier_by_product.setdefault(row["product_id"], row["supplier_name"])
    pending_order_products = {
        order["product_id"] for order in purchase_orders if order["status"] == "PENDING"
    }

    shortages = []
    supplier_reorders = []
    floor_replenishments = []
    prod_list = []
    for p in products:
        item = dict(p)
        item["wh_cartons"] = item["wh_total"] // item["units_per_pack"]
        item["wh_loose"] = item["wh_total"] % item["units_per_pack"]
        prod_list.append(item)
        if item["wh_total"] < item["min_wh_qty"]:
            missing_units = item["min_wh_qty"] - item["wh_total"]
            suggested_packs = (
                missing_units + item["units_per_pack"] - 1
            ) // item["units_per_pack"]
            supplier_reorders.append({
                "product_id": item["id"],
                "name": item["name"],
                "barcode": item["barcode"],
                "wh_total": item["wh_total"],
                "min_wh_qty": item["min_wh_qty"],
                "base_unit": item["base_unit"],
                "pack_unit": item["pack_unit"],
                "units_per_pack": item["units_per_pack"],
                "suggested_packs": suggested_packs,
                "suggested_units": suggested_packs * item["units_per_pack"],
                "supplier_name": last_supplier_by_product.get(item["id"]),
                "has_pending_order": item["id"] in pending_order_products,
            })

        if item["floor_total"] < item["min_floor_qty"] and item["wh_total"] > 0:
            floor_replenishments.append({
                "product_id": item["id"],
                "name": item["name"],
                "barcode": item["barcode"],
                "floor_total": item["floor_total"],
                "min_floor_qty": item["min_floor_qty"],
                "wh_total": item["wh_total"],
                "base_unit": item["base_unit"],
                "pack_unit": item["pack_unit"],
                "units_per_pack": item["units_per_pack"],
                "suggested_qty": min(
                    item["min_floor_qty"] - item["floor_total"],
                    item["wh_total"],
                ),
            })

        if item["floor_total"] < item["min_floor_qty"] or item["wh_total"] < item["min_wh_qty"]:
            shortages.append({
                "name": item["name"],
                "barcode": item["barcode"],
                "floor_total": item["floor_total"],
                "min_floor_qty": item["min_floor_qty"],
                "wh_total": item["wh_total"],
                "min_wh_qty": item["min_wh_qty"],
                "action": "اطلب من المورد" if item["wh_total"] < item["min_wh_qty"] else "حوّل من المخزن للصالة",
            })

    rev = round(sales_summary["revenue"], 2)
    cost = round(sales_summary["cost"], 2)
    workers = []
    for worker in worker_rows:
        salary = round(worker["monthly_salary"], 2)
        paid = round(worker["paid_this_month"], 2)
        workers.append({
            "id": worker["id"],
            "name": worker["name"],
            "monthly_salary": salary,
            "paid_this_month": paid,
            "remaining_salary": round(salary - paid, 2),
        })
    return {
        "products": prod_list,
        "shortages": shortages,
        "supplier_reorders": supplier_reorders,
        "floor_replenishments": floor_replenishments,
        "expiry_alerts": expiry_alerts,
        "purchase_orders": [dict(order) for order in purchase_orders],
        "sales": {
            "count": sales_summary["count"],
            "revenue": rev,
            "cash_revenue": round(sales_summary["cash_revenue"], 2),
            "credit_revenue": round(sales_summary["credit_revenue"], 2),
            "cost": cost,
            "profit": round(rev - cost, 2),
        },
        "recent_sales": [dict(row) for row in recent_sales],
        "payroll_period": payroll_period,
        "workers": workers,
        "worker_payments": [dict(row) for row in worker_payment_rows],
        "top_products": [dict(r) for r in top_products],
    }


def add_worker(name: str, monthly_salary: float) -> dict:
    clean_name = str(name or "").strip()
    try:
        salary = float(monthly_salary)
    except (TypeError, ValueError) as exc:
        raise ValueError("الراتب الشهري يجب أن يكون رقماً أكبر من صفر") from exc
    if not clean_name:
        raise ValueError("اسم العامل مطلوب")
    if len(clean_name) > 100:
        raise ValueError("اسم العامل يجب ألا يتجاوز 100 حرف")
    if not math.isfinite(salary) or salary <= 0:
        raise ValueError("الراتب الشهري يجب أن يكون رقماً أكبر من صفر")

    worker_id = str(uuid.uuid4())
    now_iso = datetime.now().isoformat(timespec="seconds")
    with get_conn() as conn:
        existing = conn.execute(
            "SELECT id FROM workers WHERE name = ? COLLATE NOCASE",
            (clean_name,),
        ).fetchone()
        if existing:
            raise ValueError("اسم العامل مسجل بالفعل")
        conn.execute(
            "INSERT INTO workers (id, name, monthly_salary, created_at) VALUES (?, ?, ?, ?)",
            (worker_id, clean_name, salary, now_iso),
        )
    return {"worker_id": worker_id, "name": clean_name, "monthly_salary": round(salary, 2)}


def record_worker_payment(worker_id: str, amount: float, note: str = "") -> dict:
    clean_worker_id = str(worker_id or "").strip()
    try:
        payment_amount = float(amount)
    except (TypeError, ValueError) as exc:
        raise ValueError("المبلغ يجب أن يكون رقماً أكبر من صفر") from exc
    clean_note = str(note or "").strip()
    if not clean_worker_id:
        raise ValueError("اختر العامل")
    if len(clean_note) > 200:
        raise ValueError("الملاحظة يجب ألا تتجاوز 200 حرف")
    if not math.isfinite(payment_amount) or payment_amount <= 0:
        raise ValueError("المبلغ يجب أن يكون رقماً أكبر من صفر")

    now_iso = datetime.now().isoformat(timespec="seconds")
    with get_conn() as conn:
        worker = conn.execute(
            "SELECT id, name FROM workers WHERE id = ?",
            (clean_worker_id,),
        ).fetchone()
        if not worker:
            raise ValueError("العامل غير مسجل")
        conn.execute(
            "INSERT INTO worker_payments (id, worker_id, amount, note, created_at) VALUES (?, ?, ?, ?, ?)",
            (str(uuid.uuid4()), clean_worker_id, payment_amount, clean_note, now_iso),
        )
    return {
        "message": f"تم تسجيل صرف {round(payment_amount, 2)} ج للعامل {worker['name']}",
        "worker_id": clean_worker_id,
    }


def get_store_settings(conn: sqlite3.Connection | None = None) -> dict:
    if conn is not None:
        rows = conn.execute(
            "SELECT setting_key, setting_value FROM store_settings"
        ).fetchall()
        return {row["setting_key"]: row["setting_value"] for row in rows}
    with get_conn() as db:
        return get_store_settings(db)


def update_store_settings(
    store_name: object | None,
    vat_percent: object | None,
    receipt_width: object | None,
    language: object | None = None,
    currency_code: object | None = None,
    conn: sqlite3.Connection | None = None,
) -> dict:
    current = get_store_settings(conn)
    clean_name = str(store_name if store_name is not None else current.get("store_name", "")).strip()
    if not clean_name or len(clean_name) > 120:
        raise ValueError("اسم المتجر مطلوب ويجب ألا يتجاوز 120 حرفاً")
    try:
        vat = Decimal(str(
            vat_percent if vat_percent is not None else current.get("vat_percent", "0")
        ))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError("نسبة الضريبة يجب أن تكون رقماً بين 0 و100") from exc
    if not vat.is_finite() or vat < 0 or vat > 100:
        raise ValueError("نسبة الضريبة يجب أن تكون رقماً بين 0 و100")
    selected_width = receipt_width if receipt_width is not None else current.get("receipt_width", "80mm")
    if selected_width not in {"58mm", "80mm"}:
        raise ValueError("عرض الإيصال يجب أن يكون 58mm أو 80mm")
    selected_language = language if language is not None else current.get("language", "ar")
    if selected_language not in {"ar", "en"}:
        raise ValueError("لغة الواجهة يجب أن تكون ar أو en")
    selected_currency = str(
        currency_code if currency_code is not None else current.get("currency_code", "EGP")
    ).strip()
    if not selected_currency or len(selected_currency) > 12:
        raise ValueError("رمز العملة مطلوب ويجب ألا يتجاوز 12 حرفاً")
    if any(ord(character) < 32 or character in "<>&" for character in selected_currency):
        raise ValueError("رمز العملة يحتوي على أحرف غير مسموحة")
    if selected_currency.upper() in {"USD", "SAR", "AED", "EGP"}:
        selected_currency = selected_currency.upper()
    values = {
        "store_name": clean_name,
        "vat_percent": format(vat.normalize(), "f"),
        "receipt_width": selected_width,
        "language": selected_language,
        "currency_code": selected_currency,
    }
    if conn is not None:
        conn.executemany(
            "INSERT OR REPLACE INTO store_settings (setting_key, setting_value) VALUES (?, ?)",
            values.items(),
        )
    else:
        with get_conn() as db:
            db.executemany(
                "INSERT OR REPLACE INTO store_settings (setting_key, setting_value) VALUES (?, ?)",
                values.items(),
            )
    return values


def complete_setup(
    user_id: str,
    store_name: object,
    language: object,
    currency_code: object,
    vat_percent: object,
    username: object,
    pin: object,
) -> dict:
    clean_username = str(username or "").strip()
    if not re.fullmatch(r"[A-Za-z0-9_.-]{3,40}", clean_username):
        raise ValueError("اسم المستخدم يجب أن يتكون من 3 إلى 40 حرفاً أو رقماً")
    if not isinstance(pin, str) or not pin.strip() or len(pin) < 4 or len(pin) > 128:
        raise ValueError("رمز الدخول يجب أن يتكون من 4 إلى 128 حرفاً")
    if pin.strip().casefold() == "admin":
        raise ValueError("اختر رمز دخول مختلفاً عن admin")
    with get_conn() as conn:
        admin = conn.execute(
            "SELECT id, role FROM users WHERE id = ? AND is_active = 1", (user_id,)
        ).fetchone()
        if not admin or admin["role"] != "ADMIN":
            raise ValueError("يجب تسجيل الدخول بحساب مدير لإكمال الإعداد")
        duplicate = conn.execute(
            "SELECT 1 FROM users WHERE username = ? AND id <> ?",
            (clean_username, user_id),
        ).fetchone()
        if duplicate:
            raise ValueError("اسم المستخدم مسجل بالفعل")
        settings = update_store_settings(
            store_name, vat_percent, None, language, currency_code, conn
        )
        conn.execute(
            "UPDATE users SET username = ?, pin_hash = ?, must_change_pin = 0 WHERE id = ?",
            (clean_username, hash_pin(pin), user_id),
        )
        conn.execute(
            "INSERT OR REPLACE INTO store_settings (setting_key, setting_value) VALUES ('setup_completed', '1')"
        )
    return {"username": clean_username, "settings": {**settings, "setup_completed": "1"}}


def load_demo_data() -> dict:
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        products_count = conn.execute("SELECT COUNT(*) FROM products").fetchone()[0]
        if products_count:
            raise ConflictError("توجد منتجات بالفعل؛ لم يتم تحميل بيانات تجريبية")
        seed_demo_data(conn)
        total = conn.execute("SELECT COUNT(*) FROM products").fetchone()[0]
        return {"inserted": total, "message": f"تم تحميل {total} أصناف تجريبية"}


class LicenseManager:
    TRIAL_DAYS = 14
    OFFLINE_GRACE_DAYS = 30
    API_BASE_URL = "https://payhip.com/api/v2/license/"
    REQUEST_TIMEOUT_SECONDS = 10

    def get_state(self) -> dict:
        with get_conn() as conn:
            row = conn.execute(
                "SELECT license_key, instance_id, status, last_verified_at, trial_started_at "
                "FROM license_state WHERE singleton_id = 1"
            ).fetchone()
            return dict(row) if row else {}

    @staticmethod
    def _parse_time(value: str | None) -> datetime | None:
        try:
            return datetime.fromisoformat(value) if value else None
        except ValueError:
            return None

    @staticmethod
    def _localized(arabic: str, english: str) -> str:
        language = get_store_settings().get("language", "ar")
        return english if language == "en" else arabic

    def _request(
        self,
        method: str,
        endpoint: str,
        license_key: str,
    ) -> dict:
        secret_key = os.environ.get("PAYHIP_PRODUCT_SECRET_KEY", "").strip()
        if not secret_key:
            raise LicenseError(self._localized(
                "إعداد مفتاح منتج Payhip مفقود.",
                "Payhip product secret is not configured.",
            ))

        url = urllib.parse.urljoin(self.API_BASE_URL, endpoint)
        headers = {
            "Accept": "application/json",
            "product-secret-key": secret_key,
        }
        request_data = None
        if method == "GET":
            url = f"{url}?{urllib.parse.urlencode({'license_key': license_key})}"
        else:
            headers["Content-Type"] = "application/x-www-form-urlencoded"
            request_data = urllib.parse.urlencode(
                {"license_key": license_key}
            ).encode("ascii")

        request = urllib.request.Request(
            url,
            data=request_data,
            headers=headers,
            method=method,
        )
        try:
            with urllib.request.urlopen(
                request, timeout=self.REQUEST_TIMEOUT_SECONDS
            ) as response:
                body = response.read()
        except urllib.error.HTTPError as exc:
            if exc.code >= 500:
                raise LicenseServiceUnavailable(self._localized(
                    "خدمة Payhip غير متاحة حالياً.",
                    "Payhip is temporarily unavailable.",
                )) from None
            raise LicenseError(self._localized(
                "رفضت خدمة Payhip مفتاح الترخيص أو العملية المطلوبة.",
                "Payhip rejected the license key or requested operation.",
            )) from None
        except (urllib.error.URLError, TimeoutError, OSError, ConnectionError):
            logger.warning("Payhip license API request failed due to a network error")
            raise LicenseServiceUnavailable(self._localized(
                "تعذر الاتصال بخدمة Payhip للتحقق من الترخيص.",
                "Could not reach Payhip to verify the license.",
            )) from None

        if not body:
            return {}
        try:
            payload = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise LicenseError(self._localized(
                "أعادت خدمة Payhip استجابة غير صالحة.",
                "Payhip returned an invalid response.",
            )) from None
        if not isinstance(payload, dict):
            raise LicenseError(self._localized(
                "أعادت خدمة Payhip استجابة غير صالحة.",
                "Payhip returned an invalid response.",
            ))
        return payload

    def _max_uses(self) -> int:
        raw_value = os.environ.get("PAYHIP_MAX_USES", "2").strip() or "2"
        try:
            max_uses = int(raw_value)
        except ValueError:
            raise LicenseError(self._localized(
                "إعداد PAYHIP_MAX_USES يجب أن يكون عدداً صحيحاً غير سالب.",
                "PAYHIP_MAX_USES must be a non-negative integer.",
            )) from None
        if max_uses < 0:
            raise LicenseError(self._localized(
                "إعداد PAYHIP_MAX_USES يجب أن يكون عدداً صحيحاً غير سالب.",
                "PAYHIP_MAX_USES must be a non-negative integer.",
            ))
        return max_uses

    def _offline_fallback(self, license_key: str) -> dict | None:
        state = self.get_state()
        stored_key = str(state.get("license_key", ""))
        verified_at = self._parse_time(state.get("last_verified_at"))
        if (
            stored_key
            and hmac.compare_digest(
                stored_key.encode("utf-8"), license_key.encode("utf-8")
            )
            and str(state.get("status", "")).lower() in {"active", "licensed"}
            and verified_at
            and datetime.now() - verified_at <= timedelta(days=self.OFFLINE_GRACE_DAYS)
        ):
            return {"_offline_grace": True}
        return None

    def verify_license_remote(self, license_key: str) -> dict:
        clean_key = str(license_key or "").strip()
        if not clean_key or len(clean_key) > 500:
            raise LicenseError(self._localized(
                "أدخل مفتاح ترخيص صالحاً.",
                "Enter a valid license key.",
            ))
        try:
            payload = self._request("GET", "verify", clean_key)
        except LicenseServiceUnavailable:
            offline = self._offline_fallback(clean_key)
            if offline:
                return offline
            raise

        data = payload.get("data")
        if not isinstance(data, dict) or not data:
            raise LicenseError(self._localized(
                "مفتاح الترخيص غير صالح.",
                "The license key is invalid.",
            ))
        if data.get("enabled") is not True:
            raise LicenseError(self._localized(
                "مفتاح الترخيص معطّل.",
                "The license key is disabled.",
            ))
        expected_product_link = os.environ.get("PAYHIP_PRODUCT_LINK", "").strip()
        if expected_product_link and str(data.get("product_link", "")) != expected_product_link:
            raise LicenseError(self._localized(
                "مفتاح الترخيص لا ينتمي إلى هذا المنتج.",
                "The license key belongs to a different product.",
            ))
        return data

    def activate_license(self, license_key: str) -> dict:
        clean_key = str(license_key or "").strip()
        max_uses = self._max_uses()
        data = self.verify_license_remote(clean_key)
        if data.get("_offline_grace"):
            return {**self.get_status(), "offline_fallback": True}

        if max_uses:
            try:
                uses = int(data.get("uses"))
            except (TypeError, ValueError):
                raise LicenseError(self._localized(
                    "تعذر التحقق من عدد مرات تفعيل هذا المفتاح.",
                    "Payhip did not return a valid activation count.",
                )) from None
            if uses >= max_uses:
                raise LicenseError(self._localized(
                    "تم الوصول إلى الحد الأقصى لعدد مرات التفعيل.",
                    "The maximum number of activations has been reached.",
                ))

        try:
            result = self._request("PUT", "usage", clean_key)
        except LicenseServiceUnavailable:
            if self._offline_fallback(clean_key):
                return {**self.get_status(), "offline_fallback": True}
            raise
        if result.get("success") is False or result.get("status") is False:
            raise LicenseError(self._localized(
                "تعذر تفعيل مفتاح الترخيص.",
                "The license could not be activated.",
            ))
        verified_at = datetime.now().isoformat(timespec="seconds")
        with get_conn() as conn:
            conn.execute(
                """
                UPDATE license_state
                SET license_key = ?, status = 'active', last_verified_at = ?
                WHERE singleton_id = 1
                """,
                (clean_key, verified_at),
            )
        return {**self.get_status(), "offline_fallback": False}

    def deactivate_license(self) -> dict:
        state = self.get_state()
        license_key = str(state.get("license_key", ""))
        if not license_key:
            raise LicenseError(self._localized(
                "لا يوجد مفتاح ترخيص نشط لإلغاء تفعيله.",
                "There is no active license to deactivate.",
            ))
        result = self._request("PUT", "decrease", license_key)
        if result.get("success") is False or result.get("status") is False:
            raise LicenseError(self._localized(
                "تعذر إلغاء تفعيل الترخيص لدى Payhip.",
                "Payhip could not deactivate this license.",
            ))
        with get_conn() as conn:
            conn.execute(
                """
                UPDATE license_state
                SET license_key = '', status = 'trial', last_verified_at = NULL
                WHERE singleton_id = 1
                """
            )
        return self.get_status()

    def is_active(self, now: datetime | None = None) -> bool:
        current_time = now or datetime.now()
        state = self.get_state()
        verified_at = self._parse_time(state.get("last_verified_at"))
        if str(state.get("status", "")).lower() in {"active", "licensed"} and verified_at:
            if current_time - verified_at <= timedelta(days=self.OFFLINE_GRACE_DAYS):
                return True
        trial_started = self._parse_time(state.get("trial_started_at"))
        return bool(
            trial_started
            and current_time < trial_started + timedelta(days=self.TRIAL_DAYS)
        )

    def get_status(self, now: datetime | None = None) -> dict:
        current_time = now or datetime.now()
        state = self.get_state()
        trial_started = self._parse_time(state.get("trial_started_at"))
        verified_at = self._parse_time(state.get("last_verified_at"))
        trial_remaining = 0
        if trial_started:
            trial_remaining = max(
                0,
                math.ceil(
                    (trial_started + timedelta(days=self.TRIAL_DAYS) - current_time).total_seconds()
                    / 86400
                ),
            )
        grace_remaining = 0
        if verified_at:
            grace_remaining = max(
                0,
                math.ceil(
                    (verified_at + timedelta(days=self.OFFLINE_GRACE_DAYS) - current_time).total_seconds()
                    / 86400
                ),
            )
        license_active = (
            str(state.get("status", "")).lower() in {"active", "licensed"}
            and verified_at is not None
            and current_time - verified_at <= timedelta(days=self.OFFLINE_GRACE_DAYS)
        )
        if license_active:
            display_status = "LICENSED"
        elif self.is_active(current_time):
            display_status = "TRIAL"
        else:
            display_status = "EXPIRED"
        return {
            "status": display_status,
            "is_active": self.is_active(current_time),
            "instance_id": state.get("instance_id", ""),
            "trial_started_at": state.get("trial_started_at"),
            "trial_days_remaining": trial_remaining,
            "last_verified_at": state.get("last_verified_at"),
            "offline_grace_days_remaining": grace_remaining,
            "offline_grace_active": license_active,
            "license_key_masked": (
                f"••••{state['license_key'][-4:]}"
                if state.get("license_key") else ""
            ),
        }


def get_product_lookup() -> list[dict]:
    with get_conn() as conn:
        products = conn.execute(
            """
            SELECT p.id, p.barcode, p.name, p.sell_price, p.base_unit, p.pack_unit,
                   p.units_per_pack,
                   COALESCE(SUM(b.wh_qty), 0) AS wh_total,
                   COALESCE(SUM(b.floor_qty), 0) AS floor_total
            FROM products p
            LEFT JOIN batches b ON b.product_id = p.id
            GROUP BY p.id ORDER BY p.name
            """
        ).fetchall()
        return [dict(row) for row in products]


def get_z_report(user_id: str | None = None, report_date: date | None = None) -> dict:
    day = (report_date or date.today()).isoformat()
    with get_conn() as conn:
        user_filter = " AND user_id = ?" if user_id else ""
        parameters: tuple = (day, user_id) if user_id else (day,)
        completed = conn.execute(
            f"""
            SELECT
              COALESCE(SUM(CASE WHEN payment_type = 'cash' THEN total_amount ELSE 0 END), 0) AS cash_sales,
              COALESCE(SUM(CASE WHEN payment_type = 'credit' THEN total_amount ELSE 0 END), 0) AS credit_sales,
              COALESCE(SUM(vat_amount), 0) AS vat_collected
            FROM sales
            WHERE status = 'COMPLETED' AND substr(created_at, 1, 10) = ?{user_filter}
            """,
            parameters,
        ).fetchone()
        voided_user_filter = " AND user_id = ?" if user_id else ""
        void_parameters: tuple = (day, user_id) if user_id else (day,)
        voided = conn.execute(
            f"""
            SELECT COUNT(*) AS count,
                   COALESCE(SUM(total_amount), 0) AS total,
                   COALESCE(SUM(CASE WHEN payment_type = 'cash' THEN total_amount ELSE 0 END), 0) AS cash_total
            FROM sales
            WHERE status = 'VOIDED' AND substr(COALESCE(voided_at, ''), 1, 10) = ?{voided_user_filter}
            """,
            void_parameters,
        ).fetchone()
    cash_sales = round(completed["cash_sales"], 2)
    return {
        "date": day,
        "cash_sales": cash_sales,
        "credit_sales": round(completed["credit_sales"], 2),
        "vat_collected": round(completed["vat_collected"], 2),
        "voided_invoices_count": voided["count"],
        "voided_invoices_total": round(voided["total"], 2),
        "net_drawer_cash": round(cash_sales - voided["cash_total"], 2),
    }


def get_sale_receipt(sale_id: str, user_id: str | None = None) -> dict:
    with get_conn() as conn:
        query = """
            SELECT id, subtotal, vat_amount, total_amount, payment_type, created_at, user_id
            FROM sales WHERE id = ?
        """
        params: tuple = (sale_id,)
        if user_id:
            query += " AND user_id = ?"
            params = (sale_id, user_id)
        sale = conn.execute(query, params).fetchone()
        if not sale:
            raise ValueError("الفاتورة غير موجودة")
        items = conn.execute(
            """
            SELECT p.name, p.barcode, si.qty, si.unit_price,
                   ROUND(si.qty * si.unit_price, 2) AS line_total
            FROM sale_items si JOIN products p ON p.id = si.product_id
            WHERE si.sale_id = ? ORDER BY si.id
            """,
            (sale_id,),
        ).fetchall()
        return {
            "sale_id": sale["id"],
            "subtotal": round(sale["subtotal"], 2),
            "vat_amount": round(sale["vat_amount"], 2),
            "total_amount": round(sale["total_amount"], 2),
            "payment_type": sale["payment_type"],
            "created_at": sale["created_at"],
            "items": [dict(row) for row in items],
            "store": get_store_settings(conn),
        }


def list_users() -> list[dict]:
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT id, username, role, is_active, created_at FROM users ORDER BY username"
        ).fetchall()
        return [dict(row) for row in rows]


def deactivate_user(user_id: str) -> dict:
    with get_conn() as conn:
        user = conn.execute(
            "SELECT id, role, is_active FROM users WHERE id = ?", (user_id,)
        ).fetchone()
        if not user:
            raise ValueError("المستخدم غير موجود")
        if user["role"] == "ADMIN":
            raise ValueError("لا يمكن إلغاء حساب المدير من هذه الشاشة")
        conn.execute("UPDATE users SET is_active = 0 WHERE id = ?", (user_id,))
        conn.execute("DELETE FROM sessions WHERE user_id = ?", (user_id,))
    return {"message": "تم إيقاف الحساب"}


def import_products_csv(contents: bytes) -> dict:
    try:
        text = contents.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise ValueError("يجب حفظ الملف بترميز UTF-8") from exc
    reader = csv.DictReader(io.StringIO(text, newline=""))
    required = {
        "barcode", "name", "buy_price", "sell_price", "base_unit", "pack_unit",
        "pack_size", "min_floor_qty", "min_wh_qty", "is_perishable",
    }
    if not reader.fieldnames or not required.issubset(set(reader.fieldnames)):
        raise ValueError("أعمدة CSV المطلوبة غير موجودة")

    inserted = 0
    updated_or_skipped = 0
    errors = []
    seen_barcodes = set()
    with get_conn() as conn:
        for row_number, row in enumerate(reader, start=2):
            try:
                barcode = str(row.get("barcode") or "").strip()
                name = str(row.get("name") or "").strip()
                if not barcode or len(barcode) > 100 or not name or len(name) > 160:
                    raise ValueError("الباركود مطلوب (حتى 100 حرف) والاسم مطلوب (حتى 160 حرفاً)")
                if barcode in seen_barcodes:
                    updated_or_skipped += 1
                    raise ValueError("باركود مكرر داخل الملف")
                seen_barcodes.add(barcode)
                try:
                    buy_price = float(row["buy_price"])
                    sell_price = float(row["sell_price"])
                    pack_size = int(row["pack_size"])
                    min_floor_qty = int(row["min_floor_qty"])
                    min_wh_qty = int(row["min_wh_qty"])
                except (TypeError, ValueError) as exc:
                    raise ValueError("الأسعار والكميات يجب أن تكون أرقاماً صحيحة") from exc
                if (
                    not math.isfinite(buy_price) or buy_price <= 0
                    or not math.isfinite(sell_price) or sell_price <= 0
                    or pack_size <= 0 or min_floor_qty < 0 or min_wh_qty < 0
                ):
                    raise ValueError("تحقق من الأسعار والكميات المدخلة")
                perishable_value = str(row["is_perishable"]).strip().lower()
                if perishable_value in {"1", "true", "yes"}:
                    is_perishable = 1
                elif perishable_value in {"0", "false", "no"}:
                    is_perishable = 0
                else:
                    raise ValueError("is_perishable يقبل 0 أو 1")
                base_unit = str(row["base_unit"] or "").strip() or "قطعة"
                pack_unit = str(row["pack_unit"] or "").strip() or "كرتونة"
                if len(base_unit) > 40 or len(pack_unit) > 40:
                    raise ValueError("وحدة الصنف والعبوة يجب ألا تتجاوز 40 حرفاً")
                existing = conn.execute(
                    "SELECT id FROM products WHERE barcode = ?", (barcode,)
                ).fetchone()
                if existing:
                    conn.execute(
                        """
                        UPDATE products SET name = ?, cost_price = ?, sell_price = ?,
                          base_unit = ?, pack_unit = ?, units_per_pack = ?,
                          min_floor_qty = ?, min_wh_qty = ?, is_perishable = ?
                        WHERE id = ?
                        """,
                        (
                            name, buy_price, sell_price, base_unit, pack_unit, pack_size,
                            min_floor_qty, min_wh_qty, is_perishable, existing["id"],
                        ),
                    )
                    updated_or_skipped += 1
                else:
                    conn.execute(
                        """
                        INSERT INTO products (
                          id, barcode, name, cost_price, sell_price, base_unit, pack_unit,
                          units_per_pack, min_floor_qty, min_wh_qty, is_perishable
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            str(uuid.uuid4()), barcode, name, buy_price, sell_price,
                            base_unit, pack_unit, pack_size, min_floor_qty, min_wh_qty,
                            is_perishable,
                        ),
                    )
                    inserted += 1
            except ValueError as exc:
                errors.append({"row": row_number, "error": str(exc)})
    return {
        "inserted": inserted,
        "updated_or_skipped": updated_or_skipped,
        "errors": errors,
    }


def create_backup_snapshot() -> str:
    handle = tempfile.NamedTemporaryFile(prefix="supermarket-backup-", suffix=".db", delete=False)
    snapshot_path = handle.name
    handle.close()
    try:
        source = sqlite3.connect(DB_PATH)
        destination = sqlite3.connect(snapshot_path)
        try:
            source.backup(destination)
        finally:
            destination.close()
            source.close()
    except Exception:
        logger.exception("Failed to create SQLite backup snapshot")
        try:
            os.unlink(snapshot_path)
        except OSError:
            logger.exception("Failed to remove incomplete SQLite backup snapshot")
        raise
    return snapshot_path


def restore_database(contents: bytes, filename: str) -> None:
    if not filename.lower().endswith(".db") or not contents.startswith(b"SQLite format 3\x00"):
        raise ValueError("يجب رفع ملف SQLite بامتداد .db")
    source_handle = tempfile.NamedTemporaryFile(
        prefix="supermarket-restore-", suffix=".db", delete=False
    )
    source_path = source_handle.name
    source_handle.write(contents)
    source_handle.close()
    safety_path = f"{DB_PATH}.pre-restore.db"
    try:
        uploaded = sqlite3.connect(source_path)
        try:
            integrity = uploaded.execute("PRAGMA quick_check").fetchone()
            tables = {
                row[0] for row in uploaded.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table'"
                )
            }
            required_tables = {
                "products", "batches", "sales", "sale_items", "inventory_ledger",
                "purchase_orders", "workers", "worker_payments",
            }
            if integrity is None or integrity[0] != "ok" or not required_tables.issubset(tables):
                raise ValueError("ملف النسخة الاحتياطية غير صالح أو لا يحتوي جداول النظام")

            safety = sqlite3.connect(safety_path)
            current = sqlite3.connect(DB_PATH)
            try:
                current.backup(safety)
            finally:
                safety.close()
                current.close()

            destination = sqlite3.connect(DB_PATH)
            try:
                uploaded.backup(destination)
            finally:
                destination.close()
        finally:
            uploaded.close()
        init_db()
    except ValueError:
        raise
    except Exception:
        logger.exception("Failed to restore SQLite database")
        raise
    finally:
        try:
            os.unlink(source_path)
        except OSError:
            logger.exception("Failed to remove temporary restore database")


HTML_PAGE = """<!DOCTYPE html>
<html lang="ar" dir="rtl">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>نظام السوبر ماركت ثنائي النطاق — MVP</title>
  <style>
    :root { --p:#0f766e; --bg:#f8fafc; --card:#ffffff; --txt:#0f172a; --mut:#475569; --brd:#cbd5e1; --red:#b91c1c; --org:#c2410c; --yel:#a16207; --input:#ffffff; --th:#f1f5f9; --ok-bg:#ecfdf5; --ok-txt:#065f46; --ok-brd:#a7f3d0; --err-bg:#fef2f2; --err-brd:#fecaca; }
    html[data-theme="dark"] { --bg:#0f172a; --card:#1e293b; --txt:#f8fafc; --mut:#94a3b8; --brd:#334155; --input:#0f172a; --th:#334155; --red:#fca5a5; --org:#fdba74; --yel:#fde68a; --ok-bg:#064e3b; --ok-txt:#d1fae5; --ok-brd:#10b981; --err-bg:#7f1d1d; --err-brd:#f87171; }
    * { box-sizing: border-box; font-family: 'Segoe UI', Tahoma, Arial, sans-serif; }
    body { margin:0; background:var(--bg); color:var(--txt); padding:16px; }
    .wrap { max-width:1240px; margin:0 auto; }
    header { display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:12px; margin-bottom:16px; }
    h1 { font-size:22px; margin:0; color:var(--p); }
    .tabs { display:flex; gap:8px; flex-wrap:wrap; }
    .tab-btn { padding:10px 18px; border:1px solid var(--brd); background:var(--card); border-radius:8px; cursor:pointer; font-weight:700; font-size:14px; }
    .tab-btn.active { background:var(--p); color:#fff; border-color:var(--p); }
    .panel { display:none; background:var(--card); border:1px solid var(--brd); border-radius:10px; padding:18px; }
    .panel.active { display:block; }
    .grid2 { display:grid; grid-template-columns:repeat(auto-fit, minmax(280px, 1fr)); gap:16px; }
    .pos-split { display:grid; grid-template-columns:minmax(0, 1.45fr) minmax(300px, 1fr); gap:16px; align-items:start; }
    .pos-invoice-box, .pos-controls-box { min-width:0; }
    .pos-invoice-header { display:flex; justify-content:space-between; align-items:center; gap:8px; flex-wrap:wrap; margin-bottom:8px; }
    .pos-invoice-header h3 { margin:0; }
    .pos-item-badge { font-size:13px; font-weight:700; color:var(--mut); background:var(--th); padding:4px 10px; border-radius:999px; border:1px solid var(--brd); }
    .pos-invoice-table { min-width:620px; }
    .pos-invoice-table th { white-space:nowrap; }
    .pos-code { font-family:ui-monospace, SFMono-Regular, Consolas, monospace; font-size:13px; color:var(--mut); }
    .pos-empty-row td { text-align:center; color:var(--mut); padding:22px 12px; }
    .pos-summary { margin-top:14px; border:1px solid var(--brd); border-radius:8px; padding:12px; background:var(--th); display:grid; gap:6px; }
    .pos-summary-row { display:flex; justify-content:space-between; align-items:center; gap:12px; font-size:14px; color:var(--txt); }
    .pos-summary-total { border-top:1px solid var(--brd); padding-top:8px; margin-top:2px; font-size:18px; font-weight:800; color:var(--p); }
    .pos-actions-row { display:grid; grid-template-columns:1fr 1fr; gap:8px; margin-top:12px; }
    .pos-actions-row .btn { margin-top:0; }
    .pos-remove-btn { width:auto !important; margin:0 !important; padding:6px 10px !important; font-size:13px !important; background:#b91c1c !important; color:#fff !important; white-space:nowrap; }
    .box { border:1px solid var(--brd); border-radius:8px; padding:14px; background:var(--card); }
    label { display:block; font-size:13px; font-weight:700; margin:8px 0 4px; color:var(--mut); }
    input, select { width:100%; padding:10px; border:1px solid var(--brd); border-radius:6px; font-size:15px; background:var(--input); color:var(--txt); }
    button.btn { margin-top:12px; width:100%; padding:11px; border:none; border-radius:6px; background:var(--p); color:#fff; font-size:15px; font-weight:700; cursor:pointer; }
    button.btn:hover { opacity:0.92; }
    table { width:100%; border-collapse:collapse; margin-top:10px; font-size:14px; }
    th, td { padding:9px; border-bottom:1px solid var(--brd); text-align:start; }
    th { background:var(--th); color:var(--txt); }
    .kpi-row { display:grid; grid-template-columns:repeat(auto-fit, minmax(170px, 1fr)); gap:12px; margin-bottom:16px; }
    .kpi { border:1px solid var(--brd); border-radius:8px; padding:12px; background:var(--card); }
    .kpi .val { font-size:22px; font-weight:800; color:var(--p); }
    .alert { padding:10px 12px; border-radius:6px; margin-top:10px; font-weight:600; font-size:14px; }
    .ok { background:var(--ok-bg); color:var(--ok-txt); border:1px solid var(--ok-brd); }
    .err { background:var(--err-bg); color:var(--red); border:1px solid var(--err-brd); }
    .badge-red { color:var(--red); font-weight:700; }
    .badge-org { color:var(--org); font-weight:700; }
    .badge-yel { color:var(--yel); font-weight:700; }
    .badge-pending { color:var(--yel); font-weight:700; }
    .badge-received { color:var(--ok-txt); font-weight:700; }
    .product-results { display:grid; gap:6px; margin-top:8px; }
    .product-match { padding:9px; border:1px solid var(--brd); border-radius:6px; background:var(--card); color:var(--txt); text-align:start; cursor:pointer; }
    .product-match:hover { background:var(--th); }
    .pairing { display:flex; flex-wrap:wrap; gap:8px; align-items:end; margin-bottom:16px; }
    .pairing input { max-width:320px; }
    .pairing .btn { width:auto; margin:0; }
    .pairing[hidden] { display:none; }
    .table-scroll { overflow-x:auto; }
    .replenishment-grid { margin:16px 0; align-items:stretch; }
    .replenishment-card { min-width:0; border-top:4px solid var(--brd); }
    .replenishment-card.supplier-reorder { border-top-color:var(--org); }
    .replenishment-card.floor-replenishment { border-top-color:var(--p); }
    .replenishment-card h3 { margin-top:0; }
    .replenishment-help { color:var(--mut); margin:0; }
    .replenishment-table { min-width:680px; }
    .replenishment-action { width:auto !important; min-width:140px; margin:0 !important; white-space:nowrap; font-size:13px !important; }
    .replenishment-action:disabled { background:#94a3b8; cursor:not-allowed; }
    .login-bar { display:flex; flex-wrap:wrap; gap:8px; align-items:end; margin:12px 0; }
    .login-bar input { max-width:220px; }
    .login-bar .btn { width:auto; margin:0; }
    .setup-wizard { position:fixed; inset:0; z-index:20; display:grid; place-items:center; padding:16px; background:#0f172a99; }
    .setup-wizard[hidden] { display:none; }
    .setup-card { width:min(520px, 100%); max-height:90vh; overflow:auto; background:var(--card); color:var(--txt); border:1px solid var(--brd); border-radius:12px; padding:20px; }
    .setup-step[hidden] { display:none; }
    #settings-custom-currency[hidden], #setup-custom-currency[hidden] { display:none; }
    .cart-qty { display:flex; align-items:center; gap:4px; }
    .cart-qty input { width:58px; padding:5px; text-align:center; }
    .cart-qty button { min-width:28px; padding:5px 8px; border:1px solid var(--brd); background:var(--th); color:var(--txt); border-radius:4px; cursor:pointer; font-weight:700; }
    @media (max-width: 900px) {
      .pos-split { grid-template-columns:1fr; }
      .pos-actions-row { grid-template-columns:1fr; }
    }
    #receipt { display:none; }
    .receipt { width:var(--receipt-width, 80mm); max-width:100%; margin:0 auto; color:#000; background:#fff; font:12px/1.35 Arial,sans-serif; }
    .receipt h2, .receipt p { text-align:center; margin:4px 0; }
    .receipt table { font-size:11px; }
    .receipt th, .receipt td { padding:3px; border-bottom:1px dashed #888; color:#000; }
    @media print {
      @page { margin:3mm; }
      body * { visibility:hidden !important; }
      #receipt, #receipt * { visibility:visible !important; }
      #receipt { display:block !important; position:absolute; inset:0 auto auto 0; width:var(--receipt-width, 80mm); }
      .receipt { width:var(--receipt-width, 80mm); }
    }
  </style>
</head>
<body>
<div class="wrap">
  <header>
    <button id="theme-toggle" class="tab-btn" type="button" onclick="toggleTheme()" data-i18n="theme.dark">🌙 الوضع الليلي</button>
    <button id="language-toggle" class="tab-btn" type="button" onclick="toggleLanguage()">EN</button>
    <h1 data-i18n="app.title">نظام السوبر ماركت ثنائي النطاق (Offline-First MVP)</h1>
    <div class="tabs">
      <button class="tab-btn" data-roles="ADMIN,CASHIER" onclick="showTab('pos', this)" data-i18n="tab.pos">1. شاشة الكاشير</button>
      <button class="tab-btn" data-roles="ADMIN,WORKER" onclick="showTab('worker', this)" data-i18n="tab.worker">2. موبايل العامل (المخزن والصالة)</button>
      <button class="tab-btn" data-roles="ADMIN" onclick="showTab('manager', this)" data-i18n="tab.manager">3. لوحة المدير والصلاحية</button>
      <button class="tab-btn" data-roles="ADMIN" onclick="showTab('workers', this)" data-i18n="tab.workers">4. حساب العمال</button>
      <button class="tab-btn" data-roles="ADMIN" onclick="showTab('orders', this)" data-i18n="tab.orders">5. الطلبيات</button>
    </div>
  </header>
  <div id="login-box" class="box login-bar">
    <div>
      <label for="login-username" data-i18n="login.username">اسم المستخدم</label>
      <input id="login-username" autocomplete="username" value="admin" />
    </div>
    <div>
      <label for="login-pin" data-i18n="login.pin">رمز الدخول</label>
      <input id="login-pin" type="password" autocomplete="current-password" />
    </div>
    <button id="login-button" class="btn" type="button" onclick="login()" data-i18n="login.submit">دخول</button>
    <button id="logout-button" class="btn" type="button" onclick="logout()" data-i18n="login.logout" hidden>تسجيل الخروج</button>
    <span id="login-msg" aria-live="polite" data-i18n="login.prompt">سجّل الدخول للمتابعة.</span>
  </div>

  <div id="setup-wizard" class="setup-wizard" hidden role="dialog" aria-modal="true" aria-labelledby="setup-title">
    <div class="setup-card">
      <h2 id="setup-title" data-i18n="setup.title">إعداد المتجر لأول مرة</h2>
      <p id="setup-step-label" data-i18n="setup.step1">الخطوة 1 من 3: بيانات المتجر</p>
      <div class="setup-step" data-setup-step="1">
        <label for="setup-store-name" data-i18n="settings.store">اسم المتجر</label>
        <input id="setup-store-name" maxlength="120" />
      </div>
      <div class="setup-step" data-setup-step="2" hidden>
        <label for="setup-language" data-i18n="settings.language">لغة الواجهة</label>
        <select id="setup-language">
          <option value="ar" data-i18n="language.ar">العربية</option>
          <option value="en" data-i18n="language.en">English</option>
        </select>
        <label for="setup-currency" data-i18n="settings.currency">العملة</label>
        <select id="setup-currency" onchange="toggleCustomCurrency('setup')">
          <option value="EGP">EGP — ج.م</option>
          <option value="USD">USD — $</option>
          <option value="SAR">SAR — ر.س</option>
          <option value="AED">AED — د.إ</option>
          <option value="custom" data-i18n="currency.custom">رمز مخصص</option>
        </select>
        <input id="setup-custom-currency" maxlength="12" placeholder="مثال: €" hidden />
        <label for="setup-vat" data-i18n="settings.vat">ضريبة القيمة المضافة (%)</label>
        <input id="setup-vat" type="number" min="0" max="100" step="0.01" value="0" />
      </div>
      <div class="setup-step" data-setup-step="3" hidden>
        <label for="setup-username" data-i18n="login.username">اسم المستخدم</label>
        <input id="setup-username" maxlength="40" autocomplete="username" />
        <label for="setup-pin" data-i18n="setup.adminPin">رمز المدير الجديد (4 أحرف على الأقل)</label>
        <input id="setup-pin" type="password" autocomplete="new-password" />
      </div>
      <div id="setup-message" aria-live="polite"></div>
      <div class="login-bar">
        <button id="setup-back" class="btn" type="button" onclick="moveSetup(-1)" data-i18n="common.back">السابق</button>
        <button id="setup-next" class="btn" type="button" onclick="moveSetup(1)" data-i18n="common.next">التالي</button>
        <button id="setup-finish" class="btn" type="button" onclick="finishSetup()" data-i18n="setup.finish" hidden>إكمال الإعداد</button>
      </div>
    </div>
  </div>

  <!-- 1. POS -->
  <section id="pos" class="panel active">
    <div class="pos-split">
      <div class="box pos-invoice-box">
        <div class="pos-invoice-header">
          <h3 data-i18n="pos.receipt">الفاتورة الحالية</h3>
          <span id="cart-item-count" class="pos-item-badge">0</span>
        </div>
        <div class="table-scroll">
          <table class="pos-invoice-table">
            <thead>
              <tr>
                <th data-i18n="pos.colIndex">#</th>
                <th data-i18n="pos.colName">اسم المنتج</th>
                <th data-i18n="pos.colCode">رقم المنتج</th>
                <th data-i18n="pos.colQty">العدد</th>
                <th data-i18n="pos.colUnitPrice">سعر الوحدة</th>
                <th data-i18n="pos.colLineTotal">السعر النهائي</th>
                <th data-i18n="pos.colRemove">حذف</th>
              </tr>
            </thead>
            <tbody id="cart-body"></tbody>
          </table>
        </div>
        <div class="pos-summary">
          <div class="pos-summary-row">
            <span data-i18n="pos.itemCountLabel">عدد الأصناف</span>
            <strong id="cart-summary-count">0</strong>
          </div>
          <div class="pos-summary-row">
            <span data-i18n="pos.subtotal">المجموع قبل الضريبة</span>
            <strong id="cart-subtotal">0</strong>
          </div>
          <div class="pos-summary-row">
            <span id="cart-vat-label">ضريبة القيمة المضافة (0%)</span>
            <strong id="cart-vat">0</strong>
          </div>
          <div class="pos-summary-row pos-summary-total">
            <span data-i18n="pos.grandTotal">الإجمالي النهائي</span>
            <span id="cart-total">0</span>
          </div>
        </div>
      </div>
      <div class="box pos-controls-box">
        <h3 data-i18n="pos.searchTitle">البحث عن صنف للبيع</h3>
        <label for="pos-search" data-i18n="pos.searchLabel">اسم الصنف أو الباركود (جرب: 6221002 أو مكرونة)</label>
        <input id="pos-search" data-i18n-placeholder="pos.searchPlaceholder" placeholder="اكتب اسم الصنف أو امسح الباركود..." oninput="renderProductMatches()" onkeydown="if(event.key==='Enter') addToCart()" />
        <div id="product-results" class="product-results"></div>
        <label for="pos-qty" data-i18n="pos.quantity">الكمية</label>
        <input id="pos-qty" type="number" value="1" min="1" step="1" onkeydown="if(event.key==='Enter') addToCart()" />
        <button class="btn" type="button" onclick="addToCart()" data-i18n="pos.add">إضافة للفاتورة</button>
        <label for="payment-type" data-i18n="pos.payment">طريقة الدفع</label>
        <select id="payment-type">
          <option value="cash" data-i18n="pos.cash">دفع فوري</option>
          <option value="credit" data-i18n="pos.credit">آجل</option>
        </select>
        <div class="pos-actions-row">
          <button class="btn" type="button" style="background:#1d4ed8" onclick="checkout()" data-i18n="pos.checkout">إتمام البيع</button>
          <button class="btn" type="button" style="background:#64748b" onclick="clearCart()" data-i18n="pos.clear">مسح الفاتورة</button>
        </div>
        <div id="pos-msg" aria-live="polite"></div>
        <button class="btn" type="button" onclick="loadZReport()" data-i18n="pos.zReport">ملخص الوردية (Z)</button>
        <div id="z-report" aria-live="polite"></div>
      </div>
    </div>
  </section>
  <section id="receipt" aria-live="polite"></section>

  <!-- 2. Worker -->
  <section id="worker" class="panel">
    <div class="grid2">
      <div class="box">
        <h3 data-i18n="stock.receiveTitle">أ) استلام طلبية جديدة للمخزن الخلفي</h3>
        <label data-i18n="stock.barcode">الباركود</label>
        <input id="rcv-barcode" placeholder="مثال: 6221001" />
        <label data-i18n="stock.packs">عدد الكراتين</label>
        <input id="rcv-packs" type="number" value="1" min="1" />
        <label data-i18n="stock.expiry">تاريخ انتهاء الصلاحية</label>
        <input id="rcv-exp" type="date" />
        <button class="btn" onclick="receiveStock()" data-i18n="stock.receive">تسجيل في المخزن الخلفي</button>
        <div id="rcv-msg"></div>
      </div>
      <div class="box">
        <h3 data-i18n="stock.transferTitle">ب) سحب وحدة أو كرتونة لصالة العرض</h3>
        <label for="trn-search" data-i18n="stock.search">ابحث باسم المنتج أو امسح الباركود</label>
        <input id="trn-search" placeholder="مثال: زيت عافية أو 6221003" oninput="renderTransferMatches()" onkeydown="if(event.key==='Enter') selectTransferProductByQuery()" />
        <div id="trn-product-results" class="product-results"></div>
        <div id="trn-product-details" class="alert ok" hidden></div>
        <label for="trn-unit-type">طريقة السحب</label>
        <select id="trn-unit-type" onchange="updateTransferUnitLabel()" disabled>
          <option value="unit">سحب وحدة</option>
          <option value="pack">سحب كرتونة</option>
        </select>
        <label id="trn-qty-label" for="trn-qty">الكمية</label>
        <input id="trn-qty" type="number" value="1" min="1" disabled />
        <button id="trn-submit" class="btn" style="background:#0369a1" onclick="transferStock()" data-i18n="stock.transfer" disabled>تحويل لصالة العرض</button>
        <div id="trn-msg"></div>
      </div>
    </div>
    <div class="box" style="margin-top:16px;">
      <h3>الطلبيات القادمة (قيد الانتظار)</h3>
      <div id="pending-orders-msg"></div>
      <table>
        <thead><tr><th>الصنف</th><th>الباركود</th><th>الكمية</th><th>المورد</th><th>ملاحظات</th><th>وقت الطلب</th><th>تاريخ الصلاحية</th><th>الإجراء</th></tr></thead>
        <tbody id="pending-orders-body"></tbody>
      </table>
    </div>
  </section>

  <!-- 3. Manager -->
  <section id="manager" class="panel">
    <div id="must-change-pin-banner" class="alert err" role="alert" aria-live="assertive" hidden>
      <h3 data-i18n="security.changeRequired">يجب تغيير بيانات الدخول الافتراضية قبل استخدام النظام.</h3>
      <p data-i18n="security.changeHelp">اختر اسم مستخدم جديداً ورمز دخول غير admin. لا يمكن إغلاق هذا التنبيه.</p>
      <label for="first-run-username" data-i18n="login.username">اسم المستخدم</label>
      <input id="first-run-username" maxlength="40" autocomplete="username" />
      <label for="first-run-pin" data-i18n="users.newPin">رمز دخول جديد (4 أحرف على الأقل)</label>
      <input id="first-run-pin" type="password" maxlength="128" autocomplete="new-password" />
      <button class="btn" type="button" onclick="changeInitialAdminCredentials()" data-i18n="security.changeButton">تغيير بيانات الدخول للمتابعة</button>
      <div id="must-change-pin-msg" aria-live="polite"></div>
    </div>
    <div class="kpi-row">
      <div class="kpi"><div data-i18n="manager.invoiceCount">عدد الفواتير</div><div class="val" id="kpi-cnt">0</div></div>
      <div class="kpi"><div data-i18n="manager.revenue">إجمالي المبيعات</div><div class="val" id="kpi-rev">0</div></div>
      <div class="kpi"><div data-i18n="manager.cash">مبيعات دفع فوري</div><div class="val" id="kpi-cash">0</div></div>
      <div class="kpi"><div data-i18n="manager.credit">مبيعات آجل</div><div class="val" id="kpi-credit">0</div></div>
      <div class="kpi"><div data-i18n="manager.netProfit">صافي الربح الفعلي</div><div class="val" id="kpi-prf">0</div></div>
    </div>

    <div id="replenishment-msg" aria-live="polite"></div>
    <div class="grid2 replenishment-grid">
      <section class="box replenishment-card supplier-reorder">
        <h3 data-i18n="manager.supplierReorder">إعادة الطلب من المورد</h3>
        <p class="replenishment-help" data-i18n="manager.supplierHelp">الأصناف التي انخفض مخزونها الرئيسي عن حد إعادة الطلب.</p>
        <div class="table-scroll">
          <table class="replenishment-table">
            <thead><tr><th data-i18n="table.product">الصنف</th><th data-i18n="table.currentStock">المخزون الحالي</th><th data-i18n="table.minimum">الحد الأدنى</th><th data-i18n="table.suggested">الكمية المقترحة</th><th data-i18n="table.supplier">المورد المعروف</th><th data-i18n="table.action">الإجراء</th></tr></thead>
            <tbody id="supplier-reorder-body"></tbody>
          </table>
        </div>
      </section>
      <section class="box replenishment-card floor-replenishment">
        <h3 data-i18n="manager.floorReplenishment">تزويد صالة البيع من المخزن</h3>
        <p class="replenishment-help" data-i18n="manager.floorHelp">الأصناف الناقصة على الصالة والمتوفر لها رصيد في المخزن.</p>
        <div class="table-scroll">
          <table class="replenishment-table">
            <thead><tr><th data-i18n="table.product">الصنف</th><th data-i18n="table.floorBalance">رصيد الصالة</th><th data-i18n="table.floorNeeded">المطلوب بالصالة</th><th data-i18n="table.warehouseAvailable">المتاح بالمخزن</th><th data-i18n="table.transferQuantity">الكمية للتحويل</th><th data-i18n="table.action">الإجراء</th></tr></thead>
            <tbody id="floor-replenishment-body"></tbody>
          </table>
        </div>
      </section>
    </div>

    <div class="grid2">
      <div class="box" style="grid-column:1 / -1;">
        <h3 data-i18n="manager.expiry">رادار الصلاحية المتدرج (FEFO)</h3>
        <table>
          <thead><tr><th data-i18n="table.level">المستوى</th><th data-i18n="table.product">الصنف</th><th data-i18n="table.remaining">متبقي</th><th data-i18n="table.stockZones">الكمية (مخزن/صالة)</th></tr></thead>
          <tbody id="exp-body"></tbody>
        </table>
      </div>
    </div>

    <div class="box" style="margin-top:16px;">
      <h3 data-i18n="manager.inventory">الأرصدة الحالية (المخزن الخلفي مقابل صالة العرض)</h3>
      <table>
        <thead><tr><th data-i18n="table.barcode">الباركود</th><th data-i18n="table.product">الصنف</th><th data-i18n="table.sellPrice">سعر البيع</th><th data-i18n="table.warehouseStock">في المخزن (كراتين + وحدات)</th><th data-i18n="table.floorStock">في الصالة (وحدات)</th></tr></thead>
        <tbody id="inv-body"></tbody>
      </table>
    </div>
    <div class="box" style="margin-top:16px;">
      <h3 data-i18n="manager.profits">تقرير الأرباح حسب الصنف</h3>
      <table>
        <thead><tr><th data-i18n="table.product">الصنف</th><th data-i18n="table.soldQuantity">الكمية المباعة</th><th data-i18n="table.netProfit">صافي الربح</th></tr></thead>
        <tbody id="profit-body"></tbody>
      </table>
    </div>
    <div class="box" style="margin-top:16px;">
      <h3><span data-i18n="manager.payroll">حسابات العمال — رصيد شهر</span> <span id="manager-payroll-period"></span></h3>
      <table>
        <thead><tr><th data-i18n="table.worker">العامل</th><th data-i18n="table.monthlySalary">الراتب الشهري</th><th data-i18n="table.paidThisMonth">المصروف هذا الشهر</th><th data-i18n="table.remaining">المتبقي</th></tr></thead>
        <tbody id="manager-workers-body"></tbody>
      </table>
      <h3 style="margin-top:20px;" data-i18n="manager.workerPayments">سجل المبالغ المصروفة للعمال</h3>
      <table>
        <thead><tr><th data-i18n="table.date">التاريخ</th><th data-i18n="table.worker">العامل</th><th data-i18n="worker.amount">المبلغ</th><th data-i18n="table.note">ملاحظة</th></tr></thead>
       <tbody id="manager-worker-payments-body"></tbody>
      </table>
      <h3 style="margin-top:20px;" data-i18n="manager.recentSales">الفواتير الأخيرة</h3>
      <table>
        <thead><tr><th data-i18n="table.date">التاريخ</th><th data-i18n="table.invoice">رقم الفاتورة</th><th data-i18n="pos.total">الإجمالي</th><th data-i18n="table.payment">الدفع</th><th data-i18n="table.status">الحالة</th><th data-i18n="table.action">الإجراء</th></tr></thead>
        <tbody id="recent-sales-body"></tbody>
      </table>
    </div>
    <div class="grid2" style="margin-top:16px;">
      <div class="box">
        <h3 data-i18n="users.title">إدارة المستخدمين</h3>
        <label for="user-username" data-i18n="login.username">اسم المستخدم</label>
        <input id="user-username" maxlength="40" autocomplete="off" />
        <label for="user-pin" data-i18n="setup.adminPin">رمز الدخول (4 أحرف على الأقل)</label>
        <input id="user-pin" type="password" autocomplete="new-password" />
        <label for="user-role" data-i18n="users.role">الدور</label>
        <select id="user-role"><option value="CASHIER">كاشير</option><option value="WORKER">عامل مخزن</option></select>
        <button class="btn" type="button" onclick="createManagedUser()" data-i18n="users.add">إضافة المستخدم</button>
        <div id="users-msg"></div>
        <table><thead><tr><th data-i18n="users.username">المستخدم</th><th data-i18n="users.role">الدور</th><th data-i18n="users.state">الحالة</th><th data-i18n="table.action">إجراء</th></tr></thead><tbody id="users-body"></tbody></table>
        <h4 data-i18n="users.changeOwn">تغيير بيانات دخول المدير</h4>
        <label for="admin-username" data-i18n="login.username">اسم المستخدم</label>
        <input id="admin-username" maxlength="40" autocomplete="username" />
        <label for="admin-pin" data-i18n="users.newPin">رمز دخول جديد (4 أحرف على الأقل)</label>
        <input id="admin-pin" type="password" maxlength="128" autocomplete="new-password" />
        <button class="btn" type="button" onclick="updateAdminCredentials()" data-i18n="users.saveCredentials">حفظ بيانات المدير</button>
        <div id="admin-credentials-msg" aria-live="polite"></div>
      </div>
      <div class="box">
        <h3 data-i18n="settings.title">إعدادات المتجر والإيصال</h3>
        <label for="store-name" data-i18n="settings.store">اسم المتجر</label>
        <input id="store-name" maxlength="120" />
        <label for="settings-language" data-i18n="settings.language">لغة الواجهة</label>
        <select id="settings-language" onchange="changeLanguageFromSettings()">
          <option value="ar" data-i18n="language.ar">العربية</option><option value="en" data-i18n="language.en">English</option>
        </select>
        <label for="settings-currency" data-i18n="settings.currency">العملة</label>
        <select id="settings-currency" onchange="toggleCustomCurrency('settings')">
          <option value="EGP">EGP — ج.م</option><option value="USD">USD — $</option>
          <option value="SAR">SAR — ر.س</option><option value="AED">AED — د.إ</option>
          <option value="custom" data-i18n="currency.custom">رمز مخصص</option>
        </select>
        <input id="settings-custom-currency" maxlength="12" placeholder="مثال: €" hidden />
        <label for="vat-percent" data-i18n="settings.vat">نسبة ضريبة القيمة المضافة (%)</label>
        <input id="vat-percent" type="number" min="0" max="100" step="0.01" />
        <label for="receipt-width" data-i18n="settings.receiptWidth">عرض الإيصال</label>
        <select id="receipt-width"><option value="80mm">80mm</option><option value="58mm">58mm</option></select>
        <button class="btn" type="button" onclick="saveStoreSettings()" data-i18n="common.save">حفظ الإعدادات</button>
        <div id="settings-msg"></div>
        <h4 data-i18n="license.title">حالة الترخيص</h4>
        <p id="license-status" aria-live="polite"></p>
        <p id="license-instance"></p>
        <label for="license-key" data-i18n="license.key">مفتاح الترخيص</label>
        <input id="license-key" type="password" maxlength="500" autocomplete="off" />
        <button class="btn" type="button" onclick="activateLicense()" data-i18n="license.activate">تفعيل الترخيص</button>
        <button class="btn" type="button" onclick="deactivateLicense()" data-i18n="license.deactivate">إلغاء تفعيل هذا الجهاز</button>
        <div id="license-msg" aria-live="polite"></div>
      </div>
      <div class="box">
        <h3 data-i18n="demo.title">البيانات التجريبية</h3>
        <p data-i18n="demo.description">تُضاف المنتجات التجريبية فقط عند طلبك.</p>
        <button class="btn" type="button" onclick="loadDemoData()" data-i18n="demo.load">تحميل بيانات تجريبية</button>
        <div id="demo-msg"></div>
      </div>
      <div class="box">
        <h3 data-i18n="csv.title">استيراد المنتجات من CSV</h3>
        <p data-i18n="csv.columns">الأعمدة: barcode,name,buy_price,sell_price,base_unit,pack_unit,pack_size,min_floor_qty,min_wh_qty,is_perishable</p>
        <input id="csv-file" type="file" accept=".csv,text/csv" />
        <button class="btn" type="button" onclick="importCSV()" data-i18n="csv.import">استيراد CSV</button>
        <button class="btn" type="button" onclick="downloadCSVTemplate()" data-i18n="csv.template">تنزيل قالب CSV</button>
        <div id="csv-msg"></div>
      </div>
      <div class="box">
        <h3 data-i18n="backup.title">نسخة احتياطية واستعادة</h3>
        <button class="btn" type="button" onclick="downloadBackup()" data-i18n="backup.download">تنزيل نسخة احتياطية</button>
        <label for="restore-file" data-i18n="backup.restoreLabel">استعادة من ملف SQLite .db</label>
        <input id="restore-file" type="file" accept=".db,application/x-sqlite3" />
        <button class="btn" type="button" onclick="restoreBackup()" data-i18n="backup.restore">استعادة النسخة</button>
        <div id="backup-msg"></div>
      </div>
    </div>
  </section>

  <!-- 4. Worker Accounts -->
  <section id="workers" class="panel">
    <div class="grid2">
      <div class="box">
        <h3 data-i18n="worker.add">إضافة عامل</h3>
        <label for="worker-name" data-i18n="worker.name">اسم العامل</label>
        <input id="worker-name" maxlength="100" placeholder="مثال: أحمد" />
        <label for="worker-salary" data-i18n="worker.salary">الراتب الشهري</label>
        <input id="worker-salary" type="number" min="0.01" step="0.01" placeholder="مثال: 4000" />
        <button class="btn" onclick="addWorker()" data-i18n="worker.register">تسجيل العامل</button>
        <div id="worker-add-msg"></div>
      </div>
      <div class="box">
        <h3 data-i18n="worker.pay">صرف مبلغ للعامل</h3>
        <label for="worker-payment-id" data-i18n="worker.select">العامل</label>
        <select id="worker-payment-id"></select>
        <label for="worker-payment-amount" data-i18n="worker.amount">المبلغ</label>
        <input id="worker-payment-amount" type="number" min="0.01" step="0.01" placeholder="المبلغ المصروف" />
        <label for="worker-payment-note" data-i18n="worker.optionalNote">ملاحظة (اختياري)</label>
        <input id="worker-payment-note" maxlength="200" placeholder="سبب أو تفاصيل الصرف" />
        <button class="btn" onclick="recordWorkerPayment()" data-i18n="worker.recordPayment">تسجيل الصرف</button>
        <div id="worker-payment-msg"></div>
      </div>
    </div>
    <div class="box" style="margin-top:16px;">
      <p data-i18n="worker.summary">يُحسب المتبقي من الراتب للشهر الحالي، ويُحفظ سجل الصرف السابق للمدير.</p>
    </div>
  </section>

  <!-- 5. Purchase Orders -->
  <section id="orders" class="panel">
    <div class="box">
      <h3 data-i18n="orders.create">إنشاء طلبية جديدة</h3>
      <label for="po-item-type" data-i18n="orders.itemType">نوع الصنف</label>
      <select id="po-item-type" onchange="setPurchaseOrderType()">
        <option value="existing" data-i18n="orders.existing">صنف موجود</option>
        <option value="new" data-i18n="orders.new">صنف جديد لأول مرة</option>
      </select>
      <div id="po-existing-fields">
        <label for="po-product-search" data-i18n="orders.search">ابحث عن الصنف بالاسم أو الباركود</label>
        <input id="po-product-search" data-i18n-placeholder="orders.search" placeholder="اكتب اسم المنتج أو الباركود..." oninput="renderPurchaseProductMatches()" onkeydown="if(event.key==='Enter') selectPurchaseProductByQuery()" />
        <div id="po-product-results" class="product-results"></div>
        <div id="po-selected-product" class="alert ok" hidden></div>
      </div>
      <div id="po-new-fields" hidden>
        <label for="po-item-name" data-i18n="orders.itemName">اسم الصنف</label>
        <input id="po-item-name" maxlength="160" />
        <label for="po-barcode" data-i18n="orders.optionalBarcode">الباركود (اختياري)</label>
        <input id="po-barcode" maxlength="100" />
        <label for="po-cost-price" data-i18n="orders.cost">سعر التكلفة للوحدة</label>
        <input id="po-cost-price" type="number" min="0.01" step="0.01" />
        <label for="po-sell-price" data-i18n="orders.sellPrice">سعر البيع للوحدة</label>
        <input id="po-sell-price" type="number" min="0.01" step="0.01" />
        <label for="po-base-unit" data-i18n="orders.baseUnit">وحدة الصنف</label>
        <input id="po-base-unit" value="قطعة" maxlength="40" />
        <label for="po-pack-unit" data-i18n="orders.packUnit">وحدة العبوة</label>
        <input id="po-pack-unit" value="كرتونة" maxlength="40" />
        <label for="po-units-per-pack" data-i18n="orders.unitsPerPack">عدد الوحدات في الكرتونة</label>
        <input id="po-units-per-pack" type="number" value="1" min="1" step="1" />
      </div>
      <label for="po-packs" data-i18n="orders.packCount">عدد الكراتين المطلوبة</label>
      <input id="po-packs" type="number" value="1" min="1" step="1" />
      <label for="po-supplier" data-i18n="orders.supplier">اسم المورد (اختياري)</label>
      <input id="po-supplier" />
      <label for="po-notes" data-i18n="orders.notes">ملاحظات (اختياري)</label>
      <input id="po-notes" />
      <button class="btn" onclick="createPurchaseOrder()" data-i18n="orders.submit">إنشاء الطلبية</button>
      <div id="po-msg"></div>
    </div>
    <div class="box" style="margin-top:16px;">
      <h3 data-i18n="orders.history">سجل الطلبيات</h3>
      <table>
        <thead><tr><th data-i18n="table.product">الصنف</th><th data-i18n="table.barcode">الباركود</th><th data-i18n="orders.packCount">الكراتين</th><th data-i18n="table.supplier">المورد</th><th data-i18n="orders.notes">ملاحظات</th><th data-i18n="table.status">الحالة</th><th data-i18n="orders.createdAt">وقت الطلب</th><th data-i18n="orders.receivedAt">وقت الاستلام</th></tr></thead>
        <tbody id="purchase-orders-body"></tbody>
      </table>
    </div>
  </section>
</div>

<script>
const TRANSLATIONS = {
  ar: {
    'app.title': 'نظام السوبر ماركت ثنائي النطاق',
    'tab.pos': '1. شاشة الكاشير', 'tab.worker': '2. موبايل العامل (المخزن والصالة)',
    'tab.manager': '3. لوحة المدير والصلاحية', 'tab.workers': '4. حساب العمال',
    'tab.orders': '5. الطلبيات', 'theme.dark': '🌙 الوضع الليلي',
    'theme.light': '☀️ الوضع النهاري', 'login.username': 'اسم المستخدم',
    'login.pin': 'رمز الدخول', 'login.submit': 'دخول', 'login.logout': 'تسجيل الخروج',
    'login.prompt': 'سجّل الدخول للمتابعة.', 'login.welcome': 'مرحباً',
    'login.invalid': 'اسم المستخدم أو رمز الدخول غير صحيح', 'login.required': 'يرجى تسجيل الدخول.',
    'language.ar': 'العربية', 'language.en': 'English',
    'setup.title': 'إعداد المتجر لأول مرة', 'setup.step1': 'الخطوة 1 من 3: بيانات المتجر',
    'setup.step2': 'الخطوة 2 من 3: اللغة والعملة والضريبة',
    'setup.step3': 'الخطوة 3 من 3: حساب المدير',
    'setup.adminPin': 'رمز الدخول (4 أحرف على الأقل)',
    'setup.finish': 'إكمال الإعداد', 'common.back': 'السابق',
    'common.next': 'التالي', 'common.save': 'حفظ الإعدادات',
    'settings.title': 'إعدادات المتجر والإيصال', 'settings.store': 'اسم المتجر',
    'settings.language': 'لغة الواجهة', 'settings.currency': 'العملة',
    'settings.vat': 'نسبة ضريبة القيمة المضافة (%)', 'settings.receiptWidth': 'عرض الإيصال',
    'currency.custom': 'رمز مخصص', 'users.title': 'إدارة المستخدمين',
    'users.role': 'الدور', 'users.add': 'إضافة المستخدم',
    'users.username': 'المستخدم', 'users.state': 'الحالة',
    'users.changeOwn': 'تغيير بيانات دخول المدير',
    'users.newPin': 'رمز دخول جديد (4 أحرف على الأقل)',
    'users.saveCredentials': 'حفظ بيانات المدير',
    'users.credentialsSaved': 'تم تحديث بيانات دخول المدير.',
    'security.changeRequired': 'يجب تغيير بيانات الدخول الافتراضية قبل استخدام النظام.',
    'security.changeHelp': 'اختر اسم مستخدم جديداً ورمز دخول غير admin. لا يمكن إغلاق هذا التنبيه.',
    'security.changeButton': 'تغيير بيانات الدخول للمتابعة',
    'security.changeDone': 'تم تغيير بيانات الدخول. يمكنك الآن استخدام النظام.',
    'security.changePinRequired': 'يجب تغيير اسم المستخدم ورمز الدخول أولاً.',
    'license.title': 'حالة الترخيص', 'license.trial': 'فترة تجريبية',
    'license.active': 'مرخّص', 'license.expired': 'منتهية الصلاحية',
    'license.days': 'الأيام المتبقية', 'license.instance': 'معرّف التثبيت',
    'license.key': 'مفتاح الترخيص', 'license.activate': 'تفعيل الترخيص',
    'license.deactivate': 'إلغاء تفعيل هذا الجهاز',
    'license.offlineGrace': 'فترة السماح دون اتصال',
    'license.activated': 'تم تفعيل الترخيص بنجاح.',
    'license.deactivated': 'تم إلغاء تفعيل الترخيص لهذا الجهاز.',
    'license.offlineFallback': 'تعذر الاتصال؛ تم السماح بالاستمرار ضمن فترة السماح دون اتصال.',
    'demo.title': 'البيانات التجريبية',
    'demo.description': 'تُضاف المنتجات التجريبية فقط عند طلبك.',
    'demo.load': 'تحميل بيانات تجريبية', 'demo.loaded': 'تم تحميل المنتجات التجريبية',
    'csv.title': 'استيراد المنتجات من CSV',
    'csv.columns': 'الأعمدة: barcode,name,buy_price,sell_price,base_unit,pack_unit,pack_size,min_floor_qty,min_wh_qty,is_perishable',
    'csv.import': 'استيراد CSV', 'csv.template': 'تنزيل قالب CSV',
    'backup.title': 'نسخة احتياطية واستعادة', 'backup.download': 'تنزيل نسخة احتياطية',
    'backup.restoreLabel': 'استعادة من ملف SQLite .db', 'backup.restore': 'استعادة النسخة',
    'status.error': 'حدث خطأ', 'status.forbidden': 'ليست لديك صلاحية لتنفيذ هذا الإجراء',
    'status.internal': 'حدث خطأ داخلي. يرجى المحاولة لاحقاً',
    'status.saved': 'تم حفظ الإعدادات.',
    'status.loggedOut': 'تم تسجيل الخروج.', 'status.setupDone': 'اكتمل إعداد المتجر.',
    'pos.searchTitle': 'البحث عن صنف للبيع',
    'pos.searchLabel': 'اسم الصنف أو الباركود',
    'pos.searchPlaceholder': 'اكتب اسم الصنف أو امسح الباركود...',
    'pos.quantity': 'الكمية', 'pos.add': 'إضافة للفاتورة',
    'pos.receipt': 'الفاتورة الحالية', 'pos.product': 'الصنف',
    'pos.price': 'السعر', 'pos.total': 'الإجمالي', 'pos.payment': 'طريقة الدفع',
    'pos.cash': 'دفع فوري', 'pos.credit': 'آجل',
    'pos.checkout': 'إتمام البيع',
    'pos.clear': 'مسح الفاتورة', 'pos.zReport': 'ملخص الوردية (Z)',
    'pos.colIndex': '#', 'pos.colName': 'اسم المنتج',
    'pos.colCode': 'رقم المنتج', 'pos.colQty': 'العدد',
    'pos.colUnitPrice': 'سعر الوحدة', 'pos.colLineTotal': 'السعر النهائي',
    'pos.colRemove': 'حذف', 'pos.removeItem': 'حذف',
    'pos.emptyCart': 'لا توجد أصناف في الفاتورة الحالية',
    'pos.itemCountLabel': 'عدد الأصناف', 'pos.unitsLabel': 'وحدة',
    'pos.subtotal': 'المجموع قبل الضريبة', 'pos.vat': 'ضريبة القيمة المضافة',
    'pos.grandTotal': 'الإجمالي النهائي',
    'receipt.invoice': 'فاتورة',
    'stock.receiveTitle': 'أ) استلام طلبية جديدة للمخزن الخلفي',
    'stock.transferTitle': 'ب) سحب وحدة أو كرتونة لصالة العرض',
    'stock.barcode': 'الباركود', 'stock.packs': 'عدد الكراتين',
    'stock.expiry': 'تاريخ انتهاء الصلاحية', 'stock.receive': 'تسجيل في المخزن الخلفي',
    'stock.search': 'ابحث باسم المنتج أو امسح الباركود',
    'stock.transfer': 'تحويل لصالة العرض', 'manager.expiry': 'رادار الصلاحية المتدرج (FEFO)',
    'manager.inventory': 'الأرصدة الحالية (المخزن الخلفي مقابل صالة العرض)',
    'manager.profits': 'تقرير الأرباح حسب الصنف',
    'manager.recentSales': 'الفواتير الأخيرة',
    'manager.invoiceCount': 'عدد الفواتير', 'manager.revenue': 'إجمالي المبيعات',
    'manager.cash': 'مبيعات دفع فوري', 'manager.credit': 'مبيعات آجل',
    'manager.netProfit': 'صافي الربح الفعلي',
    'manager.supplierReorder': 'إعادة الطلب من المورد',
    'manager.supplierHelp': 'الأصناف التي انخفض مخزونها الرئيسي عن حد إعادة الطلب.',
    'manager.floorReplenishment': 'تزويد صالة البيع من المخزن',
    'manager.floorHelp': 'الأصناف الناقصة على الصالة والمتوفر لها رصيد في المخزن.',
    'manager.payroll': 'حسابات العمال — رصيد شهر',
    'manager.workerPayments': 'سجل المبالغ المصروفة للعمال',
    'table.product': 'الصنف', 'table.barcode': 'الباركود',
    'table.currentStock': 'المخزون الحالي', 'table.minimum': 'الحد الأدنى',
    'table.suggested': 'الكمية المقترحة', 'table.supplier': 'المورد المعروف',
    'table.action': 'الإجراء', 'table.floorBalance': 'رصيد الصالة',
    'table.floorNeeded': 'المطلوب بالصالة', 'table.warehouseAvailable': 'المتاح بالمخزن',
    'table.transferQuantity': 'الكمية للتحويل', 'table.level': 'المستوى',
    'table.remaining': 'متبقي', 'table.stockZones': 'الكمية (مخزن/صالة)',
    'table.sellPrice': 'سعر البيع', 'table.warehouseStock': 'في المخزن (كراتين + وحدات)',
    'table.floorStock': 'في الصالة (وحدات)', 'table.soldQuantity': 'الكمية المباعة',
    'table.netProfit': 'صافي الربح', 'table.worker': 'العامل',
    'table.monthlySalary': 'الراتب الشهري', 'table.paidThisMonth': 'المصروف هذا الشهر',
    'table.date': 'التاريخ', 'table.invoice': 'رقم الفاتورة',
    'table.payment': 'الدفع', 'table.status': 'الحالة', 'table.note': 'ملاحظة',
    'worker.add': 'إضافة عامل', 'worker.name': 'اسم العامل',
    'worker.salary': 'الراتب الشهري', 'worker.register': 'تسجيل العامل',
    'worker.pay': 'صرف مبلغ للعامل', 'worker.select': 'العامل',
    'worker.amount': 'المبلغ', 'worker.optionalNote': 'ملاحظة (اختياري)',
    'worker.recordPayment': 'تسجيل الصرف',
    'worker.summary': 'يُحسب المتبقي من الراتب للشهر الحالي، ويُحفظ سجل الصرف السابق للمدير.',
    'orders.create': 'إنشاء طلبية جديدة', 'orders.history': 'سجل الطلبيات',
    'orders.itemType': 'نوع الصنف', 'orders.existing': 'صنف موجود',
    'orders.new': 'صنف جديد لأول مرة', 'orders.search': 'ابحث عن الصنف بالاسم أو الباركود',
    'orders.itemName': 'اسم الصنف', 'orders.optionalBarcode': 'الباركود (اختياري)',
    'orders.cost': 'سعر التكلفة للوحدة', 'orders.sellPrice': 'سعر البيع للوحدة',
    'orders.baseUnit': 'وحدة الصنف', 'orders.packUnit': 'وحدة العبوة',
    'orders.unitsPerPack': 'عدد الوحدات في الكرتونة',
    'orders.packCount': 'عدد الكراتين المطلوبة', 'orders.supplier': 'اسم المورد (اختياري)',
    'orders.notes': 'ملاحظات (اختياري)', 'orders.submit': 'إنشاء الطلبية',
    'orders.createdAt': 'وقت الطلب', 'orders.receivedAt': 'وقت الاستلام'
  },
  en: {
    'app.title': 'Dual-Zone Supermarket POS',
    'tab.pos': '1. Cashier POS', 'tab.worker': '2. Worker (Warehouse & Floor)',
    'tab.manager': '3. Manager Dashboard', 'tab.workers': '4. Worker Accounts',
    'tab.orders': '5. Purchase Orders', 'theme.dark': '🌙 Dark mode',
    'theme.light': '☀️ Light mode', 'login.username': 'Username',
    'login.pin': 'PIN', 'login.submit': 'Log in', 'login.logout': 'Log out',
    'login.prompt': 'Log in to continue.', 'login.welcome': 'Welcome',
    'login.invalid': 'Invalid username or PIN', 'login.required': 'Please log in.',
    'language.ar': 'Arabic', 'language.en': 'English',
    'setup.title': 'First-time Store Setup', 'setup.step1': 'Step 1 of 3: Store details',
    'setup.step2': 'Step 2 of 3: Language, currency and VAT',
    'setup.step3': 'Step 3 of 3: Administrator account',
    'setup.adminPin': 'PIN (at least 4 characters)',
    'setup.finish': 'Finish setup', 'common.back': 'Back',
    'common.next': 'Next', 'common.save': 'Save settings',
    'settings.title': 'Store & Receipt Settings', 'settings.store': 'Store name',
    'settings.language': 'Interface language', 'settings.currency': 'Currency',
    'settings.vat': 'VAT (%)', 'settings.receiptWidth': 'Receipt width',
    'currency.custom': 'Custom symbol', 'users.title': 'User Management',
    'users.role': 'Role', 'users.add': 'Add user',
    'users.username': 'User', 'users.state': 'Status',
    'users.changeOwn': 'Change Administrator Login',
    'users.newPin': 'New PIN (at least 4 characters)',
    'users.saveCredentials': 'Save Administrator Credentials',
    'users.credentialsSaved': 'Administrator credentials updated.',
    'security.changeRequired': 'Change the default administrator credentials before using the system.',
    'security.changeHelp': 'Choose a new username and a PIN other than admin. This warning cannot be dismissed.',
    'security.changeButton': 'Change credentials to continue',
    'security.changeDone': 'Credentials changed. You can now use the system.',
    'security.changePinRequired': 'Change the username and PIN before continuing.',
    'license.title': 'License Status', 'license.trial': 'Free trial',
    'license.active': 'Licensed', 'license.expired': 'Expired',
    'license.days': 'Days remaining', 'license.instance': 'Instance ID',
    'license.key': 'License key', 'license.activate': 'Activate License',
    'license.deactivate': 'Deactivate This Device',
    'license.offlineGrace': 'Offline grace period',
    'license.activated': 'License activated.',
    'license.deactivated': 'License deactivated on this device.',
    'license.offlineFallback': 'Payhip is unreachable; continuing within the offline grace period.',
    'demo.title': 'Demo Data',
    'demo.description': 'Demo products are only added when you request it.',
    'demo.load': 'Load Demo Data', 'demo.loaded': 'Demo products loaded',
    'csv.title': 'Import Products from CSV',
    'csv.columns': 'Columns: barcode,name,buy_price,sell_price,base_unit,pack_unit,pack_size,min_floor_qty,min_wh_qty,is_perishable',
    'csv.import': 'Import CSV', 'csv.template': 'Download CSV Template',
    'backup.title': 'Backup & Restore', 'backup.download': 'Download Backup',
    'backup.restoreLabel': 'Restore from SQLite .db file', 'backup.restore': 'Restore Backup',
    'status.error': 'An error occurred',
    'status.forbidden': 'You are not allowed to perform this action',
    'status.internal': 'A server error occurred. Please try again.',
    'status.saved': 'Settings saved.',
    'status.loggedOut': 'Logged out.', 'status.setupDone': 'Store setup is complete.',
    'pos.searchTitle': 'Find a product to sell',
    'pos.searchLabel': 'Product name or barcode',
    'pos.searchPlaceholder': 'Enter a product name or scan a barcode...',
    'pos.quantity': 'Quantity', 'pos.add': 'Add to receipt',
    'pos.receipt': 'Current Receipt', 'pos.product': 'Product',
    'pos.price': 'Price', 'pos.total': 'Total', 'pos.payment': 'Payment method',
    'pos.cash': 'Cash', 'pos.credit': 'Credit',
    'pos.checkout': 'Complete Sale',
    'pos.clear': 'Clear Invoice', 'pos.zReport': 'Shift Summary (Z)',
    'pos.colIndex': '#', 'pos.colName': 'Product Name',
    'pos.colCode': 'Product Code', 'pos.colQty': 'Qty',
    'pos.colUnitPrice': 'Unit Price', 'pos.colLineTotal': 'Line Total',
    'pos.colRemove': 'Remove', 'pos.removeItem': 'Remove',
    'pos.emptyCart': 'No items in the current invoice',
    'pos.itemCountLabel': 'Items', 'pos.unitsLabel': 'units',
    'pos.subtotal': 'Subtotal', 'pos.vat': 'VAT',
    'pos.grandTotal': 'Grand Total',
    'receipt.invoice': 'Invoice',
    'stock.receiveTitle': 'A) Receive a delivery into the back warehouse',
    'stock.transferTitle': 'B) Move units or packs to the sales floor',
    'stock.barcode': 'Barcode', 'stock.packs': 'Number of packs',
    'stock.expiry': 'Expiry date', 'stock.receive': 'Receive into warehouse',
    'stock.search': 'Search by product name or scan barcode',
    'stock.transfer': 'Transfer to sales floor', 'manager.expiry': 'FEFO Expiry Radar',
    'manager.inventory': 'Current Stock (Warehouse vs Sales Floor)',
    'manager.profits': 'Profit by Product',
    'manager.recentSales': 'Recent Sales',
    'manager.invoiceCount': 'Invoice Count', 'manager.revenue': 'Total Sales',
    'manager.cash': 'Cash Sales', 'manager.credit': 'Credit Sales',
    'manager.netProfit': 'Net Profit',
    'manager.supplierReorder': 'Supplier Reorder',
    'manager.supplierHelp': 'Products whose warehouse stock is below the reorder threshold.',
    'manager.floorReplenishment': 'Replenish the Sales Floor',
    'manager.floorHelp': 'Products low on the sales floor with warehouse stock available.',
    'manager.payroll': 'Worker Payroll — Balance for',
    'manager.workerPayments': 'Worker Payment History',
    'table.product': 'Product', 'table.barcode': 'Barcode',
    'table.currentStock': 'Current Stock', 'table.minimum': 'Minimum',
    'table.suggested': 'Suggested Quantity', 'table.supplier': 'Known Supplier',
    'table.action': 'Action', 'table.floorBalance': 'Floor Balance',
    'table.floorNeeded': 'Floor Requirement', 'table.warehouseAvailable': 'Available in Warehouse',
    'table.transferQuantity': 'Transfer Quantity', 'table.level': 'Level',
    'table.remaining': 'Remaining', 'table.stockZones': 'Quantity (Warehouse/Floor)',
    'table.sellPrice': 'Sell Price', 'table.warehouseStock': 'In Warehouse (Packs + Units)',
    'table.floorStock': 'On Floor (Units)', 'table.soldQuantity': 'Quantity Sold',
    'table.netProfit': 'Net Profit', 'table.worker': 'Worker',
    'table.monthlySalary': 'Monthly Salary', 'table.paidThisMonth': 'Paid This Month',
    'table.date': 'Date', 'table.invoice': 'Invoice Number',
    'table.payment': 'Payment', 'table.status': 'Status', 'table.note': 'Note',
    'worker.add': 'Add Worker', 'worker.name': 'Worker Name',
    'worker.salary': 'Monthly Salary', 'worker.register': 'Register Worker',
    'worker.pay': 'Pay Worker', 'worker.select': 'Worker',
    'worker.amount': 'Amount', 'worker.optionalNote': 'Note (optional)',
    'worker.recordPayment': 'Record Payment',
    'worker.summary': 'The current month salary balance is calculated, and payment history is saved for the manager.',
    'orders.create': 'Create Purchase Order', 'orders.history': 'Purchase Order History',
    'orders.itemType': 'Product Type', 'orders.existing': 'Existing Product',
    'orders.new': 'New Product', 'orders.search': 'Search by product name or barcode',
    'orders.itemName': 'Product Name', 'orders.optionalBarcode': 'Barcode (optional)',
    'orders.cost': 'Unit Cost', 'orders.sellPrice': 'Unit Sell Price',
    'orders.baseUnit': 'Product Unit', 'orders.packUnit': 'Pack Unit',
    'orders.unitsPerPack': 'Units per Pack',
    'orders.packCount': 'Number of Packs Required', 'orders.supplier': 'Supplier (optional)',
    'orders.notes': 'Notes (optional)', 'orders.submit': 'Create Purchase Order',
    'orders.createdAt': 'Ordered At', 'orders.receivedAt': 'Received At'
  }
};
let currentLanguage = localStorage.getItem('supermarketLanguage') || 'ar';
let currencyCode = 'EGP';
let vatPercent = 0;
let sessionToken = localStorage.getItem('supermarketSessionToken') || '';
let currentUser = null;
let state = {
  products: [],
  purchase_orders: [],
  workers: [],
  worker_payments: [],
  supplier_reorders: [],
  floor_replenishments: []
};
let cart = [];
let selectedPurchaseProduct = null;

function tr(key) {
  return (TRANSLATIONS[currentLanguage] && TRANSLATIONS[currentLanguage][key]) ||
    TRANSLATIONS.ar[key] || key;
}

function applyLanguage(language) {
  currentLanguage = language === 'en' ? 'en' : 'ar';
  document.documentElement.lang = currentLanguage;
  document.documentElement.dir = currentLanguage === 'ar' ? 'rtl' : 'ltr';
  localStorage.setItem('supermarketLanguage', currentLanguage);
  document.querySelectorAll('[data-i18n]').forEach(element => {
    if (element.id === 'login-msg' && currentUser) return;
    element.textContent = tr(element.dataset.i18n);
  });
  document.querySelectorAll('[data-i18n-placeholder]').forEach(element => {
    element.placeholder = tr(element.dataset.i18nPlaceholder);
  });
  const settingsLanguage = document.getElementById('settings-language');
  const setupLanguage = document.getElementById('setup-language');
  if (settingsLanguage) settingsLanguage.value = currentLanguage;
  if (setupLanguage) setupLanguage.value = currentLanguage;
  document.getElementById('language-toggle').textContent = currentLanguage === 'ar' ? 'EN' : 'AR';
  setTheme(document.documentElement.dataset.theme || 'light');
  if (typeof setupStep !== 'undefined') moveSetup(0);
  if (document.getElementById('cart-body')) renderCart();
}

async function toggleLanguage() {
  applyLanguage(currentLanguage === 'ar' ? 'en' : 'ar');
  if (currentUser && currentUser.role === 'ADMIN') {
    try {
      await api('/api/settings', 'POST', { language: currentLanguage });
    } catch (error) {
      document.getElementById('login-msg').textContent = error.message;
    }
  }
}

async function changeLanguageFromSettings() {
  const language = document.getElementById('settings-language').value;
  applyLanguage(language);
  if (currentUser && currentUser.role === 'ADMIN') {
    try {
      await api('/api/settings', 'POST', { language });
    } catch (error) {
      showOrderMessage('settings-msg', error.message, false);
    }
  }
}

function currencyLabel() {
  return ({ USD: '$', SAR: 'ر.س', AED: 'د.إ', EGP: 'ج.م' })[currencyCode] || currencyCode;
}

function setCurrencySelect(prefix, code) {
  const known = ['USD', 'SAR', 'AED', 'EGP'].includes(code);
  const select = document.getElementById(`${prefix}-currency`);
  const custom = document.getElementById(`${prefix}-custom-currency`);
  select.value = known ? code : 'custom';
  custom.hidden = known;
  if (!known) custom.value = code;
}

function toggleCustomCurrency(prefix) {
  const select = document.getElementById(`${prefix}-currency`);
  document.getElementById(`${prefix}-custom-currency`).hidden = select.value !== 'custom';
}

function selectedCurrency(prefix) {
  const selected = document.getElementById(`${prefix}-currency`).value;
  return selected === 'custom'
    ? document.getElementById(`${prefix}-custom-currency`).value.trim()
    : selected;
}

let setupStep = 1;
function moveSetup(direction) {
  setupStep = Math.max(1, Math.min(3, setupStep + direction));
  document.querySelectorAll('.setup-step').forEach(element => {
    element.hidden = Number(element.dataset.setupStep) !== setupStep;
  });
  document.getElementById('setup-step-label').textContent = tr(`setup.step${setupStep}`);
  document.getElementById('setup-back').hidden = setupStep === 1;
  document.getElementById('setup-next').hidden = setupStep === 3;
  document.getElementById('setup-finish').hidden = setupStep !== 3;
  document.getElementById('setup-message').textContent = '';
}

async function finishSetup() {
  try {
    const result = await api('/api/setup/complete', 'POST', {
      store_name: document.getElementById('setup-store-name').value,
      language: document.getElementById('setup-language').value,
      currency_code: selectedCurrency('setup'),
      vat_percent: Number(document.getElementById('setup-vat').value),
      username: document.getElementById('setup-username').value,
      pin: document.getElementById('setup-pin').value
    });
    document.getElementById('setup-wizard').hidden = true;
    document.getElementById('setup-pin').value = '';
    currentUser.username = result.username;
    currencyCode = result.settings.currency_code;
    vatPercent = Number(result.settings.vat_percent) || 0;
    applyLanguage(result.settings.language);
    document.getElementById('login-msg').textContent = tr('status.setupDone');
    await loadDashboard();
  } catch (error) {
    document.getElementById('setup-message').textContent = error.message;
  }
}

function setTheme(theme) {
  const isDark = theme === 'dark';
  document.documentElement.dataset.theme = isDark ? 'dark' : 'light';
  localStorage.setItem('supermarketTheme', isDark ? 'dark' : 'light');
  document.getElementById('theme-toggle').textContent = tr(isDark ? 'theme.light' : 'theme.dark');
}

function toggleTheme() {
  setTheme(document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark');
}

function showTab(id, btn) {
  const panel = document.getElementById(id);
  if (!panel || panel.hidden) return;
  document.querySelectorAll('.panel').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
  panel.classList.add('active');
  (btn || document.querySelector(`.tab-btn[onclick*="'${id}'"]`))?.classList.add('active');
  loadDashboard().catch(error => {
    document.getElementById('login-msg').textContent = error.message;
  });
}

async function api(url, method='GET', body=null) {
  const opts = { method, headers: { 'Content-Type': 'application/json' } };
  if (sessionToken) opts.headers['X-Session-Token'] = sessionToken;
  if (body) opts.body = JSON.stringify(body);
  const res = await fetch(url, opts);
  const data = await res.json().catch(() => ({}));
  if (res.status === 401) {
    sessionToken = '';
    currentUser = null;
    localStorage.removeItem('supermarketSessionToken');
    applyRole();
  }
  if (!res.ok) {
    const message = res.status === 401
      ? (url === '/api/login' ? tr('login.invalid') : tr('login.required'))
      : res.status === 403 ? (currentUser && currentUser.must_change_pin
        ? tr('security.changePinRequired') : tr('status.forbidden'))
        : res.status >= 500 ? tr('status.internal')
          : data.error || tr('status.error');
    throw new Error(message);
  }
  return data;
}

async function login() {
  const message = document.getElementById('login-msg');
  try {
    const result = await api('/api/login', 'POST', {
      username: document.getElementById('login-username').value,
      pin: document.getElementById('login-pin').value
    });
    sessionToken = result.token;
    currentUser = result.user;
    localStorage.setItem('supermarketSessionToken', sessionToken);
    document.getElementById('login-pin').value = '';
    message.textContent = `${tr('login.welcome')} ${currentUser.username} (${roleName(currentUser.role)})`;
    applyRole();
    await loadDashboard();
  } catch (error) {
    message.textContent = error.message;
  }
}

async function logout() {
  try {
    await api('/api/logout', 'POST', {});
  } catch (error) {
    document.getElementById('login-msg').textContent = error.message;
  }
  sessionToken = '';
  currentUser = null;
  localStorage.removeItem('supermarketSessionToken');
  applyRole();
  document.getElementById('login-msg').textContent = tr('status.loggedOut');
}

function roleName(role) {
  return currentLanguage === 'en'
    ? ({ ADMIN: 'Administrator', CASHIER: 'Cashier', WORKER: 'Worker' })[role] || ''
    : ({ ADMIN: 'مدير', CASHIER: 'كاشير', WORKER: 'عامل' })[role] || '';
}

function applyRole() {
  const loggedIn = Boolean(currentUser);
  const mustChangePin = loggedIn && currentUser.role === 'ADMIN' && currentUser.must_change_pin;
  document.getElementById('login-box').classList.toggle('logged-in', loggedIn);
  document.getElementById('login-username').hidden = loggedIn;
  document.getElementById('login-pin').hidden = loggedIn;
  document.getElementById('login-button').hidden = loggedIn;
  document.getElementById('logout-button').hidden = !loggedIn;
  document.querySelectorAll('.tab-btn[data-roles]').forEach(button => {
    const isManagerTab = button.getAttribute('onclick').includes("showTab('manager'");
    button.hidden = !loggedIn || !button.dataset.roles.split(',').includes(currentUser.role) ||
      (mustChangePin && !isManagerTab);
  });
  document.querySelectorAll('.panel').forEach(panel => {
    const allowed = mustChangePin ? panel.id === 'manager' :
      panel.id === 'receipt' ? true :
      (panel.id === 'pos' ? ['ADMIN', 'CASHIER'] : panel.id === 'worker' ? ['ADMIN', 'WORKER'] : ['ADMIN'])
        .includes(currentUser && currentUser.role);
    panel.hidden = !loggedIn || !allowed;
    panel.classList.remove('active');
  });
  document.getElementById('receipt').hidden = true;
  document.getElementById('must-change-pin-banner').hidden = !mustChangePin;
  if (loggedIn) {
    const firstTab = mustChangePin ? 'manager' : currentUser.role === 'WORKER' ? 'worker' : 'pos';
    document.getElementById(firstTab).classList.add('active');
    const firstButton = document.querySelector(`.tab-btn[onclick*="'${firstTab}'"]`);
    if (firstButton) firstButton.classList.add('active');
  }
}

function escapeHtml(value) {
  return String(value == null ? '' : value)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

async function initializeSession() {
  applyLanguage(currentLanguage);
  applyRole();
  if (!sessionToken) return;
  try {
    currentUser = await api('/api/session');
    document.getElementById('login-msg').textContent =
      `${tr('login.welcome')} ${currentUser.username} (${roleName(currentUser.role)})`;
    applyRole();
    await loadDashboard();
  } catch (error) {
    document.getElementById('login-msg').textContent = tr('login.required');
  }
}

async function loadDashboard() {
  if (!currentUser) return;
  if (currentUser.role === 'ADMIN' && currentUser.must_change_pin) {
    document.getElementById('must-change-pin-banner').hidden = false;
    document.getElementById('first-run-username').value = currentUser.username;
    return;
  }
  document.getElementById('must-change-pin-banner').hidden = true;
  const settings = await api('/api/settings');
  currencyCode = settings.currency_code || 'EGP';
  vatPercent = Number(settings.vat_percent) || 0;
  applyLanguage(settings.language || currentLanguage);
  document.getElementById('settings-language').value = settings.language || currentLanguage;
  setCurrencySelect('settings', currencyCode);
  document.getElementById('setup-store-name').value = settings.store_name || '';
  document.getElementById('setup-language').value = settings.language || 'ar';
  document.getElementById('setup-vat').value = settings.vat_percent || '0';
  setCurrencySelect('setup', currencyCode);
  document.getElementById('setup-username').value = currentUser.username;
  moveSetup(0);
  if (currentUser.role === 'ADMIN') {
    state = await api('/api/dashboard');
    document.getElementById('store-name').value = settings.store_name;
    document.getElementById('vat-percent').value = settings.vat_percent;
    document.getElementById('receipt-width').value = settings.receipt_width;
    document.getElementById('admin-username').value = currentUser.username;
    renderUsers(await api('/api/users'));
    loadLicenseStatus();
    document.getElementById('setup-wizard').hidden = settings.setup_completed === '1';
  } else {
    state.products = await api('/api/products');
    if (currentUser.role === 'CASHIER') {
      state.purchase_orders = [];
      state.workers = [];
      state.worker_payments = [];
    }
  }
  renderProductMatches();
  if (currentUser.role !== 'ADMIN') return;
  document.getElementById('kpi-cnt').textContent = state.sales.count;
  document.getElementById('kpi-rev').textContent = formatMoney(state.sales.revenue);
  document.getElementById('kpi-cash').textContent = formatMoney(state.sales.cash_revenue);
  document.getElementById('kpi-credit').textContent = formatMoney(state.sales.credit_revenue);
  document.getElementById('kpi-prf').textContent = formatMoney(state.sales.profit);

  const expRows = [];
  state.expiry_alerts.red.forEach(e => expRows.push(`<tr><td class="badge-red">أحمر (حظر بيع)</td><td>${escapeHtml(e.product_name)}</td><td>${escapeHtml(e.days_left)} يوم</td><td>${escapeHtml(formatWarehouseStock(e, e.wh_qty))} / ${escapeHtml(e.floor_qty)} ${escapeHtml(e.base_unit)}</td></tr>`));
  state.expiry_alerts.orange.forEach(e => expRows.push(`<tr><td class="badge-org">برتقالي (خصم)</td><td>${escapeHtml(e.product_name)}</td><td>${escapeHtml(e.days_left)} أيام</td><td>${escapeHtml(formatWarehouseStock(e, e.wh_qty))} / ${escapeHtml(e.floor_qty)} ${escapeHtml(e.base_unit)}</td></tr>`));
  state.expiry_alerts.yellow.forEach(e => expRows.push(`<tr><td class="badge-yel">أصفر (تنبيه مبكر)</td><td>${escapeHtml(e.product_name)}</td><td>${escapeHtml(e.days_left)} يوم</td><td>${escapeHtml(formatWarehouseStock(e, e.wh_qty))} / ${escapeHtml(e.floor_qty)} ${escapeHtml(e.base_unit)}</td></tr>`));
  document.getElementById('exp-body').innerHTML = expRows.join('') || '<tr><td colspan="4">لا توجد تنبيهات حالياً</td></tr>';

  document.getElementById('inv-body').innerHTML = state.products.map(p =>
    `<tr><td>${escapeHtml(p.barcode)}</td><td>${escapeHtml(p.name)}</td><td>${escapeHtml(formatMoney(p.sell_price))}</td><td>${escapeHtml(formatWarehouseStock(p))}</td><td>${escapeHtml(p.floor_total)} ${escapeHtml(p.base_unit)}</td></tr>`
  ).join('');
  renderTextTable('profit-body', state.top_products.map(product => [
    product.name,
    product.sold_qty,
    formatMoney(product.net_profit)
  ]), 'لا توجد مبيعات مسجلة', 3);
  renderStockReplenishment();
  renderWorkerAccounts();
  renderPurchaseOrders();
  renderPendingPurchaseOrders();
  renderRecentSales();
}

function renderUsers(users) {
  const body = document.getElementById('users-body');
  body.replaceChildren();
  users.forEach(user => {
    const row = document.createElement('tr');
    addTextCell(row, user.username);
    addTextCell(row, roleName(user.role));
    addTextCell(row, user.is_active ? 'نشط' : 'موقوف');
    const cell = document.createElement('td');
    if (user.is_active && user.role !== 'ADMIN') {
      const button = document.createElement('button');
      button.type = 'button';
      button.className = 'btn replenishment-action';
      button.textContent = 'إيقاف';
      button.addEventListener('click', () => deactivateManagedUser(user.id));
      cell.appendChild(button);
    }
    row.appendChild(cell);
    body.appendChild(row);
  });
}

async function createManagedUser() {
  try {
    await api('/api/users', 'POST', {
      username: document.getElementById('user-username').value,
      pin: document.getElementById('user-pin').value,
      role: document.getElementById('user-role').value
    });
    document.getElementById('user-username').value = '';
    document.getElementById('user-pin').value = '';
    showOrderMessage('users-msg', 'تم إنشاء الحساب', true);
    renderUsers(await api('/api/users'));
  } catch (error) {
    showOrderMessage('users-msg', error.message, false);
  }
}

async function deactivateManagedUser(userId) {
  try {
    const result = await api(`/api/users/${encodeURIComponent(userId)}/deactivate`, 'POST', {});
    showOrderMessage('users-msg', result.message, true);
    renderUsers(await api('/api/users'));
  } catch (error) {
    showOrderMessage('users-msg', error.message, false);
  }
}

async function updateAdminCredentials() {
  try {
    const result = await api('/api/account/credentials', 'POST', {
      username: document.getElementById('admin-username').value,
      pin: document.getElementById('admin-pin').value
    });
    currentUser.username = result.username;
    document.getElementById('admin-pin').value = '';
    document.getElementById('login-msg').textContent =
      `${tr('login.welcome')} ${currentUser.username} (${roleName(currentUser.role)})`;
    showOrderMessage(
      'admin-credentials-msg', tr('users.credentialsSaved'), true
    );
  } catch (error) {
    showOrderMessage('admin-credentials-msg', error.message, false);
  }
}

async function changeInitialAdminCredentials() {
  const message = document.getElementById('must-change-pin-msg');
  try {
    const result = await api('/api/users/change-pin', 'POST', {
      username: document.getElementById('first-run-username').value,
      pin: document.getElementById('first-run-pin').value
    });
    currentUser.username = result.username;
    currentUser.must_change_pin = false;
    document.getElementById('first-run-pin').value = '';
    document.getElementById('must-change-pin-banner').hidden = true;
    message.textContent = tr('security.changeDone');
    applyRole();
    await loadDashboard();
  } catch (error) {
    message.textContent = error.message;
  }
}

async function saveStoreSettings() {
  try {
    const result = await api('/api/settings', 'POST', {
      store_name: document.getElementById('store-name').value,
      vat_percent: Number(document.getElementById('vat-percent').value),
      receipt_width: document.getElementById('receipt-width').value,
      language: document.getElementById('settings-language').value,
      currency_code: selectedCurrency('settings')
    });
    currencyCode = result.currency_code;
    vatPercent = Number(result.vat_percent) || 0;
    applyLanguage(result.language);
    showOrderMessage('settings-msg', `${tr('status.saved')} VAT: ${result.vat_percent}%`, true);
  } catch (error) {
    showOrderMessage('settings-msg', error.message, false);
  }
}

async function loadDemoData() {
  try {
    const result = await api('/api/demo/load', 'POST', {});
    showOrderMessage('demo-msg', `${tr('demo.loaded')}: ${result.inserted}`, true);
    await loadDashboard();
  } catch (error) {
    showOrderMessage('demo-msg', error.message, false);
  }
}

async function loadLicenseStatus() {
  try {
    const license = await api('/api/license/status');
    const statusText = license.status === 'LICENSED' ? tr('license.active') :
      license.status === 'TRIAL' ? `${tr('license.trial')} — ${license.trial_days_remaining} ${tr('license.days')}` :
      tr('license.expired');
    const keyText = license.license_key_masked
      ? ` — ${tr('license.key')}: ${license.license_key_masked}` : '';
    document.getElementById('license-status').textContent = `${statusText}${keyText}`;
    document.getElementById('license-instance').textContent =
      `${tr('license.instance')}: ${license.instance_id}` +
      (license.status === 'LICENSED'
        ? ` — ${tr('license.offlineGrace')}: ${license.offline_grace_days_remaining} ${tr('license.days')}`
        : '');
  } catch (error) {
    document.getElementById('license-status').textContent = error.message;
  }
}

async function activateLicense() {
  try {
    const result = await api('/api/license/activate', 'POST', {
      license_key: document.getElementById('license-key').value
    });
    document.getElementById('license-key').value = '';
    document.getElementById('license-msg').textContent = result.offline_fallback
      ? tr('license.offlineFallback') : tr('license.activated');
    await loadLicenseStatus();
  } catch (error) {
    document.getElementById('license-msg').textContent = error.message;
  }
}

async function deactivateLicense() {
  try {
    await api('/api/license/deactivate', 'POST', {});
    document.getElementById('license-msg').textContent = tr('license.deactivated');
    await loadLicenseStatus();
  } catch (error) {
    document.getElementById('license-msg').textContent = error.message;
  }
}

function downloadCSVTemplate() {
  const content = '\\ufeffbarcode,name,buy_price,sell_price,base_unit,pack_unit,pack_size,min_floor_qty,min_wh_qty,is_perishable\\r\\n';
  const link = document.createElement('a');
  link.href = URL.createObjectURL(new Blob([content], { type: 'text/csv;charset=utf-8' }));
  link.download = 'products-template.csv';
  link.click();
  URL.revokeObjectURL(link.href);
}

async function importCSV() {
  const file = document.getElementById('csv-file').files[0];
  if (!file) {
    showOrderMessage('csv-msg', 'اختر ملف CSV أولاً', false);
    return;
  }
  try {
    const response = await fetch('/api/products/import-csv', {
      method: 'POST',
      headers: {
        'Content-Type': 'text/csv; charset=utf-8',
        'X-Session-Token': sessionToken
      },
      body: file
    });
    const result = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(result.error || 'تعذر استيراد الملف');
    showOrderMessage(
      'csv-msg',
      `تمت إضافة ${result.inserted} وتحديث/تجاوز ${result.updated_or_skipped}. أخطاء: ${result.errors.length}`,
      true
    );
    if (result.errors.length) {
      const details = document.createElement('pre');
      details.textContent = JSON.stringify(result.errors, null, 2);
      document.getElementById('csv-msg').appendChild(details);
    }
    await loadDashboard();
  } catch (error) {
    showOrderMessage('csv-msg', error.message, false);
  }
}

async function downloadBackup() {
  try {
    const response = await fetch('/api/backup/download', {
      headers: { 'X-Session-Token': sessionToken }
    });
    if (!response.ok) {
      const error = await response.json().catch(() => ({}));
      throw new Error(error.error || 'تعذر تنزيل النسخة');
    }
    const link = document.createElement('a');
    link.href = URL.createObjectURL(await response.blob());
    link.download = 'supermarket-backup.db';
    link.click();
    URL.revokeObjectURL(link.href);
    showOrderMessage('backup-msg', 'بدأ تنزيل النسخة الاحتياطية', true);
  } catch (error) {
    showOrderMessage('backup-msg', error.message, false);
  }
}

async function restoreBackup() {
  const file = document.getElementById('restore-file').files[0];
  if (!file) {
    showOrderMessage('backup-msg', 'اختر ملف .db أولاً', false);
    return;
  }
  try {
    const response = await fetch('/api/backup/restore', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/octet-stream',
        'X-Session-Token': sessionToken,
        'X-File-Name': encodeURIComponent(file.name)
      },
      body: file
    });
    const result = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(result.error || 'تعذرت استعادة النسخة');
    showOrderMessage('backup-msg', result.message, true);
    await logout();
  } catch (error) {
    showOrderMessage('backup-msg', error.message, false);
  }
}

async function loadZReport() {
  try {
    const report = await api('/api/z-report');
    const box = document.getElementById('z-report');
    const lines = [
      `تاريخ الوردية: ${report.date}`,
      `${currentLanguage === 'en' ? 'Cash sales' : 'المبيعات النقدية'}: ${formatMoney(report.cash_sales)}`,
      `${currentLanguage === 'en' ? 'Credit sales' : 'المبيعات الآجلة'}: ${formatMoney(report.credit_sales)}`,
      `${currentLanguage === 'en' ? 'VAT collected' : 'الضريبة المحصلة'}: ${formatMoney(report.vat_collected)}`,
      `${currentLanguage === 'en' ? 'Voided invoices' : 'الفواتير الملغاة'}: ${report.voided_invoices_count} (${formatMoney(report.voided_invoices_total)})`,
      `${currentLanguage === 'en' ? 'Net drawer cash' : 'صافي النقدية في الدرج'}: ${formatMoney(report.net_drawer_cash)}`
    ];
    box.replaceChildren();
    lines.forEach(line => {
      const paragraph = document.createElement('p');
      paragraph.textContent = line;
      box.appendChild(paragraph);
    });
  } catch (error) {
    showOrderMessage('z-report', error.message, false);
  }
}

function showReceipt(receipt) {
  const section = document.getElementById('receipt');
  section.replaceChildren();
  const paper = document.createElement('div');
  paper.className = 'receipt';
  section.style.setProperty('--receipt-width', receipt.store.receipt_width);
  const heading = document.createElement('h2');
  heading.textContent = receipt.store.store_name;
  paper.appendChild(heading);
  const dateLine = document.createElement('p');
  dateLine.textContent = receipt.created_at.replace('T', ' ');
  paper.appendChild(dateLine);
  const invoice = document.createElement('p');
  invoice.textContent = `${tr('receipt.invoice')} ${receipt.sale_id}`;
  paper.appendChild(invoice);
  const table = document.createElement('table');
  const head = document.createElement('thead');
  const headerRow = document.createElement('tr');
  [
    tr('pos.product'), tr('pos.quantity'), tr('pos.price'), tr('pos.total')
  ].forEach(value => addTextCell(headerRow, value));
  head.appendChild(headerRow);
  table.appendChild(head);
  const body = document.createElement('tbody');
  receipt.items.forEach(item => {
    const row = document.createElement('tr');
    addTextCell(row, item.name);
    addTextCell(row, item.qty);
    addTextCell(row, formatMoney(item.unit_price));
    addTextCell(row, formatMoney(item.line_total));
    body.appendChild(row);
  });
  table.appendChild(body);
  paper.appendChild(table);
  [
    `${currentLanguage === 'en' ? 'Subtotal' : 'المجموع قبل الضريبة'}: ${formatMoney(receipt.subtotal)}`,
    `${currentLanguage === 'en' ? 'VAT' : 'ضريبة القيمة المضافة'}: ${formatMoney(receipt.vat_amount)}`,
    `${currentLanguage === 'en' ? 'Total' : 'الإجمالي'}: ${formatMoney(receipt.total_amount)}`,
    `${currentLanguage === 'en' ? 'Payment' : 'الدفع'}: ${receipt.payment_type === 'credit' ? (currentLanguage === 'en' ? 'Credit' : 'آجل') : (currentLanguage === 'en' ? 'Cash' : 'نقدي')}`
  ].forEach(line => {
    const paragraph = document.createElement('p');
    paragraph.textContent = line;
    paper.appendChild(paragraph);
  });
  section.appendChild(paper);
  section.hidden = false;
  section.style.display = 'block';
  window.print();
  window.setTimeout(() => {
    section.hidden = true;
    section.style.display = '';
  }, 1000);
}

function renderWorkerAccounts() {
  document.getElementById('manager-payroll-period').textContent = state.payroll_period;
  const workerSelect = document.getElementById('worker-payment-id');
  workerSelect.replaceChildren();
  const placeholder = document.createElement('option');
  placeholder.value = '';
  placeholder.textContent = state.workers.length ? 'اختر العامل' : 'أضف عاملاً أولاً';
  workerSelect.appendChild(placeholder);
  state.workers.forEach(worker => {
    const option = document.createElement('option');
    option.value = worker.id;
    option.textContent = worker.name;
    workerSelect.appendChild(option);
  });
  renderTextTable('manager-workers-body', state.workers.map(worker => [
    worker.name,
    formatMoney(worker.monthly_salary),
    formatMoney(worker.paid_this_month),
    formatMoney(worker.remaining_salary)
  ]), 'لا يوجد عمال مسجلون', 4);
  renderTextTable('manager-worker-payments-body', state.worker_payments.map(payment => [
    payment.created_at.replace('T', ' '),
    payment.worker_name,
    formatMoney(payment.amount),
    payment.note || '—'
  ]), 'لا توجد مبالغ مصروفة مسجلة', 4);
}

function formatMoney(value) {
  const locale = currentLanguage === 'ar' ? 'ar-EG' : 'en-US';
  return `${Number(value).toLocaleString(locale, { maximumFractionDigits: 2 })} ${currencyLabel()}`;
}

function renderTextTable(bodyId, rows, emptyMessage, colSpan) {
  const body = document.getElementById(bodyId);
  body.replaceChildren();
  if (!rows.length) {
    const row = document.createElement('tr');
    const cell = document.createElement('td');
    cell.colSpan = colSpan;
    cell.textContent = emptyMessage;
    row.appendChild(cell);
    body.appendChild(row);
    return;
  }
  rows.forEach(values => {
    const row = document.createElement('tr');
    values.forEach(value => {
      const cell = document.createElement('td');
      cell.textContent = value;
      row.appendChild(cell);
    });
    body.appendChild(row);
  });
}

function formatWarehouseStock(product, quantity = product.wh_total) {
  const unitsPerPack = Number(product.units_per_pack);
  if (!Number.isInteger(unitsPerPack) || unitsPerPack <= 0) {
    return `${quantity} ${product.base_unit}`;
  }
  const cartons = Math.floor(quantity / unitsPerPack);
  const loose = quantity % unitsPerPack;
  return `${cartons} ${product.pack_unit} + ${loose} ${product.base_unit}`;
}

function addTextCell(row, value) {
  const cell = document.createElement('td');
  cell.textContent = value;
  row.appendChild(cell);
  return cell;
}

function renderStockReplenishment() {
  const supplierBody = document.getElementById('supplier-reorder-body');
  supplierBody.replaceChildren();
  const supplierItems = state.supplier_reorders || [];
  if (!supplierItems.length) {
    const row = document.createElement('tr');
    const cell = addTextCell(row, 'لا توجد أصناف تحتاج طلباً من المورد');
    cell.colSpan = 6;
    supplierBody.appendChild(row);
  } else {
    supplierItems.forEach(item => {
      const row = document.createElement('tr');
      addTextCell(row, item.name);
      addTextCell(row, formatWarehouseStock(item, item.wh_total));
      addTextCell(row, `${item.min_wh_qty} ${item.base_unit}`);
      addTextCell(row, `${item.suggested_packs} ${item.pack_unit} (${item.suggested_units} ${item.base_unit})`);
      addTextCell(row, item.supplier_name || 'غير مسجل');

      const actionCell = document.createElement('td');
      const button = document.createElement('button');
      button.type = 'button';
      button.className = 'btn replenishment-action';
      button.disabled = item.has_pending_order;
      button.textContent = item.has_pending_order ? 'يوجد طلب قيد الانتظار' : 'إنشاء طلب للمورد';
      if (!item.has_pending_order) {
        button.addEventListener('click', () => createSuggestedPurchaseOrder(item, button));
      }
      actionCell.appendChild(button);
      row.appendChild(actionCell);
      supplierBody.appendChild(row);
    });
  }

  const floorBody = document.getElementById('floor-replenishment-body');
  floorBody.replaceChildren();
  const floorItems = state.floor_replenishments || [];
  if (!floorItems.length) {
    const row = document.createElement('tr');
    const cell = addTextCell(row, 'لا توجد أصناف تحتاج تزويداً للصالة من المخزن');
    cell.colSpan = 6;
    floorBody.appendChild(row);
  } else {
    floorItems.forEach(item => {
      const row = document.createElement('tr');
      addTextCell(row, item.name);
      addTextCell(row, `${item.floor_total} ${item.base_unit}`);
      addTextCell(row, `${item.min_floor_qty} ${item.base_unit}`);
      addTextCell(row, formatWarehouseStock(item, item.wh_total));
      addTextCell(row, `${item.suggested_qty} ${item.base_unit}`);

      const actionCell = document.createElement('td');
      const button = document.createElement('button');
      button.type = 'button';
      button.className = 'btn replenishment-action';
      button.textContent = 'تحويل للصالة';
      button.addEventListener('click', () => transferSuggestedStock(item, button));
      actionCell.appendChild(button);
      row.appendChild(actionCell);
      floorBody.appendChild(row);
    });
  }
}

async function createSuggestedPurchaseOrder(item, button) {
  button.disabled = true;
  let result;
  try {
    result = await api('/api/purchase-orders', 'POST', {
      product_id: item.product_id,
      packs_ordered: item.suggested_packs,
      supplier_name: item.supplier_name || '',
      notes: 'طلب إعادة تخزين مقترح من لوحة المدير'
    });
  } catch (error) {
    button.disabled = false;
    showOrderMessage('replenishment-msg', error.message, false);
    return;
  }

  showOrderMessage('replenishment-msg', result.message, true);
  loadDashboard().catch(error =>
    showOrderMessage('replenishment-msg', `تم إنشاء الطلبية لكن تعذر تحديث القوائم: ${error.message}`, false)
  );
}

async function transferSuggestedStock(item, button) {
  button.disabled = true;
  let result;
  try {
    result = await api('/api/transfer', 'POST', {
      barcode: item.barcode,
      quantity: item.suggested_qty,
      unit_type: 'unit'
    });
  } catch (error) {
    button.disabled = false;
    showOrderMessage('replenishment-msg', error.message, false);
    return;
  }

  showOrderMessage('replenishment-msg', result.message, true);
  loadDashboard().catch(error =>
    showOrderMessage('replenishment-msg', `تم التحويل لكن تعذر تحديث القوائم: ${error.message}`, false)
  );
}

function renderPurchaseOrders() {
  const body = document.getElementById('purchase-orders-body');
  body.replaceChildren();
  if (!state.purchase_orders.length) {
    const row = document.createElement('tr');
    const cell = addTextCell(row, 'لا توجد طلبيات مسجلة');
    cell.colSpan = 8;
    body.appendChild(row);
    return;
  }

  state.purchase_orders.forEach(order => {
    const row = document.createElement('tr');
    addTextCell(row, order.product_name);
    addTextCell(row, order.barcode);
    addTextCell(row, `${order.packs_ordered} ${order.pack_unit}`);
    addTextCell(row, order.supplier_name || '—');
    addTextCell(row, order.notes || '—');

    const statusCell = document.createElement('td');
    const status = document.createElement('span');
    status.className = order.status === 'RECEIVED' ? 'badge-received' : 'badge-pending';
    status.textContent = order.status === 'RECEIVED' ? 'تم الاستلام' : 'قيد الانتظار';
    statusCell.appendChild(status);
    row.appendChild(statusCell);

    addTextCell(row, order.created_at.replace('T', ' '));
    addTextCell(row, order.received_at ? order.received_at.replace('T', ' ') : '—');
    body.appendChild(row);
  });
}

function renderPendingPurchaseOrders() {
  const body = document.getElementById('pending-orders-body');
  body.replaceChildren();
  const pendingOrders = state.purchase_orders.filter(order => order.status === 'PENDING');
  if (!pendingOrders.length) {
    const row = document.createElement('tr');
    const cell = addTextCell(row, 'لا توجد طلبيات قيد الانتظار');
    cell.colSpan = 8;
    body.appendChild(row);
    return;
  }

  pendingOrders.forEach(order => {
    const row = document.createElement('tr');
    addTextCell(row, order.product_name);
    const barcodeCell = document.createElement('td');
    let barcodeInput = null;
    if (order.barcode) {
      barcodeCell.textContent = order.barcode;
    } else {
      barcodeInput = document.createElement('input');
      barcodeInput.type = 'text';
      barcodeInput.maxLength = 100;
      barcodeInput.placeholder = 'باركود (اختياري)';
      barcodeInput.setAttribute('aria-label', `باركود ${order.product_name}`);
      barcodeCell.appendChild(barcodeInput);
    }
    row.appendChild(barcodeCell);
    addTextCell(row, `${order.packs_ordered} ${order.pack_unit}`);
    addTextCell(row, order.supplier_name || '—');
    addTextCell(row, order.notes || '—');
    addTextCell(row, order.created_at.replace('T', ' '));

    const expiryCell = document.createElement('td');
    const expiryInput = document.createElement('input');
    expiryInput.type = 'date';
    expiryInput.setAttribute('aria-label', `تاريخ صلاحية ${order.product_name}`);
    expiryCell.appendChild(expiryInput);
    row.appendChild(expiryCell);

    const actionCell = document.createElement('td');
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'btn';
    button.textContent = 'تأكيد الاستلام';
    button.addEventListener('click', () =>
      confirmPurchaseOrder(order.id, expiryInput.value, barcodeInput ? barcodeInput.value : '')
    );
    actionCell.appendChild(button);
    row.appendChild(actionCell);
    body.appendChild(row);
  });
}

function renderProductMatches() {
  const query = normalizeProductSearch(document.getElementById('pos-search').value);
  const results = document.getElementById('product-results');
  results.replaceChildren();
  if (!query) return;

  state.products
    .filter(product =>
      normalizeProductSearch(product.barcode).includes(query) ||
      normalizeProductSearch(product.name).includes(query)
    )
    .slice(0, 8)
    .forEach(product => {
      const button = document.createElement('button');
      button.type = 'button';
      button.className = 'product-match';
      button.textContent = `${product.name} (${product.barcode}) — ${formatMoney(product.sell_price)}`;
      button.addEventListener('click', () => addToCart(product));
      results.appendChild(button);
    });
}

async function addWorker() {
  const messageId = 'worker-add-msg';
  try {
    const result = await api('/api/workers', 'POST', {
      name: document.getElementById('worker-name').value,
      monthly_salary: Number(document.getElementById('worker-salary').value)
    });
    document.getElementById('worker-name').value = '';
    document.getElementById('worker-salary').value = '';
    showOrderMessage(messageId, `تم تسجيل العامل ${result.name}`, true);
    await loadDashboard();
  } catch (error) {
    showOrderMessage(messageId, error.message, false);
  }
}

async function recordWorkerPayment() {
  const messageId = 'worker-payment-msg';
  try {
    const result = await api('/api/worker-payments', 'POST', {
      worker_id: document.getElementById('worker-payment-id').value,
      amount: Number(document.getElementById('worker-payment-amount').value),
      note: document.getElementById('worker-payment-note').value
    });
    document.getElementById('worker-payment-amount').value = '';
    document.getElementById('worker-payment-note').value = '';
    showOrderMessage(messageId, result.message, true);
    await loadDashboard();
  } catch (error) {
    showOrderMessage(messageId, error.message, false);
  }
}

function renderPurchaseProductMatches() {
  const query = document.getElementById('po-product-search').value.trim().toLocaleLowerCase();
  const results = document.getElementById('po-product-results');
  results.replaceChildren();
  selectedPurchaseProduct = null;
  document.getElementById('po-selected-product').hidden = true;
  if (!query) return;

  state.products
    .filter(product =>
      product.barcode.toLocaleLowerCase().includes(query) ||
      product.name.toLocaleLowerCase().includes(query)
    )
    .slice(0, 8)
    .forEach(product => {
      const button = document.createElement('button');
      button.type = 'button';
      button.className = 'product-match';
      button.textContent = `${product.name} (${product.barcode})`;
      button.addEventListener('click', () => selectPurchaseProduct(product));
      results.appendChild(button);
    });
}

function setPurchaseOrderType() {
  const isNewProduct = document.getElementById('po-item-type').value === 'new';
  document.getElementById('po-existing-fields').hidden = isNewProduct;
  document.getElementById('po-new-fields').hidden = !isNewProduct;
  if (isNewProduct) {
    selectedPurchaseProduct = null;
  }
}

function selectPurchaseProductByQuery() {
  const query = document.getElementById('po-product-search').value.trim();
  const normalizedQuery = query.toLocaleLowerCase();
  const exact = state.products.find(product =>
    product.barcode === query || product.name.toLocaleLowerCase() === normalizedQuery
  );
  const matches = state.products.filter(product =>
    product.barcode.toLocaleLowerCase().includes(normalizedQuery) ||
    product.name.toLocaleLowerCase().includes(normalizedQuery)
  );
  const product = exact || (matches.length === 1 ? matches[0] : null);
  if (product) {
    selectPurchaseProduct(product);
  } else {
    showOrderMessage(
      'po-msg',
      matches.length ? 'اختر الصنف من نتائج البحث' : 'لم يتم العثور على الصنف',
      false
    );
  }
}

function selectPurchaseProduct(product) {
  selectedPurchaseProduct = product;
  document.getElementById('po-product-search').value = `${product.name} (${product.barcode})`;
  document.getElementById('po-product-results').replaceChildren();
  const selected = document.getElementById('po-selected-product');
  selected.textContent = `${product.name} — ${product.units_per_pack} وحدة في كل ${product.pack_unit}`;
  selected.hidden = false;
}

function showOrderMessage(elementId, message, success) {
  const container = document.getElementById(elementId);
  const alert = document.createElement('div');
  alert.className = `alert ${success ? 'ok' : 'err'}`;
  alert.textContent = message;
  container.replaceChildren(alert);
}

async function createPurchaseOrder() {
  const packsOrdered = Number(document.getElementById('po-packs').value);
  if (!Number.isInteger(packsOrdered) || packsOrdered <= 0) {
    showOrderMessage('po-msg', 'عدد الكراتين يجب أن يكون عدداً صحيحاً أكبر من صفر', false);
    return;
  }

  const isNewProduct = document.getElementById('po-item-type').value === 'new';
  const orderData = {
    product_id: null,
    packs_ordered: packsOrdered,
    supplier_name: document.getElementById('po-supplier').value,
    notes: document.getElementById('po-notes').value
  };
  if (isNewProduct) {
    const itemName = document.getElementById('po-item-name').value.trim();
    const unitsPerPack = Number(document.getElementById('po-units-per-pack').value);
    const costPrice = Number(document.getElementById('po-cost-price').value);
    const sellPrice = Number(document.getElementById('po-sell-price').value);
    if (!itemName) {
      showOrderMessage('po-msg', 'اسم الصنف الجديد مطلوب', false);
      return;
    }
    if (!Number.isInteger(unitsPerPack) || unitsPerPack <= 0) {
      showOrderMessage('po-msg', 'عدد الوحدات في الكرتونة يجب أن يكون عدداً صحيحاً أكبر من صفر', false);
      return;
    }
    if (!Number.isFinite(costPrice) || costPrice <= 0 || !Number.isFinite(sellPrice) || sellPrice <= 0) {
      showOrderMessage('po-msg', 'سعر التكلفة وسعر البيع يجب أن يكونا أكبر من صفر', false);
      return;
    }
    orderData.item_name = itemName;
    orderData.barcode = document.getElementById('po-barcode').value.trim();
    orderData.cost_price = costPrice;
    orderData.sell_price = sellPrice;
    orderData.base_unit = document.getElementById('po-base-unit').value.trim();
    orderData.pack_unit = document.getElementById('po-pack-unit').value.trim();
    orderData.units_per_pack = unitsPerPack;
  } else {
    if (!selectedPurchaseProduct) {
      showOrderMessage('po-msg', 'ابحث عن الصنف واختره أولاً', false);
      return;
    }
    orderData.product_id = selectedPurchaseProduct.id;
  }

  let result;
  try {
    result = await api('/api/purchase-orders', 'POST', orderData);
  } catch (error) {
    showOrderMessage('po-msg', error.message, false);
    return;
  }

  document.getElementById('po-product-search').value = '';
  document.getElementById('po-packs').value = '1';
  document.getElementById('po-supplier').value = '';
  document.getElementById('po-notes').value = '';
  document.getElementById('po-item-name').value = '';
  document.getElementById('po-barcode').value = '';
  document.getElementById('po-cost-price').value = '';
  document.getElementById('po-sell-price').value = '';
  document.getElementById('po-base-unit').value = 'قطعة';
  document.getElementById('po-pack-unit').value = 'كرتونة';
  document.getElementById('po-units-per-pack').value = '1';
  document.getElementById('po-item-type').value = 'existing';
  setPurchaseOrderType();
  document.getElementById('po-selected-product').hidden = true;
  selectedPurchaseProduct = null;
  showOrderMessage('po-msg', result.message, true);
  loadDashboard().catch(error =>
    showOrderMessage('po-msg', `تم إنشاء الطلبية لكن تعذر تحديث القوائم: ${error.message}`, false)
  );
}

async function confirmPurchaseOrder(orderId, expiryDate, barcode) {
  let result;
  try {
    result = await api('/api/purchase-orders/receive', 'POST', {
      order_id: orderId,
      expiry_date: expiryDate,
      barcode
    });
  } catch (error) {
    showOrderMessage('pending-orders-msg', error.message, false);
    return;
  }

  showOrderMessage('pending-orders-msg', result.message, true);
  loadDashboard().catch(error =>
    showOrderMessage('pending-orders-msg', `تم الاستلام لكن تعذر تحديث القوائم: ${error.message}`, false)
  );
}

function addToCart(product = null) {
  const query = document.getElementById('pos-search').value.trim();
  const qty = parseInt(document.getElementById('pos-qty').value || '1', 10);
  const normalizedQuery = normalizeProductSearch(query);
  const matches = state.products.filter(item =>
    normalizeProductSearch(item.barcode).includes(normalizedQuery) ||
    normalizeProductSearch(item.name).includes(normalizedQuery)
  );
  const prod = product || state.products.find(item =>
    normalizeProductSearch(item.barcode) === normalizedQuery ||
    normalizeProductSearch(item.name) === normalizedQuery
  ) || (matches.length === 1 ? matches[0] : null);
  const msg = document.getElementById('pos-msg');
  if (!prod) {
    showOrderMessage('pos-msg', query
      ? (matches.length ? 'اختر الصنف من نتائج البحث أو أدخل الاسم كاملاً أو الباركود' : 'الصنف غير مسجل')
      : 'أدخل اسم الصنف أو الباركود', false);
    renderProductMatches();
    return;
  }
  if (!Number.isInteger(qty) || qty <= 0) {
    showOrderMessage('pos-msg', 'أدخل كمية صحيحة أكبر من صفر', false);
    return;
  }
  msg.replaceChildren();
  const ex = cart.find(c => c.barcode === prod.barcode);
  if (ex) ex.qty += qty;
  else cart.push({ barcode: prod.barcode, name: prod.name, qty, price: prod.sell_price });
  document.getElementById('pos-search').value = '';
  document.getElementById('pos-qty').value = '1';
  document.getElementById('product-results').replaceChildren();
  renderCart();
}

function updateCartQty(barcode, newQty) {
  const item = cart.find(cartItem => cartItem.barcode === barcode);
  if (!item) return;

  const quantity = Number(newQty);
  if (!Number.isSafeInteger(quantity) || quantity <= 0) {
    showOrderMessage('pos-msg', 'الكمية يجب أن تكون عدداً صحيحاً أكبر من صفر', false);
    renderCart();
    return;
  }

  item.qty = quantity;
  document.getElementById('pos-msg').replaceChildren();
  renderCart();
}

function renderCart() {
  let tot = 0;
  let totalUnits = 0;
  const body = document.getElementById('cart-body');
  body.replaceChildren();
  if (!cart.length) {
    const emptyRow = document.createElement('tr');
    emptyRow.className = 'pos-empty-row';
    const emptyCell = document.createElement('td');
    emptyCell.colSpan = 7;
    emptyCell.textContent = tr('pos.emptyCart');
    emptyRow.appendChild(emptyCell);
    body.appendChild(emptyRow);
  } else {
    cart.forEach((item, index) => {
      const lineTotal = Math.round(item.qty * item.price * 100) / 100;
      tot += lineTotal;
      totalUnits += item.qty;
      const row = document.createElement('tr');
      addTextCell(row, String(index + 1));
      addTextCell(row, item.name);
      const codeCell = addTextCell(row, item.barcode);
      codeCell.className = 'pos-code';
      const quantityCell = document.createElement('td');
      const decreaseButton = document.createElement('button');
      decreaseButton.type = 'button';
      decreaseButton.textContent = '-';
      decreaseButton.setAttribute('aria-label', `${currentLanguage === 'en' ? 'Decrease quantity for' : 'تقليل كمية'} ${item.name}`);
      decreaseButton.addEventListener('click', () => {
        if (item.qty === 1) removeFromCart(item.barcode);
        else updateCartQty(item.barcode, item.qty - 1);
      });
      const quantityInput = document.createElement('input');
      quantityInput.type = 'number';
      quantityInput.min = '1';
      quantityInput.step = '1';
      quantityInput.value = String(item.qty);
      quantityInput.setAttribute('aria-label', `${tr('pos.colQty')} ${item.name}`);
      quantityInput.addEventListener('change', () => updateCartQty(item.barcode, quantityInput.value));
      const increaseButton = document.createElement('button');
      increaseButton.type = 'button';
      increaseButton.textContent = '+';
      increaseButton.setAttribute('aria-label', `${currentLanguage === 'en' ? 'Increase quantity for' : 'زيادة كمية'} ${item.name}`);
      increaseButton.addEventListener('click', () => updateCartQty(item.barcode, item.qty + 1));
      const quantityControls = document.createElement('div');
      quantityControls.className = 'cart-qty';
      quantityControls.appendChild(decreaseButton);
      quantityControls.appendChild(quantityInput);
      quantityControls.appendChild(increaseButton);
      quantityCell.appendChild(quantityControls);
      row.appendChild(quantityCell);
      addTextCell(row, formatMoney(item.price));
      addTextCell(row, formatMoney(lineTotal));
      const actionCell = document.createElement('td');
      const button = document.createElement('button');
      button.type = 'button';
      button.className = 'btn pos-remove-btn';
      button.textContent = tr('pos.removeItem');
      button.setAttribute('aria-label', `${tr('pos.removeItem')} ${item.name}`);
      button.addEventListener('click', () => removeFromCart(item.barcode));
      actionCell.appendChild(button);
      row.appendChild(actionCell);
      body.appendChild(row);
    });
  }
  const subtotal = Math.round(tot * 100) / 100;
  const vatAmount = Math.round((subtotal * vatPercent / 100) * 100) / 100;
  const grandTotal = Math.round((subtotal + vatAmount) * 100) / 100;
  const countText = `${cart.length} (${totalUnits} ${tr('pos.unitsLabel')})`;
  document.getElementById('cart-item-count').textContent = countText;
  document.getElementById('cart-summary-count').textContent = countText;
  document.getElementById('cart-subtotal').textContent = formatMoney(subtotal);
  document.getElementById('cart-vat-label').textContent = `${tr('pos.vat')} (${vatPercent}%)`;
  document.getElementById('cart-vat').textContent = formatMoney(vatAmount);
  document.getElementById('cart-total').textContent = formatMoney(grandTotal);
}

function removeFromCart(barcode) {
  cart = cart.filter(item => item.barcode !== barcode);
  renderCart();
}

function clearCart() {
  cart = [];
  renderCart();
}

async function checkout() {
  const msg = document.getElementById('pos-msg');
  try {
    const r = await api('/api/sale', 'POST', {
      items: cart,
      payment_type: document.getElementById('payment-type').value
    });
    cart = []; renderCart();
    showReceipt(r);
    msg.replaceChildren();
    const success = document.createElement('div');
    success.className = 'alert ok';
    success.textContent = `${currentLanguage === 'en' ? 'Sale completed — total' : 'تم البيع بنجاح — الإجمالي'} ${formatMoney(r.total_amount)}`;
    msg.appendChild(success);
    loadDashboard().catch(error =>
      showOrderMessage('pos-msg', `تم البيع لكن تعذر تحديث القوائم: ${error.message}`, false)
    );
  } catch (error) {
    showOrderMessage('pos-msg', error.message, false);
  }
}

function renderRecentSales() {
  const body = document.getElementById('recent-sales-body');
  if (!body) return;
  body.replaceChildren();
  (state.recent_sales || []).forEach(sale => {
    const row = document.createElement('tr');
    const status = sale.status === 'VOIDED' ? 'ملغاة' : 'مكتملة';
    addTextCell(row, sale.created_at.replace('T', ' '));
    addTextCell(row, sale.id);
    addTextCell(row, formatMoney(sale.total_amount));
    addTextCell(row, sale.payment_type === 'credit' ? 'آجل' : 'فوري');
    addTextCell(row, status);
    const action = document.createElement('td');
    if (sale.status !== 'VOIDED') {
      const button = document.createElement('button');
      button.type = 'button';
      button.className = 'btn replenishment-action';
      button.style.background = '#b91c1c';
      button.textContent = 'حذف / إلغاء الفاتورة';
      button.addEventListener('click', () => voidSale(sale.id));
      action.appendChild(button);
    } else {
      action.textContent = sale.voided_at ? sale.voided_at.replace('T', ' ') : '—';
    }
    row.appendChild(action);
    body.appendChild(row);
  });
}

async function voidSale(saleId) {
  if (!confirm('هل تريد إلغاء هذه الفاتورة وإعادة الكميات للصالة؟')) return;
  try {
    await api(`/api/sales/${encodeURIComponent(saleId)}/void`, 'POST', {});
    await loadDashboard();
  } catch (e) {
    alert(e.message);
  }
}

async function receiveStock() {
  try {
    const r = await api('/api/receive', 'POST', {
      barcode: document.getElementById('rcv-barcode').value,
      packs: parseInt(document.getElementById('rcv-packs').value, 10),
      expiry_date: document.getElementById('rcv-exp').value
    });
    showOrderMessage('rcv-msg', r.message, true);
    loadDashboard();
  } catch (error) {
    showOrderMessage('rcv-msg', error.message, false);
  }
}

async function transferStock() {
  const msg = document.getElementById('trn-msg');
  if (!transferProduct) {
    showOrderMessage('trn-msg', 'ابحث عن الصنف واختره أولاً', false);
    return;
  }
  const quantity = Number(document.getElementById('trn-qty').value);
  if (!Number.isInteger(quantity) || quantity <= 0) {
    showOrderMessage('trn-msg', 'أدخل كمية صحيحة أكبر من صفر', false);
    return;
  }
  try {
    const r = await api('/api/transfer', 'POST', {
      barcode: transferProduct.barcode,
      quantity,
      unit_type: document.getElementById('trn-unit-type').value
    });
    showOrderMessage('trn-msg', r.message, true);
    transferProduct = null;
    document.getElementById('trn-search').value = '';
    document.getElementById('trn-product-details').hidden = true;
    document.getElementById('trn-unit-type').disabled = true;
    document.getElementById('trn-qty').disabled = true;
    document.getElementById('trn-submit').disabled = true;
    document.getElementById('trn-product-results').replaceChildren();
    loadDashboard();
  } catch (e) { showOrderMessage('trn-msg', e.message, false); }
}

let transferProduct = null;

function renderTransferMatches() {
  const query = normalizeProductSearch(document.getElementById('trn-search').value);
  const results = document.getElementById('trn-product-results');
  results.replaceChildren();
  transferProduct = null;
  document.getElementById('trn-product-details').hidden = true;
  document.getElementById('trn-unit-type').disabled = true;
  document.getElementById('trn-qty').disabled = true;
  document.getElementById('trn-submit').disabled = true;
  if (!query) return;

  state.products
    .filter(product =>
      normalizeProductSearch(product.barcode).includes(query) ||
      normalizeProductSearch(product.name).includes(query)
    )
    .slice(0, 8)
    .forEach(product => {
      const button = document.createElement('button');
      button.type = 'button';
      button.className = 'product-match';
      button.textContent = `${product.name} (${product.barcode}) — المتاح: ${formatWarehouseStock(product)}`;
      button.addEventListener('click', () => selectTransferProduct(product));
      results.appendChild(button);
    });
}

function selectTransferProductByQuery() {
  const query = normalizeProductSearch(document.getElementById('trn-search').value);
  const matches = state.products.filter(product =>
    normalizeProductSearch(product.barcode).includes(query) ||
    normalizeProductSearch(product.name).includes(query)
  );
  const exact = state.products.find(product =>
    normalizeProductSearch(product.barcode) === query ||
    normalizeProductSearch(product.name) === query
  );
  const product = exact || (matches.length === 1 ? matches[0] : null);
  if (product) selectTransferProduct(product);
  else showOrderMessage('trn-msg', matches.length ? 'اختر المنتج من نتائج البحث' : 'لم يتم العثور على المنتج', false);
}

function selectTransferProduct(product) {
  transferProduct = product;
  document.getElementById('trn-search').value = `${product.name} (${product.barcode})`;
  document.getElementById('trn-product-results').replaceChildren();
  const details = document.getElementById('trn-product-details');
  details.textContent = `${product.name} — الباركود: ${product.barcode} — العبوة: ${product.units_per_pack} ${product.base_unit} — المتاح بالمخزن: ${formatWarehouseStock(product)}`;
  details.hidden = false;
  const unitType = document.getElementById('trn-unit-type');
  unitType.options[0].textContent = `سحب ${product.base_unit}`;
  unitType.options[1].textContent = `سحب ${product.pack_unit}`;
  unitType.value = 'unit';
  unitType.disabled = false;
  document.getElementById('trn-qty').disabled = false;
  document.getElementById('trn-submit').disabled = false;
  updateTransferUnitLabel();
}

function updateTransferUnitLabel() {
  if (!transferProduct) return;
  const unitType = document.getElementById('trn-unit-type').value;
  const label = unitType === 'pack' ? transferProduct.pack_unit : transferProduct.base_unit;
  document.getElementById('trn-qty-label').textContent = `عدد ${label}`;
}

function normalizeProductSearch(value) {
  return value.trim().toLocaleLowerCase().replace(/[أإآ]/g, 'ا').replace(/ى/g, 'ي').replace(/ة/g, 'ه');
}

applyLanguage(currentLanguage);
setTheme(localStorage.getItem('supermarketTheme') || 'light');
initializeSession();
</script>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):
    def end_headers(self) -> None:
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'self'; base-uri 'self'; form-action 'self'; "
            "frame-ancestors 'none'; script-src 'self' 'unsafe-inline'; "
            "style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; "
            "font-src 'self' data:; connect-src 'self'; object-src 'none'; "
            "frame-src 'none'",
        )
        super().end_headers()

    def _send(self, code: int, body: bytes, content_type: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _json(self, code: int, payload: dict) -> None:
        self._send(code, json.dumps(payload, ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8")

    def _read_body(self) -> bytes | None:
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError as exc:
            raise ValueError("طول الطلب غير صالح") from exc
        if length < 0:
            raise ValueError("طول الطلب غير صالح")
        if length > MAX_REQUEST_BYTES:
            self._json(413, {"error": "حجم الطلب يتجاوز الحد المسموح (2 ميغابايت)"})
            return None
        return self.rfile.read(length)

    def _check_request_size(self) -> bool:
        if self.headers.get("Transfer-Encoding"):
            self.close_connection = True
            self._json(400, {"error": "ترميز جسم الطلب غير مدعوم"})
            return False
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self._json(400, {"error": "طول الطلب غير صالح"})
            return False
        if length < 0:
            self._json(400, {"error": "طول الطلب غير صالح"})
            return False
        if length > MAX_REQUEST_BYTES:
            self.close_connection = True
            previous_timeout = self.connection.gettimeout()
            deadline = time.monotonic() + 1.0
            remaining = min(length, MAX_REQUEST_BYTES + 1)
            try:
                while remaining:
                    timeout = deadline - time.monotonic()
                    if timeout <= 0:
                        break
                    self.connection.settimeout(timeout)
                    chunk = self.rfile.read(min(64 * 1024, remaining))
                    if not chunk:
                        break
                    remaining -= len(chunk)
            except OSError:
                pass
            finally:
                self.connection.settimeout(previous_timeout)
            self._json(413, {"error": "حجم الطلب يتجاوز الحد المسموح (2 ميغابايت)"})
            return False
        return True

    def _discard_request_body(self) -> None:
        remaining = int(self.headers.get("Content-Length", "0"))
        deadline = time.monotonic() + 1.0
        previous_timeout = self.connection.gettimeout()
        try:
            while remaining:
                timeout = deadline - time.monotonic()
                if timeout <= 0:
                    break
                self.connection.settimeout(timeout)
                chunk = self.rfile.read(min(64 * 1024, remaining))
                if not chunk:
                    break
                remaining -= len(chunk)
        except OSError:
            pass
        finally:
            self.connection.settimeout(previous_timeout)

    def _authorize(
        self, roles: set[str] | None = None, allow_pin_change: bool = False
    ) -> dict | None:
        session = get_session(self.headers.get("X-Session-Token", ""))
        if not session:
            self._json(401, {"error": "يلزم تسجيل الدخول"})
            return None
        if (
            session["role"] == "ADMIN"
            and session["must_change_pin"]
            and not allow_pin_change
        ):
            self._json(403, {"error": "يجب تغيير اسم المستخدم ورمز الدخول أولاً"})
            return None
        if roles is not None and session["role"] not in roles:
            self._json(403, {"error": "ليست لديك صلاحية لتنفيذ هذا الإجراء"})
            return None
        return session

    def _request_json(self) -> dict | None:
        raw = self._read_body()
        if raw is None:
            return None
        try:
            data = json.loads(raw.decode("utf-8") if raw else "{}")
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("صيغة JSON غير صحيحة") from exc
        if not isinstance(data, dict):
            raise ValueError("يجب إرسال كائن JSON")
        return data

    def _handle_error(self, exc: Exception) -> None:
        if isinstance(exc, ConflictError):
            self._json(409, {"error": str(exc)})
        elif isinstance(exc, LicenseServiceUnavailable):
            self._json(503, {"error": str(exc)})
        elif isinstance(exc, LicenseError):
            self._json(400, {"error": str(exc)})
        elif isinstance(exc, ValueError):
            self._json(400, {"error": str(exc)})
        elif isinstance(exc, sqlite3.IntegrityError):
            self._json(400, {"error": "البيانات مكررة أو تخالف قيود النظام"})
        elif isinstance(exc, (KeyError, TypeError, IndexError)):
            self._json(400, {"error": "البيانات المطلوبة غير مكتملة أو غير صحيحة"})
        else:
            logger.exception("Unhandled API request error")
            self._json(500, {"error": "حدث خطأ داخلي. يرجى المحاولة لاحقاً"})

    def _send_backup(self, snapshot_path: str) -> None:
        try:
            file_size = os.path.getsize(snapshot_path)
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(file_size))
            self.send_header("Content-Disposition", 'attachment; filename="supermarket-backup.db"')
            self.end_headers()
            with open(snapshot_path, "rb") as backup:
                while True:
                    chunk = backup.read(64 * 1024)
                    if not chunk:
                        break
                    self.wfile.write(chunk)
        finally:
            try:
                os.unlink(snapshot_path)
            except OSError:
                logger.exception("Failed to remove temporary backup snapshot")

    def do_GET(self) -> None:
        path = urllib.parse.urlparse(self.path).path
        if path == "/":
            self._send(200, HTML_PAGE.encode("utf-8"), "text/html; charset=utf-8")
            return
        if not path.startswith("/api/"):
            self._json(404, {"error": "المسار غير موجود"})
            return
        role_rules = {
            "/api/dashboard": {"ADMIN"},
            "/api/products": {"ADMIN", "CASHIER", "WORKER"},
            "/api/settings": {"ADMIN", "CASHIER", "WORKER"},
            "/api/users": {"ADMIN"},
            "/api/z-report": {"ADMIN", "CASHIER"},
            "/api/backup/download": {"ADMIN"},
            "/api/license/status": {"ADMIN"},
        }
        receipt_match = re.fullmatch(r"/api/sales/([^/]+)/receipt", path)
        roles = role_rules.get(path)
        if receipt_match:
            roles = {"ADMIN", "CASHIER"}
        session = self._authorize(roles, allow_pin_change=path == "/api/session")
        if not session:
            return
        try:
            if path == "/api/session":
                self._json(200, {
                    "user_id": session["user_id"],
                    "username": session["username"],
                    "role": session["role"],
                    "must_change_pin": bool(session["must_change_pin"]),
                })
            elif path == "/api/dashboard":
                self._json(200, get_dashboard_data())
            elif path == "/api/products":
                products = get_product_lookup()
                if session["role"] == "CASHIER":
                    products = [
                        {
                            key: product[key]
                            for key in (
                                "id", "barcode", "name", "sell_price", "base_unit",
                                "pack_unit", "units_per_pack",
                            )
                        }
                        for product in products
                    ]
                self._json(200, products)
            elif path == "/api/settings":
                self._json(200, get_store_settings())
            elif path == "/api/users":
                self._json(200, list_users())
            elif path == "/api/z-report":
                user_id = session["user_id"] if session["role"] == "CASHIER" else None
                self._json(200, get_z_report(user_id))
            elif path == "/api/backup/download":
                self._send_backup(create_backup_snapshot())
            elif path == "/api/license/status":
                self._json(200, LicenseManager().get_status())
            elif receipt_match:
                user_id = session["user_id"] if session["role"] == "CASHIER" else None
                self._json(200, get_sale_receipt(urllib.parse.unquote(receipt_match.group(1)), user_id))
            else:
                self._json(404, {"error": "المسار غير موجود"})
        except Exception as exc:
            self._handle_error(exc)

    def do_POST(self) -> None:
        path = urllib.parse.urlparse(self.path).path
        if not self._check_request_size():
            return
        if path == "/api/login":
            try:
                data = self._request_json()
                if data is None:
                    return
                username = data.get("username", "")
                client_ip = self.client_address[0]
                if is_login_rate_limited(client_ip, username):
                    self._json(429, {
                        "error": (
                            "محاولات دخول كثيرة. حاول بعد دقيقة. / "
                            "Too many login attempts. Try again in one minute."
                        )
                    })
                    return
                user = authenticate_user(username, data.get("pin", ""))
                if not user:
                    record_login_failure(client_ip, username)
                    self._json(401, {"error": "اسم المستخدم أو رمز الدخول غير صحيح"})
                    return
                clear_login_failures(client_ip, username)
                token = user.pop("token")
                self._json(200, {
                    "token": token,
                    "user": {
                        "user_id": user["user_id"],
                        "username": user["username"],
                        "role": user["role"],
                        "must_change_pin": user["must_change_pin"],
                    },
                })
            except Exception as exc:
                self._handle_error(exc)
            return

        if path == "/api/logout":
            session = self._authorize(allow_pin_change=True)
            if not session:
                self._discard_request_body()
                self.close_connection = True
                return
            try:
                revoke_session(self.headers.get("X-Session-Token", ""))
                self._json(200, {"message": "تم تسجيل الخروج"})
            except Exception as exc:
                self._handle_error(exc)
            return

        is_void_path = re.fullmatch(r"/api/sales/[^/]+/void", path) is not None
        is_deactivate_path = re.fullmatch(r"/api/users/[^/]+/deactivate", path) is not None
        role_rules = {
            "/api/receive": {"ADMIN", "WORKER"},
            "/api/transfer": {"ADMIN", "WORKER"},
            "/api/sale": {"ADMIN", "CASHIER"},
            "/api/purchase-orders": {"ADMIN"},
            "/api/purchase-orders/receive": {"ADMIN"},
            "/api/workers": {"ADMIN"},
            "/api/worker-payments": {"ADMIN"},
            "/api/settings": {"ADMIN"},
            "/api/users": {"ADMIN"},
            "/api/products/import-csv": {"ADMIN"},
            "/api/backup/restore": {"ADMIN"},
            "/api/demo/load": {"ADMIN"},
            "/api/setup/complete": {"ADMIN"},
            "/api/license/activate": {"ADMIN"},
            "/api/license/deactivate": {"ADMIN"},
            "/api/account/credentials": {"ADMIN"},
            "/api/users/change-pin": {"ADMIN"},
        }
        roles = {"ADMIN"} if is_void_path or is_deactivate_path else role_rules.get(path)
        session = self._authorize(
            roles, allow_pin_change=path == "/api/users/change-pin"
        )
        if not session:
            self._discard_request_body()
            self.close_connection = True
            return
        try:
            if path == "/api/products/import-csv":
                contents = self._read_body()
                if contents is None:
                    return
                self._json(200, import_products_csv(contents))
                return
            if path == "/api/backup/restore":
                contents = self._read_body()
                if contents is None:
                    return
                filename = urllib.parse.unquote(self.headers.get("X-File-Name", ""))
                restore_database(contents, filename)
                self._json(200, {"message": "تمت الاستعادة. أُنشئت نسخة أمان قبل الاستعادة."})
                return
            data = self._request_json()
            if data is None:
                return
            if path == "/api/receive":
                res = receive_to_warehouse(data["barcode"], data["packs"], data.get("expiry_date"))
                self._json(200, res)
            elif path == "/api/transfer":
                if "quantity" in data:
                    quantity = data["quantity"]
                    unit_type = data.get("unit_type", "unit")
                else:
                    quantity = data.get("packs", 0)
                    unit_type = "pack"
                res = transfer_to_floor(data["barcode"], quantity, unit_type)
                self._json(200, res)
            elif path == "/api/sale":
                res = process_sale(
                    data.get("items", []),
                    data.get("payment_type", "cash"),
                    session["user_id"],
                )
                if session["role"] == "CASHIER":
                    res.pop("profit", None)
                self._json(200, res)
            elif is_void_path:
                sale_id = urllib.parse.unquote(path.split("/")[3])
                res = void_sale(sale_id)
                self._json(200, res)
            elif path == "/api/purchase-orders":
                res = create_purchase_order(
                    data.get("product_id"),
                    data.get("packs_ordered", 0),
                    data.get("supplier_name"),
                    data.get("notes"),
                    data.get("item_name"),
                    data.get("barcode"),
                    data.get("cost_price"),
                    data.get("sell_price"),
                    data.get("base_unit", "قطعة"),
                    data.get("pack_unit", "كرتونة"),
                    data.get("units_per_pack", 1),
                )
                self._json(200, res)
            elif path == "/api/purchase-orders/receive":
                res = receive_purchase_order(
                    data.get("order_id", ""),
                    data.get("expiry_date"),
                    data.get("barcode"),
                )
                self._json(200, res)
            elif path == "/api/workers":
                res = add_worker(data.get("name", ""), data.get("monthly_salary", 0))
                self._json(200, res)
            elif path == "/api/worker-payments":
                res = record_worker_payment(
                    data.get("worker_id", ""),
                    data.get("amount", 0),
                    data.get("note", ""),
                )
                self._json(200, res)
            elif path == "/api/settings":
                self._json(200, update_store_settings(
                    data.get("store_name"),
                    data.get("vat_percent"),
                    data.get("receipt_width"),
                    data.get("language"),
                    data.get("currency_code"),
                ))
            elif path == "/api/setup/complete":
                self._json(200, complete_setup(
                    session["user_id"],
                    data.get("store_name"),
                    data.get("language"),
                    data.get("currency_code"),
                    data.get("vat_percent"),
                    data.get("username"),
                    data.get("pin"),
                ))
            elif path == "/api/demo/load":
                self._json(200, load_demo_data())
            elif path == "/api/license/activate":
                self._json(
                    200,
                    LicenseManager().activate_license(data.get("license_key", "")),
                )
            elif path == "/api/license/deactivate":
                self._json(200, LicenseManager().deactivate_license())
            elif path == "/api/account/credentials":
                self._json(200, update_admin_credentials(
                    session["user_id"],
                    data.get("username"),
                    data.get("pin"),
                    self.headers.get("X-Session-Token", ""),
                ))
            elif path == "/api/users/change-pin":
                result = update_admin_credentials(
                    session["user_id"],
                    data.get("username"),
                    data.get("pin"),
                    self.headers.get("X-Session-Token", ""),
                )
                self._json(200, {**result, "must_change_pin": False})
            elif path == "/api/users":
                self._json(201, create_managed_user(
                    data.get("username", ""),
                    data.get("pin", ""),
                    data.get("role", ""),
                ))
            elif is_deactivate_path:
                user_id = urllib.parse.unquote(path.split("/")[3])
                self._json(200, deactivate_user(user_id))
            else:
                self._json(404, {"error": "المسار غير موجود"})
        except Exception as exc:
            self._handle_error(exc)


def create_server(host: str, port: int) -> tuple[ThreadingHTTPServer, bool]:
    tls_context = create_tls_context()
    server = ThreadingHTTPServer((host, port), Handler)
    if tls_context is None:
        return server, False
    try:
        server.socket = tls_context.wrap_socket(server.socket, server_side=True)
    except (OSError, ssl.SSLError):
        server.server_close()
        raise ValueError("Could not initialize the HTTPS server.") from None
    return server, True


def get_local_ip() -> str:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except OSError:
        return "127.0.0.1"


if __name__ == "__main__":
    try:
        server, tls_enabled = create_server("0.0.0.0", PORT)
    except ValueError as exc:
        print(f"TLS configuration error: {exc}", file=sys.stderr)
        raise SystemExit(1) from None

    init_db()

    scheme = "https" if tls_enabled else "http"
    local_ip = get_local_ip()
    print("==========================================")
    print(f"Supermarket: {scheme}://127.0.0.1:{PORT}")
    print(f"Worker mobile (same Wi-Fi): {scheme}://{local_ip}:{PORT}")
    print("Login username: admin")
    print("Set SUPERMARKET_ADMIN_PIN before first run, or use the first-run PIN printed above.", flush=True)
    print("==========================================")
    if os.environ.get("SUPERMARKET_OPEN_BROWSER", "1").strip().lower() not in {
        "0", "false", "no",
    }:
        webbrowser.open(f"{scheme}://127.0.0.1:{PORT}")
    server.serve_forever()