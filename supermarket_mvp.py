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
import hmac
import ipaddress
import json
import math
import os
import re
import secrets
import socket
import sqlite3
from collections.abc import Generator
import urllib.parse
import uuid
import webbrowser

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "supermarket.db")
PORT = 8000
SESSION_TOKEN = ""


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
              total_cost REAL NOT NULL,
              created_at TEXT NOT NULL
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
              product_id TEXT NOT NULL REFERENCES products(id),
              packs_ordered INTEGER NOT NULL,
              supplier_name TEXT,
              notes TEXT,
              status TEXT NOT NULL DEFAULT 'PENDING',
              created_at TEXT NOT NULL,
              received_at TEXT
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
            """
        )

        sales_columns = {row["name"] for row in conn.execute("PRAGMA table_info(sales)")}
        if "payment_type" not in sales_columns:
            conn.execute("ALTER TABLE sales ADD COLUMN payment_type TEXT NOT NULL DEFAULT 'cash'")

        count = conn.execute("SELECT COUNT(*) FROM products").fetchone()[0]
        if count == 0:
            seed_demo_data(conn)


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


def receive_to_warehouse(barcode: str, packs: int, expiry_date: str | None) -> dict:
    if packs <= 0:
        raise ValueError("عدد الكراتين يجب أن يكون أكبر من صفر")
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
    product_id: str,
    packs_ordered: int,
    supplier_name: str | None = None,
    notes: str | None = None,
) -> dict:
    clean_product_id = str(product_id or "").strip()
    if not clean_product_id:
        raise ValueError("اختر الصنف المطلوب")
    if packs_ordered <= 0:
        raise ValueError("عدد الكراتين يجب أن يكون أكبر من صفر")

    clean_supplier = str(supplier_name or "").strip() or None
    clean_notes = str(notes or "").strip() or None
    order_id = str(uuid.uuid4())
    now_iso = datetime.now().isoformat(timespec="seconds")
    with get_conn() as conn:
        product = conn.execute(
            "SELECT id, name FROM products WHERE id = ?",
            (clean_product_id,),
        ).fetchone()
        if not product:
            raise ValueError("الصنف غير مسجل")
        conn.execute(
            """
            INSERT INTO purchase_orders (
                id, product_id, packs_ordered, supplier_name, notes, status, created_at
            ) VALUES (?, ?, ?, ?, ?, 'PENDING', ?)
            """,
            (order_id, clean_product_id, packs_ordered, clean_supplier, clean_notes, now_iso),
        )
    return {"order_id": order_id, "message": f"تم إنشاء طلبية {product['name']} وهي قيد الانتظار"}


def receive_purchase_order(order_id: str, expiry_date: str | None = None) -> dict:
    clean_order_id = str(order_id or "").strip()
    if not clean_order_id:
        raise ValueError("الطلبية غير محددة")
    clean_expiry = validate_expiry_date(expiry_date)

    now_iso = datetime.now().isoformat(timespec="seconds")
    with get_conn() as conn:
        order = conn.execute(
            """
            SELECT po.*, p.name AS product_name, p.units_per_pack,
                   p.base_unit, p.pack_unit
            FROM purchase_orders po
            JOIN products p ON p.id = po.product_id
            WHERE po.id = ?
            """,
            (clean_order_id,),
        ).fetchone()
        if not order:
            raise ValueError("الطلبية غير موجودة")
        if order["status"] != "PENDING":
            raise ValueError("تم استلام هذه الطلبية بالفعل")
        if order["units_per_pack"] <= 0:
            raise ValueError("عدد الوحدات في الكرتونة غير صحيح")

        quantity = order["packs_ordered"] * order["units_per_pack"]
        updated = conn.execute(
            """
            UPDATE purchase_orders
            SET status = 'RECEIVED', received_at = ?
            WHERE id = ? AND status = 'PENDING'
            """,
            (now_iso, clean_order_id),
        )
        if updated.rowcount != 1:
            raise ValueError("تم استلام هذه الطلبية بالفعل")

        batch_id = str(uuid.uuid4())
        conn.execute(
            """
            INSERT INTO batches (id, product_id, expiry_date, wh_qty, floor_qty, received_at)
            VALUES (?, ?, ?, ?, 0, ?)
            """,
            (batch_id, order["product_id"], clean_expiry, quantity, now_iso),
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
                order["product_id"],
                quantity,
                f"استلام طلبية {order['packs_ordered']} {order['pack_unit']}",
                now_iso,
            ),
        )

    return {
        "message": f"تم استلام {order['packs_ordered']} {order['pack_unit']} ({quantity} {order['base_unit']}) من ({order['product_name']})",
        "quantity": quantity,
    }


def transfer_to_floor(barcode: str, quantity: int, unit_type: str = "pack") -> dict:
    if quantity <= 0:
        raise ValueError("الكمية يجب أن تكون أكبر من صفر")
    if unit_type not in {"unit", "pack"}:
        raise ValueError("نوع الوحدة غير صحيح")
    now_iso = datetime.now().isoformat(timespec="seconds")
    with get_conn() as conn:
        prod = conn.execute("SELECT * FROM products WHERE barcode = ?", (barcode.strip(),)).fetchone()
        if not prod:
            raise ValueError(f"الباركود {barcode} غير مسجل")

        qty_needed = quantity * prod["units_per_pack"] if unit_type == "pack" else quantity
        # سحب من المخزن الخلفي بنظام FEFO (الأقرب انتهاءً أولاً)
        batches = conn.execute(
            """
            SELECT * FROM batches
            WHERE product_id = ? AND wh_qty > 0
            ORDER BY CASE WHEN expiry_date IS NULL THEN 1 ELSE 0 END, expiry_date ASC
            """,
            (prod["id"],),
        ).fetchall()

        total_wh = sum(b["wh_qty"] for b in batches)
        if total_wh < qty_needed:
            raise ValueError(f"الرصيد في المخزن الخلفي ({total_wh}) غير كافٍ لتحويل ({qty_needed})")

        remaining = qty_needed
        for b in batches:
            if remaining <= 0:
                break
            take = min(b["wh_qty"], remaining)
            conn.execute(
                "UPDATE batches SET wh_qty = wh_qty - ?, floor_qty = floor_qty + ? WHERE id = ?",
                (take, take, b["id"]),
            )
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


def process_sale(items: list[dict], payment_type: str = "cash") -> dict:
    if not items:
        raise ValueError("الفاتورة فارغة")
    if payment_type not in {"cash", "credit"}:
        raise ValueError("طريقة الدفع غير صحيحة")
    validated_items = []
    total_sold = 0
    for item in items:
        try:
            qty = int(item["qty"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("كمية الصنف غير صحيحة") from exc
        if qty <= 0:
            raise ValueError("كمية كل صنف يجب أن تكون أكبر من صفر")
        validated_items.append((item, qty))
        total_sold += qty
    if total_sold <= 0:
        raise ValueError("لا يمكن تسجيل فاتورة بدون أصناف بكمية أكبر من صفر")

    now_iso = datetime.now().isoformat(timespec="seconds")
    cutoff_block = (date.today() + timedelta(days=1)).isoformat()
    sale_id = str(uuid.uuid4())
    total_amount = 0.0
    total_cost = 0.0
    warnings = []

    with get_conn() as conn:
        conn.execute(
            "INSERT INTO sales (id, total_amount, total_cost, payment_type, created_at) VALUES (?, 0, 0, ?, ?)",
            (sale_id, payment_type, now_iso),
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

            if not valid_batches:
                raise ValueError(f"الصنف ({prod['name']}) محظور بيعه لانتهاء أو قرب انتهاء صلاحيته خلال 24 ساعة")

            remaining = qty
            for b in valid_batches:
                if remaining <= 0:
                    break
                if b["floor_qty"] <= 0:
                    continue
                take = min(b["floor_qty"], remaining)
                conn.execute("UPDATE batches SET floor_qty = floor_qty - ? WHERE id = ?", (take, b["id"]))
                conn.execute(
                    "INSERT INTO inventory_ledger (id, batch_id, product_id, location, move_type, qty_delta, note, created_at) VALUES (?, ?, ?, 'FLOOR_DISPLAY', 'SALE_OUT', ?, 'بيع كاشير', ?)",
                    (str(uuid.uuid4()), b["id"], prod["id"], -take, now_iso),
                )
                conn.execute(
                    "INSERT INTO sale_items (id, sale_id, product_id, batch_id, qty, unit_price, unit_cost) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (str(uuid.uuid4()), sale_id, prod["id"], b["id"], take, prod["sell_price"], prod["cost_price"]),
                )
                total_amount += take * prod["sell_price"]
                total_cost += take * prod["cost_price"]
                remaining -= take

            # إذا بقي جزء لم يُغطَّ برصيد الصالة: لا نوقف الكاشير، نسجل رصيد صالة سالب مؤقت وننبه المدير
            if remaining > 0:
                target_batch = valid_batches[0]
                conn.execute("UPDATE batches SET floor_qty = floor_qty - ? WHERE id = ?", (remaining, target_batch["id"]))
                conn.execute(
                    "INSERT INTO inventory_ledger (id, batch_id, product_id, location, move_type, qty_delta, note, created_at) VALUES (?, ?, ?, 'FLOOR_DISPLAY', 'SALE_OUT', ?, 'بيع برصيد صالة سالب مؤقت', ?)",
                    (str(uuid.uuid4()), target_batch["id"], prod["id"], -remaining, now_iso),
                )
                conn.execute(
                    "INSERT INTO sale_items (id, sale_id, product_id, batch_id, qty, unit_price, unit_cost) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (str(uuid.uuid4()), sale_id, prod["id"], target_batch["id"], remaining, prod["sell_price"], prod["cost_price"]),
                )
                total_amount += remaining * prod["sell_price"]
                total_cost += remaining * prod["cost_price"]
                warnings.append(f"تنبيه: ({prod['name']}) تم بيعه برصيد صالة سالب — يرجى تسجيل التحويل من المخزن.")

        conn.execute(
            "UPDATE sales SET total_amount = ?, total_cost = ? WHERE id = ?",
            (round(total_amount, 2), round(total_cost, 2), sale_id),
        )

    return {
        "sale_id": sale_id,
        "total_amount": round(total_amount, 2),
        "profit": round(total_amount - total_cost, 2),
        "warnings": warnings,
    }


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
            """
        ).fetchone()

        top_products = conn.execute(
            """
            SELECT p.name,
                   COALESCE(SUM(si.qty), 0) AS sold_qty,
                   COALESCE(SUM(si.qty * (si.unit_price - si.unit_cost)), 0) AS net_profit
            FROM products p
            LEFT JOIN sale_items si ON si.product_id = p.id
            GROUP BY p.id
            ORDER BY net_profit DESC, sold_qty DESC
            """
        ).fetchall()

        purchase_orders = conn.execute(
            """
            SELECT po.*, p.name AS product_name, p.barcode, p.pack_unit, p.units_per_pack
            FROM purchase_orders po
            JOIN products p ON p.id = po.product_id
            ORDER BY CASE WHEN po.status = 'PENDING' THEN 0 ELSE 1 END, po.created_at DESC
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

    shortages = []
    prod_list = []
    for p in products:
        item = dict(p)
        item["wh_cartons"] = item["wh_total"] // item["units_per_pack"]
        item["wh_loose"] = item["wh_total"] % item["units_per_pack"]
        prod_list.append(item)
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


HTML_PAGE = """<!DOCTYPE html>
<html lang="ar" dir="rtl">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>نظام السوبر ماركت ثنائي النطاق — MVP</title>
  <style>
    :root { --p:#0f766e; --bg:#f8fafc; --card:#ffffff; --txt:#0f172a; --mut:#475569; --brd:#cbd5e1; --red:#b91c1c; --org:#c2410c; --yel:#a16207; }
    * { box-sizing: border-box; font-family: 'Segoe UI', Tahoma, Arial, sans-serif; }
    body { margin:0; background:var(--bg); color:var(--txt); padding:16px; }
    .wrap { max-width:1050px; margin:0 auto; }
    header { display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:12px; margin-bottom:16px; }
    h1 { font-size:22px; margin:0; color:var(--p); }
    .tabs { display:flex; gap:8px; flex-wrap:wrap; }
    .tab-btn { padding:10px 18px; border:1px solid var(--brd); background:var(--card); border-radius:8px; cursor:pointer; font-weight:700; font-size:14px; }
    .tab-btn.active { background:var(--p); color:#fff; border-color:var(--p); }
    .panel { display:none; background:var(--card); border:1px solid var(--brd); border-radius:10px; padding:18px; }
    .panel.active { display:block; }
    .grid2 { display:grid; grid-template-columns:repeat(auto-fit, minmax(280px, 1fr)); gap:16px; }
    .box { border:1px solid var(--brd); border-radius:8px; padding:14px; background:#fff; }
    label { display:block; font-size:13px; font-weight:700; margin:8px 0 4px; color:var(--mut); }
    input, select { width:100%; padding:10px; border:1px solid var(--brd); border-radius:6px; font-size:15px; }
    button.btn { margin-top:12px; width:100%; padding:11px; border:none; border-radius:6px; background:var(--p); color:#fff; font-size:15px; font-weight:700; cursor:pointer; }
    button.btn:hover { opacity:0.92; }
    table { width:100%; border-collapse:collapse; margin-top:10px; font-size:14px; }
    th, td { padding:9px; border-bottom:1px solid var(--brd); text-align:right; }
    th { background:#f1f5f9; color:var(--txt); }
    .kpi-row { display:grid; grid-template-columns:repeat(auto-fit, minmax(170px, 1fr)); gap:12px; margin-bottom:16px; }
    .kpi { border:1px solid var(--brd); border-radius:8px; padding:12px; background:#f8fafc; }
    .kpi .val { font-size:22px; font-weight:800; color:var(--p); }
    .alert { padding:10px 12px; border-radius:6px; margin-top:10px; font-weight:600; font-size:14px; }
    .ok { background:#ecfdf5; color:#065f46; border:1px solid #a7f3d0; }
    .err { background:#fef2f2; color:var(--red); border:1px solid #fecaca; }
    .badge-red { color:var(--red); font-weight:700; }
    .badge-org { color:var(--org); font-weight:700; }
    .badge-yel { color:var(--yel); font-weight:700; }
    .badge-pending { color:var(--yel); font-weight:700; }
    .badge-received { color:#065f46; font-weight:700; }
    .product-results { display:grid; gap:6px; margin-top:8px; }
    .product-match { padding:9px; border:1px solid var(--brd); border-radius:6px; background:#fff; text-align:right; cursor:pointer; }
    .product-match:hover { background:#f1f5f9; }
    .pairing { display:flex; flex-wrap:wrap; gap:8px; align-items:end; margin-bottom:16px; }
    .pairing input { max-width:320px; }
    .pairing .btn { width:auto; margin:0; }
    .pairing[hidden] { display:none; }
  </style>
</head>
<body>
<div class="wrap">
  <header>
    <h1>نظام السوبر ماركت ثنائي النطاق (Offline-First MVP)</h1>
    <div class="tabs">
      <button class="tab-btn active" onclick="showTab('pos', this)">1. شاشة الكاشير</button>
      <button class="tab-btn" onclick="showTab('worker', this)">2. موبايل العامل (المخزن والصالة)</button>
      <button class="tab-btn" onclick="showTab('manager', this)">3. لوحة المدير والصلاحية</button>
      <button class="tab-btn" onclick="showTab('workers', this)">4. حساب العمال</button>
      <button class="tab-btn" onclick="showTab('orders', this)">5. الطلبيات</button>
    </div>
  </header>
  <div id="pairing-box" class="box pairing" hidden>
    <div>
      <label for="pairing-token">رمز الربط من نافذة تشغيل الخادم</label>
      <input id="pairing-token" type="password" autocomplete="off" placeholder="أدخل رمز الربط للسماح بالتعديلات" />
    </div>
    <button class="btn" type="button" onclick="saveSessionToken()">حفظ الرمز على هذا الجهاز</button>
    <span id="pairing-msg">التصفح متاح؛ يلزم الرمز لإجراء أي تعديل.</span>
  </div>

  <!-- 1. POS -->
  <section id="pos" class="panel active">
    <div class="grid2">
      <div class="box">
        <h3>البحث عن صنف للبيع</h3>
        <label>اسم الصنف أو الباركود (جرب: 6221002 أو مكرونة)</label>
        <input id="pos-search" placeholder="اكتب اسم الصنف أو امسح الباركود..." oninput="renderProductMatches()" onkeydown="if(event.key==='Enter') addToCart()" />
        <div id="product-results" class="product-results"></div>
        <label>الكمية</label>
        <input id="pos-qty" type="number" value="1" min="1" />
        <button class="btn" onclick="addToCart()">إضافة للفاتورة</button>
        <div id="pos-msg"></div>
      </div>
      <div class="box">
        <h3>الفاتورة الحالية</h3>
        <table>
          <thead><tr><th>الصنف</th><th>الكمية</th><th>السعر</th><th>الإجمالي</th></tr></thead>
          <tbody id="cart-body"></tbody>
        </table>
        <p style="font-size:18px; font-weight:800; margin-top:12px;">الإجمالي: <span id="cart-total">0</span> جنيه</p>
        <label for="payment-type">طريقة الدفع</label>
        <select id="payment-type">
          <option value="cash">دفع فوري</option>
          <option value="credit">آجل</option>
        </select>
        <button class="btn" style="background:#1d4ed8" onclick="checkout()">إتمام البيع وخصم من الصالة</button>
      </div>
    </div>
  </section>

  <!-- 2. Worker -->
  <section id="worker" class="panel">
    <div class="grid2">
      <div class="box">
        <h3>أ) استلام طلبية جديدة للمخزن الخلفي</h3>
        <label>الباركود</label>
        <input id="rcv-barcode" placeholder="مثال: 6221001" />
        <label>عدد الكراتين</label>
        <input id="rcv-packs" type="number" value="1" min="1" />
        <label>تاريخ انتهاء الصلاحية</label>
        <input id="rcv-exp" type="date" />
        <button class="btn" onclick="receiveStock()">تسجيل في المخزن الخلفي</button>
        <div id="rcv-msg"></div>
      </div>
      <div class="box">
        <h3>ب) سحب وحدة أو كرتونة لصالة العرض</h3>
        <label for="trn-search">ابحث باسم المنتج أو امسح الباركود</label>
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
        <button id="trn-submit" class="btn" style="background:#0369a1" onclick="transferStock()" disabled>تحويل لصالة العرض</button>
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
    <div class="kpi-row">
      <div class="kpi"><div>عدد الفواتير</div><div class="val" id="kpi-cnt">0</div></div>
      <div class="kpi"><div>إجمالي المبيعات</div><div class="val" id="kpi-rev">0 ج</div></div>
      <div class="kpi"><div>مبيعات دفع فوري</div><div class="val" id="kpi-cash">0 ج</div></div>
      <div class="kpi"><div>مبيعات آجل</div><div class="val" id="kpi-credit">0 ج</div></div>
      <div class="kpi"><div>صافي الربح الفعلي</div><div class="val" id="kpi-prf">0 ج</div></div>
    </div>

    <div class="grid2">
      <div class="box">
        <h3>رادار الصلاحية المتدرج (FEFO)</h3>
        <table>
          <thead><tr><th>المستوى</th><th>الصنف</th><th>متبقي</th><th>الكمية (مخزن/صالة)</th></tr></thead>
          <tbody id="exp-body"></tbody>
        </table>
      </div>
      <div class="box">
        <h3>النواقص المطلوبة يومياً</h3>
        <table>
          <thead><tr><th>الصنف</th><th>الصالة</th><th>المخزن</th><th>القرار المطلوب</th></tr></thead>
          <tbody id="short-body"></tbody>
        </table>
      </div>
    </div>

    <div class="box" style="margin-top:16px;">
      <h3>الأرصدة الحالية (المخزن الخلفي مقابل صالة العرض)</h3>
      <table>
        <thead><tr><th>الباركود</th><th>الصنف</th><th>سعر البيع</th><th>في المخزن (كراتين + وحدات)</th><th>في الصالة (وحدات)</th></tr></thead>
        <tbody id="inv-body"></tbody>
      </table>
    </div>
    <div class="box" style="margin-top:16px;">
      <h3>تقرير الأرباح حسب الصنف</h3>
      <table>
        <thead><tr><th>الصنف</th><th>الكمية المباعة</th><th>صافي الربح</th></tr></thead>
        <tbody id="profit-body"></tbody>
      </table>
    </div>
    <div class="box" style="margin-top:16px;">
      <h3>حسابات العمال — رصيد شهر <span id="manager-payroll-period"></span></h3>
      <table>
        <thead><tr><th>العامل</th><th>الراتب الشهري</th><th>المصروف هذا الشهر</th><th>المتبقي</th></tr></thead>
        <tbody id="manager-workers-body"></tbody>
      </table>
      <h3 style="margin-top:20px;">سجل المبالغ المصروفة للعمال</h3>
      <table>
        <thead><tr><th>التاريخ</th><th>العامل</th><th>المبلغ</th><th>ملاحظة</th></tr></thead>
        <tbody id="manager-worker-payments-body"></tbody>
      </table>
    </div>
  </section>

  <!-- 4. Worker Accounts -->
  <section id="workers" class="panel">
    <div class="grid2">
      <div class="box">
        <h3>إضافة عامل</h3>
        <label for="worker-name">اسم العامل</label>
        <input id="worker-name" maxlength="100" placeholder="مثال: أحمد" />
        <label for="worker-salary">الراتب الشهري</label>
        <input id="worker-salary" type="number" min="0.01" step="0.01" placeholder="مثال: 4000" />
        <button class="btn" onclick="addWorker()">تسجيل العامل</button>
        <div id="worker-add-msg"></div>
      </div>
      <div class="box">
        <h3>صرف مبلغ للعامل</h3>
        <label for="worker-payment-id">العامل</label>
        <select id="worker-payment-id"></select>
        <label for="worker-payment-amount">المبلغ</label>
        <input id="worker-payment-amount" type="number" min="0.01" step="0.01" placeholder="المبلغ المصروف" />
        <label for="worker-payment-note">ملاحظة (اختياري)</label>
        <input id="worker-payment-note" maxlength="200" placeholder="سبب أو تفاصيل الصرف" />
        <button class="btn" onclick="recordWorkerPayment()">تسجيل الصرف</button>
        <div id="worker-payment-msg"></div>
      </div>
    </div>
    <div class="box" style="margin-top:16px;">
      <p>يُحسب المتبقي من الراتب للشهر الحالي، ويُحفظ سجل الصرف السابق للمدير.</p>
    </div>
  </section>

  <!-- 5. Purchase Orders -->
  <section id="orders" class="panel">
    <div class="box">
      <h3>إنشاء طلبية جديدة</h3>
      <label for="po-product-search">ابحث عن الصنف بالاسم أو الباركود</label>
      <input id="po-product-search" placeholder="اكتب اسم المنتج أو الباركود..." oninput="renderPurchaseProductMatches()" onkeydown="if(event.key==='Enter') selectPurchaseProductByQuery()" />
      <div id="po-product-results" class="product-results"></div>
      <div id="po-selected-product" class="alert ok" hidden></div>
      <label for="po-packs">عدد الكراتين المطلوبة</label>
      <input id="po-packs" type="number" value="1" min="1" step="1" />
      <label for="po-supplier">اسم المورد (اختياري)</label>
      <input id="po-supplier" />
      <label for="po-notes">ملاحظات (اختياري)</label>
      <input id="po-notes" />
      <button class="btn" onclick="createPurchaseOrder()">إنشاء الطلبية</button>
      <div id="po-msg"></div>
    </div>
    <div class="box" style="margin-top:16px;">
      <h3>سجل الطلبيات</h3>
      <table>
        <thead><tr><th>الصنف</th><th>الباركود</th><th>الكراتين</th><th>المورد</th><th>ملاحظات</th><th>الحالة</th><th>وقت الطلب</th><th>وقت الاستلام</th></tr></thead>
        <tbody id="purchase-orders-body"></tbody>
      </table>
    </div>
  </section>
</div>

<script>
const BOOTSTRAP_TOKEN = __LOCAL_SESSION_TOKEN__;
let sessionToken = BOOTSTRAP_TOKEN || localStorage.getItem('supermarketSessionToken') || '';
let state = { products: [], purchase_orders: [], workers: [], worker_payments: [] };
let cart = [];
let selectedPurchaseProduct = null;

function showTab(id, btn) {
  document.querySelectorAll('.panel').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
  document.getElementById(id).classList.add('active');
  btn.classList.add('active');
  loadDashboard();
}

async function api(url, method='GET', body=null) {
  const opts = { method, headers: { 'Content-Type': 'application/json' } };
  if (method !== 'GET' && sessionToken) opts.headers['X-Session-Token'] = sessionToken;
  if (body) opts.body = JSON.stringify(body);
  const res = await fetch(url, opts);
  const data = await res.json();
  if (res.status === 401) document.getElementById('pairing-box').hidden = false;
  if (!res.ok) throw new Error(data.error || 'حدث خطأ');
  return data;
}

function saveSessionToken() {
  const enteredToken = document.getElementById('pairing-token').value.trim();
  if (!enteredToken) {
    document.getElementById('pairing-msg').textContent = 'أدخل رمز الربط أولاً.';
    return;
  }
  sessionToken = enteredToken;
  localStorage.setItem('supermarketSessionToken', enteredToken);
  document.getElementById('pairing-token').value = '';
  document.getElementById('pairing-msg').textContent = 'تم حفظ الرمز على هذا الجهاز.';
}

async function loadDashboard() {
  state = await api('/api/dashboard');
  document.getElementById('kpi-cnt').textContent = state.sales.count;
  document.getElementById('kpi-rev').textContent = state.sales.revenue + ' ج';
  document.getElementById('kpi-cash').textContent = state.sales.cash_revenue + ' ج';
  document.getElementById('kpi-credit').textContent = state.sales.credit_revenue + ' ج';
  document.getElementById('kpi-prf').textContent = state.sales.profit + ' ج';

  const expRows = [];
  state.expiry_alerts.red.forEach(e => expRows.push(`<tr><td class="badge-red">أحمر (حظر بيع)</td><td>${e.product_name}</td><td>${e.days_left} يوم</td><td>${formatWarehouseStock(e, e.wh_qty)} / ${e.floor_qty} ${e.base_unit}</td></tr>`));
  state.expiry_alerts.orange.forEach(e => expRows.push(`<tr><td class="badge-org">برتقالي (خصم)</td><td>${e.product_name}</td><td>${e.days_left} أيام</td><td>${formatWarehouseStock(e, e.wh_qty)} / ${e.floor_qty} ${e.base_unit}</td></tr>`));
  state.expiry_alerts.yellow.forEach(e => expRows.push(`<tr><td class="badge-yel">أصفر (تنبيه مبكر)</td><td>${e.product_name}</td><td>${e.days_left} يوم</td><td>${formatWarehouseStock(e, e.wh_qty)} / ${e.floor_qty} ${e.base_unit}</td></tr>`));
  document.getElementById('exp-body').innerHTML = expRows.join('') || '<tr><td colspan="4">لا توجد تنبيهات حالياً</td></tr>';

  document.getElementById('short-body').innerHTML = state.shortages.map(s =>
    `<tr><td>${s.name}</td><td>${s.floor_total}</td><td>${s.wh_total}</td><td><b>${s.action}</b></td></tr>`
  ).join('') || '<tr><td colspan="4">كل الأرصدة آمنة</td></tr>';

  document.getElementById('inv-body').innerHTML = state.products.map(p =>
    `<tr><td>${p.barcode}</td><td>${p.name}</td><td>${p.sell_price} ج</td><td>${formatWarehouseStock(p)}</td><td>${p.floor_total} ${p.base_unit}</td></tr>`
  ).join('');
  renderTextTable('profit-body', state.top_products.map(product => [
    product.name,
    product.sold_qty,
    `${formatMoney(product.net_profit)} ج`
  ]), 'لا توجد مبيعات مسجلة', 3);
  renderWorkerAccounts();
  renderPurchaseOrders();
  renderPendingPurchaseOrders();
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
    `${formatMoney(worker.monthly_salary)} ج`,
    `${formatMoney(worker.paid_this_month)} ج`,
    `${formatMoney(worker.remaining_salary)} ج`
  ]), 'لا يوجد عمال مسجلون', 4);
  renderTextTable('manager-worker-payments-body', state.worker_payments.map(payment => [
    payment.created_at.replace('T', ' '),
    payment.worker_name,
    `${formatMoney(payment.amount)} ج`,
    payment.note || '—'
  ]), 'لا توجد مبالغ مصروفة مسجلة', 4);
}

function formatMoney(value) {
  return Number(value).toLocaleString('en-US', { maximumFractionDigits: 2 });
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
    addTextCell(row, order.barcode);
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
    button.addEventListener('click', () => confirmPurchaseOrder(order.id, expiryInput.value));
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
      button.textContent = `${product.name} (${product.barcode}) — ${product.sell_price} ج`;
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
  if (!selectedPurchaseProduct) {
    showOrderMessage('po-msg', 'ابحث عن الصنف واختره أولاً', false);
    return;
  }
  const packsOrdered = Number(document.getElementById('po-packs').value);
  if (!Number.isInteger(packsOrdered) || packsOrdered <= 0) {
    showOrderMessage('po-msg', 'عدد الكراتين يجب أن يكون أكبر من صفر', false);
    return;
  }

  let result;
  try {
    result = await api('/api/purchase-orders', 'POST', {
      product_id: selectedPurchaseProduct.id,
      packs_ordered: packsOrdered,
      supplier_name: document.getElementById('po-supplier').value,
      notes: document.getElementById('po-notes').value
    });
  } catch (error) {
    showOrderMessage('po-msg', error.message, false);
    return;
  }

  document.getElementById('po-product-search').value = '';
  document.getElementById('po-packs').value = '1';
  document.getElementById('po-supplier').value = '';
  document.getElementById('po-notes').value = '';
  document.getElementById('po-selected-product').hidden = true;
  selectedPurchaseProduct = null;
  showOrderMessage('po-msg', result.message, true);
  loadDashboard().catch(error =>
    showOrderMessage('po-msg', `تم إنشاء الطلبية لكن تعذر تحديث القوائم: ${error.message}`, false)
  );
}

async function confirmPurchaseOrder(orderId, expiryDate) {
  let result;
  try {
    result = await api('/api/purchase-orders/receive', 'POST', {
      order_id: orderId,
      expiry_date: expiryDate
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
    msg.innerHTML = query
      ? `<div class="alert err">${matches.length ? 'اختر الصنف من نتائج البحث أو أدخل الاسم كاملاً أو الباركود' : 'الصنف غير مسجل'}</div>`
      : '<div class="alert err">أدخل اسم الصنف أو الباركود</div>';
    renderProductMatches();
    return;
  }
  if (!Number.isInteger(qty) || qty <= 0) {
    msg.innerHTML = '<div class="alert err">أدخل كمية صحيحة أكبر من صفر</div>';
    return;
  }
  msg.innerHTML = '';
  const ex = cart.find(c => c.barcode === prod.barcode);
  if (ex) ex.qty += qty;
  else cart.push({ barcode: prod.barcode, name: prod.name, qty, price: prod.sell_price });
  document.getElementById('pos-search').value = '';
  document.getElementById('product-results').replaceChildren();
  renderCart();
}

function renderCart() {
  let tot = 0;
  document.getElementById('cart-body').innerHTML = cart.map(c => {
    const sub = c.qty * c.price; tot += sub;
    return `<tr><td>${c.name}</td><td>${c.qty}</td><td>${c.price}</td><td>${sub}</td></tr>`;
  }).join('');
  document.getElementById('cart-total').textContent = tot.toFixed(2);
}

async function checkout() {
  const msg = document.getElementById('pos-msg');
  try {
    const r = await api('/api/sale', 'POST', {
      items: cart,
      payment_type: document.getElementById('payment-type').value
    });
    cart = []; renderCart();
    let warnHtml = (r.warnings || []).map(w => `<div class="alert err">${w}</div>`).join('');
    msg.innerHTML = `<div class="alert ok">تم البيع بنجاح — الإجمالي ${r.total_amount} ج (الربح: ${r.profit} ج)</div>` + warnHtml;
    loadDashboard();
  } catch (e) { msg.innerHTML = `<div class="alert err">${e.message}</div>`; }
}

async function receiveStock() {
  const msg = document.getElementById('rcv-msg');
  try {
    const r = await api('/api/receive', 'POST', {
      barcode: document.getElementById('rcv-barcode').value,
      packs: parseInt(document.getElementById('rcv-packs').value, 10),
      expiry_date: document.getElementById('rcv-exp').value
    });
    msg.innerHTML = `<div class="alert ok">${r.message}</div>`;
    loadDashboard();
  } catch (e) { msg.innerHTML = `<div class="alert err">${e.message}</div>`; }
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

loadDashboard();
document.getElementById('pairing-box').hidden = Boolean(sessionToken);
</script>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):
    def _send(self, code: int, body: bytes, content_type: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _json(self, code: int, payload: dict) -> None:
        self._send(code, json.dumps(payload, ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8")

    def do_GET(self) -> None:
        path = urllib.parse.urlparse(self.path).path
        if path == "/":
            try:
                is_local_client = ipaddress.ip_address(self.client_address[0]).is_loopback
            except ValueError:
                is_local_client = False
            bootstrap_token = SESSION_TOKEN if is_local_client else ""
            html = HTML_PAGE.replace("__LOCAL_SESSION_TOKEN__", json.dumps(bootstrap_token))
            self._send(200, html.encode("utf-8"), "text/html; charset=utf-8")
        elif path == "/api/dashboard":
            self._json(200, get_dashboard_data())
        else:
            self._json(404, {"error": "Not found"})

    def do_POST(self) -> None:
        path = urllib.parse.urlparse(self.path).path
        mutating_paths = {
            "/api/receive",
            "/api/transfer",
            "/api/sale",
            "/api/purchase-orders",
            "/api/purchase-orders/receive",
            "/api/workers",
            "/api/worker-payments",
        }
        if path in mutating_paths:
            supplied_token = self.headers.get("X-Session-Token", "")
            if not SESSION_TOKEN or not hmac.compare_digest(supplied_token, SESSION_TOKEN):
                self._json(401, {"error": "رمز الربط مطلوب أو غير صحيح"})
                return

        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
        try:
            data = json.loads(raw)
            if path == "/api/receive":
                res = receive_to_warehouse(data["barcode"], int(data["packs"]), data.get("expiry_date"))
                self._json(200, res)
            elif path == "/api/transfer":
                if "quantity" in data:
                    quantity = int(data["quantity"])
                    unit_type = data.get("unit_type", "unit")
                else:
                    quantity = int(data.get("packs", 0))
                    unit_type = "pack"
                res = transfer_to_floor(data["barcode"], quantity, unit_type)
                self._json(200, res)
            elif path == "/api/sale":
                res = process_sale(data.get("items", []), data.get("payment_type", "cash"))
                self._json(200, res)
            elif path == "/api/purchase-orders":
                res = create_purchase_order(
                    data.get("product_id", ""),
                    int(data.get("packs_ordered", 0)),
                    data.get("supplier_name"),
                    data.get("notes"),
                )
                self._json(200, res)
            elif path == "/api/purchase-orders/receive":
                res = receive_purchase_order(data.get("order_id", ""), data.get("expiry_date"))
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
            else:
                self._json(404, {"error": "Not found"})
        except Exception as exc:
            self._json(400, {"error": str(exc)})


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
    SESSION_TOKEN = secrets.token_urlsafe(32)
    init_db()
    local_ip = get_local_ip()
    print("==========================================")
    print(f"Cashier and manager: http://127.0.0.1:{PORT}")
    print(f"Worker mobile (same Wi-Fi): http://{local_ip}:{PORT}")
    print(f"Pairing token: {SESSION_TOKEN}", flush=True)
    print("==========================================")
    webbrowser.open(f"http://127.0.0.1:{PORT}")
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()