"""
نظام إدارة السوبر ماركت ثنائي النطاق (MVP) - Offline-First
يربط الكاشير بالمخزن الخلفي وصالة العرض مع رادار الصلاحية المتدرج (FEFO) وتحليل الأرباح.
يعتمد على مكتبات بايثون القياسية فقط (لا يحتاج تثبيت أي مكتبات خارجية).

طريقة التشغيل في VS Code / Visual Studio:
    python supermarket_mvp.py
ثم افتح المتصفح على: http://127.0.0.1:8000
"""

from datetime import date, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import socket
import sqlite3
import urllib.parse
import uuid
import webbrowser

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "supermarket.db")
PORT = 8000


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON;")
    conn.execute("PRAGMA journal_mode = WAL;")
    return conn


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
            """
        )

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


def receive_to_warehouse(barcode: str, packs: int, expiry_date: str | None) -> dict:
    if packs <= 0:
        raise ValueError("عدد الكراتين يجب أن يكون أكبر من صفر")
    now_iso = datetime.now().isoformat(timespec="seconds")
    with get_conn() as conn:
        prod = conn.execute("SELECT * FROM products WHERE barcode = ?", (barcode.strip(),)).fetchone()
        if not prod:
            raise ValueError(f"الباركود {barcode} غير مسجل في النظام")

        qty = packs * prod["units_per_pack"]
        batch_id = str(uuid.uuid4())
        exp = expiry_date.strip() if expiry_date else None
        conn.execute(
            "INSERT INTO batches (id, product_id, expiry_date, wh_qty, floor_qty, received_at) VALUES (?, ?, ?, ?, 0, ?)",
            (batch_id, prod["id"], exp, qty, now_iso),
        )
        conn.execute(
            """
            INSERT INTO inventory_ledger (id, batch_id, product_id, location, move_type, qty_delta, note, created_at)
            VALUES (?, ?, ?, 'WH_BACK', 'IN_PURCHASE', ?, ?, ?)
            """,
            (str(uuid.uuid4()), batch_id, prod["id"], qty, f"استلام {packs} {prod['pack_unit']}", now_iso),
        )
        return {"message": f"تم استلام {qty} {prod['base_unit']} من ({prod['name']}) في المخزن الخلفي"}


def transfer_to_floor(barcode: str, packs: int) -> dict:
    if packs <= 0:
        raise ValueError("الكمية يجب أن تكون أكبر من صفر")
    now_iso = datetime.now().isoformat(timespec="seconds")
    with get_conn() as conn:
        prod = conn.execute("SELECT * FROM products WHERE barcode = ?", (barcode.strip(),)).fetchone()
        if not prod:
            raise ValueError(f"الباركود {barcode} غير مسجل")

        qty_needed = packs * prod["units_per_pack"]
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

        return {"message": f"تم نقل {qty_needed} {prod['base_unit']} من ({prod['name']}) إلى صالة العرض"}


def process_sale(items: list[dict]) -> dict:
    if not items:
        raise ValueError("الفاتورة فارغة")
    now_iso = datetime.now().isoformat(timespec="seconds")
    cutoff_block = (date.today() + timedelta(days=1)).isoformat()
    sale_id = str(uuid.uuid4())
    total_amount = 0.0
    total_cost = 0.0
    warnings = []

    with get_conn() as conn:
        conn.execute(
            "INSERT INTO sales (id, total_amount, total_cost, created_at) VALUES (?, 0, 0, ?)",
            (sale_id, now_iso),
        )
        for item in items:
            barcode = str(item["barcode"]).strip()
            qty = int(item["qty"])
            if qty <= 0:
                continue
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
            SELECT b.*, p.name AS product_name, p.barcode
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
                   COALESCE(SUM(total_cost), 0) AS cost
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

    expiry_alerts = {"red": [], "orange": [], "yellow": []}
    for b in batches:
        exp_d = date.fromisoformat(b["expiry_date"])
        days_left = (exp_d - today).days
        entry = {
            "product_name": b["product_name"],
            "barcode": b["barcode"],
            "expiry_date": b["expiry_date"],
            "days_left": days_left,
            "wh_qty": b["wh_qty"],
            "floor_qty": b["floor_qty"],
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
    return {
        "products": prod_list,
        "shortages": shortages,
        "expiry_alerts": expiry_alerts,
        "sales": {"count": sales_summary["count"], "revenue": rev, "cost": cost, "profit": round(rev - cost, 2)},
        "top_products": [dict(r) for r in top_products],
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
    </div>
  </header>

  <!-- 1. POS -->
  <section id="pos" class="panel active">
    <div class="grid2">
      <div class="box">
        <h3>مسح الباركود للبيع السريع</h3>
        <label>باركود الصنف (جرب: 6221002 أو 6221004)</label>
        <input id="pos-barcode" placeholder="امسح الباركود واضغط Enter..." onkeydown="if(event.key==='Enter') addToCart()" />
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
        <h3>ب) سحب كرتونة من المخزن لصالة العرض</h3>
        <label>الباركود</label>
        <input id="trn-barcode" placeholder="مثال: 6221001" />
        <label>عدد الكراتين المحوّلة للرف</label>
        <input id="trn-packs" type="number" value="1" min="1" />
        <button class="btn" style="background:#0369a1" onclick="transferStock()">تحويل لصالة العرض فوراً</button>
        <div id="trn-msg"></div>
      </div>
    </div>
  </section>

  <!-- 3. Manager -->
  <section id="manager" class="panel">
    <div class="kpi-row">
      <div class="kpi"><div>عدد الفواتير</div><div class="val" id="kpi-cnt">0</div></div>
      <div class="kpi"><div>إجمالي المبيعات</div><div class="val" id="kpi-rev">0 ج</div></div>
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
        <thead><tr><th>الباركود</th><th>الصنف</th><th>سعر البيع</th><th>في المخزن الخلفي</th><th>في صالة العرض</th></tr></thead>
        <tbody id="inv-body"></tbody>
      </table>
    </div>
  </section>
</div>

<script>
let state = { products: [] };
let cart = [];

function showTab(id, btn) {
  document.querySelectorAll('.panel').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
  document.getElementById(id).classList.add('active');
  btn.classList.add('active');
  loadDashboard();
}

async function api(url, method='GET', body=null) {
  const opts = { method, headers: { 'Content-Type': 'application/json' } };
  if (body) opts.body = JSON.stringify(body);
  const res = await fetch(url, opts);
  const data = await res.json();
  if (!res.ok) throw new Error(data.error || 'حدث خطأ');
  return data;
}

async function loadDashboard() {
  state = await api('/api/dashboard');
  document.getElementById('kpi-cnt').textContent = state.sales.count;
  document.getElementById('kpi-rev').textContent = state.sales.revenue + ' ج';
  document.getElementById('kpi-prf').textContent = state.sales.profit + ' ج';

  const expRows = [];
  state.expiry_alerts.red.forEach(e => expRows.push(`<tr><td class="badge-red">أحمر (حظر بيع)</td><td>${e.product_name}</td><td>${e.days_left} يوم</td><td>${e.wh_qty} / ${e.floor_qty}</td></tr>`));
  state.expiry_alerts.orange.forEach(e => expRows.push(`<tr><td class="badge-org">برتقالي (خصم)</td><td>${e.product_name}</td><td>${e.days_left} أيام</td><td>${e.wh_qty} / ${e.floor_qty}</td></tr>`));
  state.expiry_alerts.yellow.forEach(e => expRows.push(`<tr><td class="badge-yel">أصفر (تنبيه مبكر)</td><td>${e.product_name}</td><td>${e.days_left} يوم</td><td>${e.wh_qty} / ${e.floor_qty}</td></tr>`));
  document.getElementById('exp-body').innerHTML = expRows.join('') || '<tr><td colspan="4">لا توجد تنبيهات حالياً</td></tr>';

  document.getElementById('short-body').innerHTML = state.shortages.map(s =>
    `<tr><td>${s.name}</td><td>${s.floor_total}</td><td>${s.wh_total}</td><td><b>${s.action}</b></td></tr>`
  ).join('') || '<tr><td colspan="4">كل الأرصدة آمنة</td></tr>';

  document.getElementById('inv-body').innerHTML = state.products.map(p =>
    `<tr><td>${p.barcode}</td><td>${p.name}</td><td>${p.sell_price} ج</td><td>${p.wh_total}</td><td>${p.floor_total}</td></tr>`
  ).join('');
}

function addToCart() {
  const bc = document.getElementById('pos-barcode').value.trim();
  const qty = parseInt(document.getElementById('pos-qty').value || '1', 10);
  const prod = state.products.find(p => p.barcode === bc);
  const msg = document.getElementById('pos-msg');
  if (!prod) { msg.innerHTML = '<div class="alert err">الباركود غير مسجل</div>'; return; }
  msg.innerHTML = '';
  const ex = cart.find(c => c.barcode === bc);
  if (ex) ex.qty += qty;
  else cart.push({ barcode: bc, name: prod.name, qty, price: prod.sell_price });
  document.getElementById('pos-barcode').value = '';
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
    const r = await api('/api/sale', 'POST', { items: cart });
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
  try {
    const r = await api('/api/transfer', 'POST', {
      barcode: document.getElementById('trn-barcode').value,
      packs: parseInt(document.getElementById('trn-packs').value, 10)
    });
    msg.innerHTML = `<div class="alert ok">${r.message}</div>`;
    loadDashboard();
  } catch (e) { msg.innerHTML = `<div class="alert err">${e.message}</div>`; }
}

loadDashboard();
</script>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):
    def _send(self, code: int, body: bytes, content_type: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _json(self, code: int, payload: dict) -> None:
        self._send(code, json.dumps(payload, ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8")

    def do_GET(self) -> None:
        path = urllib.parse.urlparse(self.path).path
        if path == "/":
            self._send(200, HTML_PAGE.encode("utf-8"), "text/html; charset=utf-8")
        elif path == "/api/dashboard":
            self._json(200, get_dashboard_data())
        else:
            self._json(404, {"error": "Not found"})

    def do_POST(self) -> None:
        path = urllib.parse.urlparse(self.path).path
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
        try:
            data = json.loads(raw)
            if path == "/api/receive":
                res = receive_to_warehouse(data["barcode"], int(data["packs"]), data.get("expiry_date"))
                self._json(200, res)
            elif path == "/api/transfer":
                res = transfer_to_floor(data["barcode"], int(data["packs"]))
                self._json(200, res)
            elif path == "/api/sale":
                res = process_sale(data.get("items", []))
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
    init_db()
    local_ip = get_local_ip()
    print(f"==========================================")
    print(f"شاشة الكاشير والمدير: http://127.0.0.1:{PORT}")
    print(f"رابط موبايل العامل (نفس الواي فاي): http://{local_ip}:{PORT}")
    print(f"==========================================")
    webbrowser.open(f"http://127.0.0.1:{PORT}")
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()