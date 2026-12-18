import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
import urllib.error
import urllib.parse
import urllib.request
import uuid

import supermarket_mvp as app


class MockHTTPResponse:
    def __init__(self, payload):
        self.payload = json.dumps(payload).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return False

    def read(self):
        return self.payload


class SupermarketMVPTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.original_db_path = app.DB_PATH
        self.original_admin_pin = os.environ.get("SUPERMARKET_ADMIN_PIN")
        os.environ["SUPERMARKET_ADMIN_PIN"] = "12345678"
        app.DB_PATH = os.path.join(self.temp_dir.name, "test.db")
        app.init_db()
        with app.get_conn() as conn:
            app.seed_demo_data(conn)
            conn.execute("UPDATE users SET must_change_pin = 0 WHERE username = 'admin'")
        self.admin_session = app.authenticate_user("admin", "12345678")
        self.admin_token = self.admin_session["token"]

    def tearDown(self):
        app.DB_PATH = self.original_db_path
        if self.original_admin_pin is None:
            os.environ.pop("SUPERMARKET_ADMIN_PIN", None)
        else:
            os.environ["SUPERMARKET_ADMIN_PIN"] = self.original_admin_pin
        self.temp_dir.cleanup()

    def start_server(self):
        server = app.ThreadingHTTPServer(("127.0.0.1", 0), app.Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        return server, thread, f"http://127.0.0.1:{server.server_port}"

    def test_application_starts_on_configured_port_and_accepts_fresh_admin_login(self):
        with socket.socket() as port_socket:
            port_socket.bind(("127.0.0.1", 0))
            port = port_socket.getsockname()[1]
        data_dir = os.path.join(self.temp_dir.name, "startup-db")
        os.makedirs(data_dir)
        env = os.environ.copy()
        env.update({
            "SUPERMARKET_DATA_DIR": data_dir,
            "SUPERMARKET_PORT": str(port),
            "SUPERMARKET_ADMIN_PIN": "",
            "SUPERMARKET_OPEN_BROWSER": "0",
            "SUPERMARKET_TLS_CERT": "",
            "SUPERMARKET_TLS_KEY": "",
        })
        app_path = os.path.join(os.path.dirname(app.__file__), "supermarket_mvp.py")
        process = subprocess.Popen(
            [sys.executable, app_path],
            cwd=os.path.dirname(app_path),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        base_url = f"http://127.0.0.1:{port}"
        startup_error = None
        page_status = None
        login = None
        try:
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    startup_error = f"Application exited with code {process.returncode}"
                    break
                try:
                    with urllib.request.urlopen(base_url + "/", timeout=0.5) as response:
                        page_status = response.status
                        response.read()
                    break
                except (OSError, urllib.error.URLError):
                    time.sleep(0.1)
            if page_status is None and startup_error is None:
                startup_error = "Application did not become ready before timeout"
            if startup_error is None:
                request = urllib.request.Request(
                    base_url + "/api/login",
                    data=json.dumps(
                        {"username": "admin", "pin": "admin"}
                    ).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(request, timeout=3) as response:
                    self.assertEqual(response.status, 200)
                    login = json.load(response)
        except Exception as exc:
            startup_error = repr(exc)
        finally:
            if process.poll() is None:
                process.terminate()
            try:
                stdout, stderr = process.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                stdout, stderr = process.communicate(timeout=5)

        self.assertIsNone(
            startup_error,
            f"{startup_error}\nSTDOUT:\n{stdout}\nSTDERR:\n{stderr}",
        )
        self.assertEqual(page_status, 200)
        self.assertIsNotNone(login)
        self.assertTrue(login["user"]["must_change_pin"])
        self.assertNotIn("Traceback", stdout + stderr)

    def request(self, base_url, path, method="GET", token=None, data=None, raw=None, headers=None):
        request_headers = dict(headers or {})
        if token:
            request_headers["X-Session-Token"] = token
        body = raw
        if data is not None:
            body = json.dumps(data, ensure_ascii=False).encode("utf-8")
            request_headers.setdefault("Content-Type", "application/json")
        request = urllib.request.Request(
            base_url + path,
            data=body,
            headers=request_headers,
            method=method,
        )
        return urllib.request.urlopen(request, timeout=5)

    def test_worker_account_records_payment_and_remaining_salary(self):
        worker = app.add_worker("أحمد", 4000)
        app.record_worker_payment(worker["worker_id"], 100, "سلفة")

        dashboard = app.get_dashboard_data()

        self.assertEqual(dashboard["workers"][0]["monthly_salary"], 4000)
        self.assertEqual(dashboard["workers"][0]["paid_this_month"], 100)
        self.assertEqual(dashboard["workers"][0]["remaining_salary"], 3900)
        self.assertEqual(dashboard["worker_payments"][0]["note"], "سلفة")

    def test_purchase_order_receipt_updates_inventory_and_status(self):
        with app.get_conn() as conn:
            before = conn.execute(
                "SELECT COALESCE(SUM(wh_qty), 0) FROM batches WHERE product_id = 'p1'"
            ).fetchone()[0]

        order = app.create_purchase_order("p1", 2, "مورد", "طلب اختبار")
        app.receive_purchase_order(order["order_id"], "2030-01-01")

        with app.get_conn() as conn:
            after = conn.execute(
                "SELECT COALESCE(SUM(wh_qty), 0) FROM batches WHERE product_id = 'p1'"
            ).fetchone()[0]
            saved_order = conn.execute(
                "SELECT status, received_at FROM purchase_orders WHERE id = ?",
                (order["order_id"],),
            ).fetchone()
        self.assertEqual(after - before, 24)
        self.assertEqual(saved_order["status"], "RECEIVED")
        self.assertIsNotNone(saved_order["received_at"])

    def test_purchase_order_pack_unit_default_is_arabic(self):
        with app.get_conn() as conn:
            defaults = {
                row["name"]: row["dflt_value"]
                for row in conn.execute("PRAGMA table_info(purchase_orders)")
            }
        self.assertEqual(defaults["pack_unit"], "'كرتونة'")

    def test_new_purchase_order_creates_product_and_receives_stock(self):
        order = app.create_purchase_order(
            None,
            2,
            "مورد جديد",
            "صنف جديد",
            item_name="منتج تجريبي جديد",
            cost_price=4.5,
            sell_price=7.0,
            base_unit="قطعة",
            pack_unit="كرتونة",
            units_per_pack=6,
        )
        with app.get_conn() as conn:
            saved_order = conn.execute(
                "SELECT product_id, item_name, status FROM purchase_orders WHERE id = ?",
                (order["order_id"],),
            ).fetchone()
        self.assertIsNone(saved_order["product_id"])
        self.assertEqual(saved_order["item_name"], "منتج تجريبي جديد")
        self.assertEqual(saved_order["status"], "PENDING")

        app.receive_purchase_order(order["order_id"], "2030-01-01", "654321")

        with app.get_conn() as conn:
            saved_order = conn.execute(
                "SELECT product_id, status, received_at FROM purchase_orders WHERE id = ?",
                (order["order_id"],),
            ).fetchone()
            product = conn.execute(
                "SELECT * FROM products WHERE id = ?",
                (saved_order["product_id"],),
            ).fetchone()
            batch = conn.execute(
                "SELECT * FROM batches WHERE product_id = ?",
                (saved_order["product_id"],),
            ).fetchone()
            ledger = conn.execute(
                "SELECT location, move_type, qty_delta FROM inventory_ledger WHERE batch_id = ?",
                (batch["id"],),
            ).fetchone()

        self.assertEqual(saved_order["status"], "RECEIVED")
        self.assertIsNotNone(saved_order["received_at"])
        self.assertEqual(product["name"], "منتج تجريبي جديد")
        self.assertEqual(product["barcode"], "654321")
        self.assertEqual(product["cost_price"], 4.5)
        self.assertEqual(product["sell_price"], 7.0)
        self.assertEqual(batch["wh_qty"], 12)
        self.assertEqual(batch["expiry_date"], "2030-01-01")
        self.assertEqual(tuple(ledger), ("WH_BACK", "IN_PURCHASE", 12))

    def test_new_purchase_order_generates_barcode_when_not_provided(self):
        order = app.create_purchase_order(
            None,
            1,
            item_name="منتج بلا باركود",
            cost_price=2,
            sell_price=3,
            units_per_pack=2,
        )
        app.receive_purchase_order(order["order_id"])

        with app.get_conn() as conn:
            product = conn.execute(
                """
                SELECT p.barcode
                FROM products p
                JOIN purchase_orders po ON po.product_id = p.id
                WHERE po.id = ?
                """,
                (order["order_id"],),
            ).fetchone()
            matching_barcodes = conn.execute(
                "SELECT COUNT(*) FROM products WHERE barcode = ?",
                (product["barcode"],),
            ).fetchone()[0]
        self.assertTrue(product["barcode"].startswith("AUTO-"))
        self.assertEqual(matching_barcodes, 1)

    def test_new_purchase_order_rejects_duplicate_barcode_atomically(self):
        order = app.create_purchase_order(
            None,
            1,
            item_name="باركود مكرر",
            barcode="6221001",
            cost_price=2,
            sell_price=3,
        )

        with self.assertRaisesRegex(ValueError, "الباركود مسجل"):
            app.receive_purchase_order(order["order_id"])

        with app.get_conn() as conn:
            saved_order = conn.execute(
                "SELECT product_id, status FROM purchase_orders WHERE id = ?",
                (order["order_id"],),
            ).fetchone()
        self.assertIsNone(saved_order["product_id"])
        self.assertEqual(saved_order["status"], "PENDING")

    def test_new_purchase_order_rejects_non_positive_or_fractional_quantities(self):
        for packs in (0, -1, 1.5, True):
            with self.subTest(packs=packs), self.assertRaises(ValueError):
                app.create_purchase_order(
                    None,
                    packs,
                    item_name="منتج جديد",
                    cost_price=2,
                    sell_price=3,
                )
        for units_per_pack in (0, -1, 1.5, True):
            with self.subTest(units_per_pack=units_per_pack), self.assertRaises(ValueError):
                app.create_purchase_order(
                    None,
                    1,
                    item_name="منتج جديد",
                    cost_price=2,
                    sell_price=3,
                    units_per_pack=units_per_pack,
                )

    def test_dashboard_splits_supplier_reorders_and_floor_replenishment(self):
        with app.get_conn() as conn:
            conn.execute(
                "UPDATE batches SET wh_qty = 4, floor_qty = 2 WHERE id = 'b4'"
            )
        app.create_purchase_order("p3", 1, "مورد الزيت")

        dashboard = app.get_dashboard_data()
        reorder = next(
            item for item in dashboard["supplier_reorders"]
            if item["product_id"] == "p3"
        )
        floor_replenishment = next(
            item for item in dashboard["floor_replenishments"]
            if item["product_id"] == "p3"
        )

        self.assertEqual(reorder["wh_total"], 4)
        self.assertEqual(reorder["min_wh_qty"], 10)
        self.assertEqual(reorder["suggested_packs"], 1)
        self.assertEqual(reorder["suggested_units"], 12)
        self.assertEqual(reorder["supplier_name"], "مورد الزيت")
        self.assertTrue(reorder["has_pending_order"])
        self.assertEqual(floor_replenishment["floor_total"], 2)
        self.assertEqual(floor_replenishment["min_floor_qty"], 4)
        self.assertEqual(floor_replenishment["wh_total"], 4)
        self.assertEqual(floor_replenishment["suggested_qty"], 2)

    def test_transfer_is_atomic_and_rejects_invalid_or_unavailable_quantity(self):
        with app.get_conn() as conn:
            before = conn.execute(
                "SELECT wh_qty, floor_qty FROM batches WHERE id = 'b4'"
            ).fetchone()
            ledger_before = conn.execute(
                "SELECT COUNT(*) FROM inventory_ledger WHERE batch_id = 'b4'"
            ).fetchone()[0]

        for invalid_quantity in (0, -1, 1.5, True):
            with self.subTest(quantity=invalid_quantity):
                with self.assertRaises(ValueError):
                    app.transfer_to_floor("6221003", invalid_quantity, "unit")

        with self.assertRaisesRegex(ValueError, "غير كافٍ"):
            app.transfer_to_floor("6221003", 13, "unit")

        with app.get_conn() as conn:
            after = conn.execute(
                "SELECT wh_qty, floor_qty FROM batches WHERE id = 'b4'"
            ).fetchone()
            ledger_after = conn.execute(
                "SELECT COUNT(*) FROM inventory_ledger WHERE batch_id = 'b4'"
            ).fetchone()[0]
        self.assertEqual(tuple(after), tuple(before))
        self.assertEqual(ledger_after, ledger_before)

        app.transfer_to_floor("6221003", 1, "unit")
        with app.get_conn() as conn:
            moved = conn.execute(
                "SELECT wh_qty, floor_qty FROM batches WHERE id = 'b4'"
            ).fetchone()
        self.assertEqual(tuple(moved), (11, 4))

    def test_transfer_rejects_batches_blocked_by_expiry(self):
        blocked_expiries = (
            (app.date.today() - app.timedelta(days=1)).isoformat(),
            (app.date.today() + app.timedelta(days=1)).isoformat(),
        )
        for expiry_date in blocked_expiries:
            with self.subTest(expiry_date=expiry_date):
                with app.get_conn() as conn:
                    conn.execute(
                        "UPDATE batches SET expiry_date = ?, wh_qty = 12, floor_qty = 3 WHERE id = 'b4'",
                        (expiry_date,),
                    )
                    ledger_before = conn.execute(
                        "SELECT COUNT(*) FROM inventory_ledger WHERE batch_id = 'b4'"
                    ).fetchone()[0]

                with self.assertRaisesRegex(ValueError, "غير كافٍ"):
                    app.transfer_to_floor("6221003", 1, "unit")

                with app.get_conn() as conn:
                    batch = conn.execute(
                        "SELECT wh_qty, floor_qty FROM batches WHERE id = 'b4'"
                    ).fetchone()
                    ledger_after = conn.execute(
                        "SELECT COUNT(*) FROM inventory_ledger WHERE batch_id = 'b4'"
                    ).fetchone()[0]
                self.assertEqual(tuple(batch), (12, 3))
                self.assertEqual(ledger_after, ledger_before)

    def test_concurrent_transfers_cannot_overdraw_warehouse_stock(self):
        start_together = threading.Barrier(2)
        outcomes = []

        def transfer_seven_units():
            start_together.wait(timeout=3)
            try:
                app.transfer_to_floor("6221003", 7, "unit")
                outcomes.append("transferred")
            except ValueError:
                outcomes.append("rejected")

        threads = [
            threading.Thread(target=transfer_seven_units)
            for _ in range(2)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)

        self.assertTrue(all(not thread.is_alive() for thread in threads))
        self.assertCountEqual(outcomes, ["transferred", "rejected"])
        with app.get_conn() as conn:
            balances = conn.execute(
                "SELECT SUM(wh_qty), SUM(floor_qty) FROM batches WHERE product_id = 'p3'"
            ).fetchone()
        self.assertEqual(tuple(balances), (5, 10))

    def test_purchase_order_rejects_non_integer_cartons(self):
        for packs in (1.5, True, 0, -1):
            with self.subTest(packs=packs), self.assertRaises(ValueError):
                app.create_purchase_order("p3", packs)

    def test_zero_quantity_sales_are_rejected_without_recording_sales(self):
        for items in (
            [],
            [{"barcode": "6221002", "qty": 0}],
            [{"barcode": "6221002", "qty": -1}],
            [{"barcode": "6221002", "qty": 1.5}],
        ):
            with self.subTest(items=items):
                with self.assertRaisesRegex(ValueError, "الفاتورة|كمية"):
                    app.process_sale(items)

        with app.get_conn() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM sales").fetchone()[0], 0)

    def test_sale_payment_type_is_reported_in_dashboard(self):
        app.process_sale([{"barcode": "6221002", "qty": 1}], payment_type="credit")

        dashboard = app.get_dashboard_data()

        self.assertEqual(dashboard["sales"]["credit_revenue"], 16)
        self.assertEqual(dashboard["sales"]["cash_revenue"], 0)

    def test_void_sale_restores_batches_ledger_and_excludes_all_reports(self):
        with app.get_conn() as conn:
            before = {
                row["id"]: row["floor_qty"]
                for row in conn.execute("SELECT id, floor_qty FROM batches WHERE product_id = 'p2'")
            }
        sale = app.process_sale([{"barcode": "6221002", "qty": 2}], payment_type="credit")
        dashboard_after_sale = app.get_dashboard_data()
        self.assertEqual(dashboard_after_sale["sales"]["revenue"], 32)
        self.assertEqual(dashboard_after_sale["sales"]["credit_revenue"], 32)

        result = app.void_sale(sale["sale_id"])
        self.assertEqual(result["status"], "VOIDED")
        with app.get_conn() as conn:
            after = {
                row["id"]: row["floor_qty"]
                for row in conn.execute("SELECT id, floor_qty FROM batches WHERE product_id = 'p2'")
            }
            void_moves = conn.execute(
                "SELECT COUNT(*), SUM(qty_delta) FROM inventory_ledger WHERE move_type = 'SALE_VOID'"
            ).fetchone()
            saved = conn.execute(
                "SELECT status, voided_at FROM sales WHERE id = ?", (sale["sale_id"],)
            ).fetchone()
        self.assertEqual(after, before)
        self.assertEqual(tuple(void_moves), (1, 2))
        self.assertEqual(saved["status"], "VOIDED")
        self.assertIsNotNone(saved["voided_at"])

        dashboard = app.get_dashboard_data()
        self.assertEqual(dashboard["sales"]["count"], 0)
        self.assertEqual(dashboard["sales"]["revenue"], 0)
        self.assertEqual(dashboard["sales"]["cost"], 0)
        self.assertEqual(dashboard["sales"]["profit"], 0)
        self.assertEqual(dashboard["sales"]["cash_revenue"], 0)
        self.assertEqual(dashboard["sales"]["credit_revenue"], 0)
        product = next(item for item in dashboard["top_products"] if item["name"] == "مكرونة الملكة 400 جم")
        self.assertEqual(product["sold_qty"], 0)
        self.assertEqual(product["net_profit"], 0)

        with self.assertRaisesRegex(ValueError, "ملغاة بالفعل"):
            app.void_sale(sale["sale_id"])

    def test_void_endpoint_requires_token_and_voids_invoice(self):
        sale = app.process_sale([{"barcode": "6221002", "qty": 1}])
        server = app.ThreadingHTTPServer(("127.0.0.1", 0), app.Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base_url = f"http://127.0.0.1:{server.server_port}"
        try:
            request = urllib.request.Request(
                f"{base_url}/api/sales/{sale['sale_id']}/void",
                data=b"{}",
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as error:
                urllib.request.urlopen(request, timeout=3)
            self.assertEqual(error.exception.code, 401)
            error.exception.close()

            request.add_header("X-Session-Token", self.admin_token)
            with urllib.request.urlopen(request, timeout=3) as response:
                self.assertEqual(json.load(response)["status"], "VOIDED")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_dashboard_endpoint_requires_session_token(self):
        server = app.ThreadingHTTPServer(("127.0.0.1", 0), app.Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base_url = f"http://127.0.0.1:{server.server_port}"
        try:
            with self.assertRaises(urllib.error.HTTPError) as error:
                urllib.request.urlopen(f"{base_url}/api/dashboard", timeout=3)
            self.assertEqual(error.exception.code, 401)
            error.exception.close()

            request = urllib.request.Request(
                f"{base_url}/api/dashboard",
                headers={"X-Session-Token": self.admin_token},
            )
            with urllib.request.urlopen(request, timeout=3) as response:
                self.assertEqual(response.status, 200)
                self.assertIn("products", json.load(response))
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_security_headers_are_present_on_success_and_error_responses(self):
        server, thread, base_url = self.start_server()
        try:
            with urllib.request.urlopen(base_url + "/", timeout=3) as response:
                headers = response.headers
                self.assertEqual(response.status, 200)
                self.assertEqual(headers["Cache-Control"], "no-store")
                self.assertEqual(headers["X-Content-Type-Options"], "nosniff")
                self.assertEqual(headers["X-Frame-Options"], "DENY")
                self.assertEqual(headers["Referrer-Policy"], "no-referrer")
                csp = headers["Content-Security-Policy"]
                self.assertIn("script-src 'self' 'unsafe-inline'", csp)
                self.assertIn("frame-src 'none'", csp)
                self.assertNotIn("Access-Control-Allow-Origin", headers)

            with self.assertRaises(urllib.error.HTTPError) as error:
                urllib.request.urlopen(base_url + "/not-found", timeout=3)
            self.assertEqual(error.exception.code, 404)
            self.assertEqual(error.exception.headers["X-Content-Type-Options"], "nosniff")
            self.assertEqual(error.exception.headers["X-Frame-Options"], "DENY")
            self.assertEqual(error.exception.headers["Referrer-Policy"], "no-referrer")
            self.assertEqual(error.exception.headers["Cache-Control"], "no-store")
            error.exception.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_login_rate_limit_returns_bilingual_429(self):
        server, thread, base_url = self.start_server()
        username = "rate-limit-test-account"
        try:
            for attempt in range(app.LOGIN_RATE_LIMIT):
                with self.subTest(attempt=attempt), self.assertRaises(
                    urllib.error.HTTPError
                ) as error:
                    self.request(
                        base_url,
                        "/api/login",
                        "POST",
                        data={"username": username, "pin": "wrong-pin"},
                    )
                self.assertEqual(error.exception.code, 401)
                error.exception.close()

            with self.assertRaises(urllib.error.HTTPError) as error:
                self.request(
                    base_url,
                    "/api/login",
                    "POST",
                    data={"username": username, "pin": "wrong-pin"},
                )
            body = error.exception.read().decode("utf-8")
            self.assertEqual(error.exception.code, 429)
            self.assertIn("محاولات دخول كثيرة", body)
            self.assertIn("Too many login attempts", body)
            self.assertNotIn("Traceback", body)
            error.exception.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_tls_configuration_requires_certificate_and_key_together(self):
        with patch.dict(
            os.environ,
            {"SUPERMARKET_TLS_CERT": "", "SUPERMARKET_TLS_KEY": ""},
        ):
            self.assertIsNone(app.create_tls_context())
        with patch.dict(
            os.environ,
            {"SUPERMARKET_TLS_CERT": "missing-cert.pem", "SUPERMARKET_TLS_KEY": ""},
        ):
            with self.assertRaisesRegex(ValueError, "both SUPERMARKET_TLS_CERT"):
                app.create_tls_context()
        with patch.dict(
            os.environ,
            {
                "SUPERMARKET_TLS_CERT": "missing-cert.pem",
                "SUPERMARKET_TLS_KEY": "missing-key.pem",
            },
        ):
            with self.assertRaisesRegex(ValueError, "file does not exist"):
                app.create_tls_context()

    def test_expiry_input_is_validated_and_bad_legacy_dates_do_not_break_dashboard(self):
        with self.assertRaisesRegex(ValueError, "تاريخ الصلاحية"):
            app.receive_to_warehouse("6221001", 1, "2030-2-01")

        with app.get_conn() as conn:
            conn.execute("UPDATE batches SET expiry_date = 'not-a-date' WHERE id = 'b1'")

        dashboard = app.get_dashboard_data()

        self.assertNotIn(
            "not-a-date",
            [alert["expiry_date"] for level in dashboard["expiry_alerts"].values() for alert in level],
        )
        self.assertIn("products", dashboard)

    def test_existing_sales_schema_gets_safe_payment_column_migration(self):
        legacy_path = os.path.join(self.temp_dir.name, "legacy.db")
        with sqlite3.connect(legacy_path) as conn:
            conn.execute(
                """
                CREATE TABLE sales (
                    id TEXT PRIMARY KEY,
                    total_amount REAL NOT NULL,
                    total_cost REAL NOT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )
        conn.close()
        app.DB_PATH = legacy_path

        app.init_db()

        with app.get_conn() as conn:
            columns = {row["name"] for row in conn.execute("PRAGMA table_info(sales)")}
            tables = {
                row["name"]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table'"
                )
            }
        self.assertIn("payment_type", columns)
        self.assertIn("status", columns)
        self.assertIn("voided_at", columns)
        self.assertIn("subtotal", columns)
        self.assertIn("vat_amount", columns)
        self.assertIn("user_id", columns)
        self.assertIn("workers", tables)
        self.assertIn("worker_payments", tables)
        self.assertIn("purchase_orders", tables)
        self.assertIn("users", tables)
        self.assertIn("sessions", tables)
        self.assertIn("store_settings", tables)

    def test_purchase_order_migration_preserves_legacy_orders(self):
        legacy_path = os.path.join(self.temp_dir.name, "legacy-purchase-orders.db")
        with sqlite3.connect(legacy_path) as conn:
            conn.executescript(
                """
                CREATE TABLE products (
                    id TEXT PRIMARY KEY,
                    barcode TEXT UNIQUE NOT NULL,
                    name TEXT NOT NULL,
                    cost_price REAL NOT NULL,
                    sell_price REAL NOT NULL,
                    base_unit TEXT,
                    pack_unit TEXT,
                    units_per_pack INTEGER NOT NULL
                );
                INSERT INTO products VALUES (
                    'legacy-product', '123456', 'منتج قديم', 5, 8, 'قطعة', 'كرتونة', 4
                );
                CREATE TABLE purchase_orders (
                    id TEXT PRIMARY KEY,
                    product_id TEXT NOT NULL REFERENCES products(id),
                    packs_ordered INTEGER NOT NULL,
                    supplier_name TEXT,
                    notes TEXT,
                    status TEXT NOT NULL DEFAULT 'PENDING',
                    created_at TEXT NOT NULL,
                    received_at TEXT
                );
                INSERT INTO purchase_orders VALUES (
                    'legacy-order', 'legacy-product', 3, 'مورد قديم', 'ملاحظة',
                    'PENDING', '2026-01-01T10:00:00', NULL
                );
                """
            )
        conn.close()
        app.DB_PATH = legacy_path

        app.init_db()

        with app.get_conn() as conn:
            order = conn.execute(
                "SELECT * FROM purchase_orders WHERE id = 'legacy-order'"
            ).fetchone()
            product_id_not_null = {
                row["name"]: row["notnull"]
                for row in conn.execute("PRAGMA table_info(purchase_orders)")
            }["product_id"]
        self.assertEqual(order["product_id"], "legacy-product")
        self.assertEqual(order["packs_ordered"], 3)
        self.assertEqual(order["supplier_name"], "مورد قديم")
        self.assertEqual(order["item_name"], "منتج قديم")
        self.assertEqual(order["barcode"], "123456")
        self.assertEqual(product_id_not_null, 0)

    def test_purchase_order_migration_rolls_back_on_copy_failure(self):
        legacy_path = os.path.join(self.temp_dir.name, "broken-legacy-purchase-orders.db")
        with sqlite3.connect(legacy_path) as conn:
            conn.executescript(
                """
                CREATE TABLE products (id TEXT PRIMARY KEY);
                INSERT INTO products VALUES ('legacy-product');
                CREATE TABLE purchase_orders (
                    id TEXT PRIMARY KEY,
                    product_id TEXT NOT NULL REFERENCES products(id),
                    packs_ordered INTEGER NOT NULL,
                    supplier_name TEXT,
                    notes TEXT,
                    status TEXT NOT NULL DEFAULT 'PENDING',
                    created_at TEXT NOT NULL,
                    received_at TEXT
                );
                INSERT INTO purchase_orders VALUES (
                    'legacy-order', 'legacy-product', 2, NULL, NULL,
                    'PENDING', '2026-01-01T10:00:00', NULL
                );
                """
            )
        conn.close()
        app.DB_PATH = legacy_path

        with self.assertRaises(sqlite3.OperationalError):
            app.init_db()

        with sqlite3.connect(legacy_path) as conn:
            tables = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table'"
                )
            }
            orders = conn.execute(
                "SELECT id, product_id FROM purchase_orders"
            ).fetchall()
        conn.close()
        self.assertNotIn("purchase_orders_migrated", tables)
        self.assertEqual(orders, [("legacy-order", "legacy-product")])

    def test_mutating_endpoints_require_session_token(self):
        server = app.ThreadingHTTPServer(("127.0.0.1", 0), app.Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base_url = f"http://127.0.0.1:{server.server_port}"
        try:
            paths = (
                "/api/receive",
                "/api/transfer",
                "/api/sale",
                "/api/purchase-orders",
                "/api/purchase-orders/receive",
                "/api/workers",
                "/api/worker-payments",
            )
            for path in paths:
                request = urllib.request.Request(
                    base_url + path,
                    data=b"{}",
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with self.subTest(path=path), self.assertRaises(urllib.error.HTTPError) as error:
                    urllib.request.urlopen(request, timeout=3)
                self.assertEqual(error.exception.code, 401)
                error.exception.close()

            request = urllib.request.Request(
                base_url + "/api/workers",
                data=json.dumps(
                    {"name": "عامل مصرح", "monthly_salary": 3000},
                    ensure_ascii=False,
                ).encode("utf-8"),
                headers={
                    "Content-Type": "application/json",
                    "X-Session-Token": self.admin_token,
                },
                method="POST",
            )
            with urllib.request.urlopen(request, timeout=3) as response:
                self.assertEqual(response.status, 200)
                self.assertEqual(json.load(response)["name"], "عامل مصرح")

            request = urllib.request.Request(
                base_url + "/api/sale",
                data=json.dumps(
                    {"items": [{"barcode": "6221002", "qty": 0}]}
                ).encode("utf-8"),
                headers={
                    "Content-Type": "application/json",
                    "X-Session-Token": self.admin_token,
                },
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as error:
                urllib.request.urlopen(request, timeout=3)
            self.assertEqual(error.exception.code, 400)
            self.assertIn("كمية", error.exception.read().decode("utf-8"))
            error.exception.close()

            request = urllib.request.Request(
                base_url + "/api/transfer",
                data=json.dumps(
                    {"barcode": "6221002", "quantity": 1.5, "unit_type": "unit"}
                ).encode("utf-8"),
                headers={
                    "Content-Type": "application/json",
                    "X-Session-Token": self.admin_token,
                },
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as error:
                urllib.request.urlopen(request, timeout=3)
            self.assertEqual(error.exception.code, 400)
            self.assertIn("صحيح", error.exception.read().decode("utf-8"))
            error.exception.close()

            request = urllib.request.Request(
                base_url + "/api/purchase-orders",
                data=json.dumps(
                    {"product_id": "p1", "packs_ordered": 1.5}
                ).encode("utf-8"),
                headers={
                    "Content-Type": "application/json",
                    "X-Session-Token": self.admin_token,
                },
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as error:
                urllib.request.urlopen(request, timeout=3)
            self.assertEqual(error.exception.code, 400)
            self.assertIn("صحيح", error.exception.read().decode("utf-8"))
            error.exception.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_rbac_rejects_missing_and_wrong_role_tokens(self):
        server, thread, base_url = self.start_server()
        try:
            with self.assertRaises(urllib.error.HTTPError) as error:
                self.request(base_url, "/api/products")
            self.assertEqual(error.exception.code, 401)
            error.exception.close()

            cashier = json.load(self.request(
                base_url,
                "/api/users",
                "POST",
                self.admin_token,
                {"username": "cashier1", "pin": "1111", "role": "CASHIER"},
            ))
            worker = json.load(self.request(
                base_url,
                "/api/users",
                "POST",
                self.admin_token,
                {"username": "worker1", "pin": "2222", "role": "WORKER"},
            ))
            self.assertEqual(cashier["role"], "CASHIER")
            self.assertEqual(worker["role"], "WORKER")
            cashier_login = json.load(self.request(
                base_url, "/api/login", "POST",
                data={"username": "cashier1", "pin": "1111"},
            ))
            worker_login = json.load(self.request(
                base_url, "/api/login", "POST",
                data={"username": "worker1", "pin": "2222"},
            ))
            cashier_token = cashier_login["token"]
            worker_token = worker_login["token"]

            with self.assertRaises(urllib.error.HTTPError) as error:
                self.request(base_url, "/api/dashboard", token=cashier_token)
            self.assertEqual(error.exception.code, 403)
            error.exception.close()
            with self.assertRaises(urllib.error.HTTPError) as error:
                self.request(
                    base_url, "/api/receive", "POST", cashier_token,
                    {"barcode": "6221001", "packs": 1},
                )
            self.assertEqual(error.exception.code, 403)
            error.exception.close()
            with self.request(base_url, "/api/products", token=cashier_token) as response:
                self.assertEqual(response.status, 200)

            with self.request(
                base_url, "/api/sale", "POST", cashier_token,
                {"items": [{"barcode": "6221002", "qty": 1}]},
            ) as response:
                sale = json.load(response)
                self.assertNotIn("profit", sale)
            with self.request(base_url, "/api/z-report", token=cashier_token) as response:
                self.assertEqual(json.load(response)["cash_sales"], 16)
            with self.request(
                base_url, f"/api/sales/{sale['sale_id']}/receipt", token=cashier_token
            ) as response:
                self.assertEqual(json.load(response)["sale_id"], sale["sale_id"])

            with self.assertRaises(urllib.error.HTTPError) as error:
                self.request(base_url, "/api/dashboard", token=worker_token)
            self.assertEqual(error.exception.code, 403)
            error.exception.close()
            with self.assertRaises(urllib.error.HTTPError) as error:
                self.request(
                    base_url, "/api/sale", "POST", worker_token,
                    {"items": [{"barcode": "6221002", "qty": 1}]},
                )
            self.assertEqual(error.exception.code, 403)
            error.exception.close()
            with self.request(
                base_url, "/api/transfer", "POST", worker_token,
                {"barcode": "6221003", "quantity": 1, "unit_type": "unit"},
            ) as response:
                self.assertEqual(response.status, 200)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_sale_rejects_insufficient_valid_floor_stock_without_negative_stock(self):
        before = app.get_dashboard_data()["sales"]["count"]
        with self.assertRaisesRegex(ValueError, "رصيد الصالة"):
            app.process_sale([{"barcode": "6221001", "qty": 9}])

        with app.get_conn() as conn:
            floor_rows = conn.execute("SELECT floor_qty FROM batches").fetchall()
            sales_count = conn.execute("SELECT COUNT(*) FROM sales").fetchone()[0]
        self.assertTrue(all(row["floor_qty"] >= 0 for row in floor_rows))
        self.assertEqual(sales_count, before)

    def test_request_body_size_limit_returns_413(self):
        server, thread, base_url = self.start_server()
        try:
            with self.assertRaises(urllib.error.HTTPError) as error:
                self.request(
                    base_url,
                    "/api/sale",
                    "POST",
                    raw=b"x" * (app.MAX_REQUEST_BYTES + 1),
                    headers={"Content-Type": "application/json"},
                )
            self.assertEqual(error.exception.code, 413)
            self.assertNotIn("Traceback", error.exception.read().decode("utf-8"))
            error.exception.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_backup_download_is_a_valid_consistent_sqlite_snapshot(self):
        server, thread, base_url = self.start_server()
        try:
            with self.request(base_url, "/api/backup/download", token=self.admin_token) as response:
                backup_bytes = response.read()
                self.assertIn("attachment", response.headers["Content-Disposition"])
            self.assertTrue(backup_bytes.startswith(b"SQLite format 3\x00"))
            backup_path = os.path.join(self.temp_dir.name, "downloaded.db")
            with open(backup_path, "wb") as backup_file:
                backup_file.write(backup_bytes)
            conn = sqlite3.connect(backup_path)
            try:
                self.assertEqual(conn.execute("PRAGMA quick_check").fetchone()[0], "ok")
                self.assertEqual(
                    conn.execute("SELECT COUNT(*) FROM products").fetchone()[0], 5
                )
            finally:
                conn.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_restore_validates_database_and_keeps_pre_restore_safety_copy(self):
        snapshot_path = app.create_backup_snapshot()
        try:
            with open(snapshot_path, "rb") as snapshot:
                snapshot_bytes = snapshot.read()
            with app.get_conn() as conn:
                conn.execute("UPDATE products SET name = 'تغيير مؤقت' WHERE id = 'p1'")

            app.restore_database(snapshot_bytes, "backup.db")

            with app.get_conn() as conn:
                restored_name = conn.execute(
                    "SELECT name FROM products WHERE id = 'p1'"
                ).fetchone()[0]
            self.assertEqual(restored_name, "لبن جهينة 1 لتر")
            safety_path = f"{app.DB_PATH}.pre-restore.db"
            safety = sqlite3.connect(safety_path)
            try:
                copied_name = safety.execute(
                    "SELECT name FROM products WHERE id = 'p1'"
                ).fetchone()[0]
            finally:
                safety.close()
            self.assertEqual(copied_name, "تغيير مؤقت")
        finally:
            if os.path.exists(snapshot_path):
                os.unlink(snapshot_path)

    def test_sale_calculates_and_persists_vat_amounts(self):
        app.update_store_settings("متجر الاختبار", 14, "58mm")
        sale = app.process_sale([{"barcode": "6221002", "qty": 1}])
        self.assertEqual(sale["subtotal"], 16)
        self.assertEqual(sale["vat_amount"], 2.24)
        self.assertEqual(sale["total_amount"], 18.24)
        self.assertEqual(sale["store"]["receipt_width"], "58mm")
        with app.get_conn() as conn:
            stored = conn.execute(
                "SELECT subtotal, vat_amount, total_amount FROM sales WHERE id = ?",
                (sale["sale_id"],),
            ).fetchone()
        self.assertEqual(tuple(stored), (16, 2.24, 18.24))

    def test_z_report_totals_include_voids_and_net_cash(self):
        first_cash = app.process_sale([{"barcode": "6221002", "qty": 1}])
        app.process_sale([{"barcode": "6221002", "qty": 1}])
        app.process_sale([{"barcode": "6221002", "qty": 1}], payment_type="credit")
        app.void_sale(first_cash["sale_id"])

        report = app.get_z_report()

        self.assertEqual(report["cash_sales"], 16)
        self.assertEqual(report["credit_sales"], 16)
        self.assertEqual(report["vat_collected"], 0)
        self.assertEqual(report["voided_invoices_count"], 1)
        self.assertEqual(report["voided_invoices_total"], 16)
        self.assertEqual(report["net_drawer_cash"], 0)

    def test_csv_import_accepts_utf8_bom_and_reports_invalid_or_duplicate_rows(self):
        csv_contents = (
            "\ufeffbarcode,name,buy_price,sell_price,base_unit,pack_unit,pack_size,"
            "min_floor_qty,min_wh_qty,is_perishable\r\n"
            "9001,منتج مستورد,1.25,2.5,قطعة,علبة,6,2,4,0\r\n"
            "9001,مكرر,1,2,قطعة,علبة,1,0,0,1\r\n"
            "9002,غير صالح,nope,2,قطعة,علبة,1,0,0,1\r\n"
        ).encode("utf-8")
        server, thread, base_url = self.start_server()
        try:
            with self.request(
                base_url,
                "/api/products/import-csv",
                "POST",
                self.admin_token,
                raw=csv_contents,
                headers={"Content-Type": "text/csv; charset=utf-8"},
            ) as response:
                summary = json.load(response)
            self.assertEqual(summary["inserted"], 1)
            self.assertEqual(summary["updated_or_skipped"], 1)
            self.assertEqual(len(summary["errors"]), 2)
            with app.get_conn() as conn:
                product = conn.execute(
                    "SELECT name, units_per_pack, is_perishable FROM products WHERE barcode = '9001'"
                ).fetchone()
            self.assertEqual(tuple(product), ("منتج مستورد", 6, 0))
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_malformed_json_returns_clean_error_without_exception_details(self):
        server, thread, base_url = self.start_server()
        try:
            with self.assertRaises(urllib.error.HTTPError) as error:
                self.request(
                    base_url,
                    "/api/sale",
                    "POST",
                    self.admin_token,
                    raw=b"{not-json}",
                    headers={"Content-Type": "application/json"},
                )
            body = error.exception.read().decode("utf-8")
            self.assertEqual(error.exception.code, 400)
            self.assertNotIn("JSONDecodeError", body)
            self.assertNotIn("Traceback", body)
            error.exception.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_internal_exception_is_logged_but_not_exposed_in_api_response(self):
        server, thread, base_url = self.start_server()
        try:
            with patch.object(
                app,
                "get_dashboard_data",
                side_effect=sqlite3.OperationalError("private database detail"),
            ):
                with self.assertRaises(urllib.error.HTTPError) as error:
                    self.request(base_url, "/api/dashboard", token=self.admin_token)
            body = error.exception.read().decode("utf-8")
            self.assertEqual(error.exception.code, 500)
            self.assertNotIn("private database detail", body)
            self.assertNotIn("Traceback", body)
            self.assertIn("خطأ داخلي", body)
            error.exception.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_settings_language_and_currency_persist_and_non_admin_cannot_write(self):
        cashier = app.create_managed_user("cashier-settings", "112233", "CASHIER")
        server, thread, base_url = self.start_server()
        try:
            with self.request(
                base_url, "/api/settings", "POST", self.admin_token,
                {"language": "en", "currency_code": "SAR"},
            ) as response:
                self.assertEqual(json.load(response)["currency_code"], "SAR")
            with self.request(base_url, "/api/settings", token=self.admin_token) as response:
                settings = json.load(response)
            self.assertEqual(settings["language"], "en")
            self.assertEqual(settings["currency_code"], "SAR")
            cashier_login = json.load(self.request(
                base_url, "/api/login", "POST",
                data={"username": "cashier-settings", "pin": "112233"},
            ))
            with self.assertRaises(urllib.error.HTTPError) as error:
                self.request(
                    base_url, "/api/settings", "POST", cashier_login["token"],
                    {"language": "ar", "currency_code": "EGP"},
                )
            self.assertEqual(error.exception.code, 403)
            error.exception.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_demo_endpoint_is_admin_only_and_seeds_expiry_tiers_only_on_request(self):
        original_db_path = app.DB_PATH
        app.DB_PATH = os.path.join(self.temp_dir.name, "demo-empty.db")
        try:
            app.init_db()
            with app.get_conn() as conn:
                conn.execute("UPDATE users SET must_change_pin = 0 WHERE username = 'admin'")
            admin = app.authenticate_user("admin", "12345678")
            app.create_managed_user("demo-cashier", "112233", "CASHIER")
            server, thread, base_url = self.start_server()
            try:
                cashier = json.load(self.request(
                    base_url, "/api/login", "POST",
                    data={"username": "demo-cashier", "pin": "112233"},
                ))
                with self.assertRaises(urllib.error.HTTPError) as error:
                    self.request(
                        base_url, "/api/demo/load", "POST", cashier["token"], {},
                    )
                self.assertEqual(error.exception.code, 403)
                error.exception.close()
                with app.get_conn() as conn:
                    self.assertEqual(
                        conn.execute("SELECT COUNT(*) FROM products").fetchone()[0], 0
                    )
                with self.request(
                    base_url, "/api/demo/load", "POST", admin["token"], {},
                ) as response:
                    self.assertEqual(json.load(response)["inserted"], 5)
                tiers = app.get_dashboard_data()["expiry_alerts"]
                self.assertTrue(tiers["red"])
                self.assertTrue(tiers["orange"])
                self.assertTrue(tiers["yellow"])
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=3)
        finally:
            app.DB_PATH = original_db_path

    def test_license_manager_trial_offline_grace_and_expiry(self):
        trial_start = app.datetime(2030, 1, 1)
        with app.get_conn() as conn:
            conn.execute(
                "UPDATE license_state SET status = 'TRIAL', last_verified_at = NULL, "
                "trial_started_at = ? WHERE singleton_id = 1",
                (trial_start.isoformat(),),
            )
        manager = app.LicenseManager()
        self.assertTrue(manager.is_active(trial_start + app.timedelta(days=13)))
        self.assertFalse(manager.is_active(trial_start + app.timedelta(days=15)))

        verified = app.datetime(2030, 2, 1)
        with app.get_conn() as conn:
            conn.execute(
                "UPDATE license_state SET status = 'ACTIVE', last_verified_at = ?, "
                "trial_started_at = ? WHERE singleton_id = 1",
                (verified.isoformat(), (verified - app.timedelta(days=60)).isoformat()),
            )
        self.assertTrue(manager.is_active(verified + app.timedelta(days=29)))
        self.assertFalse(manager.is_active(verified + app.timedelta(days=31)))

    def test_setup_completion_persists_settings_and_replaces_admin_credentials(self):
        server, thread, base_url = self.start_server()
        try:
            with self.request(
                base_url, "/api/setup/complete", "POST", self.admin_token,
                {
                    "store_name": "North Market",
                    "language": "en",
                    "currency_code": "USD",
                    "vat_percent": 5,
                    "username": "owner-new",
                    "pin": "987654",
                },
            ) as response:
                result = json.load(response)
            self.assertEqual(result["settings"]["setup_completed"], "1")
            self.assertEqual(result["username"], "owner-new")
            self.assertEqual(app.authenticate_user("owner-new", "987654")["role"], "ADMIN")
            settings = app.get_store_settings()
            self.assertEqual(settings["store_name"], "North Market")
            self.assertEqual(settings["language"], "en")
            self.assertEqual(settings["currency_code"], "USD")
            self.assertEqual(settings["setup_completed"], "1")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_empty_database_bootstraps_admin_admin_login(self):
        original_db_path = app.DB_PATH
        app.DB_PATH = os.path.join(self.temp_dir.name, "first-run.db")
        try:
            with patch.dict(os.environ, {"SUPERMARKET_ADMIN_PIN": ""}):
                app.init_db()
                admin = app.authenticate_user("admin", "admin")
            self.assertIsNotNone(admin)
            self.assertEqual(admin["role"], "ADMIN")
            self.assertTrue(admin["must_change_pin"])
        finally:
            app.DB_PATH = original_db_path

    def test_legacy_user_schema_migrates_only_default_admin_to_pin_change(self):
        legacy_path = os.path.join(self.temp_dir.name, "legacy-users.db")
        conn = sqlite3.connect(legacy_path)
        try:
            conn.row_factory = sqlite3.Row
            conn.execute(
                """
                CREATE TABLE users (
                    id TEXT PRIMARY KEY, username TEXT UNIQUE NOT NULL,
                    pin_hash TEXT NOT NULL, role TEXT NOT NULL,
                    is_active INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL
                )
                """
            )
            conn.executemany(
                "INSERT INTO users (id, username, pin_hash, role, created_at) "
                "VALUES (?, ?, ?, 'ADMIN', 'now')",
                [
                    ("default-admin", "admin", app.hash_pin("admin")),
                    ("custom-admin", "owner", app.hash_pin("custom-pin")),
                ],
            )
            app.migrate_must_change_pin(conn)
            app.migrate_must_change_pin(conn)
            flags = {
                row["username"]: row["must_change_pin"]
                for row in conn.execute(
                    "SELECT username, must_change_pin FROM users"
                )
            }
        finally:
            conn.close()
        self.assertEqual(flags, {"admin": 1, "owner": 0})

    def test_bootstrap_admin_must_change_pin_before_using_admin_apis(self):
        original_db_path = app.DB_PATH
        app.DB_PATH = os.path.join(self.temp_dir.name, "forced-pin.db")
        server = None
        try:
            with patch.dict(os.environ, {"SUPERMARKET_ADMIN_PIN": ""}):
                app.init_db()
            server, thread, base_url = self.start_server()
            with self.request(
                base_url, "/api/login", "POST",
                data={"username": "admin", "pin": "admin"},
            ) as response:
                login = json.load(response)
            token = login["token"]
            self.assertTrue(login["user"]["must_change_pin"])

            with self.request(base_url, "/api/session", token=token) as response:
                self.assertTrue(json.load(response)["must_change_pin"])

            for path, data in (
                ("/api/settings", None),
                ("/api/setup/complete", {"username": "bypass", "pin": "secure-pin"}),
            ):
                with self.subTest(path=path), self.assertRaises(
                    urllib.error.HTTPError
                ) as error:
                    self.request(
                        base_url, path, "POST" if data else "GET",
                        token=token, data=data,
                    )
                self.assertEqual(error.exception.code, 403)
                error.exception.close()

            for credentials in (
                {"username": "admin", "pin": "admin"},
                {"username": "owner-new", "pin": "   "},
            ):
                with self.subTest(credentials=credentials), self.assertRaises(
                    urllib.error.HTTPError
                ) as error:
                    self.request(
                        base_url, "/api/users/change-pin", "POST",
                        token=token, data=credentials,
                    )
                self.assertEqual(error.exception.code, 400)
                error.exception.close()

            with self.request(
                base_url, "/api/users/change-pin", "POST", token,
                {"username": "owner-new", "pin": "strong-pin-123"},
            ) as response:
                changed = json.load(response)
            self.assertFalse(changed["must_change_pin"])
            self.assertEqual(changed["username"], "owner-new")
            self.assertFalse(app.get_session(token)["must_change_pin"])
            self.assertEqual(
                app.authenticate_user("owner-new", "strong-pin-123")["role"],
                "ADMIN",
            )
            with self.request(base_url, "/api/settings", token=token) as response:
                self.assertEqual(response.status, 200)
        finally:
            if server:
                server.shutdown()
                server.server_close()
                thread.join(timeout=3)
            app.DB_PATH = original_db_path

    def test_admin_can_change_own_login_from_manager_and_revokes_other_sessions(self):
        second_admin_session = app.authenticate_user("admin", "12345678")
        server, thread, base_url = self.start_server()
        try:
            with self.request(
                base_url, "/api/account/credentials", "POST", self.admin_token,
                {"username": "store-owner", "pin": "newsecurepin"},
            ) as response:
                result = json.load(response)
            self.assertEqual(result["username"], "store-owner")
            self.assertIsNotNone(app.get_session(self.admin_token))
            self.assertIsNone(app.get_session(second_admin_session["token"]))
            self.assertIsNone(app.authenticate_user("admin", "12345678"))
            self.assertEqual(
                app.authenticate_user("store-owner", "newsecurepin")["role"],
                "ADMIN",
            )
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_payhip_license_valid_activation_uses_expected_header_and_form(self):
        license_key = "valid-license-key"
        secret_value = f"mock-{uuid.uuid4().hex}"
        with patch.dict(os.environ, {
            "PAYHIP_PRODUCT_SECRET_KEY": secret_value,
            "PAYHIP_PRODUCT_LINK": "product-123",
            "PAYHIP_MAX_USES": "2",
        }):
            with patch(
                "supermarket_mvp.urllib.request.urlopen",
                side_effect=[
                    MockHTTPResponse({
                        "data": {
                            "enabled": True,
                            "product_link": "product-123",
                            "uses": 1,
                        }
                    }),
                    MockHTTPResponse({"success": True, "data": {}}),
                ],
            ) as urlopen:
                status = app.LicenseManager().activate_license(license_key)

        verify_request = urlopen.call_args_list[0].args[0]
        usage_request = urlopen.call_args_list[1].args[0]
        verify_url = urllib.parse.urlsplit(verify_request.full_url)
        self.assertEqual(verify_request.get_method(), "GET")
        self.assertEqual(verify_url.path, "/api/v2/license/verify")
        self.assertEqual(
            urllib.parse.parse_qs(verify_url.query)["license_key"], [license_key]
        )
        self.assertEqual(
            {name.lower(): value for name, value in verify_request.header_items()}[
                "product-secret-key"
            ],
            secret_value,
        )
        self.assertEqual(usage_request.get_method(), "PUT")
        self.assertEqual(
            urllib.parse.urlsplit(usage_request.full_url).path,
            "/api/v2/license/usage",
        )
        self.assertEqual(
            urllib.parse.parse_qs(usage_request.data.decode("ascii")),
            {"license_key": [license_key]},
        )
        with app.get_conn() as conn:
            local = conn.execute(
                "SELECT license_key, status, last_verified_at FROM license_state "
                "WHERE singleton_id = 1"
            ).fetchone()
        self.assertEqual(local["license_key"], license_key)
        self.assertEqual(local["status"], "active")
        self.assertTrue(local["last_verified_at"])
        self.assertEqual(status["license_key_masked"], "••••-key")
        self.assertNotIn(secret_value, json.dumps(status))

    def test_payhip_rejects_disabled_or_invalid_license_without_activation(self):
        with patch.dict(os.environ, {
            "PAYHIP_PRODUCT_SECRET_KEY": f"mock-{uuid.uuid4().hex}",
            "PAYHIP_MAX_USES": "2",
        }):
            with patch(
                "supermarket_mvp.urllib.request.urlopen",
                return_value=MockHTTPResponse({
                    "data": {"enabled": False, "uses": 0}
                }),
            ) as urlopen:
                with self.assertRaises(app.LicenseError):
                    app.LicenseManager().activate_license("disabled-key")
        urlopen.assert_called_once()

        with patch.dict(os.environ, {
            "PAYHIP_PRODUCT_SECRET_KEY": f"mock-{uuid.uuid4().hex}",
            "PAYHIP_MAX_USES": "2",
        }):
            with patch(
                "supermarket_mvp.urllib.request.urlopen",
                return_value=MockHTTPResponse({"data": {}}),
            ) as urlopen:
                with self.assertRaises(app.LicenseError):
                    app.LicenseManager().activate_license("invalid-key")
        urlopen.assert_called_once()

    def test_payhip_rejects_product_link_mismatch(self):
        with patch.dict(os.environ, {
            "PAYHIP_PRODUCT_SECRET_KEY": f"mock-{uuid.uuid4().hex}",
            "PAYHIP_PRODUCT_LINK": "expected-product",
        }):
            with patch(
                "supermarket_mvp.urllib.request.urlopen",
                return_value=MockHTTPResponse({
                    "data": {
                        "enabled": True,
                        "product_link": "another-product",
                        "uses": 0,
                    }
                }),
            ) as urlopen:
                with self.assertRaises(app.LicenseError):
                    app.LicenseManager().activate_license("foreign-key")
        urlopen.assert_called_once()

    def test_payhip_activation_limit_is_enforced_and_can_be_disabled(self):
        response = MockHTTPResponse({
            "data": {"enabled": True, "uses": 2}
        })
        with patch.dict(os.environ, {
            "PAYHIP_PRODUCT_SECRET_KEY": f"mock-{uuid.uuid4().hex}",
            "PAYHIP_MAX_USES": "2",
        }):
            with patch(
                "supermarket_mvp.urllib.request.urlopen",
                return_value=response,
            ) as urlopen:
                with self.assertRaises(app.LicenseError):
                    app.LicenseManager().activate_license("at-limit")
        urlopen.assert_called_once()

        with patch.dict(os.environ, {
            "PAYHIP_PRODUCT_SECRET_KEY": f"mock-{uuid.uuid4().hex}",
            "PAYHIP_MAX_USES": "0",
        }):
            with patch(
                "supermarket_mvp.urllib.request.urlopen",
                side_effect=[
                    MockHTTPResponse({
                        "data": {"enabled": True, "uses": 999}
                    }),
                    MockHTTPResponse({"success": True}),
                ],
            ) as urlopen:
                result = app.LicenseManager().activate_license("unlimited-key")
        self.assertEqual(urlopen.call_count, 2)
        self.assertEqual(result["status"], "LICENSED")

    def test_payhip_deactivation_decrements_remote_use_and_clears_local_key(self):
        license_key = "license-to-move"
        with app.get_conn() as conn:
            conn.execute(
                "UPDATE license_state SET license_key = ?, status = 'active', "
                "last_verified_at = ? WHERE singleton_id = 1",
                (license_key, app.datetime.now().isoformat(timespec="seconds")),
            )
        with patch.dict(os.environ, {
            "PAYHIP_PRODUCT_SECRET_KEY": f"mock-{uuid.uuid4().hex}",
        }):
            with patch(
                "supermarket_mvp.urllib.request.urlopen",
                return_value=MockHTTPResponse({"success": True}),
            ) as urlopen:
                result = app.LicenseManager().deactivate_license()

        request = urlopen.call_args.args[0]
        self.assertEqual(request.get_method(), "PUT")
        self.assertEqual(
            urllib.parse.urlsplit(request.full_url).path,
            "/api/v2/license/decrease",
        )
        self.assertEqual(
            urllib.parse.parse_qs(request.data.decode("ascii")),
            {"license_key": [license_key]},
        )
        with app.get_conn() as conn:
            state = conn.execute(
                "SELECT license_key, status, last_verified_at FROM license_state "
                "WHERE singleton_id = 1"
            ).fetchone()
        self.assertEqual(state["license_key"], "")
        self.assertEqual(state["status"], "trial")
        self.assertIsNone(state["last_verified_at"])
        self.assertEqual(result["status"], "TRIAL")

    def test_payhip_timeout_uses_existing_license_offline_grace(self):
        license_key = "existing-license"
        last_verified = app.datetime.now() - app.timedelta(days=5)
        with app.get_conn() as conn:
            conn.execute(
                "UPDATE license_state SET license_key = ?, status = 'active', "
                "last_verified_at = ?, trial_started_at = ? WHERE singleton_id = 1",
                (
                    license_key,
                    last_verified.isoformat(timespec="seconds"),
                    (app.datetime.now() - app.timedelta(days=60)).isoformat(
                        timespec="seconds"
                    ),
                ),
            )
        with patch.dict(os.environ, {
            "PAYHIP_PRODUCT_SECRET_KEY": f"mock-{uuid.uuid4().hex}",
        }):
            with patch(
                "supermarket_mvp.urllib.request.urlopen",
                side_effect=TimeoutError(),
            ) as urlopen:
                result = app.LicenseManager().activate_license(license_key)
        self.assertEqual(urlopen.call_count, 1)
        self.assertEqual(result["status"], "LICENSED")
        self.assertTrue(result["offline_fallback"])
        self.assertTrue(result["offline_grace_active"])
        self.assertGreater(result["offline_grace_days_remaining"], 0)

    def test_payhip_usage_timeout_preserves_existing_offline_license(self):
        license_key = "previously-verified-key"
        verified_at = app.datetime.now() - app.timedelta(days=4)
        with app.get_conn() as conn:
            conn.execute(
                "UPDATE license_state SET license_key = ?, status = 'active', "
                "last_verified_at = ?, trial_started_at = ? WHERE singleton_id = 1",
                (
                    license_key,
                    verified_at.isoformat(timespec="seconds"),
                    (app.datetime.now() - app.timedelta(days=60)).isoformat(
                        timespec="seconds"
                    ),
                ),
            )
        with patch.dict(os.environ, {
            "PAYHIP_PRODUCT_SECRET_KEY": f"mock-{uuid.uuid4().hex}",
        }):
            with patch(
                "supermarket_mvp.urllib.request.urlopen",
                side_effect=[
                    MockHTTPResponse({
                        "data": {"enabled": True, "uses": 1}
                    }),
                    TimeoutError(),
                ],
            ) as urlopen:
                result = app.LicenseManager().activate_license(license_key)
        self.assertEqual(urlopen.call_count, 2)
        self.assertTrue(result["offline_fallback"])
        self.assertEqual(result["license_key_masked"], "••••-key")

    def test_payhip_license_endpoints_are_admin_only_and_status_masks_key(self):
        app.create_managed_user("license-cashier", "112233", "CASHIER")
        with app.get_conn() as conn:
            conn.execute(
                "UPDATE license_state SET license_key = ?, status = 'active', "
                "last_verified_at = ? WHERE singleton_id = 1",
                ("local-test-key", app.datetime.now().isoformat(timespec="seconds")),
            )
        cashier = app.authenticate_user("license-cashier", "112233")
        server, thread, base_url = self.start_server()
        try:
            with self.request(
                base_url, "/api/license/status", token=self.admin_token
            ) as response:
                status = json.load(response)
            self.assertEqual(status["license_key_masked"], "••••-key")
            self.assertNotIn("license_key", status)
            self.assertNotIn("PAYHIP_PRODUCT_SECRET_KEY", json.dumps(status))
            for path, data in (
                ("/api/license/activate", {"license_key": "any-key"}),
                ("/api/license/deactivate", {}),
            ):
                with self.subTest(path=path):
                    with self.assertRaises(urllib.error.HTTPError) as error:
                        self.request(
                            base_url, path, "POST", cashier["token"], data,
                        )
                    self.assertEqual(error.exception.code, 403)
                    error.exception.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_cashier_split_screen_invoice_layout_and_translation_parity(self):
        html = app.HTML_PAGE
        for marker in (
            'class="pos-split"',
            'class="box pos-invoice-box"',
            'class="box pos-controls-box"',
            'class="pos-invoice-table"',
            'data-i18n="pos.colIndex"',
            'data-i18n="pos.colName"',
            'data-i18n="pos.colCode"',
            'data-i18n="pos.colQty"',
            'data-i18n="pos.colUnitPrice"',
            'data-i18n="pos.colLineTotal"',
            'data-i18n="pos.colRemove"',
            'id="cart-summary-count"',
            'id="cart-subtotal"',
            'id="cart-vat"',
            'id="cart-total"',
            'id="pos-search"',
            'id="pos-qty"',
            'id="payment-type"',
            'id="pos-msg"',
        ):
            self.assertIn(marker, html)

        script = html.split("<script>", 1)[1].rsplit("</script>", 1)[0]
        ar_block = script.split("ar: {", 1)[1].split("\n  },\n  en: {", 1)[0]
        en_block = script.split("\n  en: {", 1)[1].split("\n  }\n};", 1)[0]
        key_pattern = app.re.compile(r"'([^']+)':")
        ar_keys = set(key_pattern.findall(ar_block))
        en_keys = set(key_pattern.findall(en_block))
        self.assertGreater(len(ar_keys), 50)
        self.assertEqual(ar_keys, en_keys)


if __name__ == "__main__":
    unittest.main()
