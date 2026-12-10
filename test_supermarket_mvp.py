import json
import os
import sqlite3
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

import supermarket_mvp as app


class SupermarketMVPTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.original_db_path = app.DB_PATH
        self.original_token = app.SESSION_TOKEN
        app.DB_PATH = os.path.join(self.temp_dir.name, "test.db")
        app.SESSION_TOKEN = "test-session-token"
        app.init_db()

    def tearDown(self):
        app.DB_PATH = self.original_db_path
        app.SESSION_TOKEN = self.original_token
        self.temp_dir.cleanup()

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

    def test_zero_quantity_sales_are_rejected_without_recording_sales(self):
        for items in ([], [{"barcode": "6221002", "qty": 0}], [{"barcode": "6221002", "qty": -1}]):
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
        self.assertIn("workers", tables)
        self.assertIn("worker_payments", tables)
        self.assertIn("purchase_orders", tables)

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
                    "X-Session-Token": app.SESSION_TOKEN,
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
                    "X-Session-Token": app.SESSION_TOKEN,
                },
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as error:
                urllib.request.urlopen(request, timeout=3)
            self.assertEqual(error.exception.code, 400)
            self.assertIn("كمية", error.exception.read().decode("utf-8"))
            error.exception.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)


if __name__ == "__main__":
    unittest.main()
