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

            request.add_header("X-Session-Token", app.SESSION_TOKEN)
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
                headers={"X-Session-Token": app.SESSION_TOKEN},
            )
            with urllib.request.urlopen(request, timeout=3) as response:
                self.assertEqual(response.status, 200)
                self.assertIn("products", json.load(response))
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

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
        self.assertIn("workers", tables)
        self.assertIn("worker_payments", tables)
        self.assertIn("purchase_orders", tables)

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

            request = urllib.request.Request(
                base_url + "/api/transfer",
                data=json.dumps(
                    {"barcode": "6221002", "quantity": 1.5, "unit_type": "unit"}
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
            self.assertIn("صحيح", error.exception.read().decode("utf-8"))
            error.exception.close()

            request = urllib.request.Request(
                base_url + "/api/purchase-orders",
                data=json.dumps(
                    {"product_id": "p1", "packs_ordered": 1.5}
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
            self.assertIn("صحيح", error.exception.read().decode("utf-8"))
            error.exception.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)


if __name__ == "__main__":
    unittest.main()
