"""
Tests for Bronze Layer Data Generation
"""

import pytest
import pandas as pd
import pyarrow.parquet as pq
from pathlib import Path
import sys

# Add scripts to path
sys.path.insert(0, str(Path(__file__).parent.parent / "scripts"))

from generate_bronze_data import (
    generate_users,
    generate_products,
    generate_orders,
    generate_inventory,
)


class TestDataGeneration:
    """Test synthetic data generation functions"""

    def test_generate_users(self):
        users = generate_users(100)
        assert len(users) == 100
        assert all("user_id" in u for u in users)
        assert all("email" in u for u in users)
        assert all("@" in u["email"] for u in users)
        assert len(set(u["user_id"] for u in users)) == 100  # Unique IDs

    def test_generate_products(self):
        products = generate_products(50)
        assert len(products) == 50
        assert all("product_id" in p for p in products)
        assert all("sku" in p for p in products)
        assert all("price" in p for p in products)
        assert all(p["price"] > 0 for p in products)
        assert all(p["cost"] >= 0 for p in products)

    def test_generate_orders(self):
        users = generate_users(10)
        products = generate_products(20)
        orders, order_items = generate_orders(users, products, 50)

        assert len(orders) == 50
        assert len(order_items) >= 50  # At least 1 item per order
        assert all("order_id" in o for o in orders)
        assert all("user_id" in o for o in orders)
        assert all("total" in o for o in orders)
        assert all(o["total"] > 0 for o in orders)
        # All order users should exist
        user_ids = {u["user_id"] for u in users}
        assert all(o["user_id"] in user_ids for o in orders)

    def test_generate_inventory(self):
        products = generate_products(20)
        inventory = generate_inventory(products, 50)

        assert len(inventory) == 50
        assert all("inventory_id" in i for i in inventory)
        assert all("product_id" in i for i in inventory)
        assert all("warehouse_id" in i for i in inventory)
        assert all(i["quantity_available"] >= 0 for i in inventory)
        assert all(i["quantity_available"] == i["quantity_on_hand"] - i["quantity_reserved"] for i in inventory)

    def test_data_types(self):
        users = generate_users(10)
        for u in users:
            assert isinstance(u["user_id"], str)
            assert isinstance(u["is_active"], bool)
            assert isinstance(u["marketing_opt_in"], bool)

        products = generate_products(10)
        for p in products:
            assert isinstance(p["price"], float)
            assert isinstance(p["is_active"], bool)
            assert isinstance(p["tags"], list)


class TestParquetOutput:
    """Test Parquet file output"""

    @pytest.fixture
    def sample_users(self):
        return generate_users(100)

    def test_users_parquet_structure(self, sample_users, tmp_path):
        from generate_bronze_data import save_to_parquet

        output_path = tmp_path / "users.parquet"
        save_to_parquet(sample_users, str(output_path))

        # Verify file exists and is readable
        assert output_path.exists()

        pf = pq.ParquetFile(str(output_path))
        assert pf.metadata.num_rows == 100
        # Compare top-level field names: parquet's num_columns counts struct
        # child fields as separate leaves, so it doesn't mirror dict keys.
        assert set(pf.schema_arrow.names) == set(sample_users[0].keys())

        # Read back and verify
        df = pd.read_parquet(str(output_path))
        assert len(df) == 100
        assert "user_id" in df.columns
        assert "email" in df.columns


class TestDataQuality:
    """Data quality validation tests"""

    def test_no_null_primary_keys(self):
        users = generate_users(1000)
        products = generate_products(500)
        orders, _ = generate_orders(users, products, 1000)

        # No null primary keys
        assert all(u["user_id"] for u in users)
        assert all(p["product_id"] for p in products)
        assert all(o["order_id"] for o in orders)

    def test_unique_primary_keys(self):
        users = generate_users(1000)
        products = generate_products(500)

        assert len(set(u["user_id"] for u in users)) == 1000
        assert len(set(p["product_id"] for p in products)) == 500
        assert len(set(p["sku"] for p in products)) == 500

    def test_referential_integrity(self):
        users = generate_users(100)
        products = generate_products(50)
        orders, order_items = generate_orders(users, products, 200)

        user_ids = {u["user_id"] for u in users}
        product_ids = {p["product_id"] for p in products}
        order_ids = {o["order_id"] for o in orders}

        # All order user_ids exist in users
        assert all(o["user_id"] in user_ids for o in orders)

        # All order_item order_ids exist in orders
        assert all(oi["order_id"] in order_ids for oi in order_items)

        # All order_item product_ids exist in products
        assert all(oi["product_id"] in product_ids for oi in order_items)

    def test_price_consistency(self):
        products = generate_products(100)
        for p in products:
            assert p["price"] >= p["cost"] * 0.5  # Price at least 50% of cost

    def test_inventory_consistency(self):
        products = generate_products(50)
        inventory = generate_inventory(products, 100)

        for inv in inventory:
            assert inv["quantity_on_hand"] >= 0
            assert inv["quantity_reserved"] >= 0
            assert inv["quantity_available"] >= 0
            assert inv["quantity_available"] == inv["quantity_on_hand"] - inv["quantity_reserved"]
            assert inv["reorder_point"] >= 0
            assert inv["reorder_quantity"] >= 0


if __name__ == "__main__":
    pytest.main([__file__, "-v"])