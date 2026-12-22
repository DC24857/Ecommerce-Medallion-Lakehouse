#!/usr/bin/env python3
"""
Bronze Layer Data Generator for E-commerce Medallion Lakehouse
Generates raw data for orders, users, and inventory in Parquet/JSON format
"""

import json
import os
import random
import uuid
from datetime import datetime
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from faker import Faker

# Initialize Faker
fake = Faker()
Faker.seed(42)
random.seed(42)

# Configuration
OUTPUT_DIR = os.getenv("BRONZE_OUTPUT_DIR", "/opt/airflow/data/bronze")
NUM_USERS = 1000
NUM_PRODUCTS = 500
NUM_ORDERS = 5000
NUM_INVENTORY_RECORDS = 2000


def generate_users(n: int) -> list[dict[str, Any]]:
    """Generate synthetic user data"""
    users = []
    for _ in range(n):
        user_id = str(uuid.uuid4())
        created_at = fake.date_time_between(start_date="-2y", end_date="now")
        users.append(
            {
                "user_id": user_id,
                "email": fake.unique.email(),
                "first_name": fake.first_name(),
                "last_name": fake.last_name(),
                "phone": fake.phone_number(),
                "date_of_birth": fake.date_of_birth(minimum_age=18, maximum_age=80).isoformat(),
                "gender": random.choice(["M", "F", "O", "N"]),
                "address": {
                    "street": fake.street_address(),
                    "city": fake.city(),
                    "state": fake.state_abbr(),
                    "zip_code": fake.zipcode(),
                    "country": fake.country_code(),
                },
                "created_at": created_at.isoformat(),
                "updated_at": fake.date_time_between(
                    start_date=created_at, end_date="now"
                ).isoformat(),
                "is_active": random.choice([True, True, True, False]),  # 75% active
                "loyalty_tier": random.choice(["bronze", "silver", "gold", "platinum"]),
                "marketing_opt_in": random.choice([True, False]),
                "source": random.choice(
                    ["organic", "paid_search", "social", "email", "referral", "direct"]
                ),
            }
        )
    return users


def generate_products(n: int) -> list[dict[str, Any]]:
    """Generate synthetic product catalog"""
    categories = [
        "Electronics",
        "Clothing",
        "Home & Garden",
        "Sports & Outdoors",
        "Beauty & Personal Care",
        "Books",
        "Toys & Games",
        "Automotive",
        "Health & Wellness",
        "Pet Supplies",
    ]
    brands = [fake.company() for _ in range(50)]

    products = []
    for _ in range(n):
        product_id = str(uuid.uuid4())
        category = random.choice(categories)
        created_at = fake.date_time_between(start_date="-3y", end_date="-6m")
        cost = round(random.uniform(2.0, 1500.0), 2)
        products.append(
            {
                "product_id": product_id,
                "sku": f"SKU-{fake.unique.bothify(text='??####')}",
                "name": fake.catch_phrase(),
                "description": fake.text(max_nb_chars=500),
                "category": category,
                "subcategory": fake.word(),
                "brand": random.choice(brands),
                # Price is a markup on cost (margin between 20% and 150%)
                "price": round(cost * random.uniform(1.2, 2.5), 2),
                "cost": cost,
                "weight_kg": round(random.uniform(0.01, 50.0), 3),
                "dimensions_cm": {
                    "length": round(random.uniform(1, 100), 1),
                    "width": round(random.uniform(1, 100), 1),
                    "height": round(random.uniform(1, 100), 1),
                },
                "color": fake.color_name(),
                "size": random.choice(["XS", "S", "M", "L", "XL", "XXL", "One Size", "N/A"]),
                "tags": [fake.word() for _ in range(random.randint(0, 5))],
                "is_active": random.choice([True, True, True, False]),
                "created_at": created_at.isoformat(),
                "updated_at": fake.date_time_between(
                    start_date=created_at, end_date="now"
                ).isoformat(),
            }
        )
    return products


def generate_orders(users: list[dict], products: list[dict], n: int) -> list[dict[str, Any]]:
    """Generate synthetic order data"""
    orders = []
    order_items = []
    statuses = [
        "pending",
        "confirmed",
        "processing",
        "shipped",
        "delivered",
        "cancelled",
        "returned",
    ]
    payment_methods = [
        "credit_card",
        "debit_card",
        "paypal",
        "apple_pay",
        "google_pay",
        "bank_transfer",
        "gift_card",
    ]

    for _ in range(n):
        order_id = str(uuid.uuid4())
        user = random.choice(users)
        order_date = fake.date_time_between(start_date="-1y", end_date="now")
        num_items = random.randint(1, 10)
        selected_products = random.sample(products, min(num_items, len(products)))

        subtotal = 0
        for product in selected_products:
            quantity = random.randint(1, 5)
            unit_price = product["price"]
            discount = round(random.uniform(0, 0.3) * unit_price, 2) if random.random() < 0.2 else 0
            line_total = round((unit_price - discount) * quantity, 2)
            subtotal += line_total

            order_items.append(
                {
                    "order_item_id": str(uuid.uuid4()),
                    "order_id": order_id,
                    "product_id": product["product_id"],
                    "quantity": quantity,
                    "unit_price": unit_price,
                    "discount": discount,
                    "line_total": line_total,
                }
            )

        tax = round(subtotal * 0.08, 2)
        shipping = round(random.uniform(0, 25), 2) if subtotal < 100 else 0
        total = round(subtotal + tax + shipping, 2)

        status = random.choices(statuses, weights=[0.05, 0.10, 0.15, 0.20, 0.35, 0.10, 0.05])[0]

        orders.append(
            {
                "order_id": order_id,
                "user_id": user["user_id"],
                "order_date": order_date.isoformat(),
                "status": status,
                "payment_method": random.choice(payment_methods),
                "payment_status": random.choice(["pending", "completed", "failed", "refunded"]),
                "subtotal": round(subtotal, 2),
                "tax": tax,
                "shipping": shipping,
                "total": total,
                "currency": "USD",
                "shipping_address": user["address"],
                "billing_address": user["address"],
                "notes": fake.text(max_nb_chars=200) if random.random() < 0.1 else None,
                "created_at": order_date.isoformat(),
                "updated_at": fake.date_time_between(
                    start_date=order_date, end_date="now"
                ).isoformat(),
            }
        )

    return orders, order_items


def generate_inventory(products: list[dict], n: int) -> list[dict[str, Any]]:
    """Generate synthetic inventory data"""
    warehouses = [
        {
            "warehouse_id": "WH-001",
            "name": "East Coast Distribution Center",
            "location": "New Jersey, USA",
        },
        {
            "warehouse_id": "WH-002",
            "name": "West Coast Distribution Center",
            "location": "California, USA",
        },
        {"warehouse_id": "WH-003", "name": "Central Distribution Center", "location": "Texas, USA"},
        {
            "warehouse_id": "WH-004",
            "name": "European Distribution Center",
            "location": "Netherlands, EU",
        },
        {
            "warehouse_id": "WH-005",
            "name": "Asia-Pacific Distribution Center",
            "location": "Singapore",
        },
    ]

    inventory = []
    for _ in range(n):
        product = random.choice(products)
        warehouse = random.choice(warehouses)
        quantity_on_hand = random.randint(0, 1000)
        inventory.append(
            {
                "inventory_id": str(uuid.uuid4()),
                "product_id": product["product_id"],
                "warehouse_id": warehouse["warehouse_id"],
                "warehouse_name": warehouse["name"],
                "quantity_on_hand": quantity_on_hand,
                # Reserved can never exceed what is on hand
                "quantity_reserved": random.randint(0, quantity_on_hand),
                "quantity_available": 0,  # Will be calculated
                "reorder_point": random.randint(10, 100),
                "reorder_quantity": random.randint(50, 500),
                "last_restocked": fake.date_time_between(
                    start_date="-6m", end_date="now"
                ).isoformat(),
                "last_counted": fake.date_time_between(
                    start_date="-30d", end_date="now"
                ).isoformat(),
                "bin_location": f"A{random.randint(1, 50)}-B{random.randint(1, 20)}-{random.randint(1, 10)}",
                "status": random.choice(["in_stock", "low_stock", "out_of_stock", "discontinued"]),
                "created_at": fake.date_time_between(start_date="-1y", end_date="now").isoformat(),
                "updated_at": fake.date_time_between(start_date="-7d", end_date="now").isoformat(),
            }
        )

    # Calculate available quantity
    for item in inventory:
        item["quantity_available"] = max(0, item["quantity_on_hand"] - item["quantity_reserved"])

    return inventory


def save_to_parquet(data: list[dict], filepath: str, partition_cols: list[str] = None):
    """Save data to Parquet format"""
    df = pd.DataFrame(data)
    table = pa.Table.from_pandas(df)
    if partition_cols:
        pq.write_to_dataset(table, root_path=filepath, partition_cols=partition_cols)
    else:
        pq.write_table(table, filepath)


def save_to_json(data: list[dict], filepath: str):
    """Save data to JSON Lines format"""
    with open(filepath, "w") as f:
        for record in data:
            f.write(json.dumps(record) + "\n")


def main():
    print("Starting Bronze Layer Data Generation...")
    print(f"Output directory: {OUTPUT_DIR}")

    # Ensure output directories exist. Created here (not at import time) so
    # the module can be imported in tests/CI without filesystem write access.
    for subdir in ("users", "products", "orders", "inventory"):
        os.makedirs(os.path.join(OUTPUT_DIR, subdir), exist_ok=True)

    # Generate data
    print(f"\nGenerating {NUM_USERS} users...")
    users = generate_users(NUM_USERS)

    print(f"Generating {NUM_PRODUCTS} products...")
    products = generate_products(NUM_PRODUCTS)

    print(f"Generating {NUM_ORDERS} orders...")
    orders, order_items = generate_orders(users, products, NUM_ORDERS)

    print(f"Generating {NUM_INVENTORY_RECORDS} inventory records...")
    inventory = generate_inventory(products, NUM_INVENTORY_RECORDS)

    # Save Users - single Parquet file (small dataset; partitioning would
    # create one directory per timestamp and break single-file consumers)
    print("\nSaving users to Parquet...")
    save_to_parquet(users, os.path.join(OUTPUT_DIR, "users", "users.parquet"))
    # Also save as JSON for flexibility
    save_to_json(users, os.path.join(OUTPUT_DIR, "users", "users.jsonl"))

    # Save Products
    print("Saving products to Parquet...")
    save_to_parquet(products, os.path.join(OUTPUT_DIR, "products", "products.parquet"))
    save_to_json(products, os.path.join(OUTPUT_DIR, "products", "products.jsonl"))

    # Save Orders - single Parquet file (see note above on users)
    print("Saving orders to Parquet...")
    save_to_parquet(orders, os.path.join(OUTPUT_DIR, "orders", "orders.parquet"))
    save_to_json(orders, os.path.join(OUTPUT_DIR, "orders", "orders.jsonl"))

    # Save Order Items
    print("Saving order items to Parquet...")
    save_to_parquet(order_items, os.path.join(OUTPUT_DIR, "orders", "order_items.parquet"))
    save_to_json(order_items, os.path.join(OUTPUT_DIR, "orders", "order_items.jsonl"))

    # Save Inventory
    print("Saving inventory to Parquet...")
    save_to_parquet(inventory, os.path.join(OUTPUT_DIR, "inventory", "inventory.parquet"))
    save_to_json(inventory, os.path.join(OUTPUT_DIR, "inventory", "inventory.jsonl"))

    # Generate metadata file
    metadata = {
        "generation_timestamp": datetime.now().isoformat(),
        "record_counts": {
            "users": len(users),
            "products": len(products),
            "orders": len(orders),
            "order_items": len(order_items),
            "inventory": len(inventory),
        },
        "date_ranges": {
            "users": {
                "min_created": min(u["created_at"] for u in users),
                "max_created": max(u["created_at"] for u in users),
            },
            "orders": {
                "min_order_date": min(o["order_date"] for o in orders),
                "max_order_date": max(o["order_date"] for o in orders),
            },
        },
        "schema_version": "1.0",
    }

    with open(os.path.join(OUTPUT_DIR, "generation_metadata.json"), "w") as f:
        json.dump(metadata, f, indent=2)

    print("\n" + "=" * 50)
    print("BRONZE LAYER DATA GENERATION COMPLETE")
    print("=" * 50)
    print(f"Users: {len(users):,}")
    print(f"Products: {len(products):,}")
    print(f"Orders: {len(orders):,}")
    print(f"Order Items: {len(order_items):,}")
    print(f"Inventory Records: {len(inventory):,}")
    print(f"\nData saved to: {OUTPUT_DIR}")


if __name__ == "__main__":
    main()
