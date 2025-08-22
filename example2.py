#!/usr/bin/env python3
"""
Complex sales data processing example with RayDataProcessor.
"""

import pandas as pd
from datetime import datetime
from runner.ray_processor import RayDataProcessor

def process_sales_batch(batch):
    """Full sales data processing with business features."""
    
    category_margins = {
        "Electronics": 0.25, "Clothing": 0.35, "Home & Garden": 0.30,
        "Books": 0.20, "Sports": 0.28, "Toys": 0.32,
        "Health & Beauty": 0.40, "Automotive": 0.22,
        "Food & Beverage": 0.15, "Office": 0.30,
    }

    batch["profit_margin"] = batch["product_category"].map(category_margins).fillna(0.25)
    batch["profit_amount"] = round(batch["total_amount"] * batch["profit_margin"], 2)

    def categorize_customer(amount):
        if amount >= 500: return "High Value"
        elif amount >= 100: return "Medium Value"
        else: return "Low Value"

    batch["customer_segment"] = batch["total_amount"].apply(categorize_customer)

    batch["transaction_date"] = pd.to_datetime(batch["transaction_date"])
    batch["day_of_week"] = batch["transaction_date"].dt.day_name()
    batch["month"] = batch["transaction_date"].dt.month
    batch["quarter"] = batch["transaction_date"].dt.quarter
    batch["is_weekend"] = batch["transaction_date"].dt.dayofweek >= 5

    if "store_location" in batch.columns:
        region_map = {
            "New York, NY": "Northeast", "Boston, MA": "Northeast", "Philadelphia, PA": "Northeast",
            "Los Angeles, CA": "West", "San Diego, CA": "West", "San Francisco, CA": "West",
            "Chicago, IL": "Midwest", "Columbus, OH": "Midwest", "Indianapolis, IN": "Midwest",
            "Houston, TX": "South", "Dallas, TX": "South", "Austin, TX": "South",
        }
        batch["region"] = batch["store_location"].map(region_map).fillna("Other")

    if "unit_price" in batch.columns:
        batch["price_tier"] = pd.cut(
            batch["unit_price"],
            bins=[0, 50, 200, 500, float("inf")],
            labels=["Budget", "Mid-Range", "Premium", "Luxury"],
        )

    if "quantity" in batch.columns:
        batch["revenue_per_unit"] = batch["total_amount"] / batch["quantity"]
        batch["profit_per_unit"] = batch["profit_amount"] / batch["quantity"]

    batch["processed_at"] = datetime.now().isoformat()
    batch = batch[batch["total_amount"] > 0]
    batch = batch.dropna(subset=["customer_id", "product_category"])

    return batch

if __name__ == "__main__":
    processor = RayDataProcessor()

    timestamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    job_name = f"sales-processing-{timestamp}"

    processor.run(
        process_function=process_sales_batch,
        input_s3_directory="s3://ml1313/ray/inputdata/chunked",
        output_s3_directory="s3://ml1313/ray/output-sales/",
        instance_type="ml.c5.2xlarge",
        instance_count=4,
        batch_size=1000,
        job_name=job_name,
        wait=False,
    )

    print(f"✅ Job submitted: {job_name}")