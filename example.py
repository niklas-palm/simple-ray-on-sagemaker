#!/usr/bin/env python3
"""
Simple example showing how to use RayDataProcessor.
"""

from runner.ray_processor import RayDataProcessor

def process_sales_batch(batch_df):
    """Your custom processing logic goes here."""
    if "total_amount" in batch_df.columns and "quantity" in batch_df.columns:
        batch_df["price_per_unit"] = batch_df["total_amount"] / batch_df["quantity"]

    batch_df = batch_df.dropna()
    
    from datetime import datetime
    batch_df["processed_at"] = datetime.now().isoformat()

    return batch_df

if __name__ == "__main__":
    import time
    from datetime import datetime
    
    processor = RayDataProcessor()

    timestamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    job_name = f"simple-processing-{timestamp}"

    job_name = processor.run(
        process_function=process_sales_batch,
        input_s3_directory="s3://ml1313/ray/inputdata/chunked",
        output_s3_directory="s3://ml1313/ray/output-data-processing/",
        instance_type="ml.c5.2xlarge",
        instance_count=4,
        batch_size=1000,
        job_name=job_name,
        wait=False,
    )

    print(f"✅ Job submitted: {job_name}")
    
    print("\n⏳ Waiting 5 seconds...")
    time.sleep(5)
    
    processor.list_recent_jobs(limit=5)
