# Ray Data Processing on SageMaker

Lightweight abstraction over SageMaker SDK for distributed Ray data processing.

## Overview

Write a processing function, call `.run()` - that's it. The abstraction handles Ray setup, SageMaker orchestration, and S3 data flow.

## Usage

```python
from runner.ray_processor import RayDataProcessor

def process_batch(batch_df):
    # Your processing logic here
    batch_df['new_column'] = batch_df['old_column'] * 2
    return batch_df

processor = RayDataProcessor()
processor.run(
    process_function=process_batch,
    input_s3_directory="s3://bucket/input/",
    output_s3_directory="s3://bucket/output/",
    instance_type="ml.c5.2xlarge",
    instance_count=4,
    batch_size=1000
)
```

## What it does

- **Shards data** across instances automatically (SageMaker ShardedByS3Key)
- **Runs Ray locally** on each instance for CPU parallelization  
- **Applies your function** to batches in parallel
- **Saves results** to S3 (Parquet + CSV sample + summary)

## Files

- `runner/ray_processor.py` - Main abstraction
- `runner/config.py` - IAM role and settings
- `container/` - Generic Ray container (build once, reuse)
- `example.py` - Simple processing example
- `example2.py` - Complex sales processing example

## Setup

1. **Build container**: `cd container && ./build_and_push.sh`
2. **Write function**: Define your batch processing logic
3. **Run job**: Call `processor.run()` with your function

## Architecture

- **Container**: Generic Ray environment (no bundled code)
- **Function serialization**: Extracts your function source code
- **Script generation**: Creates processing script dynamically
- **SageMaker execution**: Uploads script, runs distributed job

Data flow: S3 → SageMaker instances → Ray processing → S3 results