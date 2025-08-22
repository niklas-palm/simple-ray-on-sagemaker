"""
Simple Ray Data Processor for SageMaker.
Users write their processing function and call .run()
"""

import boto3
import tempfile
import os
from datetime import datetime
from sagemaker import Session
from sagemaker.processing import ScriptProcessor, ProcessingInput, ProcessingOutput
from .config import SAGEMAKER_ROLE, DEFAULT_REGION, CONTAINER_REPOSITORY, DEFAULT_VOLUME_SIZE_GB

class RayDataProcessor:
    """
    Simple Ray data processor for SageMaker.
    
    Usage:
        def my_process_function(batch_df):
            # Your processing logic here
            batch_df['new_column'] = batch_df['old_column'] * 2
            return batch_df
        
        processor = RayDataProcessor()
        processor.run(
            process_function=my_process_function,
            input_s3_directory="s3://my-bucket/input-data/",
            output_s3_directory="s3://my-bucket/output/",
            instance_type="ml.c5.2xlarge",
            instance_count=4,
            batch_size=1000
        )
    """
    
    def __init__(self, region=None):
        """Initialize the processor"""
        self.region = region or DEFAULT_REGION
        self.session = Session(boto3.Session(region_name=self.region))
        
        # Pre-built container image
        account_id = boto3.client('sts', region_name=self.region).get_caller_identity()['Account']
        self.image_uri = f"{account_id}.dkr.ecr.{self.region}.amazonaws.com/{CONTAINER_REPOSITORY}:latest"
        
        # Use configured SageMaker execution role
        self.role = SAGEMAKER_ROLE
    
    def run(self, 
            process_function,
            input_s3_directory,
            output_s3_directory,
            instance_type="ml.c5.2xlarge",
            instance_count=2,
            batch_size=1000,
            job_name=None,
            wait=True):
        """
        Run Ray data processing job.
        
        Args:
            process_function (callable): Function to apply to each batch
            input_s3_directory (str): S3 directory with CSV files
            output_s3_directory (str): S3 directory for output
            instance_type (str): Instance type
            instance_count (int): Number of instances
            batch_size (int): Batch size for processing
            job_name (str, optional): Job name
            wait (bool): Wait for completion
            
        Returns:
            str: Job name
        """
        
        # Generate job name if not provided
        if job_name is None:
            timestamp = datetime.now().strftime("%Y%m%d-%H%M%S")
            job_name = f"ray-processing-{timestamp}"
        
        print(f"🚀 Ray Data Processing")
        print(f"📥 Input: {input_s3_directory}")
        print(f"📤 Output: {output_s3_directory}")
        print(f"🖥️  {instance_count}x {instance_type}")
        print(f"📦 Batch size: {batch_size:,}")
        
        # Create processor
        processor = ScriptProcessor(
            image_uri=self.image_uri,
            command=["python3"],
            instance_type=instance_type,
            instance_count=instance_count,
            base_job_name="ray-processing",
            role=self.role,
            max_runtime_in_seconds=3600,
            volume_size_in_gb=DEFAULT_VOLUME_SIZE_GB,
            sagemaker_session=self.session
        )
        
        # Inputs and outputs
        inputs = [ProcessingInput(
            source=input_s3_directory,
            destination="/opt/ml/processing/input",
            s3_data_distribution_type="ShardedByS3Key"
        )]
        
        outputs = [ProcessingOutput(
            source="/opt/ml/processing/output",
            destination=output_s3_directory
        )]
        
        # Serialize the processing function and create a temporary script
        temp_script = self._create_processing_script(process_function, batch_size)
        
        try:
            # Run job with the temporary script (no arguments needed)
            processor.run(
                code=temp_script,
                inputs=inputs,
                outputs=outputs,
                wait=wait,
                job_name=job_name
            )
        finally:
            # Clean up temporary script
            if os.path.exists(temp_script):
                os.remove(temp_script)
        
        return job_name
    
    def _create_processing_script(self, process_function, batch_size):
        """Create a temporary processing script with the user's function"""
        
        # Get the function source code
        import inspect
        func_source = inspect.getsource(process_function)
        func_name = process_function.__name__
        
        # Create the complete processing script
        script_content = f'''#!/usr/bin/env python3
"""
Ray Data Processing Script - Generated dynamically
"""

import os
import json
import logging
from datetime import datetime
import ray
import pandas as pd
import glob

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# User's processing function
{func_source}

def get_instance_index():
    """Get current instance index from SageMaker resource config"""
    try:
        with open('/opt/ml/config/resourceconfig.json', 'r') as f:
            config = json.load(f)
        current_host = config['current_host']
        hosts = config['hosts']
        return hosts.index(current_host)
    except:
        return 0

def setup_ray():
    """Setup Ray for local processing on this instance"""
    logger.info("Setting up Ray for local processing...")
    
    num_cpus = os.cpu_count()
    logger.info(f"Detected {{num_cpus}} CPUs")
    
    ray.init(
        num_cpus=num_cpus,
        include_dashboard=False,
        ignore_reinit_error=True
    )
    
    cluster_resources = ray.cluster_resources()
    logger.info(f"Ray initialized with resources: {{cluster_resources}}")
    return num_cpus

def get_input_files(input_directory):
    """Get CSV files from SageMaker input directory"""
    if not os.path.exists(input_directory):
        raise ValueError(f"Input directory {{input_directory}} not found")
    
    csv_files = glob.glob(os.path.join(input_directory, "**", "*.csv"), recursive=True)
    
    if not csv_files:
        raise ValueError(f"No CSV files found in {{input_directory}}")
    
    logger.info(f"Found {{len(csv_files)}} CSV files assigned to this instance")
    for f in csv_files[:5]:
        file_size = os.path.getsize(f) / (1024*1024)  # MB
        logger.info(f"  - {{os.path.basename(f)}} ({{file_size:.1f}} MB)")
    if len(csv_files) > 5:
        logger.info(f"  ... and {{len(csv_files) - 5}} more files")
    
    return csv_files

def save_local_results(processed_ds, output_directory, total_rows, input_files_count):
    """Save processed results to local output directory"""
    instance_idx = get_instance_index()
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    
    # Create instance-specific directory
    instance_dir = f"{{output_directory}}/instance_{{instance_idx}}"
    os.makedirs(instance_dir, exist_ok=True)
    
    # Save as Parquet in instance directory
    parquet_path = f"{{instance_dir}}/processed_data_{{timestamp}}.parquet"
    logger.info(f"Saving processed data to: {{parquet_path}}")
    processed_ds.write_parquet(parquet_path)
    
    # Save sample as CSV in instance directory
    csv_sample_path = f"{{instance_dir}}/sample_{{timestamp}}.csv"
    logger.info(f"Saving sample to: {{csv_sample_path}}")
    sample_ds = processed_ds.limit(100)  # Small sample for inspection
    sample_ds.write_csv(csv_sample_path)
    
    # Save processing summary in instance directory (consistent location)
    summary = {{
        "instance_index": instance_idx,
        "total_rows_processed": total_rows,
        "input_files_count": input_files_count,
        "processing_completed_at": datetime.now().isoformat(),
        "parquet_output": f"processed_data_{{timestamp}}.parquet",
        "csv_sample_output": f"sample_{{timestamp}}.csv",
        "ray_resources_used": dict(ray.cluster_resources())
    }}
    
    summary_file = f"{{instance_dir}}/processing_summary.json"
    with open(summary_file, 'w') as f:
        json.dump(summary, f, indent=2)
    
    logger.info(f"Processing summary saved to: {{summary_file}}")

def main():
    # Fixed SageMaker paths
    input_directory = "/opt/ml/processing/input"
    output_directory = "/opt/ml/processing/output"
    batch_size = {batch_size}
    
    logger.info("🚀 Starting Ray data processing...")
    logger.info(f"📥 Input directory: {{input_directory}}")
    logger.info(f"📤 Output directory: {{output_directory}}")
    logger.info(f"📦 Batch size: {{batch_size}}")
    
    # Get input files
    csv_files = get_input_files(input_directory)
    
    # Setup Ray
    num_cpus = setup_ray()
    parallelism = num_cpus * 4
    logger.info(f"Using parallelism: {{parallelism}} tasks across {{num_cpus}} CPUs")
    
    try:
        # Load data with Ray Data
        logger.info("📖 Loading data with Ray Data...")
        ds = ray.data.read_csv(csv_files, parallelism=parallelism)
        
        # Process data using user's function
        logger.info(f"⚙️ Processing data with {{'{func_name}'}} function...")
        processed_ds = ds.map_batches(
            {func_name},
            batch_size=batch_size,
            batch_format="pandas"
        )
        
        # Get total count
        logger.info("🔢 Counting processed rows...")
        total_rows = processed_ds.count()
        logger.info(f"📈 Processed {{total_rows:,}} rows on this instance")
        
        # Save results to local output directory
        logger.info("💾 Saving results...")
        save_local_results(processed_ds, output_directory, total_rows, len(csv_files))
        
        logger.info("✅ Processing completed successfully!")
        
    except Exception as e:
        logger.error(f"❌ Processing failed: {{e}}")
        raise
    
    finally:
        try:
            ray.shutdown()
        except:
            pass

if __name__ == "__main__":
    main()
'''
        
        # Write to temporary file
        temp_file = tempfile.NamedTemporaryFile(mode='w', suffix='.py', delete=False)
        temp_file.write(script_content)
        temp_file.close()
        
        return temp_file.name
    
    def list_recent_jobs(self, limit=10):
        """List recent processing jobs"""
        sm_client = boto3.client('sagemaker', region_name=self.region)
        
        response = sm_client.list_processing_jobs(
            SortBy='CreationTime',
            SortOrder='Descending',
            MaxResults=limit
        )
        
        print(f"📋 Recent Ray Processing Jobs:")
        for job in response['ProcessingJobSummaries']:
            status = job['ProcessingJobStatus']
            name = job['ProcessingJobName']
            created = job['CreationTime'].strftime('%Y-%m-%d %H:%M')
            
            status_emoji = {
                'InProgress': '🔄',
                'Completed': '✅',
                'Failed': '❌',
                'Stopped': '🛑'
            }.get(status, '❓')
            
            print(f"  {status_emoji} {name} - {status} ({created})")
    
