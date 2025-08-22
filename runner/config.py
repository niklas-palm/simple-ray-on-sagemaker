"""
Configuration for RayDataProcessor.
Users can modify these settings as needed.
"""

# SageMaker execution role (same as used in distributed/ examples)
SAGEMAKER_ROLE = "arn:aws:iam::441825564306:role/AmazonSageMaker-ExecutionRole-Ray"

# Default AWS region
DEFAULT_REGION = "us-west-2"

# Default ECR repository name for the container
CONTAINER_REPOSITORY = "ray-data-processing"

# Container settings
DEFAULT_VOLUME_SIZE_GB = 50