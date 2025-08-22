# Generic Ray Data Processing Container for SageMaker
# Container is built once and reused - processing scripts uploaded at runtime
FROM python:3.9-slim

# Install system dependencies
RUN apt-get update && apt-get install -y \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Create directories for SageMaker
RUN mkdir -p /opt/ml/processing/input /opt/ml/processing/output \
    /opt/ml/input /opt/ml/model /opt/ml/output \
    /opt/ml/code

# Set working directory where SageMaker uploads code
WORKDIR /opt/ml/code

# Set environment variables
ENV PYTHONUNBUFFERED=1

# SageMaker will override this with the uploaded script
CMD ["python"]