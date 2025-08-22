#!/bin/bash
set -e

# Configuration
REGION="us-west-2"
REPOSITORY_NAME="ray-data-processing"
IMAGE_TAG="latest"

# Get AWS account ID
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
IMAGE_URI="${ACCOUNT_ID}.dkr.ecr.${REGION}.amazonaws.com/${REPOSITORY_NAME}:${IMAGE_TAG}"

echo "🏗️  Building and pushing Ray Data Processing container..."
echo "📍 Region: $REGION"
echo "📦 Repository: $REPOSITORY_NAME"
echo "🏷️  Image URI: $IMAGE_URI"

# Create ECR repository if it doesn't exist
echo "📋 Creating ECR repository if needed..."
aws ecr create-repository --repository-name $REPOSITORY_NAME --region $REGION 2>/dev/null || echo "Repository already exists"

# Login to ECR
echo "🔐 Logging in to ECR..."
aws ecr get-login-password --region $REGION | docker login --username AWS --password-stdin $ACCOUNT_ID.dkr.ecr.$REGION.amazonaws.com

# Build Docker image for AMD64 (SageMaker architecture)
echo "🏗️  Building Docker image for linux/amd64 (SageMaker)..."
docker build --platform linux/amd64 -t $REPOSITORY_NAME .

# Tag image
echo "🏷️  Tagging image..."
docker tag $REPOSITORY_NAME:latest $IMAGE_URI

# Push image
echo "📤 Pushing image to ECR..."
docker push $IMAGE_URI

echo "✅ Successfully built and pushed image!"
echo "📦 Image URI: $IMAGE_URI"
echo ""
echo "🔗 Use this image URI in your SageMaker processing jobs"