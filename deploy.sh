#!/bin/bash
set -e

STACK_NAME="par-retail-loyalty-platform"
REGION="us-east-1"
VPC_ID="vpc-0a177094a82a7236e"
SUBNET_IDS="subnet-0924f4e6067cf4c77,subnet-08dfd34323e4cda9a"
ENV="production"
CLUSTER_NAME="${ENV}-loyalty-platform"

echo "============================================"
echo "PAR Retail - Loyalty Platform Deployment"
echo "============================================"
echo ""

# Step 1: Deploy CloudFormation
echo "[1/3] Deploying CloudFormation stack..."
aws cloudformation deploy \
  --stack-name $STACK_NAME \
  --template-file cfn-redis-incident-demo.yaml \
  --parameter-overrides \
    VpcId=$VPC_ID \
    SubnetIds=$SUBNET_IDS \
    Environment=$ENV \
  --capabilities CAPABILITY_NAMED_IAM \
  --region $REGION \
  --no-fail-on-empty-changeset

echo "  Waiting for stack to complete..."
aws cloudformation wait stack-create-complete --stack-name $STACK_NAME --region $REGION 2>/dev/null || true

# Get outputs
REDIS_ENDPOINT=$(aws cloudformation describe-stacks --stack-name $STACK_NAME --region $REGION \
  --query "Stacks[0].Outputs[?OutputKey=='RedisEndpoint'].OutputValue" --output text)
POD_ROLE_ARN=$(aws cloudformation describe-stacks --stack-name $STACK_NAME --region $REGION \
  --query "Stacks[0].Outputs[?OutputKey=='PodRoleArn'].OutputValue" --output text)

echo "  Redis endpoint: $REDIS_ENDPOINT"
echo "  Pod role ARN: $POD_ROLE_ARN"

# Step 2: Configure kubectl
echo ""
echo "[2/3] Configuring kubectl..."
aws eks update-kubeconfig --name $CLUSTER_NAME --region $REGION
echo "  Waiting for nodes..."
kubectl wait --for=condition=Ready nodes --all --timeout=300s

# Step 3: Deploy application pods
echo ""
echo "[3/3] Deploying application pods..."

kubectl apply -f k8s/05-metrics-server.yaml
sed "s|\${REDIS_ENDPOINT}|${REDIS_ENDPOINT}|g" k8s/00-namespace.yaml | kubectl apply -f -
sed "s|\${POD_ROLE_ARN}|${POD_ROLE_ARN}|g" k8s/01-serviceaccount.yaml | kubectl apply -f -
kubectl apply -f k8s/02-sidekiq-worker.yaml
kubectl apply -f k8s/03-loyalty-rewards-service.yaml
kubectl apply -f k8s/04-rabbitmq-listener.yaml

echo ""
echo "============================================"
echo "Deployment complete!"
echo "============================================"
echo ""
echo "Redis: $REDIS_ENDPOINT (cache.t3.micro, 512MB)"
echo "EKS:   $CLUSTER_NAME"
echo ""
echo "The sidekiq-worker will fill Redis in ~15-20 minutes."
echo "Once Redis hits 100%, the alarm fires automatically."
echo ""
echo "Cleanup:"
echo "  kubectl delete namespace loyalty"
echo "  aws cloudformation delete-stack --stack-name $STACK_NAME --region $REGION"
