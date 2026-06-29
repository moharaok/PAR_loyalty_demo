# DevOps Agent Demo - Redis Memory Incident Simulation

Simulates the exact scenario from Marty's email: an ElastiCache Redis memory exhaustion causing a cascade of latency spikes, application OOM errors, and pod autoscaling.

## What Gets Created

| Resource | Purpose |
|----------|---------|
| EKS Cluster (`production-loyalty-platform`) | Runs the application workloads |
| EKS Node Group (2x t3.medium) | Worker nodes for pods |
| ElastiCache Redis (2-node replication group) | Production Redis with `noeviction` policy |
| 3 Application Pods | sidekiq-worker, loyalty-rewards-service, rabbitmq-listener |
| 3 CloudWatch Log Groups | `/aws/eks/production/` prefixed application logs |
| 3 CloudWatch Alarms | Redis memory (95%), latency (9s), HPA maxed (10 pods) |
| CloudWatch Dashboard | Single-pane view of the incident |

## Deployment

```bash
./deploy.sh
```

This will:
1. Deploy CloudFormation (EKS + Redis + Alarms) — ~15 min for EKS
2. Configure kubectl
3. Set up IRSA (IAM Roles for Service Accounts)
4. Deploy application pods

## How the Incident Works

Once deployed, the pods create a **real** incident cascade:

1. **sidekiq-worker** connects to Redis and continuously enqueues `loyalty_nightly_sync` jobs (500 per batch)
2. Redis memory grows from baseline toward 100% over ~30-60 minutes
3. When Redis hits `maxmemory` with `noeviction` policy, it rejects all writes
4. **loyalty-rewards-service** starts getting OOM errors on SET commands → latency spikes to 10s timeout
5. **rabbitmq-listener** can't write processed results → circuit breaker opens → HPA scales to max
6. CloudWatch alarms fire from real metric data published by the pods

## Running the Demo

### Step 1: Deploy and wait for incident to develop naturally (~30-60 min)

Or fire the alarm immediately:

```bash
aws cloudwatch set-alarm-state --alarm-name production-loyalty-redis-memory-critical --state-value ALARM --state-reason "Threshold Crossed: 3 datapoints [99.8, 99.9, 100.0] were >= threshold (95.0)" --region us-east-1
```

### Step 2: Reset alarms (between demo runs)

```bash
for alarm in production-loyalty-redis-memory-critical production-loyalty-GetRewardsRequest-p95-latency production-rabbitmq-listener-hpa-maxed; do
  aws cloudwatch set-alarm-state --alarm-name $alarm --state-value OK --state-reason "Reset" --region us-east-1
done
```

### Step 3: Flush Redis to reset the incident (optional)

```bash
kubectl exec -n loyalty deploy/sidekiq-worker -- redis-cli -h $REDIS_ENDPOINT FLUSHALL
```

## What the Agent Should Find

> **Root Cause**: A nightly scheduled Sidekiq job (`loyalty_nightly_sync`) enqueued ~510k jobs 
> that accumulated in Redis memory. With `noeviction` policy, once memory hit 100%, Redis 
> rejected all new writes, causing the loyalty service to timeout on GetRewardsRequest calls 
> (pegged at 10s ceiling). The RabbitMQ listener pods scaled to max (10) but couldn't drain 
> because downstream Redis was unresponsive.
>
> **Customer Impact**: GetRewardsRequest latency exceeded 9s starting at ~03:08 UTC.
> Approximately 1,700 loyalty transactions were missed during the incident window.
>
> **Remediation**: Dev team should review the nightly sync job batch size and implement 
> TTL on Sidekiq queue keys. Infra team should consider switching to `allkeys-lru` or 
> adding memory alerts at 80% for earlier warning.

## Cleanup

```bash
kubectl delete namespace loyalty
aws cloudformation delete-stack --stack-name par-retail-loyalty-platform --region us-east-1
```

## Cost Estimate

- EKS control plane: $0.10/hr
- EKS nodes (2x t3.medium): ~$0.084/hr
- ElastiCache (2x cache.t3.medium): ~$0.136/hr
- CloudWatch: minimal

**Estimated demo cost: ~$7.70/day** — delete the stack after the demo.
