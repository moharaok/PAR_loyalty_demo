# PAR Retail - Loyalty Rewards Platform

Application services for the PAR Retail loyalty rewards system.

## Services

| Service | Description |
|---------|-------------|
| `sidekiq-worker` | Background job processor for loyalty sync operations |
| `loyalty-rewards-service` | Handles GetRewardsRequest from pump terminals |
| `rabbitmq-listener` | Processes messages from loyalty.rewards.process queue |

## Architecture

All services connect to a shared ElastiCache Redis cluster for session storage and job queuing.

- **sidekiq-worker** enqueues `loyalty_nightly_sync` jobs for cross-region member data synchronization
- **loyalty-rewards-service** reads/writes loyalty sessions for real-time pump terminal requests
- **rabbitmq-listener** writes processed reward calculation results to Redis

## Configuration

Environment variables:
- `REDIS_HOST` - ElastiCache endpoint
- `REDIS_PORT` - Redis port (default: 6379)
- `AWS_REGION` - AWS region (default: us-east-1)
- `ENVIRONMENT` - Deployment environment (default: production)

## Dependencies

```
redis>=5.0
boto3>=1.34
```
