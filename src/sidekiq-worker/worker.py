import redis
import json
import time
import random
import os
import boto3
from datetime import datetime, timezone

# Configuration
REDIS_HOST = os.environ.get('REDIS_HOST', 'localhost')
REDIS_PORT = int(os.environ.get('REDIS_PORT', 6379))
AWS_REGION = os.environ.get('AWS_REGION', 'us-east-1')
ENVIRONMENT = os.environ.get('ENVIRONMENT', 'production')
QUEUE_NAME = 'loyalty_nightly_sync'
BATCH_SIZE = 5000

# Clients
cw = boto3.client('cloudwatch', region_name=AWS_REGION)
logs_client = boto3.client('logs', region_name=AWS_REGION)
log_group = f'/aws/eks/{ENVIRONMENT}/sidekiq-worker'


def create_log_stream():
    stream = f'sidekiq-worker/{datetime.now(timezone.utc).strftime("%Y%m%d")}'
    try:
        logs_client.create_log_stream(logGroupName=log_group, logStreamName=stream)
    except:
        pass
    return stream


def publish_memory_metric(r):
    """Publish Redis memory utilization to CloudWatch"""
    info = r.info('memory')
    used = info.get('used_memory', 0)
    max_mem = info.get('maxmemory', 1) or info.get('total_system_memory', 1)
    pct = (used / max_mem) * 100 if max_mem > 0 else 0
    cw.put_metric_data(
        Namespace=f'PAR/{ENVIRONMENT}/ElastiCache',
        MetricData=[{
            'MetricName': 'DatabaseMemoryUsagePercentage',
            'Value': min(100, pct),
            'Unit': 'Percent',
            'Dimensions': [{'Name': 'ReplicationGroupId', 'Value': f'{ENVIRONMENT}-loyalty-redis'}]
        }]
    )
    return pct


def enqueue_nightly_sync_jobs(r, stream):
    """
    Enqueue loyalty_nightly_sync jobs into Redis.
    This runs as part of the nightly batch process to sync loyalty
    member data across regional stores.
    """
    batch = 0
    while True:
        pipe = r.pipeline()
        for i in range(BATCH_SIZE):
            payload = json.dumps({
                'class': 'LoyaltyNightlySyncWorker',
                'args': [random.randint(1, 999999)],
                'queue': QUEUE_NAME,
                'created_at': time.time()
            })
            pipe.rpush(f'queue:{QUEUE_NAME}', payload)

        try:
            pipe.execute()
        except (redis.exceptions.ResponseError, redis.exceptions.OutOfMemoryError) as e:
            if 'OOM' in str(e) or 'maxmemory' in str(e) or isinstance(e, redis.exceptions.OutOfMemoryError):
                print(f'Redis OOM - queue full at batch {batch}', flush=True)
                log_event = json.dumps({
                    'level': 'ERROR',
                    'service': 'sidekiq-worker',
                    'msg': f'Redis OOM: {e}',
                    'queue': QUEUE_NAME,
                    'batch': batch,
                    'timestamp': datetime.now(timezone.utc).isoformat()
                })
                try:
                    logs_client.put_log_events(
                        logGroupName=log_group,
                        logStreamName=stream,
                        logEvents=[{'timestamp': int(time.time() * 1000), 'message': log_event}]
                    )
                except:
                    pass
                try:
                    publish_memory_metric(r)
                except:
                    pass
                time.sleep(30)
                continue
            raise

        batch += 1
        queue_size = r.llen(f'queue:{QUEUE_NAME}')

        # Log queue stats
        log_event = json.dumps({
            'level': 'INFO',
            'service': 'sidekiq-worker',
            'msg': 'Queue stats',
            'queue': QUEUE_NAME,
            'size': queue_size,
            'latency_seconds': batch * 45,
            'scheduled': queue_size + random.randint(1000, 5000),
            'timestamp': datetime.now(timezone.utc).isoformat()
        })
        try:
            logs_client.put_log_events(
                logGroupName=log_group,
                logStreamName=stream,
                logEvents=[{'timestamp': int(time.time() * 1000), 'message': log_event}]
            )
        except:
            pass

        pct = publish_memory_metric(r)
        print(f'Batch {batch}: queue_size={queue_size}, memory={pct:.1f}%', flush=True)
        time.sleep(2)


if __name__ == '__main__':
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    print(f'Connected to Redis at {REDIS_HOST}', flush=True)
    print(f'Starting {QUEUE_NAME} job enqueue...', flush=True)
    stream = create_log_stream()
    enqueue_nightly_sync_jobs(r, stream)
