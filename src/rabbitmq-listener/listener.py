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
CIRCUIT_BREAKER_THRESHOLD = 10
CIRCUIT_BREAKER_RESET_MS = 30000

# Clients
cw = boto3.client('cloudwatch', region_name=AWS_REGION)
logs_client = boto3.client('logs', region_name=AWS_REGION)
log_group = f'/aws/eks/{ENVIRONMENT}/rabbitmq-listener'


def create_log_stream():
    stream = f'rabbitmq-listener/{datetime.now(timezone.utc).strftime("%Y%m%d")}'
    try:
        logs_client.create_log_stream(logGroupName=log_group, logStreamName=stream)
    except:
        pass
    return stream


def publish_replica_metric(replicas):
    cw.put_metric_data(
        Namespace=f'PAR/{ENVIRONMENT}/EKS',
        MetricData=[{
            'MetricName': 'RabbitMQListenerReplicaCount',
            'Value': replicas,
            'Unit': 'Count',
            'Dimensions': [{'Name': 'Deployment', 'Value': 'rabbitmq-listener'}]
        }]
    )


def process_messages(r, stream):
    """
    Consume messages from loyalty.rewards.process queue and write
    processed results to Redis. Uses circuit breaker pattern for
    downstream Redis failures. Buffers failed messages in memory
    for retry when circuit is open.
    """
    failures = 0
    circuit_open = False
    failed_message_buffer = []

    while True:
        try:
            if circuit_open:
                log_event = json.dumps({
                    'level': 'ERROR',
                    'service': 'rabbitmq-listener',
                    'msg': 'Circuit breaker OPEN for Redis connection',
                    'failures': failures,
                    'threshold': CIRCUIT_BREAKER_THRESHOLD,
                    'reset_timeout_ms': CIRCUIT_BREAKER_RESET_MS,
                    'buffer_size': len(failed_message_buffer),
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
                # Buffer messages while circuit is open (causes memory growth)
                for _ in range(1000):
                    failed_message_buffer.append({
                        'id': random.randint(1, 999999),
                        'payload': 'x' * 1024,
                        'retry_at': time.time() + 30
                    })
                time.sleep(5)
                r.ping()
                circuit_open = False
                failures = 0
                continue

            # Process message - write result to Redis
            r.set(f'processed:{random.randint(1, 999999)}', json.dumps({'status': 'done'}), ex=300)
            failures = 0
            # Drain buffer on success
            if failed_message_buffer:
                failed_message_buffer.pop(0)

        except (redis.exceptions.TimeoutError, redis.exceptions.ConnectionError,
                redis.exceptions.ResponseError, redis.exceptions.OutOfMemoryError) as e:
            failures += 1
            # Buffer failed message for retry
            failed_message_buffer.append({
                'id': random.randint(1, 999999),
                'payload': 'x' * 1024,
                'retry_at': time.time() + 30
            })
            if failures >= CIRCUIT_BREAKER_THRESHOLD:
                circuit_open = True
            else:
                log_event = json.dumps({
                    'level': 'WARN',
                    'service': 'rabbitmq-listener',
                    'msg': 'Message processing delayed - downstream Redis timeout',
                    'queue': 'loyalty.rewards.process',
                    'consumer_lag_ms': failures * 2000,
                    'buffer_size': len(failed_message_buffer),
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

        # Report replica count based on backpressure
        if failures > 5:
            replicas = min(10, 3 + failures)
        else:
            replicas = 3

        publish_replica_metric(replicas)
        print(f'Replicas: {replicas}, failures: {failures}, circuit: {"OPEN" if circuit_open else "CLOSED"}, buffer: {len(failed_message_buffer)}', flush=True)
        time.sleep(random.uniform(1, 2))


if __name__ == '__main__':
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True, socket_timeout=5)
    print(f'RabbitMQ listener started, Redis: {REDIS_HOST}', flush=True)
    stream = create_log_stream()
    process_messages(r, stream)
