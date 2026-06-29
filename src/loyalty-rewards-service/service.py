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

# Clients
cw = boto3.client('cloudwatch', region_name=AWS_REGION)
logs_client = boto3.client('logs', region_name=AWS_REGION)
log_group = f'/aws/eks/{ENVIRONMENT}/loyalty-rewards-service'


def create_log_stream():
    stream = f'loyalty-rewards/{datetime.now(timezone.utc).strftime("%Y%m%d")}'
    try:
        logs_client.create_log_stream(logGroupName=log_group, logStreamName=stream)
    except:
        pass
    return stream


def publish_latency_metric(latency_ms):
    cw.put_metric_data(
        Namespace=f'PAR/{ENVIRONMENT}/LoyaltyService',
        MetricData=[{
            'MetricName': 'GetRewardsRequestLatencyP95',
            'Value': latency_ms,
            'Unit': 'Milliseconds',
            'Dimensions': [{'Name': 'Service', 'Value': 'loyalty-rewards'}]
        }]
    )


def handle_rewards_request(r, stream):
    """
    Process GetRewardsRequest - reads loyalty session from Redis,
    calculates rewards, and writes result back.
    Called by pump terminals at fuel stations.
    """
    while True:
        start_time = time.time()
        request_id = f'req-{random.randint(10000, 99999)}'
        pump_id = f'pump-{random.randint(1, 12)}'
        site_id = f'site-{random.randint(1000, 9999)}'

        try:
            session_key = f'loyalty:session:{random.randint(100000, 999999)}'
            r.get(session_key)
            r.set(session_key, json.dumps({'rewards': random.randint(0, 500), 'ts': time.time()}), ex=3600)
            latency_ms = (time.time() - start_time) * 1000

        except (redis.exceptions.TimeoutError, redis.exceptions.ConnectionError) as e:
            latency_ms = 10000
            log_event = json.dumps({
                'level': 'ERROR',
                'service': 'loyalty-rewards',
                'msg': 'GetRewardsRequest timeout after 10000ms',
                'endpoint': '/api/v2/rewards/get',
                'correlation_id': request_id,
                'pump_id': pump_id,
                'site_id': site_id,
                'error': str(e),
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

        except (redis.exceptions.ResponseError, redis.exceptions.OutOfMemoryError) as e:
            latency_ms = 10000
            if 'OOM' in str(e) or 'maxmemory' in str(e) or isinstance(e, redis.exceptions.OutOfMemoryError):
                log_event = json.dumps({
                    'level': 'WARN',
                    'service': 'loyalty-rewards',
                    'msg': 'Redis WRITE failed: OOM command not allowed when used memory > maxmemory',
                    'redis_cmd': 'SET',
                    'key': session_key,
                    'timestamp': datetime.now(timezone.utc).isoformat()
                })
            else:
                log_event = json.dumps({
                    'level': 'ERROR',
                    'service': 'loyalty-rewards',
                    'msg': f'Redis error: {e}',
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

        publish_latency_metric(latency_ms)
        print(f'GetRewardsRequest: {latency_ms:.0f}ms', flush=True)
        time.sleep(random.uniform(1, 3))


if __name__ == '__main__':
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True, socket_timeout=10)
    print(f'Loyalty rewards service started, Redis: {REDIS_HOST}', flush=True)
    stream = create_log_stream()
    handle_rewards_request(r, stream)
