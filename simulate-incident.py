#!/usr/bin/env python3
"""
PAR Retail - Loyalty Platform Incident Simulation
Populates CloudWatch metrics and logs to simulate a Redis memory exhaustion
cascade, then fires the alarm. Run this script before the DevOps Agent demo.

Usage:
    python3 simulate-incident.py
    python3 simulate-incident.py --reset    # Reset alarms to OK
"""

import boto3
import json
import time
import random
import sys
from datetime import datetime, timedelta, timezone

REGION = 'us-east-1'
ENV = 'production'

cw = boto3.client('cloudwatch', region_name=REGION)
logs = boto3.client('logs', region_name=REGION)


def publish_memory_metrics(start, end):
    """Publish Redis memory utilization - grows from 45% to 100% over 90 minutes"""
    print("  Publishing Redis memory metrics...")
    metrics = []
    t = start - timedelta(hours=1)
    while t < end:
        elapsed_min = (t - start).total_seconds() / 60
        if elapsed_min < 0:
            pct = 45 + random.uniform(-2, 2)
        elif elapsed_min < 90:
            pct = 45 + (55 * (elapsed_min / 90)) + random.uniform(-1, 1)
        else:
            pct = min(100, 99.5 + random.uniform(0, 0.5))

        metrics.append({
            'MetricName': 'DatabaseMemoryUsagePercentage',
            'Timestamp': t,
            'Value': min(100, max(0, pct)),
            'Unit': 'Percent',
            'Dimensions': [{'Name': 'ReplicationGroupId', 'Value': f'{ENV}-loyalty-redis'}]
        })
        t += timedelta(minutes=1)

        if len(metrics) >= 20:
            cw.put_metric_data(Namespace=f'PAR/{ENV}/ElastiCache', MetricData=metrics)
            metrics = []
    if metrics:
        cw.put_metric_data(Namespace=f'PAR/{ENV}/ElastiCache', MetricData=metrics)


def publish_latency_metrics(start, end):
    """Publish GetRewardsRequest p95 latency - spikes from 120ms to 10s"""
    print("  Publishing latency metrics...")
    metrics = []
    t = start - timedelta(hours=1)
    while t < end:
        elapsed_min = (t - start).total_seconds() / 60
        if elapsed_min < 88:
            latency = 120 + random.uniform(-20, 40)
        elif elapsed_min < 92:
            latency = 120 + (9880 * ((elapsed_min - 88) / 4))
        else:
            latency = 9800 + random.uniform(0, 200)

        metrics.append({
            'MetricName': 'GetRewardsRequestLatencyP95',
            'Timestamp': t,
            'Value': max(50, latency),
            'Unit': 'Milliseconds',
            'Dimensions': [{'Name': 'Service', 'Value': 'loyalty-rewards'}]
        })
        t += timedelta(minutes=1)

        if len(metrics) >= 20:
            cw.put_metric_data(Namespace=f'PAR/{ENV}/LoyaltyService', MetricData=metrics)
            metrics = []
    if metrics:
        cw.put_metric_data(Namespace=f'PAR/{ENV}/LoyaltyService', MetricData=metrics)


def publish_hpa_metrics(start, end):
    """Publish HPA replica count - scales from 3 to 10 pods"""
    print("  Publishing HPA scaling metrics...")
    metrics = []
    t = start - timedelta(hours=1)
    while t < end:
        elapsed_min = (t - start).total_seconds() / 60
        if elapsed_min < 85:
            replicas = 3
        elif elapsed_min < 95:
            replicas = min(10, 3 + int((elapsed_min - 85) * 0.7))
        else:
            replicas = 10

        metrics.append({
            'MetricName': 'RabbitMQListenerReplicaCount',
            'Timestamp': t,
            'Value': replicas,
            'Unit': 'Count',
            'Dimensions': [{'Name': 'Deployment', 'Value': 'rabbitmq-listener'}]
        })
        t += timedelta(minutes=1)

        if len(metrics) >= 20:
            cw.put_metric_data(Namespace=f'PAR/{ENV}/EKS', MetricData=metrics)
            metrics = []
    if metrics:
        cw.put_metric_data(Namespace=f'PAR/{ENV}/EKS', MetricData=metrics)


def write_application_logs(start):
    """Write realistic application logs showing the incident"""
    print("  Writing application logs...")
    loyalty_lg = f'/aws/eks/{ENV}/loyalty-rewards-service'
    rabbitmq_lg = f'/aws/eks/{ENV}/rabbitmq-listener'
    sidekiq_lg = f'/aws/eks/{ENV}/sidekiq-worker'

    stream_name = f'ecs/loyalty-rewards/{start.strftime("%Y%m%d")}'

    for lg in [loyalty_lg, rabbitmq_lg, sidekiq_lg]:
        try:
            logs.create_log_stream(logGroupName=lg, logStreamName=stream_name)
        except logs.exceptions.ResourceAlreadyExistsException:
            pass

    # Loyalty service - Redis OOM and timeout errors
    loyalty_events = []
    t = start + timedelta(minutes=88)
    for i in range(50):
        ts = int((t + timedelta(seconds=i * 15)).timestamp() * 1000)
        event_time = (t + timedelta(seconds=i * 15)).isoformat()
        if i < 5:
            msg = json.dumps({"level": "WARN", "service": "loyalty-rewards", "msg": "Redis WRITE failed: OOM command not allowed when used memory > maxmemory", "redis_cmd": "SET", "key": f"loyalty:session:{random.randint(100000, 999999)}", "timestamp": event_time})
        elif i < 20:
            msg = json.dumps({"level": "ERROR", "service": "loyalty-rewards", "msg": "GetRewardsRequest timeout after 10000ms", "endpoint": "/api/v2/rewards/get", "correlation_id": f"req-{random.randint(10000, 99999)}", "pump_id": f"pump-{random.randint(1, 12)}", "site_id": f"site-{random.randint(1000, 9999)}", "timestamp": event_time})
        else:
            msg = json.dumps({"level": "ERROR", "service": "loyalty-rewards", "msg": "Redis connection pool exhausted - all connections in WAIT state", "pool_size": 20, "active": 20, "waiting": random.randint(15, 45), "timestamp": event_time})
        loyalty_events.append({'timestamp': ts, 'message': msg})

    logs.put_log_events(logGroupName=loyalty_lg, logStreamName=stream_name, logEvents=loyalty_events[:25])
    time.sleep(0.3)
    logs.put_log_events(logGroupName=loyalty_lg, logStreamName=stream_name, logEvents=loyalty_events[25:])

    # Sidekiq worker - queue buildup from nightly sync job
    sidekiq_events = []
    t = start + timedelta(minutes=60)
    for i in range(30):
        ts = int((t + timedelta(minutes=i)).timestamp() * 1000)
        queue_size = 50000 + (i * 15000) + random.randint(-1000, 1000)
        msg = json.dumps({"level": "INFO", "service": "sidekiq-worker", "msg": "Queue stats", "queue": "loyalty_nightly_sync", "size": queue_size, "latency_seconds": i * 45, "scheduled": queue_size + random.randint(1000, 5000), "timestamp": (t + timedelta(minutes=i)).isoformat()})
        sidekiq_events.append({'timestamp': ts, 'message': msg})

    logs.put_log_events(logGroupName=sidekiq_lg, logStreamName=stream_name, logEvents=sidekiq_events)

    # RabbitMQ listener - downstream timeout and circuit breaker
    rabbit_events = []
    t = start + timedelta(minutes=85)
    for i in range(20):
        ts = int((t + timedelta(minutes=i)).timestamp() * 1000)
        if i < 10:
            msg = json.dumps({"level": "WARN", "service": "rabbitmq-listener", "msg": "Message processing delayed - downstream Redis timeout", "queue": "loyalty.rewards.process", "consumer_lag_ms": 5000 + (i * 2000), "timestamp": (t + timedelta(minutes=i)).isoformat()})
        else:
            msg = json.dumps({"level": "ERROR", "service": "rabbitmq-listener", "msg": "Circuit breaker OPEN for Redis connection", "failures": 10 + i, "threshold": 10, "reset_timeout_ms": 30000, "timestamp": (t + timedelta(minutes=i)).isoformat()})
        rabbit_events.append({'timestamp': ts, 'message': msg})

    logs.put_log_events(logGroupName=rabbitmq_lg, logStreamName=stream_name, logEvents=rabbit_events)


def fire_alarm():
    """Fire the Redis memory alarm to trigger the DevOps Agent"""
    print("  Firing production-loyalty-redis-memory-critical alarm...")
    cw.set_alarm_state(
        AlarmName='production-loyalty-redis-memory-critical',
        StateValue='ALARM',
        StateReason='Threshold Crossed: 3 datapoints [99.8, 99.9, 100.0] were >= threshold (95.0)'
    )


def reset_alarms():
    """Reset all alarms to OK"""
    alarms = [
        'production-loyalty-redis-memory-critical',
        'production-loyalty-GetRewardsRequest-p95-latency',
        'production-rabbitmq-listener-hpa-maxed'
    ]
    for alarm in alarms:
        cw.set_alarm_state(AlarmName=alarm, StateValue='OK', StateReason='Reset')
        print(f"  Reset {alarm} -> OK")


def main():
    if '--reset' in sys.argv:
        print("Resetting alarms...")
        reset_alarms()
        print("Done.")
        return

    now = datetime.now(timezone.utc)
    incident_start = now - timedelta(hours=3)

    print(f"Simulating incident (window: {incident_start.strftime('%H:%M')} - {now.strftime('%H:%M')} UTC)")
    print()

    print("[1/5] Publishing Redis memory metrics...")
    publish_memory_metrics(incident_start, now)

    print("[2/5] Publishing latency metrics...")
    publish_latency_metrics(incident_start, now)

    print("[3/5] Publishing HPA scaling metrics...")
    publish_hpa_metrics(incident_start, now)

    print("[4/5] Writing application logs...")
    write_application_logs(incident_start)

    print("[5/5] Firing Redis memory alarm...")
    fire_alarm()

    print()
    print("✓ Incident simulation complete!")
    print("  The DevOps Agent should now pick up the production-loyalty-redis-memory-critical alarm.")
    print()
    print("To reset: python3 simulate-incident.py --reset")


if __name__ == '__main__':
    main()
