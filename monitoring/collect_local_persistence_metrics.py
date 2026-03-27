#!/usr/bin/env python3
import argparse
import csv
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import psutil

try:
    import psycopg
except ImportError as exc:  # pragma: no cover - startup guard
    raise SystemExit(
        "Missing dependency: psycopg. Run `pip install -r monitoring/requirements.txt` first."
    ) from exc


def parse_args():
    parser = argparse.ArgumentParser(description="Collect local ChatFlow persistence metrics into CSV.")
    parser.add_argument("--output-csv", required=True)
    parser.add_argument("--duration-seconds", type=int, default=120)
    parser.add_argument("--interval-seconds", type=float, default=5.0)
    parser.add_argument("--consumer-host", default="localhost")
    parser.add_argument("--consumer-port", type=int, default=8081)
    parser.add_argument("--consumer-scheme", default="http")
    parser.add_argument("--server-host", default="localhost")
    parser.add_argument("--server-port", type=int, default=8080)
    parser.add_argument("--server-scheme", default="http")
    parser.add_argument("--rabbit-host", default="localhost")
    parser.add_argument("--rabbit-user", default="guest")
    parser.add_argument("--rabbit-password", default="guest")
    parser.add_argument("--rabbit-vhost", default="/")
    parser.add_argument("--postgres-dsn", default="postgresql://chatflow:chatflowpass@localhost:5432/chatflow")
    return parser.parse_args()


def auth_header(username, password):
    import base64

    token = base64.b64encode(f"{username}:{password}".encode()).decode()
    return {"Authorization": f"Basic {token}"}


def safe_http_json(url, headers=None, timeout=5):
    try:
        request = urllib.request.Request(url, headers=headers or {})
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return json.loads(response.read().decode())
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError):
        return {}


def fetch_consumer_health(args):
    url = f"{args.consumer_scheme}://{args.consumer_host}:{args.consumer_port}/health"
    return safe_http_json(url, timeout=5)


def fetch_server_health(args):
    url = f"{args.server_scheme}://{args.server_host}:{args.server_port}/health"
    return safe_http_json(url, timeout=5)


def fetch_rabbit_metrics(args):
    encoded_vhost = urllib.parse.quote(args.rabbit_vhost, safe="")
    url = f"http://{args.rabbit_host}:15672/api/queues/{encoded_vhost}"
    queues = safe_http_json(url, headers=auth_header(args.rabbit_user, args.rabbit_password), timeout=5)
    if not queues:
        return {}

    total_depth = 0
    publish_rate = 0.0
    ack_rate = 0.0
    consumers = 0
    persistence_depth = 0
    stats_depth = 0
    dlq_depth = 0

    for queue in queues:
        name = queue.get("name", "")
        depth = int(queue.get("messages", 0))
        total_depth += depth
        consumers += int(queue.get("consumers", 0))
        stats = queue.get("message_stats") or {}
        publish_rate += float((stats.get("publish_details") or {}).get("rate", 0.0))
        ack_rate += float((stats.get("ack_details") or {}).get("rate", 0.0))
        if name == "chat.persistence.queue":
            persistence_depth = depth
        elif name == "chat.persistence.stats":
            stats_depth = depth
        elif name == "chat.persistence.dlq":
            dlq_depth = depth

    return {
        "rabbitQueueDepthTotal": total_depth,
        "rabbitPublishRatePerSec": round(publish_rate, 3),
        "rabbitAckRatePerSec": round(ack_rate, 3),
        "rabbitConsumers": consumers,
        "rabbitPersistenceDepth": persistence_depth,
        "rabbitStatsDepth": stats_depth,
        "rabbitDlqDepth": dlq_depth,
    }


def fetch_postgres_metrics(connection):
    database_row = connection.execute(
        """
        SELECT
          xact_commit + xact_rollback AS total_xacts,
          blks_hit,
          blks_read
        FROM pg_stat_database
        WHERE datname = current_database()
        """
    ).fetchone()
    activity_row = connection.execute(
        """
        SELECT
          COUNT(*) FILTER (WHERE state = 'active') AS active_connections,
          COUNT(*) FILTER (WHERE wait_event_type = 'Lock') AS lock_waiting
        FROM pg_stat_activity
        WHERE datname = current_database()
        """
    ).fetchone()
    size_row = connection.execute(
        "SELECT pg_database_size(current_database()) AS database_size_bytes"
    ).fetchone()

    total_xacts, blks_hit, blks_read = database_row
    active_connections, lock_waiting = activity_row
    database_size = size_row[0]
    buffer_hit_ratio = 0.0
    if (blks_hit + blks_read) > 0:
        buffer_hit_ratio = round((blks_hit / (blks_hit + blks_read)) * 100.0, 2)

    return {
        "pgTotalXacts": total_xacts,
        "pgActiveConnections": active_connections,
        "pgLockWaiting": lock_waiting,
        "pgBufferHitRatio": buffer_hit_ratio,
        "pgDatabaseSizeBytes": database_size,
    }


def collect_system_metrics(previous_disk):
    cpu_percent = psutil.cpu_percent(interval=None)
    memory_percent = psutil.virtual_memory().percent
    disk_counters = psutil.disk_io_counters()
    current_disk = {
        "read_bytes": disk_counters.read_bytes if disk_counters else 0,
        "write_bytes": disk_counters.write_bytes if disk_counters else 0,
    }

    read_delta = ""
    write_delta = ""
    if previous_disk is not None:
        read_delta = current_disk["read_bytes"] - previous_disk["read_bytes"]
        write_delta = current_disk["write_bytes"] - previous_disk["write_bytes"]

    return {
        "systemCpuPercent": cpu_percent,
        "systemMemoryPercent": memory_percent,
        "diskReadBytesDelta": read_delta,
        "diskWriteBytesDelta": write_delta,
    }, current_disk


def main():
    args = parse_args()
    output_path = Path(args.output_csv)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    end_time = time.time() + args.duration_seconds
    previous_xacts = None
    previous_sample_time = None
    previous_disk = None

    with psycopg.connect(args.postgres_dsn, autocommit=True) as connection, output_path.open("w", newline="") as handle:
        writer = None

        while time.time() < end_time:
            sample_started = time.time()
            consumer = fetch_consumer_health(args)
            server = fetch_server_health(args)
            rabbit = fetch_rabbit_metrics(args)
            postgres = fetch_postgres_metrics(connection)
            system, previous_disk = collect_system_metrics(previous_disk)

            xact_per_sec = ""
            if previous_xacts is not None and previous_sample_time is not None:
                elapsed = max(sample_started - previous_sample_time, 0.001)
                xact_per_sec = round((postgres["pgTotalXacts"] - previous_xacts) / elapsed, 3)

            previous_xacts = postgres["pgTotalXacts"]
            previous_sample_time = sample_started

            row = {
                "timestampUtc": datetime.now(timezone.utc).isoformat(),
                "deliveryQueueDepth": consumer.get("deliveryQueueDepth", ""),
                "persistenceQueueDepth": consumer.get("persistenceQueueDepth", ""),
                "pendingStatsFlushes": consumer.get("pendingStatsFlushes", ""),
                "persistedMessages": consumer.get("persistedMessages", ""),
                "dbWriteFailures": consumer.get("dbWriteFailures", ""),
                "dbWriteLatencyP50Ms": consumer.get("dbWriteLatencyP50Ms", ""),
                "dbWriteLatencyP95Ms": consumer.get("dbWriteLatencyP95Ms", ""),
                "dbWriteLatencyP99Ms": consumer.get("dbWriteLatencyP99Ms", ""),
                "dbCircuitOpen": consumer.get("dbCircuitOpen", ""),
                "serverActiveUsers": server.get("activeUsers", ""),
                "serverMessagesBroadcast": server.get("messagesBroadcast", ""),
                "rabbitQueueDepthTotal": rabbit.get("rabbitQueueDepthTotal", ""),
                "rabbitPersistenceDepth": rabbit.get("rabbitPersistenceDepth", ""),
                "rabbitStatsDepth": rabbit.get("rabbitStatsDepth", ""),
                "rabbitDlqDepth": rabbit.get("rabbitDlqDepth", ""),
                "rabbitPublishRatePerSec": rabbit.get("rabbitPublishRatePerSec", ""),
                "rabbitAckRatePerSec": rabbit.get("rabbitAckRatePerSec", ""),
                "pgActiveConnections": postgres.get("pgActiveConnections", ""),
                "pgLockWaiting": postgres.get("pgLockWaiting", ""),
                "pgBufferHitRatio": postgres.get("pgBufferHitRatio", ""),
                "pgDatabaseSizeBytes": postgres.get("pgDatabaseSizeBytes", ""),
                "pgXactsPerSec": xact_per_sec,
                "systemCpuPercent": system.get("systemCpuPercent", ""),
                "systemMemoryPercent": system.get("systemMemoryPercent", ""),
                "diskReadBytesDelta": system.get("diskReadBytesDelta", ""),
                "diskWriteBytesDelta": system.get("diskWriteBytesDelta", ""),
            }

            if writer is None:
                writer = csv.DictWriter(handle, fieldnames=list(row.keys()))
                writer.writeheader()
            writer.writerow(row)
            handle.flush()

            sleep_time = args.interval_seconds - (time.time() - sample_started)
            if sleep_time > 0:
                time.sleep(sleep_time)


if __name__ == "__main__":
    main()
