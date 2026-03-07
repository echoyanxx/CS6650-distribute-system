#!/usr/bin/env python3
import argparse
import base64
import csv
import json
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path


@dataclass
class SystemSample:
    cpu_busy: int
    cpu_total: int
    mem_total_kb: int
    mem_available_kb: int
    rx_bytes: int
    tx_bytes: int


def parse_args():
    parser = argparse.ArgumentParser(description="Poll ALB, server, consumer, and RabbitMQ metrics into CSV.")
    parser.add_argument("--output-csv", required=True, help="CSV file to write")
    parser.add_argument("--duration-seconds", type=int, default=120)
    parser.add_argument("--interval-seconds", type=float, default=5.0)
    parser.add_argument("--alb-dns", required=True)
    parser.add_argument("--consumer-public", required=True)
    parser.add_argument("--server-publics", nargs="+", required=True)
    parser.add_argument("--rabbit-public")
    parser.add_argument("--rabbit-user", default="guest")
    parser.add_argument("--rabbit-password", default="guest")
    parser.add_argument("--rabbit-vhost", default="/")
    parser.add_argument("--ssh-key")
    parser.add_argument("--ssh-user", default="ec2-user")
    return parser.parse_args()


def auth_header(username, password):
    token = base64.b64encode(f"{username}:{password}".encode()).decode()
    return {"Authorization": f"Basic {token}"}


def http_json(url, headers=None, timeout=5):
    request = urllib.request.Request(url, headers=headers or {})
    with urllib.request.urlopen(request, timeout=timeout) as response:
      return json.loads(response.read().decode())


def safe_http_json(url, headers=None, timeout=5):
    try:
        return http_json(url, headers=headers, timeout=timeout)
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError):
        return None


def fetch_rabbit_metrics(host, username, password, vhost):
    if not host:
        return {}

    encoded_vhost = urllib.parse.quote(vhost, safe="")
    url = f"http://{host}:15672/api/queues/{encoded_vhost}"
    queues = safe_http_json(url, headers=auth_header(username, password), timeout=5)
    if not queues:
        return {}

    total_depth = 0
    peak_depth = 0
    consumers = 0
    publish_rate = 0.0
    deliver_get_rate = 0.0
    ack_rate = 0.0

    for queue in queues:
        depth = int(queue.get("messages", 0))
        total_depth += depth
        peak_depth = max(peak_depth, depth)
        consumers += int(queue.get("consumers", 0))

        stats = queue.get("message_stats") or {}
        publish_rate += float((stats.get("publish_details") or {}).get("rate", 0.0))
        deliver_get_rate += float((stats.get("deliver_get_details") or {}).get("rate", 0.0))
        ack_rate += float((stats.get("ack_details") or {}).get("rate", 0.0))

    lag_estimate_ms = ""
    if total_depth > 0 and ack_rate > 0.0:
        lag_estimate_ms = round((total_depth / ack_rate) * 1000.0, 2)

    return {
        "queue_depth_total": total_depth,
        "queue_depth_peak": peak_depth,
        "queue_consumers": consumers,
        "publish_rate_per_sec": round(publish_rate, 3),
        "deliver_get_rate_per_sec": round(deliver_get_rate, 3),
        "ack_rate_per_sec": round(ack_rate, 3),
        "consumer_lag_estimate_ms": lag_estimate_ms,
    }


def fetch_consumer_metrics(host):
    url = f"http://{host}:8081/health"
    return safe_http_json(url, timeout=5) or {}


def fetch_server_metrics(hosts):
    snapshots = []
    for host in hosts:
        payload = safe_http_json(f"http://{host}:8080/health", timeout=5) or {}
        payload["_host"] = host
        snapshots.append(payload)
    return snapshots


def parse_cpu_line(line):
    parts = line.split()
    values = [int(value) for value in parts[1:]]
    idle = values[3] + values[4]
    total = sum(values)
    busy = total - idle
    return busy, total


def parse_net_dev(lines):
    rx_total = 0
    tx_total = 0
    for raw_line in lines:
        if ":" not in raw_line:
            continue
        name, metrics = raw_line.split(":", 1)
        iface = name.strip()
        if iface == "lo":
            continue
        columns = metrics.split()
        if len(columns) < 16:
            continue
        rx_total += int(columns[0])
        tx_total += int(columns[8])
    return rx_total, tx_total


def collect_system_sample(host, ssh_key, ssh_user):
    cmd = [
        "ssh",
        "-i",
        ssh_key,
        "-o",
        "IdentitiesOnly=yes",
        "-o",
        "StrictHostKeyChecking=no",
        "-o",
        "ConnectTimeout=5",
        "-o",
        "LogLevel=ERROR",
        f"{ssh_user}@{host}",
        "cat /proc/stat | head -n1; grep -E '^(MemTotal|MemAvailable):' /proc/meminfo; cat /proc/net/dev",
    ]
    output = subprocess.check_output(cmd, text=True, timeout=10)
    lines = [line.strip() for line in output.splitlines() if line.strip()]
    cpu_busy, cpu_total = parse_cpu_line(lines[0])

    mem_total_kb = 0
    mem_available_kb = 0
    for line in lines[1:3]:
        key, value, *_ = line.split()
        if key == "MemTotal:":
            mem_total_kb = int(value)
        elif key == "MemAvailable:":
            mem_available_kb = int(value)

    rx_bytes, tx_bytes = parse_net_dev(lines[3:])
    return SystemSample(cpu_busy, cpu_total, mem_total_kb, mem_available_kb, rx_bytes, tx_bytes)


def collect_system_metrics(hosts, ssh_key, ssh_user, previous_samples, interval_seconds):
    if not ssh_key:
        return {}, {}

    current_samples = {}
    cpu_values = []
    memory_values = []
    rx_rate_total = 0.0
    tx_rate_total = 0.0

    for host in hosts:
        try:
            sample = collect_system_sample(host, ssh_key, ssh_user)
        except (subprocess.SubprocessError, OSError):
            continue

        current_samples[host] = sample
        if sample.mem_total_kb > 0:
            memory_values.append(
                round(((sample.mem_total_kb - sample.mem_available_kb) / sample.mem_total_kb) * 100.0, 2)
            )

        previous = previous_samples.get(host)
        if not previous:
            continue

        cpu_delta_total = sample.cpu_total - previous.cpu_total
        cpu_delta_busy = sample.cpu_busy - previous.cpu_busy
        if cpu_delta_total > 0:
            cpu_values.append(round((cpu_delta_busy / cpu_delta_total) * 100.0, 2))

        if interval_seconds > 0:
            rx_rate_total += max(0, sample.rx_bytes - previous.rx_bytes) / interval_seconds
            tx_rate_total += max(0, sample.tx_bytes - previous.tx_bytes) / interval_seconds

    metrics = {
        "system_cpu_percent_avg": round(sum(cpu_values) / len(cpu_values), 2) if cpu_values else "",
        "system_memory_used_percent_avg": round(sum(memory_values) / len(memory_values), 2) if memory_values else "",
        "system_rx_bytes_per_sec": round(rx_rate_total, 2) if current_samples else "",
        "system_tx_bytes_per_sec": round(tx_rate_total, 2) if current_samples else "",
    }
    return metrics, current_samples


def build_header(server_hosts):
    header = [
        "timestamp_utc",
        "alb_status",
        "consumer_messages_processed",
        "consumer_retry_count",
        "consumer_broadcast_failures",
        "consumer_discarded_messages",
        "consumer_queued_backlog",
        "consumer_active_workers",
        "consumer_last_message_lag_ms",
        "consumer_avg_message_lag_ms",
        "consumer_max_message_lag_ms",
        "consumer_prefetch_count",
        "consumer_batch_ack_size",
        "consumer_max_messages_per_queue_per_cycle",
        "queue_depth_total",
        "queue_depth_peak",
        "queue_consumers",
        "publish_rate_per_sec",
        "deliver_get_rate_per_sec",
        "ack_rate_per_sec",
        "consumer_lag_estimate_ms",
        "server_active_users_total",
        "server_messages_broadcast_total",
        "server_session_deliveries_total",
        "error_events_total",
        "error_rate_per_sec",
        "system_cpu_percent_avg",
        "system_memory_used_percent_avg",
        "system_rx_bytes_per_sec",
        "system_tx_bytes_per_sec",
    ]
    for index, _ in enumerate(server_hosts, start=1):
        header.extend(
            [
                f"server_{index}_host",
                f"server_{index}_active_users",
                f"server_{index}_messages_broadcast",
                f"server_{index}_session_deliveries",
                f"server_{index}_rabbitmq_connected",
            ]
        )
    return header


def row_from_snapshot(timestamp_utc, alb_payload, consumer_payload, rabbit_payload, server_payloads, system_payload):
    error_total = (
        int(consumer_payload.get("retryCount", 0))
        + int(consumer_payload.get("broadcastFailures", 0))
        + int(consumer_payload.get("discardedMessages", 0))
    )
    row = {
        "timestamp_utc": timestamp_utc,
        "alb_status": alb_payload.get("status", ""),
        "consumer_messages_processed": consumer_payload.get("messagesProcessed", ""),
        "consumer_retry_count": consumer_payload.get("retryCount", ""),
        "consumer_broadcast_failures": consumer_payload.get("broadcastFailures", ""),
        "consumer_discarded_messages": consumer_payload.get("discardedMessages", ""),
        "consumer_queued_backlog": consumer_payload.get("queuedBacklog", ""),
        "consumer_active_workers": consumer_payload.get("activeWorkers", ""),
        "consumer_last_message_lag_ms": consumer_payload.get("lastMessageLagMs", ""),
        "consumer_avg_message_lag_ms": consumer_payload.get("averageMessageLagMs", ""),
        "consumer_max_message_lag_ms": consumer_payload.get("maxMessageLagMs", ""),
        "consumer_prefetch_count": consumer_payload.get("prefetchCount", ""),
        "consumer_batch_ack_size": consumer_payload.get("batchAckSize", ""),
        "consumer_max_messages_per_queue_per_cycle": consumer_payload.get("maxMessagesPerQueuePerCycle", ""),
        "queue_depth_total": rabbit_payload.get("queue_depth_total", ""),
        "queue_depth_peak": rabbit_payload.get("queue_depth_peak", ""),
        "queue_consumers": rabbit_payload.get("queue_consumers", ""),
        "publish_rate_per_sec": rabbit_payload.get("publish_rate_per_sec", ""),
        "deliver_get_rate_per_sec": rabbit_payload.get("deliver_get_rate_per_sec", ""),
        "ack_rate_per_sec": rabbit_payload.get("ack_rate_per_sec", ""),
        "consumer_lag_estimate_ms": rabbit_payload.get("consumer_lag_estimate_ms", ""),
        "server_active_users_total": sum(int(server.get("activeUsers", 0)) for server in server_payloads),
        "server_messages_broadcast_total": sum(int(server.get("messagesBroadcast", 0)) for server in server_payloads),
        "server_session_deliveries_total": sum(int(server.get("sessionDeliveries", 0)) for server in server_payloads),
        "error_events_total": error_total,
        "error_rate_per_sec": "",
        "system_cpu_percent_avg": system_payload.get("system_cpu_percent_avg", ""),
        "system_memory_used_percent_avg": system_payload.get("system_memory_used_percent_avg", ""),
        "system_rx_bytes_per_sec": system_payload.get("system_rx_bytes_per_sec", ""),
        "system_tx_bytes_per_sec": system_payload.get("system_tx_bytes_per_sec", ""),
    }

    for index, server in enumerate(server_payloads, start=1):
        row[f"server_{index}_host"] = server.get("_host", "")
        row[f"server_{index}_active_users"] = server.get("activeUsers", "")
        row[f"server_{index}_messages_broadcast"] = server.get("messagesBroadcast", "")
        row[f"server_{index}_session_deliveries"] = server.get("sessionDeliveries", "")
        row[f"server_{index}_rabbitmq_connected"] = server.get("rabbitMqConnected", "")

    return row


def main():
    args = parse_args()
    output_path = Path(args.output_csv)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    header = build_header(args.server_publics)
    total_iterations = max(1, int(args.duration_seconds / args.interval_seconds))
    previous_error_total = None
    previous_system_samples = {}

    with output_path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=header)
        writer.writeheader()

        for iteration in range(total_iterations):
            iteration_started = time.time()
            timestamp_utc = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(iteration_started))

            alb_payload = safe_http_json(f"http://{args.alb_dns}/health", timeout=5) or {}
            consumer_payload = fetch_consumer_metrics(args.consumer_public)
            server_payloads = fetch_server_metrics(args.server_publics)
            rabbit_payload = fetch_rabbit_metrics(
                args.rabbit_public,
                args.rabbit_user,
                args.rabbit_password,
                args.rabbit_vhost,
            )
            system_payload, previous_system_samples = collect_system_metrics(
                [args.consumer_public, *args.server_publics],
                args.ssh_key,
                args.ssh_user,
                previous_system_samples,
                args.interval_seconds,
            )

            row = row_from_snapshot(
                timestamp_utc,
                alb_payload,
                consumer_payload,
                rabbit_payload,
                server_payloads,
                system_payload,
            )

            error_total = row["error_events_total"]
            if previous_error_total is not None and args.interval_seconds > 0:
                row["error_rate_per_sec"] = round((error_total - previous_error_total) / args.interval_seconds, 3)
            previous_error_total = error_total

            writer.writerow(row)
            handle.flush()

            print(
                json.dumps(
                    {
                        "timestamp_utc": timestamp_utc,
                        "queue_depth_total": row["queue_depth_total"],
                        "ack_rate_per_sec": row["ack_rate_per_sec"],
                        "consumer_processed": row["consumer_messages_processed"],
                        "active_workers": row["consumer_active_workers"],
                        "server_active_users_total": row["server_active_users_total"],
                    }
                ),
                flush=True,
            )

            sleep_for = args.interval_seconds - (time.time() - iteration_started)
            if iteration != total_iterations - 1 and sleep_for > 0:
                time.sleep(sleep_for)

    print(f"wrote {output_path}")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(130)
