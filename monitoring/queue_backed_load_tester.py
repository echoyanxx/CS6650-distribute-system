#!/usr/bin/env python3
import argparse
import asyncio
import csv
import json
import random
import statistics
import sys
import time
import urllib.parse
import urllib.request
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

try:
    import websockets
except ImportError as exc:  # pragma: no cover - startup guard
    raise SystemExit(
        "Missing dependency: websockets. Run `./monitoring/run_queue_backed_load_test.sh ...` "
        "or install `pip install -r monitoring/requirements.txt`."
    ) from exc


MESSAGE_POOL = [
    "Hello everyone!",
    "Can someone help me with this?",
    "Great work on the release.",
    "I just pushed a new commit.",
    "Let's sync in 10 minutes.",
    "Deploy completed successfully.",
    "I am investigating the bug now.",
    "Please review my PR.",
    "This issue is now resolved.",
    "Load test has started.",
]

MESSAGE_TYPES = ("TEXT", "JOIN", "LEAVE")


@dataclass(frozen=True)
class Config:
    host: str
    port: int
    scheme: str
    consumer_host: str
    consumer_port: int
    consumer_scheme: str
    total_messages: int
    warmup_threads: int
    warmup_messages_per_thread: int
    main_threads: int
    room_count: int
    max_retries: int
    response_timeout_ms: int
    connect_timeout_seconds: int
    base_backoff_ms: int
    metrics_csv: str
    report_top_n: int
    report_json_out: str
    drain_timeout_seconds: int
    drain_poll_interval_seconds: float

    @property
    def warmup_message_count(self) -> int:
        return min(self.total_messages, self.warmup_threads * self.warmup_messages_per_thread)

    @property
    def main_message_count(self) -> int:
        return max(0, self.total_messages - self.warmup_message_count)

    @property
    def websocket_base_url(self) -> str:
        return f"{self.scheme}://{self.host}:{self.port}"

    @property
    def consumer_base_url(self) -> str:
        return f"{self.consumer_scheme}://{self.consumer_host}:{self.consumer_port}"


@dataclass(frozen=True)
class GeneratedMessage:
    sequence_number: int
    room_id: int
    user_id: int
    username: str
    message: str
    timestamp: str
    message_type: str

    def to_json(self) -> str:
        return json.dumps(
            {
                "userId": str(self.user_id),
                "username": self.username,
                "message": self.message,
                "timestamp": self.timestamp,
                "messageType": self.message_type,
            },
            separators=(",", ":"),
        )


@dataclass(frozen=True)
class SendResult:
    success: bool
    status_code: str
    latency_ms: float


@dataclass(frozen=True)
class WorkerResult:
    successful_messages: int
    failed_messages: int


@dataclass(frozen=True)
class PhaseResult:
    phase_name: str
    planned_messages: int
    successful_messages: int
    failed_messages: int
    duration_seconds: float

    def describe(self) -> str:
        throughput = 0.0 if self.duration_seconds == 0.0 else self.successful_messages / self.duration_seconds
        return (
            f"[{self.phase_name}] planned={self.planned_messages} success={self.successful_messages} "
            f"failed={self.failed_messages} duration={self.duration_seconds:.3f}s "
            f"throughput={throughput:.2f} msg/sec"
        )


class Metrics:
    def __init__(self) -> None:
        self.successful_messages = 0
        self.failed_messages = 0
        self.total_retries = 0
        self.connections_created = 0
        self.reconnections = 0
        self.latencies_ms: list[float] = []
        self.room_success_counts: Counter[int] = Counter()
        self.message_type_counts: Counter[str] = Counter()

    def record(self, message: GeneratedMessage, result: SendResult) -> None:
        if result.success:
            self.successful_messages += 1
            self.latencies_ms.append(result.latency_ms)
            self.room_success_counts[message.room_id] += 1
            self.message_type_counts[message.message_type] += 1
        else:
            self.failed_messages += 1

    def record_retry(self) -> None:
        self.total_retries += 1

    def record_connection_created(self) -> None:
        self.connections_created += 1

    def record_reconnection(self) -> None:
        self.reconnections += 1


class CsvWriter:
    def __init__(self, output_path: str) -> None:
        self._path = Path(output_path)
        if self._path.parent:
            self._path.parent.mkdir(parents=True, exist_ok=True)
        self._handle = self._path.open("w", newline="")
        self._writer = csv.writer(self._handle)
        self._writer.writerow(["timestamp", "messageType", "latency", "statusCode", "roomId"])
        self._lock = asyncio.Lock()
        self._rows_since_flush = 0

    async def write(self, message: GeneratedMessage, result: SendResult) -> None:
        async with self._lock:
            self._writer.writerow(
                [
                    message.timestamp,
                    message.message_type,
                    f"{result.latency_ms:.3f}",
                    result.status_code,
                    message.room_id,
                ]
            )
            self._rows_since_flush += 1
            if self._rows_since_flush >= 1000:
                self._handle.flush()
                self._rows_since_flush = 0

    def close(self) -> None:
        self._handle.flush()
        self._handle.close()


class QueueBackedConnection:
    def __init__(self, config: Config, room_id: int, metrics: Metrics) -> None:
        self.config = config
        self.room_id = room_id
        self.metrics = metrics
        self.websocket = None
        self.ever_connected = False

    async def connect(self) -> bool:
        if self.websocket is not None:
            return True

        try:
            self.websocket = await websockets.connect(
                f"{self.config.websocket_base_url}/chat/{self.room_id}",
                open_timeout=self.config.connect_timeout_seconds,
                close_timeout=2,
                max_size=None,
            )
            self.metrics.record_connection_created()
            if self.ever_connected:
                self.metrics.record_reconnection()
            self.ever_connected = True
            return True
        except Exception:
            self.websocket = None
            return False

    async def close(self) -> None:
        websocket = self.websocket
        self.websocket = None
        if websocket is not None:
            try:
                await websocket.close()
            except Exception:
                pass

    async def send_with_retry(self, message: GeneratedMessage) -> SendResult:
        attempts = self.config.max_retries + 1
        last_failure = SendResult(False, "UNAVAILABLE", 0.0)

        for attempt in range(1, attempts + 1):
            started_at = time.perf_counter()
            if not await self.connect():
                last_failure = SendResult(False, "CONNECT_ERROR", latency_ms(started_at))
            else:
                result = await self._send_once(message, started_at)
                if result.success:
                    return result
                last_failure = result
                await self.close()

            if attempt < attempts:
                self.metrics.record_retry()
                await asyncio.sleep(min((self.config.base_backoff_ms * (2 ** (attempt - 1))) / 1000.0, 5.0))

        return last_failure

    async def _send_once(self, message: GeneratedMessage, started_at: float) -> SendResult:
        try:
            await self.websocket.send(message.to_json())
            delivered = await asyncio.wait_for(
                self._await_broadcast(message.timestamp),
                timeout=self.config.response_timeout_ms / 1000.0,
            )
            if delivered:
                return SendResult(True, "SUCCESS", latency_ms(started_at))
            return SendResult(False, "TIMEOUT", latency_ms(started_at))
        except asyncio.TimeoutError:
            return SendResult(False, "TIMEOUT", latency_ms(started_at))
        except Exception:
            return SendResult(False, "SEND_ERROR", latency_ms(started_at))

    async def _await_broadcast(self, expected_timestamp: str) -> bool:
        while True:
            raw_payload = await self.websocket.recv()
            try:
                payload = json.loads(raw_payload)
            except json.JSONDecodeError:
                continue

            status = payload.get("status", "")
            if status == "ERROR":
                return False
            if status:
                continue

            if payload.get("timestamp") == expected_timestamp:
                return True


def parse_args(argv: list[str]) -> Config:
    parser = argparse.ArgumentParser(description="Queue-backed WebSocket load tester for server-v2.")
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--scheme", default="ws")
    parser.add_argument("--consumerHost", default=None)
    parser.add_argument("--consumerPort", type=int, default=8081)
    parser.add_argument("--consumerScheme", default="http")
    parser.add_argument("--totalMessages", type=int, default=500_000)
    parser.add_argument("--warmupThreads", type=int, default=32)
    parser.add_argument("--warmupMessagesPerThread", type=int, default=1_000)
    parser.add_argument("--mainThreads", type=int, default=64)
    parser.add_argument("--roomCount", type=int, default=20)
    parser.add_argument("--maxRetries", type=int, default=5)
    parser.add_argument("--responseTimeoutMs", type=int, default=5_000)
    parser.add_argument("--connectTimeoutSeconds", type=int, default=10)
    parser.add_argument("--baseBackoffMs", type=int, default=100)
    parser.add_argument("--metricsCsv", default="")
    parser.add_argument("--connectionsPerRoom", default=None)
    parser.add_argument("--reportTopN", type=int, default=10)
    parser.add_argument("--reportJsonOut", default="")
    parser.add_argument("--drainTimeoutSeconds", type=int, default=300)
    parser.add_argument("--drainPollIntervalSeconds", type=float, default=2.0)
    args = parser.parse_args(argv)

    return Config(
        host=args.host,
        port=args.port,
        scheme=args.scheme,
        consumer_host=args.consumerHost or args.host,
        consumer_port=args.consumerPort,
        consumer_scheme=args.consumerScheme,
        total_messages=args.totalMessages,
        warmup_threads=args.warmupThreads,
        warmup_messages_per_thread=args.warmupMessagesPerThread,
        main_threads=args.mainThreads,
        room_count=args.roomCount,
        max_retries=args.maxRetries,
        response_timeout_ms=args.responseTimeoutMs,
        connect_timeout_seconds=args.connectTimeoutSeconds,
        base_backoff_ms=args.baseBackoffMs,
        metrics_csv=args.metricsCsv,
        report_top_n=args.reportTopN,
        report_json_out=args.reportJsonOut,
        drain_timeout_seconds=args.drainTimeoutSeconds,
        drain_poll_interval_seconds=args.drainPollIntervalSeconds,
    )


def generate_message(sequence_number: int, room_id: int) -> GeneratedMessage:
    user_id = random.randint(1, 100_000)
    bucket = random.randint(0, 99)
    if bucket < 90:
        message_type = MESSAGE_TYPES[0]
    elif bucket < 95:
        message_type = MESSAGE_TYPES[1]
    else:
        message_type = MESSAGE_TYPES[2]

    timestamp_us = (time.time_ns() // 1000) + sequence_number
    timestamp = datetime.fromtimestamp(timestamp_us / 1_000_000, tz=timezone.utc).isoformat(timespec="microseconds")
    timestamp = timestamp.replace("+00:00", "Z")
    return GeneratedMessage(
        sequence_number=sequence_number,
        room_id=room_id,
        user_id=user_id,
        username=f"user{user_id}",
        message=random.choice(MESSAGE_POOL),
        timestamp=timestamp,
        message_type=message_type,
    )


async def run_phase(
    phase_name: str,
    worker_count: int,
    total_messages: int,
    starting_sequence: int,
    config: Config,
    metrics: Metrics,
    csv_writer: CsvWriter | None,
) -> PhaseResult:
    if worker_count <= 0 or total_messages <= 0:
        return PhaseResult(phase_name, total_messages, 0, 0, 0.0)

    base_messages = total_messages // worker_count
    remainder = total_messages % worker_count
    sequence_lock = asyncio.Lock()
    sequence = starting_sequence

    async def next_sequence() -> int:
        nonlocal sequence
        async with sequence_lock:
            current = sequence
            sequence += 1
            return current

    async def worker(worker_index: int, messages_for_worker: int) -> WorkerResult:
        room_id = (worker_index % config.room_count) + 1
        connection = QueueBackedConnection(config, room_id, metrics)
        successful = 0
        failed = 0
        try:
            for _ in range(messages_for_worker):
                message = generate_message(await next_sequence(), room_id)
                result = await connection.send_with_retry(message)
                metrics.record(message, result)
                if csv_writer is not None:
                    await csv_writer.write(message, result)
                if result.success:
                    successful += 1
                else:
                    failed += 1
        finally:
            await connection.close()
        return WorkerResult(successful, failed)

    started_at = time.perf_counter()
    tasks = [
        asyncio.create_task(worker(index, base_messages + (1 if index < remainder else 0)))
        for index in range(worker_count)
    ]
    results = await asyncio.gather(*tasks)
    duration = time.perf_counter() - started_at
    return PhaseResult(
        phase_name=phase_name,
        planned_messages=total_messages,
        successful_messages=sum(result.successful_messages for result in results),
        failed_messages=sum(result.failed_messages for result in results),
        duration_seconds=duration,
    )


def print_config(config: Config) -> None:
    print("=== Queue-Backed Load Tester ===")
    print(f"Target: {config.scheme}://{config.host}:{config.port}")
    print(f"Consumer API: {config.consumer_base_url}")
    print(
        f"Messages: total={config.total_messages}, warmup={config.warmup_message_count}, "
        f"main={config.main_message_count}"
    )
    print(f"Warmup: threads={config.warmup_threads}, messages/thread={config.warmup_messages_per_thread}")
    print(f"Main: workerThreads={config.main_threads}, rooms={config.room_count}")
    print(f"Retry: maxRetries={config.max_retries}, baseBackoffMs={config.base_backoff_ms}")
    if config.metrics_csv:
        print(f"CSV Output: {config.metrics_csv}")
    if config.report_json_out:
        print(f"Report JSON: {config.report_json_out}")
    print()


def percentile(sorted_values: list[float], pct: int) -> float:
    if not sorted_values:
        return 0.0
    index = max(0, min(len(sorted_values) - 1, int((pct / 100.0) * len(sorted_values) + 0.999999) - 1))
    return sorted_values[index]


def print_final_report(metrics: Metrics, warmup: PhaseResult, main: PhaseResult, total_duration: float) -> None:
    print("=== Execution Results ===")
    print(warmup.describe())
    print(main.describe())
    print()
    print(f"Successful messages: {metrics.successful_messages}")
    print(f"Failed messages: {metrics.failed_messages}")
    print(f"Total retries: {metrics.total_retries}")
    print(f"Total runtime: {total_duration:.3f} sec")
    overall_throughput = 0.0 if total_duration == 0.0 else metrics.successful_messages / total_duration
    print(f"Overall throughput: {overall_throughput:.2f} messages/sec")
    print(f"Connections created: {metrics.connections_created}")
    print(f"Reconnections: {metrics.reconnections}")
    print()

    latencies = sorted(metrics.latencies_ms)
    print("=== Latency Statistics (broadcast delivery) ===")
    print(f"Samples: {len(latencies)}")
    if latencies:
        print(f"Mean response time: {statistics.fmean(latencies):.3f} ms")
        print(f"Median response time: {statistics.median(latencies):.3f} ms")
        print(f"95th percentile: {percentile(latencies, 95):.3f} ms")
        print(f"99th percentile: {percentile(latencies, 99):.3f} ms")
        print(f"Min response time: {latencies[0]:.3f} ms")
        print(f"Max response time: {latencies[-1]:.3f} ms")
    else:
        print("Mean response time: 0.000 ms")
        print("Median response time: 0.000 ms")
        print("95th percentile: 0.000 ms")
        print("99th percentile: 0.000 ms")
        print("Min response time: 0.000 ms")
        print("Max response time: 0.000 ms")
    print()

    print("=== Throughput Per Room ===")
    for room_id in sorted(metrics.room_success_counts):
        room_success = metrics.room_success_counts[room_id]
        throughput = 0.0 if total_duration == 0.0 else room_success / total_duration
        print(f"room-{room_id}: {throughput:.2f} msg/sec ({room_success} successful messages)")
    print()

    print("=== Message Type Distribution ===")
    for message_type in MESSAGE_TYPES:
        count = metrics.message_type_counts.get(message_type, 0)
        percentage = 0.0 if metrics.successful_messages == 0 else (count * 100.0) / metrics.successful_messages
        print(f"{message_type}: {count} ({percentage:.2f}%)")


def latency_ms(started_at: float) -> float:
    return (time.perf_counter() - started_at) * 1000.0


def iso_utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def http_json(url: str, timeout: float = 10.0) -> dict:
    request = urllib.request.Request(url)
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.loads(response.read().decode())


def counter_delta(payload: dict, baseline: dict | None, field: str) -> int:
    current_value = int(payload.get(field, 0))
    if baseline is None:
        return current_value
    return current_value - int(baseline.get(field, 0))


def wait_for_pipeline_drain(
    config: Config,
    baseline_health: dict | None,
    expected_processed_messages: int,
) -> dict | None:
    deadline = time.time() + config.drain_timeout_seconds
    last_payload = None

    while time.time() < deadline:
        try:
            payload = http_json(f"{config.consumer_base_url}/health", timeout=5.0)
        except Exception:
            payload = None

        if payload is not None:
            last_payload = payload
            processed_delta = (
                counter_delta(payload, baseline_health, "persistedMessages")
                + counter_delta(payload, baseline_health, "duplicatePersistedMessages")
                + counter_delta(payload, baseline_health, "dlqDepth")
            )
            if (
                int(payload.get("deliveryQueueDepth", 0)) == 0
                and int(payload.get("persistenceQueueDepth", 0)) == 0
                and int(payload.get("pendingStatsFlushes", 0)) == 0
                and processed_delta >= expected_processed_messages
            ):
                return payload

        time.sleep(config.drain_poll_interval_seconds)

    return last_payload


def fetch_metrics_report(config: Config, start_time: str, end_time: str) -> dict:
    query = urllib.parse.urlencode(
        {
            "startTime": start_time,
            "endTime": end_time,
            "topN": config.report_top_n,
        }
    )
    return http_json(f"{config.consumer_base_url}/api/v1/metrics/report?{query}", timeout=15.0)


def write_json(path: str, payload: dict) -> None:
    output = Path(path)
    if output.parent:
        output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(payload, indent=2) + "\n")


async def async_main(argv: list[str]) -> int:
    config = parse_args(argv)
    print_config(config)

    metrics = Metrics()
    csv_writer = CsvWriter(config.metrics_csv) if config.metrics_csv else None
    try:
        baseline_health = await asyncio.to_thread(http_json, f"{config.consumer_base_url}/health", 5.0)
    except Exception:
        baseline_health = None
    report_start_time = iso_utc_now()
    total_started_at = time.perf_counter()

    try:
        warmup = await run_phase(
            "warmup",
            config.warmup_threads,
            config.warmup_message_count,
            1,
            config,
            metrics,
            csv_writer,
        )
        main = await run_phase(
            "main",
            config.main_threads,
            config.main_message_count,
            config.warmup_message_count + 1,
            config,
            metrics,
            csv_writer,
        )
    finally:
        if csv_writer is not None:
            csv_writer.close()

    total_duration = time.perf_counter() - total_started_at
    report_end_time = iso_utc_now()
    print_final_report(metrics, warmup, main, total_duration)

    drained_payload = await asyncio.to_thread(
        wait_for_pipeline_drain,
        config,
        baseline_health,
        metrics.successful_messages,
    )
    if drained_payload is None:
        print()
        print("=== Metrics Report ===")
        print("Consumer health endpoint was not reachable after the run.")
        return 0

    print()
    print("=== Drain Status ===")
    print(json.dumps(drained_payload, indent=2))
    if (
        int(drained_payload.get("deliveryQueueDepth", 0)) != 0
        or int(drained_payload.get("persistenceQueueDepth", 0)) != 0
        or int(drained_payload.get("pendingStatsFlushes", 0)) != 0
    ):
        print("Drain timeout reached before the pipeline fully cleared; fetching the report anyway.")

    try:
        report_payload = await asyncio.to_thread(fetch_metrics_report, config, report_start_time, report_end_time)
    except Exception as exc:
        print()
        print("=== Metrics Report ===")
        print(f"Failed to fetch report: {exc}")
        return 0

    print()
    print("=== Metrics Report ===")
    print(json.dumps(report_payload, indent=2, default=str))
    if config.report_json_out:
        write_json(config.report_json_out, report_payload)
    return 0


def main(argv: list[str]) -> int:
    try:
        return asyncio.run(async_main(argv))
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
