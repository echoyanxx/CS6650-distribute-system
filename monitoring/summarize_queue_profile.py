#!/usr/bin/env python3
import argparse
import csv
from pathlib import Path


def parse_args():
    parser = argparse.ArgumentParser(description="Summarize queue depth and lag patterns from cluster metrics CSV.")
    parser.add_argument("--input-csv", required=True)
    parser.add_argument("--output-md")
    return parser.parse_args()


def read_rows(path):
    with open(path, newline="") as handle:
        return list(csv.DictReader(handle))


def to_float(value):
    if value in ("", None):
        return None
    return float(value)


def classify_profile(depths):
    if len(depths) < 3:
        return "insufficient data"

    deltas = [depths[index] - depths[index - 1] for index in range(1, len(depths))]
    sign_changes = 0
    for index in range(1, len(deltas)):
      if deltas[index] == 0 or deltas[index - 1] == 0:
          continue
      if (deltas[index] > 0) != (deltas[index - 1] > 0):
          sign_changes += 1

    max_depth = max(depths)
    avg_depth = sum(depths) / len(depths)
    if sign_changes >= max(2, len(deltas) // 2) and max_depth > avg_depth * 1.5:
        return "sawtooth-like"
    return "stable plateau"


def summarize(rows):
    depths = [to_float(row["queue_depth_total"]) for row in rows if to_float(row["queue_depth_total"]) is not None]
    publish_rates = [to_float(row["publish_rate_per_sec"]) for row in rows if to_float(row["publish_rate_per_sec"]) is not None]
    ack_rates = [to_float(row["ack_rate_per_sec"]) for row in rows if to_float(row["ack_rate_per_sec"]) is not None]
    lag_estimates = [to_float(row["consumer_lag_estimate_ms"]) for row in rows if to_float(row["consumer_lag_estimate_ms"]) is not None]

    profile = classify_profile(depths) if depths else "no queue data"
    summary = [
        "# Queue Profile Summary",
        "",
        f"- Samples: {len(rows)}",
        f"- Queue profile: {profile}",
    ]

    if depths:
        summary.extend(
            [
                f"- Average queue depth: {sum(depths) / len(depths):.2f}",
                f"- Peak queue depth: {max(depths):.0f}",
            ]
        )
    if publish_rates:
        summary.append(f"- Average publish rate: {sum(publish_rates) / len(publish_rates):.2f} msg/sec")
    if ack_rates:
        summary.append(f"- Average ack rate: {sum(ack_rates) / len(ack_rates):.2f} msg/sec")
    if lag_estimates:
        summary.append(f"- Peak lag estimate: {max(lag_estimates):.2f} ms")

    if profile == "stable plateau":
        summary.append("- Interpretation: producer and consumer rates stayed close enough to avoid oscillating queue bursts.")
    elif profile == "sawtooth-like":
        summary.append("- Interpretation: queue depth oscillated, which usually points to consumer under-provisioning or an overly bursty polling strategy.")
    else:
        summary.append("- Interpretation: add a longer monitoring window before classifying the queue shape.")

    return "\n".join(summary) + "\n"


def main():
    args = parse_args()
    summary = summarize(read_rows(args.input_csv))
    if args.output_md:
        Path(args.output_md).write_text(summary)
    else:
        print(summary, end="")


if __name__ == "__main__":
    main()

