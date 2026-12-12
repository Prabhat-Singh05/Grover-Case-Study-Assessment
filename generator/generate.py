import argparse
import json
import os
import random
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import boto3

MIN_BYTES = 3_000
MAX_BYTES = 15_000


def rental_event(arrival):
    occurred = arrival - timedelta(seconds=random.randint(120, 7 * 86400))
    cents = random.randint(499, 29999)
    country, currency = random.choice([("DE", "EUR"), ("NL", "EUR"), ("US", "USD")])
    return {
        "event_id": str(uuid4()),
        "event_type": random.choice(["rental_started", "rental_renewed", "rental_returned"]),
        "event_timestamp": occurred.isoformat(),
        "event_updated_at": occurred.isoformat(),
        "customer_id": f"customer-{random.randrange(1000)}",
        "order_id": str(uuid4()),
        "product_id": f"product-{random.randrange(100)}",
        "country": country,
        "currency": currency,
        "amount": f"{cents // 100}.{cents % 100:02d}",
        "schema_version": 1,
    }


def build_file(arrival):
    events = [rental_event(arrival) for _ in range(random.randint(10, 30))]

    # Record a billing adjustment for the first rental.
    correction = events[0].copy()
    correction.update(event_updated_at=arrival.isoformat(), amount="19.99",
                      attributes={"reason": "billing_adjustment"})
    events.append(correction)

    body = "".join(json.dumps(event) + "\n" for event in events).encode("utf-8")
    if not MIN_BYTES <= len(body) <= MAX_BYTES:
        raise ValueError("Generated file outside the required byte range")
    return body, len(events)


def main():
    parser = argparse.ArgumentParser(description="Upload synthetic rental events to S3.")
    parser.add_argument("--bucket", default=os.getenv("S3_BUCKET"))
    parser.add_argument("--region", default=os.getenv("AWS_DEFAULT_REGION"))
    parser.add_argument("--prefix", default=os.getenv("S3_PREFIX", "ecommerce/events/"))
    parser.add_argument("--days", type=int, default=3)
    parser.add_argument("--files-per-day", type=int,
                        help="Set a fixed daily count (default: random from 10 to 20).")
    args = parser.parse_args()
    prefix = args.prefix.strip("/")
    if not args.bucket or not args.region or not prefix:
        parser.error("Supply a bucket, region and nonempty prefix")
    if args.days < 1 or (args.files_per_day is not None and args.files_per_day < 1):
        parser.error("Days and files per day must be positive")

    s3 = boto3.client("s3", region_name=args.region)
    now = datetime.now(UTC).replace(microsecond=0)
    total_files = 0
    total_events = 0
    for offset in reversed(range(args.days)):
        arrival = now - timedelta(days=offset)
        day = arrival.date().isoformat()
        sizes = []
        events = 0
        daily_count = args.files_per_day or random.randint(10, 20)
        for _ in range(daily_count):
            body, rows = build_file(arrival)
            key = f"{prefix}/ingestion_date={day}/{uuid4().hex}.json"
            s3.put_object(
                Bucket=args.bucket, Key=key, Body=body,
                ContentType="application/x-ndjson", IfNoneMatch="*",
            )
            sizes.append(len(body))
            events += rows
        total_files += len(sizes)
        total_events += events
        print(f"date={day} files={len(sizes)} events={events} "
              f"min_bytes={min(sizes)} max_bytes={max(sizes)}")
    print(f"total_files={total_files} total_events={total_events}")


if __name__ == "__main__":
    main()
