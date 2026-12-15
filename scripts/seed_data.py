#!/usr/bin/env python3
"""Deterministic seed data generator and Postgres loader for Day 28 Capstone."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import sys
from datetime import datetime, timedelta, timezone
from typing import Any

REGIONS: tuple[str, ...] = (
    "Hà Nội",
    "TP.HCM",
    "Đà Nẵng",
    "Hải Phòng",
    "Cần Thơ",
    "Bình Dương",
    "Đồng Nai",
    "Bắc Ninh",
)

SEGMENTS: tuple[str, ...] = ("sme", "mid", "enterprise")
SEGMENT_WEIGHTS: tuple[float, ...] = (0.55, 0.30, 0.15)
SEGMENT_CREDIT_CAPS: dict[str, int] = {
    "sme": 400_000_000,
    "mid": 2_000_000_000,
    "enterprise": 10_000_000_000,
}

ACCOUNT_STATUSES: tuple[str, ...] = ("active", "paused", "pending")
ACCOUNT_STATUS_WEIGHTS: tuple[float, ...] = (0.78, 0.12, 0.10)

ORDER_STATUSES: tuple[str, ...] = ("draft", "confirmed", "paid")
ORDER_STATUS_WEIGHTS: tuple[float, ...] = (0.15, 0.35, 0.50)

CREDIT_REQ_STATUSES: tuple[str, ...] = ("submitted", "approved", "rejected")
CREDIT_REQ_STATUS_WEIGHTS: tuple[float, ...] = (0.40, 0.40, 0.20)

COMPANY_PREFIXES: tuple[str, ...] = (
    "Công ty TNHH",
    "Công ty Cổ phần",
    "Tập đoàn",
    "Công ty TNHH MTV",
    "Tổng Công ty",
)

COMPANY_CORES: tuple[str, ...] = (
    "An Phát",
    "Bình Minh",
    "Cửu Long",
    "Đại Nam",
    "Đông Á",
    "Gia Định",
    "Hải Âu",
    "Hoàng Gia",
    "Hòa Bình",
    "Hưng Thịnh",
    "Khải Hoàn",
    "Kinh Bắc",
    "Lạc Việt",
    "Long Thành",
    "Minh Châu",
    "Nam Việt",
    "Ngọc Hà",
    "Nhật Tân",
    "Phú Mỹ",
    "Phương Đông",
    "Quang Minh",
    "Sài Gòn",
    "Sông Hồng",
    "Tân Cảng",
    "Thái Bình",
    "Thành Công",
    "Thiên Long",
    "Thịnh Vượng",
    "Tiến Phát",
    "Toàn Cầu",
    "Trường Sơn",
    "Vạn Xuân",
    "Việt Tiến",
    "Vĩnh Tường",
    "Xuân Mai",
)

COMPANY_INDUSTRIES: tuple[str, ...] = (
    "Thương mại",
    "Logistics",
    "Sản xuất",
    "Công nghệ",
    "Xây dựng",
    "Vật liệu",
    "Cơ khí",
    "Thực phẩm",
    "Dệt may",
    "Điện tử",
    "Nông sản",
    "Vận tải",
    "Bao bì",
    "Hóa chất",
    "Nội thất",
)

CREDIT_REASONS: tuple[str, ...] = (
    "Mở rộng hạn mức cho đơn hàng quý 4",
    "Bổ sung vốn lưu động nhập nguyên vật liệu",
    "Tăng công suất dây chuyền sản xuất",
    "Đáp ứng hợp đồng cung ứng dài hạn",
    "Mở rộng chi nhánh phân phối khu vực",
    "Thanh toán lô hàng thiết bị công nghiệp",
    "Chuẩn bị nguồn hàng cao điểm Tết",
    "Nâng cấp hệ thống kho vận và giao nhận",
)

BASE_EPOCH = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)


def _det_timestamp(rng: random.Random, min_days: int = 0, max_days: int = 180) -> str:
    delta = timedelta(
        days=rng.randint(min_days, max_days),
        hours=rng.randint(0, 23),
        minutes=rng.randint(0, 59),
        seconds=rng.randint(0, 59),
    )
    return (BASE_EPOCH + delta).isoformat()


def generate_dataset(
    seed: int = 28,
    num_accounts: int = 200,
    num_orders: int = 2000,
    num_credit_requests: int = 300,
) -> dict[str, list[dict[str, Any]]]:
    """Generate deterministic Vietnamese CRM/ERP dataset."""
    rng = random.Random(seed)

    accounts: list[dict[str, Any]] = []
    account_segments: dict[str, str] = {}

    for i in range(num_accounts):
        account_id = f"C-{1001 + i}"
        prefix = rng.choice(COMPANY_PREFIXES)
        core = rng.choice(COMPANY_CORES)
        industry = rng.choice(COMPANY_INDUSTRIES)
        region = rng.choice(REGIONS)
        segment = rng.choices(SEGMENTS, weights=SEGMENT_WEIGHTS, k=1)[0]
        status = rng.choices(ACCOUNT_STATUSES, weights=ACCOUNT_STATUS_WEIGHTS, k=1)[0]

        cap_m = SEGMENT_CREDIT_CAPS[segment] // 1_000_000
        if segment == "sme":
            min_m = 20
        elif segment == "mid":
            min_m = 200
        else:
            min_m = 1000
        credit_vnd = rng.randint(min_m, cap_m) * 1_000_000

        display_name = f"{prefix} {industry} {core} {i + 1:03d}"
        account_segments[account_id] = segment
        accounts.append(
            {
                "id": account_id,
                "display_name": display_name,
                "region": region,
                "segment": segment,
                "status": status,
                "credit_vnd": credit_vnd,
                "updated_at": _det_timestamp(rng, 0, 120),
            }
        )

    account_ids = [a["id"] for a in accounts]

    orders: list[dict[str, Any]] = []
    for i in range(num_orders):
        order_id = f"O-{10001 + i}"
        account_id = rng.choice(account_ids)
        seg = account_segments[account_id]
        if seg == "sme":
            amount_m = rng.randint(5, 120)
        elif seg == "mid":
            amount_m = rng.randint(20, 400)
        else:
            amount_m = rng.randint(50, 1500)

        orders.append(
            {
                "id": order_id,
                "account_id": account_id,
                "amount_vnd": amount_m * 1_000_000,
                "status": rng.choices(ORDER_STATUSES, weights=ORDER_STATUS_WEIGHTS, k=1)[0],
                "updated_at": _det_timestamp(rng, 10, 170),
            }
        )

    credit_requests: list[dict[str, Any]] = []
    for i in range(num_credit_requests):
        req_id = f"R-{10001 + i}"
        account_id = rng.choice(account_ids)
        seg = account_segments[account_id]
        if seg == "sme":
            req_m = rng.randint(10, 150)
        elif seg == "mid":
            req_m = rng.randint(50, 500)
        else:
            req_m = rng.randint(100, 2000)

        credit_requests.append(
            {
                "id": req_id,
                "account_id": account_id,
                "requested_vnd": req_m * 1_000_000,
                "reason": rng.choice(CREDIT_REASONS),
                "status": rng.choices(CREDIT_REQ_STATUSES, weights=CREDIT_REQ_STATUS_WEIGHTS, k=1)[0],
                "idempotency_key": f"seed-{seed}-cr-{10001 + i}",
                "updated_at": _det_timestamp(rng, 20, 180),
            }
        )

    return {
        "accounts": accounts,
        "orders": orders,
        "credit_requests": credit_requests,
    }


def compute_checksum(dataset: dict[str, list[dict[str, Any]]]) -> str:
    """Compute canonical SHA256 hex digest of generated dataset."""
    canonical = json.dumps(dataset, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _connect_postgres():
    """Connect to Postgres using environment variables (psycopg3 or psycopg2)."""
    dsn = os.environ.get("DATABASE_URL")
    host = os.environ.get("PGHOST", "127.0.0.1")
    port = int(os.environ.get("PGPORT", "5432"))
    dbname = os.environ.get("PGDATABASE", "capstone")
    user = os.environ.get("PGUSER", "postgres")
    password = os.environ.get("PGPASSWORD") or os.environ.get("PG_ADMIN_PASSWORD")

    if not dsn and not password:
        raise RuntimeError(
            "Database credentials missing: set DATABASE_URL or PGPASSWORD / PG_ADMIN_PASSWORD."
        )

    try:
        import psycopg  # type: ignore

        if dsn:
            return psycopg.connect(dsn)
        return psycopg.connect(
            host=host, port=port, dbname=dbname, user=user, password=password
        )
    except ImportError:
        import psycopg2  # type: ignore

        if dsn:
            return psycopg2.connect(dsn)
        return psycopg2.connect(
            host=host, port=port, dbname=dbname, user=user, password=password
        )


def load_to_postgres(dataset: dict[str, list[dict[str, Any]]]) -> None:
    """Upsert generated dataset into Postgres capstone database."""
    conn = _connect_postgres()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.executemany(
                    """
                    INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd, updated_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (id) DO UPDATE SET
                        display_name = EXCLUDED.display_name,
                        region = EXCLUDED.region,
                        segment = EXCLUDED.segment,
                        status = EXCLUDED.status,
                        credit_vnd = EXCLUDED.credit_vnd,
                        updated_at = EXCLUDED.updated_at
                    """,
                    [
                        (
                            a["id"],
                            a["display_name"],
                            a["region"],
                            a["segment"],
                            a["status"],
                            a["credit_vnd"],
                            a["updated_at"],
                        )
                        for a in dataset["accounts"]
                    ],
                )
                cur.executemany(
                    """
                    INSERT INTO erp.orders (id, account_id, amount_vnd, status, updated_at)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (id) DO UPDATE SET
                        account_id = EXCLUDED.account_id,
                        amount_vnd = EXCLUDED.amount_vnd,
                        status = EXCLUDED.status,
                        updated_at = EXCLUDED.updated_at
                    """,
                    [
                        (
                            o["id"],
                            o["account_id"],
                            o["amount_vnd"],
                            o["status"],
                            o["updated_at"],
                        )
                        for o in dataset["orders"]
                    ],
                )
                cur.executemany(
                    """
                    INSERT INTO erp.credit_requests (
                        id, account_id, requested_vnd, reason, status, idempotency_key, updated_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (id) DO UPDATE SET
                        account_id = EXCLUDED.account_id,
                        requested_vnd = EXCLUDED.requested_vnd,
                        reason = EXCLUDED.reason,
                        status = EXCLUDED.status,
                        idempotency_key = EXCLUDED.idempotency_key,
                        updated_at = EXCLUDED.updated_at
                    """,
                    [
                        (
                            r["id"],
                            r["account_id"],
                            r["requested_vnd"],
                            r["reason"],
                            r["status"],
                            r["idempotency_key"],
                            r["updated_at"],
                        )
                        for r in dataset["credit_requests"]
                    ],
                )
    finally:
        conn.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Deterministic Day 28 seed data generator")
    parser.add_argument("--seed", type=int, default=28, help="PRNG seed (default: 28)")
    parser.add_argument(
        "--out-checksum",
        action="store_true",
        help="Print only the SHA256 checksum of generated data",
    )
    parser.add_argument(
        "--load-db",
        action="store_true",
        help="Load generated data into Postgres capstone database",
    )
    args = parser.parse_args(argv)

    dataset = generate_dataset(seed=args.seed)
    checksum = compute_checksum(dataset)

    if args.load_db:
        load_to_postgres(dataset)

    if args.out_checksum:
        print(checksum)
    else:
        print(
            f"seed={args.seed} accounts={len(dataset['accounts'])} "
            f"orders={len(dataset['orders'])} credit_requests={len(dataset['credit_requests'])} "
            f"sha256={checksum}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
