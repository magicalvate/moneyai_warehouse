"""Cloud Run Job 入口：按天执行 TOS -> GCS -> BigQuery。"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path


def required_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"缺少环境变量: {name}")
    return value


def main() -> None:
    base = Path(__file__).resolve().parent
    script = base / "sync_partition_via_gcs.py"

    source_uri_prefix = required_env("SOURCE_URI_PREFIX")
    gcs_bucket = required_env("GCS_BUCKET")
    bq_table = required_env("BQ_TABLE")
    gcs_prefix = os.getenv("GCS_PREFIX", "raw/ods_kafka/user_trace_ai")
    bq_dataset = os.getenv("BQ_DATASET", "ods_kafka")
    dt = os.getenv("DT", "")  # 不传则脚本内部取上海时区昨天

    cmd = [
        sys.executable,
        str(script),
        "--source-uri-prefix",
        source_uri_prefix,
        "--gcs-bucket",
        gcs_bucket,
        "--gcs-prefix",
        gcs_prefix,
        "--bq-dataset",
        bq_dataset,
        "--bq-table",
        bq_table,
    ]
    if dt:
        cmd.extend(["--dt", dt])

    subprocess.check_call(cmd, env=os.environ.copy())


if __name__ == "__main__":
    main()
