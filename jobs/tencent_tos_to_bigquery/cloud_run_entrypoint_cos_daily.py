"""Cloud Run Job 入口：按美东时区每天回灌前一天 COS dt 分区到 BigQuery。"""

from __future__ import annotations

import os
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo


def required_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"缺少环境变量: {name}")
    return value


def main() -> None:
    base = Path(__file__).resolve().parent
    script = base / "backfill_cos_orc_to_bq_partitions.py"

    source_uri_prefix = required_env("SOURCE_URI_PREFIX")
    bq_table = required_env("BQ_TABLE")
    bq_dataset = os.getenv("BQ_DATASET", "ods")
    dict_path = os.getenv(
        "DICT_PATH",
        "jobs/tencent_tos_to_bigquery/user_trace_ai_field_dictionary.json",
    )

    # 支持强制指定 DT（用于补数），否则取美东昨天
    dt = os.getenv("DT", "").strip()
    if not dt:
        tz_name = os.getenv("TZ_NAME", "America/New_York")
        now_local = datetime.now(ZoneInfo(tz_name))
        dt = (now_local.date() - timedelta(days=1)).isoformat()

    cmd = [
        sys.executable,
        str(script),
        "--source-uri-prefix",
        source_uri_prefix,
        "--bq-table",
        bq_table,
        "--bq-dataset",
        bq_dataset,
        "--start-date",
        dt,
        "--end-date",
        dt,
        "--dict-path",
        dict_path,
        "--replace-partition",
    ]
    subprocess.check_call(cmd, env=os.environ.copy())


if __name__ == "__main__":
    main()
