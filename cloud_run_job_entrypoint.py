"""Cloud Run Job 入口：执行每日全量同步（MySQL -> CSV -> BigQuery）。"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path


def main() -> None:
    base_dir = Path(__file__).resolve().parent
    data_dir = Path(os.getenv("DATA_DIR", "/tmp/data"))
    sync_tables_env = os.getenv("SYNC_TABLES", "").strip()
    if sync_tables_env:
        table_names = [t.strip() for t in sync_tables_env.split(",") if t.strip()]
    elif os.getenv("SYNC_TABLE", "").strip():
        table_names = [os.getenv("SYNC_TABLE", "trade_pay_order").strip()]
    else:
        table_names = ["trade_pay_order", "tags", "user_tag"]

    os.environ["DATA_DIR"] = str(data_dir)
    data_dir.mkdir(parents=True, exist_ok=True)

    for table_name in table_names:
        # Cloud Run 的文件系统是临时的；每次启动时把仓库内 schema 复制到可写目录。
        packaged_schema = base_dir / "data" / f"{table_name}_schema.json"
        runtime_schema = data_dir / f"{table_name}_schema.json"
        if packaged_schema.exists() and not runtime_schema.exists():
            shutil.copy2(packaged_schema, runtime_schema)
            print(f"[INFO] Copied schema to runtime: {runtime_schema}")

        os.environ["SYNC_TABLE"] = table_name
        print(f"[INFO] Start syncing table: {table_name}")
        subprocess.check_call([sys.executable, str(base_dir / "step1_mysql_to_csv.py")])
        subprocess.check_call([sys.executable, str(base_dir / "step2_csv_to_bq.py")])
        print(f"[INFO] Finished syncing table: {table_name}")


if __name__ == "__main__":
    main()
