"""按 dt 分区从腾讯云 COS/TOS（S3 兼容）同步数据到 BigQuery。

示例:
  python jobs/tencent_tos_to_bigquery/sync_partition_to_bq.py \
    --source-uri-prefix "cos://dmt-kafka-west-1318812101/ods_kafka/user_trace_ai" \
    --dt "2026-02-13" \
    --bq-table "user_trace_ai"

必需环境变量:
  COS_ENDPOINT（或 TOS_ENDPOINT）
  COS_ACCESS_KEY（或 TOS_ACCESS_KEY）
  COS_SECRET_KEY（或 TOS_SECRET_KEY）
  BQ_PROJECT

可选环境变量:
  COS_REGION=auto（或 TOS_REGION）
  BQ_LOCATION=US
  BQ_DATASET=ods_kafka
"""

from __future__ import annotations

import argparse
import hashlib
import os
import tempfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
import random
import time
from urllib.parse import urlparse

import boto3
from botocore.config import Config
from dotenv import load_dotenv
from google.cloud import bigquery
import pyarrow.orc as orc

load_dotenv()


def parse_object_store_uri(uri: str) -> tuple[str, str]:
    parsed = urlparse(uri)
    if parsed.scheme not in {"cos", "tos", "s3"}:
        raise ValueError(f"仅支持 cos:// / tos:// / s3:// 路径，当前为: {uri}")
    bucket = parsed.netloc
    prefix = parsed.path.lstrip("/")
    return bucket, prefix


def create_object_store_client():
    endpoint = os.getenv("COS_ENDPOINT") or os.getenv("TOS_ENDPOINT")
    access_key = (
        os.getenv("COS_SECRET_ID")
        or os.getenv("COS_ACCESS_KEY")
        or os.getenv("TOS_ACCESS_KEY")
    )
    secret_key = os.getenv("COS_SECRET_KEY") or os.getenv("TOS_SECRET_KEY")
    region = os.getenv("COS_REGION") or os.getenv("TOS_REGION", "auto")
    if not endpoint or not access_key or not secret_key:
        raise RuntimeError(
            "请先设置 COS_ENDPOINT / COS_ACCESS_KEY / COS_SECRET_KEY "
            "(或兼容的 TOS_* 变量)"
        )
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name=region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "virtual"}),
    )


def list_files(client, bucket: str, prefix: str) -> list[dict]:
    files: list[dict] = []
    token = None
    while True:
        kwargs = {"Bucket": bucket, "Prefix": prefix, "MaxKeys": 1000}
        if token:
            kwargs["ContinuationToken"] = token
        resp = client.list_objects_v2(**kwargs)
        for obj in resp.get("Contents", []):
            key = obj["Key"]
            if key.endswith("/"):
                continue
            files.append(obj)
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")
    return files


def infer_load_config(file_name: str) -> bigquery.LoadJobConfig:
    lower = file_name.lower()

    if lower.endswith(".orc"):
        return bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.ORC,
            autodetect=True,
        )

    if lower.endswith(".parquet"):
        return bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            autodetect=True,
        )

    if lower.endswith(".json") or lower.endswith(".ndjson") or lower.endswith(".jsonl"):
        return bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            autodetect=True,
        )

    if lower.endswith(".csv"):
        return bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.CSV,
            autodetect=True,
            skip_leading_rows=1,
        )

    if lower.endswith(".json.gz") or lower.endswith(".ndjson.gz") or lower.endswith(".jsonl.gz"):
        return bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            autodetect=True,
            compression=bigquery.Compression.GZIP,
        )

    if lower.endswith(".csv.gz"):
        return bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.CSV,
            autodetect=True,
            skip_leading_rows=1,
            compression=bigquery.Compression.GZIP,
        )

    raise RuntimeError(f"无法通过后缀识别文件格式: {file_name}")


def infer_load_config_by_content(local_file: Path) -> bigquery.LoadJobConfig:
    """当文件没有后缀时，基于文件头做兜底识别。"""
    with local_file.open("rb") as f:
        head = f.read(8)

    # Parquet magic bytes: PAR1
    if head.startswith(b"PAR1"):
        return bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            autodetect=True,
        )

    # ORC 文件在 pyarrow.orc 可被直接识别（很多离线链路文件无后缀）
    try:
        _ = orc.ORCFile(str(local_file))
        return bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.ORC,
            autodetect=True,
        )
    except Exception:
        pass

    # 其他情况先按 JSON Lines 尝试（Kafka trace 常见格式）
    return bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        autodetect=True,
    )


def process_one_file(
    *,
    key: str,
    index: int,
    bucket: str,
    tmp_dir: Path,
    table_id: str,
    project: str,
    location: str,
    write_disposition: str,
    max_retries: int,
) -> None:
    """下载单个对象并导入 BigQuery。"""
    # 线程内创建客户端，避免共享连接带来的不确定性
    store_client = create_object_store_client()
    bq = bigquery.Client(project=project, location=location)

    # 用 hash 防止同名文件冲突（不同子目录可能同名）
    key_hash = hashlib.md5(key.encode("utf-8")).hexdigest()[:8]
    local_file = tmp_dir / f"{index}_{key_hash}_{Path(key).name}"
    store_client.download_file(bucket, key, str(local_file))

    try:
        job_config = infer_load_config(local_file.name)
    except RuntimeError:
        job_config = infer_load_config_by_content(local_file)
    job_config.write_disposition = write_disposition

    print(f"[LOAD] {key} -> {table_id} ({job_config.source_format}, {write_disposition})")
    attempt = 0
    while True:
        try:
            with local_file.open("rb") as f:
                job = bq.load_table_from_file(f, table_id, job_config=job_config)
            job.result()
            break
        except Exception as e:
            msg = str(e)
            is_rate_limited = ("rateLimitExceeded" in msg) or ("Exceeded rate limits" in msg)
            if (not is_rate_limited) or attempt >= max_retries:
                raise
            sleep_s = min(60, (2 ** attempt) + random.uniform(0.2, 1.0))
            print(f"[RETRY] rate limited for {key}, attempt={attempt + 1}, sleep={sleep_s:.1f}s")
            time.sleep(sleep_s)
            attempt += 1

    # 清理临时文件，降低磁盘占用
    try:
        local_file.unlink(missing_ok=True)
    except Exception:
        pass


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-uri-prefix", required=True, help="例如 cos://bucket/ods_kafka/user_trace_ai")
    parser.add_argument("--dt", required=True, help="分区日期，例如 2026-02-13")
    parser.add_argument("--bq-table", required=True, help="BigQuery 目标表名，例如 user_trace_ai")
    parser.add_argument("--bq-dataset", default=os.getenv("BQ_DATASET", "ods_kafka"))
    parser.add_argument("--write-disposition", default="WRITE_TRUNCATE", choices=["WRITE_TRUNCATE", "WRITE_APPEND"])
    parser.add_argument("--workers", type=int, default=int(os.getenv("SYNC_WORKERS", "3")), help="并发处理文件数")
    parser.add_argument("--max-retries", type=int, default=int(os.getenv("SYNC_MAX_RETRIES", "8")), help="单文件限流重试次数")
    args = parser.parse_args()

    project = os.getenv("BQ_PROJECT")
    if not project:
        raise RuntimeError("请先设置 BQ_PROJECT")

    location = os.getenv("BQ_LOCATION", "US")

    bucket, base_prefix = parse_object_store_uri(args.source_uri_prefix)
    prefix = base_prefix.rstrip("/") + f"/dt={args.dt}/"

    store_client = create_object_store_client()
    files = list_files(store_client, bucket, prefix)
    if not files:
        raise RuntimeError(f"未找到文件: {args.source_uri_prefix.rstrip('/')}/dt={args.dt}/")

    print(f"[INFO] Found {len(files)} files in {args.source_uri_prefix.rstrip('/')}/dt={args.dt}/")

    bq = bigquery.Client(project=project, location=location)
    dataset_id = f"{project}.{args.bq_dataset}"
    bq.create_dataset(bigquery.Dataset(dataset_id), exists_ok=True)
    table_id = f"{dataset_id}.{args.bq_table}"

    with tempfile.TemporaryDirectory(prefix="obj_sync_") as tmp:
        tmp_dir = Path(tmp)
        keys = [obj["Key"] for obj in files]
        first_key = keys[0]
        rest_keys = keys[1:]

        # 先串行执行首个文件，确保 WRITE_TRUNCATE 先完成
        first_write = (
            bigquery.WriteDisposition.WRITE_TRUNCATE
            if args.write_disposition == "WRITE_TRUNCATE"
            else bigquery.WriteDisposition.WRITE_APPEND
        )
        process_one_file(
            key=first_key,
            index=0,
            bucket=bucket,
            tmp_dir=tmp_dir,
            table_id=table_id,
            project=project,
            location=location,
            write_disposition=first_write,
            max_retries=args.max_retries,
        )

        # 其余文件并发追加
        if rest_keys:
            workers = max(1, args.workers)
            print(f"[INFO] parallel append workers={workers}, files={len(rest_keys)}")
            errors: list[str] = []
            with ThreadPoolExecutor(max_workers=workers) as ex:
                futures = [
                    ex.submit(
                        process_one_file,
                        key=key,
                        index=i + 1,
                        bucket=bucket,
                        tmp_dir=tmp_dir,
                        table_id=table_id,
                        project=project,
                        location=location,
                        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
                        max_retries=args.max_retries,
                    )
                    for i, key in enumerate(rest_keys)
                ]
                for fut in as_completed(futures):
                    try:
                        fut.result()
                    except Exception as e:
                        errors.append(str(e))

            if errors:
                raise RuntimeError(f"并发导入失败 {len(errors)} 个文件，首个错误: {errors[0]}")

    table = bq.get_table(table_id)
    print(f"[DONE] table={table_id}, rows={table.num_rows}")


if __name__ == "__main__":
    main()
