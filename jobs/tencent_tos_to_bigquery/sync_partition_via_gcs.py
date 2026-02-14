"""按 dt 分区: COS/TOS -> GCS -> BigQuery。

保留现有直传脚本 `sync_partition_to_bq.py`，本脚本是更稳定的 GCS 中转方案。
"""

from __future__ import annotations

import argparse
import os
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from urllib.parse import urlparse

import boto3
from botocore.config import Config
from dotenv import load_dotenv
from google.cloud import bigquery, storage

load_dotenv()


@dataclass(frozen=True)
class FileFormat:
    source_format: str
    compression: str | None = None


def parse_object_store_uri(uri: str) -> tuple[str, str]:
    parsed = urlparse(uri)
    if parsed.scheme not in {"cos", "tos", "s3"}:
        raise ValueError(f"仅支持 cos:// / tos:// / s3:// 路径，当前为: {uri}")
    return parsed.netloc, parsed.path.lstrip("/")


def yesterday_shanghai() -> str:
    # 无额外依赖实现（本项目避免引入时区库）
    now_utc = datetime.utcnow() + timedelta(hours=8)
    y = now_utc.date() - timedelta(days=1)
    return y.isoformat()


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
        raise RuntimeError("缺少 COS_ENDPOINT/COS_ACCESS_KEY/COS_SECRET_KEY（或兼容 TOS_*）")

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name=region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "virtual"}),
    )


def list_object_store_files(client, bucket: str, prefix: str) -> list[str]:
    keys: list[str] = []
    token = None
    while True:
        kwargs = {"Bucket": bucket, "Prefix": prefix, "MaxKeys": 1000}
        if token:
            kwargs["ContinuationToken"] = token
        resp = client.list_objects_v2(**kwargs)
        for obj in resp.get("Contents", []):
            key = obj["Key"]
            if not key.endswith("/"):
                keys.append(key)
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")
    return keys


def detect_format(file_name: str) -> FileFormat:
    lower = file_name.lower()
    if lower.endswith(".orc"):
        return FileFormat(bigquery.SourceFormat.ORC)
    if lower.endswith(".parquet"):
        return FileFormat(bigquery.SourceFormat.PARQUET)
    if lower.endswith(".json") or lower.endswith(".ndjson") or lower.endswith(".jsonl"):
        return FileFormat(bigquery.SourceFormat.NEWLINE_DELIMITED_JSON)
    if lower.endswith(".csv"):
        return FileFormat(bigquery.SourceFormat.CSV)
    if lower.endswith(".json.gz") or lower.endswith(".ndjson.gz") or lower.endswith(".jsonl.gz"):
        return FileFormat(bigquery.SourceFormat.NEWLINE_DELIMITED_JSON, bigquery.Compression.GZIP)
    if lower.endswith(".csv.gz"):
        return FileFormat(bigquery.SourceFormat.CSV, bigquery.Compression.GZIP)
    raise RuntimeError(f"不支持的文件格式: {file_name}")


def upload_object_store_to_gcs(
    store_client,
    store_bucket: str,
    store_keys: list[str],
    gcs_bucket: str,
    gcs_prefix: str,
) -> tuple[list[str], dict[FileFormat, list[str]]]:
    gcs_client = storage.Client()
    bucket = gcs_client.bucket(gcs_bucket)
    uris: list[str] = []
    grouped: dict[FileFormat, list[str]] = defaultdict(list)

    for key in store_keys:
        object_name = f"{gcs_prefix.rstrip('/')}/{key.split('/')[-1]}"
        blob = bucket.blob(object_name)

        resp = store_client.get_object(Bucket=store_bucket, Key=key)
        body = resp["Body"]
        blob.upload_from_file(body, rewind=True)
        body.close()

        uri = f"gs://{gcs_bucket}/{object_name}"
        uris.append(uri)
        grouped[detect_format(key)].append(uri)
        print(f"[UPLOAD] s3://{store_bucket}/{key} -> {uri}")

    return uris, grouped


def load_gcs_to_bq(
    grouped_uris: dict[FileFormat, list[str]],
    table_id: str,
    write_disposition: str,
    location: str,
) -> None:
    bq = bigquery.Client(location=location)
    first = True
    for fmt, uris in grouped_uris.items():
        job_config = bigquery.LoadJobConfig(
            source_format=fmt.source_format,
            autodetect=True,
            write_disposition=(
                bigquery.WriteDisposition.WRITE_TRUNCATE
                if first and write_disposition == "WRITE_TRUNCATE"
                else bigquery.WriteDisposition.WRITE_APPEND
            ),
            compression=fmt.compression,
        )
        if fmt.source_format == bigquery.SourceFormat.CSV:
            job_config.skip_leading_rows = 1

        job = bq.load_table_from_uri(uris, table_id, job_config=job_config)
        job.result()
        first = False
        print(f"[LOAD] {len(uris)} files -> {table_id}, format={fmt.source_format}, compression={fmt.compression}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-uri-prefix", required=True, help="例如 cos://bucket/ods_kafka/user_trace_ai")
    parser.add_argument("--dt", default=None, help="分区日期 yyyy-mm-dd，默认取上海时区昨天")
    parser.add_argument("--gcs-bucket", required=True, help="GCS bucket 名称，不带 gs://")
    parser.add_argument("--gcs-prefix", default="raw/ods_kafka/user_trace_ai", help="GCS 前缀")
    parser.add_argument("--bq-dataset", default=os.getenv("BQ_DATASET", "ods_kafka"))
    parser.add_argument("--bq-table", required=True)
    parser.add_argument("--write-disposition", default="WRITE_TRUNCATE", choices=["WRITE_TRUNCATE", "WRITE_APPEND"])
    args = parser.parse_args()

    dt = args.dt or yesterday_shanghai()
    project = os.getenv("BQ_PROJECT")
    location = os.getenv("BQ_LOCATION", "US")
    if not project:
        raise RuntimeError("缺少 BQ_PROJECT")

    source_bucket, base_prefix = parse_object_store_uri(args.source_uri_prefix)
    source_prefix = base_prefix.rstrip("/") + f"/dt={dt}/"
    gcs_prefix = f"{args.gcs_prefix.rstrip('/')}/dt={dt}"
    table_id = f"{project}.{args.bq_dataset}.{args.bq_table}"

    bq = bigquery.Client(project=project, location=location)
    bq.create_dataset(bigquery.Dataset(f"{project}.{args.bq_dataset}"), exists_ok=True)

    store_client = create_object_store_client()
    keys = list_object_store_files(store_client, source_bucket, source_prefix)
    if not keys:
        raise RuntimeError(f"未找到分区文件: {args.source_uri_prefix.rstrip('/')}/dt={dt}/")

    print(f"[INFO] dt={dt}, files={len(keys)}")
    _, grouped = upload_object_store_to_gcs(store_client, source_bucket, keys, args.gcs_bucket, gcs_prefix)
    load_gcs_to_bq(grouped, table_id, args.write_disposition, location)
    print(f"[DONE] {table_id}")


if __name__ == "__main__":
    main()
