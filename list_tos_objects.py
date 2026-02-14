"""列出 tos:// 路径下的对象，快速查看目录结构和样例文件。

用法示例:
  python list_tos_objects.py --uri "tos://dmt-data-kafka-new-1318812101"
  python list_tos_objects.py --uri "tos://bucket/path/" --max-keys 200 --max-pages 3

环境变量（必填）:
  TOS_ENDPOINT   例如: https://tos-cn-beijing.volces.com 或你的 S3 兼容 endpoint
  TOS_ACCESS_KEY
  TOS_SECRET_KEY

可选:
  TOS_REGION     默认 auto
"""

from __future__ import annotations

import argparse
import os
from dataclasses import dataclass
from urllib.parse import urlparse

import boto3
from botocore.config import Config


@dataclass
class TOSPath:
    bucket: str
    prefix: str


def parse_tos_uri(uri: str) -> TOSPath:
    parsed = urlparse(uri)
    if parsed.scheme != "tos":
        raise ValueError(f"只支持 tos://，当前为: {uri}")
    bucket = parsed.netloc
    prefix = parsed.path.lstrip("/")
    if prefix and not prefix.endswith("/"):
        prefix += "/"
    return TOSPath(bucket=bucket, prefix=prefix)


def create_s3_client():
    endpoint = os.getenv("TOS_ENDPOINT")
    access_key = os.getenv("TOS_ACCESS_KEY")
    secret_key = os.getenv("TOS_SECRET_KEY")
    region = os.getenv("TOS_REGION", "auto")

    if not endpoint or not access_key or not secret_key:
        raise RuntimeError("请先设置 TOS_ENDPOINT / TOS_ACCESS_KEY / TOS_SECRET_KEY")

    session = boto3.session.Session()
    return session.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name=region,
        config=Config(signature_version="s3v4"),
    )


def list_objects(uri: str, max_keys: int, max_pages: int) -> None:
    path = parse_tos_uri(uri)
    client = create_s3_client()

    continuation_token = None
    total_files = 0
    page = 0

    print(f"Bucket: {path.bucket}")
    print(f"Prefix: {path.prefix or '(root)'}")
    print("-" * 80)

    while page < max_pages:
        kwargs = {
            "Bucket": path.bucket,
            "Prefix": path.prefix,
            "Delimiter": "/",
            "MaxKeys": max_keys,
        }
        if continuation_token:
            kwargs["ContinuationToken"] = continuation_token

        resp = client.list_objects_v2(**kwargs)
        page += 1

        prefixes = resp.get("CommonPrefixes", [])
        objects = resp.get("Contents", [])

        print(f"[Page {page}]")
        if prefixes:
            print("目录:")
            for p in prefixes:
                print(f"  - {p['Prefix']}")

        if objects:
            print("文件样例:")
            for obj in objects[:20]:
                print(f"  - {obj['Key']}  ({obj['Size']} bytes)")
            total_files += len(objects)
            if len(objects) > 20:
                print(f"  ... 本页其余 {len(objects) - 20} 个文件已省略")
        else:
            print("  (当前页无文件)")

        is_truncated = resp.get("IsTruncated", False)
        continuation_token = resp.get("NextContinuationToken")
        print(f"IsTruncated={is_truncated}")
        print("-" * 80)

        if not is_truncated:
            break

    print(f"已扫描页数: {page}")
    print(f"累计文件数(按返回结果): {total_files}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--uri", required=True, help="例如: tos://bucket/prefix/")
    parser.add_argument("--max-keys", type=int, default=1000, help="每页最多返回对象数")
    parser.add_argument("--max-pages", type=int, default=5, help="最多扫描页数")
    args = parser.parse_args()

    list_objects(args.uri, max_keys=args.max_keys, max_pages=args.max_pages)


if __name__ == "__main__":
    main()
