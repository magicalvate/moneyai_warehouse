# 腾讯云 COS 分区数据 -> BigQuery

你的原始数据路径是按 `dt` 分区落在 COS（例如 `cos://dmt-kafka-west-1318812101/ods_kafka/user_trace_ai/dt=2026-02-13/`）。

本目录脚本用于按日分区把数据加载到 BigQuery。

## 脚本
- `sync_partition_to_bq.py`
- `sync_partition_via_gcs.py`（推荐，先入 GCS 再加载 BigQuery）
- `cloud_run_entrypoint_tos_gcs.py`（Cloud Run Job 入口）
- `deploy_tos_gcs_job.sh`（部署 Cloud Run Job）
- `create_scheduler_tos_gcs_job.sh`（配置每天定时）

## 运行前准备
```bash
pip install -r requirements.txt
```

设置环境变量（COS，脚本也兼容 TOS_*）：
```bash
export COS_ENDPOINT="https://cos.ap-guangzhou.myqcloud.com"  # 按你的地域替换
export COS_ACCESS_KEY="你的AK"
export COS_SECRET_KEY="你的SK"
export COS_REGION="ap-guangzhou"

export BQ_PROJECT="gen-lang-client-0119204951"
export BQ_LOCATION="US"
export BQ_DATASET="ods_kafka"
```

## 执行同步（按 dt 分区）
```bash
python jobs/tencent_tos_to_bigquery/sync_partition_to_bq.py \
  --source-uri-prefix "cos://dmt-kafka-west-1318812101/ods_kafka/user_trace_ai" \
  --dt "2026-02-13" \
  --bq-table "user_trace_ai"
```

## 推荐方案：TOS -> GCS -> BigQuery
```bash
python jobs/tencent_tos_to_bigquery/sync_partition_via_gcs.py \
  --source-uri-prefix "cos://dmt-kafka-west-1318812101/ods_kafka/user_trace_ai" \
  --dt "2026-02-13" \
  --gcs-bucket "your-raw-bucket" \
  --gcs-prefix "raw/ods_kafka/user_trace_ai" \
  --bq-dataset "ods_kafka" \
  --bq-table "user_trace_ai"
```

- 如果不传 `--dt`，默认取上海时区昨天。

## 写入模式
- 默认 `WRITE_TRUNCATE`：该次任务会用本次文件覆盖目标表
- 若你希望累加写入，可加参数：
```bash
--write-disposition WRITE_APPEND
```

## 定时（Cloud Run Job + Cloud Scheduler）
1) 部署任务（会自动把 COS 凭证放入 Secret Manager）：
```bash
export GCS_BUCKET="your-raw-bucket"
export COS_ENDPOINT="your-endpoint"
export COS_ACCESS_KEY="your-ak"
export COS_SECRET_KEY="your-sk"

./jobs/tencent_tos_to_bigquery/deploy_tos_gcs_job.sh
```

2) 配置每天定时（默认 02:30）：
```bash
./jobs/tencent_tos_to_bigquery/create_scheduler_tos_gcs_job.sh
```
