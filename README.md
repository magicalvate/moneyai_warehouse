# BigQuery 数据读取示例项目

这个项目演示如何从 MySQL 同步数据到 BigQuery，创建临时表后进行离线 SQL 分析，并将结果落到目标表，用于替换原先的 Presto + Hive 读取方式。

## 目录结构
- `bigquery_client.py`: BigQuery 查询封装（读取示例）
- `mysql_to_bq.py`: MySQL -> BigQuery 临时表
- `bq_transform.py`: 离线 SQL 分析并落表
- `pipeline.py`: 全流程编排
- `sql/transform.sql`: 分析 SQL 模板
- `main.py`: 读取示例入口
- `requirements.txt`: 依赖列表

## 快速开始
1. 安装依赖
   ```bash
   python -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```

2. 配置认证  
   - 本地推荐使用服务账号 key：
     ```bash
     export GOOGLE_APPLICATION_CREDENTIALS="/path/to/your-service-account.json"
     ```
   - 或使用 `gcloud auth application-default login`

3. 配置项目参数
   ```bash
   export BQ_PROJECT="your-gcp-project-id"
   export BQ_LOCATION="US"
   export BQ_STAGING_DATASET="staging"
   export BQ_TARGET_DATASET="warehouse"
   export BQ_TARGET_TABLE="fact_table"

   export MYSQL_HOST="127.0.0.1"
   export MYSQL_PORT="3306"
   export MYSQL_USER="root"
   export MYSQL_PASSWORD="your_password"
   export MYSQL_DB="your_db"
   export MYSQL_QUERY="SELECT * FROM your_table"
   # 增量同步（可选）
   # export MYSQL_LOAD_MODE="incremental"
   # export MYSQL_TABLE="your_table"
   # export MYSQL_INCREMENTAL_COLUMN="updated_at"
   # export MYSQL_INCREMENTAL_TYPE="timestamp"  # timestamp | number | string
   # export MYSQL_INITIAL_VALUE="1970-01-01 00:00:00"
   # export BQ_STATE_TABLE="__sync_state"
   ```

4. 运行全流程
   ```bash
   python pipeline.py
   ```

## 迁移思路
- MySQL 抽取 -> BigQuery 临时表（`mysql_to_bq.py`）
- 临时表离线分析 -> 落目标表（`bq_transform.py`，SQL 模板在 `sql/transform.sql`）
- 读取目标表：`bigquery.Client().query(sql)` + `job.result().to_dataframe()`

## 注意事项
- 该示例适合中小数据量。大规模同步建议使用 GCP Dataflow / Data Transfer Service / Cloud Data Fusion。
- 如需保留临时表，设置 `BQ_DROP_STAGING=false`。
- 增量同步依赖 MySQL 表中的时间戳或递增字段；如果用自定义 SQL，可在 `MYSQL_QUERY` 中使用 `{last_sync}` 占位。

## 定时同步
- 简单方式：用 `cron` 定时执行 `python pipeline.py`
- 云上方式：Cloud Scheduler + Cloud Run/Compute/VM 执行该脚本

## 每日全量同步（推荐本项目现状）
- 已提供脚本：`run_daily_full_sync.sh`
- 脚本会执行：
  - `step1_mysql_to_csv.py`（MySQL -> 本地 CSV）
  - `step2_csv_to_bq.py`（CSV -> BigQuery ODS）
- 脚本特性：
  - 自动加载 `~/.zshrc` 环境变量
  - 自动写日志到 `logs/full_sync_YYYY-MM-DD.log`
  - 防重入（上次未完成时跳过）

### 配置 cron（每天凌晨 2 点）
```bash
crontab -e
```

写入一行：
```cron
0 2 * * * /Users/wholee/PycharmProjects/warehouse/run_daily_full_sync.sh
```

查看是否生效：
```bash
crontab -l
```
