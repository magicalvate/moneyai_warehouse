"""列出 MySQL 数据库中的所有表名，输出到 mysql_tables.json。"""

import json
import logging
from pathlib import Path

from config import settings
from utils.mysql_helper import list_mysql_tables

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def main() -> None:
    table_names = list_mysql_tables()
    output = {
        "database": settings.mysql_db,
        "table_count": len(table_names),
        "tables": table_names,
    }

    out_path = Path("mysql_tables.json")
    out_path.write_text(json.dumps(output, ensure_ascii=False, indent=2), encoding="utf-8")
    logging.info("已写入 %s (共 %s 张表)", out_path, len(table_names))


if __name__ == "__main__":
    main()
