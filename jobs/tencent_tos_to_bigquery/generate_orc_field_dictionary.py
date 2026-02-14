"""基于 ORC schema 生成字段描述字典（可用于自动 SQL 生成）。"""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from pathlib import Path
from urllib.parse import urlparse

import boto3
from botocore.config import Config
from dotenv import load_dotenv
import pyarrow.orc as orc

load_dotenv()


EXACT_DESC = {
    "tid": "终端会话追踪ID（一次端侧会话或日志批次的唯一标识）",
    "mid": "埋点事件ID（事件编码，常见形式如 77、77.14）",
    "event_type": "事件类型（如 app_heartbeat、stay、page_leave、enter_background）",
    "url": "当前页面路径/路由",
    "fr": "来源页面（from route），用于页面跳转链路分析",
    "time_stamp": "客户端事件时间戳（毫秒，字符串）",
    "cid": "客户端设备/安装侧匿名ID",
    "uid": "业务用户ID（登录用户标识）",
    "os": "操作系统及版本（如 iOS_18.6.2）",
    "screen_width": "屏幕宽度",
    "screen_height": "屏幕高度",
    "app_version": "App 版本号",
    "device_id": "设备ID（端侧标识，可能与 cid 一致）",
    "model": "设备型号",
    "network_type": "网络类型（WiFi/4G/5G/Unknown）",
    "lang": "系统语言",
    "channel": "投放/分发渠道",
    "country_code": "国家编码",
    "gender": "性别（若已采集）",
    "utm_source": "UTM 来源参数",
    "experiment_id": "实验ID（AB实验）",
    "varient_id": "实验分桶ID（variant，字段名存在拼写）",
    "ip": "客户端IP",
    "server_time": "服务端接收时间",
    "query": "搜索词/查询词",
    "sort": "排序参数",
    "pid": "页面ID或产品ID（需结合业务定义）",
    "noteid": "内容笔记ID",
    "pno": "分页页码",
    "pnu": "分页大小或分页参数",
    "ono": "订单号或对象号（需业务确认）",
    "theme": "主题/皮肤参数",
    "jump": "跳转参数",
    "state": "页面/事件状态参数",
    "info": "附加信息（常为 JSON 字符串）",
    "dur": "停留时长（duration）",
    "init_time": "初始化耗时",
    "start_time": "开始时间",
    "end_time": "结束时间",
    "native_start_time": "Native 阶段开始时间",
    "native_end_time": "Native 阶段结束时间",
    "network_start_time": "网络请求开始时间",
    "network_end_time": "网络请求结束时间",
    "webview_start_time": "WebView 阶段开始时间",
    "webview_end_time": "WebView 阶段结束时间",
    "page_render_start_time": "页面渲染开始时间",
    "page_render_end_time": "页面渲染结束时间",
    "pushid": "推送消息ID",
    "source": "来源来源（source）",
    "price": "金额/价格字段（字符串，单位需业务确认）",
    "position": "曝光或点击位置",
    "input": "输入内容/输入参数",
    "from_mid": "来源事件ID",
    "from_url": "来源页面URL",
    "adjust_adid": "Adjust 广告ID",
    "pvid": "页面访问ID（Page View ID）",
    "sku": "商品SKU",
    "versionpairs": "版本对照信息",
    "region_enum": "区域枚举值",
    "longitude": "经度",
    "latitude": "纬度",
    "ad_id": "广告ID（全零通常表示无广告标识）",
    "index": "序号/索引位",
    "ip_country": "IP解析国家",
    "ip_state": "IP解析州/省",
    "ip_city": "IP解析城市",
    "fpvid": "首屏页面访问ID（或首屏PV ID）",
    "fam": "前向活动参数（需业务确认）",
    "am": "活动参数（需业务确认）",
    "backurl": "返回页URL",
    "backfr": "返回来源页",
    "clickid": "点击ID",
    "visittype": "访问类型（新访/回访）",
    "canppd": "能力开关参数（需业务确认）",
    "ca": "活动/渠道参数（需业务确认）",
    "logid": "日志ID",
    "acttype": "行为类型",
    "gid": "全局ID/分组ID（需业务确认）",
    "ga": "分组参数（需业务确认）",
    "af_userid": "AppsFlyer 用户ID",
    "privacy_prot": "隐私保护标识",
    "site_id": "站点ID",
    "log_type": "日志类型",
    "os_v": "操作系统版本",
    "shop_id": "店铺ID",
    "ua": "User-Agent 或用户属性字段",
    "sdk_v": "SDK版本",
    "value": "埋点值（如收入值）",
    "currency": "币种",
    "items": "商品明细（通常为JSON字符串）",
    "cart_token": "购物车token",
    "relationpid": "关联页面ID/关联商品ID",
    "sceneid": "场景ID",
    "oneid": "统一用户ID（跨端ID）",
    "exps": "实验配置列表",
    "server_time_day_ch": "服务端日期（中国时区 yyyy-mm-dd）",
    "android_id": "Android ID",
    "imei": "IMEI 明文字段",
    "oaid": "OAID 明文字段",
    "imei_md5": "IMEI 的 MD5",
    "oaid_md5": "OAID 的 MD5",
    "androidid_md5": "Android ID 的 MD5",
    "idfa_md5": "IDFA 的 MD5",
    "wx_sdk_v": "微信 SDK 版本",
    "wx_version": "微信版本",
    "wx_platform": "微信平台",
    "is_new_customer": "是否新用户（yes/no）",
    "app_state": "App 状态（前台/后台/启动态等编码）",
}


def parse_uri(uri: str) -> tuple[str, str]:
    p = urlparse(uri)
    if p.scheme not in {"cos", "tos", "s3"}:
        raise ValueError("仅支持 cos:// / tos:// / s3://")
    return p.netloc, p.path.lstrip("/")


def create_client():
    endpoint = os.getenv("COS_ENDPOINT") or os.getenv("TOS_ENDPOINT")
    ak = os.getenv("COS_SECRET_ID") or os.getenv("COS_ACCESS_KEY") or os.getenv("TOS_ACCESS_KEY")
    sk = os.getenv("COS_SECRET_KEY") or os.getenv("TOS_SECRET_KEY")
    region = os.getenv("COS_REGION") or os.getenv("TOS_REGION", "auto")
    if not endpoint or not ak or not sk:
        raise RuntimeError("缺少 COS/TOS 凭证配置")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=ak,
        aws_secret_access_key=sk,
        region_name=region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "virtual"}),
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-uri-prefix", required=True)
    parser.add_argument("--dt", required=True)
    parser.add_argument("--output", default="jobs/tencent_tos_to_bigquery/user_trace_ai_field_dictionary.json")
    args = parser.parse_args()

    bucket, base_prefix = parse_uri(args.source_uri_prefix)
    prefix = base_prefix.rstrip("/") + f"/dt={args.dt}/"

    client = create_client()
    resp = client.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    objs = resp.get("Contents", [])
    if not objs:
        raise RuntimeError("未找到分区文件")
    key = objs[0]["Key"]

    with tempfile.TemporaryDirectory() as td:
        fp = Path(td) / "sample.orc"
        client.download_file(bucket, key, str(fp))
        table = orc.ORCFile(str(fp)).read()
        fields = [f.name for f in table.schema]

    result = []
    for name in fields:
        result.append(
            {
                "name": name,
                "description": EXACT_DESC.get(name, "埋点扩展字段（建议结合埋点文档确认业务语义）"),
                "is_core_for_sql": name in {
                    "uid",
                    "mid",
                    "event_type",
                    "url",
                    "time_stamp",
                    "server_time",
                    "server_time_day_ch",
                    "os",
                    "app_version",
                    "channel",
                    "country_code",
                    "is_new_customer",
                },
            }
        )

    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[DONE] wrote {out} ({len(result)} fields)")


if __name__ == "__main__":
    main()
