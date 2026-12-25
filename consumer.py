# consumer.py：消费告警 → 规则校验打标 → 同时写入 ES 和 PG（幂等）
import ipaddress
import json
from collections import Counter
from datetime import datetime

from kafka import KafkaConsumer
from elasticsearch import Elasticsearch
import psycopg2

TOPIC = "security-alerts"
ES_INDEX = "security-alerts"
LEVELS = ["LOW", "MEDIUM", "HIGH", "CRITICAL"]

INSERT = """INSERT INTO alerts
(alert_id, ts, src_ip, dst_ip, level, attack_type, device, status, dirty, dirty_reason)
VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
ON CONFLICT (alert_id) DO NOTHING"""

# 三个连接：Kafka / ES / PG，参数都对应 docker-compose.yml 里的配置
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="localhost:9092",
    group_id="alert-etl-v2",
    auto_offset_reset="earliest",
    consumer_timeout_ms=5000,      # 5 秒没新消息就自动退出
    value_deserializer=lambda b: json.loads(b.decode("utf-8")),
)
es = Elasticsearch("http://localhost:9200")
conn = psycopg2.connect(host="localhost", port=5432, user="alert",
                        password="alert123", dbname="alertdb")
cur = conn.cursor()
cur.execute("""CREATE TABLE IF NOT EXISTS alerts (
    alert_id TEXT PRIMARY KEY, ts TEXT, src_ip TEXT, dst_ip TEXT,
    level TEXT, attack_type TEXT, device TEXT, status TEXT,
    dirty BOOLEAN, dirty_reason TEXT)""")
conn.commit()

# 索引初始化：显式声明 timestamp 为 date 且忽略畸形值，脏数据也能完整入库
if es.indices.exists(index=ES_INDEX):
    es.indices.delete(index=ES_INDEX)
es.indices.create(index=ES_INDEX, mappings={
    "properties": {
        "timestamp": {"type": "date", "ignore_malformed": True},
        "alert_id": {"type": "keyword"},
        "src_ip": {"type": "keyword"},
        "level": {"type": "keyword"},
        "attack_type": {"type": "keyword"},
        "dirty": {"type": "boolean"},
        "dirty_reason": {"type": "keyword"},
    }
})

def validate(a):
    """5 类清洗规则，返回命中的缺陷原因列表"""
    reasons = []
    if a.get("level") not in LEVELS:
        reasons.append("invalid_level")            # 空值 / 非法枚举
    try:
        datetime.fromisoformat(a.get("timestamp") or "")
    except (ValueError, TypeError):
        reasons.append("invalid_timestamp")        # 时间格式错误
    ip = a.get("src_ip")
    if not ip:
        reasons.append("missing_src_ip")           # 缺字段
    else:
        try:
            ipaddress.ip_address(ip)
        except ValueError:
            reasons.append("invalid_src_ip")       # 非法 IP
    return reasons

total, dirty_count = 0, 0
stat = Counter()

for msg in consumer:
    a = msg.value
    reasons = validate(a)
    doc = dict(a)
    doc["dirty"] = bool(reasons)
    doc["dirty_reason"] = ",".join(reasons)

    # 双写：ES 用 alert_id 当文档 id，PG 用主键 + ON CONFLICT，重复跑不会翻倍
    es.index(index=ES_INDEX, id=doc["alert_id"], document=doc)
    cur.execute(INSERT, (
        doc.get("alert_id"), doc.get("timestamp"), doc.get("src_ip"),
        doc.get("dst_ip"), doc.get("level"), doc.get("attack_type"),
        doc.get("device"), doc.get("status"), doc["dirty"], doc["dirty_reason"],
    ))
    conn.commit()

    total += 1
    if reasons:
        dirty_count += 1
        stat.update(reasons)
    if total % 50 == 0:
        print(f"已处理 {total} 条")

cur.close()
conn.close()
es.indices.refresh(index=ES_INDEX)
print(f"消费完成：总条数 {total}，脏数据 {dirty_count}")
print("缺陷原因分布:", dict(stat))
print("ES 文档数:", es.count(index=ES_INDEX)["count"])