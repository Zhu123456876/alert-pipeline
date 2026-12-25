# producer.py：模拟安全告警日志采集，向 Kafka 发送 200 条告警（含 10 条脏数据）
import json
import random
from datetime import datetime, timedelta
from kafka import KafkaProducer

TOPIC = "security-alerts"
BOOTSTRAP = "localhost:9092"
TOTAL = 200        # 总条数
DIRTY = 10         # 前 10 条故意做成脏数据，方便后面统计核对

LEVELS = ["LOW", "MEDIUM", "HIGH", "CRITICAL"]
TYPES = ["暴力破解", "端口扫描", "恶意文件", "异常登录", "SQL注入", "横向移动"]
DIRTY_KINDS = ["null_level", "bad_level", "bad_time", "missing_ip", "bad_ip"]

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    retries=3,
    acks=1,
)

def make_alert(i):
    """造一条完整的安全告警日志"""
    return {
        "alert_id": f"ALT-{100000 + i}",
        "timestamp": (datetime.now() - timedelta(minutes=random.randint(0, 600))).isoformat(),
        "src_ip": f"10.0.1.{random.randint(10, 60)}",
        "dst_ip": "10.0.2.100",
        "level": random.choice(LEVELS),
        "attack_type": random.choice(TYPES),
        "device": f"FW-{random.randint(1, 20):02d}",
        "status": "open",
    }

def make_dirty(a, kind):
    """5 种典型缺陷：空值、非法枚举、错误时间、缺字段、非法 IP"""
    if kind == "null_level": a["level"] = None
    if kind == "bad_level":  a["level"] = "UNKNOWN"
    if kind == "bad_time":   a["timestamp"] = "not-a-time"
    if kind == "missing_ip": a.pop("src_ip", None)
    if kind == "bad_ip":     a["src_ip"] = "999.999.999.999"
    return a

for i in range(TOTAL):
    alert = make_alert(i)
    if i < DIRTY:
        alert = make_dirty(alert, DIRTY_KINDS[i % len(DIRTY_KINDS)])
    producer.send(TOPIC, value=alert).get(timeout=10)   # 等确认，保证不丢
    if (i + 1) % 50 == 0:
        print(f"已发送 {i + 1} 条")

producer.flush()
producer.close()
print(f"完成：共 {TOTAL} 条写入 topic={TOPIC}，其中脏数据 {DIRTY} 条")