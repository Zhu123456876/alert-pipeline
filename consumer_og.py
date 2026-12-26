# consumer_og.py - replay Kafka topic into openGauss only
import ipaddress
import json
from collections import Counter
from datetime import datetime

from kafka import KafkaConsumer
import psycopg2

TOPIC = "security-alerts"
LEVELS = ["LOW", "MEDIUM", "HIGH", "CRITICAL"]

INSERT = """INSERT INTO alerts
(alert_id, ts, src_ip, dst_ip, level, attack_type, device, status, dirty, dirty_reason)
VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"""

# new group -> earliest replays all 200 messages from the beginning
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="localhost:9092",
    group_id="alert-etl-og-v1",
    auto_offset_reset="earliest",
    consumer_timeout_ms=5000,
    value_deserializer=lambda b: json.loads(b.decode("utf-8")),
)

# openGauss 6.0.0 in Docker, host port 5433
conn = psycopg2.connect(host="127.0.0.1", port=5433, user="gaussdb",
                        password="Secretpassword@123", dbname="postgres")
cur = conn.cursor()
cur.execute("DROP TABLE IF EXISTS alerts")
cur.execute("""CREATE TABLE alerts (
    alert_id TEXT PRIMARY KEY, ts TEXT, src_ip TEXT, dst_ip TEXT,
    level TEXT, attack_type TEXT, device TEXT, status TEXT,
    dirty BOOLEAN, dirty_reason TEXT)""")
conn.commit()

def validate(a):
    reasons = []
    if a.get("level") not in LEVELS:
        reasons.append("invalid_level")
    try:
        datetime.fromisoformat(a.get("timestamp") or "")
    except (ValueError, TypeError):
        reasons.append("invalid_timestamp")
    ip = a.get("src_ip")
    if not ip:
        reasons.append("missing_src_ip")
    else:
        try:
            ipaddress.ip_address(ip)
        except ValueError:
            reasons.append("invalid_src_ip")
    return reasons

total, dirty_count = 0, 0
stat = Counter()

for msg in consumer:
    a = msg.value
    reasons = validate(a)
    doc = dict(a)
    doc["dirty"] = bool(reasons)
    doc["dirty_reason"] = ",".join(reasons)
    cur.execute(INSERT, (
        doc.get("alert_id"), doc.get("timestamp"), doc.get("src_ip"),
        doc.get("dst_ip"), doc.get("level"), doc.get("attack_type"),
        doc.get("device"), doc.get("status"), doc["dirty"], doc["dirty_reason"]
    ))
    conn.commit()
    total += 1
    if reasons:
        dirty_count += 1
        stat.update(reasons)

cur.close()
conn.close()
print("openGauss rows:", total, "dirty:", dirty_count)
print("dirty breakdown:", dict(stat))