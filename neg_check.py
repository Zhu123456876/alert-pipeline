import psycopg2
from elasticsearch import Elasticsearch

def load():
    es = Elasticsearch("http://localhost:9200")
    hits = es.search(index="security-alerts", size=1000,
                     query={"match_all": {}})["hits"]["hits"]
    e = {h["_id"]: (bool(h["_source"].get("dirty", False)),
                    h["_source"].get("dirty_reason") or "") for h in hits}
    conn = psycopg2.connect(host="127.0.0.1", port=5433, user="gaussdb",
                            password="Secretpassword@123", dbname="postgres")
    cur = conn.cursor()
    cur.execute("SELECT alert_id, dirty, dirty_reason FROM alerts")
    o = {r[0]: (bool(r[1]), r[2] or "") for r in cur.fetchall()}
    return e, o, cur, conn

def show(e, o):
    only_es, only_og = set(e) - set(o), set(o) - set(e)
    bad = [k for k in set(e) & set(o) if e[k] != o[k]]
    print(f"ES {len(e)} / openGauss {len(o)}，仅 ES {len(only_es)}，仅 openGauss {len(only_og)}，判定不一致 {len(bad)}")
    print("CONSISTENT" if not (only_es or only_og or bad) else "MISMATCH")

e, o, cur, conn = load()
cur.execute("SELECT alert_id, ts, src_ip, dst_ip, level, attack_type, device, status, dirty, dirty_reason FROM alerts WHERE alert_id='ALT-100000'")
backup = cur.fetchone()
cur.execute("DELETE FROM alerts WHERE alert_id='ALT-100000'"); conn.commit()
print("已删 openGauss 一条 ALT-100000：")
e, o, cur, conn = load(); show(e, o)

cur.execute("INSERT INTO alerts (alert_id, ts, src_ip, dst_ip, level, attack_type, device, status, dirty, dirty_reason) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", backup)
conn.commit()
print("已把这条插回 openGauss：")
e, o, cur, conn = load(); show(e, o)
conn.close()
