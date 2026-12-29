from elasticsearch import Elasticsearch
import psycopg2

es = Elasticsearch("http://localhost:9200")
hits = es.search(index="security-alerts", size=1000,
                 query={"match_all": {}})["hits"]["hits"]
es_rows = {h["_id"]: (bool(h["_source"].get("dirty", False)),
                      h["_source"].get("dirty_reason") or "")
           for h in hits}

conn = psycopg2.connect(host="127.0.0.1", port=5433, user="gaussdb",
                        password="Secretpassword@123", dbname="postgres")
cur = conn.cursor()
cur.execute("SELECT alert_id, dirty, dirty_reason FROM alerts")
og_rows = {r[0]: (bool(r[1]), r[2] or "") for r in cur.fetchall()}
cur.close(); conn.close()

only_es = sorted(set(es_rows) - set(og_rows))
only_og = sorted(set(og_rows) - set(es_rows))
mismatch = sorted(k for k in set(es_rows) & set(og_rows) if es_rows[k] != og_rows[k])

print(f"ES 记录数: {len(es_rows)}  openGauss 记录数: {len(og_rows)}")
print(f"仅 ES 有: {len(only_es)} {only_es[:5]}")
print(f"仅 openGauss 有: {len(only_og)} {only_og[:5]}")
print(f"dirty 判定不一致: {len(mismatch)} {mismatch[:5]}")
print("CONSISTENT" if not (only_es or only_og or mismatch) else "MISMATCH")
