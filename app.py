import os
# app.py：告警查询服务（后面 pytest / JMeter 要测的就是它）
from flask import Flask, jsonify, request
from elasticsearch import Elasticsearch
import psycopg2

app = Flask(__name__)
app.json.ensure_ascii = False          # 中文正常显示，不转成 \uXXXX
ES_HOST = os.environ.get("ES_HOST", "localhost")
PG_HOST = os.environ.get("PG_HOST", "localhost")
es = Elasticsearch(f"http://{ES_HOST}:9200")

def db():
    return psycopg2.connect(host=PG_HOST, port=5432, user="alert",
                            password="alert123", dbname="alertdb")

@app.get("/api/health")
def health():
    """健康检查：看两个存储是否都连得上"""
    try:
        es_ok = es.ping()
    except Exception:
        es_ok = False
    try:
        db().close()
        pg_ok = True
    except Exception:
        pg_ok = False
    return jsonify({"status": "ok" if es_ok and pg_ok else "degraded",
                    "elasticsearch": es_ok, "postgres": pg_ok})

@app.get("/api/alerts")
def alerts():
    """告警列表：支持 limit / offset / level / dirty 四个查询参数"""
    # 故意只做最简单的转换，不校验范围和非数字 —— 留给第 ⑥ 步测试用例去发现缺陷
    # 参数校验：非法入参统一返回 400，不再让异常冒到 500
    try:
        limit = int(request.args.get("limit", 10))
        offset = int(request.args.get("offset", 0))
    except (TypeError, ValueError):
        return jsonify({"error": "limit/offset must be integer"}), 400
    if limit < 1 or limit > 200:
        return jsonify({"error": "limit must be between 1 and 200"}), 400
    if offset < 0:
        return jsonify({"error": "offset must be >= 0"}), 400
    level = request.args.get("level")
    dirty = request.args.get("dirty")

    sql = ("SELECT alert_id, ts, src_ip, dst_ip, level, attack_type, "
           "device, status, dirty, dirty_reason FROM alerts")
    where, args = [], []
    if level:
        where.append("level = %s"); args.append(level)
    if dirty is not None:
        where.append("dirty = %s"); args.append(dirty.lower() in ("1", "true", "yes"))
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY alert_id LIMIT %s OFFSET %s"
    args += [limit, offset]

    conn = db(); cur = conn.cursor()
    cur.execute(sql, args)
    cols = [d[0] for d in cur.description]
    items = [dict(zip(cols, r)) for r in cur.fetchall()]
    cur.close(); conn.close()
    return jsonify({"total": len(items), "items": items})

@app.get("/api/stats")
def stats():
    """统计：总数、脏数据数、等级分布、攻击类型分布"""
    conn = db(); cur = conn.cursor()
    cur.execute("SELECT count(*), sum(case when dirty then 1 else 0 end) FROM alerts")
    total, dirty = cur.fetchone()
    cur.execute("SELECT level, count(*) FROM alerts GROUP BY level ORDER BY count(*) DESC")
    by_level = [{"level": r[0], "count": r[1]} for r in cur.fetchall()]
    cur.execute("SELECT attack_type, count(*) FROM alerts GROUP BY attack_type ORDER BY count(*) DESC")
    by_type = [{"attack_type": r[0], "count": r[1]} for r in cur.fetchall()]
    cur.close(); conn.close()
    return jsonify({"total": total, "dirty": dirty or 0,
                    "by_level": by_level, "by_attack_type": by_type})

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=False, threaded=True)