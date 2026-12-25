# tests/test_api.py：告警查询服务接口测试用例
import requests

BASE = "http://localhost:5000"
T = 5

# ---------- 正常场景 ----------
def test_health_ok():
    d = requests.get(f"{BASE}/api/health", timeout=T).json()
    assert d["status"] == "ok"
    assert d["elasticsearch"] is True and d["postgres"] is True

def test_stats_total_and_dirty():
    d = requests.get(f"{BASE}/api/stats", timeout=T).json()
    assert d["total"] == 200
    assert d["dirty"] == 10
    assert sum(x["count"] for x in d["by_level"]) == 200

def test_alerts_default_limit():
    assert requests.get(f"{BASE}/api/alerts", timeout=T).json()["total"] == 10

def test_alerts_limit():
    r = requests.get(f"{BASE}/api/alerts", params={"limit": 3}, timeout=T)
    assert len(r.json()["items"]) == 3

def test_alerts_offset():
    a = requests.get(f"{BASE}/api/alerts", params={"limit": 1, "offset": 0}, timeout=T).json()
    b = requests.get(f"{BASE}/api/alerts", params={"limit": 1, "offset": 1}, timeout=T).json()
    assert a["items"][0]["alert_id"] != b["items"][0]["alert_id"]

def test_alerts_filter_dirty():
    d = requests.get(f"{BASE}/api/alerts", params={"dirty": "true", "limit": 5}, timeout=T).json()
    assert all(x["dirty"] is True for x in d["items"])

def test_alerts_filter_level():
    d = requests.get(f"{BASE}/api/alerts", params={"level": "HIGH", "limit": 5}, timeout=T).json()
    assert all(x["level"] == "HIGH" for x in d["items"])

# ---------- 边界 / 异常入参：缺陷在这里被抓出来 ----------
def test_alerts_limit_zero():
    assert requests.get(f"{BASE}/api/alerts", params={"limit": 0}, timeout=T).status_code == 400

def test_alerts_limit_negative():
    assert requests.get(f"{BASE}/api/alerts", params={"limit": -1}, timeout=T).status_code == 400

def test_alerts_limit_not_a_number():
    assert requests.get(f"{BASE}/api/alerts", params={"limit": "abc"}, timeout=T).status_code == 400

def test_alerts_offset_negative():
    assert requests.get(f"{BASE}/api/alerts", params={"offset": -1}, timeout=T).status_code == 400

def test_alerts_limit_too_large():
    r = requests.get(f"{BASE}/api/alerts", params={"limit": 100000}, timeout=T)
    assert r.status_code == 400 or r.json()["total"] <= 200