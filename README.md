# 安全告警日志链路 alert-pipeline

面向测试开发岗位的端到端实践项目：模拟安全设备告警日志的采集、清洗、存储、检索与质量验证全链路。

## 架构

    producer.py -> Kafka(security-alerts) -> consumer.py -> Elasticsearch + PostgreSQL
                                                       -> Flask /api/* -> pytest / JMeter
                                                       -> Docker / minikube(HPA) / tcpdump

## 技术栈

Python 3.9 / kafka-python / elasticsearch 8.15.1 / psycopg2 / Flask / pytest / JMeter 5.6.3 / Docker Compose / minikube (K8S v1.31.0) / tcpdump

## 快速开始

1. `docker compose up -d`：起 Kafka 9092、Elasticsearch 9200、PostgreSQL 5432
2. `python -m venv .venv` 并激活，`pip install -r requirements.txt`
3. `python producer.py`：造 200 条告警，其中 10 条为 5 类脏数据（null_level / bad_level / bad_time / missing_ip / bad_ip）
4. `python consumer.py`：校验并打标，主键去重后双写 ES 与 PG
5. `python app.py`：启动 Flask，监听 localhost:5000

## 接口

| 路径 | 说明 |
| --- | --- |
| /api/health | ES / PG 连通性 |
| /api/alerts | 告警检索，支持 limit / offset（已校验 1~200、非负） |
| /api/stats | 总数、脏数据量、按 level / attack_type 分布 |

## 质量验证

**pytest**：12 条用例（7 正常 + 5 异常），发现并修复 4 处参数校验缺陷，最终 12 passed，报告见 report_final.html。

**JMeter 五档压测**（jtl + HTML Dashboard，指标含 Apdex / TPS / 95th pct）：

| 线程 | Apdex | TPS | 错误率 |
| --- | --- | --- | --- |
| 10 | 1.000 | 138.41 | 0% |
| 50 | 1.000 | 260.15 | 0% |
| 100 | 1.000 | 264.73 | 0% |
| 150 | 0.644 | 366.88 | 30.1%（903 次 Connection refused） |
| 200 | 0.491 | 463.82 | 47.3%（1893 次 Connection refused） |

高压档失败集中在 `HttpHostConnectException`，即 TCP 建连阶段被拒，快速失败样本污染了 TPS 与平均响应时间。

## Docker 与 K8S

- `Dockerfile` 构建 `alert-api:v2`，`ES_HOST` / `PG_HOST` 用环境变量外置，容器经 `host.docker.internal` 回连宿主机中间件
- `k8s.yaml`：ConfigMap（host.minikube.internal）+ Deployment(replicas=2) + NodePort 30007，验证过删 Pod 自愈
- metrics-server + HPA（CPU 50%，min 2 / max 5）：JMeter 150 线程加压后 CPU 达 186%，副本 2→4→5，停压约 5 分钟后回落 2；同一压力下 K8S 档 3000 请求 0 错误，对比单机 150 线程的 903 次失败

## TCP/IP 抓包

`tcpdump -i any -nn -U` 共享 minikube 网络栈：抓到三次握手 `[S] → [S.] → [.]`、HTTP `[P.]`、FIN `[F.]`，以及连无监听端口时的 `[R.] win 0`（即 Connection refused 的报文级本质）。报文同时显示 NodePort 的 iptables DNAT：30007 → PodIP:5000 → 回程改回 127.0.0.1。

![三次握手、HTTP 200 与 FIN 挥手（tcpdump/Wireshark）](docs/handshake.png)

![Connection refused 的 RST, ACK 报文](docs/rst.png)

## 排障记录

| 现象 | 根因 | 修复 |
| --- | --- | --- |
| ES document_parsing_exception | 脏时间触发动态 date 映射 | 显式 mapping + ignore_malformed |
| JMeter summary=0 | jmx 里 `${_P(...)}` 少一个下划线 | 改为 `${__P(...)}` |
| metrics-server ImagePullBackOff | addon 镜像写死 tag@sha256 | 精确 JSON patch 去 digest |
| patch 后容器 panic | merge patch 冲掉 requests 与 /tmp 挂载 | 改用 JSON patch 只改两个字段 |
| HPA `<unknown>/50%` | 未声明 resources.requests.cpu | 补 cpu=100m |
| pcap 0 字节 | DNAT 后端口变 5000，过滤条件匹配不到 | 放宽过滤 + -U 立即落盘 |

