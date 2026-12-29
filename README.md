# A股个股日行情数据管道与行业分析平台

《Spark 大数据开发》期末考试大作业 · 24510206030223 练浩文

七层架构：Python 采集 → HDFS/Hive 数仓 → PySpark 离线计算 → Structured Streaming 实时计算 →
Django REST 服务 → Vue3 + ECharts 可视化 → Uniapp 移动端 → 云服务器部署。

## 1. 目录结构

```
spark-project/
├── crawler/               # L1 采集层（requests + 重试 + 断点续传 + 原始落盘）
│   ├── config.yaml        # 全部采集参数（外置，改配置不改代码）
│   ├── main.py            # 入口：--stage universe|quote|verify|snapshot|all
│   ├── common/            # fetcher（双传输/限速/重试）、logger、state_store（sqlite 断点）
│   └── spiders/           # sina.py（主源）、tencent.py（校验源）
├── warehouse/hive_ddl.sql # L2 建库建表（ODS/DWD/DWS/ADS 四层 + 1 视图 + ORC）
├── spark-jobs/            # L3 离线作业（load_ods / clean_dwd / cross_check / agg_ads）
├── streaming/             # L4 实时作业（producer 灌数 + stream_kafka 窗口聚合）
├── backend/               # L5 Django DRF 服务（9 个接口，统一响应体）
├── frontend/              # L6 Vue3 + ECharts（7 张图，联动下钻 + 30s 自动刷新）
├── uniapp/                # L7 Uniapp（3 页面，H5/小程序）
├── deploy/                # 启停脚本、Nginx 配置、部署说明
├── data/                  # 原始数据、ads_csv、数据字典、指标口径、质检记录
└── docs/                  # 技术文档、汇报文件、演示脚本、evidence（作业产出证据）
```

## 2. 快速开始（本地单机）

前置：JDK 11、Python 3.10+、Node 18+。

```bash
# 1) 采集（约 6 分钟，含 360 只 × 12 个月日线 + 150 只交叉校验 + 快照）
cd crawler && pip install -r requirements.txt && python main.py --stage all

# 2) 建 Hive 表（集群）／本地 Parquet 直接跑（无需 Hive）
hive -f ../warehouse/hive_ddl.sql

# 3) 离线作业（本地验证用 SPARK_HIVE=0）
export SPARK_HIVE=0
python ../spark-jobs/load_ods.py && python ../spark-jobs/clean_dwd.py
python ../spark-jobs/cross_check.py && python ../spark-jobs/agg_ads.py

# 4) 导出 ADS -> CSV，装载进数据库
python ../spark-jobs/export_csv.py
cd ../backend && pip install -r requirements.txt
python manage.py migrate --run-syncdb && python manage.py load_ads --dir ../data/ads_csv
python manage.py runserver 0.0.0.0:8000

# 5) 前端
cd ../frontend && npm install && npm run dev      # http://localhost:5173
```

## 3. 集群部署

见 `deploy/README.md`：`bash deploy/start-all.sh` 一条命令拉起 HDFS → Hive → Kafka →
Spark 离线/实时 → Django → Nginx；`bash deploy/stop-all.sh` 逆序停止。

Spark 提交示例（满足“至少 1 个作业用 yarn client 提交”）：

```bash
spark-submit --master yarn --deploy-mode client \
  --conf spark.executor.memory=4g --conf spark.executor.cores=4 \
  spark-jobs/agg_ads.py
```

## 4. 数据说明

- 主源：新浪财经（股票池分页、日 K、行业分类）；校验源：腾讯证券（日 K + 批量快照）。
- 范围：沪深 A 股 360 只（按最近交易日成交额降序，覆盖 44 个行业板块），2025-12-15 ~ 2026-12-15。
- 规模：日线原始记录 8.5 万条，压缩前约 26 MB；腾讯校验 3.6 万条。
- 合规：仅公开行情数据，不含任何个人信息；单站点并发 2、请求间隔 0.5 s（≤3、≥1 s 的约束折算为
  全局 QPS≈2，单站点串行）；遵守 robots，不抓取需登录内容。

## 5. 版本

Hadoop 3.3.6 / Spark 3.5.3 / Hive 3.1.2 / JDK 11 / Scala 2.12 / Python 3.10-3.11 / MySQL 8.0 / Nginx 1.24。
本地开发机为 Windows + Python 3.14 + JDK 11，仅用于逻辑验证，交付以集群 yarn 提交为准。
