# 企业数据平台设计：Airflow、Spark、Kafka 与 Iceberg

本文按一条端到端业务链路设计企业数据平台：生产数据库的变更经 CDC 进入 Kafka，Spark 流任务将 Kafka 数据落入 Iceberg Bronze，Airflow 定时编排 Spark 批作业生成 Silver 和 Gold，并负责失败重试、阻断下游及告警。

```text
生产数据库
    │ 数据库日志 CDC（例如 Debezium / Kafka Connect）
    ▼
Kafka: orders.line-cdc
    │ 持续消费
    ▼
Spark Structured Streaming ──写入──> Iceberg Bronze
                                         │
                          Airflow 定时调度│
                                         ▼
                               Spark Silver 批作业
                                         │
                                         ▼
                               Spark Gold 批作业
                                         │
                                         ▼
                             SQL 查询引擎 / BI

Iceberg 文件：Ceph RGW（S3 API）或其他对象存储
Iceberg Catalog：表名、位置和快照提交
Kubernetes：Spark Driver/Executor 和 Airflow 任务 Pod
```

本文中的地址、Bucket、ServiceAccount 和资源规格均为示例。当前仓库已有 Spark on Kubernetes 学习实验，但没有部署 Kafka、CDC、Airflow、Iceberg Catalog 或 Ceph；本文是架构和代码示例，不是可以不经配置直接部署的整套平台。

## 1. 谁从生产数据库取数据

Kafka 本身不会主动查询生产数据库。本方案使用 **CDC（Change Data Capture）**：

1. 在生产数据库启用并配置变更日志及复制权限。
2. 使用 Debezium 等 CDC connector 读取数据库事务日志，例如 MySQL binlog 或 PostgreSQL WAL；首次接入通常还要做一致性快照。
3. Kafka Connect 将变更发布到 Kafka topic。数据库凭据、日志保留、复制槽、初始快照及 schema 变化由数据库和 CDC 运维方案负责。
4. Connector 或后续规范化步骤把数据库原始变更转换为约定的订单行事件，再写入 `orders.line-cdc`。

不建议让 Spark 或 Airflow 定时全表扫描生产库来代替 CDC；这会增加源库负载，并使删除、更新顺序和断点恢复更难处理。

为让示例能够确定订单当前状态，Kafka topic 使用如下规范化消息契约。它是 CDC 层输出给数据平台的统一格式，不假定所有数据库的 Debezium 原始 JSON 都长这样：

```json
{
  "event_id": "db1:orders:line-1:version-17",
  "op": "u",
  "order_id": "order-1001",
  "line_id": "line-1",
  "change_version": 17,
  "schema_version": "1",
  "status": "paid",
  "event_time": "2026-12-21T10:00:00Z",
  "product": "coffee",
  "quantity": 2,
  "unit_price_cents": 2500
}
```

约定如下：

- Kafka message key 使用稳定的 `order_id + line_id`，使同一订单行尽可能落在同一 Kafka 分区并保持分区内顺序。
- 根据吞吐量为 topic 配置足够的分区数。Spark 默认会把每个 Kafka partition 的本批 offset 范围作为输入分区并行处理；topic 只有 1 个 partition 时，Kafka 读取阶段通常只有 1 个源任务可并行。分区数是并行度上限的重要因素，不是 Executor 数量的硬性一对一配置。
- `event_id` 对同一源变更稳定且唯一；重试投递不能生成新的 ID。
- `change_version` 对同一订单行单调递增，来自数据库行版本或经验证的 CDC 顺序号。
- `op` 表示源操作（例如 `c`、`u`、`d`）；`status` 表示变更后的订单行状态，如 `paid`、`cancelled`。删除记录由规范化步骤使用 CDC 的 `before` 行镜像补齐订单行字段和版本，再映射为 `op=d`；Bronze 将它标记为 `deleted`。
- 本文假定每条记录包含该订单行的完整状态快照。若业务源发送的是增量（例如数量加一）或分开的退款流水，Silver/Gold 逻辑必须按真实业务语义重新设计。

## 2. 组件职责与存储选择

| 组件 | 职责 |
| --- | --- |
| CDC connector | 从数据库日志读取变更并发布至 Kafka；监控复制延迟和日志保留风险 |
| Kafka | 按 topic、partition 暂存和传递变更；不是长期数据湖 |
| Spark Structured Streaming | 持续消费 Kafka，保留原始消息和来源位置，写入 Iceberg Bronze |
| Iceberg Catalog | 供 Spark 和查询引擎解析表名、读取表元数据及提交快照 |
| 对象存储 | 保存 Iceberg 数据文件、元数据文件和流任务 checkpoint |
| Airflow | 按计划编排 Bronze 就绪检查、Silver/Gold Spark 批任务、质量检查、重试和告警 |
| Spark | 执行实际分布式读写和计算；Driver 协调，Executor 并行执行 |
| SQL 引擎 / BI | 查询 Gold 表；需要兼容所选 Iceberg Catalog 和存储 |

推荐将 Iceberg 数据文件放在对象存储中。若公司自建 Ceph，可由 Ceph RGW 提供 S3 兼容 API，文件最终保存在 Ceph 集群管理的磁盘上。Spark 通过 S3 API 访问，不需要把数据湖挂载为 PVC。Iceberg Catalog 和 Ceph RGW 是不同组件；PVC 也不等于对象存储。详见 [Iceberg + Ceph 存储方案](iceberg-ceph-storage-plan.md)。

典型 Iceberg 写入路径：

```text
Spark Driver ──读取/提交表元数据──> Iceberg Catalog
Spark Executor ──读写数据文件────> Ceph RGW / S3 对象存储
```

Iceberg 的 S3 FileIO 与 Spark Structured Streaming checkpoint 常用的 Hadoop S3A 是两条独立配置路径：对象存储地址、依赖和身份必须分别配置。Driver 和 Executor 都需要访问 Catalog/对象存储中各自所需的服务；Airflow Worker 的身份不会自动传递给它们。

## 3. 数据分层和处理顺序

### Bronze：原始 CDC 事件

Bronze 是 CDC topic 的持久化落地点。Spark 保存解析字段、完整原始 JSON、Kafka topic/partition/offset、Kafka 消息时间、采集时间和解析错误。重复消息可以进入 Bronze；不合法或 tombstone 消息也要留痕，不能静默丢弃。

### Silver：去重和校验后的变更历史

Silver 从 Bronze 读取，检查解析错误、事件 ID 冲突和同一订单行版本冲突，去掉重复投递，保留合法的订单行状态变更历史。示例用全表重建保证作业重跑不会累加重复数据；生产大表应改为有明确输入范围、可恢复且幂等的增量处理。

### Gold：当前订单行的销售汇总

Gold 对每个 `order_id + line_id` 取 `change_version` 最大的状态，只将 `paid` 状态计入销售，按 UTC 日期和商品汇总数量与金额。若最新状态为 `cancelled` 或 `deleted`，该订单行不计入销售。迟到或修正事件会改变历史日期结果，因此必须重算受影响日期或使用等价的正确增量更新策略。

## 4. Spark 作业示例

以下示例假设 Iceberg Catalog 已配置为 Spark Catalog `lake`，对象存储 endpoint、warehouse、身份及 TLS 都已正确设置。作业镜像必须带有与 Spark/Scala 版本兼容的 Iceberg runtime、S3 FileIO 依赖；Bronze 流作业还需带 Spark Kafka connector。所有版本须先验证后锁定。

示例 Catalog 配置形式如下；密钥不写入配置块或代码，应使用工作负载身份或 Kubernetes Secret 等机制：

```text
spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.lake.type=rest
spark.sql.catalog.lake.uri=https://<catalog-endpoint>
spark.sql.catalog.lake.warehouse=s3://company-prod-lake/warehouse
spark.sql.catalog.lake.io-impl=org.apache.iceberg.aws.s3.S3FileIO
spark.sql.catalog.lake.s3.endpoint=https://<ceph-rgw-endpoint>
spark.sql.catalog.lake.s3.path-style-access=true
```

### 4.1 Bronze 流作业：Kafka 到 Iceberg

将以下程序保存为 Spark 应用镜像内的 `/opt/spark/app/kafka_to_bronze.py`。它先创建 Bronze 表，再持续消费 `orders.line-cdc` 并追加写入 Iceberg。

```python
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


spark = SparkSession.builder.appName("kafka-to-bronze").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")

payload_schema = StructType(
    [
        StructField("event_id", StringType()),
        StructField("op", StringType()),
        StructField("order_id", StringType()),
        StructField("line_id", StringType()),
        StructField("change_version", LongType()),
        StructField("schema_version", StringType()),
        StructField("status", StringType()),
        StructField("event_time", TimestampType()),
        StructField("product", StringType()),
        StructField("quantity", IntegerType()),
        StructField("unit_price_cents", LongType()),
    ]
)

spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
spark.sql(
    """
    CREATE TABLE IF NOT EXISTS lake.bronze.orders_raw (
        event_id STRING,
        op STRING,
        order_id STRING,
        line_id STRING,
        change_version BIGINT,
        schema_version STRING,
        event_type STRING,
        event_time TIMESTAMP,
        product STRING,
        quantity INT,
        unit_price_cents BIGINT,
        raw_json STRING,
        source_topic STRING,
        source_partition INT,
        source_offset BIGINT,
        kafka_timestamp TIMESTAMP,
        ingested_at TIMESTAMP,
        parse_error STRING
    )
    USING iceberg
    """
)

kafka = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "<broker-1:9092,broker-2:9092>")
    .option("subscribe", "orders.line-cdc")
    .option("startingOffsets", "earliest")
    .load()
)

raw = kafka.select(
    F.col("value").cast("string").alias("raw_json"),
    F.col("topic").alias("source_topic"),
    F.col("partition").alias("source_partition"),
    F.col("offset").alias("source_offset"),
    F.col("timestamp").alias("kafka_timestamp"),
    F.current_timestamp().alias("ingested_at"),
)
parsed = raw.withColumn("payload", F.from_json("raw_json", payload_schema))
required_fields = [
    "event_id",
    "op",
    "order_id",
    "line_id",
    "change_version",
    "schema_version",
    "status",
    "event_time",
    "product",
    "quantity",
    "unit_price_cents",
]
missing_required = None
for field in required_fields:
    missing = F.col(f"payload.{field}").isNull()
    missing_required = missing if missing_required is None else missing_required | missing

bronze = parsed.select(
    *[F.col(f"payload.{field}").alias(field) for field in required_fields],
    F.when(F.col("payload.op") == "d", F.lit("deleted"))
    .otherwise(F.col("payload.status"))
    .alias("event_type"),
    "raw_json",
    "source_topic",
    "source_partition",
    "source_offset",
    "kafka_timestamp",
    "ingested_at",
    F.when(F.col("raw_json").isNull(), F.lit("tombstone"))
    .when(F.col("payload").isNull(), F.lit("invalid_json"))
    .when(missing_required, F.lit("missing_required_field"))
    .otherwise(F.lit(None).cast("string"))
    .alias("parse_error"),
).select(
    "event_id",
    "op",
    "order_id",
    "line_id",
    "change_version",
    "schema_version",
    "event_type",
    "event_time",
    "product",
    "quantity",
    "unit_price_cents",
    "raw_json",
    "source_topic",
    "source_partition",
    "source_offset",
    "kafka_timestamp",
    "ingested_at",
    "parse_error",
)

query = (
    bronze.writeStream.format("iceberg")
    .outputMode("append")
    .option(
        "checkpointLocation",
        "s3a://company-prod-checkpoints/orders-line-cdc-to-bronze",
    )
    .trigger(processingTime="1 minute")
    .toTable("lake.bronze.orders_raw")
)

query.awaitTermination()
```

`<broker-1:9092,broker-2:9092>` 是占位符，替换为 Spark Pod 可访问的 broker 地址。Kafka SASL/TLS、Catalog 身份、对象存储身份、S3A checkpoint 配置和证书由部署配置提供，不要硬编码在程序中。该流任务需要持久、独占的 checkpoint 路径；`startingOffsets=earliest` 仅用于新 checkpoint 的初次启动，恢复时从 checkpoint 记录的 offset 继续。

流任务是长期运行服务，由 Kubernetes 上经过验证的控制器负责启动和失败恢复，不应让 Airflow 每分钟启动一个新消费者。部署新 checkpoint 或删除旧 checkpoint 前，先评估重复消费和数据缺口。Kafka 保留期要覆盖故障恢复窗口；Iceberg 流式写入会持续产生快照和小文件，还需安排提交频率、快照过期和文件合并。

### Kafka 分区、Spark Executor 与 Iceberg 并发写入

Spark 消费和写入是分布式的，但不是“一个 Kafka partition 永远绑定一个 Executor”：

1. 每个微批中，Kafka 的多个 partition 被转换成 Spark 输入分区和 task。默认情况下，一条 Kafka partition 在一个微批里对应一个输入 task；该 task 由某个可用 Executor slot 执行。Executor 的并发 slot 通常由 Executor core 数量决定。
2. 如果 topic 有 12 个分区，而整个 Spark 应用当前只有 8 个可用 task slot，最多约 8 个读取 task 同时运行，剩余分区等待后续调度；如果只有 3 个分区但有 20 个 slot，Kafka 读取阶段通常最多只能并行利用 3 个 slot。微批大小、Kafka 限流和 Spark 配置也会影响实际并行度。
3. Executor 并行处理输入 task，并向对象存储写出数据文件；Iceberg sink 再由 Driver 协调、提交该微批的表快照。因此一个微批可以由多个 Executor 并发写文件，但**不是每个 Executor 各自单独提交一次表快照**。

实际设计时，按峰值吞吐和目标消费延迟选择 Kafka partitions，再按每个 Executor 的 cores、集群资源和处理速度配置 Executor 数量。分区太少限制并行度；分区盲目过多会增加 Kafka 与下游管理开销。Kafka key 仍需保持业务键稳定，以维护同一订单行在分区内的顺序。

例如，为这个**单个流应用**配置 12 个 Kafka topic partitions，并采用静态的 3 个 Executor、每个 4 cores：

```text
--conf spark.executor.instances=3
--conf spark.executor.cores=4
--conf spark.task.cpus=1
```

在资源充足且没有其他调度限制时，这代表约 12 个并发 task slot；配合 12 个活跃 Kafka partitions，读取阶段最多可同时处理约 12 个输入 task。它不保证每个时刻都正好有 12 个 task 在跑：微批数据量、Kafka 限流、Executor 启动情况、Kubernetes 可用 CPU 和 Spark 调度都会影响实际值。若启用动态资源分配，可用 slot 数会随 Executor 数量变化。`spark.sql.shuffle.partitions` 控制后续 shuffle 阶段的分区，不能替代 Kafka topic partitions 来增加 Kafka source 的读取并行度。

本例 Bronze 表未声明 Iceberg 分区，因此多个写任务可以并发追加文件。若改为按日期等字段分区的 Iceberg 表，要额外验证该 Iceberg 版本的 streaming writer 分区分布要求；Iceberg 文档提供 `fanout-enabled` 等选项，但 fanout 会在写 task 生命周期中打开多个分区文件，需评估内存和文件数，不应不加测试地开启。关注小文件并安排 Iceberg compaction。

建议同一目标表由一个有独占 checkpoint 的流查询负责写入。不要为了加并行度而启动多个消费同一 topic、写同一张表的独立流应用；那会引入重复数据、多个 checkpoint 和并发快照提交问题。并行度应优先通过 Kafka partition 数与单个 Spark 应用的 Executor/task slot 调整，并用压测和消费 lag 验证。

### 4.2 Silver 批作业：校验、去重

`build_silver.py` 的输入是上一节 Spark 流作业写入的 `lake.bronze.orders_raw`，不是 Airflow 生成的数据，也不依赖硬编码样例。下面程序遇到解析错误或冲突会失败，阻止 Gold 使用不可信数据；生产环境应将坏记录写入隔离表并配置人工处理/告警。

```python
from pyspark.sql import SparkSession, functions as F


spark = SparkSession.builder.appName("build-silver").getOrCreate()

try:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.silver.order_events (
            event_id STRING,
            op STRING,
            order_id STRING,
            line_id STRING,
            change_version BIGINT,
            schema_version STRING,
            event_type STRING,
            event_time TIMESTAMP,
            product STRING,
            quantity INT,
            unit_price_cents BIGINT,
            raw_json STRING,
            source_topic STRING,
            source_partition INT,
            source_offset BIGINT,
            kafka_timestamp TIMESTAMP,
            ingested_at TIMESTAMP
        )
        USING iceberg
        """
    )

    bronze_all = spark.table("lake.bronze.orders_raw")
    invalid = bronze_all.where(
        F.col("parse_error").isNotNull() & (F.col("parse_error") != "tombstone")
    )
    if invalid.limit(1).count():
        raise ValueError(
            "Bronze contains malformed messages; quarantine or repair them "
            "before building Silver"
        )
    # Kafka tombstones stay preserved in Bronze but are not order-state rows.
    bronze = bronze_all.where(F.col("parse_error").isNull())

    payload_columns = [
        "op",
        "order_id",
        "line_id",
        "change_version",
        "schema_version",
        "event_type",
        "event_time",
        "product",
        "quantity",
        "unit_price_cents",
    ]
    conflicting_event_ids = (
        bronze.groupBy("event_id")
        .agg(F.countDistinct(F.to_json(F.struct(*payload_columns))).alias("payloads"))
        .where(F.col("payloads") > 1)
        .limit(1)
        .count()
    )
    if conflicting_event_ids:
        raise ValueError("The same event_id has conflicting payloads")

    version_fields = [
        "op",
        "schema_version",
        "event_type",
        "event_time",
        "product",
        "quantity",
        "unit_price_cents",
    ]
    conflicting_versions = (
        bronze.groupBy("order_id", "line_id", "change_version")
        .agg(F.countDistinct(F.to_json(F.struct(*version_fields))).alias("payloads"))
        .where(F.col("payloads") > 1)
        .limit(1)
        .count()
    )
    if conflicting_versions:
        raise ValueError("An order line has conflicting records for one version")

    # 先按稳定事件 ID 去重，再去掉内容相同的重复版本。
    silver = bronze.dropDuplicates(["event_id"]).dropDuplicates(
        ["order_id", "line_id", "change_version"]
    )
    silver.createOrReplaceTempView("silver_source")
    spark.sql(
        """
        INSERT OVERWRITE lake.silver.order_events
        SELECT event_id, op, order_id, line_id, change_version, schema_version,
               event_type, event_time, product, quantity, unit_price_cents,
               raw_json, source_topic, source_partition, source_offset,
               kafka_timestamp, ingested_at
        FROM silver_source
        """
    )
finally:
    spark.stop()
```

这是便于理解和重跑的全表重建示例，假设目标表未分区。全表数据量大时不适合生产；生产作业应根据 Airflow 处理区间读取 Bronze 增量，以稳定业务键做幂等合并，并处理数据迟到、CDC 删除、并发写入和隔离记录。示例的 `INSERT OVERWRITE` 每次重算完整 Silver，因此 Airflow 重试不会累加重复记录。

### 4.3 Gold 批作业：最新状态与日销售

`build_gold.py` 从 Silver 读取事件，取每个订单行版本最大的记录，只把当前状态为 `paid` 的订单行汇总。这样 `cancelled` 或 `deleted` 的最新状态不会计入销售。

```python
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window


spark = SparkSession.builder.appName("build-gold").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")

try:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.gold.daily_sales (
            sale_date DATE,
            product STRING,
            units BIGINT,
            revenue_cents BIGINT
        )
        USING iceberg
        """
    )

    latest = Window.partitionBy("order_id", "line_id").orderBy(
        F.col("change_version").desc()
    )
    current_paid = (
        spark.table("lake.silver.order_events")
        .withColumn("version_rank", F.row_number().over(latest))
        .where((F.col("version_rank") == 1) & (F.col("event_type") == "paid"))
    )
    current_paid.createOrReplaceTempView("current_paid_lines")
    spark.sql(
        """
        INSERT OVERWRITE lake.gold.daily_sales
        SELECT
            CAST(event_time AS DATE) AS sale_date,
            product,
            SUM(quantity) AS units,
            SUM(CAST(quantity AS BIGINT) * unit_price_cents) AS revenue_cents
        FROM current_paid_lines
        GROUP BY CAST(event_time AS DATE), product
        """
    )

    spark.sql(
        """
        SELECT sale_date, product, units, revenue_cents
        FROM lake.gold.daily_sales
        ORDER BY sale_date, product
        """
    ).show(truncate=False)
finally:
    spark.stop()
```

本示例全表重算未分区 Gold，目标数据为空时也会覆盖旧结果，适用于小规模验证，不适合大型生产表。生产通常按业务日期重算受影响分区；必须保证空结果会清除旧数据，并防止日常任务与回补任务并发覆盖相同分区。金额使用最小货币单位整数，避免浮点误差。

## 5. Airflow 调度 Spark 批作业

### 调度边界

- Bronze 是持续运行的 Spark Structured Streaming 服务，由 Kubernetes 部署/恢复机制维护；Airflow 不反复启动长时间运行的同一消费者。
- Airflow 按公司业务日或小时调度批处理。DAG 应先确认 CDC/Kafka 到 Bronze 的数据已经达到约定的就绪条件，再运行 Silver，成功后运行 Gold，最后执行质量校验和通知。
- 不能把“Kafka 暂时没有新消息”当作数据已完整。就绪条件应使用生产方完成标记、CDC 延迟阈值、offset/watermark 或明确的延迟窗口。

### Airflow DAG 示例

这里使用 `KubernetesPodOperator` 在提交 Pod 中运行 `spark-submit`。Spark 的 Kubernetes `cluster` 模式会创建 Driver 和 Executor；提交客户端需要保持前台等待应用完成，Airflow 才能根据提交 Pod 的最终退出码判断 Spark 作业成功或失败。确认所用 Spark 版本的集群提交行为后再上线。

```python
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator


def spark_submit_task(task_id: str, app_name: str, app_file: str):
    return KubernetesPodOperator(
        task_id=task_id,
        name=f"submit-{app_name}",
        namespace="data-platform",
        image="<spark-submit-client-image>",
        cmds=["/opt/spark/bin/spark-submit"],
        arguments=[
            "--master",
            "k8s://https://<kubernetes-api-server>:6443",
            "--deploy-mode",
            "cluster",
            "--name",
            app_name,
            "--conf",
            "spark.kubernetes.namespace=data-platform",
            "--conf",
            "spark.kubernetes.authenticate.driver.serviceAccountName=spark-driver",
            "--conf",
            "spark.kubernetes.container.image=<spark-app-image-with-code-and-dependencies>",
            "--conf",
            "spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog",
            "--conf",
            "spark.sql.catalog.lake.type=rest",
            "--conf",
            "spark.sql.catalog.lake.uri=https://<catalog-endpoint>",
            "--conf",
            "spark.sql.catalog.lake.warehouse=s3://company-prod-lake/warehouse",
            "--conf",
            "spark.sql.catalog.lake.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
            "--conf",
            "spark.sql.catalog.lake.s3.endpoint=https://<ceph-rgw-endpoint>",
            "--conf",
            "spark.sql.catalog.lake.s3.path-style-access=true",
            f"local:///opt/spark/app/{app_file}",
        ],
        service_account_name="airflow-spark-submit",
        in_cluster=True,
        get_logs=True,
        do_xcom_push=False,
        on_finish_action="delete_pod",
        execution_timeout=timedelta(hours=3),
    )


with DAG(
    dag_id="orders_daily_lakehouse",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
) as dag:
    # 生产 DAG 应在这里先添加实现明确就绪规则的 Bronze readiness sensor。
    silver = spark_submit_task("build_silver", "build-silver", "build_silver.py")
    gold = spark_submit_task("build_gold", "build-gold", "build_gold.py")
    silver >> gold
```

任务与代码对应关系：

| Airflow task | Spark 应用文件（需打包进 Spark 应用镜像） | 输入 -> 输出 |
| --- | --- | --- |
| `build_silver` | `/opt/spark/app/build_silver.py` | Iceberg Bronze -> Iceberg Silver |
| `build_gold` | `/opt/spark/app/build_gold.py` | Iceberg Silver -> Iceberg Gold |

示例省略了 Bronze readiness sensor、质量检查和通知实现，这些是生产 DAG 必须补上的任务。KubernetesPodOperator 所在提交 Pod 使用 `airflow-spark-submit` ServiceAccount，负责提交 Spark Driver；Spark Driver 使用 `spark-driver` ServiceAccount，负责创建 Executor。两套身份分别授予最小 Kubernetes 权限；Kafka、Catalog、对象存储权限另行配置。

### 异常处理和恢复

| 故障位置 | 处理方式 |
| --- | --- |
| 生产库 / CDC connector | 监控 connector 状态、复制延迟和数据库日志保留；connector 重启从其持久 offset 恢复。复制日志丢失时触发告警并制定重新快照/补数方案，不宣称无损自动恢复。 |
| Kafka | 监控消费积压、topic 保留期和分区健康；保留期须大于最长可接受的 Spark 故障恢复时间。 |
| Bronze 流作业 | 保留原 checkpoint 并由部署控制器重启；检查 Driver/Executor 日志、Kafka offset 和存储权限。不要随意删除 checkpoint；offset 已过期时停止并执行补数流程。 |
| 格式错误或 tombstone | 原始 JSON 和 `parse_error` 已写入 Bronze。预期的 Kafka tombstone 保留在 Bronze 但不作为订单状态进入 Silver；其他解析错误告警并隔离/修复，Silver 会失败且 Gold 不会继续处理不完整数据。 |
| Silver / Gold Spark 应用 | Spark 失败时提交命令返回非成功状态，Airflow task 失败并按有限次数重试；达到重试上限后告警，依赖任务保持阻断。检查 Spark Driver/Executor 日志和 Iceberg 提交结果。 |
| Airflow 超时或被重启 | 检查 Spark Driver 是否仍运行，避免重试创建第二个作业同时覆盖同一张表；清理孤儿应用后再重试。设置任务超时并保留可追溯的 DAG run 与 Spark application ID。 |
| Iceberg Catalog / 对象存储 | 将读写异常显式作为任务失败；检查 Catalog 可用性、RGW、网络、TLS、权限及表快照。不要通过直接删除对象文件“修复”表。 |

本例的 Silver/Gold 是对整张非分区表做 `INSERT OVERWRITE`，并设置 `max_active_runs=1`，使作业重试不会累加结果。生产增量任务应以业务键和输入区间设计幂等写入，并控制并发。Iceberg 提供单表提交，不提供 Silver 与 Gold 跨表事务；Airflow 依赖关系确保 Silver 成功后才启动 Gold。数据质量失败必须阻断 Gold 并通知负责人。

生产 DAG 应配置有限的 `retries`、`retry_delay`、`execution_timeout`，并接入 Airflow `on_failure_callback` 或公司的告警系统，通知值班人和数据负责人。确定性数据错误不应无限重试；达到重试上限后，失败 task 和其下游任务保持阻断，修复或批准回补后再清除/重跑。

## 6. 部署实施顺序

1. **定义 CDC 契约**：确认生产数据库类型、CDC connector、初始快照、订单行 key、状态快照/增量语义、版本排序字段及 schema 演进规则。
2. **准备基础设施**：部署 Kafka、CDC connector、Kubernetes、对象存储（例如 Ceph RGW）、Iceberg Catalog、Airflow、监控和密钥管理。明确每项服务的负责人、权限、备份及恢复目标。
3. **固定兼容版本**：验证 Spark、Scala、Iceberg runtime、S3 FileIO、Hadoop S3A、Spark Kafka connector、Airflow Kubernetes provider 和查询引擎的版本组合。
4. **打通 Bronze**：从测试数据库产生 CDC 变更，经 Kafka topic 进入 Spark 流任务，确认原始消息、错误记录、checkpoint 和 Iceberg 快照均符合预期。
5. **打通日批**：由 Airflow 等待 Bronze 就绪后提交 Silver、Gold；验证 DAG 顺序、终态判断、重试、超时、告警和历史回补。
6. **生产验收**：测试重复、乱序、迟到、取消、删除、schema 错误、Kafka 积压、流任务重启、Catalog/对象存储故障和 Airflow 重启；按业务口径核对 Gold 后再接入生产数据。

## 7. 与仓库实验的关系

- [Spark Kubernetes 提交流程](../architect/spark-kubernetes-submission-under-the-hood.md)：理解 Driver/Executor 和 Kubernetes API 的职责。
- [环境准备](../lab/provision/README.md)：现有 Spark 实验的 Kubernetes 准备步骤。
- [订单日销售额统计](../lab/business-examples/daily-sales/README.md)：简单批处理示例；当前读取 CSV 并把结果写到日志，尚未接入 CDC、Kafka、Iceberg 或 Airflow。
- [Iceberg + Ceph 存储方案](iceberg-ceph-storage-plan.md)：说明 Iceberg 文件如何通过 Ceph RGW 对象存储，以及不使用 PVC 的部署建议。

## 参考资料

- [Debezium 文档](https://debezium.io/documentation/)
- [Apache Kafka 文档](https://kafka.apache.org/documentation/)
- [Spark Structured Streaming 文档](https://spark.apache.org/docs/latest/streaming/index.html)
- [Spark Structured Streaming Kafka 集成](https://spark.apache.org/docs/latest/streaming/structured-streaming-kafka-integration.html)
- [Iceberg Spark Structured Streaming](https://iceberg.apache.org/docs/latest/spark-structured-streaming/)
- [Iceberg Spark Catalog 配置](https://iceberg.apache.org/docs/latest/spark-configuration/)
- [Iceberg Spark 写入](https://iceberg.apache.org/docs/latest/spark-writes/)
- [Airflow Kubernetes Operators](https://airflow.apache.org/docs/apache-airflow-providers-cncf-kubernetes/stable/operators.html)
- [Spark on Kubernetes](https://spark.apache.org/docs/latest/running-on-kubernetes.html)
