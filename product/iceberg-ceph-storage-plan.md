# Iceberg 数据湖存储方案：Ceph 对象存储

## 1. 结论与适用范围

**Iceberg 本身不提供磁盘或对象存储。** 在本方案中，Iceberg 表的数据文件和元数据文件通过 S3 兼容 API 写入公司自建的 Ceph Object Gateway（RGW），最终存储在 Ceph 集群管理的磁盘上。Spark 在 Kubernetes 上运行，通过网络访问 RGW，不需要把数据湖挂载为 PVC。

```text
Spark / Iceberg
      |
      | S3 兼容 API
      v
Ceph RGW 对象存储网关
      |
      v
Ceph 集群中的存储节点和磁盘
```

这是一个**拟议方案**，不表示当前仓库或公司已经部署了 Ceph。它适合有自建存储和运维能力、希望在公司机房保存数据的场景。若公司使用 AWS S3 或其他兼容的托管对象存储，也可以替换 Ceph；具体接口兼容性、认证、成本与运维责任需要重新评估。

平台整体的数据流、Airflow 和 Spark 的职责见[企业数据平台设计](company-data-platform.md)。

## 2. 存储在什么地方

本方案假设公司有自己的机房或私有云，存储团队在多个物理服务器上部署 Ceph 集群：

- **磁盘**：实际保存文件内容的介质位于 Ceph 存储节点上，由 Ceph 的 OSD 管理。
- **Ceph 集群**：负责数据分布、故障恢复和数据冗余；冗余策略与故障域由存储团队设计。
- **RGW**：向 Spark、查询引擎等客户端提供 S3 兼容的 HTTP 接口。`s3://` 是对象存储地址，不代表数据必然在 AWS 公有云。
- **Bucket**：对象存储中的逻辑容器。Iceberg 表文件以对象形式放在 Bucket 和前缀下，不要求使用 Kubernetes PVC。

如果 Ceph 部署在公司自有机房，数据位于对应的机房磁盘；如果 Ceph 部署在租用的云服务器上，数据则位于相应云基础设施中。最终物理位置由实际部署决定，而不是由 Iceberg 决定。

对象存储不是 CephFS。Ceph 也可以提供文件系统或块存储并通过 PVC 挂载，但本方案使用 **Ceph RGW 的 S3 兼容接口**，不使用 CephFS 或 RBD 作为 Iceberg 表存储。

## 3. 推荐架构

```text
                Kubernetes 计算集群
  +---------------------------------------------+
  | Airflow -> Spark Driver <-> Spark Executors |
  |                    |              |          |
  | 查询引擎            |              |          |
  +------|-------------|--------------|----------+
         |             |
         |             +---- 读写对象 ----+
         |                                |
         +-- 访问 Catalog                 v
                 |                 内部 DNS / 负载均衡
                 v                        |
       Iceberg REST Catalog           Ceph RGW
                 |                   多实例入口
                 v                        |
         Catalog 持久化后端               v
         和独立备份                 Ceph 存储集群
                                    OSD 节点 / 磁盘
```

| 组件 | 在本方案中的作用 |
| --- | --- |
| Spark Driver / Executor | 通过 Iceberg 读写表文件；Driver 协调表提交 |
| Iceberg REST Catalog | 管理表标识和当前元数据位置，处理表提交请求 |
| Catalog 持久化后端 | 保存具体 Catalog 实现所需的状态，例如其使用的数据库；需要独立高可用和备份 |
| Ceph RGW | 提供 S3 兼容 API，将对象存入 Ceph 集群 |
| Ceph 存储集群 | 持久保存表文件和其他对象，按配置提供冗余和恢复 |
| Airflow | 提交并跟踪 Spark 批任务；不负责转发数据文件 |

REST Catalog 是本方案选择的接口和独立服务，需要选型、部署和运维；Ceph RGW **不是** Iceberg Catalog。Catalog 的具体产品、认证方式、数据库和高可用机制必须在实施阶段选定，并验证其 Iceberg REST 兼容性及并发提交能力。

一次写入时，Driver 从 Catalog 加载表，Executor 通过 RGW 写入数据文件，Driver 完成元数据写入及表提交。查询引擎同样需要兼容 Iceberg、Catalog 和 Ceph 的 S3 接口；读取文件时不经过 Airflow。

## 4. Bucket 与数据布局

可按环境创建独立 Bucket；下表只是命名示例，不表示这些 Bucket 已存在：

| 用途 | 示例地址 | 内容 |
| --- | --- | --- |
| 生产 Iceberg 表 | `s3://company-prod-lake/` | Bronze、Silver、Gold 表的数据文件和 Iceberg 元数据文件 |
| 流处理 checkpoint | `s3a://company-prod-checkpoints/` | Spark Structured Streaming 的进度和状态 |
| Spark 事件日志 | `s3a://company-prod-spark-events/` | Spark 事件日志，供 History Server 等读取 |
| 非生产环境 | 独立的测试 Bucket | 测试表和测试任务数据 |

同一个物理 Ceph 集群可以提供多个 Bucket，但生产与测试若需要不同的故障、安全或性能隔离，仅靠 Bucket 名称不够。每个流查询使用独占的 checkpoint 路径；checkpoint、事件日志和表文件分别设置权限及保留策略。

Iceberg 表所在前缀由 Catalog、namespace 或建表配置决定。示意如下，具体布局以所选 Catalog 和表配置为准：

```text
company-prod-lake/
  bronze/orders_raw/
    data/        # 数据文件，例如 Parquet
    metadata/    # Iceberg 元数据和清单等文件
```

不要直接移动或删除 Iceberg 管理的文件，也不要把文件直接复制进表目录后假定它们已成为表数据。访问表应使用 Iceberg 接口；快照过期、文件合并和孤儿文件清理应通过受控的 Iceberg 维护流程执行。

## 5. Spark 与 Ceph 的连接

### 5.1 Iceberg 表访问

以下为配置示意，不包含完整部署和凭据。假设已经准备好兼容 Iceberg REST API 的 Catalog、Ceph RGW HTTPS 地址、目标 Bucket 和相应权限：

```text
spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.lake.type=rest
spark.sql.catalog.lake.uri=https://<catalog-endpoint>
spark.sql.catalog.lake.io-impl=org.apache.iceberg.aws.s3.S3FileIO
spark.sql.catalog.lake.s3.endpoint=https://<ceph-rgw-endpoint>
spark.sql.catalog.lake.s3.path-style-access=true
```

`lake` 是 Spark 中的 Catalog 别名；`s3.endpoint` 指向 Ceph RGW，不是 Catalog 地址。是否需要 path-style 取决于 RGW 的 DNS、证书与网关配置，本方案示例选择 path-style。Catalog 还可能要求 warehouse 标识、认证或其他配置；warehouse 参数不一定是存储路径，应按所选 Catalog 产品文档配置。表的实际存储位置应配置到 `company-prod-lake` Bucket，并在建表后验证。

Spark Driver 和 Executor 镜像需要包含兼容所选 Spark、Scala 和 Iceberg 版本的 Iceberg runtime 与 S3 FileIO 依赖。Driver 与 Executor 都必须能访问 RGW、信任其 TLS 证书并获得适当权限；Driver 还需要访问 Catalog。根据具体 Catalog 和部署方式，还需确定 Catalog 服务自身是否需要访问 RGW。

```sql
-- 前提：Catalog 中已创建 bronze namespace，表位置和权限已经配置。
CREATE TABLE lake.bronze.storage_demo (
  event_id STRING,
  order_id STRING
) USING iceberg;

INSERT INTO lake.bronze.storage_demo VALUES ('event-1', 'order-1');
SELECT * FROM lake.bronze.storage_demo;
```

这是一次性测试表写入示例：重复执行 `INSERT` 会追加重复记录；测试完成后应通过授权的 Iceberg 表管理流程清理，而不是直接删除 Bucket 对象。生产订单表的事件契约和幂等要求见[企业数据平台设计](company-data-platform.md)。

### 5.2 Checkpoint 与事件日志

上面的 `S3FileIO` 只配置 Iceberg 表访问。Structured Streaming checkpoint 和 Spark 事件日志通常使用 Hadoop 文件系统接口；若使用 `s3a://`，还要独立提供与 Spark 所带 Hadoop 版本兼容的 S3A 依赖，并按 Ceph 环境配置 S3A endpoint、path-style、TLS 和身份。**S3FileIO 配置不会自动配置 S3A**；反之亦然。History Server 读取事件日志时也需要相应的 S3A 依赖和权限。

## 6. 部署和高可用

1. **Ceph 集群**：由存储团队选定受支持的 Ceph 版本、节点数、磁盘、网络和 pool 策略；按主机或机架设计故障域。MON 需要满足仲裁要求，MGR、OSD 和相关服务需要有监控及故障处理方案。不要把一个节点上的多个磁盘副本误当作跨节点容灾。
2. **RGW**：部署多个实例，并通过内部 DNS 和负载均衡提供稳定的 HTTPS 入口；检查健康探测、TLS 证书、超时、连接数及大对象上传能力。RGW 是入口层，不能替代后端 Ceph 集群的冗余。
3. **Catalog**：选定支持 Iceberg REST 的具体产品及持久化后端，部署高可用实例，配置认证、数据库备份和恢复。多实例不能仅靠负载均衡就保证并发提交安全，必须验证所选实现及后端的并发控制。
4. **计算集群**：Spark 和查询引擎通过网络访问 Catalog 与 RGW；保证跨节点网络、DNS、证书及服务身份可用。存储可独立于 Kubernetes 集群部署，便于分别扩容和维护。
5. **多站点恢复**：同一 Ceph 集群内的副本主要应对硬盘或节点等故障，不等于异地备份。针对机房故障、误删除和勒索风险，另行设计异地备份或复制，明确 Catalog 与对象数据的一致恢复点，并演练恢复。

以上是生产目标架构，不是最小硬件清单。Ceph 也可采用 Kubernetes 方式部署，但这种方式会增加存储与计算平台之间的运维和故障耦合；是否采用需要结合现有团队能力决定。

## 7. 容量与性能规划

先统计压缩后数据量、每日增长、数据保留期、Iceberg 快照、重写产生的临时文件、checkpoint、事件日志及恢复空间。评估对象存储的**逻辑容量**与磁盘**原始容量**时，需要考虑副本或纠删码、故障恢复余量和容量告警阈值。

粗略示例：若预计峰值对象逻辑占用为 100 TB，采用三副本，并希望正常运行时原始容量使用率不超过 70%，则初步估算原始容量至少为 `100 × 3 ÷ 0.7 ≈ 429 TB`。这不是采购规格：实际还要考虑 Ceph 元数据、不同 pool、磁盘故障后的恢复、增长、对象大小分布及存储团队的容量策略。纠删码的容量和性能模型不同，不能直接使用三副本公式。

性能需按实际负载测试，包括多个 Spark Executor 并发读写、RGW 吞吐和连接数、网络带宽、对象数量、小文件与元数据操作。监控 Ceph 健康状态和剩余容量、OSD 延迟、恢复速度、RGW 请求错误与延迟，以及 Spark 写入和 Catalog 提交失败。

## 8. 安全与恢复

- 为不同环境和任务配置独立身份，按 Bucket 或前缀最小授权；表读取用户不应自动拥有删除所有对象的权限。
- 使用 HTTPS，管理内部 CA 信任；密钥通过公司认可的密钥管理系统分发和轮换，不写入镜像、DAG 或仓库。
- 保护 Catalog 和对象存储两个入口。只限制 Catalog 访问并不足以阻止已获对象存储凭据的用户直接读取文件。
- 通过 Iceberg 的快照和清理策略管理表历史；对象存储生命周期策略不得在 Iceberg 仍引用文件时自行删除文件，也不能误删 checkpoint。
- 备份并演练恢复 Catalog 后端及对应的对象文件，确保 Catalog 指向的元数据和数据文件在恢复点上完整可用。还需分别规划流 checkpoint、Kafka 保留数据和 Airflow 元数据库的恢复；单独恢复其中一项不能证明整个流水线可恢复。

## 9. 落地和验收

1. 确认数据所在机房、数据分类、预计容量、增长率、恢复目标，以及存储团队的运维责任。
2. 准备测试用 Ceph RGW、Bucket、REST Catalog 和身份；固定并验证 Ceph、Catalog、Spark、Iceberg、S3 客户端及查询引擎的版本组合。
3. 在 Spark 上创建测试 Iceberg 表并写入数据，确认 Catalog 能查到表、表位置指向预期 Bucket、Spark 和查询引擎都能读取正确结果。
4. 验证 Spark Driver / Executor 分别具备所需访问权限；使用独立的 S3A 配置验证 checkpoint 写入和流任务重启。
5. 验证 RGW 实例故障、存储节点故障、Catalog 暂时不可用和并发提交的行为；确认错误会暴露，恢复后数据正确。
6. 按实际规模进行吞吐、容量和恢复测试，完成告警、备份恢复演练、安全审批和运行手册后，再迁移生产数据。

## 参考资料

- [Ceph Object Gateway](https://docs.ceph.com/en/latest/radosgw/)
- [Iceberg Spark Catalog 配置](https://iceberg.apache.org/docs/latest/spark-configuration/)
- [Iceberg AWS / S3 集成](https://iceberg.apache.org/docs/latest/aws/)
- [Spark on Kubernetes](https://spark.apache.org/docs/latest/running-on-kubernetes.html)
