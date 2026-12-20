# 订单日销售额统计

一家咖啡店希望统计每天各商品的销售数量和销售额。本实验使用一小份虚构订单，排除取消的订单，按日期和商品汇总已支付订单。金额以分为单位，避免浮点数计算金额带来的误差。

实验包括 [订单数据](orders.csv)、[PySpark 程序](daily_sales.py)和 [Driver Pod 模板](driver-pod-template.yaml)。程序读取订单，筛选 `paid`，计算 `quantity × unit_price_cents`，再分组汇总；结果打印到 Driver 日志。

## 1. 准备

先完成[环境准备](../../provision/README.md)、[SparkPi 实验](../../hello-world/submit-spark-on-kubernetes.md)和 [History Server 共享存储准备](../../hello-world/spark-web-ui.md)。本命令要求 `spark-lab` 中已有可写的共享 PVC `spark-event-logs`；没有它，Driver 可能无法启动或记录事件日志。本例使用 `apache/spark:4.3.0` 镜像及其 Python 环境；Driver 和 Executor 均需能运行 Python。如果使用其他镜像，请确保它包含与 Spark 兼容的 Python 和 PySpark 环境。

在提交机器的 Git Bash 进入本目录（根据仓库实际位置调整路径），确认文件存在：

```bash
cd /c/Users/ytong/GitHub/learn-data-platform/learn-spark/lab/business-examples/daily-sales
ls daily_sales.py orders.csv driver-pod-template.yaml
```

创建 ConfigMap，把程序和数据提供给 Driver Pod。若同名 ConfigMap 已存在，请先确认它是否属于本实验，避免覆盖其他任务使用的内容。

```bash
kubectl create configmap spark-daily-sales-files -n spark-lab \
  --from-file=daily_sales.py --from-file=orders.csv
```

Pod 模板将 ConfigMap 挂载到 Driver 的 `/opt/spark/business-example`。本例数据很小，由 Driver 读取后交给 Spark 分发；这只是为了让实验不依赖外部存储。实际大数据应放在 Driver 和 Executor 都能访问的共享存储中，由 Spark 并行读取，避免将完整数据装入 Driver 内存。ConfigMap 也不适合存放大量业务数据。

## 2. 提交任务

保持当前目录为 `daily-sales`，在 Git Bash 执行；如果 Spark 安装路径或 Kubernetes API 地址不同，请替换：

```bash
export KUBE_API=https://master:6443
MSYS_NO_PATHCONV=1 "$HOME/spark-lab/spark-4.3.0-bin-hadoop3/bin/spark-submit.cmd" \
  --master "k8s://${KUBE_API}" \
  --deploy-mode cluster \
  --name daily-sales \
  --conf spark.kubernetes.namespace=spark-lab \
  --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark \
  --conf spark.kubernetes.container.image=apache/spark:4.3.0 \
  --conf spark.ui.enabled=true \
  --conf spark.ui.prometheus.enabled=true \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir=file:///opt/spark-events \
  --conf spark.kubernetes.driver.volumes.persistentVolumeClaim.eventlogs.options.claimName=spark-event-logs \
  --conf spark.kubernetes.driver.volumes.persistentVolumeClaim.eventlogs.mount.path=/opt/spark-events \
  --conf spark.kubernetes.driver.volumes.persistentVolumeClaim.eventlogs.mount.readOnly=false \
  --conf spark.kubernetes.driver.podTemplateFile=driver-pod-template.yaml \
  --conf spark.kubernetes.driver.request.cores=50m \
  --conf spark.driver.memory=512m \
  --conf spark.executor.instances=1 \
  --conf spark.executor.cores=1 \
  --conf spark.kubernetes.executor.request.cores=50m \
  --conf spark.executor.memory=512m \
  local:///opt/spark/business-example/daily_sales.py
```

`MSYS_NO_PATHCONV=1` 禁止 Git Bash 将本次命令中的容器挂载路径转换为 Windows 路径。`local:///` 指 Driver 容器内的路径，并非提交机器的路径。模板文件由提交端读取，程序和 CSV 则通过 ConfigMap 挂载到 Driver。汇总表仅输出到 Driver 容器日志；Spark 事件日志另外写入共享 PVC，可通过 History Server 查看应用执行记录。

### 本次提交日志

本次运行的 Driver 名称为 `daily-sales-8fc40fa2912f1a2e-driver`，应用 ID 为 `spark-4fb80755b10f4b3fa475676e504834d8`。提交端日志显示以下状态变化：

1. `Pending`、`ContainerCreating`：Kubernetes 已创建 Driver Pod，容器正在准备启动。
2. `Running`：Driver 容器已启动，应用正在运行。这一状态本身还不能证明计算成功。
3. 容器 `exit code: 0`、`termination reason: Completed`：Driver 进程正常退出；日志可能短暂仍显示 Pod 为 `Running`。
4. Pod 最终变为 `Succeeded`：本次应用正常结束。Driver 容器从 20:01:57 运行到 20:02:47，约 50 秒。

日志中的 `volumes: daily-sales-files, eventlogs, ...` 表示 Driver Pod 配置了业务文件卷和事件日志卷；提交端状态日志没有显示销售汇总表，需要查看 Driver 日志验证具体结果。每次提交的 Pod 名称和应用 ID 都会变化。启动时出现的 `winutils.exe` 和 native Hadoop 警告并未阻止本次应用正常结束；不能仅凭这些警告判断其他运行是否成功。

## 3. 验证结果

在另一个 Git Bash 窗口找到 Driver Pod，再查看其日志：

```bash
kubectl get pods -n spark-lab
kubectl logs -n spark-lab <driver-pod-name>
```

将 `<driver-pod-name>` 替换为实际名称，不输入尖括号。在 `DAILY_SALES_RESULT` 后应看到以下数据（表格格式可能略有不同）：

```text
order_date  product  units  revenue_cents
2026-12-18  coffee   2      5000
2026-12-18  tea      1      1800
2026-12-19  coffee   3      7500
2026-12-19  tea      3      5400
```

订单 `1003` 已取消，不计入结果。确认 Driver 最终状态为 `Succeeded`、容器退出码为 `0`；若启动失败，检查 Driver 日志、Pod 事件、镜像 Python 环境和资源配额。

## 4. 清理

确认日志和结果已保存，且没有其他运行中的应用使用此 ConfigMap 后，删除本次 Driver Pod 和 ConfigMap：

```bash
kubectl delete pod -n spark-lab <driver-pod-name>
kubectl delete configmap -n spark-lab spark-daily-sales-files
kubectl get pods -n spark-lab
```

Executor 通常在应用结束后自动清理；如仍有属于本次任务的 Executor Pod，确认名称后单独删除。保留 `spark-lab` Namespace 和 ServiceAccount，供后续实验使用。

如果 Driver 日志在退出时出现 Service 清理的 `deletecollection` 403，参照 [Spark 应用清理时出现 RBAC 403](../../hello-world/ref/spark-cleanup-rbac.md) 排查；该错误本身不能证明 Executor Pod 清理失败的原因。
