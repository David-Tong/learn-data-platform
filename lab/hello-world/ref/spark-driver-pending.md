# 排查 Spark Driver Pod Pending

本文记录一次 Spark on Kubernetes 的 Driver Pod 处于 Pending 的现象，以及如何查找原因。示例使用 `spark-lab` Namespace；Pod 名称每次提交可能不同。

## 现象

提交后，你的终端曾显示如下状态（Pod 名称和 Application ID 每次可能不同）：

```text
pod name: spark-pi-c83819a28c35a9e7-driver
namespace: spark-lab
service account name: spark
node name: N/A
phase: Pending
Waiting for application ... to finish...
```

这说明提交客户端已连接 API 并创建 Driver Pod，且 Pod 配置使用 `spark` ServiceAccount；`Pending` 和 `node name: N/A` 表明当时 Driver 尚未分配到节点，**不表示任务已经成功**。创建后的短暂 Pending 是正常现象；如果持续不变，请在另一个 Git Bash 窗口检查具体原因：

```bash
kubectl describe pod spark-pi-c83819a28c35a9e7-driver -n spark-lab
kubectl get events -n spark-lab --sort-by=.lastTimestamp
kubectl get pods -n spark-lab -o wide
```

查看 `describe` 输出末尾的 `Events`，它会指出例如资源不足、节点污点不匹配或其他调度问题。以上 Pod 名称仅适用于这次提交，后续运行请替换成实际名称。Driver 启动后才会请求 Executor；完成后再检查日志是否出现 `Pi is roughly`。不要在未查看事件前假定 Pending 的原因。

Windows 上可能出现 `winutils.exe` 和 native Hadoop 的警告；这次日志已经显示 Driver Pod 创建成功，不能仅凭这些警告判断任务失败。如果后续出现实际错误，再结合完整日志排查。

## 本次调度失败的原因

事件显示控制平面节点有未容忍的污点，另外三个节点的可分配 CPU 不足。控制平面默认不运行普通工作负载；降低 CPU 请求可以帮助工作节点满足调度条件，但不会消除控制平面污点。[提交文档](../submit-spark-on-kubernetes.md)已将玩具应用的 Driver 和 Executor CPU request 各设为 `50m`，JVM 堆内存各设为 `512m`。Pod 的内存请求还包含 Spark 内存开销，默认每个 Pod 约需 896 MiB。

如果重新提交后仍出现 `Insufficient cpu` 或 `Insufficient memory`，用 `kubectl describe nodes` 查看各节点的 Allocatable 和 Allocated resources，释放工作节点资源或增加容量。调度依据资源请求而非当前 CPU 使用率；Driver 和 Executor 都需要分别找到满足请求的节点。已创建的 Pending Pod 不会随提交命令更改，请按提交文档停止旧任务并重新提交。

## 清理旧任务并创建轻量级任务

### 1. 确认并删除旧 Driver

在能连接该集群的终端中，先确认当前集群和旧 Pod 的名称：

```bash
kubectl config current-context
kubectl get pods -n spark-lab -o wide
```

确认要删除的是这次 Pending 的 Driver 后，执行：

```bash
kubectl delete pod spark-pi-c83819a28c35a9e7-driver -n spark-lab
kubectl get pods -n spark-lab
```

上面的名称是这次事件里的名称；如果实际名称不同，请替换成实际名称。删除 Driver 会终止该 Spark 应用，原来等待的提交命令也会结束。等待旧 Driver 从列表消失；不要删除其他任务的 Pod。

### 2. 重新提交轻量级 SparkPi

新 Driver 由 `spark-submit` 创建。先按 [History Server 指南](../../history-server/README.md)准备可写的共享 PVC `spark-event-logs`；PVC 缺失或无法挂载也可能使 Driver 无法启动。在**安装了 Spark 的 Windows 电脑的 Git Bash** 中执行以下命令，路径或 API 地址不同的话先按实际环境修改：

```bash
cd ~/spark-lab/spark-4.3.0-bin-hadoop3
export KUBE_API=https://master:6443

MSYS_NO_PATHCONV=1 ./bin/spark-submit.cmd \
  --master "k8s://${KUBE_API}" \
  --deploy-mode cluster \
  --name spark-pi \
  --class org.apache.spark.examples.SparkPi \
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
  --conf spark.kubernetes.driver.request.cores=50m \
  --conf spark.driver.memory=512m \
  --conf spark.executor.instances=1 \
  --conf spark.executor.cores=1 \
  --conf spark.kubernetes.executor.request.cores=50m \
  --conf spark.executor.memory=512m \
  local:///opt/spark/examples/jars/spark-examples_2.13-4.3.0.jar \
  10
```

这会创建新的 Driver Pod；Driver 启动后再创建一个 Executor Pod。两者分别请求 50m CPU，堆内存分别为 512m；CPU 请求不是使用上限。`spark.executor.cores=1` 是一个并发任务槽，不代表 Kubernetes 请求 1 核。512m 是适合尝试的低内存配置，内存不足时可能需要调高。新 Pod 的名称与旧 Pod 不同。提交窗口默认等待任务结束。

### 3. 观察新任务

在另一个连接同一集群的终端观察 Pod：

```bash
kubectl get pods -n spark-lab -w
```

按 `Ctrl+C` 停止观察，再用实际的新 Driver 名称查看日志：

```bash
kubectl logs -n spark-lab <新-driver-pod-名称>
```

将尖括号及其中的文字替换成实际名称。日志出现 `Pi is roughly` 表示计算完成；任务很短时 Executor 可能已经被清理。如果新 Pod 仍然 Pending，使用 `kubectl describe pod -n spark-lab <新-pod-名称>` 和事件列表查看新的调度原因，再检查节点剩余资源。

## 本次重新提交的结果

新 Driver `spark-pi-078638a28c472cc1-driver` 已调度到 `slave3`，最终状态为 `Succeeded`，容器以退出码 `0` 和原因 `Completed` 正常结束。提交日志中曾短暂同时显示容器已结束、Pod 仍为 `Running`，随后状态更新为 `Succeeded`，因此应查看最终状态。

这份提交日志没有显示 Pi 的计算结果。只要 Driver Pod 还在，可以查看其日志确认：

```bash
kubectl logs -n spark-lab spark-pi-078638a28c472cc1-driver
```

查找 `Pi is roughly`；下次提交时请使用新的 Driver Pod 名称。

返回[提交 Spark 任务](../submit-spark-on-kubernetes.md)。
