# 在 Kubernetes 上提交 Spark 任务

本文从 Windows Git Bash 使用 `spark-submit.cmd` 提交 SparkPi，使用现成的 `apache/spark:4.3.0` 镜像。请先完成[提交机器配置](../provision/setup-spark-submission-machine.md)、[Kubernetes 环境准备](../provision/provision-spark-on-kubernetes.md)和 [History Server 共享存储准备](../history-server/README.md)。本命令要求 `spark-lab` 中已有可写的共享 PVC `spark-event-logs`；没有它，Driver 可能无法启动或记录事件日志。

## 1. 在提交机器检查准备情况

以下所有命令都在**安装了 Spark 的 Windows 电脑的 Git Bash** 中执行。这台电脑是提交机器，任务运行在 Kubernetes 集群中。假设 Spark 解压在 `~/spark-lab/spark-4.3.0-bin-hadoop3`；如果你的安装位置不同，请将 `cd` 改成实际路径。

```bash
cd ~/spark-lab/spark-4.3.0-bin-hadoop3
java -version
./bin/spark-submit.cmd --version
kubectl config current-context
kubectl get namespace spark-lab
kubectl get serviceaccount spark -n spark-lab
kubectl get pvc spark-event-logs -n spark-lab
kubectl auth can-i create pods -n spark-lab
kubectl auth can-i watch pods -n spark-lab
```

确认 Java、Spark 4.3.0 和 `kubectl` 可用，Namespace 和 ServiceAccount 已存在，并且权限检查输出 `yes`。还需要 Driver ServiceAccount 的 Executor 创建权限，详见环境准备文档；集群节点需要能拉取 Docker Hub 镜像。当前 kubeconfig 必须能被 Spark Kubernetes 客户端使用；如果集群的认证插件或证书配置不兼容，需要按集群要求配置 Spark 的 Kubernetes 认证。

## 2. 了解 Pod 创建过程

```text
Windows Git Bash：spark-submit.cmd
        │ 使用 kubeconfig 对应身份请求
        ▼
Kubernetes API ──创建──> Driver Pod（apache/spark:4.3.0）
        ▲                        │
        └──── Driver 使用 ServiceAccount 请求创建 Executor Pod
```

提交机器只负责发起请求；Driver 和 Executor 在 Kubernetes 集群内执行。无需预先部署常驻 Spark Master 或 Worker。

## 3. 获取 API 地址

在 Git Bash 中检查当前 kubeconfig 的 API 地址：

```bash
kubectl config current-context
kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}'
```

你的 kubeconfig 当前显示的地址是 `https://master:6443`。下面的命令使用该地址；如果切换到其他集群，请使用该集群实际输出的地址。地址必须能从提交机器访问，并匹配集群的 TLS 配置。

## 4. 观察 Pod

打开一个 Git Bash 窗口，保持以下命令运行：

```bash
kubectl get pods -n spark-lab -w
```

新打开另一个 Git Bash 窗口提交任务。两个窗口需要使用相同的 kubeconfig 和 Kubernetes context。

## 5. 在提交机器执行任务

在第二个 Git Bash 窗口进入 Spark 发行包目录，使用当前集群的 API 地址执行：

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

这个命令运行的是 Spark 自带的 **SparkPi 示例**，通过随机采样估算圆周率 π，用来验证 Spark 在 Kubernetes 上的提交和执行链路。它不读取业务数据，也不处理提交机器上的文件。

命令前的 `MSYS_NO_PATHCONV=1` 禁用本次命令的 Git Bash 参数路径自动转换，避免容器挂载路径 `/opt/spark-events` 被改写为 Windows 路径。已有 Pod 的挂载路径不会自动改变；修改后需要重新提交。

程序在正方形内随机取点，统计落在内切圆中的点所占的比例，再据此估算 π。每次采样的结果不同，因此估算值也会略有差异。

- `--class org.apache.spark.examples.SparkPi` 指定程序的入口类。
- `local:///opt/spark/examples/jars/...jar` 指向 Driver 容器镜像内自带的示例 JAR，不是 Windows 本地路径。
- 最后的 `10` 是传给程序的参数，指定 10 个分区，总共进行约 100 万次随机采样。

提交客户端会创建 Driver Pod；Driver 启动后，再向 Kubernetes 请求创建一个 Executor。Driver 把分区计算交给 Executor，汇总结果后在日志中输出 `Pi is roughly ...`。这里配置了一个 Executor 和一个任务槽，因此 10 个分区通常依次执行。观察窗口通常先显示 Driver，再显示 Executor；任务很快结束时 Executor 可能随即被清理。提交程序默认会等待应用完成。

本示例将 Driver 和 Executor 的 Kubernetes CPU request 各设为 `50m`（0.05 CPU），JVM 堆内存各设为 `512m`，并只请求一个 Executor。Pod 的内存请求还包括 Spark 内存开销，默认至少 384 MiB，因此每个 Pod 默认约需 896 MiB。CPU request 是调度预留，并不是 CPU 上限；集群仍需有足够可分配 CPU、内存，并允许这两个 Pod 分别调度。实际性能取决于节点负载。

每个 Executor Pod 运行一个 Executor 进程，但一个 Pod 并不是只执行一个任务：Executor 可以在生命周期内执行多个任务。`spark.executor.cores` 和每个任务所需的核心数共同决定并发数；默认 `spark.task.cpus=1`，所以本例的 `spark.executor.cores=1` 表示这个 Executor 通常同时运行一个任务，10 个分区的任务会陆续执行。如果有两个 Executor，每个配置两个核心，且每个任务需要一个核心，则通常最多可以同时运行四个任务。

`spark.executor.cores` 是 Spark 的任务并发配置，并不改变上面设置的 Kubernetes CPU request `50m`。`512m` 是给玩具应用留有少量余量的低内存配置，并非保证所有环境都能运行的绝对最小值；内存太低可能导致启动失败或容器内存不足。命名空间的 LimitRange 等策略也可能影响实际请求或阻止创建 Pod。

## 6. 查看结果和排查

列出 Pod 并使用实际 Driver Pod 名称查看日志：

```bash
kubectl get pods -n spark-lab
kubectl logs -n spark-lab <driver-pod-name>
```

将 `<driver-pod-name>` 替换为实际名称，不输入尖括号。日志中出现 `Pi is roughly` 表明计算完成。Driver Pod 可能在任务结束后保留。

本次实验的 Driver 日志输出：

```text
26/12/19 03:12:52 INFO DAGScheduler: Job 0 finished: reduce at SparkPi.scala:38, took 42834.602185 ms
Pi is roughly 3.1418311418311418
```

`Job 0 finished` 表示这个 Spark 作业已完成，耗时约 42.8 秒；下一行是 π 的估算值。由于程序使用随机采样，每次结果可能不同。进一步确认 Driver Pod 最终状态为 `Succeeded`、容器退出码为 `0`，可以验证整个应用正常结束。

如果已配置 History Server，也可以在 `http://<节点IP>:30080` 的应用列表中找到 `Spark Pi`，点击应用 ID 查看 Jobs、Stages、Tasks 和耗时。History Server 展示的是事件日志中的运行记录，通常不包含程序打印的 `Pi is roughly ...`；要查看计算结果，请使用上面的 `kubectl logs` 命令读取对应 Driver 的容器日志。Driver Pod 删除后，`kubectl logs` 无法再读取其容器日志，如需保留结果，请在清理前保存日志。

这次轻量级任务的提交日志显示 Driver 已调度到 `slave3`，最后容器以 `exit code: 0`、`termination reason: Completed` 退出，Pod 状态变为 `Succeeded`。这表明 Driver 正常结束；提交日志没有包含 Pi 的计算值，仍需查看 Driver 日志确认结果：

```bash
kubectl logs -n spark-lab spark-pi-078638a28c472cc1-driver
```

这个名称只适用于本次运行；后续运行请替换为新的 Driver Pod 名称。提交日志可能先显示容器已结束但 Pod 仍为 `Running`，随后才显示 `Succeeded`；应以最终状态和退出码判断结果。持续出现 `Running` 只表示尚未观察到最终状态，不代表任务已经完成。

如果没有 Driver Pod，检查提交身份的权限、API 地址和 kubeconfig；如果 Pod 无法启动，检查实际 Pod 名称并查看事件：

```bash
kubectl describe pod -n spark-lab <pod-name>
kubectl get events -n spark-lab --sort-by=.lastTimestamp
```

`ImagePullBackOff` 通常表示节点无法拉取镜像；确认节点能访问 Docker Hub。Driver 启动但没有 Executor 时，检查 Driver 日志、ServiceAccount 权限和资源配额。

如果 Driver 一直处于 Pending，请参照 [Driver Pod Pending 排查](ref/spark-driver-pending.md)。更改提交命令不会更新已有 Pod；需要停止旧任务后重新提交。

### 使用图形界面查看任务

运行中的应用可以通过 Driver 的 Spark UI 查看 Jobs、Stages 和 Executors；若希望集中查看多个已配置事件日志的应用，可以部署 Spark History Server。具体配置和访问步骤见 [History Server 指南](../history-server/README.md)。SparkPi 运行较快，单次运行可能在建立端口转发前就已结束；History Server 需要在提交前启用事件日志，不能恢复此前未记录的任务。

Driver 运行时，可在提交机器的 Git Bash 中找到 Pod 并建立端口转发：

```bash
kubectl get pods -n spark-lab
kubectl port-forward -n spark-lab pod/<driver-pod-name> 4040:4040
```

将 `<driver-pod-name>` 替换为实际名称，不输入尖括号。保持命令运行，在浏览器打开 `http://localhost:4040`，查看 Jobs、Stages 和 Executors；按 `Ctrl+C` 停止转发。提交机器需要能访问 Kubernetes API 并有端口转发权限。Driver 退出后实时 UI 不再可用；已结束的 Pod 无法端口转发，完成后的记录需事先启用事件日志并使用 History Server 查看。

History Server 的应用详情页面主要展示 Jobs、Stages 和 Tasks 等执行信息，通常不能直接看到程序标准输出中的 `Pi is roughly ...`。如果集群提供能查看 Pod 容器日志的图形界面（例如 Kubernetes Dashboard），可以找到对应的 Driver Pod，打开其容器的 **Logs**，查找这行结果；界面的可用性和访问权限取决于集群配置。本实验没有部署这类日志界面。

也可以按本节前面的 `kubectl logs` 命令查看结果。Driver Pod 删除后，容器日志通常无法再通过 Kubernetes 查看；如果需要长期在界面中查看历史输出，需要提前保存日志或接入集中日志系统。History Server 的 Spark 事件日志不能替代容器日志。

## 7. 实验结束后清理

先确认结果并查看本次实验留下的 Pod：

```bash
kubectl get pods -n spark-lab
```

Executor Pod 通常会在应用结束后自动清理，Driver Pod 可能保留。确认名称属于本次实验后，删除该 Driver Pod：

```bash
kubectl delete pod -n spark-lab <driver-pod-name>
kubectl get pods -n spark-lab
```

将 `<driver-pod-name>` 替换为实际名称，不输入尖括号。删除 Driver Pod 会同时删除其容器日志，请先保存需要保留的结果；如果任务仍在运行，删除 Driver 会终止应用。若确认属于该应用的 Executor Pod 仍然保留，可用同样的 `kubectl delete pod -n spark-lab <executor-pod-name>` 单独删除，并再次检查 Pod 列表。

这里保留 `spark-lab` Namespace、ServiceAccount 和权限配置，供后续实验复用。它们是共享的环境资源，不要仅为清理一次任务而直接删除 Namespace。

例如，一次实验结束后，Driver 和 Executor 都仍保留，而 History Server 正在运行：

```text
NAME                                    READY   STATUS      RESTARTS   AGE
spark-history-server-5866c55cd9-r6gtd   1/1     Running     0          7m15s
spark-pi-078638a28c472cc1-driver        0/1     Completed   0          21h
spark-pi-d31deda28c4870c4-exec-1        0/1     Completed   0          21h
```

确认这两个 SparkPi Pod 确实属于需要清理的已结束任务后，可以一起删除：

```bash
kubectl delete pod -n spark-lab \
  spark-pi-078638a28c472cc1-driver \
  spark-pi-d31deda28c4870c4-exec-1
kubectl get pods -n spark-lab
```

这些名称仅适用于上述运行；其他运行请替换为实际名称，保留 History Server Pod。Executor 通常会自动清理，但也可能因 Driver 退出过程、配置或集群状态而保留，不能仅凭 Pod 列表判断具体原因。删除前如需保存 Driver 容器日志，可执行：

```bash
kubectl logs -n spark-lab spark-pi-078638a28c472cc1-driver > spark-pi-driver.log
```

删除 Pod 不会删除共享 PVC 中的 Spark 事件日志；但未启用事件日志的旧任务不会因此出现在 History Server 中。

