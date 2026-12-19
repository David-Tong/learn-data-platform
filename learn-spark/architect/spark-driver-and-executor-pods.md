# Spark Driver 和 Executor Pod

在 Spark 原生 Kubernetes 模式下，每次提交的 Spark 应用都有一个 Driver；Driver 在一个 Pod 中运行，负责向 Kubernetes 申请 Executor Pod。Executor 在集群内执行任务的数据处理工作。

提交请求、Pod 创建和 Executor 注册的内部流程见 [Spark 在 Kubernetes 上提交和创建 Pod 的内部流程](spark-kubernetes-submission-under-the-hood.md)。

```text
Windows 提交机器                    Kubernetes 集群
spark-submit.cmd ──创建请求──> API Server ──> Driver Pod
                                              │
                                    请求创建 Executor Pod
                                              │
                                      ┌───────┴───────┐
                                      ▼               ▼
                                Executor Pod     Executor Pod
```

提交机器只负责发起和监视 cluster 模式任务，不负责执行 Driver 的计算逻辑。Kubernetes 不需要为 Spark 预先运行常驻的 Master 或 Worker Pod。

## 1. Driver Pod 做什么？

Driver 是一个 Spark 应用的协调者：

- 创建 SparkSession / SparkContext，运行应用的主程序。
- 将计算拆分成作业、阶段和任务，并将任务调度给 Executor。
- 向 Kubernetes API 请求、监视和管理 Executor Pod。
- 跟踪任务状态、处理失败，并汇总需要返回给 Driver 的结果。

在 cluster 模式中，`spark-submit` 使用提交身份向 Kubernetes API 创建 Driver Pod；Driver 启动后，使用 Pod 配置的 ServiceAccount 访问 API。Driver Pod 中的进程退出通常意味着该应用结束；提交端等待与否不改变 Driver 在集群中运行的位置。

## 2. Executor Pod 做什么？

Executor 是 Spark 应用的工作进程，负责执行 Driver 分配的任务，例如读取数据、计算分区、执行 shuffle 和写入结果。Executor 还能按任务配置缓存数据；它会向 Driver 汇报状态和结果。

在原生 Kubernetes 模式下，每个 Executor 运行在独立的 Pod 中。Executor 不等于节点：一个节点可以运行多个 Executor Pod，一个应用的 Executor 也可以分布在多个节点。Executor 通常属于单个 Spark 应用，应用结束时 Spark 会清理 Executor Pod；已完成的 Driver Pod 可能保留以供查看日志。

## 3. 从提交到运行

以 [SparkPi 提交示例](../lab/hello-world/submit-spark-on-kubernetes.md)为例：

1. 提交机器使用 kubeconfig 对应身份向 Kubernetes API 创建 Driver Pod。
2. Kubernetes 为 Driver 选择节点，节点拉取 `apache/spark:4.3.0` 镜像并启动 Driver。
3. Driver 使用 `spark-lab` Namespace 中的 `spark` ServiceAccount 向 API 请求创建 Executor Pod。
4. Kubernetes 分别调度 Executor；启动后的 Executor 连接 Driver，接收并执行任务。
5. 应用完成后，Driver 汇总结果并退出，Executor 按 Spark 和集群配置清理。

如果 Driver 一直 Pending，通常还没有启动，自然也不会请求 Executor；应先查看 Driver 的调度事件。若 Driver 已运行但没有 Executor，则查看 Driver 日志、ServiceAccount 权限和 Executor 的事件。

## 4. 身份与权限

提交身份和 Driver ServiceAccount 是两个独立的身份：

| 身份 | 用途 | 本实验示例 |
| --- | --- | --- |
| 提交身份 | 创建 Driver 及提交所需资源，并查看应用状态 | Windows kubeconfig 当前身份 |
| Driver ServiceAccount | Driver 在集群内请求和管理 Executor 等资源 | `spark-lab` 中的 `spark` |

提交时通过以下参数指定 Driver 的身份：

```bash
--conf spark.kubernetes.namespace=spark-lab \
--conf spark.kubernetes.authenticate.driver.serviceAccountName=spark
```

这两行是 `spark-submit.cmd` 的参数，不能单独执行。权限配置和验证方法见[准备 Kubernetes 环境](../lab/provision/provision-spark-on-kubernetes.md)。

## 5. CPU 和内存

Driver 和 Executor 分别请求 Kubernetes 资源；两者都需要被调度到有足够可分配资源的节点。下面是提交命令中的示例参数：

```bash
--conf spark.driver.memory=512m \
--conf spark.kubernetes.driver.request.cores=50m \
--conf spark.executor.instances=2 \
--conf spark.executor.memory=512m \
--conf spark.executor.cores=1 \
--conf spark.kubernetes.executor.request.cores=50m
```

`50m` 表示 0.05 个 CPU；CPU request 供 Kubernetes 调度器判断节点是否有足够的可分配容量，和节点瞬时 CPU 使用率不是一回事。`spark.executor.cores=1` 表示一个并发任务槽，不能设为小数；Kubernetes CPU request 可单独设置为 `50m`。这里只设置 request，不表示设置了 CPU limit。`512m` 是 JVM 堆内存，默认还需至少 384 MiB 的 memory overhead，所以每个 Pod 的内存请求约为 896 MiB。

例如，一个 Driver 和两个 Executor 的 CPU request 合计为 1.5 CPU，但每个 Pod 必须分别能放进某个节点，还需考虑其他工作负载的资源请求、节点污点和调度约束。实例数可以通过动态分配等配置改变，实际 Executor 数量不一定始终等于初始请求。

## 6. 如何查看和排查

```bash
kubectl get pods -n spark-lab -o wide
kubectl describe pod <pod-name> -n spark-lab
kubectl logs <pod-name> -n spark-lab
kubectl get events -n spark-lab --sort-by=.lastTimestamp
```

将 `<pod-name>` 替换为实际名称，不输入尖括号。`describe` 的 Events 可显示调度和启动问题；日志用于查看已启动容器的输出。如果 Pod 一直 Pending 且还未分配节点，先看 Events，不能仅凭状态确定原因。[Driver Pending 排查](../lab/hello-world/ref/spark-driver-pending.md)记录了本实验的例子。

Driver 配置的 ServiceAccount 可以通过以下命令确认：

```bash
kubectl get pod <driver-pod-name> -n spark-lab \
  -o jsonpath='{.spec.serviceAccountName}'
echo
```

输出 `spark` 表示该 Driver Pod 配置使用名为 `spark` 的 ServiceAccount。查看完整的提交和结果验证流程，请参照[提交 Spark 任务](../lab/hello-world/submit-spark-on-kubernetes.md)。
