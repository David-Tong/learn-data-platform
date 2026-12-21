# Spark 在 Kubernetes 上提交和创建 Pod 的内部流程

本文以 [SparkPi 实验](../lab/hello-world/submit-spark-on-kubernetes.md)的 Spark 4.3.0、原生 Kubernetes 集成和 `cluster` 模式为例，追踪 `spark-submit` 如何发起请求，以及 Driver 如何申请 Executor。这里没有预先运行的 Spark Master 或 Worker；Kubernetes API Server 接收资源请求，Kubernetes 调度器决定 Pod 放在哪个节点。

```text
提交机器                    Kubernetes 控制平面                 集群节点
spark-submit ──创建请求───> API Server ──调度 Driver Pod───> Driver 进程
                                  ▲                              │
                                  │        创建 Executor Pod     │
                                  └──────────────────────────────┘
                                  │
                                  └──调度 Executor Pod─────> Executor 进程
                                                                │
                                         注册、接收任务、报告结果 │
                                      Driver <───────────────────┘
```

需要区分三种动作：Spark 向 API Server **请求创建 Pod**；Kubernetes 调度器为 Pod **选择节点**，节点上的 kubelet 启动容器；Driver 再把 Spark **计算任务**分配给注册成功的 Executor。

## 1. 提交端如何构造请求

实验命令中的关键参数如下：

```bash
--master k8s://https://master:6443
--deploy-mode cluster
--class org.apache.spark.examples.SparkPi
--conf spark.kubernetes.namespace=spark-lab
--conf spark.kubernetes.authenticate.driver.serviceAccountName=spark
--conf spark.kubernetes.container.image=apache/spark:4.3.0
local:///opt/spark/examples/jars/spark-examples_2.13-4.3.0.jar 10
```

`k8s://` 让 Spark 选择 Kubernetes 集群管理器；后面的地址是 Kubernetes API Server，不是 Spark Master 地址。`cluster` 表示 Driver 在集群内运行。提交端解析入口类、应用资源和配置，使用 Kubernetes 客户端构造 Driver Pod 及运行所需的关联资源，再通过 API Server 创建；它不是把命令作为 shell 脚本交给 Kubernetes 执行。Spark 使用 Fabric8 Kubernetes 客户端与 API 通信。

Pod 规格包含镜像、容器启动参数、环境变量、资源请求、标签和 ServiceAccount 等。Spark 的配置和可选的 Pod 模板共同影响最终规格；因此最可靠的结果是查看实际 Pod 的 YAML，而不是把提交命令当成完整 Pod 定义。`local:///` 指容器可访问的路径；本例 JAR 已在镜像中，不需要从 Windows 上传。最后的 `10` 会作为应用参数传入 SparkPi。

提交端通常从 kubeconfig 获取连接和认证信息，并以提交身份访问 API。API Server 认证、授权并经过准入检查后，持久化被接受的资源。请求成功只说明资源已被接受，并不意味着 Driver 已经运行：Pod 可能仍在等待调度、拉取镜像或启动。

## 2. Driver Pod 如何启动

Kubernetes 调度器根据 Pod 的资源请求、节点可分配资源及调度约束等选择节点；该节点的 kubelet 拉取镜像并启动容器。容器中的 Spark 启动流程最终运行用户指定的主类 `org.apache.spark.examples.SparkPi`。用户程序创建 SparkContext 后，Driver 初始化 Spark 调度器及 Kubernetes 后端。

提交端指定的 `spark` ServiceAccount 属于 Driver Pod，在本例中与提交端 kubeconfig 身份是两套凭据。Driver 使用集群内的 ServiceAccount 凭据访问 Kubernetes API，因此即使提交端有创建 Pod 的权限，Driver 仍可能因为自己的 RBAC 权限不足而无法创建 Executor。

## 3. Driver 如何申请 Executor

Driver 中的 Kubernetes 调度后端根据配置确定期望的 Executor 数量。本实验设置 `spark.executor.instances=1`；如果启用了动态资源分配，期望数量还可能随工作负载变化。分配器根据期望数量和已观察到的 Pod 状态，构造 Executor Pod 规格并向 API Server 发起创建请求；它也会通过监听和周期性查询协调实际状态。具体分配策略可由配置改变。

Executor Pod 使用配置的镜像和资源参数，包含启动 Executor 进程及连接 Driver 所需的信息。例如 `spark.executor.memory` 设置 JVM 堆大小，`spark.kubernetes.executor.request.cores` 设置 Kubernetes CPU request，而 `spark.executor.cores` 决定 Spark 可并发运行的任务数，默认每个任务占用一个 CPU 槽。Pod 的实际内存请求还包括 Spark 的内存开销。

API Server 接受请求后，Kubernetes 独立调度每个 Executor Pod，kubelet 再启动容器。Executor Pod 处于 `Running` 并不等于 Executor 已经成功注册：网络或进程启动问题仍可能阻止它连接 Driver。

## 4. Executor 注册和执行任务

Executor 进程启动后，通过 Spark 的 RPC 连接 Driver 并注册，报告自己的资源。Driver 的调度器把应用计算拆分为阶段和任务，并将可运行任务发送给已注册且有空闲资源的 Executor；Executor 执行后向 Driver 报告状态和结果。这些 Spark RPC 通信不同于 Driver 对 Kubernetes API 发出的 Pod 管理请求。

SparkPi 的参数 `10` 指定 10 个分区、约 100 万次采样。本实验只有一个 Executor、一个任务槽，分区任务通常依次执行；Driver 最终汇总结果并打印 `Pi is roughly ...`。Spark 4.3 默认让 Executor 通过 Driver Pod IP 连接 Driver；实际网络配置仍须允许 Executor 与 Driver 通信。

## 5. 监视、退出和排查

默认情况下提交客户端等待并监视应用；它主要负责提交和报告状态，不执行集群内的 Driver 逻辑。Driver 结束时 Spark 通常清理 Executor Pod，已完成的 Driver Pod 可能保留供查看日志；实际清理还受故障和集群配置影响。

```bash
kubectl get pods -n spark-lab -o wide
kubectl get pod <driver-pod-name> -n spark-lab -o yaml
kubectl describe pod <pod-name> -n spark-lab
kubectl logs <driver-pod-name> -n spark-lab
kubectl get events -n spark-lab --sort-by=.lastTimestamp
```

将尖括号及其中内容替换为实际 Pod 名称。排查时沿请求链路定位：没有 Driver Pod 时查看提交端输出和提交身份权限；Driver Pending 时查看事件和调度约束；Driver 已启动但没有 Executor 时查看 Driver 日志、ServiceAccount 权限与配额；Executor 已创建但未注册时，再检查其事件、日志和到 Driver 的网络。更具体的调度例子见 [Driver Pod Pending 排查](../lab/hello-world/ref/spark-driver-pending.md)。

## 参考资料

- [Spark 4.3.0：Running Spark on Kubernetes](https://spark.apache.org/docs/4.3.0/running-on-kubernetes.html)
- [Spark 4.3.0：Core Migration Guide](https://spark.apache.org/docs/4.3.0/core-migration-guide.html)
- [Spark 源码：KubernetesClientApplication](https://github.com/apache/spark/blob/master/resource-managers/kubernetes/core/src/main/scala/org/apache/spark/deploy/k8s/submit/KubernetesClientApplication.scala)
- [Spark 源码：KubernetesClusterSchedulerBackend](https://github.com/apache/spark/blob/master/resource-managers/kubernetes/core/src/main/scala/org/apache/spark/scheduler/cluster/k8s/KubernetesClusterSchedulerBackend.scala)
- [Spark 源码：ExecutorPodsAllocator](https://github.com/apache/spark/blob/master/resource-managers/kubernetes/core/src/main/scala/org/apache/spark/scheduler/cluster/k8s/ExecutorPodsAllocator.scala)
