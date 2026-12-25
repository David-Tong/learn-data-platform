# 用现有 Prometheus 监控 Spark

本实验复用 `prometheus` 命名空间中已有的 `prometheus-server` 和 Grafana，不部署新的 Prometheus。Spark 原生 Kubernetes 模式下没有常驻 Spark Master；每个应用有自己的 Driver 和 Executor。本实验让现有 Prometheus 自动发现 `spark-lab` 中运行的 Driver，通过 Driver 的 Spark UI 抓取 Executor 指标。

```text
Prometheus ──发现 Driver Pod──> Kubernetes API
     │
     └── HTTP 抓取 :4040/metrics/executors/prometheus/ ──> Spark Driver
                                                              │
                                                     Executor 指标
```

这里抓取的是 Driver 汇总并暴露的 Executor 指标，不是直接抓取 Executor Pod，也不包含节点、Pod CPU/内存的全部指标。History Server 保存的是事件日志，两者互补；Prometheus 也不会保存 `Pi is roughly` 或订单汇总等程序输出。

现有服务通过 NodePort 访问：

| 界面 | 地址 | Service |
| --- | --- | --- |
| Prometheus | `http://<节点IP>:31870` | `prometheus-server-ext` |
| Grafana | `http://<节点IP>:30759` | `grafana-ext` |

将 `<节点IP>` 替换为电脑能够访问的 Kubernetes 节点 IP；例如，如果能够访问 `slave3` 的 `192.168.1.157`，则地址分别为 `http://192.168.1.157:31870` 和 `http://192.168.1.157:30759`。这些是 NodePort 地址，`10.105.234.38` 和 `10.96.237.57` 则是集群内部的 Service ClusterIP。节点网络和防火墙需要允许访问相应端口。

## 1. 确认现有 Prometheus 的配置方式

你的集群中看到 `prometheus-server-bccc8ccd4-99tds`；Pod 后缀会变化。`helm list -n prometheus` 显示 Prometheus 的 release 为 `prometheus`，chart 版本为 `27.45.0`，应用版本为 `v3.7.3`；Grafana 是独立的 `grafana` release。先检查 Deployment 使用的 ServiceAccount、配置挂载和 Helm 信息：

```bash
kubectl get deployment prometheus-server -n prometheus -o yaml
kubectl get configmaps -n prometheus
kubectl get services -n prometheus
helm list -n prometheus
helm get values prometheus -n prometheus
helm get values prometheus -n prometheus -a
helm get manifest prometheus -n prometheus
```

在 Deployment 中确认 `spec.template.spec.serviceAccountName`、容器参数 `--config.file`、配置卷和 ConfigMap 名称；不要假定 Pod 名称或配置路径固定。普通 `helm get values` 显示用户提供的 values，`-a` 显示计算后的完整 values。检查其中已有的抓取配置和 chart 来源，保留现有 scrape 配置和其他 values；不要用只有本实验配置的文件覆盖整个 Prometheus 配置或直接重新安装。

本次 `helm get values prometheus -n prometheus` 显示用户 values 包含 `serverFiles.alerting_rules.yml` 下的 Spring Boot 告警规则，未显示 `extraScrapeConfigs`。这些告警需要保留。此前更新 release 使用的命令是：

```bash
helm upgrade prometheus prometheus-community/prometheus --namespace prometheus --reuse-values --version 27.45.0 -f spring-observability/prometheus-slo-rules-values.yaml
```

这确认此前使用 `prometheus-community/prometheus` chart、版本 `27.45.0`，并通过单独的 values 文件配置 Spring Boot 告警。该版本支持 `extraScrapeConfigs`；Spark 配置使用另一个 values 文件和相同的 release，不替换原告警文件。原文件也应保留，供后续维护。

确认 Prometheus 使用的 ServiceAccount 能发现 `spark-lab` 中的 Pod。将 `<service-account>` 替换为实际名称；运行 `--as` 检查的身份还需要有模拟该 ServiceAccount 的权限：

```bash
kubectl auth can-i list pods -n spark-lab \
  --as=system:serviceaccount:prometheus:<service-account>
kubectl auth can-i watch pods -n spark-lab \
  --as=system:serviceaccount:prometheus:<service-account>
```

应均为 `yes`。若模拟被拒绝，请管理员检查；若授权不足，请管理员按现有 Prometheus 的权限管理方式授予 `spark-lab` 中 Pod 的 `get`、`list`、`watch`，无需给 Prometheus 修改或删除 Pod 的权限。

## 2. 在现有配置中增加抓取任务

使用独立文件 [spark-prometheus-values.yaml](spark-prometheus-values.yaml) 更新已有 Helm release。它是 **Helm values 文件**，不是 Kubernetes 资源，不要用 `kubectl apply`。它通过 chart 的 `extraScrapeConfigs` 向 Prometheus 配置追加 Spark 抓取任务；不需要手动合并 `prometheus.yml` 或直接编辑 ConfigMap。原有 Spring Boot 告警 values 文件继续保留。

### 2.1 准备 values 文件

配置文件 [spark-prometheus-values.yaml](spark-prometheus-values.yaml) 的内容如下：

```yaml
extraScrapeConfigs: |
  # This is a scrape_configs entry, not a standalone Prometheus configuration.
  - job_name: spark-executors
    scrape_interval: 5s
    scrape_timeout: 4s
    metrics_path: /metrics/executors/prometheus/
    kubernetes_sd_configs:
      - role: pod
        namespaces:
          names: [spark-lab]
    relabel_configs:
      - source_labels: [__meta_kubernetes_pod_label_spark_role]
        action: keep
        regex: driver
      - source_labels: [__meta_kubernetes_pod_phase]
        action: keep
        regex: Running
      - source_labels: [__meta_kubernetes_pod_container_port_name]
        action: keep
        regex: spark-ui
      - source_labels: [__meta_kubernetes_pod_name]
        target_label: pod
      - source_labels: [__meta_kubernetes_pod_label_spark_app_name]
        target_label: spark_app
      - source_labels: [__meta_kubernetes_pod_label_spark_app_selector]
        target_label: spark_app_id
```

将独立文件放到提交机器的 `~/spark-lab/k8s/monitoring/` 目录，然后确认 Git Bash 能找到它：

```bash
ls -l ~/spark-lab/k8s/monitoring/spark-prometheus-values.yaml
```

预期显示文件信息；如果提示找不到文件，请先检查文件位置。后续命令使用这个路径，不需要切换目录。该配置发现 `spark-lab` 中运行的 Driver，通过名为 `spark-ui` 的端口抓取 Executor 指标。

### 2.2 检查并备份当前配置

备份当前用户 values，并检查 Helm 仓库和 chart：

```bash
helm get values prometheus -n prometheus -o yaml > prometheus-user-values-backup.yaml
helm get values prometheus -n prometheus
helm repo list
helm show chart prometheus-community/prometheus --version 27.45.0
```

确认 `helm get values` 中仍有原来的 `serverFiles.alerting_rules.yml`，且没有其他 `extraScrapeConfigs`。如果已经有该字段，先把已有任务和 Spark 任务合并到同一个字段：Helm 不会自动合并字符串中的任务。`helm show chart` 应显示 chart 名称 `prometheus` 和版本 `27.45.0`。如果仓库别名不是 `prometheus-community`，按实际名称替换。备份可能包含敏感配置，请妥善保存。

### 2.3 预览并更新 release

使用相同的 release、chart 和版本，先预览：

```bash
helm upgrade prometheus prometheus-community/prometheus -n prometheus \
  --version 27.45.0 --reuse-values \
  -f ~/spark-lab/k8s/monitoring/spark-prometheus-values.yaml --dry-run=server
```

`--dry-run=server` 只预览，不会更新 release 或删除现有配置。确认没有报错、没有重复的 `spark-executors` 任务，且原告警规则仍在渲染结果中，再执行下面的实际更新。dry-run 输出是渲染结果，并非自动生成的变更差异，需要与当前配置对照检查。

```bash
helm upgrade prometheus prometheus-community/prometheus -n prometheus \
  --version 27.45.0 --reuse-values \
  -f ~/spark-lab/k8s/monitoring/spark-prometheus-values.yaml
```

实际更新时，`--reuse-values` 复用现有 release 的 values；新文件只设置 `extraScrapeConfigs`，因此当前位于 `serverFiles.alerting_rules.yml` 的 Spring Boot 告警规则应保留。但如果已有 `extraScrapeConfigs`，新文件会**替换整个同名字符串**，不会自动合并其中的任务。实际更新仍会重新渲染并更新 Helm 管理的资源，不能仅凭 `--reuse-values` 保证没有其他变化；应检查预览和更新后的运行配置。dry-run 输出可能包含敏感配置，不要公开分享。

### 2.4 验证更新

```bash
helm get values prometheus -n prometheus
kubectl rollout status deployment/prometheus-server -n prometheus
```

确认 values 同时包含原有 `serverFiles.alerting_rules.yml` 和新增 `extraScrapeConfigs`，rollout 状态为成功。然后在 Prometheus UI 的 **Status → Configuration** 中搜索 `spark-executors`，确认运行中的 Prometheus 已加载配置；也检查原告警规则仍然存在。若配置未加载，检查 Prometheus 和配置重载容器的日志。接下来按第 3、4 节启动任务并验证抓取。

### 2.5 抓取原理：Prometheus 如何找到 Pod

配置文件中的 `kubernetes_sd_configs` 启用 Kubernetes 服务发现，`role: pod` 表示发现 Pod，`namespaces: [spark-lab]` 将发现范围限定在 `spark-lab`。Prometheus 使用自己的 ServiceAccount 凭据访问 Kubernetes API，列出并监听该命名空间的 Pod；因此它需要相应的 Pod 读取权限。

```text
Kubernetes API ──Pod 信息和变更──> Prometheus
                                   │ 按配置筛选 Driver 和 spark-ui 端口
                                   ▼
                        Driver Pod IP:4040
                        /metrics/executors/prometheus/
```

发现并不等于抓取所有 Pod。Prometheus 根据配置中的 `relabel_configs` 筛选：只保留带 `spark-role=driver` 标签、处于 `Running` 状态，且容器端口名为 `spark-ui` 的目标。它使用发现到的 Pod IP 和端口访问 Driver 的 `/metrics/executors/prometheus/`。这个接口提供 Driver 收集的 Executor 指标；Prometheus **抓取的是 Driver Pod，不是节点，也不是直接抓取 Executor Pod**。节点的 `node_load1` 则来自 node-exporter。

新 Driver 创建后，Kubernetes API 的 Pod 信息变化会使 Prometheus 更新目标；Driver 结束或被删除后，不再符合筛选条件，目标会消失。发现和抓取有时间间隔，短任务可能结束得太快而没有被抓取。配置还将 Pod 名称、Spark 应用名和应用 ID 保留为标签，便于区分不同运行。

## 3. 启动 Spark 应用

Spark 4.3 的 `spark.ui.prometheus.enabled` 默认开启 Executor 指标接口。[SparkPi](../hello-world/submit-spark-on-kubernetes.md)、[订单统计](../business-examples/daily-sales/README.md)和 [Driver Pending 排查](../hello-world/ref/spark-driver-pending.md)的提交命令已显式包含以下参数：

```bash
  --conf spark.ui.enabled=true \
  --conf spark.ui.prometheus.enabled=true \
```

这些行是 `spark-submit` 的参数，不能单独执行。提交前确认已有实验需要的 `spark-event-logs` PVC（参见 [History Server 指南](../history-server/README.md)）和其他依赖。Driver 结束后端点随之消失；短任务可能在下一次发现或抓取之前结束，5 秒间隔也不保证捕获。若要稳定观察，用持续时间更长的真实实验任务；不要仅凭短任务结束后看不到 Target 就判断配置错误。

## 4. 检查 Target 和指标

### 4.1 在 Prometheus 检查抓取状态

打开 `http://<节点IP>:31870`。任务运行期间，在 **Status → Targets** 中搜索 `spark-executors`：

- 有 Target 且为 `UP`：Prometheus 能访问该 Driver 的指标端点；这不保证每项指标都有非零值。
- 有 Target 但为 `DOWN`：查看页面错误，检查 Driver 是否仍运行、端口、网络策略及端点 HTTP 响应。
- 没有 Target：检查配置是否加载、Pod 发现权限、Driver 的标签和端口名，以及任务是否已经结束。

在 Prometheus 的查询界面执行：

```promql
up{job="spark-executors"}
```

运行时 `1` 表示抓取成功，`0` 表示当前目标抓取失败；目标消失后查询可能不再返回该序列。点击 Target 的 endpoint 可以检查实际输出的指标名称，再根据输出在 Prometheus 或已有 Grafana 中查询；指标名称和可用性随 Spark 版本及应用状态变化。

如果查询返回 `Empty query result`，或者 Prometheus 与 Grafana 的结果不同，按 [Spark 指标查询为空排查](ref/spark-executors-empty.md)检查运行状态、查询时间和数据源。

例如，只查看应用名为 `daily-sales` 的抓取状态：

```promql
up{job="spark-executors", spark_app="daily-sales"}
```

### 4.2 在 Prometheus 查看节点负载

你现有环境中有 node-exporter Pod；如果 Prometheus 已经成功抓取它们，可以在 Prometheus 查询界面输入：

```promql
node_load1
```

每条序列表示一个节点过去 1 分钟的平均负载。`instance` 标签通常包含节点地址和端口；用 `kubectl get nodes -o wide` 对照节点 IP。也可查看 5 分钟和 15 分钟平均值：`node_load5`、`node_load15`。这些是**整个节点**的负载，不是 Spark 专属指标，也不是 CPU 使用率；解读时需要结合节点 CPU 核数和其他工作负载。

例如，确认 `slave3` 的 node-exporter 标签确实为 `instance="192.168.1.157:9100"` 后，可以只查该节点：

```promql
node_load1{instance="192.168.1.157:9100"}
```

标签和端口以 `node_load1` 的实际查询结果为准。如果没有数据，先在 Targets 中检查 node-exporter 是否被抓取。

如需查看整个节点最近 5 分钟的 CPU 非空闲比例，可以查询：

```promql
100 * (1 - avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[5m])))
```

结果为百分比；它与负载平均值含义不同，也不能直接归因于 Spark。

### 4.3 在 Grafana 查看相同指标

打开 `http://<节点IP>:30759`，选择左侧 **Explore**，在数据源选择当前 Prometheus，输入上面的 PromQL 并点击 **Run query**。例如输入 `node_load1`，选择最近 1 小时，即可按节点查看负载曲线；输入 `up{job="spark-executors"}` 可查看 Spark 抓取状态。图例中的 `instance`、`pod` 和 `spark_app` 标签可帮助辨认节点和应用。

如需保存曲线，可以创建 Dashboard 面板、选择同一个 Prometheus 数据源并填入相同的查询。如果 Grafana 没有数据，先确认所选数据源连接的是本实验使用的 Prometheus，并用相同时间范围在 Prometheus 中执行相同查询。Grafana 中的值来自数据源，不会自动产生 Spark 或 node-exporter 指标。

**为什么 Grafana 有数据，Prometheus Table 却为空？** 如果 Grafana 使用的是同一个 Prometheus 数据源，它显示的数据也是 Prometheus 保存的样本。Grafana 通常按所选时间范围画历史曲线，而 Prometheus Table 通常查询某个评估时刻：Driver 结束、目标被移除后，当前时刻可能没有序列，但之前采集的样本仍可在保留期内画出来。

例如，任务在 10:00 结束，Grafana 的“最近 1 小时”可能仍显示它结束前的 `up` 曲线；此时 Prometheus Table 的当前查询则可能为空。要确认原因，请在 Grafana 查看数据源、时间范围和曲线的 `pod`、`spark_app_id` 标签，再在 Prometheus Graph 使用相同查询和时间范围对照，或将 Table 的评估时间设置到曲线有样本的时刻。若两边使用不同 Prometheus 数据源，结果也可能不同。`up=1` 仅表示该时刻抓取成功，不表示应用计算成功。

应用结束后，已采集样本可在 Prometheus 的保留期内按时间范围查询，具体保留时间取决于现有 Prometheus 的配置。`up` 不能作为应用成功或失败的判据；最终结果请看 Driver 日志和 History Server。

## 5. 清理

如不再监控 Spark，从现有 Prometheus 配置中移除 `spark-executors` 抓取任务并按既有流程重载；不删除现有 Prometheus、Grafana 或其存储。权限如果是专为本实验添加的，由管理员确认没有其他用途后再移除。

参考：[Spark 4.3 监控文档](https://spark.apache.org/docs/4.3.0/monitoring.html)、[Prometheus Kubernetes 服务发现配置](https://prometheus.io/docs/prometheus/latest/configuration/configuration/#kubernetes_sd_config)。
