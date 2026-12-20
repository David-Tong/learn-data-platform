# 排查 Spark 指标查询为空

在 Prometheus 查询：

```promql
up{job="spark-executors"}
```

如果显示 `Empty query result`，表示查询时没有匹配的 `up` 序列；不能仅凭这一结果判断是哪一环出了问题。按下面顺序检查。

## 1. 确认 Driver 正在运行

```bash
kubectl get pods -n spark-lab -l spark-role=driver
```

Prometheus 配置只发现状态为 `Running` 的 Driver。如果任务已经结束，Driver 的指标端点不再可用，目标也会被移除。重新提交 [SparkPi](../../hello-world/submit-spark-on-kubernetes.md) 或[订单统计](../../business-examples/daily-sales/README.md)，在 Driver 运行期间检查。短任务可能在服务发现或下一次抓取之前结束；即使配置正确，也不保证采集到样本。

## 2. 确认 Prometheus 加载了配置

在 Prometheus UI 打开 **Status → Configuration**，搜索 `spark-executors`。也可检查 Helm 保存的 values：

```bash
helm get values prometheus -n prometheus
```

Helm values 中有配置不代表 Prometheus 已经成功加载。如果运行中的配置没有该任务，检查 Helm 更新、Prometheus 和配置重载容器日志。配置步骤见[监控指南](../README.md)。

## 3. 检查 Targets 和服务发现

Driver 运行时，在 Prometheus UI 的 **Status → Targets** 中搜索 `spark-executors`：

- **UP**：目标抓取成功；再次执行查询，确认查询时间范围和数据源。
- **DOWN**：查看 Target 的错误信息；检查 Driver UI 是否开启、端口、网络策略和端点响应。
- **没有目标**：检查 Driver 是否仍在运行、发现权限以及 Pod 标签和端口名。

Prometheus 配置筛选 `spark-role=driver` 和容器端口名 `spark-ui`。用实际 Driver 名称查看：

```bash
kubectl describe pod -n spark-lab <driver-pod-name>
```

将占位符替换为实际名称，不输入尖括号。检查标签、状态和容器端口；自定义 Pod 模板可能改变这些值。Prometheus Pod 还需要能通过集群网络连接 Driver 的 UI 端口。

## 4. 检查 Prometheus 的 Pod 发现权限

查看 Prometheus Deployment 使用的 ServiceAccount：

```bash
kubectl get deployment prometheus-server -n prometheus \
  -o jsonpath='{.spec.template.spec.serviceAccountName}'
echo
```

将输出的名称替换到以下命令中：

```bash
kubectl auth can-i list pods -n spark-lab \
  --as=system:serviceaccount:prometheus:<service-account>
kubectl auth can-i watch pods -n spark-lab \
  --as=system:serviceaccount:prometheus:<service-account>
```

两项应为 `yes`。执行者需要有权模拟该 ServiceAccount；如果模拟被拒绝，请管理员检查，不能把模拟失败直接当作目标身份没有权限。若发现权限不足，请管理员按现有 Prometheus 的权限管理方式授予所需的 Pod 读取权限。

## 5. 检查指标接口

确认提交应用时没有禁用 `spark.ui.enabled` 和 `spark.ui.prometheus.enabled`。Spark 4.3 默认开启 Executor Prometheus 接口，它位于 Driver UI 的 `/metrics/executors/prometheus/`。抓取需要 Driver 正在运行，并且 Prometheus 能访问该接口；任务结束后 History Server 的事件日志不会继续提供这个实时抓取端点。

## 6. Prometheus 为空，但 Grafana 有结果

相同 PromQL 在 Prometheus 显示空结果、Grafana 显示多条序列，可能是查询时间或数据源不同：Prometheus 的即时查询查看选定时刻，而 Grafana 的时间范围查询可能展示之前采集的历史序列。Driver 结束并从服务发现中移除后，即时查询可能不再返回目标，但保留期内的历史样本仍可在图表中看到。

1. 在 Grafana 检查面板选择的 Prometheus 数据源和右上角时间范围。尝试将查询类型切换为 **Instant**，或将时间范围缩小到最近 5 分钟。
2. 查看每条序列的 `pod`、`spark_app` 和 `spark_app_id` 标签；不同 Driver 或应用可能产生不同序列。
3. 在 Prometheus UI 使用相同查询和时间范围查看图表，并确认 Grafana 的数据源连接的是同一个 Prometheus。
4. 使用 `kubectl get pods -n spark-lab -l spark-role=driver` 确认当前是否仍有运行中的 Driver。

对比同一数据源、同一时间点或时间范围后再判断；仅凭 Grafana 显示两条曲线不能确定具体原因。`up` 表示抓取状态，`1` 为成功、`0` 为失败；它不是 Executor 数量，也不表示应用计算成功。指标名称以实际端点输出为准。

## 7. Prometheus 的 Table 为空，但 Graph 有曲线

对于同一条 `up{job="spark-executors"}` 查询，Prometheus 的 Table 通常展示**所选评估时刻**的即时结果；Graph 则展示所选时间范围内的样本。因此，Driver 结束、目标被移除后，当前时刻的 Table 可以为空，而 Graph 仍显示之前采集到的曲线。这是可能的解释，还需结合实际时间和标签确认。

1. 查看当前是否有运行中的 Driver：

   ```bash
   kubectl get pods -n spark-lab -l spark-role=driver
   ```

2. 在 Graph 中检查曲线的时间范围和最后一个样本时间，并查看 `pod`、`spark_app`、`spark_app_id` 标签，确认它对应哪次应用。
3. 将 Table 的评估时间设置为曲线上有样本的过去时刻，再执行相同查询；与 Graph 对照时要使用相同数据源和时刻。
4. 如需观察当前状态，重新提交任务，在 Driver 处于 `Running` 期间刷新 Table，并在 Targets 页面检查目标是否为 `UP`。短任务仍可能在发现或抓取前结束。

Graph 有历史曲线说明在该时间范围内有匹配的历史样本；检查曲线的值才能判断对应时刻抓取是否成功。样本会按现有 Prometheus 的保留策略过期。
