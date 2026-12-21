# Spark 应用清理时出现 RBAC 403

## 现象与结论

一次 `daily-sales` 应用退出时，Driver 日志中出现：

```text
Failure executing: DELETE .../namespaces/spark-lab/services?labelSelector=...
services is forbidden: User "system:serviceaccount:spark-lab:spark"
cannot deletecollection resource "services" ... in the namespace "spark-lab"
```

这条日志明确表明：Driver 使用的 `spark` ServiceAccount 没有在 `spark-lab` 中**按标签批量删除 Service** 的权限，因此这次 Service 清理请求被拒绝。应用计算可以正常结束，即使退出阶段有这条错误；仍应分别检查 Driver 退出码和业务结果。

之后又观察到 `cannot deletecollection resource "configmaps"`：这是另一次针对 **ConfigMap** 的集合删除被拒绝，Service 的权限不会自动覆盖 ConfigMap。该日志明确表明所需的 `deletecollection configmaps` 权限也缺失；同样不能单凭它判断 Executor Pod 的清理原因。

**不能仅凭这条日志断定 Executor Pod 无法清理的原因。** 这里被拒绝的资源是 `services`，不是 `pods`。Service 清理失败可能留下 Service；Pod 清理是否也被拒绝，需要查看是否有针对 `pods` 的 403、Pod 的 owner reference 和其他清理日志。两种清理都发生在应用退出阶段，但这条记录本身没有证明 Service 403 导致 Pod 保留。

后续另一次运行（应用 ID `spark-a965909672824f2091b5a1d521bbd8d5`）的日志显示 `cannot deletecollection resource "pods"`，请求筛选条件包含 `spark-role=executor`。这条新的错误**确实证明该次 Executor Pod 集合删除请求被拒绝**，可能导致相关 Pod 残留；是否有残留仍需查看实际 Pod 列表。它不能证明之前每次 Pod 保留都是同一原因。

另一次运行的 Driver 日志显示 `cannot deletecollection resource "persistentvolumeclaims"`，请求以 `spark-app-selector=spark-536cb32f3c2c43cc88625d7c5355eb4d` 筛选 PVC。这证明该次 PVC 集合删除请求被拒绝；不能仅凭 403 判断实际有多少 PVC 匹配。PVC 可能存放持久数据，先检查匹配的资源及其用途，再决定是否授权或清理：

```bash
kubectl get pvc -n spark-lab \
  -l spark-app-selector=spark-536cb32f3c2c43cc88625d7c5355eb4d
kubectl get pvc spark-event-logs -n spark-lab --show-labels
kubectl auth can-i deletecollection persistentvolumeclaims -n spark-lab \
  --as=system:serviceaccount:spark-lab:spark
```

应用 ID 每次运行都会变化。如果没有匹配项，说明查询时没有该标签的 PVC；403 本身仍然发生过。共享的 `spark-event-logs` PVC 用于 History Server，不应作为临时应用 PVC 删除。

如果集群管理员确认 Spark 需要批量清理应用 PVC，可以考虑为 Role 单独增加以下规则，再验证授权并通过新任务检查日志：

```yaml
- apiGroups: [""]
  resources: ["persistentvolumeclaims"]
  verbs: ["deletecollection"]
```

此授权覆盖整个 `spark-lab` 命名空间内的 PVC；RBAC 不会把它限制到请求中的标签，PVC 删除后的数据保留还取决于 PV 的回收策略。当前仓库的 Role **未加入**此权限。不要为了消除日志而直接批量删除 PVC，先核实存储用途和回收策略。

## 为什么有 `delete` 仍然被拒绝

当前实验的 [spark-rbac.yaml](../../provision/spark-rbac.yaml) 给 `services` 配置了 `delete`，用于删除单个指定资源。日志中的请求带有 `labelSelector`，是 Kubernetes 的集合删除操作，需要单独的 `deletecollection` 权限；`delete` 不自动包含它。

检查 Driver 身份的授权：

```bash
kubectl auth can-i delete services -n spark-lab \
  --as=system:serviceaccount:spark-lab:spark
kubectl auth can-i deletecollection services -n spark-lab \
  --as=system:serviceaccount:spark-lab:spark
kubectl auth can-i deletecollection configmaps -n spark-lab \
  --as=system:serviceaccount:spark-lab:spark
kubectl auth can-i deletecollection pods -n spark-lab \
  --as=system:serviceaccount:spark-lab:spark
```

这些命令要求当前操作身份有权模拟该 ServiceAccount；如果模拟被拒绝，请管理员检查，不要把模拟失败当成目标身份的权限结果。

本次实际检查结果为：

```text
$ kubectl auth can-i delete services -n spark-lab \
  --as=system:serviceaccount:spark-lab:spark
yes

$ kubectl auth can-i deletecollection services -n spark-lab \
  --as=system:serviceaccount:spark-lab:spark
no
```

这与 Driver 日志中的 Service 批量删除 403 一致，确认当前授权缺少 `deletecollection services`。它仍不能单独证明 Executor Pod 未被清理的原因。

后续针对 ConfigMap 的实际检查结果也为 `no`：

```text
$ kubectl auth can-i deletecollection configmaps -n spark-lab \
  --as=system:serviceaccount:spark-lab:spark
no
```

这与 ConfigMap 批量删除 403 一致，表明检查时集群中的 `spark` ServiceAccount 尚无该权限；仅更新仓库文件不会改变集群授权。按下节应用更新后的 Role 并再次检查，确认结果变为 `yes`。

## 修复 Pod、Service 和 ConfigMap 清理权限

仓库中的 [spark-rbac.yaml](../../provision/spark-rbac.yaml) 已在保留原有规则的同时，增加以下**单独规则**，对 Pod、Service 和 ConfigMap 授予集合删除权限：

```yaml
- apiGroups: [""]
  resources: ["pods", "services", "configmaps"]
  verbs: ["deletecollection"]
```

由有权限的管理员在 `spark-rbac.yaml` 所在目录应用配置，再检查三项授权：

```bash
kubectl apply -f spark-rbac.yaml
kubectl auth can-i deletecollection services -n spark-lab \
  --as=system:serviceaccount:spark-lab:spark
kubectl auth can-i deletecollection configmaps -n spark-lab \
  --as=system:serviceaccount:spark-lab:spark
kubectl auth can-i deletecollection pods -n spark-lab \
  --as=system:serviceaccount:spark-lab:spark
```

三项检查应输出 `yes`。这些权限允许在整个 `spark-lab` 命名空间内批量删除 Pod、Service 和 ConfigMap，并不限制为本次应用的资源；应用前请确认该权限范围符合实验环境要求。

权限修改后，用新的应用验证 Driver 日志；它不会自动重试过去失败的清理请求。应用文件会更新同名 Role，因此请先确认文件包含集群中需要保留的其他规则。

## 检查残留资源

下面的应用 ID 是本次 `daily-sales` 运行的示例，每次提交都会变化。先查看匹配的资源并确认归属：

```bash
kubectl get services,pods -n spark-lab \
  -l spark-app-selector=spark-4fb80755b10f4b3fa475676e504834d8
kubectl logs -n spark-lab daily-sales-8fc40fa2912f1a2e-driver
```

查看 Driver 日志中是否还有 `pods is forbidden`、`cannot delete` 或其他异常；对于残留 Executor，可使用 `kubectl describe pod -n spark-lab <executor-pod-name>` 检查事件和 owner reference。将占位符替换为实际名称。

确认应用已经结束、且资源确实属于本次运行后，可按名称分别删除残留的 Service 和 Executor Pod：

```bash
kubectl delete service -n spark-lab <service-name>
kubectl delete pod -n spark-lab <executor-pod-name>
```

不要删除 `spark-history-server` Service 或其他应用的资源；删除 Pod 前先保存需要的容器日志。事件日志 PVC 不在此清理范围内。
