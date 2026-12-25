# Spark History Server

History Server 从事件日志重建 Spark UI，集中列出写入该日志目录的应用及其运行记录。一个应用可以包含多个 Spark Job，应用列表和应用内的 Jobs 列表不是同一层级。若要查看正在运行的单个应用，请使用 Driver 的实时 UI。

## 1. 准备共享事件日志存储

以下示例使用共享的 Kubernetes PersistentVolumeClaim（PVC）。存储需要支持 **ReadWriteMany**，能被不同节点上的多个 Driver 同时写入并供 History Server 读取，且挂载目录对 Spark 容器用户可写。普通本地盘或不支持多节点共享的卷不能直接满足此要求。

本实验使用集群已有的 `nfs-client` StorageClass。PVC、History Server Deployment 和 NodePort Service 的完整配置都在同一个多文档 YAML 文件中：[history-server.yaml](history-server.yaml)。如果使用其他集群，请将其中的 `storageClassName` 改为支持共享访问的实际 StorageClass。

```bash
kubectl apply -f history-server.yaml
kubectl get pvc spark-event-logs -n spark-lab
```

如果 PVC 一直处于 `Pending`，使用 `kubectl describe pvc spark-event-logs -n spark-lab` 查看事件，并确认 `nfs-client` 支持所需的访问模式。PVC 绑定成功并不保证 Spark 容器对挂载目录有写权限；目录权限还需按集群的 NFS 配置确认。History Server 和 Driver 将同一个 PVC 挂载到 `/opt/spark-events`。

等待 Deployment 启动并检查 Service：

```bash
kubectl rollout status deployment/spark-history-server -n spark-lab
kubectl logs -n spark-lab deployment/spark-history-server
kubectl get service spark-history-server -n spark-lab
kubectl get nodes -o wide
```

在浏览器打开 `http://<节点IP>:30080`，将 `<节点IP>` 替换为提交机器能够访问的 Kubernetes 节点 IP。确保节点网络和防火墙允许访问 30080；若端口已被占用或不在集群允许的 NodePort 范围内，修改 Service 文件中的 `nodePort`。初次启动时列表为空是正常的。界面列出同一日志目录中的已完成和未完成应用；事件写入和 History Server 扫描可能存在延迟。如果应用没有显示，参照 [History Server 没有显示应用排查](ref/spark-web-ui.md)。若 Deployment 无法启动，查看 Pod 事件、PVC 挂载和目录权限。此 Service 会在节点网络上暴露界面，请按集群环境限制访问。

## 2. 提交应用时开启事件日志

现有的 [SparkPi](../hello-world/submit-spark-on-kubernetes.md) 和[订单统计](../business-examples/daily-sales/README.md)提交命令已包含以下配置。其他应用也可以在提交命令的应用资源路径之前加入：

```bash
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir=file:///opt/spark-events \
  --conf spark.kubernetes.driver.volumes.persistentVolumeClaim.eventlogs.options.claimName=spark-event-logs \
  --conf spark.kubernetes.driver.volumes.persistentVolumeClaim.eventlogs.mount.path=/opt/spark-events \
  --conf spark.kubernetes.driver.volumes.persistentVolumeClaim.eventlogs.mount.readOnly=false \
```

这些行是 `spark-submit` 命令的参数，不要单独执行。Driver 必须能向该目录写入，History Server 必须能读取同一份底层数据；两个容器的 `file:///` 路径只有通过共享 PVC 才指向同一份数据。提交后，在 History Server 应用列表中选择 `spark-pi` 或 `daily-sales`，即可查看应用内的 Jobs、Stages 和 Executors。其他 Spark 应用也需要在提交前配置相同的事件日志目录和卷；没有启用事件日志的旧任务不会自动出现。事件日志与 `kubectl logs` 的容器日志不是同一种数据。

## 3. 清理

清理分为应用 Pod、History Server 组件和事件日志数据，彼此独立：

- SparkPi 或业务应用结束后，按对应实验的清理步骤删除该应用的 Driver/Executor Pod。删除 Pod 会丢失仍保存在容器里的 `kubectl logs`，但**不会删除 PVC 中的事件日志**。
- 暂时不需要 Web UI、但想保留历史记录时，只删除 Service 和 Deployment；保留 PVC 和其中的事件日志：

```bash
kubectl delete service/spark-history-server deployment/spark-history-server -n spark-lab
```

- 要彻底清除事件日志，先确认没有 Driver 正在写入，也没有其他 History Server 或任务共用这个 PVC。查看 PVC 绑定的 PV 和回收策略：

```bash
kubectl get pvc spark-event-logs -n spark-lab -o wide
kubectl describe pvc spark-event-logs -n spark-lab
kubectl get pv <pv-name> -o yaml
```

将 `<pv-name>` 替换为 PVC 所绑定的实际 PV。确认不需要 PVC 内**任何**应用的历史记录，并了解 PV 的 `persistentVolumeReclaimPolicy` 及底层存储行为后，才删除 PVC：

```bash
kubectl delete pvc spark-event-logs -n spark-lab
```

删除 PVC 可能导致底层事件日志被删除，也可能留下需要单独处理的 PV/存储目录；具体取决于回收策略和存储供应器。不要仅凭 PVC 删除成功就认定底层数据已清除。若 PVC 仍被 Driver/History Server 使用，删除可能失败或中断实验。需要保留 PVC 但清掉部分历史时，应先停止所有写入者，确认共享范围，并通过实际存储后端按应用逐个删除已核对的事件日志；不要对共享目录使用不加区分的清空命令。

参考：[Spark 4.3 Kubernetes 文档](https://spark.apache.org/docs/4.3.0/running-on-kubernetes.html)和 [Spark 4.3 监控文档](https://spark.apache.org/docs/4.3.0/monitoring.html)。
