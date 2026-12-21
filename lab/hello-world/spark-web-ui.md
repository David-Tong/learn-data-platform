# 查看 Spark 图形界面

Driver 的 Spark UI 查看一个正在运行的应用；History Server 从事件日志重建界面，集中列出写入该日志目录的应用及其运行记录。一个应用可以包含多个 Spark Job，应用列表和应用内的 Jobs 列表不是同一层级。

## 1. 查看运行中的应用

Driver 运行时，在提交机器的 Git Bash 找到 Pod 并建立端口转发：

**即使电脑无法直接访问 Pod IP，也可以使用 `kubectl port-forward`：它通过 Kubernetes API 转发，电脑无需直接连接 Pod IP。** 提交机器需要能访问 Kubernetes API，并有相应的端口转发权限。

```bash
kubectl get pods -n spark-lab
kubectl port-forward -n spark-lab pod/<driver-pod-name> 4040:4040
```

将 `<driver-pod-name>` 替换为实际名称，不输入尖括号。保持命令运行，在浏览器打开 `http://localhost:4040`，查看 Jobs、Stages、Executors。按 `Ctrl+C` 停止转发。若本机 4040 已占用，可用 `4041:4040` 并访问 `http://localhost:4041`。

SparkPi 可能在转发完成前结束；Driver 退出后实时界面不再可用。要查看完成后的记录，需要提前配置下面的 History Server。

如果对已结束的 Driver Pod 执行端口转发，会看到类似错误：

```text
error: unable to forward port because pod is not running. Current status=Succeeded
```

`Succeeded` 表示 Pod 已结束，Driver 进程及其实时 UI 已停止，不能再向它转发端口。只要 Pod 和日志仍保留，仍可用 `kubectl logs -n spark-lab <driver-pod-name>` 查看计算结果；将占位符替换为实际名称。如果该次运行事先启用了事件日志，也可以通过下文的 History Server 查看运行记录；未记录事件日志的旧运行无法事后恢复。若需要实时 UI，请重新提交，并在新的 Driver Pod 处于 `Running` 时连接。

## 2. 配置 History Server

以下示例使用共享的 Kubernetes PersistentVolumeClaim（PVC）。存储需要支持 **ReadWriteMany**，能被不同节点上的多个 Driver 同时写入并供 History Server 读取，且挂载目录对 Spark 容器用户可写。普通本地盘或不支持多节点共享的卷不能直接满足此要求。

本实验使用集群已有的 `nfs-client` StorageClass。[spark-event-logs-pvc.yaml](spark-event-logs-pvc.yaml) 的内容如下：

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: spark-event-logs
  namespace: spark-lab
spec:
  accessModes:
    - ReadWriteMany
  storageClassName: nfs-client
  resources:
    requests:
      storage: 1Gi
```

应用配置：

```bash
kubectl apply -f spark-event-logs-pvc.yaml
```

检查 PVC 状态；应显示 `Bound`：

```bash
kubectl get pvc spark-event-logs -n spark-lab
```

如果一直处于 `Pending`，使用 `kubectl describe pvc spark-event-logs -n spark-lab` 查看事件，并确认 `nfs-client` 支持所需的访问模式。PVC 绑定成功并不保证 Spark 容器对挂载目录有写权限；目录权限还需按集群的 NFS 配置确认。如果使用其他集群，请将 `storageClassName` 改为支持共享访问的实际 StorageClass。

[spark-history-server.yaml](spark-history-server.yaml) 的内容如下。History Server 和 Driver 将同一个 PVC 挂载到同一路径：

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: spark-history-server
  namespace: spark-lab
spec:
  replicas: 1
  selector:
    matchLabels:
      app: spark-history-server
  template:
    metadata:
      labels:
        app: spark-history-server
    spec:
      containers:
        - name: history-server
          image: apache/spark:4.3.0
          command: ["/opt/spark/bin/spark-class"]
          args: ["org.apache.spark.deploy.history.HistoryServer"]
          env:
            - name: JAVA_TOOL_OPTIONS
              value: "-Dspark.history.fs.logDirectory=file:///opt/spark-events"
          ports:
            - containerPort: 18080
          volumeMounts:
            - name: event-logs
              mountPath: /opt/spark-events
      volumes:
        - name: event-logs
          persistentVolumeClaim:
            claimName: spark-event-logs
```

通过 [spark-history-server-service.yaml](spark-history-server-service.yaml) 创建 NodePort Service：

```yaml
apiVersion: v1
kind: Service
metadata:
  name: spark-history-server
  namespace: spark-lab
spec:
  type: NodePort
  selector:
    app: spark-history-server
  ports:
    - name: web
      port: 18080
      targetPort: 18080
      nodePort: 30080
```

应用配置并检查：

```bash
kubectl apply -f spark-history-server.yaml
kubectl apply -f spark-history-server-service.yaml
kubectl rollout status deployment/spark-history-server -n spark-lab
kubectl logs -n spark-lab deployment/spark-history-server
kubectl get service spark-history-server -n spark-lab
kubectl get nodes -o wide
```

在浏览器打开 `http://<节点IP>:30080`，将 `<节点IP>` 替换为提交机器能够访问的 Kubernetes 节点 IP。确保节点网络和防火墙允许访问 30080；若端口已被占用或不在集群允许的 NodePort 范围内，修改 Service 文件中的 `nodePort`。初次启动时列表为空是正常的。界面列出同一日志目录中的已完成和未完成应用；事件写入和 History Server 扫描可能存在延迟。如果应用没有显示，参照 [History Server 没有显示应用排查](ref/spark-web-ui.md)。若 Deployment 无法启动，查看 Pod 事件、PVC 挂载和目录权限。此 Service 会在节点网络上暴露界面，请按集群环境限制访问。

## 3. 提交应用时开启事件日志

现有的 [SparkPi](submit-spark-on-kubernetes.md) 和[订单统计](../business-examples/daily-sales/README.md)提交命令已包含以下配置。其他应用也可以在提交命令的应用资源路径之前加入：

```bash
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir=file:///opt/spark-events \
  --conf spark.kubernetes.driver.volumes.persistentVolumeClaim.eventlogs.options.claimName=spark-event-logs \
  --conf spark.kubernetes.driver.volumes.persistentVolumeClaim.eventlogs.mount.path=/opt/spark-events \
  --conf spark.kubernetes.driver.volumes.persistentVolumeClaim.eventlogs.mount.readOnly=false \
```

这些行是 `spark-submit` 命令的参数，不要单独执行。Driver 必须能向该目录写入，History Server 必须能读取同一份底层数据；两个容器的 `file:///` 路径只有通过共享 PVC 才指向同一份数据。提交后，在 History Server 应用列表中选择 `spark-pi` 或 `daily-sales`，即可查看应用内的 Jobs、Stages 和 Executors。其他 Spark 应用也需要在提交前配置相同的事件日志目录和卷；没有启用事件日志的旧任务不会自动出现。事件日志与 `kubectl logs` 的容器日志不是同一种数据。

## 4. 清理

如不再需要 History Server，可以删除 Service 和 Deployment：

```bash
kubectl delete service -n spark-lab spark-history-server
kubectl delete deployment -n spark-lab spark-history-server
```

Deployment 删除后 PVC 和事件日志仍保留。PVC 可能被其他任务共享；只有确认不再需要其中所有数据并了解存储回收策略后，才考虑删除 PVC。

参考：[Spark 4.3 Kubernetes 文档](https://spark.apache.org/docs/4.3.0/running-on-kubernetes.html)和 [Spark 4.3 监控文档](https://spark.apache.org/docs/4.3.0/monitoring.html)。
