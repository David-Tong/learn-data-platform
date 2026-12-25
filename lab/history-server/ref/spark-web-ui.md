# Spark History Server 没有显示应用

## 现象

History Server 可以通过 `http://192.168.1.235:30080/` 打开，页面显示事件日志目录为 `file:///opt/spark-events`，但已完成应用列表显示 `No completed applications found!`。

本次 `spark-pi` 提交命令已包含 `spark.eventLog.enabled=true`、事件日志路径和 PVC 挂载配置。提交端输出显示 Driver `spark-pi-f8600ea290e4e4a5-driver` 先进入 `Running`，随后容器以 `exit code: 1`、`termination reason: Error` 退出，Pod 最终为 `Failed`。因此这次应用**没有正常完成**。

进一步查看 `kubectl describe pod`，发现 `eventlogs` 的挂载位置是 `C:/Program Files/Git/opt/spark-events`，而期望的容器路径是 `/opt/spark-events`。这是 Git Bash 启动 Windows 程序时自动改写参数路径造成的：PVC 没有挂载到 Spark 配置的事件日志目录。这是明确的配置错误，但具体退出异常仍需查看 Driver 日志确认。

在 Git Bash 中重新提交时，在 `spark-submit.cmd` 前加 `MSYS_NO_PATHCONV=1`，使该次命令的参数不被自动转换；[SparkPi 提交命令](../../hello-world/submit-spark-on-kubernetes.md)已包含此设置。旧 Pod 的规格不会自动更新，需要重新提交。检查新 Driver 的 `kubectl describe pod`，确认 `Mounts` 中显示 `/opt/spark-events from eventlogs (rw)`；再查看 Driver 日志和最终状态。若正确挂载后仍失败，继续检查下面的日志和目录权限。

页面上的“没有已完成应用”也不代表 History Server 一定故障：应用可能失败、尚未完成，事件日志可能尚未写入或被扫描。页面的 `Last updated` 接近 Driver 退出时间，也不能单凭这一点排除扫描延迟。先点击 **Show incomplete applications**，等待一会儿再刷新；是否出现仍取决于应用是否成功写出可读取的事件日志。

## 1. 查看这次 Driver 的错误

Driver Pod 尚未被删除时，在 Git Bash 执行：

```bash
kubectl logs -n spark-lab spark-pi-f8600ea290e4e4a5-driver
kubectl describe pod -n spark-lab spark-pi-f8600ea290e4e4a5-driver
```

重点查看日志中的 `ERROR`、异常堆栈及其 `Caused by`；`describe` 的 Events 可帮助检查挂载和调度问题。这是本次运行的 Pod 名称，重新提交后请替换成新名称。`kubectl logs` 显示的是 Driver 容器日志，和提交端的状态输出不是同一份日志。不要在保存需要的日志前删除该 Pod。

## 2. 检查 History Server 和共享存储

```bash
kubectl get pvc spark-event-logs -n spark-lab
kubectl get pods -n spark-lab -o wide
kubectl logs -n spark-lab deployment/spark-history-server
kubectl describe deployment -n spark-lab spark-history-server
```

PVC 应为 `Bound`；History Server 日志中检查文件访问和扫描错误。Driver 的 Pod 规格和 History Server 的 Deployment 都应挂载同一个 `spark-event-logs` PVC 到 `/opt/spark-events`。Driver 的提交输出中出现 `eventlogs` 卷说明该卷出现在 Pod 配置中，但不能单凭它证明目录可写或事件日志已经写入。

History Server Pod 正在运行时，可以查看它实际看到的目录及容器身份：

```bash
kubectl exec -n spark-lab deployment/spark-history-server -- sh -c 'id; ls -ld /opt/spark-events; ls -la /opt/spark-events'
```

如果目录为空，检查 Driver 日志，确认事件记录是否成功初始化；如果存在事件文件，结合 History Server 日志检查读取权限、扫描延迟及文件状态。PVC 绑定不等于 NFS 目录对 Driver 用户可写；只有 Driver 日志或针对实际挂载目录的检查提供证据时，才能确认权限是否为原因。不要仅为了排查直接修改 NFS 目录权限。

## 3. 修复后验证

根据 Driver 日志中的具体错误修复问题，再按 [SparkPi 实验](../../hello-world/submit-spark-on-kubernetes.md)提交新应用。确认 Driver 最终为 `Succeeded`、退出码为 `0`，并在其日志中找到 `Pi is roughly`；等待 History Server 扫描后刷新应用列表。事件日志和计算结果分别用于查看执行记录和验证计算结果。

History Server 的配置及访问方式见 [History Server 指南](../README.md)。

## 4. 清理这次失败的应用

先查看并保存需要保留的 Driver 日志，再确认本次应用的 Pod：

```bash
kubectl logs -n spark-lab spark-pi-f8600ea290e4e4a5-driver > spark-pi-failed-driver.log
kubectl get pods -n spark-lab -l spark-app-selector=spark-ffca2cfe5c4f4839833afeb3ee6686cb
```

这个标签中的应用 ID 来自本次提交日志；重新提交后的应用 ID 和 Pod 名称会变化。确认列表中的 Pod 都属于需要清理的旧应用后，删除本次失败的 Driver：

```bash
kubectl delete pod -n spark-lab spark-pi-f8600ea290e4e4a5-driver
kubectl get pods -n spark-lab -l spark-app-selector=spark-ffca2cfe5c4f4839833afeb3ee6686cb
```

如果仍有属于该应用的 Executor Pod，确认名称后用 `kubectl delete pod -n spark-lab <executor-pod-name>` 单独删除；将占位符替换为实际名称，不输入尖括号。删除 Pod 会移除其容器日志。

保留 History Server 的 Deployment 和 Service、`spark-event-logs` PVC、Namespace 及 ServiceAccount，供重新提交和后续实验使用。删除 Pod 不会清除 PVC 上的事件日志；如果之后需要清理日志，请先确认没有其他应用或 History Server 使用这些数据。
