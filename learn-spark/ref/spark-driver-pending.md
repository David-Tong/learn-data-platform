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

## 下一步

将 `kubectl describe pod` 输出末尾的 Events 与节点资源状态一起分析。短暂 Pending 可能只是等待调度；如果一直等待，需要根据具体事件处理。确认 Driver 启动后，再检查 Executor 是否创建，以及 Driver 日志中是否有任务结果。

返回[提交 Spark 任务](../submit-spark-on-kubernetes.md)。
