# 配置 Windows Spark 任务提交机器

本文配置一台 Windows 电脑，让它通过 Git Bash 向已有 Kubernetes 集群提交 Spark 任务。电脑不需要加入集群，也不需要构建镜像或安装 Docker；Driver 和 Executor 使用 Docker Hub 上已有的 `apache/spark:4.3.0` 镜像。

本文以 Spark 4.3.0 为例；提交机器上的 Spark 版本与容器镜像版本保持一致。

## 1. 安装 Git Bash

安装 [Git for Windows](https://gitforwindows.org/)，然后打开 Git Bash。下文命令都在 Git Bash 中执行。

## 2. 安装 Java

安装 Windows 版 64 位 JDK 17。安装后重新打开 Git Bash，检查：

```bash
java -version
```

确认输出包含 Java 17。如果找不到命令，请检查 Java 的 Windows 安装路径、`JAVA_HOME` 和 `PATH`，然后重新打开终端。

## 3. 下载 Spark

从 [Apache Spark 4.3.0 下载目录](https://downloads.apache.org/spark/spark-4.3.0/)手工下载 `spark-4.3.0-bin-hadoop3.tgz` 到 Windows 用户目录下的 `spark-lab` 文件夹。也可在 Git Bash 下载：

```bash
mkdir -p ~/spark-lab
cd ~/spark-lab
curl -fLO https://downloads.apache.org/spark/spark-4.3.0/spark-4.3.0-bin-hadoop3.tgz
```

按 [Apache 校验说明](https://www.apache.org/info/verification.html)核验下载文件后，在 Git Bash 解压并检查 Windows 提交程序：

```bash
cd ~/spark-lab
tar -xzf spark-4.3.0-bin-hadoop3.tgz
cd spark-4.3.0-bin-hadoop3
./bin/spark-submit.cmd --version
```

应看到 Spark 4.3.0 版本信息。该发行包提供提交客户端；实际计算在 Kubernetes Pod 内执行。

## 4. 安装 kubectl 并连接集群

按照 [Kubernetes 官方 Windows 安装指南](https://kubernetes.io/docs/tasks/tools/install-kubectl-windows/)安装 `kubectl` 并将其加入 Windows `PATH`。从集群管理员处获取 kubeconfig，或使用云服务商提供的方式配置连接；不要将 kubeconfig 提交到代码仓库。

重新打开 Git Bash，检查当前集群和身份：

```bash
kubectl version --client
kubectl config current-context
kubectl cluster-info
kubectl get nodes
```

若 `get nodes` 没有权限，请向管理员确认集群连接和权限；某些环境不允许普通用户查看节点。提交身份还需要目标 Namespace 的权限，见[准备 Kubernetes 环境](provision-spark-on-kubernetes.md)。

## 5. 提交任务

机器准备完成后，先由集群管理员按[准备 Kubernetes 环境](provision-spark-on-kubernetes.md)配置 Namespace 和 Driver ServiceAccount，再按[提交 Spark 任务](../hello-world/submit-spark-on-kubernetes.md)运行 SparkPi。提交时使用 Kubernetes API 地址和 `apache/spark:4.3.0` 镜像；Kubernetes 节点必须能从 Docker Hub 拉取镜像。
