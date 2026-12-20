# 为 Spark 准备 Kubernetes 环境

本文假设 Kubernetes 集群已经存在，提交机器已按照[配置 Windows Spark 任务提交机器](setup-spark-submission-machine.md)准备完成。示例使用 Docker Hub 上已有的 `apache/spark:4.3.0` 镜像。

原生 Spark on Kubernetes 不需要预先创建常驻 Spark Master 或 Worker Pod。提交任务时，提交客户端创建 Driver Pod；Driver 再创建 Executor Pod。

## 1. 检查集群与镜像

在提交机器的 Git Bash 执行：

```bash
kubectl config current-context
kubectl cluster-info
kubectl get nodes
```

提交机器和 Driver Pod 都需要访问 Kubernetes API；Kubernetes 工作节点需要访问 Docker Hub 以拉取 `apache/spark:4.3.0`。公共仓库的拉取可能受到速率限制。若无法查看节点，请管理员确认节点可用。

## 2. 创建 Namespace

使用有权限的 Kubernetes 身份执行：

```bash
kubectl create namespace spark-lab
```

如果 Namespace 已存在，可用 `kubectl get namespace spark-lab` 检查，无需重复创建。

## 3. 配置 Driver ServiceAccount 和权限

[spark-rbac.yaml](spark-rbac.yaml) 的内容如下。集群管理员需拥有创建这些资源的权限：

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: spark
  namespace: spark-lab
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: spark-driver
  namespace: spark-lab
rules:
  - apiGroups: [""]
    resources: ["pods", "services", "configmaps"]
    verbs: ["get", "list", "watch", "create", "delete", "patch", "update"]
  - apiGroups: [""]
    resources: ["pods", "services", "configmaps"]
    verbs: ["deletecollection"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: spark-driver
  namespace: spark-lab
subjects:
  - kind: ServiceAccount
    name: spark
    namespace: spark-lab
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: spark-driver
```

应用配置并验证：

```bash
kubectl apply -f spark-rbac.yaml
kubectl auth can-i create pods -n spark-lab --as=system:serviceaccount:spark-lab:spark
```

第二条命令应输出 `yes`；执行者需要具有模拟该 ServiceAccount 的权限，否则请管理员验证。这个示例为基础任务提供命名空间级权限；实际权限应根据任务和集群策略调整。

## 4. 配置和验证提交身份与 Driver 身份

提交 Spark 任务涉及两个身份：

```text
Windows 提交机器                       Kubernetes 集群
kubectl / spark-submit                Driver Pod
      │                                    │
      │ kubeconfig 中的提交身份             │ spark-lab/spark ServiceAccount
      ▼                                    ▼
创建 Driver Pod                        创建 Executor Pod
```

### 4.1 检查提交身份

提交身份是 Windows 机器上的 `spark-submit.cmd` 用来访问 Kubernetes API 的身份。默认情况下，它通常使用当前 kubeconfig 的认证信息；如果单独配置了 Spark 提交认证，则以实际配置为准。它需要有权在 `spark-lab` 中创建和查看提交所需资源。

在提交机器的 Git Bash 中执行：

```bash
kubectl config current-context
kubectl config view --minify -o jsonpath='{.contexts[0].context.user}'
echo
kubectl auth whoami
kubectl auth can-i create pods -n spark-lab
kubectl auth can-i get pods -n spark-lab
kubectl auth can-i watch pods -n spark-lab
kubectl auth can-i create services -n spark-lab
kubectl auth can-i create configmaps -n spark-lab
```

`context.user` 是 kubeconfig 中的配置名称，未必是服务端识别的用户名；`kubectl auth whoami` 显示当前认证身份，具体取决于集群支持。权限检查应输出 `yes`。如输出 `no`，请管理员为**提交身份**授权；第 3 节的 RoleBinding 不会自动授权给该身份。

### 4.2 将权限绑定给 Driver 的 ServiceAccount

第 3 节的 `spark-rbac.yaml` 创建了 `spark-lab` 命名空间中的 `spark` ServiceAccount，并通过 `spark-driver` RoleBinding 把 `spark-driver` Role 绑定给它。应用 YAML 后检查：

```bash
kubectl get serviceaccount spark -n spark-lab
kubectl describe rolebinding spark-driver -n spark-lab
kubectl auth can-i create pods -n spark-lab \
  --as=system:serviceaccount:spark-lab:spark
```

RoleBinding 的 `Subjects` 应包含 `spark` ServiceAccount，`Role` 应为 `spark-driver`。最后一条检查应输出 `yes`；它要求当前用户有权模拟该 ServiceAccount，若模拟被拒绝，请管理员检查。

### 4.3 提交时让 Driver 使用该 ServiceAccount

在完整的 `spark-submit.cmd` 命令中指定：

```bash
--conf spark.kubernetes.namespace=spark-lab \
--conf spark.kubernetes.authenticate.driver.serviceAccountName=spark
```

这两行是提交命令的参数，不能单独执行。Spark 使用它们为新建的 Driver Pod 设置 `spark-lab/spark` ServiceAccount。无需将提交机器的 kubeconfig 用户绑定到该 ServiceAccount，也无需让两者使用相同身份。[完整提交示例](../hello-world/submit-spark-on-kubernetes.md)已包含这两个参数。

### 4.4 验证 Driver 实际使用的身份

提交任务后，在 Windows Git Bash 查看 Pod，并用实际 Driver Pod 名称替换下面的 `<driver-pod-name>`（不输入尖括号）：

```bash
kubectl get pods -n spark-lab
kubectl get pod <driver-pod-name> -n spark-lab \
  -o jsonpath='{.spec.serviceAccountName}'
echo
```

输出 `spark` 表示 Driver Pod 被配置为使用该 ServiceAccount。如果 Pod 尚未创建，则还不能验证；如果输出其他名称，请检查提交参数和实际提交的 Pod。
