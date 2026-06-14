# 云计算技术课程设计

## 项目概述

本项目为云计算技术课程设计的完整实现，包含两大部分：
- **第一部分（50分）**：云计算平台搭建 - 基于华为云 CCE 搭建 K8s 平台，部署容器化 Web 应用
- **第二部分（40分）**：并行编程实战 - 在 K8s 平台上运行 Spark 大数据分析或 MPI 并行计算

## 目录结构

```
design/
├── README.md                           # 本文档
├── docker-compose.yml                  # 本地联调配置
│
├── part1-backend/                      # 第一部分：后端服务
│   ├── app.py                         # Flask 后端 API 代码
│   ├── requirements.txt               # Python 依赖
│   └── Dockerfile.backend             # 后端镜像构建文件
│
├── part1-frontend/                     # 第一部分：前端服务
│   ├── index.html                     # 前端页面（含学号姓名）
│   ├── nginx.conf                     # Nginx 反向代理配置
│   └── Dockerfile.frontend            # 前端镜像构建文件
│
├── part1-k8s/                          # 第一部分：K8s 配置文件
│   ├── namespace.yaml                 # 命名空间
│   ├── redis-deployment.yaml          # Redis 部署和服务
│   ├── redis-pvc.yaml                 # Redis 持久化存储
│   ├── backend-deployment.yaml        # 后端部署和服务
│   ├── frontend-deployment.yaml       # 前端部署和服务
│   ├── nginx-configmap.yaml           # Nginx ConfigMap
│   └── backend-hpa.yaml               # HPA 弹性伸缩配置
│
├── part2-spark/                        # 第二部分：Spark 方向
│   ├── wordcount.py                   # WordCount 示例
│   ├── data_cleaning.py               # 数据清洗程序
│   ├── spark_sql_analysis.py          # Spark SQL 统计分析
│   └── sparkapplication.yaml          # Spark K8s 作业配置
│
└── part2-mpi/                          # 第二部分：MPI 方向
    ├── mpi_hello.py                   # MPI Hello World
    ├── mpi_pi.py                      # 蒙特卡洛方法计算 Pi
    ├── mpi_matrix.py                  # 并行矩阵乘法
    ├── mpi_performance.py             # 性能测试与分析
    ├── Dockerfile.mpi                 # MPI 镜像构建
    └── mpi-job.yaml                   # MPI K8s 作业配置
```

---

## 完整实现步骤

### 第一部分：云计算平台搭建（50分）

#### 任务1：应用容器化（10分）

**步骤1：修改 Dockerfile.backend**

1. 打开 `part1-backend/Dockerfile.backend`
2. 确认 `requirements.txt` 中已添加自选包（已添加 `requests`）
3. 保持多阶段构建结构

**步骤2：修改 Dockerfile.frontend**

1. 打开 `part1-frontend/index.html`
2. 修改学号和姓名：
   ```html
   <p>学号：2024XXXXXXX</p>
   <p>姓名：XXX</p>
   ```
3. 替换为你的真实信息

**步骤3：本地构建和测试**

```bash
# 进入项目目录
cd /mnt/d/work/云计算/design

# 使用 docker compose 构建并启动
docker compose up --build

# 验证前后端通信
curl http://localhost/api/ping
# 应返回: {"status":"ok","timestamp":"...","service":"cloud-computing-backend"}

# 浏览器访问 http://localhost 查看前端页面
```

**步骤4：推送到华为云 SWR**

```bash
# 1. 登录华为云 SWR
docker login -u cn-north-4@<AK> -p <SK> swr.cn-north-4.myhuaweicloud.com

# 2. 构建镜像
docker build -t backend:v1 -f part1-backend/Dockerfile.backend part1-backend/
docker build -t frontend:v1 -f part1-frontend/Dockerfile.frontend part1-frontend/

# 3. 打标签
docker tag backend:v1 swr.cn-north-4.myhuaweicloud.com/<ORG>/backend:v1
docker tag frontend:v1 swr.cn-north-4.myhuaweicloud.com/<ORG>/frontend:v1

# 4. 推送
docker push swr.cn-north-4.myhuaweicloud.com/<ORG>/backend:v1
docker push swr.cn-north-4.myhuaweicloud.com/<ORG>/frontend:v1
```

**验收要求：**
- 截图 SWR 控制台镜像列表页面，需包含镜像名称和 Tag
- 截图 `docker compose up` 启动成功后的终端输出
- 截图浏览器访问 `http://localhost` 显示前端页面（含学号和姓名）
- 截图 `curl http://localhost/api/ping` 返回 `{"status":"ok"}`

---

#### 任务2：CCE 集群搭建（8分）

**步骤1：创建 CCE 集群**

1. 登录华为云控制台
2. 进入 CCE 服务
3. 创建集群：
   - 集群版本：≥ 1.27
   - 网络插件：Yangtse CNI（默认）
   - 节点规格：2 vCPU / 4GB
   - Worker 节点数：2

**步骤2：配置 kubectl**

1. 在 CCE 控制台下载 KubeConfig 文件
2. 配置本地 kubectl：
   ```bash
   mkdir -p ~/.kube
   cp <下载的kubeconfig文件> ~/.kube/config
   ```

**步骤3：验证集群**

```bash
# 查看节点状态
kubectl get nodes -o wide

# 所有节点应显示 Status: Ready
```

**验收要求：**
- 截图 `kubectl get nodes -o wide`，所有 Worker 节点 Status 为 Ready
- 截图包含版本信息列（VERSION），确认集群版本 ≥ 1.27

---

#### 任务3：应用部署（12分）

**步骤1：创建命名空间**

```bash
kubectl apply -f part1-k8s/namespace.yaml
```

**步骤2：部署 Redis**

```bash
# 先创建 PVC（任务4会详细说明）
kubectl apply -f part1-k8s/redis-pvc.yaml

# 部署 Redis
kubectl apply -f part1-k8s/redis-deployment.yaml
```

**步骤3：部署后端**

1. 修改 `part1-k8s/backend-deployment.yaml` 中的镜像地址：
   ```yaml
   image: swr.cn-north-4.myhuaweicloud.com/<ORG>/backend:v1
   ```
   替换 `<ORG>` 为你的华为云组织名

2. 应用配置：
   ```bash
   kubectl apply -f part1-k8s/backend-deployment.yaml
   ```

**步骤4：部署前端**

1. 修改 `part1-k8s/frontend-deployment.yaml` 中的镜像地址

2. 应用配置：
   ```bash
   kubectl apply -f part1-k8s/nginx-configmap.yaml
   kubectl apply -f part1-k8s/frontend-deployment.yaml
   ```

**步骤5：验证部署**

```bash
# 查看 Pod 状态
kubectl get pods -n cloud-computing

# 查看 Service
kubectl get svc -n cloud-computing

# 通过 ELB 公网 IP 访问
curl http://<ELB_IP>/api/ping
```

**验收要求：**
- 截图 `kubectl get pods -n cloud-computing`，所有 Pod 状态为 Running
- 截图 `kubectl get svc -n cloud-computing`，显示 frontend-service 的 EXTERNAL-IP（ELB 公网 IP）
- 通过 ELB 公网 IP 访问 `/api/ping`，截图浏览器或 curl 结果返回 `{"status":"ok"}`

---

#### 任务4：持久化存储（10分）

**步骤1：创建 PVC**

```bash
kubectl apply -f part1-k8s/redis-pvc.yaml
```

**步骤2：验证 PVC 状态**

```bash
kubectl get pvc -n cloud-computing
# Status 应显示 Bound
```

**步骤3：测试数据持久化**

```bash
# 1. 进入 Redis Pod
kubectl exec -it <redis-pod-name> -n cloud-computing -- redis-cli

# 2. 写入测试数据
SET testkey "hello"
GET testkey

# 3. 退出 Pod
exit

# 4. 删除 Redis Pod
kubectl delete pod <redis-pod-name> -n cloud-computing

# 5. 等待 Pod 重建
kubectl get pods -n cloud-computing -w

# 6. 再次进入 Redis Pod 查询
kubectl exec -it <新redis-pod-name> -n cloud-computing -- redis-cli
GET testkey
# 应返回 "hello"
```

**验收要求：**
- 截图 `kubectl get pvc -n cloud-computing`，Status 显示 Bound
- 截图 Redis 写入测试数据：`redis-cli SET testkey "hello"` 后 `GET testkey` 返回 "hello"
- 截图 `kubectl delete pod <redis-pod-name>` 删除 Pod 操作
- 截图 Pod 重建后再次查询 `GET testkey`，证明返回 "hello"（共 3 张截图）

---

#### 任务5：ConfigMap Volume 挂载（5分）

**步骤1：创建 ConfigMap**

```bash
kubectl apply -f part1-k8s/nginx-configmap.yaml
```

**步骤2：更新前端 Deployment**

```bash
kubectl apply -f part1-k8s/frontend-deployment.yaml
```

**步骤3：验证 ConfigMap 挂载**

```bash
# 进入前端 Pod
kubectl exec -it <frontend-pod-name> -n cloud-computing -- /bin/sh

# 查看配置文件
cat /etc/nginx/conf.d/default.conf

# 退出
exit
```

**步骤4：测试配置更新**

1. 修改 `nginx-configmap.yaml` 中的后端端口（5000→5001）
2. 应用更新：
   ```bash
   kubectl apply -f part1-k8s/nginx-configmap.yaml
   ```
3. 再次进入 Pod 验证配置已更新

**验收要求：**
- 截图 `kubectl get configmap -n cloud-computing`，显示 nginx-config
- 截图 `kubectl exec -it <frontend-pod-name> -n cloud-computing -- cat /etc/nginx/conf.d/default.conf`，验证配置文件内容
- 修改 ConfigMap 中后端端口（5000→5001）后，再次截图验证文件已更新

---

#### 任务6：HPA 弹性伸缩（5分）

**步骤1：确认 metrics-server 可用**

```bash
kubectl top nodes
# 应显示 CPU 和内存使用数据
```

**步骤2：创建 HPA**

```bash
kubectl apply -f part1-k8s/backend-hpa.yaml
```

**步骤3：查看 HPA 状态**

```bash
kubectl get hpa -n cloud-computing
```

**步骤4：压测触发扩容**

```bash
# 安装 ab 工具（如果没有）
# CentOS: yum install httpd-tools
# Ubuntu: apt install apache2-utils

# 发起压测（约2分钟）
ab -n 10000 -c 200 http://<ELB_IP>/api/ping
```

**步骤5：监控 Pod 扩容**

```bash
# 开启监控窗口
kubectl get pods -n cloud-computing -w

# 观察 Pod 数量从 1 增加到 2 或更多
```

**步骤6：观察缩容**

1. 停止压测
2. 等待约 5 分钟
3. 观察 Pod 数量缩回 1

**验收要求：**
- 截图 `kubectl top nodes`，确认 metrics-server 可用（显示 CPU/内存数据）
- 截图 `kubectl get hpa -n cloud-computing`，显示 HPA 配置（minReplicas=1, maxReplicas=4, targetCPU=60%）
- 截图 `ab -n 10000 -c 200 http://<ELB_IP>/api/ping` 压测过程
- 截图 `kubectl get pods -w` 监控窗口，记录 Pod 数量从 1 增加到 2 或更多的时刻
- 停止压测后等待约 5 分钟，截图记录 Pod 数缩回 1

---

### 第二部分：并行编程实战（40分）

#### 方向选择

选择以下一个方向完成（二选一）：
- **方向A：Spark 大数据分析**
- **方向B：MPI 并行计算**

---

#### 方向A：Spark 大数据分析

##### A-0. 环境部署（10分）

**步骤1：安装 Spark Operator**

```bash
# 添加 Helm 仓库
helm repo add spark-operator https://googlecloudplatform.github.io/spark-on-k8s-operator

# 安装 Spark Operator
helm install spark-op spark-operator/spark-operator \
  -n spark-operator \
  --create-namespace \
  --set webhook.enable=true
```

**步骤2：准备 PySpark 镜像**

1. 使用教师提供的 SWR PySpark 镜像，或自行构建
2. 修改 `sparkapplication.yaml` 中的镜像地址

**步骤3：提交示例作业**

```bash
# 修改 sparkapplication.yaml 中的 image 字段
# 应用配置
kubectl apply -f part2-spark/sparkapplication.yaml

# 查看作业状态
kubectl get sparkapplication
kubectl get pods
```

**步骤4：查看作业日志**

```bash
# 查看 Driver 日志
kubectl logs <driver-pod-name>
```

**验收要求：**
- 截图 `kubectl get pods -n default`，显示 Driver Pod 和 Executor Pod（含名称和状态）
- 截图 `kubectl get sparkapplication`，显示作业状态为 Completed
- 截图 `kubectl logs <driver-pod-name>`，显示 wordcount 运行结果

---

##### A-1. 数据清洗（10分）

**步骤1：准备数据集**

1. 从华为云 OBS 获取数据集（豆瓣电影或共享单车）
2. 上传到你的 OBS Bucket

**步骤2：修改程序**

1. 打开 `part2-spark/data_cleaning.py`
2. 修改 `input_path` 为你的 OBS 路径：
   ```python
   input_path = "s3a://your-bucket/input/douban_movies.csv"
   ```

**步骤3：提交作业**

创建新的 SparkApplication YAML 或修改现有的：

```yaml
apiVersion: sparkoperator.k8s.io/v1beta2
kind: SparkApplication
metadata:
  name: data-cleaning
spec:
  type: Python
  mode: cluster
  image: swr.cn-north-4.myhuaweicloud.com/<ORG>/pyspark:v1
  mainApplicationFile: local:///opt/spark/work-dir/data_cleaning.py
  # ... 其他配置
```

**步骤4：查看结果**

```bash
# 查看作业日志
kubectl logs <driver-pod-name>

# 结果保存在 OBS 中
```

**验收要求：**
- 截图 `df.printSchema()` 输出的数据 Schema
- 截图 `df.show(5)` 输出的前 5 行数据
- 截图各字段缺失值统计结果（含字段名、缺失数量、缺失比例）
- 截图清洗前后行数对比及各字段基本统计信息（mean/std/min/max）

---

##### A-2. Spark SQL 统计分析（15分）

**步骤1：修改程序**

1. 打开 `part2-spark/spark_sql_analysis.py`
2. 修改数据路径

**步骤2：提交作业**

```bash
kubectl apply -f part2-spark/spark-sql-analysis.yaml
```

**步骤3：查看分析结果**

```bash
kubectl logs <driver-pod-name>
```

**验收要求：**
- 截图查询1（GROUP BY 聚合）：各类型电影数量和平均评分，附 50 字以上分析说明
- 截图查询2（ORDER BY Top-N）：评分最高的 Top 10 电影，附 50 字以上分析说明
- 截图查询3（时间维度趋势）：按年份统计电影产量趋势，附 50 字以上分析说明
- 截图查询4（窗口函数）：各类型电影中排名前 3 的电影，附 50 字以上分析说明

---

##### A-3. 性能分析（5分）

**步骤1：修改 executor 数量**

创建不同配置的 SparkApplication，分别测试：
- executorInstances=1
- executorInstances=2
- executorInstances=4

**步骤2：记录运行时间**

```bash
# 查看 Driver 日志中的运行时间
kubectl logs <driver-pod-name> | grep "计算时间"
```

**步骤3：绘制性能图表**

使用 Excel 或 Python 绘制：
- 运行时间 vs Executor 数量
- 加速比 vs Executor 数量

**验收要求：**
- 截图不同 executor 数量（1/2/4）下的运行时间日志
- 绘制性能对比表格：executor 数量、运行时间、加速比
- 绘制性能图表：运行时间 vs Executor 数量、加速比 vs Executor 数量

---

#### 方向B：MPI 并行计算

##### B-0. 环境部署（10分）

**步骤1：构建 MPI 镜像**

```bash
cd part2-mpi
docker build -t mpi4py:latest -f Dockerfile.mpi .
docker tag mpi4py:latest swr.cn-north-4.myhuaweicloud.com/<ORG>/mpi4py:v1
docker push swr.cn-north-4.myhuaweicloud.com/<ORG>/mpi4py:v1
```

**步骤2：安装 MPI Operator**

```bash
# 安装 Kubeflow MPI Operator
kubectl apply -f https://raw.githubusercontent.com/kubeflow/mpi-operator/master/deploy/v2beta1/mpi-operator.yaml
```

**步骤3：测试 MPI 环境**

```bash
# 提交 Hello World 作业
kubectl apply -f part2-mpi/mpi-hello-job.yaml

# 查看日志
kubectl logs mpi-hello-xxx-launcher
```

**验收要求：**
- 截图 `kubectl get pods -n mpi-operator`，确认 MPI Operator 安装成功
- 截图 `kubectl logs mpi-hello-xxx-launcher`，显示 "Hello from process X of Y" 输出
- 截图 MPI 镜像构建和推送成功的终端输出

---

##### B-1. MPI 程序实现（15分）

**程序1：计算 Pi（蒙特卡洛方法）**

```bash
# 提交作业
kubectl apply -f part2-mpi/mpi-pi-job.yaml

# 查看结果
kubectl logs mpi-pi-calculation-launcher
```

**程序2：并行矩阵乘法**

```bash
# 提交作业
kubectl apply -f part2-mpi/mpi-matrix-job.yaml

# 查看结果
kubectl logs mpi-matrix-launcher
```

**验收要求：**
- 截图 `kubectl logs mpi-pi-calculation-launcher`，显示估计 Pi 值、实际 Pi 值、误差、计算时间
- 截图 `kubectl logs mpi-matrix-launcher`，显示矩阵乘法结果、计算时间、加速比、并行效率

---

##### B-2. 性能分析（10分）

**步骤1：测试不同进程数**

修改 MPIJob 中的 `-np` 参数，分别测试：
- -np 1（串行）
- -np 2
- -np 4
- -np 8

**步骤2：记录运行时间**

```bash
# 查看作业日志
kubectl logs <launcher-pod-name>
```

**步骤3：计算加速比和效率**

使用以下公式：
- 加速比 S(p) = T(1) / T(p)
- 并行效率 E(p) = S(p) / p × 100%

**步骤4：Amdahl 定律分析**

1. 估算串行比例 f
2. 计算理论加速比
3. 与实测值对比

**验收要求：**
- 填写性能测试结果表格（4行4列）：进程数 p、平均运行时间 T(p)、实测加速比 S、Amdahl 理论值
- 绘制加速比曲线图：实测加速比 vs 理论加速比
- Amdahl 定律分析：估算串行比例 f，对比理论值与实测值，分析通信开销影响

---

##### B-3. 性能优化（5分，附加）

**优化策略：**

1. **减少通信开销**
   - 使用 `comm.Bcast` 替代逐点发送
   - 合并小消息为大消息

2. **负载均衡**
   - 确保各进程工作量相等
   - 处理边界情况

3. **内存优化**
   - 使用 NumPy 数组替代 Python 列表
   - 避免不必要的数据复制

**验收要求：**
- 截图优化前后的运行时间对比
- 说明具体优化策略（减少通信开销、负载均衡、内存优化）
- 分析优化效果和性能提升比例

---

## 常见问题解决

### 1. Docker 构建失败

```bash
# 清理 Docker 缓存
docker system prune -a

# 重新构建
docker compose up --build
```

### 2. Pod 启动失败

```bash
# 查看 Pod 详情
kubectl describe pod <pod-name> -n cloud-computing

# 查看日志
kubectl logs <pod-name> -n cloud-computing
```

### 3. Redis 连接失败

检查：
- Redis Service 名称是否正确
- 端口是否匹配
- Redis Pod 是否正常运行

### 4. Spark 作业失败

```bash
# 查看 Driver 日志
kubectl logs <driver-pod-name>

# 查看 Executor 日志
kubectl logs <executor-pod-name>
```

### 5. MPI 通信问题

检查：
- SSH 配置是否正确
- 防火墙是否放行
- 网络策略是否允许 Pod 间通信

---

## 提交要求

1. **实验报告（PDF）**
   - 封面：课程名、学号、姓名、班级、日期
   - 华为云环境信息截图
   - 第一部分实验记录（任务1-6）
   - 第二部分实验记录
   - 总结与收获（≥200字）

2. **代码仓库**
   - GitHub/Gitee 链接
   - 包含所有修改后的 YAML、Dockerfile 和 Python 代码

3. **邮件格式**
   - 主题：【云计算课设】学号_姓名
   - 附件：PDF 报告 + 代码仓库链接

---

## 注意事项

1. **替换占位符**：所有 `<YOUR_...>` 和 `<ORG>` 需替换为实际值
2. **截图保存**：每一步操作都要截图，用于报告
3. **资源释放**：实验结束后释放 ECS 节点和 ELB，避免超额
4. **及时提交**：未按时提交，相关任务分项扣除 50%

---

## 参考资源

- [华为云 CCE 文档](https://support.huaweicloud.com/cce/)
- [Kubernetes 官方文档](https://kubernetes.io/zh-cn/docs/)
- [Spark Operator 文档](https://github.com/GoogleCloudPlatform/spark-on-k8s-operator)
- [MPI4Py 文档](https://mpi4py.readthedocs.io/)
