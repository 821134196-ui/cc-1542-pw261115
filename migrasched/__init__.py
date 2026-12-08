"""容器实例维护调度器 (container-instance maintenance scheduler).

分层:
  model     - 目录分类、策略、作业/计划/事件等数据结构
  sandbox   - 真实磁盘沙箱: 源实例目录、目标节点缓存/暂存/发布目录、哈希清单
  clock     - 离散仿真时钟 + 带宽令牌桶
  workload  - 频繁重写的工作负载发生器
  registry  - 目标节点注册/注销 + 流量路由(切流闸门)
  planner   - 按变更速度分派 PRE_COPY / COLD / SKIP, 校验带宽与停机预算
  executor  - 两阶段迁移执行: 多轮预拷贝 / 停写集中搬 / 校验 / 原子发布 / 切流
  scheduler - 维护调度器: 作业生命周期、中途注销延期、断点复用与恢复
  probe     - 新实例侧原子性探针
"""

__version__ = "1.0.0"
