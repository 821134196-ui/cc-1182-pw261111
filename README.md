# 跨两区分片对象存储

一个仅依赖 Python 标准库的分片上传对象存储，覆盖跨两个局部存储区上传、断点补齐、
崩溃恢复、区丢失、同名对象版本更替与未完成会话回收。

## 目录结构

```
objstore/
  durable.py    # 原子写（temp+fsync+rename）、追加式 journal、校验和
  zone.py       # 局部存储区：分片/对象副本落盘、丢区模拟、字节计数
  session.py    # 会话状态机：journal 事件重放（分片账）
  meta.py       # 元数据层：清单、键指针、注册表、滞留墓碑、崩溃注入点
  strategy/     # 两种提交策略 + 读对象路径
  store.py      # ObjectStore 编排：上传/补齐/提交/恢复/GC/对账
tests/          # 32 个行为测试（两种策略各跑一遍）
demo/           # 策略对比演示
```

## 分片账（journal 即账本）

每个上传会话有一条追加式、逐事件 fsync 的账本，事件序列：

`CREATED → PART_UPLOADED* → (COMMITTING → COMMITTED | ROLLED_BACK) → GCED`
（或 `ABORTED → GCED`）

- **转正（promotion）的次序**：分片字节先在目标区原子落盘，再追加 `PART_UPLOADED`
  事件并 fsync。崩溃落在两者之间时，物理 blob 存在但账上没有，GC 孤儿清扫按
  “账上无记录”识别为悬空字节。
- **补齐断点**：`missing_parts(upload_id, expected=N)` 直接由账本做缺口分析；
  进程重启后重放账本，已转正分片不丢，客户端只需补传缺口。同号分片重传以新记录
  覆盖旧记录。
- **提交是可恢复事务**：`COMMITTING` 后只有两种结局——清单已存在则补齐指针发布并
  记 `COMMITTED`；清单不存在则 `ROLLED_BACK` 回到 OPEN，分片保留、可重试。指针
  翻转（temp+fsync+rename）是对象唯一的公开瞬间，读到的永远是完整旧版或完整新版。

## 读对象

- `get_object(key)` 读键指针 → 清单 → 按策略取字节，并以对象级 blake2b 校验和兜底。
- **staged（分阶段公开）**：清单记录每个分片所在区，读时跨区顺序拼接。
- **copy（先复制齐再公开）**：提交时把完整对象复制进每个存活区，读时任选一个
  连续副本，单个区丢失仍完整可读。

## 两种策略的适用边界

| 维度 | 分阶段公开 staged | 先复制齐再公开 copy |
|---|---|---|
| 提交延迟 | 只做一次校验读，约 `O(对象字节)` 读 | 组装+每区一整份副本，约 `O(对象字节×区数)` 写 |
| 写放大 | ~1×（分片即对象） | 副本数×（演示实测 2 区约 3–6×，含探针对象） |
| 单区丢失后可读性 | **不可读**（分片散布两区） | **可读**（每区一份完整副本） |
| 提交时的公开语义 | 清单 durable 后即公开，零额外复制 | 所有副本+清单 durable 后才公开 |
| 适用 | 对象大、区稳定、追求低提交延迟与省空间 | 区可能故障、要求丢一个区对象仍完整 |

实测（4 MiB / 8 分片 / 2 区，见 `demo/compare_strategies.py`）：staged 提交延迟约
为 copy 的一半，写放大约为其 1/3；但跨区对象在丢失一个区后 staged 读取失败、
copy 正常。

## 悬空分片与对账

`metrics()` 同时报四类字节：

- `live_object_bytes`：当前键指针引用的清单对象字节（权威值）；
- `inflight_bytes`：账上属于 OPEN 会话的已转正分片；
- `dangling_bytes`：物理存在但既不被活对象引用、也不在任何在途账上的 blob
  （崩溃残留、被覆盖的重传、被取代版本的字节）；
- `inaccessible_bytes`：丢失区上删不掉的字节，以持久化**滞留墓碑**记账，区恢复后
  由 GC 孤儿清扫兑现删除。

GC 四遍：① 超时 OPEN 会话中止；② ABORTED 会话删 blob 并标 GCED；
③ 无指针引用的清单走策略钩子回收版本；④ 孤儿清扫（含恢复区的墓碑兑现）。

## 丢区与同名上传的复合场景

`tests/test_scenario.py` 端到端验证：部分分片转正 → 丢一个区（含已转正分片）→
提交失败并回滚 → 同名新上传在存活区完成发布 → 旧会话 GC → 进程重启后对象完整 →
丢失区恢复，滞留字节转悬空并被清扫归零，活对象全程不受影响。

## 运行

```bash
python3 -I tests/test_store.py       # 30 个双策略行为/崩溃恢复测试
python3 -I tests/test_scenario.py    # 2 个复合场景测试
python3 -I demo/compare_strategies.py
```
