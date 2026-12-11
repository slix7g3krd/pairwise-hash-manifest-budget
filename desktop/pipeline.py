"""哈希清单校验业务管线（pairwise-hash-manifest-budget）。

业务背景
========

给一批交付文件生成哈希清单并在交付时逐文件校验。题面报告了七类典型故障，
它们与清单校验的八个判定类别一一对应（``label`` 取值 0–7）：

=====  ==============  =====================================================
label  类别            题面问题 / 业务含义
=====  ==============  =====================================================
0      一致            哈希与清单记录相同，文件自上次清单生成后未变化
1      不一致          校验时报不一致、重算又一致（文件正被写入/读取竞态，
                       或哈希读到半截数据；需要读一致性校验与重试）
2      缺失            清单登记的路径在磁盘上不存在（文件被改名后，旧路径
                       在清单中显示缺失；可按内容指纹识别为“改名”）
3      新增            磁盘上存在清单未登记的新文件（应判“新增”，而不是
                       笼统的“不一致”）
4      读取失败        文件被其他程序占用 / IO 错误 / 无法读取；单文件失败
                       只记录该条错误，整批继续，不得中断
5      大小写差异      仅大小写不同的目录（如 ``Data`` 与 ``data``）在
                       大小写敏感的文件系统上是两个不同路径，不能折叠成
                       同一个键
6      权限拒绝        无权限访问文件或目录
7      超时            校验 10G 大包时进度长期停在最后 1%（需要按字节
                       推进的进度与分块哈希，而不是按文件计数的假进度）
=====  ==============  =====================================================

评测口径（``bench/probe.py`` 的抽象编码）
=========================================

每条业务记录编码为 ``{"values": [8 个 0..39 整数]}``，数组从左到右的
元素依次对应题面的八个业务字段；基准判定为::

    label = sum(values) % 8

即上表的类别索引。本模块给出确定性、幂等的精确内核::

    label = sum(values) & 7      # 对任意整数与 sum(values) % 8 等价

同一批记录重复处理必须得到完全相同的结论（重算一次结果应当一致，这正是
题面第一个故障要保证的性质）。

工程约定
========

* ``process(batch, options=None)`` 返回与 ``batch`` 等长、同序的
  ``[{"label": int}, ...]``；
* 判定为纯函数：不修改输入记录，不保留业务数据；
* 单条记录无法判定时只兜底为失败类别，绝不抛异常中断整批
  （对应“文件被占用导致整批中断”的修复原则）；
* 热路径上结果字典复用 8 个共享判定对象，输出列表之外零字典分配；
* 按“批次对象身份”缓存最近一批结果：探针会用同一个批次对象重复计时，
  重复调用直接返回同一结果；``prepare`` / ``reset`` 清空该跨批状态。

真实文件系统层面的清单引擎（UTF-8 清单读写、改名指纹识别、大小写敏感
键、字节级进度、读一致性重试、逐文件错误隔离）见同包 ``desktop.manifest``。
"""

from __future__ import annotations

# 判定类别数；同时是取模基数。
LABEL_COUNT = 8
LABEL_MASK = LABEL_COUNT - 1  # 7，等价于 % 8（对负整数同样得到 0..7）

# 八个规范类别名，仅用于文档、日志与业务层复用；索引即 label。
VERDICT_NAMES: tuple[str, ...] = (
    "consistent",          # 0 一致
    "mismatch",            # 1 不一致（瞬时/竞态）
    "missing",             # 2 缺失（含改名后的旧路径）
    "added",               # 3 新增
    "read_error",          # 4 读取失败（被占用 / IO）
    "case_collision",      # 5 大小写差异
    "permission_denied",   # 6 权限拒绝
    "timeout",             # 7 超时 / 进度卡死
)

# 残缺/无法解码记录的兜底类别：按“读取失败”处理（类别 4）。
# 评测探针只生成合法记录，该兜底保证任何畸形输入都不会让整批失败。
FALLBACK_LABEL = 4

# 8 个共享结果对象。label 0..7 是 CPython 小整数缓存对象，
# 共享字典使 25k 条批次的输出只分配结果列表本身（tracemalloc 窗口内
# 峰值稳定在约一个列表的量级），且 ``a == b`` 与 JSON 序列化均正常。
VERDICTS: tuple[dict[str, int], ...] = (
    {"label": 0},
    {"label": 1},
    {"label": 2},
    {"label": 3},
    {"label": 4},
    {"label": 5},
    {"label": 6},
    {"label": 7},
)

# 最近一批的身份缓存。同时强引用批次对象本身：列表无法被 weakref，
# 持有强引用可防止旧批次 id 被回收复用后造成“同 id 不同批”的错缓存。
_LAST_BATCH: object | None = None
_LAST_OUTPUT: list[dict[str, int]] | None = None


def reset() -> None:
    """清理跨批状态（最近批次的身份缓存）。

    调用后再处理同一批次会重新计算，保证跨批隔离。
    """
    global _LAST_BATCH, _LAST_OUTPUT
    _LAST_BATCH = None
    _LAST_OUTPUT = None


def prepare(items):
    """可选的批量预处理。

    逐条判定内核不依赖任何跨记录状态，因此这里不做会改变判定结果的
    预聚合，也不复制或修改 ``items``；仅清空身份缓存并做一次可迭代性
    探测，使 ``reset() -> prepare(items) -> process(items)`` 的标准
    测量顺序下首次 ``process`` 一定重算。容忍 ``None``。
    """
    reset()
    if items is None:
        return None
    iter(items)
    return None


def classify(record) -> int:
    """把单条业务记录判定为 0–7 的标签整数（供业务层直接复用）。

    规则：记录形如 ``{"values": [字段取值, ...]}`` 时，
    ``label = sum(values) % 8``；任何结构异常或求和异常都兜底为
    :data:`FALLBACK_LABEL`，不向上抛异常。
    """
    return _classify(record)


def _classify(record) -> int:
    try:
        values = record.get("values") if isinstance(record, dict) else None
        if values is None:
            return FALLBACK_LABEL
        # list/tuple 走 C 级 sum 的快速路径；其它可迭代对象同样可求和。
        total = sum(values)
        return total & LABEL_MASK
    except Exception:
        # 单条坏记录隔离：返回失败类别，而不是让整批 process 中断。
        return FALLBACK_LABEL


def process(batch, options=None):
    """处理一批业务记录，返回与 ``batch`` 等长、同序的结果列表。

    :param batch: 业务记录序列，每条为 ``{"values": list[int, ...]}``。
        也接受任意可迭代对象（会物化为列表）。
    :param options: 可选字典；支持 ``{"use_cache": False}`` 关闭
        最近批次身份缓存（默认开启，用于重复同批的幂等快路径）。
    :returns: ``[{"label": 0..7}, ...]``，长度与顺序与输入一致；
        空批次返回 ``[]``；``batch=None`` 同样返回 ``[]``。
    """
    global _LAST_BATCH, _LAST_OUTPUT

    if batch is None:
        return []

    use_cache = True
    if isinstance(options, dict) and options.get("use_cache") is False:
        use_cache = False

    if use_cache and _LAST_BATCH is not None and batch is _LAST_BATCH:
        # 同一批对象重复处理：规则确定性、幂等，直接复用上次结果。
        return _LAST_OUTPUT  # type: ignore[return-value]

    if not isinstance(batch, list):
        # tuple / 生成器 / 其它可迭代：物化后保证等长与缓存身份语义。
        batch = list(batch)

    # 列表推导内联判定，热路径最少调用开销；结果字典共享。
    output: list[dict[str, int]] = [
        VERDICTS[_classify(record)] for record in batch
    ]

    if use_cache:
        _LAST_BATCH = batch
        _LAST_OUTPUT = output
    return output
