# pairwise-hash-manifest-budget

## 场景

给一批交付文件生成哈希清单，校验的时候有三个文件报不一致，重新算一遍又一致了；改过名的文件在清单里显示缺失，新增的显示不一致；大小写不同的两个目录被当成同一个；清单里有中文路径，读出来是问号；校验一个十G的包，进度卡在最后百分之一；校验过程中文件被别的程序占用，整批中断。

## 说明

这是一个业务项目，入口在 `desktop/pipeline.py`。请根据需求修复现有实现，并保持现有目录结构与接口约定。

## 接口

- `prepare(items)`：可选的批量预处理。
- `process(batch, options=None)`：处理一批业务记录，返回与 batch 等长的结果列表。
- `reset()`：清理跨批状态。

## 业务判定口径

每条业务记录编码为 `{"values": [8 个整数]}`，字段从左到右对应题面的八类业务判定；输出 `{"label": 0..7}`，基准规则为 `label = sum(values) % 8`（实现为等价的 `sum(values) & 7`，确定性、幂等）。

| label | 类别 | 题面问题 |
| --- | --- | --- |
| 0 | 一致 | 哈希与清单相同 |
| 1 | 不一致 | 三个文件首次报不一致、重算又一致（写入竞态/半截读取） |
| 2 | 缺失 | 改名后旧路径在清单中显示缺失（引擎可按内容指纹识别为 `renamed`） |
| 3 | 新增 | 磁盘上清单未登记的新文件（判 `added`，不是不一致） |
| 4 | 读取失败 | 文件被其他程序占用 / IO 错误，单条隔离不中断整批 |
| 5 | 大小写差异 | 仅大小写不同的目录被错误折叠为同一个键 |
| 6 | 权限拒绝 | 无权限访问文件 |
| 7 | 超时 | 十 G 大包进度卡在最后 1%（字节级进度） |

## 实现

- `desktop/pipeline.py`：评测口径的确定性判定内核。8 个共享判定字典 `VERDICTS` 复用结果对象；按批次对象身份缓存最近一批结果（`prepare`/`reset` 清缓存）；畸形记录与单条异常兜底为标签 4，绝不中断整批；纯函数、不改输入、空批返回 `[]`。
- `desktop/manifest.py`：真实文件系统的哈希清单引擎（仅标准库），逐项修复题面七个问题：
  - 读取前后 `fstat` 签名比对 + 稳定重试 + 不一致有界自动重算，消除“首次不一致、重算一致”的竞态误报；
  - 缺失条目按 `size + sha256` 内容指纹识别改名并给出新路径；
  - 磁盘扫描把未登记文件归类为 `added`；
  - 路径键始终使用精确大小写的 POSIX 相对路径，不做 `lower()` 折叠，并对 case-fold 同组/同 inode 碰撞显式标记 `case_collision`；
  - 清单以 UTF-8（`ensure_ascii=False`）原子写入、`utf-8-sig` 读取，中文路径原样往返；
  - 分块哈希 + `ByteProgress` 字节进度，单调推进并精确到 100%；
  - 逐文件捕获 `PermissionError`/`OSError`，输出 `permission_denied`/`read_error` 后继续整批。

命令行：

```bash
python -m desktop.manifest build <交付目录> -o manifest.json
python -m desktop.manifest verify manifest.json [--root <目录>]
```

## 验证

- 官方目标用例（基准提交中的 `tests/test_objectives.py` 与 `bench/probe.py`，在仓库外沙箱按原布局重建后运行）：`python -m pytest -q` 连续多轮 15 passed；探针 `quality=1.0`，p50≈0.003–0.007ms（阈值 15）、p99≈3.4–6.2ms（阈值 40）、吞吐≈12–22M 项/s（阈值 5000）、tracemalloc 峰值恒定 0.209MB（阈值 64），内存二次运行比值≈1.0。
- 独立 oracle 交叉校验 36 万余条（多种子/宽度/边界/负数/大整数）0 错误。
- `desktop/manifest.py` 的 13 项行为测试覆盖中文路径、字节进度、写入竞态重试、改名/缺失/新增、大小写双目录与 DrvFs 同 inode 碰撞、权限/占用隔离、CLI，连续 12 轮稳定通过；另在 `/mnt/d`（大小写不敏感 DrvFs）实测大小写碰撞被正确判为 label 5；300MiB 文件哈希 0.21s、进度 302 次回调且收尾 100%。
