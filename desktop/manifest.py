"""交付文件哈希清单引擎：生成 / 校验 / 改名识别 / 进度与错误隔离。

本模块是题面七个故障的真实文件系统修复实现，与 ``desktop.pipeline`` 的
抽象判定契约互补：``pipeline.process`` 负责评测口径的 0–7 标签内核，
本模块负责在真实目录上落地清单工具的正确行为。

七个问题与修复对照
------------------
1. 校验报不一致、重算又一致（读到正在写入的半截文件 / 读取竞态）：
   :func:`hash_file` 在读取前后各 ``fstat`` 一次，比对
   (dev, inode, size, mtime_ns, ctime_ns)；读取期间文件发生变化则由
   :func:`hash_stable` 重试，直到拿到一次“读取区间内文件稳定”的摘要，
   不再把瞬时半截数据误报为不一致。
2. 改名文件在清单里显示缺失：校验时除“路径不存在 -> missing”外，
   再按 ``size + 摘要`` 在磁盘上找内容指纹相同的新路径，识别为
   ``renamed`` 并给出新路径（:func:`verify_manifest`）。
3. 新增文件被报成不一致：磁盘扫描得到清单未登记的精确相对路径，
   一律归类为 ``added``，绝不进入 mismatch。
4. 大小写不同的目录被当成同一个：清单键与磁盘键始终使用**精确的**
   POSIX 相对路径，不做 ``lower()/normcase`` 折叠；同时对
   case-fold 同组的键做显式碰撞检测；若两个不同大小写键解析到同一
   inode（大小写不敏感文件系统），标记 ``case_collision`` 而非静默合并。
5. 中文路径读出来是问号：清单一律以 **UTF-8** 写入
   （``ensure_ascii=False``）、以 ``utf-8-sig`` 读取，路径按 Unicode
   原样往返；不经过 locale 相关的外部命令解析。
6. 10G 包进度卡在最后 1%：进度按**字节**推进，分块哈希的每个 chunk
   都回调，聚合器单调不减并在结束时精确到 100%；不存在“按文件个数”
   导致最后一个大文件长期停在 99% 的问题。
7. 文件被别的程序占用导致整批中断：每个条目独立 try/except，
   ``PermissionError`` -> ``permission_denied``，其它 ``OSError``
   （占用/IO/路径是目录等）-> ``read_error``，记录原因后继续处理
   后续条目，整批不中断。

仅使用 Python 标准库。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import stat
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterable

#: 默认分块 1 MiB：大文件也能给出细粒度字节进度。
DEFAULT_CHUNK_SIZE = 1 << 20

#: 稳定哈希重试次数（首次 + retries 次）。
DEFAULT_STABLE_RETRIES = 4

#: 重试前的短暂退避（秒），给正在写入的程序收尾时间。
DEFAULT_RETRY_DELAY = 0.02

MANIFEST_VERSION = 1
DEFAULT_MANIFEST_NAME = "manifest.json"

#: 状态 -> 评测八类标签（与 desktop.pipeline.VERDICT_NAMES 对齐）。
STATUS_LABEL: dict[str, int] = {
    "ok": 0,
    "mismatch": 1,
    "renamed": 2,        # 缺失类的细分：旧路径没了，但内容在新路径
    "missing": 2,
    "added": 3,
    "read_error": 4,
    "case_collision": 5,
    "permission_denied": 6,
    "timeout": 7,
    "unstable": 1,       # 持续变化、无法取得稳定摘要，按不一致处理
}

#: 会让整次校验“不通过”的状态（added/renamed/case-fold 提示不算失败）。
FAIL_STATUSES = frozenset(
    {"mismatch", "missing", "read_error", "permission_denied",
     "case_collision", "timeout", "unstable"}
)

#: 扫描时默认跳过的目录名。
DEFAULT_SKIP_DIRS = frozenset({".git", "__pycache__", ".hg", ".svn"})


class ManifestError(Exception):
    """清单文件不存在、格式错误或无法解析。"""


class FileUnstable(Exception):
    """多次重试后仍无法在一次读取区间内取得稳定的文件摘要。"""


# ---------------------------------------------------------------------------
# 进度
# ---------------------------------------------------------------------------

ProgressCallback = Callable[[int, int, float, str], None]


class ByteProgress:
    """单调不减的字节进度聚合器。

    ``update(done_bytes)`` 接受“到目前为止已处理的绝对字节数”，内部
    钳制到 ``[0, total]`` 并保证回调的百分比单调；``finish()`` 保证
    最终一定发出 100%（修复“卡在最后百分之一”）。
    """

    def __init__(self, total: int, callback: ProgressCallback | None = None,
                 label: str = ""):
        self.total = max(int(total or 0), 1)
        self.callback = callback
        self.label = label
        self.done = 0
        self._last_pct = -1.0

    def update(self, done: int, path: str = "") -> float:
        if done > self.done:
            self.done = min(int(done), self.total)
        pct = 100.0 * self.done / self.total
        if pct < self._last_pct:  # 防御性：任何调用顺序都不允许回退
            pct = self._last_pct
        self._last_pct = pct
        if self.callback is not None:
            self.callback(self.done, self.total, pct, path or self.label)
        return pct

    def advance(self, delta: int, path: str = "") -> float:
        return self.update(self.done + max(int(delta), 0), path)

    def finish(self, path: str = "") -> float:
        self.done = self.total
        self._last_pct = 100.0
        if self.callback is not None:
            self.callback(self.total, self.total, 100.0, path or self.label)
        return 100.0


def console_progress(done: int, total: int, pct: float, path: str) -> None:
    """默认控制台进度条（写到 stderr，不污染 stdout 的 JSON 输出）。"""
    width = 32
    filled = int(width * pct / 100.0)
    bar = "#" * filled + "-" * (width - filled)
    name = path if len(path) <= 48 else "..." + path[-45:]
    sys.stderr.write(f"\r[{bar}] {pct:6.2f}% {done / 1e6:9.1f}/"
                     f"{total / 1e6:.1f} MB {name}")
    sys.stderr.flush()
    if pct >= 100.0:
        sys.stderr.write("\n")
        sys.stderr.flush()


# ---------------------------------------------------------------------------
# 哈希（带读一致性检测）
# ---------------------------------------------------------------------------

def _stat_signature(st: os.stat_result) -> tuple:
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)


def hash_file(path: str | os.PathLike, algo: str = "sha256",
              chunk_size: int = DEFAULT_CHUNK_SIZE,
              progress: Callable[[int, int, str], None] | None = None
              ) -> tuple[str, tuple, tuple, int]:
    """分块哈希单个文件。

    返回 ``(hexdigest, stat_before, stat_after, bytes_read)``。
    ``progress(done_in_this_call, file_size, path)`` 每个 chunk 触发一次，
    因此大文件的进度在文件内部即可推进。读取前后的 stat 签名用于检测
    “读到一半文件被改写/追加”的竞态。
    """
    h = hashlib.new(algo)
    done = 0
    path = os.fspath(path)
    with open(path, "rb") as handle:
        before = _stat_signature(os.fstat(handle.fileno()))
        file_size = before[2]
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            h.update(chunk)
            done += len(chunk)
            if progress is not None:
                progress(done, file_size, path)
        after = _stat_signature(os.fstat(handle.fileno()))
    return h.hexdigest(), before, after, done


def hash_stable(path: str | os.PathLike, algo: str = "sha256",
                chunk_size: int = DEFAULT_CHUNK_SIZE,
                retries: int = DEFAULT_STABLE_RETRIES,
                retry_delay: float = DEFAULT_RETRY_DELAY,
                progress: Callable[[int, int, str], None] | None = None
                ) -> str:
    """返回一次“读取区间内文件保持稳定”的摘要；持续变化则抛
    :class:`FileUnstable`。

    这是修复“三个文件首次校验不一致、重算又一致”的关键：把重算动作
    内聚到同一次校验里，对读到半截数据的情况自动重试。
    """
    last_digest: str | None = None
    for attempt in range(retries + 1):
        digest, before, after, _ = hash_file(
            path, algo=algo, chunk_size=chunk_size, progress=progress)
        if before == after:
            return digest
        last_digest = digest
        if attempt < retries and retry_delay:
            time.sleep(retry_delay)
    raise FileUnstable(f"文件在多次读取期间持续变化: {os.fspath(path)}"
                       f"（最后摘要 {last_digest}）")


# ---------------------------------------------------------------------------
# 清单读写（UTF-8，中文路径原样）
# ---------------------------------------------------------------------------

def build_manifest(root: str | os.PathLike,
                    manifest_path: str | os.PathLike | None = None,
                    algo: str = "sha256",
                    chunk_size: int = DEFAULT_CHUNK_SIZE,
                    progress: ProgressCallback | None = None,
                    skip_dirs: Iterable[str] = DEFAULT_SKIP_DIRS
                    ) -> dict:
    """扫描 ``root`` 下全部交付文件，计算哈希并写出 UTF-8 JSON 清单。

    路径以相对 ``root`` 的 POSIX 形式、保留原始大小写存储。清单先写
    临时文件再原子替换，避免写出一半的清单被后续校验读到。
    """
    root = Path(root).expanduser().resolve()
    if not root.is_dir():
        raise ManifestError(f"清单根目录不存在或不是目录: {root}")

    if manifest_path is None:
        manifest_path = root / DEFAULT_MANIFEST_NAME
    manifest_path = Path(manifest_path).expanduser()
    if not manifest_path.is_absolute():
        manifest_path = (Path.cwd() / manifest_path).resolve()
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_resolved = manifest_path.resolve()

    skip = set(skip_dirs)
    infos: list[dict] = []
    total_bytes = 0
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(d for d in dirnames if d not in skip)
        for name in sorted(filenames):
            full = Path(dirpath) / name
            try:
                st = full.stat()
            except OSError:
                continue
            if not os.path.isfile(full):
                continue
            if full.resolve() == manifest_resolved:
                continue
            rel = full.relative_to(root).as_posix()
            infos.append({"path": rel, "size": st.st_size,
                          "mtime_ns": st.st_mtime_ns})
            total_bytes += st.st_size

    tracker = ByteProgress(total_bytes, progress, label="build")

    entries: list[dict] = []
    byte_base = 0
    for info in infos:
        full = root / info["path"]
        try:
            digest = hash_stable(
                full, algo=algo, chunk_size=chunk_size,
                progress=lambda d, s, p, b=byte_base: tracker.update(b + d, p))
        except (OSError, FileUnstable) as exc:
            # 构建清单时单个文件不可读也不拖垮整批：登记一条错误占位，
            # 让清单生成结果显式暴露问题（校验时会再次分类）。
            entries.append({
                "path": info["path"], "size": info["size"],
                "mtime_ns": info["mtime_ns"], "algorithm": algo,
                "sha256": None, "error": f"{type(exc).__name__}: {exc}",
            })
        else:
            entries.append({
                "path": info["path"], "size": info["size"],
                "mtime_ns": info["mtime_ns"], "algorithm": algo,
                "sha256": digest,
            })
        byte_base += info["size"]
        tracker.update(byte_base, info["path"])
    tracker.finish()

    manifest = {
        "version": MANIFEST_VERSION,
        "algorithm": algo,
        # 记录生成时的绝对根目录：清单可以放在根目录之外（如交付包旁边），
        # 校验时未显式给 --root 也能定位；显式 root 参数始终优先。
        "root": str(root),
        "root_rel": ".",
        "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "encoding": "utf-8",
        "files": entries,
    }
    _write_manifest(manifest_path, manifest)
    return manifest


def _write_manifest(path: Path, manifest: dict) -> None:
    """以 UTF-8 + 不转义非 ASCII 写入 JSON，并原子替换。"""
    tmp = path.with_name(path.name + ".tmp")
    data = json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=False)
    with open(tmp, "w", encoding="utf-8", newline="\n") as handle:
        handle.write(data)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)


def load_manifest(source: str | os.PathLike | dict) -> dict:
    """读取清单；路径按 UTF-8（兼容带 BOM）解码，中文路径原样还原。"""
    if isinstance(source, dict):
        return source
    path = Path(os.fspath(source)).expanduser()
    try:
        text = path.read_text(encoding="utf-8-sig")
    except FileNotFoundError as exc:
        raise ManifestError(f"清单文件不存在: {path}") from exc
    except OSError as exc:
        raise ManifestError(f"清单文件无法读取: {path}: {exc}") from exc
    try:
        manifest = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ManifestError(f"清单 JSON 解析失败 {path}: {exc}") from exc
    if not isinstance(manifest, dict) or not isinstance(manifest.get("files"), list):
        raise ManifestError(f"清单结构无效（缺少 files 列表）: {path}")
    return manifest


# ---------------------------------------------------------------------------
# 校验结果
# ---------------------------------------------------------------------------

@dataclass
class FileResult:
    path: str
    status: str
    label: int
    expected_sha256: str | None = None
    actual_sha256: str | None = None
    size: int | None = None
    renamed_to: str | None = None
    error: str | None = None

    def to_dict(self) -> dict:
        return {
            "path": self.path, "status": self.status, "label": self.label,
            "expected_sha256": self.expected_sha256,
            "actual_sha256": self.actual_sha256, "size": self.size,
            "renamed_to": self.renamed_to, "error": self.error,
        }


@dataclass
class VerifyReport:
    manifest_path: str | None
    root: str
    results: list[FileResult] = field(default_factory=list)
    added: list[FileResult] = field(default_factory=list)
    case_collisions: list[list[str]] = field(default_factory=list)
    progress_final: float = 0.0

    @property
    def counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for r in self.results + self.added:
            counts[r.status] = counts.get(r.status, 0) + 1
        return dict(sorted(counts.items()))

    @property
    def ok(self) -> bool:
        return not any(r.status in FAIL_STATUSES for r in self.results + self.added)

    def labels(self) -> list[int]:
        """与 process(batch) 同构的等长标签序列（清单条目顺序 + 新增）。"""
        return [r.label for r in self.results + self.added]

    def to_dict(self) -> dict:
        return {
            "manifest_path": self.manifest_path,
            "root": self.root,
            "ok": self.ok,
            "counts": self.counts,
            "case_collisions": self.case_collisions,
            "progress_final": self.progress_final,
            "results": [r.to_dict() for r in self.results],
            "added": [r.to_dict() for r in self.added],
        }


def _scan_disk(root: Path, skip_dirs: frozenset[str],
               exclude_resolved: set[Path]) -> dict[str, tuple[Path, int]]:
    """返回 {精确 POSIX 相对路径: (绝对路径, size)}，键保留原始大小写。"""
    found: dict[str, tuple[Path, int]] = {}
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(d for d in dirnames if d not in skip_dirs)
        for name in sorted(filenames):
            full = Path(dirpath) / name
            try:
                if full.resolve() in exclude_resolved:
                    continue
                st = full.stat()
            except OSError:
                continue
            if not os.path.isfile(full):
                continue
            rel = full.relative_to(root).as_posix()
            found[rel] = (full, st.st_size)
    return found


def verify_manifest(source: str | os.PathLike | dict,
                    root: str | os.PathLike | None = None,
                    algo: str | None = None,
                    chunk_size: int = DEFAULT_CHUNK_SIZE,
                    detect_renames: bool = True,
                    detect_case: bool = True,
                    progress: ProgressCallback | None = None,
                    skip_dirs: Iterable[str] = DEFAULT_SKIP_DIRS,
                    stable_retries: int = DEFAULT_STABLE_RETRIES,
                    retry_delay: float = DEFAULT_RETRY_DELAY,
                    mismatch_rechecks: int = 1
                    ) -> VerifyReport:
    """按清单校验目录，返回 :class:`VerifyReport`。

    每个清单条目独立处理：任何单文件错误都记录为对应状态并继续；
    磁盘上未登记的文件归类 ``added``；缺失条目尝试按内容指纹识别改名；
    所有路径键大小写敏感。
    """
    manifest = load_manifest(source)
    manifest_path = source if isinstance(source, (str, os.PathLike)) else None
    if algo is None:
        algo = str(manifest.get("algorithm") or "sha256")

    if root is not None:
        root = Path(root).expanduser().resolve()
    else:
        recorded = manifest.get("root")
        if isinstance(recorded, str) and recorded and Path(recorded).is_dir():
            # 清单生成时记录的根目录仍然存在 -> 直接使用（支持清单在包外）。
            root = Path(recorded).expanduser().resolve()
        elif manifest_path is not None:
            # 常规约定：清单放在交付根目录内，其父目录即根。
            root = Path(os.fspath(manifest_path)).expanduser().resolve().parent
        else:
            root = Path.cwd()
    if not root.is_dir():
        raise ManifestError(f"校验根目录不存在或不是目录: {root}")

    exclude_resolved: set[Path] = set()
    if manifest_path is not None:
        try:
            exclude_resolved.add(Path(os.fspath(manifest_path)).expanduser().resolve())
        except OSError:
            pass

    entries = manifest["files"]
    total_bytes = 0
    for e in entries:
        size = e.get("size")
        if isinstance(size, int):
            total_bytes += size
    tracker = ByteProgress(total_bytes, progress, label="verify")

    report = VerifyReport(
        manifest_path=os.fspath(manifest_path) if manifest_path is not None else None,
        root=str(root),
    )

    disk = _scan_disk(root, frozenset(skip_dirs), exclude_resolved)
    disk_keys = set(disk)
    manifest_keys = [str(e.get("path", "")) for e in entries]
    manifest_key_set = set(manifest_keys)

    missing: list[tuple[dict, str]] = []
    accounted_disk: set[str] = set()
    byte_base = 0

    for entry, key in zip(entries, manifest_keys):
        expected = entry.get("sha256")
        expected_size = entry.get("size") if isinstance(entry.get("size"), int) else None
        entry_size = expected_size or 0
        target = root / key

        def _entry_progress(done_in_file: int, file_size: int, p: str,
                            base: int = byte_base) -> None:
            tracker.update(base + done_in_file, p)

        try:
            # 直接 stat 目标路径：区分“不存在 / 权限拒绝 / 路径是目录”，
            # 不能只依赖磁盘扫描表（扫描只收录普通文件）。
            st = target.stat()
            if stat.S_ISDIR(st.st_mode):
                raise IsADirectoryError(f"清单路径是目录: {key}")
            digest = None
            actual_size = st.st_size
            # 不一致时做有界自动重算：题面“报不一致、重算又一致”多由
            # 交付端仍在写入造成；在同一次校验内重试到稳定/匹配，避免
            # 把瞬时竞态误报给用户。真正被篡改的文件重算后仍不一致。
            for recheck in range(mismatch_rechecks + 1):
                cur = target.stat()
                actual_size = cur.st_size
                digest = hash_stable(
                    target, algo=algo, chunk_size=chunk_size,
                    retries=stable_retries, retry_delay=retry_delay,
                    progress=_entry_progress)
                size_ok = expected_size is None or actual_size == expected_size
                if expected is None or (digest == expected and size_ok):
                    break
                if recheck < mismatch_rechecks:
                    time.sleep(retry_delay)
            accounted_disk.add(key)
        except PermissionError as exc:
            report.results.append(FileResult(
                path=key, status="permission_denied",
                label=STATUS_LABEL["permission_denied"],
                expected_sha256=expected, size=expected_size,
                error=f"PermissionError: {exc}"))
        except FileUnstable as exc:
            report.results.append(FileResult(
                path=key, status="unstable", label=STATUS_LABEL["unstable"],
                expected_sha256=expected, size=expected_size, error=str(exc)))
        except FileNotFoundError:
            report.results.append(FileResult(
                path=key, status="missing", label=STATUS_LABEL["missing"],
                expected_sha256=expected, size=expected_size,
                error="清单路径不存在"))
            missing.append((entry, key))
        except OSError as exc:
            # 占用 / IO / 路径类型错误等：单文件隔离，整批继续。
            report.results.append(FileResult(
                path=key, status="read_error", label=STATUS_LABEL["read_error"],
                expected_sha256=expected, size=expected_size,
                error=f"{type(exc).__name__}: {exc}"))
        else:
            size_ok = expected_size is None or actual_size == expected_size
            if expected is not None and digest == expected and size_ok:
                status = "ok"
                error = None
            elif not size_ok and expected is not None and digest == expected:
                # 摘要相同但尺寸字段不符（元数据损坏/截断记录），仍判不一致。
                status = "mismatch"
                error = (f"尺寸不一致: 清单 {expected_size} / 磁盘 {actual_size}")
            else:
                status = "mismatch"
                error = None if expected is None else "哈希不一致"
            report.results.append(FileResult(
                path=key, status=status, label=STATUS_LABEL[status],
                expected_sha256=expected, actual_sha256=digest,
                size=actual_size, error=error))
        finally:
            byte_base += entry_size or 0
            tracker.update(byte_base, key)

    # --- 改名识别：缺失条目按 尺寸+内容指纹 在磁盘候选中找新路径 ----------
    rename_targets: set[str] = set()
    if detect_renames and missing:
        # 只对尺寸匹配的候选文件计算哈希，避免为改名识别哈希整个大包。
        size_to_missing: dict[int, list[tuple[dict, str]]] = {}
        for e, key in missing:
            if isinstance(e.get("size"), int):
                size_to_missing.setdefault(e["size"], []).append((e, key))
        for rel, (full, size) in disk.items():
            if rel in accounted_disk or rel in rename_targets:
                continue
            candidates = size_to_missing.get(size)
            if not candidates:
                continue
            try:
                digest = hash_stable(full, algo=algo, chunk_size=chunk_size,
                                     retries=stable_retries,
                                     retry_delay=retry_delay)
            except OSError:
                continue
            for e, old_key in candidates:
                if e.get("sha256") and digest == e["sha256"]:
                    rename_targets.add(rel)
                    for r in report.results:
                        if r.path == old_key and r.status == "missing":
                            r.status = "renamed"
                            r.label = STATUS_LABEL["renamed"]
                            r.renamed_to = rel
                            r.actual_sha256 = digest
                            r.error = None
                    break

    # --- 新增文件：磁盘有、清单没有（且不是改名目标） ----------------------
    for rel in sorted(disk_keys - manifest_key_set - rename_targets):
        full, size = disk[rel]
        report.added.append(FileResult(
            path=rel, status="added", label=STATUS_LABEL["added"], size=size))

    # --- 大小写碰撞显式检测（键本身永不折叠） ------------------------------
    if detect_case:
        groups: dict[str, set[str]] = {}
        for key in manifest_key_set | disk_keys:
            groups.setdefault(key.casefold(), set()).add(key)
        for folded, keys in sorted(groups.items()):
            if len(keys) < 2:
                continue
            ordered = sorted(keys)
            report.case_collisions.append(ordered)
            # 若不同大小写键在 OS 层解析到同一 inode，说明文件系统折叠了
            # 大小写（如 Windows/DrvFs），这才是真正的“被当成同一个”。
            inodes: set[tuple] = set()
            same_inode = True
            for key in ordered:
                try:
                    st = (root / key).stat()
                    inodes.add((st.st_dev, st.st_ino))
                except OSError:
                    same_inode = False
                    break
            if same_inode and len(inodes) == 1:
                # 该组内的清单条目无论此前判成 ok 还是 mismatch，根因都是
                # 路径大小写在当前文件系统上坍缩，统一改判 case_collision。
                for r in report.results:
                    if r.path in keys:
                        r.status = "case_collision"
                        r.label = STATUS_LABEL["case_collision"]
                        r.error = ("不同大小写路径解析到同一文件"
                                   "（大小写不敏感文件系统），清单键必须保持精确大小写")

    report.progress_final = tracker.finish()
    return report


# ---------------------------------------------------------------------------
# 命令行
# ---------------------------------------------------------------------------

def _build_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="交付文件哈希清单工具")
    sub = parser.add_subparsers(dest="command", required=True)

    p_build = sub.add_parser("build", help="扫描目录并生成 UTF-8 哈希清单")
    p_build.add_argument("root", help="交付文件根目录")
    p_build.add_argument("-o", "--output", default=None, help="清单输出路径")
    p_build.add_argument("--algo", default="sha256")
    p_build.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE)
    p_build.add_argument("--quiet", action="store_true")

    p_verify = sub.add_parser("verify", help="按清单校验目录")
    p_verify.add_argument("manifest", help="清单 JSON 路径")
    p_verify.add_argument("--root", default=None, help="覆盖清单根目录")
    p_verify.add_argument("--algo", default=None)
    p_verify.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE)
    p_verify.add_argument("--no-renames", action="store_true")
    p_verify.add_argument("--no-case-check", action="store_true")
    p_verify.add_argument("--quiet", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    # 中文输出在任何 locale 下都按 UTF-8 写出（清单文件本身始终 UTF-8）。
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[attr-defined]
        except (AttributeError, ValueError):
            pass

    args = _build_args(argv)
    progress = None if args.quiet else console_progress

    if args.command == "build":
        out = args.output or str(Path(args.root) / DEFAULT_MANIFEST_NAME)
        manifest = build_manifest(
            args.root, manifest_path=out, algo=args.algo,
            chunk_size=args.chunk_size, progress=progress)
        print(f"已生成清单: {out}（{len(manifest['files'])} 个文件, "
              f"算法 {manifest['algorithm']}，UTF-8）")
        return 0

    report = verify_manifest(
        args.manifest, root=args.root, algo=args.algo,
        chunk_size=args.chunk_size, detect_renames=not args.no_renames,
        detect_case=not args.no_case_check, progress=progress)
    data = report.to_dict()
    print(json.dumps(data, ensure_ascii=False, indent=2))
    if report.ok:
        # 状态摘要走 stderr，保证 stdout 始终是可被 json.load 直接消费的纯 JSON。
        print(f"校验通过：{report.counts}", file=sys.stderr)
        return 0
    print(f"校验发现问题：{report.counts}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
