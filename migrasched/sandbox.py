"""真实磁盘沙箱。

所有“传输”都是对真实文件的读写, 完整性校验是对真实字节做 SHA-256;
带宽由上层令牌桶限速(按 tick 计量), 但文件落盘、原子改名、符号链接切换
都使用操作系统原语, 因此“半份目录不可见/不可切流”是可在文件系统层面验证的。

布局::

    <root>/source/<rel>                     源实例(旧容器)的目录树
    <root>/nodes/<node_id>/baseline/<dir_id>/  目标节点自带的温缓存/基线
    <root>/nodes/<node_id>/staging/<job>/<dir_id>/  迁移暂存(含 .part 半成品)
    <root>/nodes/<node_id>/releases/<rel_id>/<rel>   已校验、待切换的完整发布
    <root>/nodes/<node_id>/live -> releases/<rel_id> 新实例的挂载根(原子切换)
"""
from __future__ import annotations

import hashlib
import os
import shutil
import tempfile
import uuid
from pathlib import Path
from typing import Optional

from .model import FileRecord, Manifest, ReuseBreakdown


CHUNK = 256 * 1024
PART_SUFFIX = ".part"
RELEASE_META = "RELEASE.json"


def sha256_file(path: Path, buf_size: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(buf_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def scan_manifest(root: Path, dir_id: str, tick: int) -> Manifest:
    """扫描目录, 生成文件哈希清单(忽略 .part 半成品与元数据)。"""
    manifest = Manifest(dir_id=dir_id, tick=tick)
    if not root.exists():
        return manifest
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        name = path.name
        if name.endswith(PART_SUFFIX) or name == RELEASE_META or name.startswith(".migration-"):
            continue
        rel = path.relative_to(root).as_posix()
        manifest.files[rel] = FileRecord(
            rel=rel, size=path.stat().st_size, sha256=sha256_file(path)
        )
    return manifest


def count_part_files(root: Path) -> int:
    if not root.exists():
        return 0
    return sum(1 for p in root.rglob(f"*{PART_SUFFIX}") if p.is_file())


def link_or_copy(src: Path, dst: Path) -> None:
    """把缓存文件放到暂存区: 优先硬链接(零拷贝、不占迁移带宽), 失败则本地复制。"""
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.exists() or dst.is_symlink():
        dst.unlink()
    try:
        os.link(src, dst)
    except OSError:
        shutil.copyfile(src, dst)


def atomic_replace_file(src_part: Path, dst_final: Path) -> None:
    """同文件系统内原子地把完成校验的 .part 改名为正式文件。"""
    dst_final.parent.mkdir(parents=True, exist_ok=True)
    os.replace(src_part, dst_final)


def atomic_rename_dir(src_dir: Path, dst_dir: Path) -> None:
    """目录级原子改名(同盘), 目标必须不存在。"""
    dst_dir.parent.mkdir(parents=True, exist_ok=True)
    if dst_dir.exists():
        # 发布目录是新生成的 release id, 正常不会冲突; 冲突则先清理旧空壳
        shutil.rmtree(dst_dir)
    os.rename(src_dir, dst_dir)


def atomic_switch_symlink(link_path: Path, target_dir: Path) -> None:
    """原子切换符号链接: 先建临时链接再 os.replace, 读者要么看到旧版本要么新版本。"""
    link_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = link_path.parent / f".live.tmp-{uuid.uuid4().hex}"
    if tmp.exists() or tmp.is_symlink():
        tmp.unlink()
    tmp.symlink_to(target_dir.resolve())
    os.replace(tmp, link_path)


class Sandbox:
    """整个仿真的文件系统根。"""

    def __init__(self, root: Optional[str | Path] = None):
        self.root = Path(root) if root else Path(
            tempfile.mkdtemp(prefix="migrasched-sandbox-")
        )
        self.source_root = self.root / "source"
        self.nodes_root = self.root / "nodes"
        self.source_root.mkdir(parents=True, exist_ok=True)
        self.nodes_root.mkdir(parents=True, exist_ok=True)

    # ---- 路径约定 ----
    def source_dir(self, rel: str) -> Path:
        return self.source_root / rel

    def node_root(self, node_id: str) -> Path:
        return self.nodes_root / node_id

    def baseline_dir(self, node_id: str, dir_id: str) -> Path:
        return self.node_root(node_id) / "baseline" / dir_id

    def staging_dir(self, node_id: str, job_id: str, dir_id: str) -> Path:
        return self.node_root(node_id) / "staging" / job_id / dir_id

    def releases_dir(self, node_id: str, release_id: str) -> Path:
        return self.node_root(node_id) / "releases" / release_id

    def live_link(self, node_id: str) -> Path:
        return self.node_root(node_id) / "live"

    # ---- 缓存复用核算 ----
    @staticmethod
    def _matching(manifest: Manifest, cache_root: Path) -> dict[str, FileRecord]:
        if not cache_root.exists():
            return {}
        cache_manifest = scan_manifest(cache_root, "cache", 0)
        matched: dict[str, FileRecord] = {}
        for rel, rec in manifest.files.items():
            cand = cache_manifest.files.get(rel)
            if cand is not None and cand.size == rec.size and cand.sha256 == rec.sha256:
                matched[rel] = rec
        return matched

    def reuse_breakdown(
        self,
        node_id: str,
        job_id: str,
        dir_id: str,
        source_rel: str,
        current_manifest: Manifest,
        has_baseline: bool,
    ) -> ReuseBreakdown:
        """按“恢复后仍与最新源一致”计算可复用缓存。

        优先级: 作业暂存区中已传完并校验的文件(更早的预拷贝轮次) >
        节点温缓存基线。两者都按 (路径, 大小, SHA-256) 三重匹配,
        内容变过的文件绝不会被当作可复用。
        """
        staging = self.staging_dir(node_id, job_id, dir_id)
        baseline = self.baseline_dir(node_id, dir_id) if has_baseline else None

        staging_match = self._matching(current_manifest, staging)
        if baseline is not None:
            baseline_match_all = self._matching(current_manifest, baseline)
        else:
            baseline_match_all = {}

        staging_rels = set(staging_match)
        baseline_rels = {r for r in baseline_match_all if r not in staging_rels}

        rb = ReuseBreakdown(
            dir_id=dir_id,
            source_bytes=current_manifest.total_bytes(),
            source_files=len(current_manifest.files),
            staging_reuse_files=len(staging_rels),
            staging_reuse_bytes=sum(current_manifest.files[r].size for r in staging_rels),
            baseline_reuse_files=len(baseline_rels),
            baseline_reuse_bytes=sum(
                current_manifest.files[r].size for r in baseline_rels
            ),
            partial_parts=count_part_files(staging),
        )
        rb.delta_bytes = rb.source_bytes - rb.reusable_bytes
        return rb
