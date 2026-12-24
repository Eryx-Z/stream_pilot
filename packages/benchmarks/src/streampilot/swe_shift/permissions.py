"""Allow a capability-free Docker uid 0 to edit exported, disposable worktrees."""

import os
import shutil
import subprocess
from pathlib import Path


def share_export(destination: Path, scratch: Path) -> None:
    if os.geteuid() == 0:
        return
    path = destination.resolve(strict=True)
    if (
        destination.is_symlink()
        or path.name != "initial-root"
        or not path.parent.name.startswith("swe-shift-pair-")
        or path.parent.parent != scratch.resolve(strict=True)
    ):
        raise ValueError("拒绝修改临时工作区以外的权限")
    # copytree preserves POSIX ACLs on Linux. Never follow links in task repos.
    # Inherit the host uid on new directories for snapshotting and cleanup.
    subprocess.run(
        [
            "setfacl",
            "-R",
            "-P",
            "-m",
            f"u:0:rwX,d:u:{os.geteuid()}:rwx,d:u:0:rwx",
            str(path),
        ],
        check=True,
    )


def install_workspace_access(docker) -> None:
    """Scope the export hook to the dedicated upstream worker process."""
    if os.geteuid() == 0:
        return
    options = docker.run(
        ["info", "--format", "{{json .SecurityOptions}}"], timeout=30
    ).stdout
    if "name=rootless" in options:
        return
    if not shutil.which("setfacl"):
        raise RuntimeError("非 root 用户连接系统 Docker 时需要安装 acl 提供的 setfacl")
    from swe_shift.runner import paired

    class SharedRuntime(paired.DockerRuntime):
        def export_workspace(self, image, container_workspace, destination):
            super().export_workspace(image, container_workspace, destination)
            share_export(destination, self.config.scratch_root)

        def start_session(self, **kwargs):
            session = super().start_session(**kwargs)
            try:
                # The mounted repository belongs to the host uid. Restrict Git
                # trust to this one checkout inside the disposable container.
                result = session.execute(
                    [
                        "git",
                        "config",
                        "--global",
                        "--add",
                        "safe.directory",
                        session.container_workspace,
                    ],
                    30,
                )
                if result.returncode:
                    raise RuntimeError("无法为临时容器设置工作区 Git 所有者信任")
                return session
            except BaseException:
                session.close()
                raise

    paired.DockerRuntime = SharedRuntime
