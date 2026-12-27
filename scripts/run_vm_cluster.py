#!/usr/bin/env python3
"""Boot two disposable x86-64 Linux guests, then lose one during a real task."""

import argparse
from contextlib import ExitStack
from pathlib import Path
import re
import shutil
import subprocess
from tempfile import TemporaryDirectory

from demo_helpers import managed_process, start_server, until
from local_mysql import LocalMysql, ROOT
from prepare_vm import KERNEL, VM_ROOT
from run_multi_worker import require, wait_state


INIT = """#!/bin/busybox sh
set -e
/bin/busybox mount -t proc proc /proc
/bin/busybox mount -t sysfs sysfs /sys
/bin/busybox mount -t devtmpfs devtmpfs /dev
/bin/busybox insmod /e1000.ko
/bin/busybox ip link set lo up
/bin/busybox ip link set eth0 up
/bin/busybox ip addr add "$addr/24" dev eth0
echo "GUEST $node $addr boot=$(/bin/busybox cat /proc/sys/kernel/random/boot_id)"
exec /platform_worker "$gateway" "$rpcport" "$node" guest
"""


def ramdisk(work, root, build, version):
    tree = work / "guest"
    for sub in ("bin", "dev", "proc", "sys", "tmp"):
        (tree / sub).mkdir(parents=True)
    shutil.copy(root / "usr/bin/busybox", tree / "bin")
    # Package only our worker, its test binary and their runtime libraries.
    for name in ("platform_worker", "platform_regression"):
        exe = build / name
        shutil.copy(exe, tree)
        libraries = subprocess.check_output(["ldd", exe], text=True)
        for lib in re.findall(r"(/[^\s]+) \(0x", libraries):
            target = tree / lib.lstrip("/")
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(lib, target)
    module = root / f"lib/modules/{version}/kernel/drivers/net/ethernet/intel/e1000/e1000.ko.zst"
    with (tree / "e1000.ko").open("wb") as output:
        subprocess.run([root / "usr/bin/zstd", "-dc", module], check=True, stdout=output)
    (tree / "init").write_text(INIT)
    (tree / "init").chmod(0o755)
    archive = work / "initrd"
    paths = "".join(f"{p.relative_to(tree)}\n" for p in sorted(tree.rglob("*")))
    with archive.open("wb") as output:
        subprocess.run([root / "usr/bin/cpio", "--quiet", "-o", "-H", "newc"],
                       input=paths.encode(), cwd=tree, stdout=output, check=True)
    return archive


def boot(stack, work, root, version, archive, index, port):
    name = f"vm-{index}"
    subnet = f"10.0.{index + 10}"
    args = ["env", f"LD_LIBRARY_PATH={root}/usr/lib/x86_64-linux-gnu",
            f"QEMU_MODULE_DIR={root}/usr/lib/x86_64-linux-gnu/qemu",
            root / "usr/bin/qemu-system-x86_64", "-name", name, "-accel", "tcg",
            "-cpu", "max", "-m", "384", "-nodefaults", "-display", "none",
            "-L", root / "usr/share/qemu", "-bios", root / "usr/share/seabios/bios-256k.bin",
            "-serial", "stdio", "-no-reboot", "-kernel", root / f"boot/vmlinuz-{version}",
            "-initrd", archive, "-append",
            f"console=ttyS0 quiet panic=1 net.ifnames=0 node={name} addr={subnet}.15 gateway={subnet}.2 rpcport={port}",
            "-netdev", f"user,id=lan,net={subnet}.0/24",
            "-device", f"e1000,netdev=lan,romfile=,mac=52:54:00:12:34:0{index}"]
    return stack.enter_context(managed_process(args, work / f"{name}.log"))


def run(build, root, version, work):
    if not (root / f"boot/vmlinuz-{version}").is_file():
        raise SystemExit("Missing VM dependencies. Run python3 scripts/prepare_vm.py first.")
    archive = ramdisk(work, root, build, version)
    with LocalMysql(work / "mysql") as database, ExitStack() as stack:
        _, port, ctl = start_server(stack, build, database, work / "server.log")
        guests = {f"vm-{i}": boot(stack, work, root, version, archive, i, port) for i in (1, 2)}

        def online():
            require(all(proc.poll() is None for proc in guests.values()), "guest exited early")
            nodes = ctl("workers")
            return all(f"{name} environment=guest online" in nodes for name in guests)

        until(online, timeout=120)
        boots = set()
        for name in guests:
            match = re.search(rf"GUEST {name} [0-9.]+ boot=([a-f0-9-]+)", (work / f"{name}.log").read_text())
            require(match, f"{name} missing boot identity")
            boots.add(match.group(1))
            print(match.group(), flush=True)
        require(len(boots) == 2, "expected two independent Linux kernels")
        assignments = {}
        for task, attempt in [ctl.submit("guest", "rpc-soak") for _ in guests]:
            until(lambda: "PASS echo payload 65536 bytes" in ctl("logs", attempt), timeout=25)
            status = ctl("status", task)
            match = re.search("state=RUNNING worker=(vm-[12])", status)
            require(match, status)
            assignments[match.group(1)] = (task, attempt)
        require(assignments.keys() == guests.keys(), "tasks did not overlap across guests")
        print(f"PASS two guests running concurrently {assignments}", flush=True)
        task, lost = assignments["vm-1"]
        guests["vm-1"].kill()
        guests["vm-1"].wait(timeout=5)
        wait_state(ctl, task, lost, "UNKNOWN", "vm-1")
        partial = ctl("logs", lost)
        require(partial and "Round 9/9" not in partial, "expected partial log on VM loss")
        retry = re.fullmatch(rf"task={task} attempt=(\d+)\s*", ctl("retry", task))
        require(retry and retry.group(1) != lost, "retry did not allocate a new attempt")
        for job, attempt in [assignments["vm-2"], (task, retry.group(1))]:
            wait_state(ctl, job, attempt, "SUCCEEDED", "vm-2")
            require(ctl("logs", attempt).count("PASS echo payload") == 54, "missing RPC results")
        require(ctl("logs", lost) == partial, "lost attempt was modified")
        print(ctl("status", task), end="")
        print("PASS vm-1 lost during execution, vm-2 completed its job and explicit retry")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build", type=Path, default=ROOT / "build")
    parser.add_argument("--root", type=Path, default=VM_ROOT, help="Ubuntu QEMU and guest package root")
    parser.add_argument("--kernel", default=KERNEL)
    opts = parser.parse_args()
    with TemporaryDirectory(prefix="task-cluster-", dir="/tmp") as tmp:
        run(opts.build.resolve(), opts.root.resolve(), opts.kernel, Path(tmp))
