#!/usr/bin/env python3
"""Extract optional Ubuntu 24.04 amd64 test dependencies without a system install."""

import argparse
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

VM_ROOT = Path.home() / ".cache/distributed-task-platform/vm"
KERNEL = "6.8.0-31-generic"
PACKAGES = """busybox-static cpio qemu-system-x86 qemu-system-common qemu-system-data seabios
libfdt1 libslirp0 libpmem1 libdaxctl1 libndctl6 liburing2 libusb-1.0-0 libusbredirparser1t64
zstd libbrlapi0.8 libcacard0 librdmacm1t64 libibverbs1 libnl-route-3-200 libnl-3-200""".split()


def prepare(root, kernel):
    if root.exists():
        raise SystemExit(f"{root} already exists. Reuse it or specify a fresh --root.")
    root.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=root.parent) as tmp:
        work = Path(tmp)
        packages = [*PACKAGES, f"linux-image-{kernel}", f"linux-modules-{kernel}"]
        subprocess.run(["apt-get", "download", *packages], cwd=work, check=True)
        for package in work.glob("*.deb"):
            subprocess.run(["dpkg-deb", "-x", package, work / "root"], check=True)
        (work / "root").rename(root)
    print(f"VM tools ready in {root}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=VM_ROOT)
    parser.add_argument("--kernel", default=KERNEL)
    args = parser.parse_args()
    prepare(args.root.resolve(), args.kernel)
