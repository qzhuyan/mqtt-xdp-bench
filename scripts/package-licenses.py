"""Collect release notices from the exact Cargo packages and toolchain used to build."""

import json
import shutil
import subprocess
import sys
from pathlib import Path


def copy_crate_notices(package, destination):
    root = Path(package["manifest_path"]).parent
    crate = f"{package['name']}-{package['version']}"
    out = destination / crate
    out.mkdir()
    licenses = set()
    notices = set()
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        rel = path.relative_to(root)
        name = path.name.upper()
        if name.startswith(("LICENSE", "LICENCE", "COPYING", "UNLICENSE")) or "LICENSES" in rel.parts:
            licenses.add(rel)
        elif name.startswith(("NOTICE", "COPYRIGHT")):
            notices.add(rel)
    if package["license_file"]:
        licenses.add((root / package["license_file"]).relative_to(root))
    if not licenses:
        # These crate distributions declare both options but omit their license files.
        if (
            crate not in {"aya-obj-0.2.1", "core-error-0.0.0"}
            or package["license"] != "MIT OR Apache-2.0"
        ):
            raise SystemExit(f"Missing license text for {crate}")
        shutil.copyfile("/usr/share/common-licenses/Apache-2.0", out / "LICENSE-APACHE")
        notices.add(Path("Cargo.toml"))
    for rel in licenses | notices:
        (out / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(root / rel, out / rel)

    # Preserve notices in the native sources and ship the sources of the embedded BPF programs.
    native_dirs = {
        "libbpf-sys": ["libbpf/include", "libbpf/src"],
        "libxdp-sys": ["xdp-tools/headers", "xdp-tools/lib/libxdp"],
    }
    if package["name"] in native_dirs:
        shutil.copyfile(root / "build.rs", out / "build.rs")
        for rel in native_dirs[package["name"]]:
            shutil.copytree(root / rel, out / rel, dirs_exist_ok=True)


def main():
    target, directory = sys.argv[1:]
    destination = Path(directory)
    destination.mkdir()
    metadata = json.loads(subprocess.check_output([
        "cargo", "metadata", "--locked", "--format-version", "1", "--filter-platform", target,
    ]))
    for package in metadata["packages"]:
        if package["id"] != metadata["resolve"]["root"]:
            copy_crate_notices(package, destination)

    sysroot = subprocess.check_output(["rustc", "--print", "sysroot"], text=True).strip()
    rust_docs = Path(sysroot) / "share/doc/rust"
    copyright_file = rust_docs / "COPYRIGHT-library.html"
    if not copyright_file.exists():
        copyright_file = rust_docs / "COPYRIGHT.html"
    shutil.copyfile(copyright_file, destination / copyright_file.name)


if __name__ == "__main__":
    main()
