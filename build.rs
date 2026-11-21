use std::{env, path::PathBuf, process::Command};
fn main() {
    println!("cargo:rerun-if-changed=bpf/ingress.c");
    println!("cargo:rerun-if-env-changed=BPF_CLANG");
    let target = if env::var("CARGO_CFG_TARGET_ENDIAN").unwrap() == "little" {
        "bpfel"
    } else {
        "bpfeb"
    };
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("ingress.o");
    let status = Command::new(env::var_os("BPF_CLANG").unwrap_or_else(|| "clang".into()))
        .args([
            "-O2",
            "-target",
            target,
            "-Wall",
            "-Werror",
            "-c",
            "bpf/ingress.c",
            "-o",
        ])
        .arg(out)
        .status()
        .expect("install clang with the BPF target or set BPF_CLANG");
    assert!(status.success(), "compiling the XDP filter failed");
}
