#![allow(
    clippy::unwrap_used,
    reason = "a test fails on the first unexpected result"
)]

use super::*;

fn total(b: &Budget) -> u64 {
    BASE + Sizes::of(&b.batch, &b.writer, b.connections as u64).total()
}

#[test]
fn no_limit_keeps_the_defaults_and_caps_nothing() {
    let b = Budget::of(None).unwrap();
    assert_eq!(b, Budget::unlimited());
    assert_eq!(b.batch, BatchLimits::default());
    assert_eq!(b.batch.max_value_bytes, usize::MAX);
    assert_eq!(b.connections, usize::MAX);
    assert_eq!(b.writer.max_row_group_bytes, 64 << 20);
}

#[test]
fn a_roomy_limit_keeps_the_default_sizes_and_bounds_one_value() {
    for limit in [768 * MIB, 2048 * MIB] {
        let b = Budget::of(Some(limit)).unwrap();
        assert_eq!(b.batch.bytes, 16 << 20, "{limit}");
        assert_eq!(b.writer.max_row_group_bytes, 64 << 20);
        assert_eq!(b.writer.upload_part_bytes, 8 << 20);
        assert_eq!(b.writer.upload_concurrency, 4);
        assert_eq!(b.connections, 4);
        assert_eq!(
            b.batch.max_value_bytes as u64,
            (limit / 100 * USABLE_PERCENT - BASE) / 16
        );
    }
}

#[test]
fn every_limit_from_the_floor_up_fits_its_own_model() {
    let mut last = 0;
    for mib in 112..=800 {
        let limit = mib * MIB;
        let b = Budget::of(Some(limit)).unwrap();
        let need = total(&b);
        assert!(
            need <= limit / 100 * USABLE_PERCENT,
            "{mib} MiB: {b:?} needs {need}"
        );
        assert!(
            b.batch.bytes as u64 >= MIN_BATCH && b.batch.bytes <= 16 << 20,
            "{b:?}"
        );
        assert!(
            b.writer.max_row_group_bytes as u64 >= MIN_ROW_GROUP
                && b.writer.max_row_group_bytes <= 64 << 20,
            "{b:?}"
        );
        assert!(b.writer.upload_part_bytes as u64 >= MIN_PART, "{b:?}");
        assert!((1..=4).contains(&b.connections), "{b:?}");
        assert!(b.writer.upload_concurrency >= 1, "{b:?}");
        // More memory never means a smaller plan.
        assert!(need >= last, "{mib} MiB needs {need}, less than {last}");
        last = need;
    }
}

#[test]
fn a_quarter_gigabyte_reads_with_fewer_smaller_pieces() {
    let b = Budget::of(Some(256 * MIB)).unwrap();
    assert_eq!(b.limit, Some(256 * MIB));
    assert!(b.batch.bytes < 16 << 20, "{b:?}");
    assert!(b.writer.max_row_group_bytes < 64 << 20, "{b:?}");
    assert_eq!(b.writer.upload_concurrency, 2);
    assert_eq!(b.writer.upload_part_bytes, 8 << 20);
    assert!(total(&b) <= 256 * MIB / 100 * 85, "{b:?}");
    assert_eq!(
        b.batch.max_value_bytes as u64,
        (256 * MIB / 100 * 85 - BASE) / 16
    );
}

#[test]
fn the_smallest_limit_reads_with_one_connection() {
    let b = Budget::of(Some(112 * MIB)).unwrap();
    assert_eq!(b.connections, 1);
    assert_eq!(b.writer.upload_concurrency, 1);
    assert_eq!(b.writer.upload_part_bytes as u64, MIN_PART);
    assert_eq!(b.writer.max_row_group_bytes as u64, MIN_ROW_GROUP);
}

#[test]
fn a_limit_under_the_floor_is_refused_with_both_numbers() {
    for mib in [1, 64, 100, 109] {
        let e = Budget::of(Some(mib * MIB)).unwrap_err();
        assert!(e.contains(&format!("is {mib} MiB")), "{e}");
        assert!(e.contains("needs 111 MiB at least"), "{e}");
        assert!(e.contains("raise the task's memory"), "{e}");
    }
    assert!(Budget::of(Some(0)).is_err());
}

#[test]
fn the_log_fields_are_in_mebibytes_and_leave_out_what_has_no_bound() {
    let f = |b: &Budget, k: &str| {
        b.fields(3)
            .into_iter()
            .find(|(n, _)| *n == k)
            .map(|(_, v)| v)
            .unwrap()
    };
    let free = Budget::unlimited();
    assert_eq!(f(&free, "limit_mib"), serde_json::Value::Null);
    assert_eq!(f(&free, "connections"), serde_json::Value::Null);
    assert_eq!(f(&free, "max_value_mib"), serde_json::Value::Null);
    assert_eq!(f(&free, "batch_mib"), 16);
    assert_eq!(f(&free, "read_width"), 3);
    assert_eq!(f(&free, "row_group_mib"), 64);
    let b = Budget::of(Some(768 * MIB)).unwrap();
    assert_eq!(f(&b, "limit_mib"), 768);
    assert_eq!(f(&b, "connections"), 4);
    assert_eq!(f(&b, "upload_part_mib"), 8);
    assert_eq!(f(&b, "upload_concurrency"), 4);
    assert_eq!(f(&b, "max_value_mib"), 36);
}

struct Tree(std::path::PathBuf);

impl Tree {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "dexaflow-engine-budget-{}-{name}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn file(&self, rel: &str, body: &str) -> std::path::PathBuf {
        let path = self.0.join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, body).unwrap();
        path
    }
    fn sys(&self) -> std::path::PathBuf {
        self.0.join("sys")
    }
}

impl Drop for Tree {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn a_cgroup_v2_limit_is_the_smallest_on_the_way_to_the_root() {
    let t = Tree::new("v2");
    let own = t.file("proc", "0::/kubepods/pod1/c1\n");
    t.file("sys/memory.max", "max\n");
    t.file("sys/kubepods/memory.max", "8589934592\n");
    t.file("sys/kubepods/pod1/memory.max", "268435456\n");
    t.file("sys/kubepods/pod1/c1/memory.max", "max\n");
    assert_eq!(memory_limit(&t.sys(), &own), Some(268_435_456));
    t.file("sys/kubepods/pod1/c1/memory.max", "134217728\n");
    assert_eq!(memory_limit(&t.sys(), &own), Some(134_217_728));
}

#[test]
fn a_cgroup_namespace_root_is_read_in_place() {
    let t = Tree::new("ns");
    let own = t.file("proc", "0::/\n");
    t.file("sys/memory.max", "536870912\n");
    assert_eq!(memory_limit(&t.sys(), &own), Some(536_870_912));
    t.file("sys/memory.max", "max\n");
    assert_eq!(memory_limit(&t.sys(), &own), None);
}

#[test]
fn a_cgroup_v1_limit_is_read_from_the_memory_controller() {
    let t = Tree::new("v1");
    let own = t.file(
        "proc",
        "9:name=systemd:/\n4:cpu,memory:/bench\n0::/ignored\n",
    );
    t.file("sys/memory/memory.limit_in_bytes", "9223372036854771712\n");
    t.file("sys/memory/bench/memory.limit_in_bytes", "268435456\n");
    assert_eq!(memory_limit(&t.sys(), &own), Some(268_435_456));
    t.file(
        "sys/memory/bench/memory.limit_in_bytes",
        "9223372036854771712\n",
    );
    assert_eq!(memory_limit(&t.sys(), &own), None);
}

#[test]
fn a_machine_without_cgroup_files_has_no_limit_and_a_path_cannot_leave_the_tree() {
    let t = Tree::new("none");
    assert_eq!(memory_limit(&t.sys(), &t.0.join("missing")), None);
    let own = t.file("proc", "garbage\n0::/../../outside\n");
    t.file("outside/memory.max", "1\n");
    t.file("sys/outside/memory.max", "268435456\n");
    assert_eq!(memory_limit(&t.sys(), &own), Some(268_435_456));
    let odd = t.file("proc2", "0::/a\n");
    t.file("sys/a/memory.max", "not a number\n");
    assert_eq!(memory_limit(&t.sys(), &odd), None);
}

#[test]
fn the_read_width_is_the_plans_share_within_the_budget() {
    let free = Budget::unlimited();
    assert_eq!(free.read_width(4), 4);
    assert_eq!(free.read_width(0), 1);
    let tight = Budget::of(Some(128 * MIB)).unwrap();
    assert_eq!(tight.connections, 1);
    assert_eq!(tight.read_width(4), 1);
    let roomy = Budget::of(Some(512 * MIB)).unwrap();
    assert_eq!(roomy.read_width(2), 2);
    assert_eq!(roomy.read_width(9), 4);
}

#[test]
fn only_a_stream_task_without_the_allocator_setting_starts_again() {
    use std::ffi::OsStr;
    let gnu = cfg!(all(target_os = "linux", target_env = "gnu"));
    assert_eq!(
        restart_for_allocator(Some(OsStr::new("stream")), false),
        gnu
    );
    assert!(!restart_for_allocator(Some(OsStr::new("stream")), true));
    assert!(!restart_for_allocator(Some(OsStr::new("bash")), false));
    assert!(!restart_for_allocator(Some(OsStr::new("--version")), false));
    assert!(!restart_for_allocator(None, false));
    assert_eq!(ALLOCATOR_ENV, ("MALLOC_MMAP_THRESHOLD_", "1048576"));
}

#[test]
fn a_mid_limit_splits_what_is_left_a_fifth_per_row_group_and_16_mib_per_connection() {
    // 150 MiB: 63.5 MiB for data, 10 for uploads, a fifth of the other
    // 53.5 per row group, and the 32.1 left read by two connections.
    let b = Budget::of(Some(150 * MIB)).unwrap();
    assert_eq!(
        (b.connections, b.batch.bytes, b.writer.max_row_group_bytes),
        (2, 4_207_411, 11_219_763)
    );
    // 190 MiB: 55 MiB for the readers, three connections of 16 MiB or more.
    let b = Budget::of(Some(190 * MIB)).unwrap();
    assert_eq!(
        (b.connections, b.batch.bytes, b.writer.max_row_group_bytes),
        (3, 4_587_518, 18_350_073)
    );
}

#[test]
fn a_line_that_is_not_the_cgroup_v2_one_is_not_a_path_and_the_kernels_no_limit_is_none() {
    // `5::/other` has no controllers but is not hierarchy 0: its path is
    // not the process's cgroup, so the smaller limit under it is not read.
    let t = Tree::new("odd-line");
    t.file("sys/memory.max", "900000000\n");
    t.file("sys/other/memory.max", "100000000\n");
    let own = t.file("cgroup", "5::/other\n");
    assert_eq!(memory_limit(&t.sys(), &own), Some(900_000_000));

    // The value the kernel shows for "no limit" on cgroup v1 is no limit.
    let t = Tree::new("no-limit");
    t.file("sys/memory/memory.limit_in_bytes", &format!("{NO_LIMIT}\n"));
    let own = t.file("cgroup", "4:memory:/\n");
    assert_eq!(memory_limit(&t.sys(), &own), None);
    t.file(
        "sys/memory/memory.limit_in_bytes",
        &format!("{}\n", NO_LIMIT - 1),
    );
    assert_eq!(memory_limit(&t.sys(), &own), Some(NO_LIMIT - 1));
}

#[test]
fn read_memory_is_what_the_writer_and_the_base_leave() {
    assert_eq!(Budget::of(None).unwrap().read_memory(), None);
    for mib in [112, 512, 768, 4096] {
        let limit = mib * MIB;
        let b = Budget::of(Some(limit)).unwrap();
        let read = b.read_memory().unwrap();
        let writer = 2 * b.writer.max_row_group_bytes as u64
            + b.writer.upload_part_bytes as u64 * (b.writer.upload_concurrency as u64 + 1);
        assert_eq!(
            read + writer + BASE,
            limit / 100 * USABLE_PERCENT,
            "{mib} MiB"
        );
        // At least what the model gives the connections of the defaults.
        assert!(
            read >= b.connections as u64 * COPIES_PER_CONNECTION * b.batch.bytes as u64,
            "{mib} MiB: {read}"
        );
    }
}
