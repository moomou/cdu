use super::*;
use std::fs::File;

fn quick() -> ScanOptions {
    ScanOptions {
        exact: false,
        audit: AuditOptions {
            sample: 0,
            priority: 0,
            ..AuditOptions::default()
        },
    }
}

#[test]
fn partial_directory_checkpoints_resume_without_restatting_saved_files() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("root");
    fs::create_dir(&root).unwrap();
    for i in 0..300 {
        fs::write(root.join(format!("file-{i:04}")), b"data").unwrap();
    }
    let cache = Cache::new(&root, Some(&temp.path().join("cache")), false).unwrap();
    let lock = cache.lock().unwrap();
    let loaded = journal::load(&cache).unwrap();
    let mut log = Journal::open(&cache, &loaded).unwrap();
    let mut tree = loaded.tree;
    let info = Info::from(&fs::symlink_metadata(&root).unwrap());
    append(
        &mut tree,
        &mut log,
        Event::Start {
            root: cache.root.as_os_str().as_bytes().to_vec(),
            info,
        },
    )
    .unwrap();
    append(&mut tree, &mut log, Event::Begin { directory: 1, info }).unwrap();
    let entries = (0..256)
        .map(|i| {
            let name = format!("file-{i:04}").into_bytes().into_boxed_slice();
            let info =
                Info::from(&fs::symlink_metadata(root.join(OsStr::from_bytes(&name))).unwrap());
            RawEntry {
                name,
                info,
                directory: 0,
                flags: 0,
            }
        })
        .collect::<Vec<_>>()
        .into_boxed_slice();
    append(
        &mut tree,
        &mut log,
        Event::Entries {
            directory: 1,
            chunk: Arc::new(Chunk { start: 0, entries }),
        },
    )
    .unwrap();
    drop(log);
    drop(lock);
    let mut options = quick();
    options.exact = true;
    let resumed = scan(
        cache.clone(),
        &options,
        2,
        Arc::new(Progress::default()),
        None,
    )
    .unwrap();
    assert!(resumed.resumed);
    assert!(resumed.report.complete);
    assert_eq!(resumed.report.counters.files_statted, 44);
    assert_eq!(resumed.report.counters.reused_files, 256);
    assert_eq!(resumed.report.totals.entries, 301);
    let sizes = resumed.report.totals;
    drop(resumed);
    assert_eq!(cached(&cache).unwrap().dir(1).unwrap().totals, sizes);
}

#[test]
fn targeted_refresh_can_preempt_and_then_resume_a_partial_exact_scan() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("root");
    fs::create_dir_all(root.join("a")).unwrap();
    fs::create_dir(root.join("b")).unwrap();
    fs::write(root.join("a/file"), b"a").unwrap();
    fs::write(root.join("b/file"), b"b").unwrap();
    let cache = Cache::new(&root, Some(&temp.path().join("cache")), false).unwrap();
    let lock = cache.lock().unwrap();
    let loaded = journal::load(&cache).unwrap();
    let mut log = Journal::open(&cache, &loaded).unwrap();
    let mut tree = loaded.tree;
    let info = Info::from(&fs::symlink_metadata(&root).unwrap());
    append(
        &mut tree,
        &mut log,
        Event::Start {
            root: cache.root.as_os_str().as_bytes().to_vec(),
            info,
        },
    )
    .unwrap();
    append(&mut tree, &mut log, Event::Begin { directory: 1, info }).unwrap();
    drop(log);
    drop(lock);

    let targeted = scan_subtree(
        cache.clone(),
        &root.join("b"),
        &ScanOptions {
            exact: true,
            ..quick()
        },
        1,
        Arc::new(Progress::default()),
    )
    .unwrap();
    assert_eq!(targeted.report.mode, "targeted_full");
    assert!(!targeted.report.complete);
    assert_eq!(targeted.report.counters.files_statted, 1);
    assert_eq!(
        targeted
            .tree
            .snapshot(targeted.scope, &ListOptions::default())
            .unwrap()
            .entries[0]
            .name,
        "file"
    );
    drop(targeted);

    let resumed = scan(
        cache,
        &ScanOptions {
            exact: true,
            ..quick()
        },
        1,
        Arc::new(Progress::default()),
        None,
    )
    .unwrap();
    assert!(resumed.resumed);
    assert!(resumed.report.complete);
    assert_eq!(
        resumed
            .tree
            .snapshot(ROOT, &ListOptions::default())
            .unwrap()
            .children,
        2
    );
    assert!(resumed.report.counters.reused_directories >= 1);
}

#[test]
fn recorded_errors_include_directory_failures_and_unreadable_entries() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("root");
    let blocked = root.join("blocked");
    let unreadable = root.join("unreadable");
    fs::create_dir_all(&blocked).unwrap();
    fs::write(&unreadable, b"data").unwrap();
    let root_info = Info::from(&fs::symlink_metadata(&root).unwrap());
    let blocked_info = Info::from(&fs::symlink_metadata(&blocked).unwrap());
    let unreadable_info = Info::from(&fs::symlink_metadata(&unreadable).unwrap());
    let mut tree = Tree::empty(root.clone());
    tree.apply(
        &Event::Start {
            root: root.as_os_str().as_bytes().to_vec(),
            info: root_info,
        },
        1,
    )
    .unwrap();
    tree.apply(
        &Event::Begin {
            directory: ROOT as u32,
            info: root_info,
        },
        2,
    )
    .unwrap();
    tree.apply(
        &Event::Entries {
            directory: ROOT as u32,
            chunk: Arc::new(Chunk {
                start: 0,
                entries: vec![
                    RawEntry {
                        name: b"blocked".as_slice().into(),
                        info: blocked_info,
                        directory: 2,
                        flags: 0,
                    },
                    RawEntry {
                        name: b"unreadable".as_slice().into(),
                        info: unreadable_info,
                        directory: 0,
                        flags: UNREADABLE,
                    },
                ]
                .into_boxed_slice(),
            }),
        },
        3,
    )
    .unwrap();
    tree.apply(
        &Event::End {
            directory: ROOT as u32,
            info: root_info,
            complete: true,
            error: None,
        },
        4,
    )
    .unwrap();
    tree.apply(
        &Event::End {
            directory: 2,
            info: blocked_info,
            complete: true,
            error: Some("permission denied".to_owned()),
        },
        5,
    )
    .unwrap();
    tree.aggregate().unwrap();

    let errors = tree.recorded_errors(ROOT).unwrap();
    assert_eq!(errors.len(), 2);
    assert!(errors[0].path.ends_with("/blocked"));
    assert_eq!(errors[0].message, "permission denied");
    assert!(errors[1].path.ends_with("/unreadable"));
    assert_eq!(errors[1].message, "metadata could not be read");
    let snapshot = tree.snapshot(ROOT, &ListOptions::default()).unwrap();
    let blocked = snapshot
        .entries
        .iter()
        .find(|entry| entry.name == "blocked")
        .unwrap();
    assert_eq!(blocked.error.as_deref(), Some("permission denied"));
    assert_eq!(snapshot.totals.errors, 2);
}

#[test]
fn truncated_checkpoint_tail_keeps_the_committed_prefix() {
    use std::io::{Seek, SeekFrom, Write};
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("root");
    fs::create_dir(&root).unwrap();
    fs::write(root.join("file"), b"contents").unwrap();
    let cache = Cache::new(&root, Some(&temp.path().join("cache")), false).unwrap();
    let original = scan(
        cache.clone(),
        &quick(),
        1,
        Arc::new(Progress::default()),
        None,
    )
    .unwrap();
    let expected = original.report.totals;
    drop(original);
    let loaded = journal::load(&cache).unwrap();
    let mut file = OpenOptions::new()
        .write(true)
        .open(
            cache
                .directory
                .join(format!("scan-{:08}.bin", loaded.segment)),
        )
        .unwrap();
    file.seek(SeekFrom::Start(loaded.offset as u64)).unwrap();
    file.write_all(&100000u32.to_le_bytes()).unwrap();
    file.write_all(b"incomplete checkpoint").unwrap();
    drop(file);
    assert_eq!(cached(&cache).unwrap().dir(1).unwrap().totals, expected);
    let resumed = scan(cache, &quick(), 1, Arc::new(Progress::default()), None).unwrap();
    assert_eq!(resumed.report.totals, expected);
    assert_eq!(resumed.report.counters.files_statted, 0);
}

#[test]
fn an_unwritten_tail_segment_can_be_resumed() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("root");
    fs::create_dir(&root).unwrap();
    fs::write(root.join("file"), b"contents").unwrap();
    let cache = Cache::new(&root, Some(&temp.path().join("cache")), false).unwrap();
    let original = scan(
        cache.clone(),
        &quick(),
        1,
        Arc::new(Progress::default()),
        None,
    )
    .unwrap();
    let expected = original.report.totals;
    drop(original);
    File::create(cache.directory.join("scan-00000001.bin"))
        .unwrap()
        .set_len(4 * 1024 * 1024)
        .unwrap();
    let resumed = scan(cache, &quick(), 1, Arc::new(Progress::default()), None).unwrap();
    assert_eq!(resumed.report.totals, expected);
    assert_eq!(resumed.report.counters.files_statted, 0);
}
