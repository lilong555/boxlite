use super::*;
use tempfile::tempdir;

#[test]
fn pressure_cools_older_checkpoint_and_restores_only_its_captured_generation() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("db");
    let root = dir.path().join("cache");
    let cache = ImmutableCache::new(root.clone(), Database::open(&db_path).unwrap());
    let checkpoint = ArtifactVersion {
        scope: "checkpoint:gs://bucket/original".into(),
        version: "capture1".into(),
    };
    let image = ArtifactVersion {
        scope: "image:example/app".into(),
        version: "build1".into(),
    };
    let disk = dir.path().join("source");
    fs::write(&disk, b"checkpoint disk").unwrap();
    let original = dir.path().join("generation-43.tar");
    let mut tar = tar::Builder::new(File::create(&original).unwrap());
    for (name, bytes) in [
        ("manifest.json", b"{}".as_slice()),
        ("disk.qcow2", b"checkpoint disk".as_slice()),
    ] {
        let mut header = tar::Header::new_gnu();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o600);
        header.set_cksum();
        tar.append_data(&mut header, name, bytes).unwrap();
    }
    tar.finish().unwrap();
    drop(tar);
    let sha = hash_file(&File::open(&original).unwrap()).unwrap().0;
    let lease = cache
        .publish(
            &checkpoint,
            &[StagedMember {
                role: "disk",
                format: "qcow2",
                path: &disk,
            }],
        )
        .unwrap();
    let child = lease.path("disk").unwrap().to_owned();
    fs::remove_file(&disk).unwrap();
    drop(lease);
    cache
        .record_checkpoint_source(&checkpoint, 43, &sha)
        .unwrap();
    assert!(
        cache
            .record_checkpoint_source(&checkpoint, 44, &sha)
            .is_err()
    );
    fs::write(&disk, b"recent image").unwrap();
    let warm = cache
        .publish(
            &image,
            &[StagedMember {
                role: "disk",
                format: "ext4",
                path: &disk,
            }],
        )
        .unwrap()
        .path("disk")
        .unwrap()
        .to_owned();
    fs::remove_file(&disk).unwrap();
    drop(cache);
    let cache = ImmutableCache::new(root, Database::open(&db_path).unwrap());
    let restored = Arc::new(AtomicUsize::new(0));
    let reads = restored.clone();
    cache
        .set_cache_tier(
            "gs://bucket/cache".into(),
            Arc::new(move |op, uri, _, digest, p, g| {
                assert_eq!((uri, digest, g), ("gs://bucket/original", sha.as_str(), 43));
                match op {
                    cold::TransferOperation::RetainCheckpoint => (),
                    cold::TransferOperation::FetchCheckpoint => {
                        reads.fetch_add(1, Ordering::SeqCst);
                        fs::copy(&original, p)?;
                    }
                    _ => panic!("newer image was selected before the checkpoint"),
                }
                Ok(g)
            }),
        )
        .unwrap();
    let allocated = fs::metadata(&child).unwrap().blocks() * 512;
    let report = cache
        .trim_with(90, 80, || Ok(if child.exists() { 95 } else { 75 }))
        .unwrap();
    assert!(allocated > 0);
    assert_eq!(report.checkpoints.released, allocated);
    assert_eq!(report.images.released, 0);
    assert!(warm.is_file());
    assert!(!child.exists());
    let a = cache.acquire(&checkpoint).unwrap().unwrap();
    let b = cache.acquire(&checkpoint).unwrap().unwrap();
    assert_eq!(a.path("disk").unwrap(), b.path("disk").unwrap());
    assert_eq!(fs::read(&child).unwrap(), b"checkpoint disk");
    assert_eq!(restored.load(Ordering::SeqCst), 1);
}

#[test]
fn unbound_box_backing_chain_skips_remote_io_on_every_sweep() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let dir = tempdir().unwrap();
    let cache = ImmutableCache::new(
        dir.path().join("cache"),
        Database::open(&dir.path().join("db")).unwrap(),
    );
    let key = ArtifactVersion {
        scope: "image:example".into(),
        version: "one".into(),
    };
    let stage = dir.path().join("stage");
    fs::write(&stage, b"shared ext4 bytes").unwrap();
    let member = StagedMember {
        role: "disk",
        format: "ext4",
        path: &stage,
    };
    let lease = cache.publish(&key, &[member]).unwrap();
    let parent = lease.path("disk").unwrap().to_owned();
    let alias = ArtifactVersion {
        scope: key.scope.clone(),
        version: "alias".into(),
    };
    drop(
        cache
            .publish(
                &alias,
                &[StagedMember {
                    role: "disk",
                    format: "ext4",
                    path: &stage,
                }],
            )
            .unwrap(),
    );
    drop(lease);
    fs::remove_file(&stage).unwrap();
    let home = dir.path().join("clone");
    fs::create_dir_all(home.join("disks")).unwrap();
    crate::disk::qcow2::write_test_qcow2(
        &home.join("disks/disk.qcow2"),
        Some(parent.to_str().unwrap()),
    );
    cache
        .db
        .conn()
        .execute(
            "INSERT INTO box_config(id, created_at, json) VALUES ('clone', 0, ?1)",
            [serde_json::json!({"box_home": home}).to_string()],
        )
        .unwrap();
    let uploads = Arc::new(AtomicUsize::new(0));
    let count = uploads.clone();
    cache
        .set_cache_tier(
            "gs://bucket/cache".into(),
            Arc::new(move |_, _, _, _, _, _| {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(19)
            }),
        )
        .unwrap();
    for _ in 0..2 {
        let report = cache.trim_with(90, 80, || Ok(95)).unwrap();
        assert_eq!(
            report.images.protected,
            fs::metadata(&parent).unwrap().blocks() * 512
        );
        assert_eq!(report.released(), 0);
        assert!(parent.exists());
    }
    assert_eq!(uploads.load(Ordering::SeqCst), 0);
}

#[test]
fn cold_image_sweep_pins_exact_bytes_and_coalesces_cold_readers() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let tmp = tempdir().unwrap();
    let root = tmp.path().join("immutable");
    let db_path = tmp.path().join("db");
    let cache = ImmutableCache::new(root.clone(), Database::open(&db_path).unwrap());
    let key = ArtifactVersion {
        scope: "image:example".into(),
        version: "one".into(),
    };
    let source = tmp.path().join("stage");
    fs::write(&source, b"image member").unwrap();
    let lease = cache
        .publish(
            &key,
            &[StagedMember {
                role: "disk",
                format: "ext4",
                path: &source,
            }],
        )
        .unwrap();
    fs::remove_file(source).unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    let fail = Arc::new(AtomicBool::new(true));
    let cold = tmp.path().join("gcs-generation");
    let r = reads.clone();
    let f = fail.clone();
    let transport: Arc<cold::CacheTransfer> = Arc::new(move |_, _, _, _, file, g| {
        if f.load(Ordering::SeqCst) {
            return Err(BoxliteError::Storage("GCS unavailable".into()));
        }
        if g == 0 {
            fs::copy(file, &cold)?;
            return Ok(41);
        }
        assert_eq!(g, 41);
        r.fetch_add(1, Ordering::SeqCst);
        std::thread::sleep(std::time::Duration::from_millis(15));
        fs::write(file, fs::read(&cold)?)?;
        Ok(g)
    });
    cache
        .set_cache_tier("gs://demo/cache".into(), transport.clone())
        .unwrap();
    let path = lease.path("disk").unwrap().to_owned();
    assert_eq!(cache.trim_with(90, 80, || Ok(99)).unwrap().released(), 0);
    drop(lease);
    assert!(cache.trim_with(90, 80, || Ok(99)).is_err());
    assert!(path.exists());
    fail.store(false, Ordering::SeqCst);
    assert!(cache.trim_with(90, 80, || Ok(99)).unwrap().images.released > 0);
    assert!(!path.exists());
    drop(cache);
    let cache = ImmutableCache::new(root, Database::open(&db_path).unwrap());
    cache
        .set_cache_tier("gs://demo/cache".into(), transport)
        .unwrap();
    let go = std::sync::Barrier::new(2);
    std::thread::scope(|s| {
        let run = || {
            go.wait();
            let lease = cache.acquire(&key).unwrap().unwrap();
            assert_eq!(
                fs::read(lease.path("disk").unwrap()).unwrap(),
                b"image member"
            );
        };
        let a = s.spawn(run);
        let b = s.spawn(run);
        a.join().unwrap();
        b.join().unwrap();
    });
    assert_eq!(reads.load(Ordering::SeqCst), 1);
}

#[test]
fn failed_install_removes_links_and_concurrent_conflict_retains_only_the_winner() {
    let tmp = tempdir().unwrap();
    let cache = ImmutableCache::new(
        tmp.path().join("cache"),
        Database::open(&tmp.path().join("db")).unwrap(),
    );
    let key = ArtifactVersion {
        scope: "image:test".into(),
        version: "one".into(),
    };
    let directory = cache.directory(&key);
    fs::create_dir_all(&directory).unwrap();
    let first = tmp.path().join("a");
    let second = tmp.path().join("b");
    fs::write(&first, b"a").unwrap();
    fs::write(&second, b"b").unwrap();
    let obstacle = directory.join(hex::encode(Sha256::digest(b"b")));
    fs::create_dir(&obstacle).unwrap();
    let member = |path, role| StagedMember {
        path,
        role,
        format: "raw",
    };
    assert!(
        cache
            .publish(&key, &[member(&first, "disk"), member(&second, "memory")])
            .is_err()
    );
    assert!(cache.acquire(&key).unwrap().is_none());
    assert_eq!(fs::read_dir(&directory).unwrap().count(), 1);
    fs::remove_dir(obstacle).unwrap();
    let barrier = std::sync::Barrier::new(2);
    let mut success = 0;
    let submit = |path| {
        barrier.wait();
        cache.publish(&key, &[member(path, "disk")]).is_ok()
    };
    std::thread::scope(|s| {
        let a = s.spawn(|| submit(&first));
        let b = s.spawn(|| submit(&second));
        success = usize::from(a.join().unwrap()) + usize::from(b.join().unwrap());
    });
    assert_eq!(success, 1);
    assert_eq!(fs::read_dir(directory).unwrap().count(), 1);
    assert!(cache.acquire(&key).unwrap().is_some());
}

#[test]
fn version_conflicts_and_scope_isolation() {
    let tmp = tempdir().unwrap();
    let cache = ImmutableCache::new(
        tmp.path().join("immutable"),
        Database::open(&tmp.path().join("db")).unwrap(),
    );
    let key = ArtifactVersion {
        scope: "checkpoint:a".into(),
        version: "one".into(),
    };
    let source = tmp.path().join("source");
    fs::write(&source, b"first bytes").unwrap();
    let staged = |path| StagedMember {
        role: "disk",
        format: "qcow2",
        path,
    };
    let first = cache.publish(&key, &[staged(&source)]).unwrap();
    let path = first.path("disk").unwrap();
    let second = cache.publish(&key, &[staged(&source)]).unwrap();
    assert_eq!(path, second.path("disk").unwrap());
    let probe = File::open(path).unwrap();
    assert!(lock_file(&probe, libc::LOCK_EX | libc::LOCK_NB).is_err());
    drop(second);
    assert!(lock_file(&probe, libc::LOCK_EX | libc::LOCK_NB).is_err());
    let other = ArtifactVersion {
        scope: "checkpoint:b".into(),
        ..key.clone()
    };
    assert!(cache.acquire(&other).unwrap().is_none());
    let other_lease = cache.publish(&other, &[staged(&source)]).unwrap();
    assert_ne!(path, other_lease.path("disk").unwrap());
    drop(other_lease);
    drop(first);
    assert!(lock_file(&probe, libc::LOCK_EX | libc::LOCK_NB).is_ok());
    drop(probe);
    let conflict = tmp.path().join("conflict");
    fs::write(&conflict, b"new content").unwrap();
    assert!(
        cache
            .publish(&key, &[staged(&conflict)])
            .unwrap_err()
            .to_string()
            .contains("different content")
    );
    assert_eq!(
        fs::read(cache.acquire(&key).unwrap().unwrap().path("disk").unwrap()).unwrap(),
        b"first bytes"
    );
}

#[test]
fn multi_member_lease_rejects_missing_corrupt_and_symlink_files() {
    let tmp = tempdir().unwrap();
    let cache = ImmutableCache::new(
        tmp.path().join("immutable"),
        Database::open(&tmp.path().join("db")).unwrap(),
    );
    let key = ArtifactVersion {
        scope: "scope".into(),
        version: "version".into(),
    };
    let disk = tmp.path().join("a");
    let memory = tmp.path().join("b");
    fs::write(&disk, b"disk").unwrap();
    let input = [
        StagedMember {
            role: "disk",
            format: "qcow2",
            path: &disk,
        },
        StagedMember {
            role: "memory",
            format: "raw",
            path: &memory,
        },
    ];
    assert!(cache.publish(&key, &input).is_err());
    assert!(cache.acquire(&key).unwrap().is_none());
    fs::write(&memory, b"memory").unwrap();
    let lease = cache.publish(&key, &input).unwrap();
    let memory_path = lease.path("memory").unwrap().to_owned();
    drop(lease);
    fs::remove_file(&memory_path).unwrap();
    assert!(cache.acquire(&key).unwrap().is_none());
    std::os::unix::fs::symlink(&memory, &memory_path).unwrap();
    assert!(cache.acquire(&key).is_err());
    fs::remove_file(&memory_path).unwrap();
    drop(cache.publish(&key, &input).unwrap());
    fs::set_permissions(&memory_path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(&memory_path, b"mutate").unwrap();
    fs::set_permissions(&memory_path, fs::Permissions::from_mode(0o400)).unwrap();
    assert!(
        cache
            .acquire(&key)
            .unwrap_err()
            .to_string()
            .contains("Digest mismatch")
    );
}
