//! Generation-pinned GCS storage for immutable image and checkpoint members.
use super::*;
use std::sync::Weak;

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransferOperation {
    StoreImage = 1,
    FetchImage,
    RetainCheckpoint,
    FetchCheckpoint,
}

pub type CacheTransfer =
    dyn Fn(TransferOperation, &str, &str, &str, &Path, i64) -> BoxliteResult<i64> + Send + Sync;
pub(crate) struct CacheTier {
    pub prefix: String,
    pub transfer: Arc<CacheTransfer>,
}

#[derive(Default)]
pub(super) struct ColdState {
    pub tier: parking_lot::RwLock<Option<CacheTier>>,
    locks: Mutex<HashMap<PathBuf, Weak<Mutex<()>>>>,
}

#[derive(Clone, Copy)]
enum DiskKind {
    Image,
    Checkpoint,
}

#[derive(Default)]
pub(crate) struct DiskUsage {
    pub(crate) protected: u64,
    pub(crate) released: u64,
}

#[derive(Default)]
pub(crate) struct SweepReport {
    pub(crate) images: DiskUsage,
    pub(crate) checkpoints: DiskUsage,
}

impl SweepReport {
    fn usage(&mut self, kind: DiskKind) -> &mut DiskUsage {
        match kind {
            DiskKind::Image => &mut self.images,
            DiskKind::Checkpoint => &mut self.checkpoints,
        }
    }

    pub(crate) fn released(&self) -> u64 {
        self.images.released + self.checkpoints.released
    }
}

#[derive(Default)]
struct SweepAccounting {
    // Several versions or paths may refer to the same allocated inode.
    remaining: HashMap<(u64, u64), (DiskKind, u64)>,
    report: SweepReport,
}

impl SweepAccounting {
    fn observe(&mut self, file: &fs::Metadata, kind: DiskKind) {
        self.remaining
            .entry((file.dev(), file.ino()))
            .or_insert((kind, file.blocks() * 512));
    }

    fn released(&mut self, file: &fs::Metadata, kind: DiskKind) {
        self.remaining.remove(&(file.dev(), file.ino()));
        self.report.usage(kind).released += file.blocks() * 512;
    }

    fn finish(mut self) -> SweepReport {
        for (_, (kind, bytes)) in self.remaining {
            self.report.usage(kind).protected += bytes;
        }
        self.report
    }
}

impl ImmutableCache {
    pub(crate) fn record_checkpoint_source(
        &self,
        key: &ArtifactVersion,
        generation: i64,
        sha: &str,
    ) -> BoxliteResult<()> {
        let count = db_err!(self.db.conn().execute(
            "INSERT INTO immutable_checkpoint_source(scope, version, generation, archive_sha) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(scope, version) DO UPDATE SET version = excluded.version
             WHERE generation = excluded.generation AND archive_sha = excluded.archive_sha",
            params![key.scope, key.version, generation, sha],
        ))?;
        if count != 1 {
            return Err(version_conflict());
        }
        Ok(())
    }
    pub(super) fn content_lock(&self, path: &Path) -> Arc<Mutex<()>> {
        let mut locks = self.cold.locks.lock();
        locks.retain(|_, lock| lock.strong_count() > 0);
        if let Some(lock) = locks.get(path).and_then(Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(Mutex::new(()));
        locks.insert(path.into(), Arc::downgrade(&lock));
        lock
    }

    pub(crate) fn set_cache_tier(
        &self,
        prefix: String,
        transfer: Arc<CacheTransfer>,
    ) -> BoxliteResult<()> {
        if !prefix.starts_with("gs://") || prefix.len() > 1024 {
            return Err(BoxliteError::InvalidArgument(
                "Expected a GCS image cache prefix".into(),
            ));
        }
        *self.cold.tier.write() = Some(CacheTier {
            prefix: prefix.trim_end_matches('/').to_owned(),
            transfer,
        });
        Ok(())
    }

    // Called with the content lock held. The staging file stays on the same filesystem.
    pub(super) fn restore_member(
        &self,
        key: &ArtifactVersion,
        member: &Member,
        dest: &Path,
    ) -> BoxliteResult<bool> {
        let cold: Option<(String, i64, Option<String>)> = db_err!(self.db.conn().query_row(
            "SELECT uri, generation, archive_sha FROM immutable_cold_member WHERE scope = ?1 AND content = ?2",
            params![key.scope, member.content.0],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).optional())?;
        let Some((uri, generation, archive_sha)) = cold else {
            return Ok(false);
        };
        let tier = self.cold.tier.read();
        let tier = tier
            .as_ref()
            .ok_or_else(|| BoxliteError::Storage("Cold cache transport is unavailable".into()))?;
        let directory = self.directory(key);
        fs::create_dir_all(&directory)?;
        let temp = tempfile::NamedTempFile::new_in(&directory)?;
        let scope = hex::encode(Sha256::digest(key.scope.as_bytes()));
        let received = if let Some(archive_sha) = archive_sha {
            let staging = tempfile::tempdir_in(&directory)?;
            let archive = tempfile::NamedTempFile::new_in(&staging)?;
            let received = (tier.transfer)(
                TransferOperation::FetchCheckpoint,
                &uri,
                &scope,
                &archive_sha,
                archive.path(),
                generation,
            )?;
            crate::litebox::archive::extract_archive_with_manifest(
                archive.path(),
                staging.path(),
                |_| Ok(()),
            )?;
            fs::rename(
                staging
                    .path()
                    .join(crate::disk::constants::filenames::CONTAINER_DISK),
                temp.path(),
            )?;
            received
        } else {
            (tier.transfer)(
                TransferOperation::FetchImage,
                &uri,
                &scope,
                &member.content.0,
                temp.path(),
                generation,
            )?
        };
        let file = open_regular(temp.path())?;
        if generation != received
            || file.metadata()?.len() != member.size
            || hash_file(&file)? != member.content
        {
            return Err(BoxliteError::Storage(
                "Cold member generation failed verification".into(),
            ));
        }
        file.set_permissions(fs::Permissions::from_mode(0o400))?;
        file.sync_all()?;
        temp.persist_noclobber(dest)
            .map_err(|e| BoxliteError::Storage(e.to_string()))?;
        File::open(directory)?.sync_all()?;
        Ok(true)
    }

    /// Reduce filesystem usage from the high to the low watermark, oldest safe members first.
    pub fn trim_cache(&self, high: u8, low: u8) -> BoxliteResult<u64> {
        if low == 0 || low >= high || high > 100 {
            return Err(BoxliteError::InvalidArgument(
                "Expected 0 < low < high <= 100".into(),
            ));
        }
        self.trim_with(high, low, || {
            let root = self
                .root
                .parent()
                .ok_or_else(|| BoxliteError::Storage("Missing cache home".into()))?;
            let stats = nix::sys::statvfs::statvfs(root)
                .map_err(|e| BoxliteError::Storage(e.to_string()))?;
            let blocks = stats.blocks() as u128;
            if blocks == 0 {
                return Err(BoxliteError::Storage(
                    "Cannot measure cache filesystem".into(),
                ));
            }
            Ok((((blocks - stats.blocks_available() as u128) * 100) / blocks) as u8)
        })
        .map(|report| report.released())
    }

    pub(crate) fn trim_with(
        &self,
        high: u8,
        low: u8,
        usage: impl Fn() -> BoxliteResult<u8>,
    ) -> BoxliteResult<SweepReport> {
        if usage()? < high {
            return Ok(SweepReport::default());
        }
        let keys = {
            let conn = self.db.conn();
            let mut stmt = db_err!(conn.prepare(
                "SELECT scope, version, last_used FROM immutable_artifact ORDER BY last_used, scope, version",
            ))?;
            let rows = db_err!(stmt.query_map([], |r| Ok((
                ArtifactVersion {
                    scope: r.get(0)?,
                    version: r.get(1)?
                },
                r.get::<_, i64>(2)?
            ))))?;
            db_err!(rows.collect::<Result<Vec<_>, _>>())?
        };
        let mut accounting = SweepAccounting::default();
        let mut failure = None;
        for (key, last_used) in keys {
            if usage()? <= low {
                break;
            }
            if let Err(error) = self.evict_one(&key, last_used, &mut accounting) {
                tracing::warn!(%error, "Could not establish a safe cold replica");
                failure = Some(error);
            }
        }
        let report = accounting.finish();
        tracing::info!(
            image_protected_bytes = report.images.protected,
            image_released_bytes = report.images.released,
            checkpoint_protected_bytes = report.checkpoints.protected,
            checkpoint_released_bytes = report.checkpoints.released,
            "Immutable cache sweep"
        );
        let used = usage()?;
        if used > low {
            tracing::warn!(
                used_percent = used,
                low_percent = low,
                released_bytes = report.released(),
                "Insufficient reclaimable immutable data"
            );
        }
        if report.released() == 0
            && let Some(error) = failure
        {
            return Err(error);
        }
        Ok(report)
    }

    fn in_use(&self, key: &ArtifactVersion, digest: &str, last_used: i64) -> BoxliteResult<bool> {
        // Count all version aliases of these bytes in the same scope. Includes detached VMs.
        db_err!(self.db.conn().query_row(
            "SELECT EXISTS(SELECT 1 FROM immutable_artifact a
               WHERE a.scope=?1 AND json_extract(a.members,'$.disk.content')=?2 AND
               (a.last_used>?3 OR EXISTS(
                 SELECT 1 FROM immutable_box_parent b LEFT JOIN box_state s ON s.id=b.box_id
                 WHERE b.scope=a.scope AND b.version=a.version AND
                 (s.id IS NULL OR s.status NOT IN ('stopped','configured') OR s.pid IS NOT NULL))))",
            params![key.scope, digest, last_used], |row| row.get(0),
        ))
    }

    // A clone or snapshot without a version binding can still name the candidate in its
    // qcow2 chain. Preserve it unless every such chain can be inspected successfully.
    fn unbound_dependency(&self, path: &Path) -> BoxliteResult<bool> {
        let roots = {
            let conn = self.db.conn();
            let mut stmt = db_err!(conn.prepare("SELECT json_extract(c.json,'$.box_home'),1 FROM box_config c
                LEFT JOIN immutable_box_parent p ON p.box_id=c.id WHERE p.box_id IS NULL
                UNION ALL SELECT d.base_path,0 FROM base_disk d WHERE d.kind!='rootfs' AND (
                NOT EXISTS(SELECT 1 FROM immutable_box_parent p WHERE p.box_id=d.source_box_id)
                OR EXISTS(SELECT 1 FROM base_disk_ref r LEFT JOIN immutable_box_parent p ON p.box_id=r.box_id
                WHERE r.base_disk_id=d.id AND p.box_id IS NULL))"))?;
            let rows = db_err!(stmt.query_map([], |r| Ok((
                PathBuf::from(r.get::<_, String>(0)?),
                r.get::<_, bool>(1)?
            ))))?;
            db_err!(rows.collect::<Result<Vec<_>, _>>())?
        };
        let canonical = path.canonicalize()?;
        for (mut root, box_home) in roots {
            if box_home {
                root = root
                    .join(crate::runtime::layout::dirs::DISKS_DIR)
                    .join(crate::disk::constants::filenames::CONTAINER_DISK);
                if !root.try_exists()? {
                    continue;
                }
            }
            if crate::disk::qcow2::chain_references(&root, &canonical)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn evict_one(
        &self,
        key: &ArtifactVersion,
        last_used: i64,
        accounting: &mut SweepAccounting,
    ) -> BoxliteResult<()> {
        let Some(mut manifest) = self.manifest(key)? else {
            return Ok(());
        };
        let Some(member) = manifest.remove("disk") else {
            return Ok(());
        };
        let digest = &member.content.0;
        let kind = match member.format.as_str() {
            "ext4" if key.scope.starts_with("image:") => DiskKind::Image,
            "qcow2" if key.scope.starts_with("checkpoint:") => DiskKind::Checkpoint,
            _ => return Ok(()),
        };
        if !manifest.is_empty() {
            return Ok(());
        }
        if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(BoxliteError::Database("Invalid content digest".into()));
        }
        let path = self.directory(key).join(digest);
        let file = match open_regular(&path) {
            Ok(file) => file,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        let metadata = file.metadata()?;
        accounting.observe(&metadata, kind);
        // Check current readers without starting an upload. Downgrade during transfer so
        // another Box can start using this parent while GCS processes the request.
        if lock_file(&file, libc::LOCK_EX | libc::LOCK_NB).is_err()
            || metadata.nlink() != 1
            || self.in_use(key, digest, last_used)?
            || self.unbound_dependency(&path)?
        {
            return Ok(());
        }
        lock_file(&file, libc::LOCK_SH)?;
        let stamp = FileStamp::of(&file)?;
        if stamp.2 != member.size || file.metadata()?.permissions().mode() & 0o222 != 0 {
            return Err(BoxliteError::Storage(
                "Invalid local immutable member".into(),
            ));
        }
        let Some((uri, generation, archive_sha)) = self.protect(key, &member, &path)? else {
            return Ok(());
        };
        if generation <= 0 {
            return Err(BoxliteError::Storage(
                "GCS did not confirm a protected generation".into(),
            ));
        }
        // Commit the recoverable reference before any unlink. Competing starts either
        // hold a lease, have touched the LRU, or can reopen the committed generation.
        db_err!(self.db.conn().execute(
            "INSERT INTO immutable_cold_member(scope,content,uri,generation,archive_sha) VALUES(?1,?2,?3,?4,?5)
             ON CONFLICT(scope,content) DO UPDATE SET uri=excluded.uri,generation=excluded.generation,archive_sha=excluded.archive_sha",
            params![key.scope, digest, uri, generation, archive_sha],
        ))?;
        let gate = self.content_lock(&path);
        let Some(_guard) = gate.try_lock() else {
            return Ok(());
        };
        let directory = File::open(self.directory(key))?;
        if lock_file(&directory, libc::LOCK_EX | libc::LOCK_NB).is_err()
            || lock_file(&file, libc::LOCK_EX | libc::LOCK_NB).is_err()
        {
            return Ok(());
        }
        if self.in_use(key, digest, last_used)?
            || self.unbound_dependency(&path)?
            || FileStamp::of(&file)? != stamp
            || FileStamp::of(&open_regular(&path)?)? != stamp
            || file.metadata()?.nlink() != 1
        {
            return Ok(());
        }
        fs::remove_file(&path)?;
        accounting.released(&metadata, kind);
        directory.sync_all()?;
        self.verified.lock().remove(&path);
        Ok(())
    }

    fn protect(
        &self,
        key: &ArtifactVersion,
        member: &Member,
        path: &Path,
    ) -> BoxliteResult<Option<(String, i64, Option<String>)>> {
        let tier = self.cold.tier.read();
        let Some(tier) = tier.as_ref() else {
            return Ok(None);
        };
        let scope = hex::encode(Sha256::digest(key.scope.as_bytes()));
        let digest = &member.content.0;
        let (uri, generation, archive_sha) = if key.scope.starts_with("image:")
            && member.format == "ext4"
        {
            let uri = format!("{}/images/{}/{}", tier.prefix, scope, digest);
            let generation =
                (tier.transfer)(TransferOperation::StoreImage, &uri, &scope, digest, path, 0)?;
            (uri, generation, None)
        } else if let Some(uri) = key.scope.strip_prefix("checkpoint:gs://") {
            let receipt: Option<(i64, String)> = db_err!(self.db.conn().query_row(
                "SELECT generation, archive_sha FROM immutable_checkpoint_source WHERE scope = ?1 AND version = ?2",
                params![key.scope, key.version],
                |row| Ok((row.get(0)?, row.get(1)?)),
            ).optional())?;
            let Some((expected, sha)) = receipt else {
                return Ok(None);
            };
            let uri = format!("gs://{uri}");
            let generation = (tier.transfer)(
                TransferOperation::RetainCheckpoint,
                &uri,
                &scope,
                &sha,
                path,
                expected,
            )?;
            if generation != expected {
                return Err(BoxliteError::Storage(
                    "Checkpoint generation changed".into(),
                ));
            }
            (uri, generation, Some(sha))
        } else {
            return Ok(None);
        };

        Ok(Some((uri, generation, archive_sha)))
    }
}
