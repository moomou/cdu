use anyhow::{Context, Result, ensure};
use std::{
    env,
    ffi::OsString,
    fs::{self, DirBuilder, File, OpenOptions},
    os::unix::{
        ffi::OsStrExt,
        fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
};

#[derive(Clone, Debug)]
pub struct Cache {
    pub root: PathBuf,
    pub base: PathBuf,
    pub directory: PathBuf,
    pub database: PathBuf,
    pub one_file_system: bool,
}

#[derive(Clone, Debug)]
pub struct Resolved {
    pub cache: Cache,
    pub target: PathBuf,
}

impl Resolved {
    pub fn reused_ancestor(&self) -> bool {
        self.target != self.cache.root
    }
}

pub struct CacheLock(File);

impl Drop for CacheLock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

impl Cache {
    pub fn new(root: &Path, base: Option<&Path>, one_file_system: bool) -> Result<Self> {
        let root = fs::canonicalize(root).or_else(|_| std::path::absolute(root))?;
        let base = resolve_base(base)?;
        Ok(Self::for_root(root, base, one_file_system))
    }

    pub fn resolve(
        path: &Path,
        base: Option<&Path>,
        one_file_system: bool,
        cached_only: bool,
    ) -> Result<Resolved> {
        let direct = Self::new(path, base, one_file_system)?;
        let target = direct.root.clone();
        if crate::journal::exists(&direct) || (cached_only && direct.database.is_file()) {
            return Ok(Resolved {
                cache: direct,
                target,
            });
        }
        if target.starts_with(&direct.base) {
            return Ok(Resolved {
                cache: direct,
                target,
            });
        }
        let target_meta = fs::symlink_metadata(&target).ok();
        if let Some(meta) = &target_meta {
            if !meta.is_dir() {
                return Ok(Resolved {
                    cache: direct,
                    target,
                });
            }
        } else if !cached_only {
            return Ok(Resolved {
                cache: direct,
                target,
            });
        }
        let target_device = target_meta.as_ref().map(MetadataExt::dev);
        for ancestor in target.ancestors().skip(1) {
            if one_file_system && let Some(device) = target_device {
                let Ok(meta) = fs::symlink_metadata(ancestor) else {
                    break;
                };
                if meta.dev() != device {
                    break;
                }
            }
            let candidate =
                Self::for_root(ancestor.to_path_buf(), direct.base.clone(), one_file_system);
            if checkpoint_reusable(&candidate, &target, cached_only) {
                return Ok(Resolved {
                    cache: candidate,
                    target,
                });
            }
            if cached_only
                && candidate.database.is_file()
                && crate::db::directory_at_path(&candidate, &target).is_ok()
            {
                return Ok(Resolved {
                    cache: candidate,
                    target,
                });
            }
        }
        Ok(Resolved {
            cache: direct,
            target,
        })
    }

    fn for_root(root: PathBuf, base: PathBuf, one_file_system: bool) -> Self {
        let mut key = blake3::Hasher::new();
        key.update(b"cdu-cache-v1\0");
        key.update(root.as_os_str().as_bytes());
        key.update(&[u8::from(one_file_system)]);
        let directory = base.join(&key.finalize().to_hex()[..24]);
        Self {
            root,
            base,
            database: directory.join("index.sqlite3"),
            directory,
            one_file_system,
        }
    }

    pub(crate) fn lock(&self) -> Result<CacheLock> {
        private_directory(&self.base)?;
        private_directory(&self.directory)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(self.directory.join("index.lock"))?;
        lock.try_lock().context(
            "another cdu process is refreshing this cache; use --cached to browse its last committed index",
        )?;
        Ok(CacheLock(lock))
    }
}

fn resolve_base(base: Option<&Path>) -> Result<PathBuf> {
    let base = match base {
        Some(base) => std::path::absolute(base)?,
        None => {
            if let Some(base) = env::var_os("CDU_CACHE_DIR") {
                std::path::absolute(base)?
            } else if let Some(base) =
                env::var_os("XDG_CACHE_HOME").filter(|p| Path::new(p).is_absolute())
            {
                PathBuf::from(base).join("cdu")
            } else {
                PathBuf::from(env::var_os("HOME").context("HOME is unset; pass --cache-dir")?)
                    .join(".cache/cdu")
            }
        }
    };
    canonicalize_pending(&base)
}

fn checkpoint_reusable(candidate: &Cache, target: &Path, cached_only: bool) -> bool {
    if !crate::journal::exists(candidate) || target.starts_with(&candidate.base) {
        return false;
    }
    let Ok(loaded) = crate::journal::load(candidate) else {
        return false;
    };
    if loaded.tree.directories.len() <= 1 {
        return false;
    }
    let Ok(root_dir) = loaded.tree.dir(crate::model::ROOT as u32) else {
        return false;
    };
    if !cached_only {
        let Ok(meta) = fs::symlink_metadata(&candidate.root) else {
            return false;
        };
        if !meta.is_dir() || crate::model::Info::from(&meta).identity != root_dir.info.identity {
            return false;
        }
    }
    loaded
        .tree
        .can_reuse_scope(target, &candidate.base, cached_only)
}

fn canonicalize_pending(path: &Path) -> Result<PathBuf> {
    let absolute = std::path::absolute(path)?;
    if let Ok(path) = fs::canonicalize(&absolute) {
        return Ok(path);
    }
    let mut existing = absolute.as_path();
    let mut missing = Vec::<OsString>::new();
    while !existing.exists() {
        missing.push(
            existing
                .file_name()
                .context("cache path has no existing ancestor")?
                .to_owned(),
        );
        existing = existing
            .parent()
            .context("cache path has no existing ancestor")?;
    }
    let mut canonical = fs::canonicalize(existing)?;
    for component in missing.into_iter().rev() {
        canonical.push(component);
    }
    Ok(canonical)
}

fn private_directory(path: &Path) -> Result<()> {
    DirBuilder::new().recursive(true).mode(0o700).create(path)?;
    let metadata = fs::symlink_metadata(path)?;
    // getuid has no pointer arguments or other safety preconditions.
    let uid = unsafe { libc::geteuid() };
    ensure!(
        metadata.is_dir() && !metadata.file_type().is_symlink() && metadata.uid() == uid,
        "cache directory must be a real directory owned by the current user: {}",
        path.display()
    );
    ensure!(
        metadata.mode() & 0o077 == 0,
        "cache directory must be private (chmod 700): {}",
        path.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::unix::fs::symlink;

    #[test]
    fn dropping_a_cache_lock_unlocks_inherited_descriptors() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        fs::create_dir(&root).unwrap();
        let cache = Cache::new(&root, Some(&temp.path().join("cache")), false).unwrap();
        let lock = cache.lock().unwrap();
        let duplicate = unsafe { libc::fcntl(lock.0.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
        assert!(duplicate >= 0);
        let duplicate = unsafe { File::from_raw_fd(duplicate) };
        drop(lock);
        let reacquired = cache.lock().unwrap();
        drop(reacquired);
        drop(duplicate);
    }

    #[test]
    fn missing_cache_paths_resolve_symlinked_ancestors() {
        let temp = tempfile::tempdir().unwrap();
        let real = temp.path().join("real");
        let alias = temp.path().join("alias");
        fs::create_dir(&real).unwrap();
        symlink(&real, &alias).unwrap();
        assert_eq!(
            canonicalize_pending(&alias.join("missing/cache")).unwrap(),
            fs::canonicalize(&real).unwrap().join("missing/cache")
        );
    }

    #[test]
    fn resolve_walks_up_to_nearest_reusable_ancestor_and_respects_boundaries() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        let a = root.join("a");
        let deep = a.join("b/c");
        fs::create_dir_all(&deep).unwrap();
        fs::write(deep.join("file"), b"hello").unwrap();
        let cache_base = temp.path().join("cache");
        let quick = crate::scan::Options {
            exact: false,
            audit: crate::estimate::AuditOptions {
                sample: 0,
                priority: 0,
                ..crate::estimate::AuditOptions::default()
            },
        };

        let root_cache = Cache::new(&root, Some(&cache_base), false).unwrap();
        drop(
            crate::fast::scan(
                root_cache.clone(),
                &quick,
                1,
                std::sync::Arc::new(crate::scan::Progress::default()),
                None,
            )
            .unwrap(),
        );

        let via_root = Cache::resolve(&deep, Some(&cache_base), false, false).unwrap();
        assert!(via_root.reused_ancestor());
        assert_eq!(via_root.cache.directory, root_cache.directory);
        assert_eq!(via_root.target, fs::canonicalize(&deep).unwrap());

        // Different one_file_system flag must not reuse a non-matching ancestor cache.
        let one_fs = Cache::resolve(&deep, Some(&cache_base), true, false).unwrap();
        assert!(!one_fs.reused_ancestor());

        // A closer ancestor cache takes precedence over a higher one.
        let a_cache = Cache::new(&a, Some(&cache_base), false).unwrap();
        drop(
            crate::fast::scan(
                a_cache.clone(),
                &quick,
                1,
                std::sync::Arc::new(crate::scan::Progress::default()),
                None,
            )
            .unwrap(),
        );
        let via_a = Cache::resolve(&deep, Some(&cache_base), false, false).unwrap();
        assert!(via_a.reused_ancestor());
        assert_eq!(via_a.cache.directory, a_cache.directory);

        // An exact cache match wins over ancestors.
        let exact_a = Cache::resolve(&a, Some(&cache_base), false, false).unwrap();
        assert!(!exact_a.reused_ancestor());
        assert_eq!(exact_a.cache.directory, a_cache.directory);

        // Newly created subdirectory: live mode reuses ancestor, --cached requires presence.
        let fresh = a.join("fresh");
        fs::create_dir(&fresh).unwrap();
        let live_fresh = Cache::resolve(&fresh, Some(&cache_base), false, false).unwrap();
        assert!(live_fresh.reused_ancestor());
        assert_eq!(live_fresh.cache.directory, a_cache.directory);
        let cached_fresh = Cache::resolve(&fresh, Some(&cache_base), false, true).unwrap();
        assert!(!cached_fresh.reused_ancestor());
    }

    #[test]
    fn resolve_skips_replaced_ancestor_and_supports_legacy_sqlite_in_cached_mode() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        let child = root.join("child");
        fs::create_dir_all(&child).unwrap();
        fs::write(child.join("data"), b"hello").unwrap();
        let cache_base = temp.path().join("cache");
        let quick = crate::scan::Options {
            exact: false,
            audit: crate::estimate::AuditOptions {
                sample: 0,
                priority: 0,
                ..crate::estimate::AuditOptions::default()
            },
        };

        // Legacy SQLite cache at root is reusable in --cached mode, not in live mode.
        let root_cache = Cache::new(&root, Some(&cache_base), false).unwrap();
        crate::scan::Scanner::open(root_cache.clone())
            .unwrap()
            .refresh(&quick)
            .unwrap();
        let cached_legacy = Cache::resolve(&child, Some(&cache_base), false, true).unwrap();
        assert!(cached_legacy.reused_ancestor());
        assert_eq!(cached_legacy.cache.directory, root_cache.directory);
        let live_legacy = Cache::resolve(&child, Some(&cache_base), false, false).unwrap();
        assert!(!live_legacy.reused_ancestor());

        // Checkpoint cache whose root directory was replaced on disk must not be reused.
        drop(
            crate::fast::scan(
                root_cache.clone(),
                &quick,
                1,
                std::sync::Arc::new(crate::scan::Progress::default()),
                None,
            )
            .unwrap(),
        );
        fs::rename(&root, temp.path().join("old-root")).unwrap();
        fs::create_dir_all(&child).unwrap();
        let after_replace = Cache::resolve(&child, Some(&cache_base), false, false).unwrap();
        assert!(!after_replace.reused_ancestor());
    }
}
