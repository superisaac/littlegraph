use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};

use crate::error::{Neo4jStoreError, Result};

const JOURNAL_NAME: &str = ".littlegraph-write-journal";
const MAGIC: &[u8; 8] = b"LGJRNL01";
const COMMIT_MARKER: &[u8; 8] = b"COMMIT01";
const VERSION: u32 = 2;
const LEGACY_VERSION: u32 = 1;

#[allow(dead_code)]
#[derive(Debug)]
pub(super) struct DatabaseLock {
    _file: File,
}

#[allow(dead_code)]
impl DatabaseLock {
    pub(super) fn acquire(database_directory: &Path) -> Result<Self> {
        let path = database_directory.join("database_lock");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(|source| Neo4jStoreError::DatabaseLock {
                path: path.clone(),
                source,
            })?;
        match file.try_lock() {
            Ok(()) => Ok(Self { _file: file }),
            Err(std::fs::TryLockError::WouldBlock) => {
                Err(Neo4jStoreError::DatabaseLocked { path }.into())
            }
            Err(std::fs::TryLockError::Error(source)) => {
                Err(Neo4jStoreError::DatabaseLock { path, source }.into())
            }
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct FilePatch {
    relative_path: PathBuf,
    original_len: u64,
    offset: u64,
    before: Vec<u8>,
    after: Vec<u8>,
}

#[derive(Clone, Debug)]
pub(super) struct ChangeSet {
    database_directory: PathBuf,
    store_identity: u64,
    patches: Vec<FilePatch>,
}

#[allow(dead_code)]
impl ChangeSet {
    pub(super) fn new(database_directory: impl AsRef<Path>) -> Result<Self> {
        let database_directory = database_directory.as_ref().to_path_buf();
        let store_identity = store_identity(&database_directory)?;
        Ok(Self {
            database_directory,
            store_identity,
            patches: Vec::new(),
        })
    }

    pub(super) fn overwrite(
        &mut self,
        relative_path: impl AsRef<Path>,
        offset: u64,
        after: Vec<u8>,
    ) -> Result<()> {
        let relative_path = validate_relative_path(relative_path.as_ref(), self.journal_path())?;
        let path = store_path(
            &self.database_directory,
            &relative_path,
            self.journal_path(),
        )?;
        let mut file = File::open(&path).map_err(|source| Neo4jStoreError::Read {
            path: path.clone(),
            source,
        })?;
        let original_len = file
            .metadata()
            .map_err(|source| Neo4jStoreError::Read {
                path: path.clone(),
                source,
            })?
            .len();
        let end = offset
            .checked_add(after.len() as u64)
            .ok_or_else(|| invalid_journal(self.journal_path(), "patch end offset overflow"))?;
        if end > original_len {
            return Err(invalid_journal(
                self.journal_path(),
                format!(
                    "overwrite of {} ends at {end}, beyond file length {original_len}",
                    relative_path.display()
                ),
            ));
        }
        file.seek(SeekFrom::Start(offset))
            .and_then(|_| {
                let mut before = vec![0_u8; after.len()];
                file.read_exact(&mut before)?;
                Ok(before)
            })
            .map(|before| {
                self.patches.push(FilePatch {
                    relative_path,
                    original_len,
                    offset,
                    before,
                    after,
                });
            })
            .map_err(|source| Neo4jStoreError::Read { path, source }.into())
    }

    pub(super) fn append(
        &mut self,
        relative_path: impl AsRef<Path>,
        after: Vec<u8>,
    ) -> Result<u64> {
        if after.is_empty() {
            return Err(invalid_journal(
                self.journal_path(),
                "append patch cannot be empty",
            ));
        }
        let relative_path = validate_relative_path(relative_path.as_ref(), self.journal_path())?;
        let path = store_path(
            &self.database_directory,
            &relative_path,
            self.journal_path(),
        )?;
        let original_len = fs::metadata(&path)
            .map_err(|source| Neo4jStoreError::Read {
                path: path.clone(),
                source,
            })?
            .len();
        self.patches.push(FilePatch {
            relative_path,
            original_len,
            offset: original_len,
            before: Vec::new(),
            after,
        });
        Ok(original_len)
    }

    fn journal_path(&self) -> PathBuf {
        self.database_directory.join(JOURNAL_NAME)
    }

    fn validate(&self) -> Result<()> {
        if self.patches.is_empty() {
            return Err(invalid_journal(self.journal_path(), "change set is empty"));
        }
        let mut ranges: BTreeMap<&Path, Vec<(u64, u64, u64)>> = BTreeMap::new();
        for patch in &self.patches {
            let is_append = patch.before.is_empty()
                && !patch.after.is_empty()
                && patch.offset == patch.original_len;
            if patch.before.len() != patch.after.len() && !is_append {
                return Err(invalid_journal(
                    self.journal_path(),
                    "patch is neither a fixed-size overwrite nor an append",
                ));
            }
            let end = patch
                .offset
                .checked_add(patch.after.len() as u64)
                .ok_or_else(|| invalid_journal(self.journal_path(), "patch range overflow"))?;
            ranges.entry(&patch.relative_path).or_default().push((
                patch.offset,
                end,
                patch.original_len,
            ));
        }
        for (path, ranges) in &mut ranges {
            ranges.sort_unstable();
            let original_len = ranges[0].2;
            for pair in ranges.windows(2) {
                if pair[0].1 > pair[1].0 {
                    return Err(invalid_journal(
                        self.journal_path(),
                        format!("overlapping patches for {}", path.display()),
                    ));
                }
                if pair[1].2 != original_len {
                    return Err(invalid_journal(
                        self.journal_path(),
                        format!("inconsistent original length for {}", path.display()),
                    ));
                }
            }
        }
        Ok(())
    }
}

#[allow(dead_code)]
pub(super) fn commit(change_set: &ChangeSet) -> Result<()> {
    change_set.validate()?;
    let journal_path = change_set.journal_path();
    let mut journal = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&journal_path)
        .map_err(|source| Neo4jStoreError::Write {
            path: journal_path.clone(),
            source,
        })?;
    let encoded = encode(change_set)?;
    journal
        .write_all(&encoded)
        .and_then(|_| journal.sync_all())
        .map_err(|source| Neo4jStoreError::Write {
            path: journal_path.clone(),
            source,
        })?;

    apply_patches(change_set, PatchImage::After)?;
    journal
        .write_all(COMMIT_MARKER)
        .and_then(|_| journal.sync_all())
        .map_err(|source| Neo4jStoreError::Write {
            path: journal_path.clone(),
            source,
        })?;
    drop(journal);
    remove_journal(&change_set.database_directory, &journal_path)
}

#[allow(dead_code)]
pub(super) fn recover(database_directory: &Path) -> Result<bool> {
    let journal_path = database_directory.join(JOURNAL_NAME);
    if !journal_path.exists() {
        return Ok(false);
    }
    let bytes = fs::read(&journal_path).map_err(|source| Neo4jStoreError::Read {
        path: journal_path.clone(),
        source,
    })?;
    let (change_set, committed) = decode(database_directory, &journal_path, &bytes)?;
    if change_set.store_identity != store_identity(database_directory)? {
        return Err(invalid_journal(
            &journal_path,
            "journal store identity does not match this database",
        ));
    }
    if committed {
        verify_patches(&change_set, PatchImage::After)?;
    } else {
        apply_patches(&change_set, PatchImage::Before)?;
    }
    remove_journal(database_directory, &journal_path)?;
    Ok(true)
}

#[derive(Clone, Copy)]
enum PatchImage {
    Before,
    After,
}

fn apply_patches(change_set: &ChangeSet, image: PatchImage) -> Result<()> {
    for patch in &change_set.patches {
        let path = store_path(
            &change_set.database_directory,
            &patch.relative_path,
            change_set.journal_path(),
        )?;
        if patch.before.is_empty() {
            apply_append_patch(change_set, patch, &path, image)?;
            continue;
        }
        let expected = match image {
            PatchImage::Before => &patch.after,
            PatchImage::After => &patch.before,
        };
        let replacement = match image {
            PatchImage::Before => &patch.before,
            PatchImage::After => &patch.after,
        };
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|source| Neo4jStoreError::Write {
                path: path.clone(),
                source,
            })?;
        let mut current = vec![0_u8; expected.len()];
        file.seek(SeekFrom::Start(patch.offset))
            .and_then(|_| file.read_exact(&mut current))
            .map_err(|source| Neo4jStoreError::Read {
                path: path.clone(),
                source,
            })?;
        if current != *expected && current != *replacement {
            return Err(invalid_journal(
                change_set.journal_path(),
                format!(
                    "{} at offset {} matches neither journal image",
                    patch.relative_path.display(),
                    patch.offset
                ),
            ));
        }
        file.seek(SeekFrom::Start(patch.offset))
            .and_then(|_| file.write_all(replacement))
            .and_then(|_| file.sync_all())
            .map_err(|source| Neo4jStoreError::Write { path, source })?;
    }
    Ok(())
}

fn verify_append_patch(
    change_set: &ChangeSet,
    patch: &FilePatch,
    path: &Path,
    image: PatchImage,
) -> Result<()> {
    let expected_len = match image {
        PatchImage::Before => patch.original_len,
        PatchImage::After => patch
            .original_len
            .checked_add(patch.after.len() as u64)
            .ok_or_else(|| invalid_journal(change_set.journal_path(), "append length overflow"))?,
    };
    let mut file = File::open(path).map_err(|source| Neo4jStoreError::Read {
        path: path.to_path_buf(),
        source,
    })?;
    let actual_len = file
        .metadata()
        .map_err(|source| Neo4jStoreError::Read {
            path: path.to_path_buf(),
            source,
        })?
        .len();
    if actual_len != expected_len {
        return Err(invalid_journal(
            change_set.journal_path(),
            format!(
                "committed append {} has length {actual_len}, expected {expected_len}",
                patch.relative_path.display()
            ),
        ));
    }
    if matches!(image, PatchImage::After) {
        let mut current = vec![0_u8; patch.after.len()];
        file.seek(SeekFrom::Start(patch.offset))
            .and_then(|_| file.read_exact(&mut current))
            .map_err(|source| Neo4jStoreError::Read {
                path: path.to_path_buf(),
                source,
            })?;
        if current != patch.after {
            return Err(invalid_journal(
                change_set.journal_path(),
                format!(
                    "committed append {} does not match store",
                    patch.relative_path.display()
                ),
            ));
        }
    }
    Ok(())
}

fn apply_append_patch(
    change_set: &ChangeSet,
    patch: &FilePatch,
    path: &Path,
    image: PatchImage,
) -> Result<()> {
    let appended_len = patch
        .original_len
        .checked_add(patch.after.len() as u64)
        .ok_or_else(|| invalid_journal(change_set.journal_path(), "append length overflow"))?;
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(|source| Neo4jStoreError::Write {
            path: path.to_path_buf(),
            source,
        })?;
    let current_len = file
        .metadata()
        .map_err(|source| Neo4jStoreError::Read {
            path: path.to_path_buf(),
            source,
        })?
        .len();
    if current_len != patch.original_len && current_len != appended_len {
        return Err(invalid_journal(
            change_set.journal_path(),
            format!(
                "{} length {current_len} matches neither append journal image",
                patch.relative_path.display()
            ),
        ));
    }
    if current_len == appended_len {
        let mut current = vec![0_u8; patch.after.len()];
        file.seek(SeekFrom::Start(patch.offset))
            .and_then(|_| file.read_exact(&mut current))
            .map_err(|source| Neo4jStoreError::Read {
                path: path.to_path_buf(),
                source,
            })?;
        if current != patch.after {
            return Err(invalid_journal(
                change_set.journal_path(),
                format!(
                    "{} appended bytes do not match the journal image",
                    patch.relative_path.display()
                ),
            ));
        }
    }
    match image {
        PatchImage::Before => file.set_len(patch.original_len),
        PatchImage::After if current_len == patch.original_len => file
            .seek(SeekFrom::Start(patch.offset))
            .and_then(|_| file.write_all(&patch.after)),
        PatchImage::After => Ok(()),
    }
    .and_then(|_| file.sync_all())
    .map_err(|source| Neo4jStoreError::Write {
        path: path.to_path_buf(),
        source,
    })?;
    Ok(())
}

fn verify_patches(change_set: &ChangeSet, image: PatchImage) -> Result<()> {
    for patch in &change_set.patches {
        let path = store_path(
            &change_set.database_directory,
            &patch.relative_path,
            change_set.journal_path(),
        )?;
        if patch.before.is_empty() {
            verify_append_patch(change_set, patch, &path, image)?;
            continue;
        }
        let expected = match image {
            PatchImage::Before => &patch.before,
            PatchImage::After => &patch.after,
        };
        let mut file = File::open(&path).map_err(|source| Neo4jStoreError::Read {
            path: path.clone(),
            source,
        })?;
        let mut current = vec![0_u8; expected.len()];
        file.seek(SeekFrom::Start(patch.offset))
            .and_then(|_| file.read_exact(&mut current))
            .map_err(|source| Neo4jStoreError::Read { path, source })?;
        if current != *expected {
            return Err(invalid_journal(
                change_set.journal_path(),
                format!(
                    "committed patch {} does not match store",
                    patch.relative_path.display()
                ),
            ));
        }
    }
    Ok(())
}

fn encode(change_set: &ChangeSet) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&VERSION.to_be_bytes());
    bytes.extend_from_slice(&change_set.store_identity.to_be_bytes());
    bytes.extend_from_slice(&(change_set.patches.len() as u32).to_be_bytes());
    for patch in &change_set.patches {
        let path = patch.relative_path.to_str().ok_or_else(|| {
            invalid_journal(change_set.journal_path(), "journal path is not UTF-8")
        })?;
        let path_len = u16::try_from(path.len())
            .map_err(|_| invalid_journal(change_set.journal_path(), "journal path is too long"))?;
        let before_len = u32::try_from(patch.before.len()).map_err(|_| {
            invalid_journal(change_set.journal_path(), "journal patch is too large")
        })?;
        let after_len = u32::try_from(patch.after.len()).map_err(|_| {
            invalid_journal(change_set.journal_path(), "journal patch is too large")
        })?;
        bytes.extend_from_slice(&path_len.to_be_bytes());
        bytes.extend_from_slice(path.as_bytes());
        bytes.extend_from_slice(&patch.original_len.to_be_bytes());
        bytes.extend_from_slice(&patch.offset.to_be_bytes());
        bytes.extend_from_slice(&before_len.to_be_bytes());
        bytes.extend_from_slice(&after_len.to_be_bytes());
        bytes.extend_from_slice(&patch.before);
        bytes.extend_from_slice(&patch.after);
    }
    let checksum = checksum(&bytes);
    bytes.extend_from_slice(&checksum.to_be_bytes());
    Ok(bytes)
}

fn decode(
    database_directory: &Path,
    journal_path: &Path,
    bytes: &[u8],
) -> Result<(ChangeSet, bool)> {
    let committed = bytes.ends_with(COMMIT_MARKER);
    let marker_len = if committed {
        COMMIT_MARKER.len()
    } else {
        (1..COMMIT_MARKER.len())
            .rev()
            .find(|length| bytes.ends_with(&COMMIT_MARKER[..*length]))
            .unwrap_or(0)
    };
    let content_len = bytes
        .len()
        .checked_sub(marker_len)
        .and_then(|length| length.checked_sub(8))
        .ok_or_else(|| invalid_journal(journal_path, "journal is truncated"))?;
    let content = &bytes[..content_len];
    let stored_checksum = u64::from_be_bytes(
        bytes[content_len..content_len + 8]
            .try_into()
            .map_err(|_| invalid_journal(journal_path, "journal checksum is truncated"))?,
    );
    if checksum(content) != stored_checksum {
        return Err(invalid_journal(journal_path, "journal checksum mismatch"));
    }
    let mut cursor = Cursor::new(content, journal_path);
    if cursor.take(8)? != MAGIC {
        return Err(invalid_journal(journal_path, "invalid journal magic"));
    }
    let version = cursor.u32()?;
    if version != VERSION && version != LEGACY_VERSION {
        return Err(invalid_journal(journal_path, "unsupported journal version"));
    }
    let store_identity = cursor.u64()?;
    let patch_count = cursor.u32()? as usize;
    let mut patches = Vec::with_capacity(patch_count);
    for _ in 0..patch_count {
        let path_len = cursor.u16()? as usize;
        let path = std::str::from_utf8(cursor.take(path_len)?)
            .map_err(|_| invalid_journal(journal_path, "journal path is not UTF-8"))?;
        let relative_path = validate_relative_path(Path::new(path), journal_path)?;
        let original_len = cursor.u64()?;
        let offset = cursor.u64()?;
        let before_len = cursor.u32()? as usize;
        let after_len = if version == LEGACY_VERSION {
            before_len
        } else {
            cursor.u32()? as usize
        };
        let before = cursor.take(before_len)?.to_vec();
        let after = cursor.take(after_len)?.to_vec();
        patches.push(FilePatch {
            relative_path,
            original_len,
            offset,
            before,
            after,
        });
    }
    if !cursor.remaining().is_empty() {
        return Err(invalid_journal(journal_path, "journal has trailing data"));
    }
    let change_set = ChangeSet {
        database_directory: database_directory.to_path_buf(),
        store_identity,
        patches,
    };
    change_set.validate()?;
    Ok((change_set, committed))
}

struct Cursor<'a> {
    bytes: &'a [u8],
    offset: usize,
    journal_path: &'a Path,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8], journal_path: &'a Path) -> Self {
        Self {
            bytes,
            offset: 0,
            journal_path,
        }
    }

    fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        let end = self
            .offset
            .checked_add(length)
            .ok_or_else(|| invalid_journal(self.journal_path, "journal offset overflow"))?;
        let value = self
            .bytes
            .get(self.offset..end)
            .ok_or_else(|| invalid_journal(self.journal_path, "journal is truncated"))?;
        self.offset = end;
        Ok(value)
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(
            self.take(2)?.try_into().expect("two bytes"),
        ))
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(
            self.take(4)?.try_into().expect("four bytes"),
        ))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(
            self.take(8)?.try_into().expect("eight bytes"),
        ))
    }

    fn remaining(&self) -> &[u8] {
        &self.bytes[self.offset..]
    }
}

fn validate_relative_path(path: &Path, journal_path: impl AsRef<Path>) -> Result<PathBuf> {
    if path.as_os_str().is_empty()
        || path.is_absolute()
        || path
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
    {
        return Err(invalid_journal(
            journal_path.as_ref(),
            format!("unsafe store path {}", path.display()),
        ));
    }
    Ok(path.to_path_buf())
}

fn store_path(
    database_directory: &Path,
    relative: &Path,
    journal_path: impl AsRef<Path>,
) -> Result<PathBuf> {
    validate_relative_path(relative, journal_path.as_ref())?;
    let path = database_directory.join(relative);
    let canonical_database =
        database_directory
            .canonicalize()
            .map_err(|source| Neo4jStoreError::Read {
                path: database_directory.to_path_buf(),
                source,
            })?;
    let canonical_path = path
        .canonicalize()
        .map_err(|source| Neo4jStoreError::Read {
            path: path.clone(),
            source,
        })?;
    if !canonical_path.starts_with(canonical_database) {
        return Err(invalid_journal(
            journal_path.as_ref(),
            "store path escapes database directory",
        ));
    }
    Ok(canonical_path)
}

fn store_identity(database_directory: &Path) -> Result<u64> {
    let path = database_directory.join("neostore");
    let bytes = fs::read(&path).map_err(|source| Neo4jStoreError::Read { path, source })?;
    Ok(checksum(&bytes))
}

fn checksum(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in bytes {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn remove_journal(database_directory: &Path, journal_path: &Path) -> Result<()> {
    fs::remove_file(journal_path).map_err(|source| Neo4jStoreError::Write {
        path: journal_path.to_path_buf(),
        source,
    })?;
    File::open(database_directory)
        .and_then(|directory| directory.sync_all())
        .map_err(|source| Neo4jStoreError::Write {
            path: database_directory.to_path_buf(),
            source,
        })?;
    Ok(())
}

fn invalid_journal(path: impl AsRef<Path>, message: impl Into<String>) -> crate::Error {
    Neo4jStoreError::InvalidJournal {
        path: path.as_ref().to_path_buf(),
        message: message.into(),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn database() -> tempfile::TempDir {
        let directory = tempfile::tempdir().unwrap();
        fs::write(directory.path().join("neostore"), b"store-identity").unwrap();
        fs::write(directory.path().join("records.db"), b"abcdefghij").unwrap();
        directory
    }

    fn change_set(directory: &Path) -> ChangeSet {
        let mut change_set = ChangeSet::new(directory).unwrap();
        change_set
            .overwrite("records.db", 2, b"XYZ".to_vec())
            .unwrap();
        change_set
    }

    fn persist_journal(change_set: &ChangeSet, committed: bool) {
        let mut bytes = encode(change_set).unwrap();
        if committed {
            bytes.extend_from_slice(COMMIT_MARKER);
        }
        fs::write(change_set.journal_path(), bytes).unwrap();
    }

    #[test]
    fn database_lock_is_exclusive() {
        let directory = database();
        let first = DatabaseLock::acquire(directory.path()).unwrap();
        let error = DatabaseLock::acquire(directory.path()).unwrap_err();
        assert!(matches!(
            error,
            crate::Error::Neo4jStore(Neo4jStoreError::DatabaseLocked { .. })
        ));
        drop(first);
        DatabaseLock::acquire(directory.path()).unwrap();
    }

    #[test]
    fn commit_applies_all_patches_and_removes_the_journal() {
        let directory = database();
        let change_set = change_set(directory.path());

        commit(&change_set).unwrap();

        assert_eq!(
            fs::read(directory.path().join("records.db")).unwrap(),
            b"abXYZfghij"
        );
        assert!(!change_set.journal_path().exists());
    }

    #[test]
    fn commit_atomically_appends_to_a_store_file() {
        let directory = database();
        let mut change_set = ChangeSet::new(directory.path()).unwrap();
        assert_eq!(
            change_set.append("records.db", b"klmnop".to_vec()).unwrap(),
            10
        );

        commit(&change_set).unwrap();

        assert_eq!(
            fs::read(directory.path().join("records.db")).unwrap(),
            b"abcdefghijklmnop"
        );
    }

    #[test]
    fn commit_combines_an_append_and_overwrite_on_the_same_file() {
        let directory = database();
        let mut change_set = ChangeSet::new(directory.path()).unwrap();
        change_set.append("records.db", b"klmnop".to_vec()).unwrap();
        change_set
            .overwrite("records.db", 2, b"XYZ".to_vec())
            .unwrap();

        commit(&change_set).unwrap();

        assert_eq!(
            fs::read(directory.path().join("records.db")).unwrap(),
            b"abXYZfghijklmnop"
        );
    }

    #[test]
    fn recovery_rolls_back_an_uncommitted_partial_write_idempotently() {
        let directory = database();
        let change_set = change_set(directory.path());
        persist_journal(&change_set, false);
        fs::write(directory.path().join("records.db"), b"abXYZfghij").unwrap();

        assert!(recover(directory.path()).unwrap());
        assert_eq!(
            fs::read(directory.path().join("records.db")).unwrap(),
            b"abcdefghij"
        );
        assert!(!recover(directory.path()).unwrap());
    }

    #[test]
    fn recovery_truncates_an_uncommitted_append_idempotently() {
        let directory = database();
        let mut change_set = ChangeSet::new(directory.path()).unwrap();
        change_set.append("records.db", b"klmnop".to_vec()).unwrap();
        persist_journal(&change_set, false);
        fs::write(directory.path().join("records.db"), b"abcdefghijklmnop").unwrap();

        assert!(recover(directory.path()).unwrap());
        assert_eq!(
            fs::read(directory.path().join("records.db")).unwrap(),
            b"abcdefghij"
        );
    }

    #[test]
    fn recovery_rolls_back_store_and_id_header_patches_together() {
        let directory = database();
        fs::write(directory.path().join("records.db.id"), b"0123456789").unwrap();
        let mut change_set = ChangeSet::new(directory.path()).unwrap();
        change_set
            .overwrite("records.db", 2, b"XYZ".to_vec())
            .unwrap();
        change_set
            .overwrite("records.db.id", 4, b"ID".to_vec())
            .unwrap();
        persist_journal(&change_set, false);
        fs::write(directory.path().join("records.db"), b"abXYZfghij").unwrap();
        fs::write(directory.path().join("records.db.id"), b"0123ID6789").unwrap();

        assert!(recover(directory.path()).unwrap());
        assert_eq!(
            fs::read(directory.path().join("records.db")).unwrap(),
            b"abcdefghij"
        );
        assert_eq!(
            fs::read(directory.path().join("records.db.id")).unwrap(),
            b"0123456789"
        );
    }

    #[test]
    fn recovery_rolls_back_after_a_partial_commit_marker() {
        let directory = database();
        let change_set = change_set(directory.path());
        let mut bytes = encode(&change_set).unwrap();
        bytes.extend_from_slice(&COMMIT_MARKER[..3]);
        fs::write(change_set.journal_path(), bytes).unwrap();
        fs::write(directory.path().join("records.db"), b"abXYZfghij").unwrap();

        assert!(recover(directory.path()).unwrap());
        assert_eq!(
            fs::read(directory.path().join("records.db")).unwrap(),
            b"abcdefghij"
        );
    }

    #[test]
    fn recovery_finishes_cleanup_after_the_commit_marker() {
        let directory = database();
        let change_set = change_set(directory.path());
        persist_journal(&change_set, true);
        fs::write(directory.path().join("records.db"), b"abXYZfghij").unwrap();

        assert!(recover(directory.path()).unwrap());
        assert_eq!(
            fs::read(directory.path().join("records.db")).unwrap(),
            b"abXYZfghij"
        );
        assert!(!change_set.journal_path().exists());
    }

    #[test]
    fn committed_append_recovery_requires_the_complete_after_image() {
        let directory = database();
        let mut change_set = ChangeSet::new(directory.path()).unwrap();
        change_set.append("records.db", b"klmnop".to_vec()).unwrap();
        persist_journal(&change_set, true);

        let error = recover(directory.path()).unwrap_err();
        assert!(error.to_string().contains("expected 16"));
    }

    #[test]
    fn recovery_rejects_corrupt_and_foreign_journals() {
        let directory = database();
        let change_set = change_set(directory.path());
        persist_journal(&change_set, false);
        let journal_path = change_set.journal_path();
        let mut bytes = fs::read(&journal_path).unwrap();
        bytes[12] ^= 0xff;
        fs::write(&journal_path, bytes).unwrap();
        let error = recover(directory.path()).unwrap_err();
        assert!(error.to_string().contains("checksum mismatch"));

        fs::remove_file(&journal_path).unwrap();
        persist_journal(&change_set, false);
        fs::write(directory.path().join("neostore"), b"different-store").unwrap();
        let error = recover(directory.path()).unwrap_err();
        assert!(error.to_string().contains("identity does not match"));
    }

    #[test]
    fn change_set_rejects_unsafe_paths_and_overlapping_patches() {
        let directory = database();
        let mut change_set = ChangeSet::new(directory.path()).unwrap();
        assert!(change_set.overwrite("../records.db", 0, vec![1]).is_err());
        change_set
            .overwrite("records.db", 1, vec![1, 2, 3])
            .unwrap();
        change_set.overwrite("records.db", 3, vec![4, 5]).unwrap();
        assert!(change_set
            .validate()
            .unwrap_err()
            .to_string()
            .contains("overlapping"));
    }
}
