use std::fmt::Display;
use std::io;
use std::path::{Path, PathBuf};

use either::Either;
use tempfile::TempDir;
use tokio::io::AsyncRead;

use uv_cache::ArchiveFiles;
use uv_extract::dirhash::{HashedFile, UnzipOutput, dirhash_path};
use uv_fs::PortablePath;
use uv_install_wheel::{ArchiveFileMetadata, validate_and_heal_record};

use crate::Error;

/// A temporary directory and configuration for extracting a wheel.
pub(crate) struct WheelExtractor {
    temp_dir: TempDir,
    content_addressed: bool,
}

/// An extracted wheel that owns its temporary directory until persistence.
pub(crate) struct ExtractedWheel {
    temp_dir: TempDir,
    files: UnzipOutput,
}

impl WheelExtractor {
    /// Create a temporary directory under the cache root for extracting a wheel.
    pub(crate) fn new(root: &Path, content_addressed: bool) -> io::Result<Self> {
        Ok(Self {
            temp_dir: tempfile::tempdir_in(root)?,
            content_addressed,
        })
    }

    /// Extract a wheel from a streaming reader, optionally retaining its per-file digests.
    ///
    /// See [`uv_extract::stream::unzip`] for buffering, cleanup, and download hash requirements.
    pub(crate) async fn extract_streaming<R>(
        self,
        reader: R,
        ranges: Option<uv_extract::stream::ZipRanges>,
    ) -> Result<ExtractedWheel, uv_extract::Error>
    where
        R: AsyncRead + Unpin,
    {
        let (temp_dir, files) = uv_extract::stream::unzip_streaming(
            reader,
            self.temp_dir,
            self.content_addressed,
            ranges,
        )
        .await?;
        Ok(ExtractedWheel { temp_dir, files })
    }

    /// Extract a wheel from a seekable file, optionally retaining its per-file digests.
    pub(crate) fn extract_seekable(
        self,
        reader: fs_err::File,
    ) -> Result<ExtractedWheel, uv_extract::Error> {
        let files = if self.content_addressed {
            let (files, tree) = uv_extract::unzip_and_hash(reader, self.temp_dir.path())?;
            UnzipOutput::Hashed { files, tree }
        } else {
            UnzipOutput::Unhashed(uv_extract::unzip(reader, self.temp_dir.path())?)
        };
        Ok(ExtractedWheel {
            temp_dir: self.temp_dir,
            files,
        })
    }
}

impl ExtractedWheel {
    /// Collect paths from the ZIP entries while we still have their executable bits.
    pub(crate) fn archive_file_metadata(&self) -> ArchiveFileMetadata {
        let files = match &self.files {
            UnzipOutput::Unhashed(files) => {
                Either::Left(files.iter().map(|file| (file.path(), file.is_executable())))
            }
            UnzipOutput::Hashed { files, .. } => {
                Either::Right(files.iter().map(|file| (file.path(), file.is_executable())))
            }
        };
        ArchiveFileMetadata::from_files(files)
    }

    pub(crate) fn into_parts(self) -> (TempDir, UnzipOutput) {
        (self.temp_dir, self.files)
    }

    /// Heal the wheel's `RECORD` and keep its hash tree consistent with the repaired contents.
    pub(crate) fn validate_and_heal_record(&mut self, dist: impl Display) -> Result<(), Error> {
        let root = self.temp_dir.path();
        let files = match &self.files {
            UnzipOutput::Unhashed(files) => {
                Either::Left(files.iter().map(|file| (file.path(), file.size())))
            }
            UnzipOutput::Hashed { files, .. } => {
                Either::Right(files.iter().map(|file| (file.path(), file.size())))
            }
        };
        let Some(record_path) =
            validate_and_heal_record(root, files, dist).map_err(Error::InstallWheelError)?
        else {
            return Ok(());
        };
        let UnzipOutput::Hashed { files, tree } = &mut self.files else {
            return Ok(());
        };

        let hash = dirhash_path(&root.join(&record_path)).map_err(|err| {
            Error::Extract(
                record_path.display().to_string(),
                uv_extract::Error::from(err),
            )
        })?;
        // Healing replaces `RECORD` with a non-executable file. Discard the original entry
        // so its executable bit doesn't contribute to the archive key.
        files.retain(|file| file.path() != record_path);
        let record_path = PortablePath::from(record_path.as_path()).to_string();
        tree.update_file(&record_path, hash)
            .map_err(|err| Error::Extract(record_path, uv_extract::Error::from(err)))
    }
}

/// Return the path in the shared file store for eligible wheel files.
pub(crate) fn shared_file_path(objects: &ArchiveFiles, file: &HashedFile) -> Option<PathBuf> {
    // Sharing tiny files like empty `__init__.py` files saves little space and can
    // exhaust the filesystem's hardlink limit.
    const MIN_FILE_SIZE: u64 = 1024;
    if file.size() < MIN_FILE_SIZE {
        return None;
    }

    // Healing `RECORD` can change the bytes of an alias like `record` after hashing.
    // Keep the wheel's entire `.dist-info` directory private to the archive.
    if file
        .path()
        .parent()
        .and_then(|parent| parent.iter().next())
        .and_then(|root| Path::new(root).extension())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("dist-info"))
    {
        return None;
    }

    Some(objects.file(&file.object_digest_hex()))
}
