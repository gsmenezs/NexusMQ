use fs2::FileExt;
use serde::{de::DeserializeOwned, Serialize};
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
    time::Instant,
};
const MAX_FRAME: usize = 2 * 1024 * 1024;
const MAGIC: &[u8; 8] = b"NXWAL001";
pub struct Wal {
    file: File,
    failed: bool,
    pending: u64,
    syncs: u64,
    synced_events: u64,
    sync_seconds: f64,
    max_batch: u64,
    #[cfg(test)]
    fail_next_sync: bool,
}
impl Wal {
    pub fn open<T: DeserializeOwned>(dir: &Path) -> io::Result<(Self, Vec<T>)> {
        std::fs::create_dir_all(dir)?;
        let path = dir.join("events.wal");
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        FileExt::try_lock_exclusive(&file)?;
        if file.metadata()?.len() == 0 {
            file.write_all(MAGIC)?;
            file.sync_all()?;
            #[cfg(unix)]
            File::open(dir)?.sync_all()?;
        }
        file.seek(SeekFrom::Start(0))?;
        let mut magic = [0; 8];
        file.read_exact(&mut magic)?;
        if &magic != MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid WAL version",
            ));
        }
        let mut events = Vec::new();
        let mut pos = 8u64;
        let len = file.metadata()?.len();
        while pos < len {
            let remaining = len - pos;
            if remaining < 8 {
                file.set_len(pos)?;
                file.sync_all()?;
                break;
            }
            let mut header = [0; 8];
            file.read_exact(&mut header)?;
            let size = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
            let crc = u32::from_le_bytes(header[4..].try_into().unwrap());
            if size == 0 || size > MAX_FRAME {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid frame size",
                ));
            }
            if remaining < 8 + size as u64 {
                file.set_len(pos)?;
                file.sync_all()?;
                break;
            }
            let mut data = vec![0; size];
            file.read_exact(&mut data)?;
            if crc32fast::hash(&data) != crc {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "WAL checksum mismatch; refusing recovery",
                ));
            }
            events.push(serde_json::from_slice(&data).map_err(io::Error::other)?);
            pos += 8 + size as u64;
        }
        // Make complete recovered records durable before they can be observed again.
        file.sync_all()?;
        file.seek(SeekFrom::End(0))?;
        Ok((
            Self {
                file,
                failed: false,
                pending: 0,
                syncs: 0,
                synced_events: 0,
                sync_seconds: 0.0,
                max_batch: 0,
                #[cfg(test)]
                fail_next_sync: false,
            },
            events,
        ))
    }
    pub fn append<T: Serialize>(&mut self, value: &T) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("WAL unavailable"));
        }
        let data = serde_json::to_vec(value).map_err(io::Error::other)?;
        if data.is_empty() || data.len() > MAX_FRAME {
            return Err(io::Error::other("frame size outside limits"));
        }
        let result = (|| {
            self.file.write_all(&(data.len() as u32).to_le_bytes())?;
            self.file.write_all(&crc32fast::hash(&data).to_le_bytes())?;
            self.file.write_all(&data)
        })();
        if result.is_err() {
            self.failed = true;
        } else {
            self.pending += 1;
        }
        result
    }
    /// A successful return establishes durability for every pending record.
    pub fn sync_pending(&mut self) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("WAL unavailable"));
        }
        if self.pending == 0 {
            return Ok(());
        }
        #[cfg(test)]
        if std::mem::take(&mut self.fail_next_sync) {
            self.failed = true;
            return Err(io::Error::other("injected sync failure"));
        }
        let start = Instant::now();
        if let Err(error) = self.file.sync_all() {
            self.failed = true;
            return Err(error);
        }
        self.sync_seconds += start.elapsed().as_secs_f64();
        self.syncs = self.syncs.saturating_add(1);
        self.synced_events = self.synced_events.saturating_add(self.pending);
        self.max_batch = self.max_batch.max(self.pending);
        self.pending = 0;
        Ok(())
    }

    #[cfg(test)]
    pub fn inject_sync_failure(&mut self) {
        self.fail_next_sync = true;
    }

    pub fn metrics(&self) -> String {
        format!(
            concat!(
                "# TYPE nexus_wal_syncs_total counter\n",
                "nexus_wal_syncs_total {}\n",
                "# TYPE nexus_wal_synced_events_total counter\n",
                "nexus_wal_synced_events_total {}\n",
                "# TYPE nexus_wal_sync_duration_seconds_total counter\n",
                "nexus_wal_sync_duration_seconds_total {}\n",
                "# TYPE nexus_wal_max_batch_events gauge\n",
                "nexus_wal_max_batch_events {}\n"
            ),
            self.syncs, self.synced_events, self.sync_seconds, self.max_batch
        )
    }
}
