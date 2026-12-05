use fs2::FileExt;
use serde::{de::DeserializeOwned, Serialize};
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
};
const MAX_FRAME: usize = 2 * 1024 * 1024;
const MAGIC: &[u8; 8] = b"NXWAL001";
pub struct Wal {
    file: File,
    failed: bool,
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
        file.seek(SeekFrom::End(0))?;
        Ok((
            Self {
                file,
                failed: false,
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
            self.file.write_all(&data)?;
            self.file.sync_all()
        })();
        if result.is_err() {
            self.failed = true;
        }
        result
    }
}
