use crate::binary::{self, MAX_FRAME};
use fs2::FileExt;
use serde::{de::DeserializeOwned, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    time::Instant,
};

const LEGACY: &[u8; 8] = b"NXWAL001";
const GUARD: &[u8; 8] = b"NXWAL002";
const SEGMENT: &[u8; 8] = b"NXSEG001";
const HEADER: u64 = 32;
const FRAME_HEADER: u64 = 12;
const LEGACY_MAX: usize = 2 * 1024 * 1024;
const DEFAULT_SEGMENT: u64 = 256 * 1024 * 1024;
const MIN_SEGMENT: u64 = 64 * 1024;
const MAX_SEGMENT: u64 = 4 * 1024 * 1024 * 1024;

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
fn sync_dir(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}
fn ensure_dir(path: &Path) -> io::Result<()> {
    if path.is_dir() {
        return Ok(());
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    ensure_dir(parent)?;
    match fs::create_dir(path) {
        Ok(()) => sync_dir(parent),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists && path.is_dir() => Ok(()),
        Err(e) => Err(e),
    }
}
fn segment_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:020}.seg"))
}
fn segment_header(id: u64, first: u64) -> [u8; 32] {
    let mut header = [0; 32];
    header[..8].copy_from_slice(SEGMENT);
    header[8..16].copy_from_slice(&id.to_le_bytes());
    header[16..24].copy_from_slice(&first.to_le_bytes());
    let crc = crc32fast::hash(&header[..24]);
    header[24..28].copy_from_slice(&crc.to_le_bytes());
    header
}
fn create_segment(dir: &Path, id: u64, first: u64) -> io::Result<File> {
    let next = dir.join(".next");
    let final_path = segment_path(dir, id);
    if final_path.exists() {
        return Err(invalid("segment already exists"));
    }
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&next)?;
    file.write_all(&segment_header(id, first))?;
    file.sync_all()?;
    fs::rename(&next, final_path)?;
    sync_dir(dir)?;
    Ok(file)
}
fn write_frame(file: &mut File, data: &[u8]) -> io::Result<()> {
    let size = u32::try_from(data.len()).map_err(io::Error::other)?;
    let mut header = [0; 12];
    header[..4].copy_from_slice(&size.to_le_bytes());
    header[4..8].copy_from_slice(&(!size).to_le_bytes());
    header[8..].copy_from_slice(&crc32fast::hash(data).to_le_bytes());
    file.write_all(&header)?;
    file.write_all(data)
}
fn repair_tail(file: &File, pos: u64, active: bool) -> io::Result<()> {
    if !active {
        return Err(invalid("incomplete frame in sealed segment"));
    }
    file.set_len(pos)?;
    file.sync_all()
}
fn read_segment<T: DeserializeOwned>(
    file: &mut File,
    id: u64,
    first: u64,
    active: bool,
    events: &mut Vec<T>,
) -> io::Result<u64> {
    let len = file.metadata()?.len();
    let mut header = [0; 32];
    file.read_exact(&mut header)?;
    if header != segment_header(id, first) {
        return Err(invalid("invalid segment header or record sequence"));
    }
    let mut pos = HEADER;
    while pos < len {
        if len - pos < FRAME_HEADER {
            repair_tail(file, pos, active)?;
            break;
        }
        let mut head = [0; 12];
        file.read_exact(&mut head)?;
        let size = u32::from_le_bytes(head[..4].try_into().unwrap());
        let inverse = u32::from_le_bytes(head[4..8].try_into().unwrap());
        let crc = u32::from_le_bytes(head[8..].try_into().unwrap());
        if inverse != !size || size == 0 || size as usize > MAX_FRAME {
            return Err(invalid("invalid binary frame header"));
        }
        if len - pos - FRAME_HEADER < u64::from(size) {
            repair_tail(file, pos, active)?;
            break;
        }
        let mut data = vec![0; size as usize];
        file.read_exact(&mut data)?;
        if crc32fast::hash(&data) != crc {
            return Err(invalid("binary WAL checksum mismatch"));
        }
        events.push(binary::decode(&data)?);
        pos += FRAME_HEADER + u64::from(size);
    }
    file.sync_all()?;
    file.seek(SeekFrom::End(0))?;
    Ok(pos)
}
fn read_legacy<T: DeserializeOwned>(file: &mut File) -> io::Result<Vec<T>> {
    file.seek(SeekFrom::Start(8))?;
    let len = file.metadata()?.len();
    let mut pos = 8;
    let mut events = Vec::new();
    while pos < len {
        if len - pos < 8 {
            repair_tail(file, pos, true)?;
            break;
        }
        let mut header = [0; 8];
        file.read_exact(&mut header)?;
        let size = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(header[4..].try_into().unwrap());
        if size == 0 || size > LEGACY_MAX {
            return Err(invalid("invalid legacy frame size"));
        }
        if len - pos - 8 < size as u64 {
            repair_tail(file, pos, true)?;
            break;
        }
        let mut data = vec![0; size];
        file.read_exact(&mut data)?;
        if crc32fast::hash(&data) != crc {
            return Err(invalid("legacy WAL checksum mismatch"));
        }
        events.push(serde_json::from_slice(&data).map_err(io::Error::other)?);
        pos += 8 + size as u64;
    }
    file.sync_all()?;
    Ok(events)
}
fn stage<T: Serialize>(dir: &Path, events: &[T], target: u64) -> io::Result<()> {
    if dir.exists() {
        fs::remove_dir_all(dir)?;
    }
    fs::create_dir(dir)?;
    let mut id = 0;
    let mut pos = HEADER;
    let mut file = create_segment(dir, id, 0)?;
    for (ordinal, event) in events.iter().enumerate() {
        let data = binary::encode(event)?;
        let bytes = FRAME_HEADER + data.len() as u64;
        if pos > HEADER && pos + bytes > target {
            file.sync_all()?;
            id += 1;
            file = create_segment(dir, id, ordinal as u64)?;
            pos = HEADER;
        }
        write_frame(&mut file, &data)?;
        pos += bytes;
    }
    file.sync_all()?;
    sync_dir(dir)?;
    sync_dir(
        dir.parent()
            .ok_or_else(|| invalid("staging has no parent"))?,
    )
}
fn list_segments(dir: &Path) -> io::Result<Vec<u64>> {
    let mut ids = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            return Err(invalid("unexpected segment directory entry"));
        }
        let name = entry.file_name();
        if name == ".next" {
            continue;
        }
        let name = name
            .to_str()
            .ok_or_else(|| invalid("non-UTF8 segment name"))?;
        let stem = name
            .strip_suffix(".seg")
            .ok_or_else(|| invalid("unexpected segment file"))?;
        let id: u64 = stem.parse().map_err(io::Error::other)?;
        if stem != format!("{id:020}") {
            return Err(invalid("noncanonical segment name"));
        }
        ids.push(id);
    }
    ids.sort_unstable();
    if ids.is_empty() || ids.iter().enumerate().any(|(i, id)| *id != i as u64) {
        return Err(invalid("missing or noncontiguous segments"));
    }
    Ok(ids)
}

pub struct Wal {
    _guard: File,
    file: File,
    dir: PathBuf,
    target: u64,
    segment_id: u64,
    position: u64,
    records: u64,
    sealed_bytes: u64,
    active_dirty: bool,
    failed: bool,
    pending: u64,
    syncs: u64,
    synced_events: u64,
    sync_seconds: f64,
    max_batch: u64,
    rotations: u64,
    #[cfg(test)]
    fail_next_sync: bool,
}
impl Wal {
    pub fn open<T: DeserializeOwned + Serialize>(dir: &Path) -> io::Result<(Self, Vec<T>)> {
        let target = match std::env::var("NEXUS_SEGMENT_BYTES") {
            Ok(v) => v.parse().map_err(io::Error::other)?,
            Err(std::env::VarError::NotPresent) => DEFAULT_SEGMENT,
            Err(e) => return Err(io::Error::other(e)),
        };
        Self::open_with_target(dir, target)
    }
    fn open_with_target<T: DeserializeOwned + Serialize>(
        dir: &Path,
        target: u64,
    ) -> io::Result<(Self, Vec<T>)> {
        if !(MIN_SEGMENT..=MAX_SEGMENT).contains(&target) {
            return Err(invalid("NEXUS_SEGMENT_BYTES outside 64 KiB..4 GiB"));
        }
        ensure_dir(dir)?;
        let final_dir = dir.join("segments");
        let staging = dir.join(".segments-staging");
        let mut guard = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("events.wal"))?;
        FileExt::try_lock_exclusive(&guard)?;
        if guard.metadata()?.len() == 0 {
            if final_dir.exists() || staging.exists() {
                return Err(invalid("missing WAL guard with existing segments"));
            }
            guard.write_all(LEGACY)?;
            guard.sync_all()?;
            sync_dir(dir)?;
        }
        let mut magic = [0; 8];
        guard.seek(SeekFrom::Start(0))?;
        guard.read_exact(&mut magic)?;
        if &magic == LEGACY {
            if final_dir.exists() {
                return Err(invalid("legacy guard conflicts with committed segments"));
            }
            let events: Vec<T> = read_legacy(&mut guard)?;
            stage(&staging, &events, target)?;
            // Commit migration only after the complete staged copy and its directory entries are durable.
            guard.seek(SeekFrom::Start(0))?;
            guard.write_all(GUARD)?;
            guard.sync_all()?;
        } else if &magic != GUARD {
            return Err(invalid("unknown WAL guard; refusing recovery"));
        }
        if staging.exists() {
            if final_dir.exists() {
                return Err(invalid("ambiguous migration directories"));
            }
            // A committed guard means the staging copy was fully synchronized before publication.
            fs::rename(&staging, &final_dir)?;
            sync_dir(dir)?;
        }
        let ids = list_segments(&final_dir)?;
        let mut events = Vec::new();
        let mut sealed_bytes = 0;
        let segment_id = *ids.last().unwrap();
        let mut active_file = None;
        let mut position = HEADER;
        for id in ids {
            let active = id == segment_id;
            let mut file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(segment_path(&final_dir, id))?;
            let first = events.len() as u64;
            let end = read_segment(&mut file, id, first, active, &mut events)?;
            if active {
                active_file = Some(file);
                position = end;
            } else {
                sealed_bytes += end;
            }
        }
        let next = final_dir.join(".next");
        if next.exists() {
            fs::remove_file(next)?;
            sync_dir(&final_dir)?;
        }
        // Also make a previously completed rename durable before serving requests.
        sync_dir(&final_dir)?;
        sync_dir(dir)?;
        let records = events.len() as u64;
        Ok((
            Self {
                _guard: guard,
                file: active_file.unwrap(),
                dir: final_dir,
                target,
                segment_id,
                position,
                records,
                sealed_bytes,
                active_dirty: false,
                failed: false,
                pending: 0,
                syncs: 0,
                synced_events: 0,
                sync_seconds: 0.0,
                max_batch: 0,
                rotations: 0,
                #[cfg(test)]
                fail_next_sync: false,
            },
            events,
        ))
    }
    fn flush_active(&mut self) -> io::Result<()> {
        if !self.active_dirty {
            return Ok(());
        }
        #[cfg(test)]
        if std::mem::take(&mut self.fail_next_sync) {
            return Err(io::Error::other("injected sync failure"));
        }
        let start = Instant::now();
        self.file.sync_all()?;
        self.sync_seconds += start.elapsed().as_secs_f64();
        self.syncs = self.syncs.saturating_add(1);
        self.active_dirty = false;
        Ok(())
    }
    fn rotate(&mut self) -> io::Result<()> {
        self.flush_active()?;
        let id = self
            .segment_id
            .checked_add(1)
            .ok_or_else(|| invalid("segment sequence exhausted"))?;
        let file = create_segment(&self.dir, id, self.records)?;
        self.sealed_bytes += self.position;
        self.file = file;
        self.segment_id = id;
        self.position = HEADER;
        self.rotations += 1;
        Ok(())
    }
    pub fn append<T: Serialize>(&mut self, value: &T) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("WAL unavailable"));
        }
        let result = (|| {
            let data = binary::encode(value)?;
            let bytes = FRAME_HEADER + data.len() as u64;
            if self.position > HEADER && self.position + bytes > self.target {
                self.rotate()?;
            }
            write_frame(&mut self.file, &data)?;
            self.position += bytes;
            self.records += 1;
            self.pending += 1;
            self.active_dirty = true;
            Ok(())
        })();
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    pub fn sync_pending(&mut self) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("WAL unavailable"));
        }
        if self.pending == 0 {
            return Ok(());
        }
        if let Err(e) = self.flush_active() {
            self.failed = true;
            return Err(e);
        }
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
        format!(concat!(
            "# TYPE nexus_wal_syncs_total counter\nnexus_wal_syncs_total {}\n",
            "# TYPE nexus_wal_synced_events_total counter\nnexus_wal_synced_events_total {}\n",
            "# TYPE nexus_wal_sync_duration_seconds_total counter\nnexus_wal_sync_duration_seconds_total {}\n",
            "# TYPE nexus_wal_max_batch_events gauge\nnexus_wal_max_batch_events {}\n",
            "# TYPE nexus_wal_segments gauge\nnexus_wal_segments {}\n",
            "# TYPE nexus_wal_segment_bytes gauge\nnexus_wal_segment_bytes {}\n",
            "# TYPE nexus_wal_active_segment_bytes gauge\nnexus_wal_active_segment_bytes {}\n",
            "# TYPE nexus_wal_segment_rotations_total counter\nnexus_wal_segment_rotations_total {}\n"
        ), self.syncs, self.synced_events, self.sync_seconds, self.max_batch, self.segment_id + 1, self.sealed_bytes + self.position, self.position, self.rotations)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    struct Temp(PathBuf);
    impl Temp {
        fn new() -> Self {
            let dir = std::env::temp_dir().join(format!(
                "nexus-segments-{}-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos(),
                COUNTER.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&dir).unwrap();
            Self(dir)
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    fn legacy(dir: &Path, values: &[Value]) {
        let mut file = File::create(dir.join("events.wal")).unwrap();
        file.write_all(LEGACY).unwrap();
        for value in values {
            let data = serde_json::to_vec(value).unwrap();
            file.write_all(&(data.len() as u32).to_le_bytes()).unwrap();
            file.write_all(&crc32fast::hash(&data).to_le_bytes())
                .unwrap();
            file.write_all(&data).unwrap();
        }
        file.sync_all().unwrap();
        sync_dir(dir).unwrap();
    }
    fn large(i: u64) -> Value {
        json!({"i":i,"payload":"x".repeat(40_000)})
    }
    #[test]
    fn rotation_within_commit_and_replay() {
        let tmp = Temp::new();
        let values: Vec<_> = (0..5).map(large).collect();
        {
            let (mut wal, events) = Wal::open_with_target::<Value>(&tmp.0, MIN_SEGMENT).unwrap();
            assert!(events.is_empty());
            for value in &values {
                wal.append(value).unwrap();
            }
            assert_eq!(wal.segment_id, 4);
            assert_eq!(wal.synced_events, 0);
            wal.sync_pending().unwrap();
            assert_eq!(wal.synced_events, 5);
            assert_eq!(wal.syncs, 5);
            assert_eq!(wal.max_batch, 5);
            assert_eq!(wal.rotations, 4);
            assert!(Wal::open_with_target::<Value>(&tmp.0, MIN_SEGMENT).is_err());
        }
        let (mut wal, events) = Wal::open_with_target::<Value>(&tmp.0, MIN_SEGMENT).unwrap();
        assert_eq!(events, values);
        wal.append(&large(5)).unwrap();
        wal.sync_pending().unwrap();
        drop(wal);
        let (_, events) = Wal::open_with_target::<Value>(&tmp.0, MIN_SEGMENT).unwrap();
        assert_eq!(events.len(), 6);
        assert_eq!(events[5], large(5));
    }
    #[test]
    fn active_tail_and_unpublished_segment_recovery() {
        let tmp = Temp::new();
        {
            let (mut wal, _) = Wal::open_with_target::<Value>(&tmp.0, MIN_SEGMENT).unwrap();
            wal.append(&large(0)).unwrap();
            wal.sync_pending().unwrap();
        }
        let dir = tmp.0.join("segments");
        let path = segment_path(&dir, 0);
        let size = fs::metadata(&path).unwrap().len();
        let mut f = OpenOptions::new().append(true).open(&path).unwrap();
        let data = binary::encode(&large(1)).unwrap();
        let n = data.len() as u32;
        f.write_all(&n.to_le_bytes()).unwrap();
        f.write_all(&(!n).to_le_bytes()).unwrap();
        f.write_all(&crc32fast::hash(&data).to_le_bytes()).unwrap();
        f.write_all(&data[..7]).unwrap();
        f.sync_all().unwrap();
        fs::write(dir.join(".next"), b"partial header").unwrap();
        let (_, events) = Wal::open_with_target::<Value>(&tmp.0, MIN_SEGMENT).unwrap();
        assert_eq!(events, vec![large(0)]);
        assert_eq!(fs::metadata(path).unwrap().len(), size);
        assert!(!dir.join(".next").exists());
    }
    #[test]
    fn sealed_tail_and_active_checksum_fail_closed() {
        for sealed in [true, false] {
            let tmp = Temp::new();
            {
                let (mut wal, _) = Wal::open_with_target::<Value>(&tmp.0, MIN_SEGMENT).unwrap();
                wal.append(&large(0)).unwrap();
                wal.append(&large(1)).unwrap();
                wal.sync_pending().unwrap();
            }
            let path = segment_path(&tmp.0.join("segments"), if sealed { 0 } else { 1 });
            let mut file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap();
            if sealed {
                file.set_len(file.metadata().unwrap().len() - 1).unwrap();
            } else {
                file.seek(SeekFrom::End(-1)).unwrap();
                let mut byte = [0];
                file.read_exact(&mut byte).unwrap();
                file.seek(SeekFrom::End(-1)).unwrap();
                file.write_all(&[byte[0] ^ 1]).unwrap();
            }
            file.sync_all().unwrap();
            let len = file.metadata().unwrap().len();
            assert!(Wal::open_with_target::<Value>(&tmp.0, MIN_SEGMENT).is_err());
            assert_eq!(fs::metadata(path).unwrap().len(), len);
        }
    }
    #[test]
    fn migration_commit_and_interrupted_staging() {
        for committed in [false, true] {
            let tmp = Temp::new();
            let values = vec![large(0), large(1), json!({"x":[true,null,-1,1.5]})];
            legacy(&tmp.0, &values);
            let staging = tmp.0.join(".segments-staging");
            stage(
                &staging,
                if committed { &values } else { &values[..1] },
                MIN_SEGMENT,
            )
            .unwrap();
            if committed {
                let mut guard = OpenOptions::new()
                    .write(true)
                    .open(tmp.0.join("events.wal"))
                    .unwrap();
                guard.write_all(GUARD).unwrap();
                guard.sync_all().unwrap();
            }
            let (wal, recovered) = Wal::open_with_target::<Value>(&tmp.0, MIN_SEGMENT).unwrap();
            assert_eq!(recovered, values);
            assert!(!staging.exists());
            let bytes = fs::read(tmp.0.join("events.wal")).unwrap();
            assert_eq!(&bytes[..8], GUARD);
            assert!(bytes.len() > 8);
            drop(wal);
            let (_, recovered) = Wal::open_with_target::<Value>(&tmp.0, MIN_SEGMENT).unwrap();
            assert_eq!(recovered, values);
        }
    }
    #[test]
    fn rotation_sync_failure_fences_and_segment_gap_is_rejected() {
        let tmp = Temp::new();
        {
            let (mut wal, _) = Wal::open_with_target::<Value>(&tmp.0, MIN_SEGMENT).unwrap();
            wal.append(&large(0)).unwrap();
            wal.inject_sync_failure();
            assert!(wal.append(&large(1)).is_err());
            assert!(wal.sync_pending().is_err());
            assert!(wal.append(&large(2)).is_err());
        }
        {
            let (mut wal, _) = Wal::open_with_target::<Value>(&tmp.0, MIN_SEGMENT).unwrap();
            wal.append(&large(1)).unwrap();
            wal.append(&large(2)).unwrap();
            wal.sync_pending().unwrap();
        }
        fs::remove_file(segment_path(&tmp.0.join("segments"), 1)).unwrap();
        assert!(Wal::open_with_target::<Value>(&tmp.0, MIN_SEGMENT).is_err());
    }
}
