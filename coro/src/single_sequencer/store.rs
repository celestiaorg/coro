//! Durable sequencer state on `commonware-storage` primitives.
//!
//! | data            | primitive                                   | addressed by          |
//! |-----------------|---------------------------------------------|-----------------------|
//! | ingress records | `journal::contiguous::variable::Journal`    | ingress position      |
//! | archived batches| `journal::contiguous::variable::Journal`    | batch sequence        |
//! | published refs  | `archive::prunable::Archive` (index = seq)  | sequence (sparse)     |
//!
//! Counters (`next_ingress_position`, `next_sequence`, highest archived ingress
//! position, archived/published head) come from journal sizes and an in-memory
//! tail cache restored once on open, so no hot path scans history.
//!
//! The archive journal is write-once: a batch's `blob_ref` lives only in the
//! cursor archive and is joined in on read.

use std::sync::Arc;

use bytes::{Buf, Bytes};
use commonware_runtime::{buffer::paged::CacheRef, Blob as RuntimeBlob, BufferPooler, Clock, Metrics, Storage};
use commonware_storage::{
    archive::{prunable, Archive as _, Identifier},
    journal::contiguous::{variable, Reader as _},
    translator::Cap,
};
use commonware_codec::{Decode, Encode};
use commonware_utils::{sequence::U64, NZUsize, NZU16, NZU64};
use tokio::sync::{Mutex, MutexGuard};

use crate::{types::PayloadCfg, Error};

use super::{ArchiveRecordCfg, BatchCursor, BatchNumber};

const META_PARTITION: &str = "sequencer_meta";
const STORE_VERSION_NAME: &[u8] = b"store-version";
const STORE_VERSION: u8 = 2;

const WRITE_BUFFER: usize = 1 << 20;
const REPLAY_BUFFER: usize = 1 << 20;

#[derive(Clone, Debug, Default)]
pub(crate) struct StoreState {
    pub(crate) initialized: bool,
    pub(crate) next_ingress_position: u64,
    pub(crate) next_sequence: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IngressRecord {
    pub(crate) accepted_at_ms: u64,
    pub(crate) tx: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ArchiveRecord<M> {
    pub(crate) sequence: BatchNumber,
    pub(crate) payload: Bytes,
    pub(crate) payload_hash: [u8; 32],
    pub(crate) metadata: M,
    pub(crate) blob_ref: Option<crate::BlobRef>,
    pub(crate) last_ingress_position: u64,
}

impl IngressRecord {
    pub(crate) fn new(accepted_at_ms: u64, tx: Bytes) -> Self {
        Self { accepted_at_ms, tx }
    }
}

struct Db<S, M>
where
    S: Storage + Clock + Metrics + BufferPooler,
    M: Clone + Decode<Cfg = ()> + Encode + Send + Sync + 'static,
{
    ingress: variable::Journal<S, IngressRecord>,
    archive: variable::Journal<S, ArchiveRecord<M>>,
    cursors: prunable::Archive<Cap<8>, S, U64, BatchCursor>,
    /// First ingress position not yet covered by an archived batch. Pruning is
    /// section-granular, so the journal may still hold older records.
    ingress_floor: u64,
    max_archived_ingress: Option<u64>,
}

pub(crate) struct SequencerStore<S, M>
where
    S: Storage + Clock + Metrics + BufferPooler,
    M: Clone + Decode<Cfg = ()> + Encode + Send + Sync + 'static,
{
    storage: Arc<S>,
    partition_prefix: String,
    max_tx_bytes: usize,
    max_metadata_bytes: usize,
    max_payload_bytes: usize,
    db: Mutex<Option<Db<S, M>>>,
}

type Guard<'a, S, M> = MutexGuard<'a, Option<Db<S, M>>>;

impl<S, M> SequencerStore<S, M>
where
    S: Storage + Clock + Metrics + BufferPooler + Send + Sync + 'static,
    M: Clone + Decode<Cfg = ()> + Encode + Send + Sync + 'static,
{
    pub(crate) fn new(
        storage: Arc<S>,
        partition_prefix: String,
        max_tx_bytes: usize,
        max_metadata_bytes: usize,
        max_payload_bytes: usize,
    ) -> Self {
        Self {
            storage,
            partition_prefix,
            max_tx_bytes,
            max_metadata_bytes,
            max_payload_bytes,
            db: Mutex::new(None),
        }
    }

    pub(crate) async fn ensure_initialized(&self) -> crate::Result<()> {
        self.open().await.map(|_| ())
    }

    async fn open(&self) -> crate::Result<Guard<'_, S, M>> {
        let mut guard = self.db.lock().await;
        if guard.is_none() {
            self.check_version().await?;
            *guard = Some(self.init_db().await?);
        }
        Ok(guard)
    }

    async fn check_version(&self) -> crate::Result<()> {
        let mut name = self.partition_prefix.as_bytes().to_vec();
        name.push(0);
        name.extend_from_slice(STORE_VERSION_NAME);
        let (blob, len) = self.storage.open(META_PARTITION, &name).await?;
        if len == 0 {
            blob.resize(1).await?;
            blob.write_at(0, Bytes::from_static(&[STORE_VERSION])).await?;
            blob.sync().await?;
            return Ok(());
        }
        let mut data = blob.read_at(0, 1).await?;
        let version = data.copy_to_bytes(1)[0];
        if version != STORE_VERSION {
            return Err(Error::Decode(format!(
                "sequencer store version {version} is not supported (expected {STORE_VERSION})"
            )));
        }
        Ok(())
    }

    async fn init_db(&self) -> crate::Result<Db<S, M>> {
        let p = &self.partition_prefix;
        let page_cache = CacheRef::from_pooler(&*self.storage, NZU16!(4096), NZUsize!(2048));
        let ingress: variable::Journal<S, IngressRecord> = variable::Journal::init(
            self.storage.child("sequencer_ingress"),
            variable::Config {
                partition: format!("{p}_ingress"),
                items_per_section: NZU64!(1024),
                compression: None,
                codec_config: PayloadCfg { max_payload_bytes: self.max_tx_bytes },
                page_cache: page_cache.clone(),
                write_buffer: NZUsize!(WRITE_BUFFER),
            },
        )
        .await?;
        let archive: variable::Journal<S, ArchiveRecord<M>> = variable::Journal::init(
            self.storage.child("sequencer_archive"),
            variable::Config {
                partition: format!("{p}_archive"),
                items_per_section: NZU64!(256),
                compression: None,
                codec_config: ArchiveRecordCfg {
                    max_metadata_bytes: self.max_metadata_bytes,
                    max_payload_bytes: self.max_payload_bytes,
                },
                page_cache: page_cache.clone(),
                write_buffer: NZUsize!(WRITE_BUFFER),
            },
        )
        .await?;
        let cursors: prunable::Archive<Cap<8>, S, U64, BatchCursor> = prunable::Archive::init(
            self.storage.child("sequencer_cursors"),
            prunable::Config {
                translator: Cap::<8>::default(),
                key_partition: format!("{p}_cursors_key"),
                key_page_cache: page_cache,
                value_partition: format!("{p}_cursors_value"),
                compression: None,
                codec_config: (),
                items_per_section: NZU64!(4096),
                key_write_buffer: NZUsize!(WRITE_BUFFER),
                value_write_buffer: NZUsize!(WRITE_BUFFER),
                replay_buffer: NZUsize!(REPLAY_BUFFER),
            },
        )
        .await?;

        let size = archive.size().await;
        let max_archived_ingress = if size == 0 {
            None
        } else {
            Some(archive.reader().await.read(size - 1).await?.last_ingress_position)
        };
        Ok(Db {
            ingress,
            archive,
            cursors,
            ingress_floor: max_archived_ingress.map_or(0, |p| p.saturating_add(1)),
            max_archived_ingress,
        })
    }

    pub(crate) async fn load_state(&self) -> crate::Result<StoreState> {
        let guard = self.open().await?;
        let db = guard.as_ref().expect("opened");
        // The journal size is the next position ever assigned, so it survives pruning; the
        // floor guards against a journal that lost its tail section.
        let next_ingress_position = db.ingress.size().await.max(db.ingress_floor);
        Ok(StoreState {
            initialized: true,
            next_ingress_position,
            next_sequence: db.archive.size().await,
        })
    }

    pub(crate) async fn next_sequence_from_storage(&self) -> crate::Result<Option<u64>> {
        let guard = self.open().await?;
        let size = guard.as_ref().expect("opened").archive.size().await;
        Ok((size > 0).then_some(size))
    }

    pub(crate) async fn write_ingress(&self, position: u64, record: &IngressRecord) -> crate::Result<()> {
        let guard = self.open().await?;
        let db = guard.as_ref().expect("opened");
        let size = db.ingress.size().await;
        if position != size {
            return Err(Error::Decode(format!(
                "ingress position {position} does not match journal size {size}"
            )));
        }
        db.ingress.append(record).await?;
        db.ingress.commit().await?;
        Ok(())
    }

    pub(crate) async fn ingress_records(&self) -> crate::Result<Vec<(u64, IngressRecord)>> {
        let guard = self.open().await?;
        let db = guard.as_ref().expect("opened");
        let reader = db.ingress.reader().await;
        let bounds = reader.bounds();
        let mut records = Vec::new();
        for position in bounds.start.max(db.ingress_floor)..bounds.end {
            records.push((position, reader.read(position).await?));
        }
        Ok(records)
    }

    pub(crate) async fn delete_ingress_through(&self, position: u64) -> crate::Result<()> {
        let mut guard = self.open().await?;
        let db = guard.as_mut().expect("opened");
        db.ingress_floor = db.ingress_floor.max(position.saturating_add(1));
        db.ingress.prune(db.ingress_floor).await?;
        Ok(())
    }

    pub(crate) async fn write_archive(&self, record: &ArchiveRecord<M>) -> crate::Result<()> {
        let mut guard = self.open().await?;
        let db = guard.as_mut().expect("opened");
        let size = db.archive.size().await;
        let sequence = record.sequence.0;
        if sequence < size {
            let existing = db.archive.reader().await.read(sequence).await?;
            if existing.payload_hash != record.payload_hash {
                return Err(Error::SubmissionConflict);
            }
        } else if sequence > size {
            return Err(Error::Decode(format!(
                "archive sequence {sequence} skips ahead of journal size {size}"
            )));
        } else {
            let mut stored = record.clone();
            stored.blob_ref = None;
            db.archive.append(&stored).await?;
            db.archive.commit().await?;
            db.max_archived_ingress = Some(
                db.max_archived_ingress
                    .map_or(record.last_ingress_position, |p| p.max(record.last_ingress_position)),
            );
        }
        if let Some(blob_ref) = record.blob_ref {
            Self::put_cursor(
                db,
                &BatchCursor { sequence: record.sequence, blob_ref, payload_hash: record.payload_hash },
            )
            .await?;
        }
        Ok(())
    }

    pub(crate) async fn load_archive(&self, sequence: BatchNumber) -> crate::Result<Option<ArchiveRecord<M>>> {
        let guard = self.open().await?;
        let db = guard.as_ref().expect("opened");
        Self::read_archive(db, sequence.0).await
    }

    async fn read_archive(db: &Db<S, M>, sequence: u64) -> crate::Result<Option<ArchiveRecord<M>>> {
        let reader = db.archive.reader().await;
        if !reader.bounds().contains(&sequence) {
            return Ok(None);
        }
        let mut record = reader.read(sequence).await?;
        record.blob_ref = db
            .cursors
            .get(Identifier::Index(sequence))
            .await?
            .map(|cursor| cursor.blob_ref);
        Ok(Some(record))
    }

    #[cfg(test)]
    pub(crate) async fn delete_archive(&self, sequence: BatchNumber) -> crate::Result<()> {
        let mut guard = self.open().await?;
        let db = guard.as_mut().expect("opened");
        if db.archive.size().await != sequence.0.saturating_add(1) {
            return Err(Error::Decode("can only delete the archive tail".into()));
        }
        db.archive.rewind(sequence.0).await?;
        db.max_archived_ingress = match sequence.0 {
            0 => None,
            n => Some(db.archive.reader().await.read(n - 1).await?.last_ingress_position),
        };
        Ok(())
    }

    /// Reads every archived batch. Startup/recovery only: cost is O(archive bytes).
    pub(crate) async fn archived_batches(&self) -> crate::Result<Vec<ArchiveRecord<M>>> {
        let guard = self.open().await?;
        let db = guard.as_ref().expect("opened");
        let size = db.archive.size().await;
        let mut records = Vec::with_capacity(size as usize);
        for sequence in 0..size {
            if let Some(record) = Self::read_archive(db, sequence).await? {
                records.push(record);
            }
        }
        Ok(records)
    }

    /// Archived sequences without a published cursor. Index lookups only, no payload reads.
    pub(crate) async fn unpublished_sequences(&self) -> crate::Result<Vec<BatchNumber>> {
        let guard = self.open().await?;
        let db = guard.as_ref().expect("opened");
        let size = db.archive.size().await;
        let mut out = Vec::new();
        for sequence in 0..size {
            if !db.cursors.has(Identifier::Index(sequence)).await? {
                out.push(BatchNumber(sequence));
            }
        }
        Ok(out)
    }

    pub(crate) async fn archived_head(&self) -> crate::Result<Option<BatchNumber>> {
        let guard = self.open().await?;
        let size = guard.as_ref().expect("opened").archive.size().await;
        Ok(size.checked_sub(1).map(BatchNumber))
    }

    pub(crate) async fn published_head(&self) -> crate::Result<Option<BatchNumber>> {
        let guard = self.open().await?;
        Ok(guard.as_ref().expect("opened").cursors.last_index().map(BatchNumber))
    }

    pub(crate) async fn max_archived_ingress_position(&self) -> crate::Result<Option<u64>> {
        let guard = self.open().await?;
        Ok(guard.as_ref().expect("opened").max_archived_ingress)
    }

    pub(crate) async fn write_archive_blob_ref(
        &self,
        sequence: BatchNumber,
        blob_ref: crate::BlobRef,
    ) -> crate::Result<()> {
        let mut guard = self.open().await?;
        let db = guard.as_mut().expect("opened");
        if db.cursors.has(Identifier::Index(sequence.0)).await? {
            return Ok(());
        }
        let Some(record) = Self::read_archive(db, sequence.0).await? else {
            return Err(Error::NotFound);
        };
        Self::put_cursor(db, &BatchCursor { sequence, blob_ref, payload_hash: record.payload_hash }).await
    }

    pub(crate) async fn write_cursor(&self, cursor: &BatchCursor) -> crate::Result<()> {
        let mut guard = self.open().await?;
        Self::put_cursor(guard.as_mut().expect("opened"), cursor).await
    }

    /// Writes several cursors with one durable sync (cursors that already exist are skipped).
    pub(crate) async fn write_cursors(&self, cursors: &[BatchCursor]) -> crate::Result<()> {
        let mut guard = self.open().await?;
        let db = guard.as_mut().expect("opened");
        let mut wrote = false;
        for cursor in cursors {
            let index = cursor.sequence.0;
            if db.cursors.has(Identifier::Index(index)).await? {
                continue;
            }
            db.cursors.put(index, U64::new(index), cursor.clone()).await?;
            wrote = true;
        }
        if wrote {
            db.cursors.sync().await?;
        }
        Ok(())
    }

    async fn put_cursor(db: &mut Db<S, M>, cursor: &BatchCursor) -> crate::Result<()> {
        let index = cursor.sequence.0;
        if db.cursors.has(Identifier::Index(index)).await? {
            return Ok(());
        }
        db.cursors.put(index, U64::new(index), cursor.clone()).await?;
        db.cursors.sync().await?;
        Ok(())
    }

    pub(crate) async fn load_cursor(&self, sequence: BatchNumber) -> crate::Result<Option<BatchCursor>> {
        let guard = self.open().await?;
        Ok(guard
            .as_ref()
            .expect("opened")
            .cursors
            .get(Identifier::Index(sequence.0))
            .await?)
    }
}
