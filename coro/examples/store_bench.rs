//! Sequencer store benchmark: how does the cost of a block cut grow with history?
//!
//! Drives `SingleSequencer` the way commonware-reth-bench's `petr4-node` does
//! (submit -> flush_archive -> publish -> head poll) against real disk storage and
//! the in-memory mock DA backend, then prints per-bucket latencies.
//!
//! Usage: cargo run --release --example store_bench -- <batches> <payload_bytes> <submits_per_batch> <dir>

use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use commonware_runtime::{tokio as runtime_tokio, Runner as _};
use coro::{
    backend::mock::MockBackend,
    single_sequencer::{Application, BatchNumber, BatchPolicy, ExecutedBatch, SequencerConfig, SingleSequencer},
    ChainConfig, NamespaceId, PublisherConfig, ReaderConfig, RetryConfig, VerificationMode,
};

struct App {
    payload_bytes: usize,
}

#[async_trait]
impl Application for App {
    type Tx = u64;
    type Metadata = u64;
    type Error = String;

    async fn execute_batch(
        &mut self,
        sequence: BatchNumber,
        txs: Vec<u64>,
    ) -> Result<ExecutedBatch<u64>, String> {
        let mut payload = vec![0u8; self.payload_bytes];
        payload[..8].copy_from_slice(&sequence.0.to_be_bytes());
        Ok(ExecutedBatch { payload: Bytes::from(payload), metadata: txs.len() as u64 })
    }
}

fn pct(v: &mut [f64], p: f64) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[((v.len() - 1) as f64 * p).round() as usize]
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let batches: usize = args.get(1).map(|s| s.parse().unwrap()).unwrap_or(1500);
    let payload_bytes: usize = args.get(2).map(|s| s.parse().unwrap()).unwrap_or(20_000);
    let submits: u64 = args.get(3).map(|s| s.parse().unwrap()).unwrap_or(4);
    let dir = args.get(4).cloned().unwrap_or_else(|| "/tmp/coro-store-bench".into());
    let _ = std::fs::remove_dir_all(&dir);

    let runner = runtime_tokio::Runner::new(runtime_tokio::Config::new().with_storage_directory(&dir));
    runner.start(|context| async move {
        let mut ns = [0u8; 29];
        ns[19..].copy_from_slice(b"storebench");
        let chain = ChainConfig { namespace: NamespaceId(ns), max_payload_bytes: 2_000_000 };
        let seq = SingleSequencer::new(
            context,
            MockBackend::new(),
            PublisherConfig {
                chain: chain.clone(),
                partition: "bench-publisher".into(),
                retry: RetryConfig {
                    initial_backoff: Duration::from_millis(1),
                    max_backoff: Duration::from_millis(8),
                    max_attempts: Some(5),
                },
                readback_timeout: Duration::from_secs(5),
                tx: Default::default(),
            },
            ReaderConfig { chain, verification: VerificationMode::RpcIncluded, read_timeout: Duration::from_secs(5) },
            SequencerConfig {
                partition: "bench-sequencer".into(),
                batch_policy: BatchPolicy {
                    max_txs: 64,
                    max_payload_bytes: 2_000_000,
                    max_delay: Duration::from_millis(250),
                },
                max_tx_bytes: 512 * 1024,
                max_metadata_bytes: 128,
            },
            App { payload_bytes },
        );
        seq.recover().await.map_err(|e| e.to_string()).unwrap();

        let bucket = (batches / 10).max(1);
        println!(
            "batches={batches} payload={payload_bytes}B submits/batch={submits}  (ms; p50/p99 per bucket)"
        );
        println!("{:>11} | {:>15} | {:>15} | {:>15} | {:>15}", "batches", "submit", "flush_archive", "publish", "published_head");
        let (mut sub, mut cut, mut publ, mut head) = (vec![], vec![], vec![], vec![]);
        let started = Instant::now();
        let mut tx = 0u64;
        for i in 0..batches {
            for _ in 0..submits {
                let t = Instant::now();
                seq.submit(tx).await.map_err(|e| e.to_string()).unwrap();
                sub.push(t.elapsed().as_secs_f64() * 1e3);
                tx += 1;
            }
            let t = Instant::now();
            let archived = seq.flush_archive().await.map_err(|e| e.to_string()).unwrap().expect("batch");
            cut.push(t.elapsed().as_secs_f64() * 1e3);

            let t = Instant::now();
            seq.publish_archived_sequence(archived.sequence).await.map_err(|e| e.to_string()).unwrap();
            publ.push(t.elapsed().as_secs_f64() * 1e3);

            let t = Instant::now();
            let h = seq.published_head().await.map_err(|e| e.to_string()).unwrap();
            head.push(t.elapsed().as_secs_f64() * 1e3);
            assert_eq!(h, Some(archived.sequence));

            if (i + 1) % bucket == 0 || i + 1 == batches {
                let lo = i + 1 - cut.len();
                println!(
                    "{:>5}-{:<5} | {:>6.2} / {:>6.2} | {:>6.2} / {:>6.2} | {:>6.2} / {:>6.2} | {:>6.2} / {:>6.2}",
                    lo,
                    i + 1,
                    pct(&mut sub, 0.5), pct(&mut sub, 0.99),
                    pct(&mut cut, 0.5), pct(&mut cut, 0.99),
                    pct(&mut publ, 0.5), pct(&mut publ, 0.99),
                    pct(&mut head, 0.5), pct(&mut head, 0.99),
                );
                sub.clear();
                cut.clear();
                publ.clear();
                head.clear();
            }
        }
        println!("total {:.1}s", started.elapsed().as_secs_f64());

        // Restart cost: a fresh sequencer over the same directory.
        drop(seq);
    });
}
