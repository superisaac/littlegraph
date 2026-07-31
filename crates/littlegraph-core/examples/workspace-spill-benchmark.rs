use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use littlegraph_core::{Graph, Neo4jStorage, TransactionOptions, Value};

#[derive(Debug)]
struct Options {
    fixture: Option<PathBuf>,
    update_existing: bool,
    nodes: usize,
    payload_bytes: usize,
    spill_threshold_bytes: Option<usize>,
    max_spill_bytes: u64,
    max_journal_bytes: Option<u64>,
    sample_interval: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            fixture: None,
            update_existing: false,
            nodes: 40,
            payload_bytes: 24,
            spill_threshold_bytes: None,
            max_spill_bytes: 256 * 1024 * 1024,
            max_journal_bytes: None,
            sample_interval: Duration::from_millis(2),
        }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let options = parse_options()?;
    let directory = tempfile::tempdir()?;
    let database = prepare_database(directory.path(), options.fixture.as_deref())?;
    let mut graph = Graph::open_neo4j_writable(&database)?;

    let baseline_rss_kib = resident_set_kib().unwrap_or(0);
    let stop = Arc::new(AtomicBool::new(false));
    let peak_rss_kib = Arc::new(AtomicU64::new(baseline_rss_kib));
    let peak_spill_bytes = Arc::new(AtomicU64::new(0));
    let sampler = spawn_sampler(
        database.clone(),
        options.sample_interval,
        stop.clone(),
        peak_rss_kib.clone(),
        peak_spill_bytes.clone(),
    );

    let total_start = Instant::now();
    let mut transaction = graph.transaction_with_options(TransactionOptions {
        spill_threshold_bytes: options.spill_threshold_bytes,
        max_spill_bytes: Some(options.max_spill_bytes),
        max_journal_bytes: options.max_journal_bytes,
        ..TransactionOptions::default()
    })?;
    let payload = if options.update_existing { "y" } else { "x" }.repeat(options.payload_bytes);
    let mutation_start = Instant::now();
    for ordinal in 0..options.nodes {
        let params = BTreeMap::from([
            (
                "ordinal".to_owned(),
                Value::Integer(i64::try_from(ordinal)?),
            ),
            ("payload".to_owned(), Value::String(payload.clone())),
        ]);
        let result = if options.update_existing {
            transaction.query(
                "MATCH (n:LittlegraphSpillCapacity {ordinal: $ordinal}) SET n.payload = $payload RETURN n.ordinal",
                params,
            )?
        } else {
            transaction.query(
                "CREATE (:SpillBenchmark {ordinal: $ordinal, payload: $payload})",
                params,
            )?
        };
        if options.update_existing && result.rows.len() != 1 {
            return Err(format!(
                "expected one LittlegraphSpillCapacity node for ordinal {ordinal}, found {}",
                result.rows.len()
            )
            .into());
        }
    }
    let mutation_elapsed = mutation_start.elapsed();
    let commit_start = Instant::now();
    transaction.commit()?;
    let commit_elapsed = commit_start.elapsed();
    let total_elapsed = total_start.elapsed();

    sample_peaks(&database, &peak_rss_kib, &peak_spill_bytes);
    stop.store(true, Ordering::Release);
    sampler.join().map_err(|_| "workspace sampler panicked")?;

    let peak_rss_kib = peak_rss_kib.load(Ordering::Relaxed);
    println!(
        "{{\"fixture\":{},\"update_existing\":{},\"nodes\":{},\"payload_bytes\":{},\"spill_threshold_bytes\":{},\"max_spill_bytes\":{},\"max_journal_bytes\":{},\"sample_interval_us\":{},\"baseline_rss_kib\":{},\"peak_rss_kib\":{},\"rss_delta_kib\":{},\"peak_spill_bytes\":{},\"mutation_ms\":{:.3},\"commit_ms\":{:.3},\"total_ms\":{:.3}}}",
        options.fixture.is_some(),
        options.update_existing,
        options.nodes,
        options.payload_bytes,
        options
            .spill_threshold_bytes
            .map_or_else(|| "null".to_owned(), |value| value.to_string()),
        options.max_spill_bytes,
        options
            .max_journal_bytes
            .map_or_else(|| "null".to_owned(), |value| value.to_string()),
        options.sample_interval.as_micros(),
        baseline_rss_kib,
        peak_rss_kib,
        peak_rss_kib.saturating_sub(baseline_rss_kib),
        peak_spill_bytes.load(Ordering::Relaxed),
        mutation_elapsed.as_secs_f64() * 1000.0,
        commit_elapsed.as_secs_f64() * 1000.0,
        total_elapsed.as_secs_f64() * 1000.0,
    );
    Ok(())
}

fn parse_options() -> Result<Options, Box<dyn std::error::Error>> {
    let mut options = Options::default();
    let mut arguments = std::env::args().skip(1);
    while let Some(argument) = arguments.next() {
        if argument == "--update-existing" {
            options.update_existing = true;
            continue;
        }
        let value = match argument.as_str() {
            "--help" | "-h" => {
                print_help();
                std::process::exit(0);
            }
            "--fixture"
            | "--nodes"
            | "--payload-bytes"
            | "--spill-threshold-bytes"
            | "--max-spill-bytes"
            | "--max-journal-bytes"
            | "--sample-interval-us" => arguments
                .next()
                .ok_or_else(|| format!("{argument} requires a value"))?,
            _ => return Err(format!("unknown argument: {argument}").into()),
        };
        match argument.as_str() {
            "--fixture" => options.fixture = Some(PathBuf::from(value)),
            "--nodes" => options.nodes = value.parse()?,
            "--payload-bytes" => options.payload_bytes = value.parse()?,
            "--spill-threshold-bytes" => {
                options.spill_threshold_bytes = if value == "none" {
                    None
                } else {
                    Some(value.parse()?)
                }
            }
            "--max-spill-bytes" => options.max_spill_bytes = value.parse()?,
            "--max-journal-bytes" => {
                options.max_journal_bytes = if value == "none" {
                    None
                } else {
                    Some(value.parse()?)
                }
            }
            "--sample-interval-us" => {
                options.sample_interval = Duration::from_micros(value.parse()?);
            }
            _ => unreachable!(),
        }
    }
    if options.nodes == 0 || options.payload_bytes == 0 || options.sample_interval.is_zero() {
        return Err("nodes, payload bytes, and sample interval must be positive".into());
    }
    if options.fixture.is_none() && options.payload_bytes > 27 {
        return Err(
            "payloads above 27 bytes require --fixture with dynamic-record capacity".into(),
        );
    }
    if options.update_existing && options.fixture.is_none() {
        return Err("--update-existing requires --fixture".into());
    }
    Ok(options)
}

fn print_help() {
    println!(
        "workspace-spill-benchmark\n\n\
         Options:\n\
           --fixture PATH               Normally closed Neo4j database copied before the run\n\
           --update-existing            Update LittlegraphSpillCapacity fixture nodes\n\
           --nodes N                    Nodes created in one transaction (default: 40)\n\
           --payload-bytes N            String property bytes per node (default: 24)\n\
           --spill-threshold-bytes N    Resident record threshold; use 'none' to disable\n\
           --max-spill-bytes N          Physical spill-file cap (default: 268435456)\n\
           --max-journal-bytes N        Encoded commit-journal cap; use 'none' for 1 GiB\n\
           --sample-interval-us N        RSS/file sampling interval (default: 2000)"
    );
}

fn prepare_database(
    benchmark_home: &Path,
    fixture: Option<&Path>,
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let database_name = fixture
        .and_then(Path::file_name)
        .unwrap_or_else(|| std::ffi::OsStr::new("neo4j"));
    let database = benchmark_home.join("data/databases").join(database_name);
    let Some(fixture) = fixture else {
        Neo4jStorage::initialize_if_empty(&database)?;
        return Ok(database);
    };

    copy_directory(fixture, &database)?;
    let data_directory = fixture
        .parent()
        .and_then(Path::parent)
        .ok_or("fixture must have the form <home>/data/databases/<name>")?;
    let source_transactions = data_directory.join("transactions").join(database_name);
    if source_transactions.is_dir() {
        copy_directory(
            &source_transactions,
            &benchmark_home.join("data/transactions").join(database_name),
        )?;
    }
    Ok(database)
}

fn copy_directory(source: &Path, target: &Path) -> Result<(), Box<dyn std::error::Error>> {
    std::fs::create_dir_all(target)?;
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        let target_path = target.join(entry.file_name());
        if file_type.is_dir() {
            copy_directory(&entry.path(), &target_path)?;
        } else if file_type.is_file() {
            std::fs::copy(entry.path(), target_path)?;
        } else {
            return Err(format!(
                "fixture contains an unsupported non-regular entry: {}",
                entry.path().display()
            )
            .into());
        }
    }
    Ok(())
}

fn spawn_sampler(
    database: std::path::PathBuf,
    interval: Duration,
    stop: Arc<AtomicBool>,
    peak_rss_kib: Arc<AtomicU64>,
    peak_spill_bytes: Arc<AtomicU64>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        while !stop.load(Ordering::Acquire) {
            sample_peaks(&database, &peak_rss_kib, &peak_spill_bytes);
            std::thread::sleep(interval);
        }
        sample_peaks(&database, &peak_rss_kib, &peak_spill_bytes);
    })
}

fn sample_peaks(database: &Path, peak_rss_kib: &AtomicU64, peak_spill_bytes: &AtomicU64) {
    if let Some(rss_kib) = resident_set_kib() {
        peak_rss_kib.fetch_max(rss_kib, Ordering::Relaxed);
    }
    peak_spill_bytes.fetch_max(spill_bytes(database), Ordering::Relaxed);
}

fn resident_set_kib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|line| line.starts_with("VmRSS:"))?;
    line.split_whitespace().nth(1)?.parse().ok()
}

fn spill_bytes(database: &Path) -> u64 {
    let directory = database.join(".littlegraph-transactions");
    let Ok(entries) = std::fs::read_dir(directory) else {
        return 0;
    };
    entries
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| entry.metadata().ok())
        .filter(|metadata| metadata.is_file())
        .map(|metadata| metadata.len())
        .sum()
}
