//! First local-first records slice for fungOS PIM.
//!
//! This implementation is intentionally narrow: a SQLite materialized view over
//! a signed-by-transport (SSH for now) per-device op log, plus vCard import and
//! export. The sync transport is a separate command so Unibus can replace it
//! without changing the store.

use std::{
    collections::BTreeMap,
    fs,
    io::{self, BufRead, Read, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Arc,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, anyhow, bail};
use clap::{Parser, Subcommand};
use ical_vcard::{Contentline, Parser as VCardParser};
use rusqlite::{Connection, OptionalExtension, params, params_from_iter, types::Value as SqlValue};
use serde::{Deserialize, Serialize};
use unibus::client::{Client, ClientConfig};
use unibus::{Envelope, Message, PeerSession};
use uuid::Uuid;

pub const CONTACT_SCHEMA: &str = "fungos.contacts/contact";
pub const CALENDAR_SCHEMA: &str = "fungos.calendar/event";
pub const FEED_ITEM_SCHEMA: &str = "fungos.feeds/item";
const CONTACT_VERSION: i64 = 1;
const CALENDAR_VERSION: i64 = 1;
const FEED_ITEM_VERSION: i64 = 1;
const MAX_FEED_BYTES: u64 = 16 * 1024 * 1024;
const DEFAULT_FEED_LIMIT: usize = 250;
const FEED_TIMEOUT: Duration = Duration::from_secs(20);
const PULL_KIND: &str = "records.sync.pull.v1";
const OPS_KIND: &str = "records.sync.ops.v1";
const PUSH_KIND: &str = "records.sync.push.v1";
const ACK_KIND: &str = "records.sync.ack.v1";
const ERROR_KIND: &str = "records.sync.error.v1";
const SYNC_TIMEOUT: Duration = Duration::from_secs(30);
/// How much of a book one sync frame may carry.
///
/// Deliberately far below both bounds that apply — the retained permit (16 MiB)
/// and `unibus`'s `MAX_FRAME` (also 16 MiB) — because a frame near the bound does
/// not fail cleanly: the send is torn down as "connection lost" and the receiver
/// reports a receive timeout, which reads like a broken session rather than an
/// oversized message. 256 KiB keeps a page comfortably inside both, and the cost
/// of the extra round trips is exactly what paging exists to pay.
const SYNC_PAGE_BYTES: usize = 256 * 1024;
/// A catch-up that never terminates is a protocol bug, not a slow peer.
const MAX_SYNC_PAGES: usize = 100_000;
/// Newest delivered ops retained per (book, device) by garbage collection.
pub const DEFAULT_KEEP_OPS: u64 = 10_000;
/// Collectable delivered ops that trigger automatic compaction.
pub const DEFAULT_AUTO_COMPACT_THRESHOLD_OPS: u64 = 1_000;
/// Pages one bounded compaction may reclaim (about 4 MiB at 4 KiB pages).
/// Compaction never runs a full `VACUUM`: a large store must not stall a
/// writer behind a whole-file rewrite, so reclamation is incremental and
/// repeated triggers make repeated bounded progress.
pub const DEFAULT_COMPACT_MAX_PAGES: u64 = 1_000;
/// Appends between automatic-compaction checks on the write path. The check
/// itself is one indexed count, but it does not belong on every append.
const AUTO_COMPACT_CHECK_EVERY_APPENDS: u64 = 256;
/// Freelist size that, at a fifth or more of the file, also triggers
/// automatic compaction even when few ops are collectable (for example after
/// a manual `gc` deleted rows but reclaimed only its bounded share).
const AUTO_COMPACT_FREELIST_MIN_PAGES: i64 = 1_024;

#[derive(Parser)]
#[command(version, about = "Local-first fungOS records")]
struct Cli {
    #[arg(long, global = true, default_value = "~/.local/share/fungos/records")]
    root: String,
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    Init,
    ImportVcf {
        #[arg(long)]
        book: String,
        file: PathBuf,
    },
    ExportVcf {
        #[arg(long)]
        book: String,
        #[arg(long)]
        output: PathBuf,
    },
    ImportIcs {
        #[arg(long)]
        book: String,
        file: PathBuf,
    },
    ExportIcs {
        #[arg(long)]
        book: String,
        #[arg(long)]
        output: PathBuf,
    },
    ImportRss {
        #[arg(long)]
        book: String,
        /// HTTP(S) URL or a local file path.
        #[arg(long)]
        feed: String,
        #[arg(long, default_value_t = DEFAULT_FEED_LIMIT)]
        limit: usize,
    },
    SyncFeeds {
        #[arg(long, default_value = "~/.config/fungos/feeds.toml")]
        config: PathBuf,
    },
    List {
        #[arg(long)]
        book: String,
        #[arg(long)]
        search: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long)]
        json: bool,
    },
    Stat {
        #[arg(long)]
        book: String,
        id: String,
    },
    Vector {
        #[arg(long)]
        book: String,
    },
    Dump {
        #[arg(long)]
        book: String,
        #[arg(long)]
        since: Option<String>,
    },
    Apply {
        #[arg(long)]
        book: String,
    },
    /// Append the entries a producer emits, one JSON object per line on stdin.
    ///
    /// Each line is `{"entity_id": ..., "kind": ..., "body": ...}`; the store
    /// assigns `seq`, the HLC and the op id, and repeats of the newest op for an
    /// entity are skipped, so a producer may re-stream what it already wrote.
    Append {
        #[arg(long)]
        book: String,
        /// Print each op as it is appended, one JSON object per line.
        #[arg(long)]
        json: bool,
    },
    Sync {
        #[arg(long)]
        book: String,
        #[arg(long)]
        ssh: String,
        #[arg(long, default_value = "~/.local/bin/records")]
        remote_binary: String,
        #[arg(long, default_value = "~/.local/share/fungos/records")]
        remote_root: String,
    },
    Serve {
        #[arg(long)]
        config: PathBuf,
    },
    UnibusSync {
        #[arg(long)]
        book: String,
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        peer: String,
    },
    /// Collect delivered op history beyond a retention window.
    ///
    /// Pruning always finishes with bounded incremental compaction and a
    /// truncating WAL checkpoint; there is no full `VACUUM` path.
    Gc {
        /// Keep at least this many newest delivered ops per (book, device).
        #[arg(long, default_value_t = DEFAULT_KEEP_OPS)]
        keep_ops: u64,
        /// Legacy alias: compaction is already part of `gc`, bounded by
        /// `--vacuum-pages`. Kept so existing invocations keep working.
        #[arg(long, default_value_t = false)]
        vacuum: bool,
        /// Maximum pages the finishing incremental vacuum may reclaim.
        #[arg(long, default_value_t = DEFAULT_COMPACT_MAX_PAGES)]
        vacuum_pages: u64,
        /// Report what would be removed without deleting or compacting.
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
}

pub fn run_cli() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let root = expand_home(&cli.root);
    let device_path = root.join("device_id");
    let mut store = Store::open(&root, &device_path)?;
    match cli.command {
        Cmd::Init => {
            println!("{}", store.root.display());
        }
        Cmd::ImportVcf { book, file } => {
            let count = store.import_vcf(&book, &file)?;
            println!("imported {count} contacts into {book}");
        }
        Cmd::ExportVcf { book, output } => {
            let count = store.export_vcf(&book, &output)?;
            println!("exported {count} contacts to {}", output.display());
        }
        Cmd::ImportIcs { book, file } => {
            let count = store.import_ics(&book, &file)?;
            println!("imported {count} events into {book}");
        }
        Cmd::ExportIcs { book, output } => {
            let count = store.export_ics(&book, &output)?;
            println!("exported {count} events to {}", output.display());
        }
        Cmd::ImportRss { book, feed, limit } => {
            let count = store.import_rss(&book, &feed, limit)?;
            println!("imported {count} feed items into {book}");
        }
        Cmd::SyncFeeds { config } => {
            let config = expand_home_path(&config);
            let count = store.sync_feeds(&config)?;
            println!("imported {count} feed items from {}", config.display());
        }
        Cmd::List {
            book,
            search,
            limit,
            json,
        } => {
            let records = store.list(&book, search.as_deref(), limit)?;
            if json {
                println!("{}", serde_json::to_string_pretty(&records)?);
            } else {
                for record in records {
                    match record.schema_id.as_str() {
                        CONTACT_SCHEMA => {
                            let contact: Contact = serde_json::from_value(record.fields)?;
                            println!(
                                "{}\t{}\t{}",
                                record.entity_id,
                                contact.display_name,
                                contact
                                    .emails
                                    .first()
                                    .map(|e| e.value.as_str())
                                    .unwrap_or("")
                            );
                        }
                        CALENDAR_SCHEMA => {
                            let event: CalendarEvent = serde_json::from_value(record.fields)?;
                            println!(
                                "{}\t{}\t{}\t{}",
                                record.entity_id, event.start, event.end, event.summary
                            );
                        }
                        FEED_ITEM_SCHEMA => println!(
                            "{}\t{}\t{}\t{}",
                            record.entity_id,
                            record.fields["published"].as_str().unwrap_or(""),
                            record.fields["title"].as_str().unwrap_or(""),
                            record.fields["link"].as_str().unwrap_or("")
                        ),
                        _ => println!(
                            "{}\t{}\t{}",
                            record.entity_id,
                            record.schema_id,
                            serde_json::to_string(&record.fields)?
                        ),
                    }
                }
            }
        }
        Cmd::Stat { book, id } => {
            let record = store.get(&book, &id)?;
            println!("{}", serde_json::to_string_pretty(&record)?);
        }
        Cmd::Vector { book } => {
            println!("{}", serde_json::to_string(&store.vector(&book)?)?);
        }
        Cmd::Dump { book, since } => {
            let since: Option<Vector> = since
                .as_deref()
                .map(serde_json::from_str::<Option<Vector>>)
                .transpose()
                .context("parse --since vector JSON")?
                .flatten();
            for op in store.dump(&book, since.as_ref())? {
                println!("{}", serde_json::to_string(&op)?);
            }
        }
        Cmd::Apply { book } => {
            let stdin = io::stdin();
            let mut count = 0usize;
            for line in stdin.lock().lines() {
                let line = line?;
                if line.trim().is_empty() {
                    continue;
                }
                let op: Op = serde_json::from_str(&line).context("parse op")?;
                if op.book_id != book {
                    bail!("op belongs to {}, not {book}", op.book_id);
                }
                store.apply_op(&op)?;
                count += 1;
            }
            println!("applied {count} ops");
        }
        Cmd::Append { book, json } => {
            append_stream(&mut store, &book, json)?;
        }
        Cmd::Sync {
            book,
            ssh,
            remote_binary,
            remote_root,
        } => {
            let remote = Remote::new(&ssh, &remote_binary, &remote_root);
            let remote_vector = remote.vector(&book)?;
            let local_vector = store.vector(&book)?;
            let pull = remote.dump(&book, Some(&local_vector))?;
            let mut pulled = 0usize;
            for op in pull {
                store.apply_op(&op)?;
                pulled += 1;
            }
            let push = store.dump(&book, Some(&remote_vector))?;
            let pushed = push.len();
            remote.apply(&book, &push)?;
            println!(
                "sync {book}: pulled {pulled}, pushed {pushed} (local {} remote {})",
                vector_string(&store.vector(&book)?),
                vector_string(&remote_vector)
            );
        }
        Cmd::Serve { config } => {
            serve_unibus(&mut store, &config)?;
        }
        Cmd::UnibusSync { book, config, peer } => {
            sync_unibus(&mut store, &book, &config, &peer)?;
        }
        Cmd::Gc {
            keep_ops,
            vacuum: _,
            vacuum_pages,
            dry_run,
        } => {
            let mut config = store.compaction_config();
            config.max_pages = vacuum_pages;
            store.set_compaction_config(config);
            let report = store.gc_ops(keep_ops, dry_run)?;
            println!(
                "gc: deleted {} delivered op(s), kept {}, undelivered {} retained{}",
                report.deleted,
                report.kept,
                report.undelivered,
                if dry_run { " (dry run)" } else { "" }
            );
            if let Some(compaction) = report.compaction {
                println!(
                    "gc: compaction auto_vacuum={} page_count={}->{} freelist={}->{} reclaimed={} wal_busy={} wal_log={} wal_checkpointed={}",
                    compaction.auto_vacuum,
                    compaction.page_count_before,
                    compaction.page_count_after,
                    compaction.freelist_before,
                    compaction.freelist_after,
                    compaction.pages_reclaimed,
                    compaction.wal_busy,
                    compaction.wal_log_pages,
                    compaction.wal_checkpointed_pages
                );
            }
        }
    }
    Ok(())
}

/// One entry from the producer-facing append stream.
#[derive(Debug, Deserialize)]
struct AppendEntry {
    entity_id: String,
    kind: String,
    #[serde(default)]
    body: serde_json::Value,
}

/// Append newline-delimited entries read from stdin.
///
/// One process per book rather than one per op: a producer streaming a harness
/// emits thousands of entries, and an append should cost a transaction, not a
/// process spawn. A bad line names itself and stops the stream, because a
/// producer that silently loses an entry writes a transcript with a hole in it.
fn append_stream(store: &mut Store, book: &str, json: bool) -> anyhow::Result<()> {
    let stdin = io::stdin();
    let mut count = 0usize;
    for (index, line) in stdin.lock().lines().enumerate() {
        let line = line?;
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let entry: AppendEntry = serde_json::from_str(line)
            .with_context(|| format!("parse entry on line {}", index + 1))?;
        if entry.entity_id.trim().is_empty() {
            bail!("entry on line {} has no entity id", index + 1);
        }
        let op = store.append(book, &entry.entity_id, &entry.kind, entry.body)?;
        count += 1;
        if json {
            println!("{}", serde_json::to_string(&op)?);
            io::stdout().flush()?;
        }
    }
    if !json {
        println!("appended {count} entries to {book}");
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Vector {
    pub book_id: String,
    pub devices: BTreeMap<String, u64>,
}

fn vector_string(vector: &Vector) -> String {
    vector
        .devices
        .iter()
        .map(|(device, seq)| format!("{device}={seq}"))
        .collect::<Vec<_>>()
        .join(",")
}

struct Remote {
    host: String,
    binary: String,
    root: String,
}

impl Remote {
    fn new(host: &str, binary: &str, root: &str) -> Self {
        Self {
            host: host.into(),
            binary: binary.into(),
            root: root.into(),
        }
    }

    fn command(&self, args: &[&str]) -> anyhow::Result<std::process::Child> {
        let mut command = Command::new("ssh");
        command.arg("-o").arg("BatchMode=yes");
        command.arg(&self.host);
        command.arg(self.remote_line(args));
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .with_context(|| format!("start ssh {}", self.host))
    }

    fn remote_line(&self, args: &[&str]) -> String {
        let mut line = format!("{} --root {}", self.binary, self.root);
        for arg in args {
            line.push(' ');
            line.push_str(&shell_quote(arg));
        }
        line
    }

    pub fn vector(&self, book: &str) -> anyhow::Result<Vector> {
        let output = Command::new("ssh")
            .arg("-o")
            .arg("BatchMode=yes")
            .arg(&self.host)
            .arg(self.remote_line(&["vector", "--book", book]))
            .output()
            .with_context(|| format!("ssh {} vector", self.host))?;
        if !output.status.success() {
            bail!("remote vector failed");
        }
        serde_json::from_slice(&output.stdout).context("parse remote vector")
    }

    pub fn dump(&self, book: &str, since: Option<&Vector>) -> anyhow::Result<Vec<Op>> {
        let since = since
            .map(serde_json::to_string)
            .transpose()?
            .unwrap_or_else(|| "null".into());
        let output = Command::new("ssh")
            .arg("-o")
            .arg("BatchMode=yes")
            .arg(&self.host)
            .arg(self.remote_line(&["dump", "--book", book, "--since", &since]))
            .output()
            .with_context(|| format!("ssh {} dump", self.host))?;
        if !output.status.success() {
            bail!("remote dump failed");
        }
        output
            .stdout
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).context("parse remote op"))
            .collect()
    }

    fn apply(&self, book: &str, ops: &[Op]) -> anyhow::Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        let mut child = self.command(&["apply", "--book", book])?;
        {
            let stdin = child.stdin.as_mut().ok_or_else(|| anyhow!("no stdin"))?;
            for op in ops {
                serde_json::to_writer(&mut *stdin, op)?;
                stdin.write_all(b"\n")?;
            }
        }
        let status = child.wait()?;
        if !status.success() {
            bail!("remote apply failed");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Op {
    pub op_id: String,
    pub book_id: String,
    pub device_id: String,
    pub seq: u64,
    pub hlc: u64,
    pub kind: String,
    pub entity_id: String,
    pub body: serde_json::Value,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Record {
    pub book_id: String,
    pub entity_id: String,
    pub schema_id: String,
    pub schema_version: i64,
    pub revision: String,
    pub fields: serde_json::Value,
    pub updated_hlc: u64,
    pub deleted: bool,
    pub origin: String,
}

#[derive(Clone, Serialize, Deserialize)]
/// One page of a cross-namespace query, newest first.
pub struct QueryPage {
    pub records: Vec<Record>,
    pub next: Option<String>,
}

/// Cheap watermark used by host-side live refresh.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Watermark {
    pub revision: u64,
    pub records: u64,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Contact {
    pub display_name: String,
    pub given_name: String,
    pub family_name: String,
    pub organization: String,
    pub title: String,
    pub emails: Vec<LabeledValue>,
    pub phones: Vec<LabeledValue>,
    pub addresses: Vec<LabeledValue>,
    pub urls: Vec<LabeledValue>,
    pub note: String,
    pub birthday: String,
    pub uid: String,
    pub created: String,
    pub last_modified: String,
    pub raw_vcard: String,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct LabeledValue {
    label: String,
    value: String,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct CalendarEvent {
    pub summary: String,
    pub description: String,
    pub location: String,
    pub status: String,
    pub uid: String,
    pub start: String,
    pub end: String,
    pub duration: String,
    pub all_day: bool,
    pub timezone: String,
    pub rrule: String,
    pub categories: Vec<String>,
    pub organizer: CalendarAttendee,
    pub attendees: Vec<CalendarAttendee>,
    pub url: String,
    pub created: String,
    pub last_modified: String,
    pub sequence: String,
    pub raw_ics: String,
    pub raw_timezones: Vec<String>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct CalendarAttendee {
    pub name: String,
    pub value: String,
}

#[derive(Debug, Deserialize)]
struct FeedsConfig {
    #[serde(default)]
    default_book: Option<String>,
    feeds: Vec<FeedConfig>,
}

#[derive(Debug, Deserialize)]
struct FeedConfig {
    url: String,
    #[serde(default)]
    book: Option<String>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default = "default_feed_limit")]
    limit: usize,
}

fn default_feed_limit() -> usize {
    DEFAULT_FEED_LIMIT
}

/// One materialized entry accepted from a peer.
pub struct RecordEntry<'a> {
    pub entity_id: &'a str,
    pub schema_id: &'a str,
    pub schema_version: i64,
    pub fields: serde_json::Value,
    pub deleted: bool,
    pub revision: u64,
    pub origin: &'a str,
}

pub struct Store {
    root: PathBuf,
    pub db: Connection,
    pub device_id: String,
    compaction: CompactionConfig,
    appends_since_compact_check: u64,
}

/// When and how hard the store compacts itself.
///
/// Automatic compaction runs on open and periodically on append, only when
/// at least `threshold_ops` delivered ops are collectable beyond the
/// `keep_ops` retention window (or the freelist is both large and a large
/// share of the file). Undelivered ops referenced by the outbox are never
/// collected, and the newest `keep_ops` per (book, device) always survive,
/// so a peer that has been away still finds its catch-up window. Each run
/// reclaims at most `max_pages` pages. A compaction failure is logged and
/// never fails the open or append that triggered it.
///
/// `Store::open` reads overrides from the environment:
/// `FUNGOS_RECORDS_AUTO_COMPACT=0` disables it, and
/// `FUNGOS_RECORDS_KEEP_OPS`, `FUNGOS_RECORDS_AUTO_COMPACT_THRESHOLD_OPS`
/// and `FUNGOS_RECORDS_COMPACT_MAX_PAGES` tune the numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct CompactionConfig {
    pub enabled: bool,
    pub keep_ops: u64,
    pub threshold_ops: u64,
    pub max_pages: u64,
    pub check_every_appends: u64,
}

impl Default for CompactionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            keep_ops: DEFAULT_KEEP_OPS,
            threshold_ops: DEFAULT_AUTO_COMPACT_THRESHOLD_OPS,
            max_pages: DEFAULT_COMPACT_MAX_PAGES,
            check_every_appends: AUTO_COMPACT_CHECK_EVERY_APPENDS,
        }
    }
}

impl CompactionConfig {
    fn from_env() -> Self {
        let mut config = Self::default();
        if let Ok(value) = std::env::var("FUNGOS_RECORDS_AUTO_COMPACT") {
            config.enabled = !matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "off" | "no"
            );
        }
        let tune = |name: &str, field: &mut u64| {
            if let Ok(value) = std::env::var(name)
                && let Ok(parsed) = value.trim().parse::<u64>()
            {
                *field = parsed;
            }
        };
        tune("FUNGOS_RECORDS_KEEP_OPS", &mut config.keep_ops);
        tune(
            "FUNGOS_RECORDS_AUTO_COMPACT_THRESHOLD_OPS",
            &mut config.threshold_ops,
        );
        tune("FUNGOS_RECORDS_COMPACT_MAX_PAGES", &mut config.max_pages);
        config
    }
}

/// What one bounded compaction did to the database file.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct CompactionReport {
    /// `PRAGMA auto_vacuum`: 0 none (legacy file), 1 full, 2 incremental.
    pub auto_vacuum: i64,
    pub page_count_before: i64,
    pub page_count_after: i64,
    pub freelist_before: i64,
    pub freelist_after: i64,
    /// Freelist pages returned to the filesystem, bounded by the request.
    pub pages_reclaimed: i64,
    /// The incremental vacuum could not run (another connection held the
    /// store); reclamation is deferred to the next trigger, not lost.
    pub incremental_vacuum_busy: bool,
    /// `wal_checkpoint(TRUNCATE)` found readers/writers in the way, so the
    /// WAL was not truncated this time.
    pub wal_busy: bool,
    pub wal_log_pages: i64,
    pub wal_checkpointed_pages: i64,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct GcReport {
    /// Delivered op-log rows removed (or that would be removed on a dry run).
    pub deleted: u64,
    /// Op-log rows remaining after the collection.
    pub kept: u64,
    /// Rows still pending delivery (never collected).
    pub undelivered: u64,
    /// The bounded compaction that finished the collection; `None` on a
    /// dry run.
    pub compaction: Option<CompactionReport>,
}

impl Store {
    pub fn open(root: &Path, device_path: &Path) -> anyhow::Result<Self> {
        Self::open_with_compaction(root, device_path, CompactionConfig::from_env())
    }

    pub fn open_with_compaction(
        root: &Path,
        device_path: &Path,
        compaction: CompactionConfig,
    ) -> anyhow::Result<Self> {
        fs::create_dir_all(root)?;
        fs::create_dir_all(root.join("keys"))?;
        let db = Connection::open(root.join("records.sqlite3"))?;
        // The timeout goes on first. Every statement below may need the write
        // lock, and a fresh connection waits for none of them: with the pragma
        // batch below, the journal-mode switch ran before `busy_timeout` and a
        // second process opening the store got `database is locked` instead of
        // waiting its turn.
        db.busy_timeout(Duration::from_millis(busy_timeout_ms()))?;
        // Incremental auto-vacuum must be chosen before the first table
        // exists; afterwards SQLite only honours a change across a full
        // VACUUM. New stores therefore get it here, and existing stores are
        // left exactly as they are: opening a legacy file never rewrites it.
        // Their freelist simply waits for an operator-chosen migration,
        // while gc still checkpoints the WAL and reports the mode.
        set_incremental_auto_vacuum_for_new_db(&db)?;
        set_wal(&db)?;
        // Bounded WAL: checkpoint every 1000 pages (SQLite default, stated
        // explicitly) and truncate the WAL file back to 64MiB after a
        // checkpoint instead of letting it keep its high-water size forever.
        // synchronous=NORMAL is the WAL-safe setting: durable across process
        // crash, and it stops every small control-plane upsert paying a full
        // fsync that serialises the other writers behind it.
        db.execute_batch(
            "PRAGMA synchronous=NORMAL;
             PRAGMA wal_autocheckpoint=1000;
             PRAGMA journal_size_limit=67108864;",
        )?;
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
             CREATE TABLE IF NOT EXISTS ops(
               op_id TEXT PRIMARY KEY,
               book_id TEXT NOT NULL,
               device_id TEXT NOT NULL,
               seq INTEGER NOT NULL,
               hlc INTEGER NOT NULL,
               kind TEXT NOT NULL,
               entity_id TEXT NOT NULL,
               body TEXT NOT NULL,
               UNIQUE(book_id, device_id, seq)
             );
             CREATE TABLE IF NOT EXISTS records(
               book_id TEXT NOT NULL,
               entity_id TEXT NOT NULL,
               schema_id TEXT NOT NULL,
               schema_version INTEGER NOT NULL,
               revision TEXT NOT NULL,
               fields TEXT NOT NULL,
               updated_hlc INTEGER NOT NULL,
               deleted INTEGER NOT NULL DEFAULT 0,
               origin TEXT NOT NULL DEFAULT '',
               PRIMARY KEY(book_id, entity_id)
             );
             CREATE INDEX IF NOT EXISTS records_book ON records(book_id);
             CREATE TABLE IF NOT EXISTS sync_peers(
               book_id TEXT NOT NULL,
               peer_id TEXT NOT NULL,
               PRIMARY KEY(book_id, peer_id)
             );
             CREATE TABLE IF NOT EXISTS outbox(
               book_id TEXT NOT NULL,
               peer_id TEXT NOT NULL,
               op_id TEXT NOT NULL,
               enqueued_hlc INTEGER NOT NULL,
               attempts INTEGER NOT NULL DEFAULT 0,
               next_attempt_hlc INTEGER NOT NULL DEFAULT 0,
               PRIMARY KEY(book_id, peer_id, op_id)
             );
             CREATE INDEX IF NOT EXISTS outbox_due ON outbox(book_id, peer_id, next_attempt_hlc);
            ",
        )
        .with_context(|| {
            format!(
                "create the schema in {}",
                root.join("records.sqlite3").display()
            )
        })?;
        let device_id = read_or_create_device_id(device_path)?;
        let has_deleted: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('records') WHERE name='deleted')",
            [],
            |row| row.get(0),
        )?;
        if !has_deleted {
            db.execute(
                "ALTER TABLE records ADD COLUMN deleted INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        let has_origin: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('records') WHERE name='origin')",
            [],
            |row| row.get(0),
        )?;
        if !has_origin {
            db.execute(
                "ALTER TABLE records ADD COLUMN origin TEXT NOT NULL DEFAULT ''",
                [],
            )?;
        }
        let mut store = Self {
            root: root.to_path_buf(),
            db,
            device_id,
            compaction,
            appends_since_compact_check: 0,
        };
        store.db.execute(
            "INSERT OR IGNORE INTO meta(key,value) VALUES('device_id',?1)",
            params![store.device_id],
        )?;
        store.maybe_auto_compact("open");
        Ok(store)
    }

    pub fn compaction_config(&self) -> CompactionConfig {
        self.compaction
    }

    pub fn set_compaction_config(&mut self, compaction: CompactionConfig) {
        self.compaction = compaction;
    }

    /// Configure the peers that receive local writes for one book.
    ///
    /// This is host policy, not a Spore-visible option. New local ops are
    /// inserted into a durable per-peer outbox in the same SQLite transaction.
    pub fn set_sync_peers(&self, book: &str, peers: &[String]) -> anyhow::Result<()> {
        let tx = self.db.unchecked_transaction()?;
        tx.execute("DELETE FROM sync_peers WHERE book_id=?1", params![book])?;
        for peer in peers {
            if peer.trim().is_empty() {
                continue;
            }
            tx.execute(
                "INSERT OR IGNORE INTO sync_peers(book_id,peer_id) VALUES(?1,?2)",
                params![book, peer],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Collect delivered ops beyond the per-(book, device) retention window.
    ///
    /// The `records` table holds materialized state and is never touched.
    /// Undelivered ops (still referenced by `outbox`) are never touched. Only
    /// append-only history that every configured peer already received is
    /// removed. With no peers, all local ops are delivered and only the newest
    /// `keep_ops` per (book, device) are retained.
    ///
    /// A real (non-dry-run) collection finishes with bounded compaction:
    /// `incremental_vacuum` for at most the configured page bound, then
    /// `wal_checkpoint(TRUNCATE)`, reporting whether the checkpoint was busy.
    /// Deleting rows without that finish only grows the freelist and the WAL,
    /// which is how a store stays large after its history is gone.
    pub fn gc_ops(&mut self, keep_ops: u64, dry_run: bool) -> anyhow::Result<GcReport> {
        let undelivered: i64 =
            self.db
                .query_row("SELECT COUNT(DISTINCT op_id) FROM outbox", [], |row| {
                    row.get(0)
                })?;
        let deleted = self.collectable_ops(keep_ops)?;
        if !dry_run && deleted > 0 {
            self.db.execute(
                &format!("DELETE FROM ops WHERE op_id IN ({})", collectable_select()),
                params![keep_ops as i64],
            )?;
            self.db.execute(
                "INSERT INTO meta(key, value) VALUES('gc_at_hlc', ?1)\
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                params![now_ms().to_string()],
            )?;
        }
        let kept: i64 = self
            .db
            .query_row("SELECT COUNT(*) FROM ops", [], |row| row.get(0))?;
        let compaction = if dry_run {
            None
        } else {
            Some(self.compact(self.compaction.max_pages)?)
        };
        Ok(GcReport {
            deleted: deleted as u64,
            kept: kept as u64,
            undelivered: undelivered as u64,
            compaction,
        })
    }

    /// Delivered ops beyond the retention window: what `gc_ops` would delete.
    fn collectable_ops(&self, keep_ops: u64) -> anyhow::Result<i64> {
        Ok(self.db.query_row(
            &format!("SELECT COUNT(*) FROM ({})", collectable_select()),
            params![keep_ops as i64],
            |row| row.get(0),
        )?)
    }

    /// Reclaim up to `max_pages` freelist pages and truncate the WAL.
    ///
    /// Bounded on purpose: `incremental_vacuum(max_pages)` returns at most
    /// that many pages to the filesystem, so a huge backlog is paid down
    /// across repeated triggers instead of one whole-file stall. On a legacy
    /// database without incremental auto-vacuum the vacuum step is a no-op
    /// (converting it needs a full `VACUUM`, which this code never runs on
    /// its own); the WAL checkpoint still runs and the report says which
    /// mode the file is in. Busy outcomes are reported, not raised.
    pub fn compact(&mut self, max_pages: u64) -> anyhow::Result<CompactionReport> {
        let auto_vacuum = pragma_i64(&self.db, "auto_vacuum")?;
        let page_count_before = pragma_i64(&self.db, "page_count")?;
        let freelist_before = pragma_i64(&self.db, "freelist_count")?;
        let mut incremental_vacuum_busy = false;
        if auto_vacuum == 2 && max_pages > 0 {
            let bounded = max_pages.min(i64::MAX as u64);
            if let Err(error) = self
                .db
                .execute_batch(&format!("PRAGMA incremental_vacuum({bounded});"))
            {
                incremental_vacuum_busy = true;
                eprintln!("[records] compaction incremental_vacuum deferred: {error}");
            }
        }
        let (wal_busy, wal_log_pages, wal_checkpointed_pages) =
            match self
                .db
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                    Ok((
                        row.get::<_, i64>(0)? != 0,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                }) {
                Ok(outcome) => outcome,
                Err(error) => {
                    eprintln!("[records] compaction wal_checkpoint deferred: {error}");
                    (true, -1, -1)
                }
            };
        let page_count_after = pragma_i64(&self.db, "page_count")?;
        let freelist_after = pragma_i64(&self.db, "freelist_count")?;
        let report = CompactionReport {
            auto_vacuum,
            page_count_before,
            page_count_after,
            freelist_before,
            freelist_after,
            pages_reclaimed: (freelist_before - freelist_after).max(0),
            incremental_vacuum_busy,
            wal_busy,
            wal_log_pages,
            wal_checkpointed_pages,
        };
        eprintln!(
            "[records] compaction auto_vacuum={} page_count={}->{} freelist={}->{} reclaimed={} vacuum_busy={} wal_busy={} wal_log={} wal_checkpointed={}",
            report.auto_vacuum,
            report.page_count_before,
            report.page_count_after,
            report.freelist_before,
            report.freelist_after,
            report.pages_reclaimed,
            report.incremental_vacuum_busy,
            report.wal_busy,
            report.wal_log_pages,
            report.wal_checkpointed_pages
        );
        Ok(report)
    }

    /// Compact if the store has crossed the configured threshold.
    ///
    /// Called on open and periodically on append; hosts with their own
    /// scheduler may call it directly (for example after a sync ack drains
    /// the outbox, which is what makes history collectable). Returns the
    /// collection report when it ran. Failures are logged as metrics and
    /// swallowed: housekeeping must never fail the work that triggered it.
    pub fn maybe_auto_compact(&mut self, trigger: &str) -> Option<GcReport> {
        if !self.compaction.enabled {
            return None;
        }
        let needed = match self.auto_compact_needed() {
            Ok(needed) => needed,
            Err(error) => {
                eprintln!("[records] auto-compaction check failed trigger={trigger}: {error}");
                return None;
            }
        };
        if !needed {
            return None;
        }
        match self.gc_ops(self.compaction.keep_ops, false) {
            Ok(report) => {
                eprintln!(
                    "[records] auto-compaction trigger={} deleted={} kept={} undelivered={} keep_ops={} threshold_ops={}",
                    trigger,
                    report.deleted,
                    report.kept,
                    report.undelivered,
                    self.compaction.keep_ops,
                    self.compaction.threshold_ops
                );
                Some(report)
            }
            Err(error) => {
                eprintln!("[records] auto-compaction failed trigger={trigger}: {error}");
                None
            }
        }
    }

    fn auto_compact_needed(&self) -> anyhow::Result<bool> {
        let collectable = self.collectable_ops(self.compaction.keep_ops)?;
        if collectable >= self.compaction.threshold_ops.max(1) as i64 {
            return Ok(true);
        }
        let freelist = pragma_i64(&self.db, "freelist_count")?;
        let page_count = pragma_i64(&self.db, "page_count")?;
        Ok(freelist >= AUTO_COMPACT_FREELIST_MIN_PAGES
            && page_count > 0
            && freelist.saturating_mul(5) >= page_count)
    }

    pub fn sync_peers(&self, book: &str) -> anyhow::Result<Vec<String>> {
        let mut statement = self
            .db
            .prepare("SELECT peer_id FROM sync_peers WHERE book_id=?1 ORDER BY peer_id")?;
        let rows = statement.query_map(params![book], |row| row.get::<_, String>(0))?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    pub fn pending_outbox(
        &self,
        book: &str,
        peer: &str,
        now_hlc: u64,
        limit: usize,
    ) -> anyhow::Result<Vec<Op>> {
        let mut statement = self.db.prepare(
            "SELECT o.op_id,o.book_id,o.device_id,o.seq,o.hlc,o.kind,o.entity_id,o.body
             FROM outbox x JOIN ops o ON o.op_id=x.op_id
             WHERE x.book_id=?1 AND x.peer_id=?2 AND x.next_attempt_hlc<=?3
             ORDER BY o.hlc,o.device_id,o.seq LIMIT ?4",
        )?;
        let rows = statement.query_map(
            params![
                book,
                peer,
                now_hlc.min(i64::MAX as u64) as i64,
                limit as i64
            ],
            row_to_op,
        )?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    pub fn outbox_len(&self, book: &str, peer: &str) -> anyhow::Result<u64> {
        let count: i64 = self.db.query_row(
            "SELECT COUNT(*) FROM outbox WHERE book_id=?1 AND peer_id=?2",
            params![book, peer],
            |row| row.get(0),
        )?;
        Ok(count as u64)
    }

    /// Remove delivered ops. A lost ack is repaired by the next vector exchange;
    /// applying an op twice is already idempotent.
    pub fn ack_outbox(&self, book: &str, peer: &str, ops: &[Op]) -> anyhow::Result<()> {
        let tx = self.db.unchecked_transaction()?;
        for op in ops {
            tx.execute(
                "DELETE FROM outbox WHERE book_id=?1 AND peer_id=?2 AND op_id=?3",
                params![book, peer, op.op_id],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Keep failed ops durable and back them off without blocking the local
    /// write path or the rest of the outbox.
    pub fn defer_outbox(
        &self,
        book: &str,
        peer: &str,
        ops: &[Op],
        next_attempt_hlc: u64,
    ) -> anyhow::Result<()> {
        let tx = self.db.unchecked_transaction()?;
        for op in ops {
            tx.execute(
                "UPDATE outbox
                 SET attempts=attempts+1, next_attempt_hlc=?4
                 WHERE book_id=?1 AND peer_id=?2 AND op_id=?3",
                params![book, peer, op.op_id, next_attempt_hlc as i64],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn next_seq(&self, book: &str) -> anyhow::Result<u64> {
        self.next_seq_for(book, &self.device_id)
    }

    fn next_seq_for(&self, book: &str, device_id: &str) -> anyhow::Result<u64> {
        next_seq_on(&self.db, book, device_id)
    }

    /// Append one op for `entity_id`.
    ///
    /// Re-delivery is a no-op: an append that repeats the newest op for this
    /// entity on this device writes nothing and returns the op that already
    /// says it. Producers stream a harness that re-sends an item whenever it
    /// changes, so "the same fact again" is the common case, not the odd one —
    /// without this, every restart of a producer doubles its book.
    pub fn append(
        &mut self,
        book: &str,
        entity_id: &str,
        kind: &str,
        body: serde_json::Value,
    ) -> anyhow::Result<Op> {
        let device_id = self.device_id.clone();
        if let Some(existing) = self.latest_op(book, entity_id, &device_id)?
            && existing.kind == kind
            && existing.body == body
        {
            return Ok(existing);
        }
        self.append_as(book, &device_id, entity_id, kind, body, now_ms())
    }

    /// The newest op this device wrote for one entity, if any.
    fn latest_op(
        &self,
        book: &str,
        entity_id: &str,
        device_id: &str,
    ) -> anyhow::Result<Option<Op>> {
        Ok(self
            .db
            .query_row(
                "SELECT op_id,book_id,device_id,seq,hlc,kind,entity_id,body FROM ops
                 WHERE book_id=?1 AND entity_id=?2 AND device_id=?3
                 ORDER BY seq DESC LIMIT 1",
                params![book, entity_id, device_id],
                row_to_op,
            )
            .optional()?)
    }

    /// Create or replace a generic schema-tagged record.
    pub fn put_record(
        &mut self,
        book: &str,
        entity_id: &str,
        schema_id: &str,
        schema_version: i64,
        fields: serde_json::Value,
    ) -> anyhow::Result<Op> {
        self.append(
            book,
            entity_id,
            "record.put",
            serde_json::json!({
                "schema_id": schema_id,
                "schema_version": schema_version,
                "fields": fields,
            }),
        )
    }

    /// Write a generic tombstone.
    pub fn delete_record(
        &mut self,
        book: &str,
        entity_id: &str,
        schema_id: &str,
        schema_version: i64,
    ) -> anyhow::Result<Op> {
        self.append(
            book,
            entity_id,
            "record.delete",
            serde_json::json!({
                "schema_id": schema_id,
                "schema_version": schema_version,
            }),
        )
    }

    fn append_as(
        &mut self,
        book: &str,
        device_id: &str,
        entity_id: &str,
        kind: &str,
        body: serde_json::Value,
        hlc: u64,
    ) -> anyhow::Result<Op> {
        // The sequence is allocated *inside* the write transaction. Reading
        // `MAX(seq)+1` outside one gives two writers the same number, and the
        // loser then collides with `UNIQUE(book_id, device_id, seq)` — which
        // poisons that device's sequence for the book rather than costing one
        // retry, because the op that failed can never be applied by a peer
        // either. `BEGIN IMMEDIATE` takes SQLite's write lock before the read,
        // and `busy_timeout` makes the other writer wait instead of failing.
        let tx = self
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let seq = next_seq_on(&tx, book, device_id)?;
        let mut op = Op {
            op_id: String::new(),
            book_id: book.into(),
            device_id: device_id.into(),
            seq,
            hlc,
            kind: kind.into(),
            entity_id: entity_id.into(),
            body,
        };
        op.op_id = op_id(&op)?;
        apply_projection(&tx, &op)?;
        let body = serde_json::to_string(&op.body)?;
        tx.execute(
            "INSERT INTO ops(op_id,book_id,device_id,seq,hlc,kind,entity_id,body)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                op.op_id,
                op.book_id,
                op.device_id,
                op.seq as i64,
                op.hlc as i64,
                op.kind,
                op.entity_id,
                body
            ],
        )?;
        // Only local device writes enter the outbox. Remote apply never echoes
        // an op back to the peer it came from.
        if op.device_id == self.device_id {
            tx.execute(
                "INSERT OR IGNORE INTO outbox(book_id,peer_id,op_id,enqueued_hlc)
                 SELECT ?1, peer_id, ?2, ?3 FROM sync_peers WHERE book_id=?1",
                params![op.book_id, op.op_id, op.hlc as i64],
            )?;
        }
        tx.commit()?;
        self.appends_since_compact_check += 1;
        if self.compaction.enabled
            && self.appends_since_compact_check >= self.compaction.check_every_appends.max(1)
        {
            self.appends_since_compact_check = 0;
            self.maybe_auto_compact("append");
        }
        Ok(op)
    }

    /// Apply one materialized remote entry with last-writer-wins semantics.
    ///
    /// The entry revision is the remote HLC; equal revisions are ordered by
    /// origin. Returns `false` when the entry was already present or lost.
    pub fn apply_entry(&mut self, book: &str, entry: RecordEntry<'_>) -> anyhow::Result<bool> {
        let origin = if entry.origin.is_empty() {
            "remote"
        } else {
            entry.origin
        };
        if let Some(current) = self.get_optional(book, entry.entity_id)? {
            if entry.revision < current.updated_hlc {
                return Ok(false);
            }
            if entry.revision == current.updated_hlc && origin <= current.origin.as_str() {
                return Ok(false);
            }
        }
        let body = if entry.deleted {
            serde_json::json!({
                "schema_id": entry.schema_id,
                "schema_version": entry.schema_version,
            })
        } else {
            serde_json::json!({
                "schema_id": entry.schema_id,
                "schema_version": entry.schema_version,
                "fields": entry.fields,
            })
        };
        let kind = if entry.deleted {
            "record.delete"
        } else {
            "record.put"
        };
        self.append_as(book, origin, entry.entity_id, kind, body, entry.revision)?;
        Ok(true)
    }

    /// Materialized change feed, including tombstones, ordered by
    /// `(updated_hlc, entity_id)`. The cursor is the last returned pair.
    pub fn scan_changes(
        &self,
        book: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> anyhow::Result<Vec<Record>> {
        let (hlc, entity) = cursor
            .map(parse_cursor)
            .transpose()?
            .unwrap_or((0, String::new()));
        let mut statement = self.db.prepare(
            "SELECT book_id,entity_id,schema_id,schema_version,revision,fields,updated_hlc,deleted,origin
             FROM records
             WHERE book_id=?1 AND (updated_hlc > ?2 OR (updated_hlc = ?2 AND entity_id > ?3))
             ORDER BY updated_hlc, entity_id LIMIT ?4",
        )?;
        let rows = statement.query_map(
            params![book, hlc as i64, entity, limit as i64],
            row_to_record,
        )?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    fn import_vcf(&mut self, book: &str, file: &Path) -> anyhow::Result<usize> {
        let text = fs::read_to_string(file).with_context(|| format!("read {}", file.display()))?;
        let contacts = parse_vcards(&text)?;
        let mut count = 0;
        for (entity_id, contact) in contacts {
            let body = serde_json::to_value(&contact)?;
            self.append(book, &entity_id, "contact.put", body)?;
            count += 1;
        }
        Ok(count)
    }

    fn export_vcf(&self, book: &str, output: &Path) -> anyhow::Result<usize> {
        let records = self.list_schema(book, CONTACT_SCHEMA, usize::MAX)?;
        let mut out = String::new();
        for record in &records {
            let contact: Contact = serde_json::from_value(record.fields.clone())?;
            out.push_str(&contact.raw_vcard);
            if !out.ends_with('\n') {
                out.push('\n');
            }
        }
        fs::write(output, out)?;
        Ok(records.len())
    }

    fn import_ics(&mut self, book: &str, file: &Path) -> anyhow::Result<usize> {
        let text = fs::read_to_string(file).with_context(|| format!("read {}", file.display()))?;
        let events = parse_ics(&text)?;
        let mut count = 0;
        for (entity_id, event) in events {
            let body = serde_json::to_value(&event)?;
            self.put_record(book, &entity_id, CALENDAR_SCHEMA, CALENDAR_VERSION, body)?;
            count += 1;
        }
        Ok(count)
    }

    fn export_ics(&self, book: &str, output: &Path) -> anyhow::Result<usize> {
        let records = self.list_schema(book, CALENDAR_SCHEMA, usize::MAX)?;
        let mut events = Vec::new();
        let mut timezones = Vec::new();
        for record in &records {
            let event: CalendarEvent = serde_json::from_value(record.fields.clone())?;
            for timezone in &event.raw_timezones {
                if !timezones.contains(timezone) {
                    timezones.push(timezone.clone());
                }
            }
            events.push(event);
        }
        let mut out = String::from(
            "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//fungOS//records//EN\r\nCALSCALE:GREGORIAN\r\n",
        );
        for timezone in timezones {
            out.push_str(&timezone);
            if !out.ends_with('\n') {
                out.push_str("\r\n");
            }
        }
        for event in &events {
            out.push_str(&event.raw_ics);
            if !out.ends_with('\n') {
                out.push_str("\r\n");
            }
        }
        out.push_str("END:VCALENDAR\r\n");
        fs::write(output, out)?;
        Ok(events.len())
    }

    fn import_rss(&mut self, book: &str, source: &str, limit: usize) -> anyhow::Result<usize> {
        let bytes = fetch_feed(source)?;
        self.import_feed_bytes(book, source, &bytes, limit)
    }

    fn import_feed_bytes(
        &mut self,
        book: &str,
        source: &str,
        bytes: &[u8],
        limit: usize,
    ) -> anyhow::Result<usize> {
        let feed = feed_rs::parser::parse(bytes).context("parse RSS/Atom feed")?;
        let feed_title = feed.title.as_ref().map(|title| title.content.clone());
        let feed_url = source.to_string();
        let mut count = 0;
        for entry in feed.entries.into_iter().take(limit.max(1)) {
            let link = entry.links.first().map(|link| link.href.clone());
            let uid = if entry.id.trim().is_empty() {
                link.clone().unwrap_or_default()
            } else {
                entry.id.clone()
            };
            if uid.is_empty() {
                continue;
            }
            let entity_id = format!(
                "feed-{}",
                blake3::hash(format!("{feed_url}\0{uid}").as_bytes()).to_hex()
            );
            let authors: Vec<String> = entry
                .authors
                .iter()
                .filter_map(|person| person.name.clone().or_else(|| person.email.clone()))
                .collect();
            let categories: Vec<String> = entry
                .categories
                .iter()
                .map(|category| category.term.clone())
                .filter(|term| !term.is_empty())
                .collect();
            let body = serde_json::json!({
                "feed_url": feed_url,
                "feed_title": feed_title,
                "title": entry.title.as_ref().map(|title| title.content.clone()).unwrap_or_default(),
                "link": link,
                "summary": entry.summary.as_ref().map(|summary| summary.content.clone()).unwrap_or_default(),
                "content": entry.content.as_ref().and_then(|content| content.body.clone()).unwrap_or_default(),
                "authors": authors,
                "categories": categories,
                "published": entry.published.map(|date| date.to_rfc3339()),
                "updated": entry.updated.map(|date| date.to_rfc3339()),
                "uid": uid,
            });
            self.put_record(book, &entity_id, FEED_ITEM_SCHEMA, FEED_ITEM_VERSION, body)?;
            count += 1;
        }
        Ok(count)
    }

    fn sync_feeds(&mut self, path: &Path) -> anyhow::Result<usize> {
        let text = fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
        let config: FeedsConfig = toml::from_str(&text).context("parse feeds config")?;
        let mut total = 0;
        for feed in config.feeds {
            let book = feed
                .book
                .or_else(|| config.default_book.clone())
                .ok_or_else(|| anyhow!("feed {} has no book", feed.url))?;
            let count = self.import_rss(&book, &feed.url, feed.limit)?;
            let label = feed.title.as_deref().unwrap_or(&feed.url);
            println!("{label}: {count} items -> {book}");
            total += count;
        }
        Ok(total)
    }

    /// Page live records carrying one schema id.
    pub fn list_schema(
        &self,
        book: &str,
        schema_id: &str,
        limit: usize,
    ) -> anyhow::Result<Vec<Record>> {
        let mut statement = self.db.prepare(
            "SELECT book_id,entity_id,schema_id,schema_version,revision,fields,updated_hlc,deleted,origin
             FROM records
             WHERE book_id=?1 AND schema_id=?2 AND deleted=0
             ORDER BY entity_id LIMIT ?3",
        )?;
        let rows = statement.query_map(params![book, schema_id, limit as i64], row_to_record)?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// Every book this store holds, sorted.
    ///
    /// A book is a namespace, not a table, so there is no registry to read:
    /// the op log is the list. A caller that wants one kind of book filters by
    /// prefix (a transcript reader takes `fungos/agents/`).
    pub fn books(&self) -> anyhow::Result<Vec<String>> {
        let mut statement = self
            .db
            .prepare("SELECT DISTINCT book_id FROM ops ORDER BY book_id")?;
        let rows = statement.query_map([], |row| row.get::<_, String>(0))?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    pub fn list(
        &self,
        book: &str,
        search: Option<&str>,
        limit: usize,
    ) -> anyhow::Result<Vec<Record>> {
        let mut statement = self.db.prepare(
            "SELECT book_id,entity_id,schema_id,schema_version,revision,fields,updated_hlc,deleted,origin
             FROM records WHERE book_id=?1 AND deleted=0 ORDER BY entity_id LIMIT ?2",
        )?;
        let rows = statement.query_map(params![book, limit as i64], row_to_record)?;
        let mut records = rows.collect::<Result<Vec<_>, _>>()?;
        if let Some(search) = search {
            let search = search.to_lowercase();
            records.retain(|record| match record.schema_id.as_str() {
                CONTACT_SCHEMA => {
                    let contact: Contact = serde_json::from_value(record.fields.clone())
                        .unwrap_or_else(|_| Contact::empty());
                    contact.display_name.to_lowercase().contains(&search)
                        || contact.organization.to_lowercase().contains(&search)
                        || contact
                            .emails
                            .iter()
                            .any(|e| e.value.to_lowercase().contains(&search))
                        || contact
                            .phones
                            .iter()
                            .any(|p| p.value.to_lowercase().contains(&search))
                }
                CALENDAR_SCHEMA => {
                    let event: CalendarEvent =
                        serde_json::from_value(record.fields.clone()).unwrap_or_default();
                    event.summary.to_lowercase().contains(&search)
                        || event.description.to_lowercase().contains(&search)
                        || event.location.to_lowercase().contains(&search)
                        || event
                            .attendees
                            .iter()
                            .any(|a| a.value.to_lowercase().contains(&search))
                }
                _ => serde_json::to_string(&record.fields)
                    .unwrap_or_default()
                    .to_lowercase()
                    .contains(&search),
            });
        }
        Ok(records)
    }

    /// Page live records by entity id. This is the SQL-backed `scan` path;
    /// callers do not load the whole book.
    pub fn scan_records(
        &self,
        book: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> anyhow::Result<Vec<Record>> {
        let mut statement = self.db.prepare(
            "SELECT book_id,entity_id,schema_id,schema_version,revision,fields,updated_hlc,deleted,origin
             FROM records
             WHERE book_id=?1 AND deleted=0 AND entity_id > ?2
             ORDER BY entity_id LIMIT ?3",
        )?;
        let rows = statement.query_map(
            params![book, cursor.unwrap_or_default(), limit as i64],
            row_to_record,
        )?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// One page of records whose entity_id starts with `prefix`, in
    /// entity_id order, after `cursor` (a full entity_id, exclusive).
    ///
    /// This is the collection scan: entity ids are `collection:id`, so a
    /// collection is a prefix range on the primary key. Scanning the whole
    /// book and filtering in memory made a small collection sitting behind
    /// a large one (director-lanes behind 58k director-events) pay for
    /// every body in between, on every inspect.
    pub fn scan_records_prefix(
        &self,
        book: &str,
        prefix: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> anyhow::Result<Vec<Record>> {
        if prefix.is_empty() {
            // Whole book: the empty prefix has no finite upper bound.
            return self.scan_records(book, cursor, limit);
        }
        let upper = prefix_upper_bound(prefix);
        let mut statement = self.db.prepare(
            "SELECT book_id,entity_id,schema_id,schema_version,revision,fields,updated_hlc,deleted,origin
             FROM records
             WHERE book_id=?1 AND deleted=0
               AND entity_id >= ?2 AND entity_id < ?3 AND entity_id > ?4
             ORDER BY entity_id LIMIT ?5",
        )?;
        let rows = statement.query_map(
            params![
                book,
                prefix,
                upper,
                cursor.unwrap_or_default(),
                limit as i64
            ],
            row_to_record,
        )?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// Substring search over the projected record bodies in one book.
    /// Results are newest-first. This is a local discovery index, not the
    /// authority for a field-level query language.
    pub fn search_book(
        &self,
        book: &str,
        query: &str,
        limit: usize,
    ) -> anyhow::Result<Vec<Record>> {
        if query.trim().is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        let mut statement = self.db.prepare(
            "SELECT book_id,entity_id,schema_id,schema_version,revision,fields,updated_hlc,deleted,origin
             FROM records
             WHERE book_id=?1 AND deleted=0 AND fields LIKE ?2 ESCAPE '\\'
             ORDER BY updated_hlc DESC, entity_id LIMIT ?3",
        )?;
        let pattern = format!("%{}%", escape_like(query));
        let rows = statement.query_map(params![book, pattern, limit as i64], row_to_record)?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// Search a host-approved set of books and merge by recency.
    pub fn search_books(
        &self,
        books: &[&str],
        query: &str,
        limit: usize,
    ) -> anyhow::Result<Vec<Record>> {
        let mut records = Vec::new();
        for book in books {
            records.extend(self.search_book(book, query, limit)?);
        }
        records.sort_by(|a, b| {
            b.updated_hlc
                .cmp(&a.updated_hlc)
                .then_with(|| a.entity_id.cmp(&b.entity_id))
        });
        records.truncate(limit);
        Ok(records)
    }

    /// Search one or more book namespaces in one page, newest first.
    ///
    /// This is the startup query for Spores that do not know which book will
    /// answer: inbox, contacts, calendar, and Marbles can all be asked at once.
    /// The caller supplies the namespaces it was granted; the host does not
    /// discover or guess books here.
    pub fn query_records(
        &self,
        namespaces: &[String],
        text: Option<&str>,
        cursor: Option<&str>,
        limit: usize,
    ) -> anyhow::Result<QueryPage> {
        if namespaces.is_empty() || namespaces.len() > 64 {
            bail!("query requires 1-64 namespaces");
        }
        if limit == 0 || limit > 512 {
            bail!("query limit must be 1-512");
        }
        for namespace in namespaces {
            if namespace.is_empty()
                || namespace.len() > 256
                || namespace.starts_with('/')
                || namespace
                    .split('/')
                    .any(|part| part.is_empty() || part == "." || part == "..")
            {
                bail!("invalid records namespace");
            }
        }

        let mut sql = String::from(
            "SELECT book_id,entity_id,schema_id,schema_version,revision,fields,updated_hlc,deleted,origin
             FROM records WHERE deleted=0",
        );
        let placeholders = std::iter::repeat_n("?", namespaces.len())
            .collect::<Vec<_>>()
            .join(",");
        sql.push_str(&format!(" AND book_id IN ({placeholders})"));
        let mut values: Vec<SqlValue> = namespaces.iter().cloned().map(SqlValue::Text).collect();

        let needle = text.map(str::trim).filter(|value| !value.is_empty());
        if let Some(needle) = needle {
            sql.push_str(" AND fields LIKE ? ESCAPE '\\'");
            values.push(SqlValue::Text(format!("%{}%", escape_like(needle))));
        }
        if let Some(cursor) = cursor {
            let (revision, book, entity) = parse_query_cursor(cursor)?;
            sql.push_str(
                " AND (updated_hlc < ? OR (updated_hlc = ? AND (book_id > ? OR (book_id = ? AND entity_id > ?))))",
            );
            values.push(SqlValue::Integer(revision as i64));
            values.push(SqlValue::Integer(revision as i64));
            values.push(SqlValue::Text(book.clone()));
            values.push(SqlValue::Text(book));
            values.push(SqlValue::Text(entity));
        }
        sql.push_str(" ORDER BY updated_hlc DESC, book_id ASC, entity_id ASC LIMIT ?");
        values.push(SqlValue::Integer(limit as i64 + 1));

        let mut statement = self.db.prepare(&sql)?;
        let rows = statement.query_map(params_from_iter(values.iter()), row_to_record)?;
        let mut records = rows.collect::<Result<Vec<_>, _>>()?;
        let next = if records.len() > limit {
            records.truncate(limit);
            records.last().map(query_cursor)
        } else {
            None
        };
        Ok(QueryPage { records, next })
    }

    /// The current maximum revision and live record count for one namespace.
    pub fn watermark(&self, namespace: &str) -> anyhow::Result<Watermark> {
        if namespace.is_empty()
            || namespace.len() > 256
            || namespace.starts_with('/')
            || namespace
                .split('/')
                .any(|part| part.is_empty() || part == "." || part == "..")
        {
            bail!("invalid records namespace");
        }
        let (revision, records) = self.db.query_row(
            "SELECT COALESCE(MAX(updated_hlc),0),COUNT(*)
             FROM records WHERE book_id=?1 AND deleted=0",
            params![namespace],
            |row| Ok((row.get::<_, i64>(0)? as u64, row.get::<_, i64>(1)? as u64)),
        )?;
        Ok(Watermark { revision, records })
    }

    pub fn get(&self, book: &str, id: &str) -> anyhow::Result<Record> {
        self.get_optional(book, id)?
            .ok_or_else(|| anyhow!("record not found: {id}"))
    }

    /// Read one record without treating absence as an error.
    pub fn get_optional(&self, book: &str, id: &str) -> anyhow::Result<Option<Record>> {
        Ok(self
            .db
            .query_row(
                "SELECT book_id,entity_id,schema_id,schema_version,revision,fields,updated_hlc,deleted,origin
                 FROM records WHERE book_id=?1 AND entity_id=?2",
                params![book, id],
                row_to_record,
            )
            .optional()?)
    }

    pub fn vector(&self, book: &str) -> anyhow::Result<Vector> {
        let mut statement = self
            .db
            .prepare("SELECT device_id, MAX(seq) FROM ops WHERE book_id=?1 GROUP BY device_id")?;
        let rows = statement.query_map(params![book], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)? as u64))
        })?;
        let devices = rows.collect::<Result<BTreeMap<_, _>, _>>()?;
        Ok(Vector {
            book_id: book.into(),
            devices,
        })
    }

    pub fn dump(&self, book: &str, since: Option<&Vector>) -> anyhow::Result<Vec<Op>> {
        let mut statement = self.db.prepare(
            "SELECT op_id,book_id,device_id,seq,hlc,kind,entity_id,body
             FROM ops WHERE book_id=?1 ORDER BY hlc, device_id, seq",
        )?;
        let rows = statement.query_map(params![book], row_to_op)?;
        let mut ops = rows.collect::<Result<Vec<_>, _>>()?;
        if let Some(vector) = since {
            ops.retain(|op| vector.devices.get(&op.device_id).copied().unwrap_or(0) < op.seq);
        }
        Ok(ops)
    }

    /// One page of the ops a peer is missing, bounded by bytes.
    ///
    /// A pull used to answer with every missing op in a single frame, which
    /// cannot bootstrap a book whose log is larger than the session's payload
    /// bound — the failure was a send timeout with no hint of the cause. Paging
    /// is by `(hlc, device_id, seq)` and the cursor is carried explicitly rather
    /// than inferred from the caller's vector: the vector is one high-water mark
    /// per device, so resuming from it would skip any gap below that mark if ops
    /// ever arrived out of order. Within one device `hlc` and `seq` agree, so
    /// this order never produces such a gap — but the cursor does not depend on
    /// that being true.
    ///
    /// Returns the page, the cursor to resume after, and whether more remain.
    pub fn dump_page(
        &self,
        book: &str,
        since: Option<&Vector>,
        after: Option<&OpCursor>,
        budget: usize,
    ) -> anyhow::Result<(Vec<Op>, Option<OpCursor>, bool)> {
        let (sql, params): (&str, Vec<SqlValue>) = match after {
            Some(cursor) => (
                "SELECT op_id,book_id,device_id,seq,hlc,kind,entity_id,body
                 FROM ops WHERE book_id=?1
                   AND (hlc > ?2
                        OR (hlc = ?2 AND device_id > ?3)
                        OR (hlc = ?2 AND device_id = ?3 AND seq > ?4))
                 ORDER BY hlc, device_id, seq",
                vec![
                    SqlValue::Text(book.to_string()),
                    SqlValue::Integer(cursor.hlc as i64),
                    SqlValue::Text(cursor.device_id.clone()),
                    SqlValue::Integer(cursor.seq as i64),
                ],
            ),
            None => (
                "SELECT op_id,book_id,device_id,seq,hlc,kind,entity_id,body
                 FROM ops WHERE book_id=?1 ORDER BY hlc, device_id, seq",
                vec![SqlValue::Text(book.to_string())],
            ),
        };
        let mut statement = self.db.prepare(sql)?;
        let rows = statement.query_map(params_from_iter(params), row_to_op)?;
        let mut ops = Vec::new();
        let mut cursor = None;
        let mut bytes = 0usize;
        let mut more = false;
        for row in rows {
            let op = row?;
            if let Some(vector) = since
                && vector.devices.get(&op.device_id).copied().unwrap_or(0) >= op.seq
            {
                continue;
            }
            let size = op.body.to_string().len() + 96;
            if !ops.is_empty() && bytes + size > budget {
                more = true;
                break;
            }
            bytes += size;
            cursor = Some(OpCursor {
                hlc: op.hlc,
                device_id: op.device_id.clone(),
                seq: op.seq,
            });
            ops.push(op);
        }
        Ok((ops, cursor, more))
    }

    pub fn apply_op(&mut self, op: &Op) -> anyhow::Result<()> {
        if op.op_id != op_id(op)? {
            bail!("op id mismatch for {}", op.op_id);
        }
        // Application has to be idempotent *and* concurrent-safe: two hosts
        // syncing the same book at once both decide an op is new, and the second
        // insert used to fail on `UNIQUE(book_id, device_id, seq)` — turning a
        // re-delivery, which the protocol promises is harmless, into an error.
        // `INSERT OR IGNORE` inside one transaction makes exactly one applier
        // win; the loser writes nothing.
        let tx = self
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let body = serde_json::to_string(&op.body)?;
        let inserted = tx.execute(
            "INSERT OR IGNORE INTO ops(op_id,book_id,device_id,seq,hlc,kind,entity_id,body)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                op.op_id,
                op.book_id,
                op.device_id,
                op.seq as i64,
                op.hlc as i64,
                op.kind,
                op.entity_id,
                body
            ],
        )?;
        if inserted == 0 {
            // Either this op is already here, or a different op of the same
            // device claims this sequence. The first is re-delivery; the second
            // is a corrupt store, and silently dropping the op would hide it.
            let known: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM ops WHERE op_id=?1)",
                params![op.op_id],
                |row| row.get(0),
            )?;
            if known {
                return Ok(());
            }
            let holder: Option<String> = tx
                .query_row(
                    "SELECT op_id FROM ops WHERE book_id=?1 AND device_id=?2 AND seq=?3",
                    params![op.book_id, op.device_id, op.seq as i64],
                    |row| row.get(0),
                )
                .optional()?;
            bail!(
                "{} already holds sequence {} for {} on device {}: two ops claimed one number",
                holder.as_deref().unwrap_or("<unknown>"),
                op.seq,
                op.book_id,
                op.device_id
            );
        }
        apply_projection(&tx, op)?;
        tx.commit()?;
        Ok(())
    }
}

impl Contact {
    fn empty() -> Self {
        Self {
            display_name: String::new(),
            given_name: String::new(),
            family_name: String::new(),
            organization: String::new(),
            title: String::new(),
            emails: Vec::new(),
            phones: Vec::new(),
            addresses: Vec::new(),
            urls: Vec::new(),
            note: String::new(),
            birthday: String::new(),
            uid: String::new(),
            created: String::new(),
            last_modified: String::new(),
            raw_vcard: String::new(),
        }
    }
}

/// Ops `gc_ops` may delete for a `?1` keep window: delivered (not referenced
/// by the outbox) and older than the newest `?1` ops of their (book, device).
fn collectable_select() -> &'static str {
    "SELECT o.op_id FROM ops o
             WHERE o.op_id NOT IN (SELECT op_id FROM outbox)
               AND o.seq <= (
                 SELECT COALESCE(MAX(o2.seq), 0) - ?1 FROM ops o2
                 WHERE o2.book_id = o.book_id AND o2.device_id = o.device_id)"
}

fn pragma_i64(db: &Connection, name: &str) -> anyhow::Result<i64> {
    Ok(db.query_row(&format!("PRAGMA {name}"), [], |row| row.get(0))?)
}

/// Choose incremental auto-vacuum for a brand-new database file.
///
/// Tolerates the concurrent-open race the same way `set_wal` does: whoever
/// creates the schema first already chose the mode, so a loser that finds
/// pages present (or the mode already incremental) simply stands down. An
/// existing database with tables and no auto-vacuum is legacy and is left
/// untouched; converting it would take a full `VACUUM`.
fn set_incremental_auto_vacuum_for_new_db(db: &Connection) -> anyhow::Result<()> {
    for _ in 0..100 {
        if pragma_i64(db, "auto_vacuum")? == 2 {
            return Ok(());
        }
        if pragma_i64(db, "page_count")? > 0 {
            return Ok(());
        }
        if db.execute_batch("PRAGMA auto_vacuum=INCREMENTAL;").is_ok() {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(20));
    }
    bail!("could not set incremental auto-vacuum on the new store")
}

/// How long a statement waits for the write lock before SQLITE_BUSY.
/// 5s was too short for a store shared by a dozen director loops plus sync:
/// a writer holding the lock through a large scan/apply made short-lived
/// CLI opens fail with "database is locked" instead of waiting their turn.
/// Bounded (env override, clamped) so a wedged writer still surfaces.
fn busy_timeout_ms() -> u64 {
    std::env::var("FUNGOS_RECORDS_BUSY_TIMEOUT_MS")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|value| *value > 0)
        .map(|value| value.min(120_000))
        .unwrap_or(30_000)
}

/// Exclusive upper bound for a prefix range scan: increment the last byte.
/// `theseus:director-lanes:` -> `theseus:director-lanes;`, so
/// `entity_id >= prefix AND entity_id < bound` is exactly the prefix set
/// and SQLite serves it from the (book_id, entity_id) primary key.
fn prefix_upper_bound(prefix: &str) -> String {
    let mut bytes = prefix.as_bytes().to_vec();
    while let Some(last) = bytes.last_mut() {
        if *last < u8::MAX {
            *last += 1;
            return String::from_utf8_lossy(&bytes).into_owned();
        }
        bytes.pop();
    }
    prefix.to_string()
}

/// Put the store in WAL mode, tolerating whoever else is doing it.
///
/// `PRAGMA journal_mode=WAL` does **not** honour `busy_timeout`: it answers
/// `SQLITE_BUSY` immediately instead of waiting for the exclusive lock it wants.
/// A dozen `mb` invocations opening a fresh store therefore all attempt the
/// switch, eleven of them get BUSY, and the store's first useful second is spent
/// failing. Losing the race is not an error as long as the file ends up WAL, so
/// the retry asks again and lets the winner's work stand.
fn set_wal(db: &Connection) -> anyhow::Result<()> {
    for _ in 0..100 {
        let mode: String = db.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
        if mode.eq_ignore_ascii_case("wal") {
            return Ok(());
        }
        if db
            .query_row("PRAGMA journal_mode=WAL", [], |row| row.get::<_, String>(0))
            .is_ok()
        {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(20));
    }
    bail!("could not put the store into WAL mode");
}

/// The store's device id, created exactly once even when processes race.
///
/// `exists()` then `write()` gives two processes that opened a fresh store two
/// different ids: both see the file absent, both mint one, the last write wins,
/// and the loser keeps an id the store does not record. Every op it writes then
/// belongs to a device the store has forgotten, which is a sync failure that
/// looks like data loss. `create_new` makes exactly one process the creator.
fn read_or_create_device_id(path: &Path) -> anyhow::Result<String> {
    if let Some(id) = read_device_id(path)? {
        return Ok(id);
    }
    let id = Uuid::new_v4().to_string();
    // Publish the id atomically. `create_new` gives exactly one creator, but it
    // also exposes the file name before the contents: a dozen `mb` invocations
    // opening a fresh store then read a file that exists and is empty, and most
    // of them failed on it. Writing a staging file and hard-linking it into
    // place means the name never exists without its contents — `hard_link` is
    // atomic and refuses a destination that is already there, so it is also what
    // picks the single winner.
    let staging = path.with_extension(format!("staging-{id}"));
    fs::write(&staging, format!("{id}\n"))?;
    let linked = fs::hard_link(&staging, path);
    let _ = fs::remove_file(&staging);
    match linked {
        Ok(()) => Ok(id),
        // Someone else won; their id is the store's identity.
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            match read_device_id(path)? {
                Some(id) => Ok(id),
                // An empty file cannot be a real id: it is what the old
                // non-atomic create left behind when it lost the race, or after
                // a crash between open and write. Clear it and take the slot.
                None => {
                    fs::remove_file(path)?;
                    let retry = path.with_extension(format!("staging-{id}-b"));
                    fs::write(&retry, format!("{id}\n"))?;
                    let linked = fs::hard_link(&retry, path);
                    let _ = fs::remove_file(&retry);
                    linked?;
                    Ok(id)
                }
            }
        }
        Err(error) => Err(error.into()),
    }
}

/// The id already on disk, if there is a usable one.
fn read_device_id(path: &Path) -> anyhow::Result<Option<String>> {
    match fs::read_to_string(path) {
        Ok(text) => {
            let id = text.trim().to_string();
            Ok((!id.is_empty()).then_some(id))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// The next sequence number for one device's line in a book.
///
/// Takes the connection rather than `&self` so a caller can run it inside the
/// `BEGIN IMMEDIATE` transaction that will use the number: reading it outside
/// the write lock is exactly the race this exists to avoid.
fn next_seq_on(db: &Connection, book: &str, device_id: &str) -> anyhow::Result<u64> {
    let current: Option<i64> = db
        .query_row(
            "SELECT seq FROM ops WHERE book_id=?1 AND device_id=?2 ORDER BY seq DESC LIMIT 1",
            params![book, device_id],
            |row| row.get(0),
        )
        .optional()?;
    Ok(current.unwrap_or(0) as u64 + 1)
}

fn apply_projection(db: &Connection, op: &Op) -> anyhow::Result<()> {
    let (schema_id, schema_version, fields, deleted) = match op.kind.as_str() {
        "contact.put" => (
            CONTACT_SCHEMA.to_string(),
            CONTACT_VERSION,
            op.body.clone(),
            false,
        ),
        "contact.delete" => (
            CONTACT_SCHEMA.to_string(),
            CONTACT_VERSION,
            serde_json::json!({}),
            true,
        ),
        "record.put" => (
            op.body
                .get("schema_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("unknown/record")
                .to_string(),
            op.body
                .get("schema_version")
                .and_then(serde_json::Value::as_i64)
                .unwrap_or(1),
            op.body
                .get("fields")
                .cloned()
                .unwrap_or(serde_json::Value::Null),
            false,
        ),
        "record.delete" => (
            op.body
                .get("schema_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("unknown/record")
                .to_string(),
            op.body
                .get("schema_version")
                .and_then(serde_json::Value::as_i64)
                .unwrap_or(1),
            serde_json::json!({}),
            true,
        ),
        other => bail!("unknown op kind {other}"),
    };
    let revision = revision(&fields);
    db.execute(
        "INSERT INTO records(book_id,entity_id,schema_id,schema_version,revision,fields,updated_hlc,deleted,origin)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
         ON CONFLICT(book_id,entity_id) DO UPDATE SET
           schema_id=excluded.schema_id,
           schema_version=excluded.schema_version,
           revision=excluded.revision,
           fields=excluded.fields,
           updated_hlc=excluded.updated_hlc,
           deleted=excluded.deleted,
           origin=excluded.origin
         WHERE excluded.updated_hlc > records.updated_hlc
            OR (excluded.updated_hlc = records.updated_hlc AND excluded.origin >= records.origin)",
        params![
            op.book_id,
            op.entity_id,
            schema_id,
            schema_version,
            revision,
            serde_json::to_string(&fields)?,
            op.hlc as i64,
            deleted as i64,
            op.device_id,
        ],
    )?;
    Ok(())
}

fn row_to_op(row: &rusqlite::Row<'_>) -> rusqlite::Result<Op> {
    let body: String = row.get(7)?;
    Ok(Op {
        op_id: row.get(0)?,
        book_id: row.get(1)?,
        device_id: row.get(2)?,
        seq: row.get::<_, i64>(3)? as u64,
        hlc: row.get::<_, i64>(4)? as u64,
        kind: row.get(5)?,
        entity_id: row.get(6)?,
        body: serde_json::from_str(&body)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?,
    })
}

fn row_to_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<Record> {
    let fields: String = row.get(5)?;
    Ok(Record {
        book_id: row.get(0)?,
        entity_id: row.get(1)?,
        schema_id: row.get(2)?,
        schema_version: row.get(3)?,
        revision: row.get(4)?,
        fields: serde_json::from_str(&fields).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(5, rusqlite::types::Type::Text, Box::new(e))
        })?,
        updated_hlc: row.get::<_, i64>(6)? as u64,
        deleted: row.get::<_, i64>(7)? != 0,
        origin: row.get(8)?,
    })
}

fn op_id(op: &Op) -> anyhow::Result<String> {
    let mut hasher = blake3::Hasher::new();
    hasher.update(op.book_id.as_bytes());
    hasher.update(op.device_id.as_bytes());
    hasher.update(&op.seq.to_le_bytes());
    hasher.update(&op.hlc.to_le_bytes());
    hasher.update(op.kind.as_bytes());
    hasher.update(op.entity_id.as_bytes());
    hasher.update(serde_json::to_string(&op.body)?.as_bytes());
    Ok(format!("op-{}", hasher.finalize().to_hex()))
}

fn revision(body: &serde_json::Value) -> String {
    format!(
        "blake3:{}",
        blake3::hash(serde_json::to_string(body).unwrap_or_default().as_bytes()).to_hex()
    )
}

fn escape_like(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

fn parse_cursor(cursor: &str) -> anyhow::Result<(u64, String)> {
    let (hlc, entity) = cursor
        .split_once(':')
        .ok_or_else(|| anyhow!("invalid records cursor"))?;
    Ok((
        hlc.parse().context("invalid records cursor hlc")?,
        entity.into(),
    ))
}

fn parse_query_cursor(cursor: &str) -> anyhow::Result<(u64, String, String)> {
    let mut parts = cursor.splitn(3, ':');
    let revision = parts
        .next()
        .ok_or_else(|| anyhow!("invalid query cursor"))?
        .parse()
        .context("invalid query cursor revision")?;
    let book = parts
        .next()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| anyhow!("invalid query cursor namespace"))?;
    let entity = parts
        .next()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| anyhow!("invalid query cursor entity"))?;
    Ok((revision, book.into(), entity.into()))
}

fn query_cursor(record: &Record) -> String {
    format!(
        "{}:{}:{}",
        record.updated_hlc, record.book_id, record.entity_id
    )
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn parse_vcards(text: &str) -> anyhow::Result<Vec<(String, Contact)>> {
    let lines = VCardParser::new(text.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .context("parse vCard")?;
    let mut blocks: Vec<Vec<Contentline>> = Vec::new();
    let mut current: Vec<Contentline> = Vec::new();
    for line in lines {
        let name = line.name().to_ascii_uppercase();
        if name == "BEGIN" && line.value().eq_ignore_ascii_case("VCARD") {
            current.clear();
        }
        current.push(line.clone());
        if name == "END" && line.value().eq_ignore_ascii_case("VCARD") {
            blocks.push(std::mem::take(&mut current));
        }
    }
    let mut out = Vec::new();
    for block in blocks {
        let contact = contact_from_lines(&block)?;
        let uid = if contact.uid.is_empty() {
            format!(
                "contact-{}",
                blake3::hash(contact.raw_vcard.as_bytes()).to_hex()
            )
        } else {
            contact.uid.clone()
        };
        out.push((uid, contact));
    }
    Ok(out)
}

fn parse_ics(text: &str) -> anyhow::Result<Vec<(String, CalendarEvent)>> {
    let lines = VCardParser::new(text.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .context("parse iCalendar")?;
    let mut timezones = Vec::new();
    let mut index = 0;
    while index < lines.len() {
        if is_begin(&lines[index], "VTIMEZONE") {
            let (block, next) = collect_component(&lines, index);
            timezones.push(raw_block(&block));
            index = next;
        } else {
            index += 1;
        }
    }

    let mut events = Vec::new();
    let mut index = 0;
    while index < lines.len() {
        if is_begin(&lines[index], "VEVENT") {
            let (block, next) = collect_component(&lines, index);
            let mut event = event_from_lines(&block)?;
            event.raw_timezones = timezones.clone();
            let entity_id = if event.uid.trim().is_empty() {
                format!("event-{}", blake3::hash(event.raw_ics.as_bytes()).to_hex())
            } else {
                event.uid.trim().to_string()
            };
            events.push((entity_id, event));
            index = next;
        } else {
            index += 1;
        }
    }
    Ok(events)
}

fn is_begin(line: &Contentline, component: &str) -> bool {
    line.name().eq_ignore_ascii_case("BEGIN") && line.value().eq_ignore_ascii_case(component)
}

fn collect_component(lines: &[Contentline], start: usize) -> (Vec<Contentline>, usize) {
    let mut depth = 0usize;
    for index in start..lines.len() {
        let name = lines[index].name();
        if name.eq_ignore_ascii_case("BEGIN") {
            depth += 1;
        } else if name.eq_ignore_ascii_case("END") {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                return (lines[start..=index].to_vec(), index + 1);
            }
        }
    }
    (lines[start..].to_vec(), lines.len())
}

fn raw_block(lines: &[Contentline]) -> String {
    let mut raw = String::new();
    for line in lines {
        raw.push_str(&line.to_string());
        raw.push_str("\r\n");
    }
    raw
}

fn event_from_lines(lines: &[Contentline]) -> anyhow::Result<CalendarEvent> {
    let mut event = CalendarEvent {
        raw_ics: raw_block(lines),
        ..CalendarEvent::default()
    };
    let mut depth = 0usize;
    for line in lines {
        let name = line.name().to_ascii_uppercase();
        if name == "BEGIN" {
            depth += 1;
            continue;
        }
        if name == "END" {
            depth = depth.saturating_sub(1);
            continue;
        }
        if depth != 1 {
            continue;
        }
        match name.as_str() {
            "SUMMARY" => event.summary = unescape(line.value()),
            "DESCRIPTION" => event.description = unescape(line.value()),
            "LOCATION" => event.location = unescape(line.value()),
            "STATUS" => event.status = unescape(line.value()),
            "UID" => event.uid = unescape(line.value()),
            "DTSTART" => {
                event.start = unescape(line.value());
                event.all_day = is_date_value(line);
                event.timezone = param(line, "TZID").unwrap_or_default();
            }
            "DTEND" => event.end = unescape(line.value()),
            "DURATION" => event.duration = unescape(line.value()),
            "RRULE" => event.rrule = unescape(line.value()),
            "URL" => event.url = unescape(line.value()),
            "CREATED" => event.created = unescape(line.value()),
            "LAST-MODIFIED" => event.last_modified = unescape(line.value()),
            "SEQUENCE" => event.sequence = unescape(line.value()),
            "CATEGORIES" => {
                event.categories = line
                    .value()
                    .split(',')
                    .map(unescape)
                    .filter(|value| !value.is_empty())
                    .collect();
            }
            "ORGANIZER" => event.organizer = attendee_from_line(line),
            "ATTENDEE" => event.attendees.push(attendee_from_line(line)),
            _ => {}
        }
    }
    Ok(event)
}

fn param(line: &Contentline, name: &str) -> Option<String> {
    line.params()
        .iter()
        .filter(|param| param.name().eq_ignore_ascii_case(name))
        .flat_map(|param| param.values().iter())
        .map(|value| unescape(value.as_str()))
        .next()
}

fn is_date_value(line: &Contentline) -> bool {
    if param(line, "VALUE").is_some_and(|value| value.eq_ignore_ascii_case("DATE")) {
        return true;
    }
    let value = line.value();
    value.len() == 8 && value.bytes().all(|byte| byte.is_ascii_digit())
}

fn attendee_from_line(line: &Contentline) -> CalendarAttendee {
    let name = param(line, "CN").unwrap_or_default();
    let mut value = unescape(line.value());
    if value
        .get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("mailto:"))
    {
        value = value.get(7..).unwrap_or_default().to_string();
    }
    CalendarAttendee { name, value }
}

fn contact_from_lines(lines: &[Contentline]) -> anyhow::Result<Contact> {
    let mut contact = Contact::empty();
    let mut raw = String::new();
    for line in lines {
        raw.push_str(&line.to_string());
        raw.push_str("\r\n");
        match line.name().to_ascii_uppercase().as_str() {
            "FN" => contact.display_name = unescape(line.value()),
            "N" => {
                let parts: Vec<_> = line.value().split(';').collect();
                contact.family_name = unescape(parts.first().copied().unwrap_or(""));
                contact.given_name = unescape(parts.get(1).copied().unwrap_or(""));
            }
            "ORG" => contact.organization = unescape(line.value()),
            "TITLE" => contact.title = unescape(line.value()),
            "UID" => contact.uid = unescape(line.value()),
            "NOTE" => contact.note = unescape(line.value()),
            "BDAY" => contact.birthday = unescape(line.value()),
            "CREATED" => contact.created = unescape(line.value()),
            "LAST-MODIFIED" | "REV" => contact.last_modified = unescape(line.value()),
            "EMAIL" => contact.emails.push(labeled(line)),
            "TEL" => contact.phones.push(labeled(line)),
            "ADR" => contact.addresses.push(labeled(line)),
            "URL" => contact.urls.push(labeled(line)),
            _ => {}
        }
    }
    contact.raw_vcard = raw;
    if contact.display_name.is_empty() {
        contact.display_name = format!("{} {}", contact.given_name, contact.family_name)
            .trim()
            .into();
    }
    Ok(contact)
}

fn labeled(line: &Contentline) -> LabeledValue {
    let label = line
        .params()
        .iter()
        .filter(|param| param.name().eq_ignore_ascii_case("TYPE"))
        .flat_map(|param| param.values().iter())
        .map(|value| value.as_str().to_string())
        .collect::<Vec<_>>()
        .join(",");
    LabeledValue {
        label,
        value: unescape(line.value()),
    }
}

fn unescape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut chars = value.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            match chars.next() {
                Some('n') | Some('N') => out.push('\n'),
                Some(',') => out.push(','),
                Some(';') => out.push(';'),
                Some('\\') => out.push('\\'),
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => out.push('\\'),
            }
        } else {
            out.push(ch);
        }
    }
    out
}

fn fetch_feed(source: &str) -> anyhow::Result<Vec<u8>> {
    if source.starts_with("http://") || source.starts_with("https://") {
        let response = ureq::get(source)
            .timeout(FEED_TIMEOUT)
            .call()
            .with_context(|| format!("fetch {source}"))?;
        let mut bytes = Vec::new();
        response
            .into_reader()
            .take(MAX_FEED_BYTES + 1)
            .read_to_end(&mut bytes)
            .context("read feed response")?;
        if bytes.len() as u64 > MAX_FEED_BYTES {
            bail!("feed exceeds {MAX_FEED_BYTES} bytes");
        }
        Ok(bytes)
    } else {
        let path = expand_home(source);
        let metadata = fs::metadata(&path).with_context(|| format!("stat {}", path.display()))?;
        if metadata.len() > MAX_FEED_BYTES {
            bail!("feed exceeds {MAX_FEED_BYTES} bytes");
        }
        fs::read(&path).with_context(|| format!("read {}", path.display()))
    }
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

fn expand_home(value: &str) -> PathBuf {
    PathBuf::from(expand_home_string(value))
}

fn expand_home_path(value: &Path) -> PathBuf {
    if value == Path::new("~") || value.starts_with("~/") {
        return expand_home(&value.to_string_lossy());
    }
    value.to_path_buf()
}

fn expand_home_string(value: &str) -> String {
    if value == "~" {
        std::env::var("HOME").unwrap_or_else(|_| value.into())
    } else if let Some(rest) = value.strip_prefix("~/") {
        format!("{}/{}", std::env::var("HOME").unwrap_or_default(), rest)
    } else {
        value.into()
    }
}

/// Local endpoint identity for one shared `unibus/peer/1` session.
#[derive(Clone, Debug)]
pub struct PeerEndpoint {
    pub installation_id: String,
    pub producer_id: String,
}

/// Result of one peer-session records exchange.
#[derive(Clone, Debug)]
pub struct PeerSyncOutcome {
    pub pulled: usize,
    pub pushed: usize,
    pub local: Vector,
    pub remote: Vector,
}

/// Where a page stopped, so the next pull resumes after it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpCursor {
    hlc: u64,
    device_id: String,
    seq: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PullRequest {
    request_id: String,
    book_id: String,
    vector: Vector,
    /// Resume after this op. Absent starts from the beginning of the log.
    #[serde(default)]
    after: Option<OpCursor>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct OpsResponse {
    request_id: String,
    book_id: String,
    ops: Vec<Op>,
    vector: Vector,
    /// Resume point for the page after this one.
    #[serde(default)]
    cursor: Option<OpCursor>,
    /// Ops remain beyond this page.
    #[serde(default)]
    more: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PushRequest {
    request_id: String,
    book_id: String,
    ops: Vec<Op>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AckResponse {
    request_id: String,
    book_id: String,
    applied: usize,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SyncError {
    request_id: String,
    book_id: String,
    code: String,
    detail: String,
}

fn load_client(path: &Path) -> anyhow::Result<Arc<Client>> {
    let config: ClientConfig = serde_json::from_slice(
        &fs::read(path).with_context(|| format!("read {}", path.display()))?,
    )
    .context("parse Unibus client config")?;
    Ok(Arc::new(
        Client::connect(config).context("connect Unibus hub")?,
    ))
}

fn serve_unibus(store: &mut Store, config: &Path) -> anyhow::Result<()> {
    let client = load_client(config)?;
    eprintln!("records: serving as {}", client.config().producer_id);
    loop {
        let Some((envelope, payload)) = client
            .try_read()
            .map_err(|error| anyhow!("read Unibus frame: {error:#}"))?
        else {
            thread::sleep(Duration::from_millis(5));
            continue;
        };
        if !payload.is_empty() {
            continue;
        }
        match envelope.message.kind.as_str() {
            PULL_KIND => {
                let Ok(request) =
                    serde_json::from_value::<PullRequest>(envelope.message.body.clone().into())
                else {
                    eprintln!("records: invalid pull request");
                    continue;
                };
                match store.dump_page(
                    &request.book_id,
                    Some(&request.vector),
                    request.after.as_ref(),
                    SYNC_PAGE_BYTES,
                ) {
                    Ok((ops, cursor, more)) => {
                        let response = OpsResponse {
                            request_id: request.request_id.clone(),
                            book_id: request.book_id.clone(),
                            vector: store.vector(&request.book_id)?,
                            ops,
                            cursor,
                            more,
                        };
                        reply(&client, &envelope, OPS_KIND, &response)?;
                    }
                    Err(error) => reply_error(
                        &client,
                        &envelope,
                        &request.request_id,
                        &request.book_id,
                        "pull_failed",
                        &error.to_string(),
                    )?,
                }
            }
            PUSH_KIND => {
                let Ok(request) =
                    serde_json::from_value::<PushRequest>(envelope.message.body.clone().into())
                else {
                    eprintln!("records: invalid push request");
                    continue;
                };
                let mut applied = 0;
                let mut failure = None;
                for op in &request.ops {
                    match store.apply_op(op) {
                        Ok(()) => applied += 1,
                        Err(error) => {
                            failure = Some(error);
                            break;
                        }
                    }
                }
                if let Some(error) = failure {
                    reply_error(
                        &client,
                        &envelope,
                        &request.request_id,
                        &request.book_id,
                        "push_failed",
                        &error.to_string(),
                    )?;
                } else {
                    let response = AckResponse {
                        request_id: request.request_id,
                        book_id: request.book_id,
                        applied,
                    };
                    reply(&client, &envelope, ACK_KIND, &response)?;
                }
            }
            ERROR_KIND => {}
            _ => {}
        }
    }
}

fn reply<T: Serialize>(
    client: &Client,
    request: &Envelope,
    kind: &str,
    body: &T,
) -> anyhow::Result<()> {
    let reply = client
        .envelope(
            Some(&request.producer_id),
            Message::new(kind, serde_json::to_value(body)?),
        )
        .context("build reply")?;
    client.send(&reply, &[]).context("send reply")
}

fn reply_error(
    client: &Client,
    request: &Envelope,
    request_id: &str,
    book_id: &str,
    code: &str,
    detail: &str,
) -> anyhow::Result<()> {
    reply(
        client,
        request,
        ERROR_KIND,
        &SyncError {
            request_id: request_id.into(),
            book_id: book_id.into(),
            code: code.into(),
            detail: detail.into(),
        },
    )
}

fn sync_unibus(store: &mut Store, book: &str, config: &Path, peer: &str) -> anyhow::Result<()> {
    let client = load_client(config)?;
    let mut pulled = 0;
    let mut after: Option<OpCursor> = None;
    let mut remote = store.vector(book)?;
    for _ in 0..MAX_SYNC_PAGES {
        let request_id = Uuid::new_v4().to_string();
        let pull = PullRequest {
            request_id: request_id.clone(),
            book_id: book.into(),
            vector: store.vector(book)?,
            after: after.clone(),
        };
        send_request(&client, peer, PULL_KIND, &pull)?;
        let response: OpsResponse = wait_for(&client, OPS_KIND, &request_id)?;
        if response.book_id != book {
            bail!("peer answered for {}", response.book_id);
        }
        remote = response.vector;
        for op in &response.ops {
            store.apply_op(op)?;
            pulled += 1;
        }
        if !response.more {
            break;
        }
        match response.cursor {
            Some(cursor) => after = Some(cursor),
            None => break,
        }
    }
    let push_ops = store.dump(book, Some(&remote))?;
    let mut pushed = 0;
    for chunk in push_ops.chunks(push_chunk_len(&push_ops)) {
        let request_id = Uuid::new_v4().to_string();
        let push = PushRequest {
            request_id: request_id.clone(),
            book_id: book.into(),
            ops: chunk.to_vec(),
        };
        send_request(&client, peer, PUSH_KIND, &push)?;
        let ack: AckResponse = wait_for(&client, ACK_KIND, &request_id)?;
        if ack.book_id != book {
            bail!("peer acknowledged {}", ack.book_id);
        }
        pushed += chunk.len();
    }
    println!(
        "unibus sync {book}: pulled {pulled}, pushed {pushed} (local {} remote {})",
        vector_string(&store.vector(book)?),
        vector_string(&remote)
    );
    Ok(())
}

/// Serve `records.sync.*` frames on one already-authorized shared peer session.
///
/// This is transport-neutral: the same function can run over a Unibus TCP hub
/// adapter, an Iroh `unibus/peer/1` session, or a test session. The session
/// layer owns identity, grants, expiry, and transport choice.
pub async fn serve_peer_session(
    session: &mut dyn PeerSession,
    store: &mut Store,
    endpoint: &PeerEndpoint,
) -> anyhow::Result<()> {
    loop {
        let (envelope, payload) = session
            .receive()
            .await
            .map_err(|error| anyhow!("peer receive: {error}"))?;
        handle_peer_frame(session, store, endpoint, &envelope, &payload).await?;
    }
}

/// Handle one frame on a shared peer session. Returns whether the kind belongs
/// to the records sync protocol. A shared host router can call this alongside
/// Geode and other application handlers.
pub fn is_sync_kind(kind: &str) -> bool {
    matches!(
        kind,
        PULL_KIND | OPS_KIND | PUSH_KIND | ACK_KIND | ERROR_KIND
    )
}

pub async fn handle_peer_frame(
    session: &mut dyn PeerSession,
    store: &mut Store,
    endpoint: &PeerEndpoint,
    envelope: &Envelope,
    payload: &[u8],
) -> anyhow::Result<bool> {
    if !payload.is_empty() || !is_sync_kind(&envelope.message.kind) {
        return Ok(false);
    }
    {
        match envelope.message.kind.as_str() {
            PULL_KIND => {
                let Ok(request) =
                    serde_json::from_value::<PullRequest>(envelope.message.body.clone().into())
                else {
                    return Ok(true);
                };
                let response = match store.dump_page(
                    &request.book_id,
                    Some(&request.vector),
                    request.after.as_ref(),
                    SYNC_PAGE_BYTES,
                ) {
                    Ok((ops, cursor, more)) => OpsResponse {
                        request_id: request.request_id.clone(),
                        book_id: request.book_id.clone(),
                        vector: store.vector(&request.book_id)?,
                        ops,
                        cursor,
                        more,
                    },
                    Err(error) => {
                        reply_peer_error(
                            session,
                            endpoint,
                            &envelope,
                            &request.request_id,
                            &request.book_id,
                            "pull_failed",
                            &error.to_string(),
                        )
                        .await?;
                        return Ok(true);
                    }
                };
                reply_peer(session, endpoint, &envelope, OPS_KIND, &response).await?;
            }
            PUSH_KIND => {
                let Ok(request) =
                    serde_json::from_value::<PushRequest>(envelope.message.body.clone().into())
                else {
                    return Ok(true);
                };
                let mut applied = 0;
                let mut failure = None;
                for op in &request.ops {
                    match store.apply_op(op) {
                        Ok(()) => applied += 1,
                        Err(error) => {
                            failure = Some(error);
                            break;
                        }
                    }
                }
                if let Some(error) = failure {
                    reply_peer_error(
                        session,
                        endpoint,
                        &envelope,
                        &request.request_id,
                        &request.book_id,
                        "push_failed",
                        &error.to_string(),
                    )
                    .await?;
                } else {
                    reply_peer(
                        session,
                        endpoint,
                        &envelope,
                        ACK_KIND,
                        &AckResponse {
                            request_id: request.request_id,
                            book_id: request.book_id,
                            applied,
                        },
                    )
                    .await?;
                }
            }
            _ => {}
        }
    }
    Ok(true)
}

/// Pull then push one book over an already-authorized shared peer session.
pub async fn sync_peer_session(
    session: &mut dyn PeerSession,
    store: &mut Store,
    book: &str,
    endpoint: &PeerEndpoint,
) -> anyhow::Result<PeerSyncOutcome> {
    // Pull in pages until the peer has nothing left. A book taller than one
    // frame used to be unsyncable; now the page size decides how many round
    // trips a catch-up costs, not whether it is possible.
    let mut pulled = 0;
    let mut after: Option<OpCursor> = None;
    let mut remote = store.vector(book)?;
    for _ in 0..MAX_SYNC_PAGES {
        let request_id = Uuid::new_v4().to_string();
        let pull = PullRequest {
            request_id: request_id.clone(),
            book_id: book.into(),
            vector: store.vector(book)?,
            after: after.clone(),
        };
        send_peer(session, endpoint, PULL_KIND, &pull).await?;
        let response: OpsResponse = wait_peer(session, OPS_KIND, &request_id).await?;
        if response.book_id != book {
            bail!("peer answered for {}", response.book_id);
        }
        remote = response.vector;
        for op in &response.ops {
            store.apply_op(op)?;
            pulled += 1;
        }
        if !response.more {
            break;
        }
        match response.cursor {
            Some(cursor) => after = Some(cursor),
            // "More" with no cursor cannot advance; stop rather than spin.
            None => break,
        }
    }

    // Push the same way: a backlog larger than a frame goes in several.
    let push_ops = store.dump(book, Some(&remote))?;
    let mut pushed = 0;
    for chunk in push_ops.chunks(push_chunk_len(&push_ops)) {
        let request_id = Uuid::new_v4().to_string();
        send_peer(
            session,
            endpoint,
            PUSH_KIND,
            &PushRequest {
                request_id: request_id.clone(),
                book_id: book.into(),
                ops: chunk.to_vec(),
            },
        )
        .await?;
        let ack: AckResponse = wait_peer(session, ACK_KIND, &request_id).await?;
        if ack.book_id != book {
            bail!("peer acknowledged {}", ack.book_id);
        }
        pushed += chunk.len();
    }

    Ok(PeerSyncOutcome {
        pulled,
        pushed,
        local: store.vector(book)?,
        remote,
    })
}

/// How many ops of this set fit in one push frame.
///
/// Sized by body, because a frame's cost is the bodies plus a fixed header per
/// op, and the permit bounds bytes rather than counts.
fn push_chunk_len(ops: &[Op]) -> usize {
    let mut bytes = 0usize;
    for (index, op) in ops.iter().enumerate() {
        bytes += op.body.to_string().len() + 96;
        if bytes > SYNC_PAGE_BYTES && index > 0 {
            return index;
        }
    }
    ops.len().max(1)
}

async fn send_peer<T: Serialize>(
    session: &mut dyn PeerSession,
    endpoint: &PeerEndpoint,
    kind: &str,
    body: &T,
) -> anyhow::Result<()> {
    let envelope = Envelope::new(
        &endpoint.installation_id,
        &endpoint.producer_id,
        Some(session.peer_id()),
        "",
        Message::new(kind, serde_json::to_value(body)?),
    );
    session
        .send(&envelope, &[])
        .await
        .map_err(|error| anyhow!("peer send: {error}"))
}

async fn reply_peer<T: Serialize>(
    session: &mut dyn PeerSession,
    endpoint: &PeerEndpoint,
    request: &Envelope,
    kind: &str,
    body: &T,
) -> anyhow::Result<()> {
    let envelope = Envelope::new(
        &endpoint.installation_id,
        &endpoint.producer_id,
        Some(&request.producer_id),
        "",
        Message::new(kind, serde_json::to_value(body)?),
    );
    session
        .send(&envelope, &[])
        .await
        .map_err(|error| anyhow!("peer reply: {error}"))
}

async fn reply_peer_error(
    session: &mut dyn PeerSession,
    endpoint: &PeerEndpoint,
    request: &Envelope,
    request_id: &str,
    book_id: &str,
    code: &str,
    detail: &str,
) -> anyhow::Result<()> {
    reply_peer(
        session,
        endpoint,
        request,
        ERROR_KIND,
        &SyncError {
            request_id: request_id.into(),
            book_id: book_id.into(),
            code: code.into(),
            detail: detail.into(),
        },
    )
    .await
}

async fn wait_peer<T: for<'de> Deserialize<'de>>(
    session: &mut dyn PeerSession,
    kind: &str,
    request_id: &str,
) -> anyhow::Result<T> {
    loop {
        let (envelope, payload) = session
            .receive()
            .await
            .map_err(|error| anyhow!("peer receive: {error}"))?;
        if !payload.is_empty() {
            continue;
        }
        if envelope.message.kind == ERROR_KIND {
            let error: SyncError =
                serde_json::from_value(envelope.message.body.into()).context("parse peer error")?;
            if error.request_id == request_id {
                bail!("{}: {} ({})", error.code, error.detail, error.book_id);
            }
            continue;
        }
        if envelope.message.kind != kind {
            continue;
        }
        let body: serde_json::Value = envelope.message.body.into();
        let response_request = body
            .get("request_id")
            .and_then(|value| value.as_str())
            .unwrap_or_default();
        if response_request != request_id {
            continue;
        }
        return serde_json::from_value(body).context("decode peer response");
    }
}

fn send_request<T: Serialize>(
    client: &Client,
    peer: &str,
    kind: &str,
    body: &T,
) -> anyhow::Result<()> {
    let envelope = client
        .envelope(Some(peer), Message::new(kind, serde_json::to_value(body)?))
        .context("build Unibus request")?;
    client.send(&envelope, &[]).context("send Unibus request")
}

fn wait_for<T: for<'de> Deserialize<'de>>(
    client: &Client,
    kind: &str,
    request_id: &str,
) -> anyhow::Result<T> {
    let deadline = Instant::now() + SYNC_TIMEOUT;
    loop {
        if Instant::now() >= deadline {
            bail!("timed out waiting for {kind}");
        }
        let Some((envelope, payload)) = client
            .try_read()
            .map_err(|error| anyhow!("read Unibus frame: {error:#}"))?
        else {
            thread::sleep(Duration::from_millis(10));
            continue;
        };
        if !payload.is_empty() {
            continue;
        }
        if envelope.message.kind == ERROR_KIND {
            let error: SyncError =
                serde_json::from_value(envelope.message.body.into()).context("parse sync error")?;
            if error.request_id == request_id {
                bail!("{}: {} ({})", error.code, error.detail, error.book_id);
            }
            continue;
        }
        if envelope.message.kind != kind {
            continue;
        }
        let body: serde_json::Value = envelope.message.body.into();
        let response_request = body
            .get("request_id")
            .and_then(|value| value.as_str())
            .unwrap_or_default();
        if response_request != request_id {
            continue;
        }
        return serde_json::from_value(body).context("decode Unibus response");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gc_prunes_only_delivered_history_and_keeps_materialized_records() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("r"), &dir.path().join("device")).unwrap();
        for i in 0..5 {
            store
                .put_record(
                    "test/gc",
                    &format!("e{i}"),
                    "test.v1",
                    1,
                    serde_json::json!({"i": i}),
                )
                .unwrap();
        }
        assert_eq!(store.dump("test/gc", None).unwrap().len(), 5);
        // No sync peers: every op is delivered, so the 3 oldest are collectable.
        let report = store.gc_ops(2, false).unwrap();
        assert_eq!((report.deleted, report.undelivered), (3, 0));
        assert_eq!(store.dump("test/gc", None).unwrap().len(), 2);
        // Materialized records are untouched.
        assert_eq!(store.list("test/gc", None, 10).unwrap().len(), 5);
        // Dry run reports without deleting.
        let dry = store.gc_ops(0, true).unwrap();
        assert_eq!(dry.deleted, 2);
        assert!(dry.compaction.is_none(), "a dry run compacts nothing");
        assert_eq!(store.dump("test/gc", None).unwrap().len(), 2);
    }

    #[test]
    fn new_store_is_incremental_auto_vacuum_and_gc_reclaims_bounded_pages() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("r"), &dir.path().join("device")).unwrap();
        assert_eq!(
            pragma_i64(&store.db, "auto_vacuum").unwrap(),
            2,
            "new stores choose INCREMENTAL before the first table"
        );
        // Bulky ops so deleting history really frees pages.
        let filler = "x".repeat(4096);
        for i in 0..60 {
            store
                .put_record(
                    "test/compact",
                    &format!("e{i}"),
                    "test.v1",
                    1,
                    serde_json::json!({"i": i, "filler": filler}),
                )
                .unwrap();
        }
        let report = store.gc_ops(0, false).unwrap();
        assert_eq!(report.deleted, 60);
        let compaction = report.compaction.expect("gc finishes with compaction");
        assert_eq!(compaction.auto_vacuum, 2);
        assert!(
            compaction.freelist_before > 10,
            "deleted history freed pages: {compaction:?}"
        );
        assert!(
            compaction.pages_reclaimed > 0,
            "bounded vacuum returned pages: {compaction:?}"
        );
        assert!(
            compaction.pages_reclaimed <= DEFAULT_COMPACT_MAX_PAGES as i64,
            "reclamation stayed inside the bound: {compaction:?}"
        );
        assert!(!compaction.wal_busy, "idle store checkpoints cleanly");
        // Materialized records survive history collection.
        assert_eq!(store.list("test/compact", None, 100).unwrap().len(), 60);
    }

    #[test]
    fn compact_bound_is_respected() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("r"), &dir.path().join("device")).unwrap();
        let filler = "y".repeat(4096);
        for i in 0..40 {
            store
                .put_record(
                    "test/bound",
                    &format!("e{i}"),
                    "test.v1",
                    1,
                    serde_json::json!({"filler": filler}),
                )
                .unwrap();
        }
        // Delete history without the gc compaction finish, then reclaim a
        // single page at a time.
        store.db.execute("DELETE FROM ops", []).unwrap();
        let before = pragma_i64(&store.db, "freelist_count").unwrap();
        assert!(before > 5, "freelist to reclaim: {before}");
        let report = store.compact(1).unwrap();
        assert!(
            report.pages_reclaimed <= 1,
            "one bounded step reclaims at most one page: {report:?}"
        );
        assert!(report.freelist_after >= before - 1);
    }

    #[test]
    fn legacy_store_is_not_converted_on_open() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("r");
        fs::create_dir_all(&root).unwrap();
        {
            // A pre-compaction database: tables exist, auto_vacuum is NONE.
            let db = Connection::open(root.join("records.sqlite3")).unwrap();
            db.execute_batch(
                "PRAGMA journal_mode=WAL;
                 CREATE TABLE legacy_note(body TEXT);
                 INSERT INTO legacy_note VALUES ('kept');",
            )
            .unwrap();
            assert_eq!(pragma_i64(&db, "auto_vacuum").unwrap(), 0);
        }
        let mut store = Store::open(&root, &dir.path().join("device")).unwrap();
        assert_eq!(
            pragma_i64(&store.db, "auto_vacuum").unwrap(),
            0,
            "opening a legacy store never rewrites it"
        );
        store
            .put_record("test/legacy", "e0", "test.v1", 1, serde_json::json!({}))
            .unwrap();
        let report = store.gc_ops(0, false).unwrap();
        let compaction = report.compaction.unwrap();
        assert_eq!(compaction.auto_vacuum, 0, "report names the legacy mode");
        assert_eq!(compaction.pages_reclaimed, 0);
        assert!(
            !compaction.wal_busy,
            "WAL still checkpoints on legacy files"
        );
    }

    #[test]
    fn auto_compaction_on_open_protects_keep_window_and_outbox() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("r");
        let device = dir.path().join("device");
        let disabled = CompactionConfig {
            enabled: false,
            ..CompactionConfig::default()
        };
        {
            let mut store = Store::open_with_compaction(&root, &device, disabled).unwrap();
            store
                .set_sync_peers("test/auto", &["peer-a".to_string()])
                .unwrap();
            for i in 0..10 {
                store
                    .put_record(
                        "test/auto",
                        &format!("e{i}"),
                        "test.v1",
                        1,
                        serde_json::json!({"i": i}),
                    )
                    .unwrap();
            }
            // Deliver everything except the oldest op.
            let pending = store
                .pending_outbox("test/auto", "peer-a", u64::MAX, 100)
                .unwrap();
            assert_eq!(pending.len(), 10);
            store
                .ack_outbox("test/auto", "peer-a", &pending[1..])
                .unwrap();
            assert_eq!(store.dump("test/auto", None).unwrap().len(), 10);
        }
        let config = CompactionConfig {
            enabled: true,
            keep_ops: 2,
            threshold_ops: 2,
            ..CompactionConfig::default()
        };
        let store = Store::open_with_compaction(&root, &device, config).unwrap();
        let remaining = store.dump("test/auto", None).unwrap();
        // Newest two (keep window) plus the undelivered oldest (outbox).
        assert_eq!(remaining.len(), 3, "auto-compaction on open pruned history");
        assert_eq!(store.outbox_len("test/auto", "peer-a").unwrap(), 1);
        assert_eq!(
            store
                .pending_outbox("test/auto", "peer-a", u64::MAX, 10)
                .unwrap()
                .len(),
            1,
            "the undelivered op is still deliverable"
        );
        assert_eq!(store.list("test/auto", None, 20).unwrap().len(), 10);
    }

    #[test]
    fn auto_compaction_on_append_keeps_history_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let config = CompactionConfig {
            enabled: true,
            keep_ops: 2,
            threshold_ops: 2,
            check_every_appends: 4,
            ..CompactionConfig::default()
        };
        let mut store =
            Store::open_with_compaction(&dir.path().join("r"), &dir.path().join("device"), config)
                .unwrap();
        for i in 0..12 {
            store
                .put_record(
                    "test/append-auto",
                    &format!("e{i}"),
                    "test.v1",
                    1,
                    serde_json::json!({"i": i}),
                )
                .unwrap();
        }
        let remaining = store.dump("test/append-auto", None).unwrap().len();
        assert!(
            remaining <= 4,
            "append-triggered compaction bounded history, kept {remaining}"
        );
        assert_eq!(store.list("test/append-auto", None, 20).unwrap().len(), 12);
    }

    const CARD: &str = "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:test-1\r\nFN:Sync Probe\r\nN:Probe;Sync;;;\r\nEMAIL;TYPE=WORK:sync-probe@example.invalid\r\nCREATED:20260102T030405Z\r\nREV:20260203T040506Z\r\nEND:VCARD\r\n";

    #[test]
    fn concurrent_opens_do_not_fail() {
        // Short-lived processes are the normal shape for a CLI: a dozen `mb`
        // invocations at once all open this store, and on a fresh store they all
        // try to create the schema, switch the journal mode and mint the device
        // id at the same time. Opening used to fail for most of them, and the
        // ones that survived could disagree about the device id.
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("store");
        let device = dir.path().join("device");
        let handles: Vec<_> = (0..12)
            .map(|_| {
                let root = root.clone();
                let device = device.clone();
                std::thread::spawn(move || Store::open(&root, &device))
            })
            .collect();
        let mut opened = Vec::new();
        let mut failures = Vec::new();
        for handle in handles {
            match handle.join().expect("open thread") {
                Ok(store) => opened.push(store.device_id),
                Err(error) => failures.push(error.to_string()),
            }
        }
        assert!(
            failures.is_empty(),
            "{} of 12 opens failed: {failures:?}",
            failures.len()
        );
        opened.sort();
        opened.dedup();
        assert_eq!(opened.len(), 1, "one store, one device id: {opened:?}");
    }

    #[test]
    fn a_book_larger_than_one_page_still_transfers_completely() {
        // The unit of a catch-up is a page, not a frame. Walk the same paging
        // loop the sync path uses, with a deliberately tiny budget, and check
        // the receiver ends up with every op exactly once and the vectors agree.
        let dir = tempfile::tempdir().unwrap();
        let mut source =
            Store::open(&dir.path().join("source"), &dir.path().join("dev-src")).unwrap();
        let book = "personal/test/book";
        let written = 40;
        for n in 0..written {
            source
                .put_record(
                    book,
                    &format!("item-{n}"),
                    "test.item@1",
                    1,
                    serde_json::json!({ "n": n, "padding": "x".repeat(200) }),
                )
                .unwrap();
        }
        let mut peer = Store::open(&dir.path().join("peer"), &dir.path().join("dev-peer")).unwrap();

        // Same order and same skip rule the responder uses, one page at a time.
        let mut after: Option<OpCursor> = None;
        let mut pages = 0;
        loop {
            let (ops, cursor, more) = source
                .dump_page(book, Some(&peer.vector(book).unwrap()), after.as_ref(), 700)
                .unwrap();
            for op in &ops {
                peer.apply_op(op).unwrap();
            }
            pages += 1;
            if !more {
                break;
            }
            after = cursor;
            assert!(pages < 1_000, "paging did not terminate");
        }

        assert!(pages > 1, "the budget should have forced several pages");
        assert_eq!(peer.dump(book, None).unwrap().len(), written);
        assert_eq!(
            source.vector(book).unwrap().devices,
            peer.vector(book).unwrap().devices,
            "vectors converge when the whole log has arrived"
        );
    }

    #[test]
    fn a_resumed_page_never_skips_an_op_it_did_not_send() {
        // Paging resumes from the last op sent, not from the receiver's
        // vector: the vector is one high-water mark per device, so a gap below
        // it would be silently skipped.
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("a"), &dir.path().join("dev-a")).unwrap();
        let book = "personal/test/book";
        for n in 0..10 {
            store
                .put_record(
                    book,
                    &format!("item-{n}"),
                    "test.item@1",
                    1,
                    serde_json::json!({ "n": n, "padding": "x".repeat(200) }),
                )
                .unwrap();
        }
        let all = store.dump(book, None).unwrap();
        let (first, cursor, more) = store.dump_page(book, None, None, 700).unwrap();
        assert!(more, "the budget should not have covered the whole log");
        let mut seen: Vec<String> = first.iter().map(|op| op.op_id.clone()).collect();
        let mut after = cursor;
        loop {
            let (page, cursor, more) = store.dump_page(book, None, after.as_ref(), 700).unwrap();
            seen.extend(page.iter().map(|op| op.op_id.clone()));
            if !more {
                break;
            }
            after = cursor;
        }
        assert_eq!(seen.len(), all.len(), "no op is sent twice or skipped");
        seen.sort();
        seen.dedup();
        assert_eq!(seen.len(), all.len());
    }

    #[test]
    fn an_empty_device_id_file_is_repaired() {
        // The old create exposed the file name before its contents, so a reader
        // could see a device id file that existed and was empty. That cannot be
        // a real id: it is a leftover, and the store has to take it back rather
        // than refuse to open forever.
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("store");
        let device = dir.path().join("device");
        fs::write(&device, "").unwrap();
        let store = Store::open(&root, &device).unwrap();
        assert!(!store.device_id.is_empty());
        assert_eq!(
            fs::read_to_string(&device).unwrap().trim(),
            store.device_id,
            "the file must end up holding the id the store is using"
        );
    }

    #[test]
    fn applying_the_same_op_twice_is_a_no_op() {
        // The protocol promises "op_id makes re-delivery idempotent", and two
        // appliers that both decide an op is new rely on it. Before this, the
        // second insert failed on UNIQUE(book_id, device_id, seq): a harmless
        // re-delivery reported as corruption.
        let dir = tempfile::tempdir().unwrap();
        let mut source = Store::open(&dir.path().join("a"), &dir.path().join("dev-a")).unwrap();
        let op = source
            .put_record(
                "personal/test/book",
                "item-1",
                "test.item@1",
                1,
                serde_json::json!({"n": 1}),
            )
            .unwrap();
        let mut peer = Store::open(&dir.path().join("b"), &dir.path().join("dev-b")).unwrap();
        peer.apply_op(&op).unwrap();
        peer.apply_op(&op).unwrap();
        peer.apply_op(&op).unwrap();
        assert_eq!(peer.dump("personal/test/book", None).unwrap().len(), 1);
    }

    #[test]
    fn concurrent_appliers_do_not_fail() {
        // Two hosts syncing one book at once both decide an op is new. One wins;
        // the other must write nothing and report success.
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("target");
        let device = dir.path().join("dev-target");
        let mut source =
            Store::open(&dir.path().join("source"), &dir.path().join("dev-src")).unwrap();
        let ops: Vec<Op> = (0..40)
            .map(|n| {
                source
                    .put_record(
                        "personal/test/book",
                        &format!("item-{n}"),
                        "test.item@1",
                        1,
                        serde_json::json!({"n": n}),
                    )
                    .unwrap()
            })
            .collect();
        Store::open(&root, &device).unwrap();
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let root = root.clone();
                let device = device.clone();
                let ops = ops.clone();
                std::thread::spawn(move || -> anyhow::Result<()> {
                    let mut store = Store::open(&root, &device)?;
                    for op in &ops {
                        store.apply_op(op)?;
                    }
                    Ok(())
                })
            })
            .collect();
        for handle in handles {
            handle.join().expect("applier thread").expect("apply_op");
        }
        let store = Store::open(&root, &device).unwrap();
        assert_eq!(store.dump("personal/test/book", None).unwrap().len(), 40);
    }

    #[test]
    fn concurrent_writers_get_distinct_sequences() {
        // `MAX(seq)+1` read outside the write transaction hands two writers the
        // same number, and the loser's write can never be applied by a peer.
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("book");
        let device = dir.path().join("dev-w");
        Store::open(&root, &device).unwrap();
        let handles: Vec<_> = (0..4)
            .map(|writer| {
                let root = root.clone();
                let device = device.clone();
                std::thread::spawn(move || {
                    let mut store = Store::open(&root, &device).unwrap();
                    for n in 0..10 {
                        store
                            .put_record(
                                "personal/test/book",
                                &format!("w{writer}-{n}"),
                                "test.item@1",
                                1,
                                serde_json::json!({"n": n}),
                            )
                            .unwrap();
                    }
                })
            })
            .collect();
        for handle in handles {
            handle.join().expect("writer thread");
        }
        let ops = Store::open(&root, &device)
            .unwrap()
            .dump("personal/test/book", None)
            .unwrap();
        assert_eq!(ops.len(), 40);
        let mut seqs: Vec<u64> = ops.iter().map(|op| op.seq).collect();
        seqs.sort_unstable();
        seqs.dedup();
        assert_eq!(seqs.len(), 40, "every write must get its own sequence");
    }

    #[test]
    fn a_sequence_collision_names_both_ops() {
        // A store where one device claimed a number twice is corrupt, and
        // silently dropping the second op would hide it.
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("a"), &dir.path().join("dev-a")).unwrap();
        let first = store
            .put_record(
                "personal/test/book",
                "item-1",
                "test.item@1",
                1,
                serde_json::json!({"n": 1}),
            )
            .unwrap();
        let mut clash = first.clone();
        clash.body = serde_json::json!({"n": 2});
        clash.op_id = op_id(&clash).unwrap();
        let error = store.apply_op(&clash).unwrap_err().to_string();
        assert!(error.contains(&first.op_id), "{error}");
        assert!(error.contains("one number"), "{error}");
    }

    #[test]
    fn imports_exports_and_round_trips_ops() {
        let dir = tempfile::tempdir().unwrap();
        let card = dir.path().join("card.vcf");
        fs::write(&card, CARD).unwrap();
        let mut source = Store::open(&dir.path().join("a"), &dir.path().join("device-a")).unwrap();
        assert_eq!(source.import_vcf("test/contacts", &card).unwrap(), 1);
        let records = source.list("test/contacts", None, 10).unwrap();
        assert_eq!(records.len(), 1);
        let contact: Contact = serde_json::from_value(records[0].fields.clone()).unwrap();
        assert_eq!(contact.display_name, "Sync Probe");
        assert_eq!(contact.emails[0].value, "sync-probe@example.invalid");
        assert_eq!(contact.created, "20260102T030405Z");
        assert_eq!(contact.last_modified, "20260203T040506Z");

        let ops = source.dump("test/contacts", None).unwrap();
        assert_eq!(ops.len(), 1);

        let mut target = Store::open(&dir.path().join("b"), &dir.path().join("device-b")).unwrap();
        target.apply_op(&ops[0]).unwrap();
        assert_eq!(target.list("test/contacts", None, 10).unwrap().len(), 1);
        assert_eq!(target.vector("test/contacts").unwrap().devices.len(), 1);

        let out = dir.path().join("out.vcf");
        assert_eq!(target.export_vcf("test/contacts", &out).unwrap(), 1);
        assert!(fs::read_to_string(out).unwrap().contains("FN:Sync Probe"));
    }

    #[test]
    fn imports_and_exports_ical_events() {
        let dir = tempfile::tempdir().unwrap();
        let ics = dir.path().join("calendar.ics");
        fs::write(
            &ics,
            "BEGIN:VCALENDAR\r\n\
             VERSION:2.0\r\n\
             PRODID:-//Probe//EN\r\n\
             BEGIN:VTIMEZONE\r\n\
             TZID:America/Los_Angeles\r\n\
             BEGIN:STANDARD\r\n\
             DTSTART:19701101T020000\r\n\
             TZOFFSETFROM:-0700\r\n\
             TZOFFSETTO:-0800\r\n\
             END:STANDARD\r\n\
             END:VTIMEZONE\r\n\
             BEGIN:VEVENT\r\n\
             UID:event-1\r\n\
             SUMMARY:Design review\r\n\
             DESCRIPTION:Line one\\nLine two\r\n\
             LOCATION:Studio\r\n\
             DTSTART;TZID=America/Los_Angeles:20261105T100000\r\n\
             DTEND;TZID=America/Los_Angeles:20261105T110000\r\n\
             ORGANIZER;CN=Avery:mailto:avery@example.invalid\r\n\
             ATTENDEE;CN=Ada:mailto:ada@example.invalid\r\n\
             RRULE:FREQ=WEEKLY;COUNT=3\r\n\
             CATEGORIES:Work,Design\r\n\
             BEGIN:VALARM\r\n\
             ACTION:DISPLAY\r\n\
             TRIGGER:-PT15M\r\n\
             DESCRIPTION:Reminder\r\n\
             END:VALARM\r\n\
             END:VEVENT\r\n\
             BEGIN:VEVENT\r\n\
             UID:event-2\r\n\
             SUMMARY:Holiday\r\n\
             DTSTART;VALUE=DATE:20261225\r\n\
             END:VEVENT\r\n\
             END:VCALENDAR\r\n",
        )
        .unwrap();

        let mut store = Store::open(&dir.path().join("store"), &dir.path().join("device")).unwrap();
        assert_eq!(store.import_ics("test/calendar", &ics).unwrap(), 2);
        let records = store
            .list_schema("test/calendar", CALENDAR_SCHEMA, 10)
            .unwrap();
        assert_eq!(records.len(), 2);
        let first: CalendarEvent = serde_json::from_value(records[0].fields.clone()).unwrap();
        assert_eq!(first.summary, "Design review");
        assert_eq!(first.location, "Studio");
        assert_eq!(first.start, "20261105T100000");
        assert_eq!(first.timezone, "America/Los_Angeles");
        assert_eq!(first.organizer.value, "avery@example.invalid");
        assert_eq!(first.attendees[0].name, "Ada");
        assert_eq!(first.rrule, "FREQ=WEEKLY;COUNT=3");
        assert_eq!(first.categories, ["Work", "Design"]);
        assert!(first.raw_ics.contains("BEGIN:VALARM"));
        assert_eq!(first.raw_timezones.len(), 1);
        assert!(first.description.contains("Line one\nLine two"));

        let second: CalendarEvent = serde_json::from_value(records[1].fields.clone()).unwrap();
        assert!(second.all_day);
        assert_eq!(second.start, "20261225");

        let out = dir.path().join("out.ics");
        assert_eq!(store.export_ics("test/calendar", &out).unwrap(), 2);
        let exported = fs::read_to_string(out).unwrap();
        assert!(exported.starts_with("BEGIN:VCALENDAR"));
        assert!(exported.contains("BEGIN:VTIMEZONE"));
        assert!(exported.contains("SUMMARY:Design review"));
        assert!(exported.contains("SUMMARY:Holiday"));
    }

    #[test]
    fn imports_rss_items_as_records() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path(), &dir.path().join("device")).unwrap();
        let rss = br#"<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>Example Feed</title>
    <link>https://example.invalid/</link>
    <description>Example</description>
    <item>
      <title>First post</title>
      <link>https://example.invalid/first</link>
      <guid>post-1</guid>
      <pubDate>Tue, 05 Nov 2026 10:00:00 GMT</pubDate>
      <description>Hello from RSS</description>
    </item>
  </channel>
</rss>"#;
        assert_eq!(
            store
                .import_feed_bytes("test/feeds", "https://example.invalid/feed.xml", rss, 10)
                .unwrap(),
            1
        );
        let records = store
            .list_schema("test/feeds", FEED_ITEM_SCHEMA, 10)
            .unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].fields["title"], "First post");
        assert_eq!(records[0].fields["link"], "https://example.invalid/first");
        assert_eq!(records[0].fields["summary"], "Hello from RSS");
        assert_eq!(records[0].fields["feed_title"], "Example Feed");
    }

    #[test]
    fn remote_entries_merge_by_revision_and_origin() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path(), &dir.path().join("device")).unwrap();
        let book = "test/records";
        let fields = serde_json::json!({"value": "first"});
        assert!(
            store
                .apply_entry(
                    book,
                    RecordEntry {
                        entity_id: "one",
                        schema_id: "test/record",
                        schema_version: 1,
                        fields: fields.clone(),
                        deleted: false,
                        revision: 100,
                        origin: "a",
                    },
                )
                .unwrap()
        );
        assert!(
            !store
                .apply_entry(
                    book,
                    RecordEntry {
                        entity_id: "one",
                        schema_id: "test/record",
                        schema_version: 1,
                        fields: fields.clone(),
                        deleted: false,
                        revision: 100,
                        origin: "0",
                    },
                )
                .unwrap(),
            "same revision from a lower origin must not win"
        );
        assert!(
            !store
                .apply_entry(
                    book,
                    RecordEntry {
                        entity_id: "one",
                        schema_id: "test/record",
                        schema_version: 1,
                        fields: fields.clone(),
                        deleted: false,
                        revision: 100,
                        origin: "a",
                    },
                )
                .unwrap(),
            "re-delivery must be idempotent"
        );
        let record = store.get(book, "one").unwrap();
        assert_eq!(record.updated_hlc, 100);
        assert_eq!(record.origin, "a");

        assert!(
            store
                .apply_entry(
                    book,
                    RecordEntry {
                        entity_id: "one",
                        schema_id: "test/record",
                        schema_version: 1,
                        fields: serde_json::json!({"value": "second"}),
                        deleted: false,
                        revision: 101,
                        origin: "c",
                    },
                )
                .unwrap()
        );
        let changes = store.scan_changes(book, None, 10).unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].fields["value"], "second");
        assert_eq!(changes[0].origin, "c");

        assert!(
            store
                .apply_entry(
                    book,
                    RecordEntry {
                        entity_id: "one",
                        schema_id: "test/record",
                        schema_version: 1,
                        fields: serde_json::json!({}),
                        deleted: true,
                        revision: 102,
                        origin: "a",
                    },
                )
                .unwrap()
        );
        let changes = store.scan_changes(book, None, 10).unwrap();
        assert!(changes[0].deleted);
        let cursor = format!("{}:{}", changes[0].updated_hlc, changes[0].entity_id);
        assert!(
            store
                .scan_changes(book, Some(&cursor), 10)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn re_appending_the_same_fact_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path(), &dir.path().join("device")).unwrap();
        let book = "test/agents";
        let body = event("hello");

        let first = store
            .append(book, "msg:1", "record.put", body.clone())
            .unwrap();
        let repeat = store
            .append(book, "msg:1", "record.put", body.clone())
            .unwrap();
        assert_eq!(
            repeat.op_id, first.op_id,
            "the repeat returns the op that already says it"
        );
        assert_eq!(store.dump(book, None).unwrap().len(), 1, "no second op");

        // A growth is a real change, so it lands as its own op and wins the
        // materialized record.
        let grown = store
            .append(book, "msg:1", "record.put", event("hello there"))
            .unwrap();
        assert_eq!(grown.seq, first.seq + 1);
        let ops = store.dump(book, None).unwrap();
        assert_eq!(ops.len(), 2);
        assert_eq!(ops[1].body["fields"]["text"], "hello there");
        assert_eq!(
            store.get(book, "msg:1").unwrap().fields["text"],
            "hello there"
        );
    }

    #[test]
    fn appending_a_stream_keeps_the_producers_order() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path(), &dir.path().join("device")).unwrap();
        let ops = append_lines(
            &mut store,
            "test/agents",
            r#"
{"entity_id":"msg:1","kind":"record.put","body":{"schema_id":"test/event","schema_version":1,"fields":{"after":null,"text":"first"}}}
{"entity_id":"msg:2","kind":"record.put","body":{"schema_id":"test/event","schema_version":1,"fields":{"after":"msg:1","text":"second"}}}

{"entity_id":"msg:1","kind":"record.put","body":{"schema_id":"test/event","schema_version":1,"fields":{"after":null,"text":"first"}}}
"#,
        );
        assert_eq!(
            ops, 3,
            "every line is read; the repeated one writes nothing"
        );
        let dumped = store.dump("test/agents", None).unwrap();
        assert_eq!(dumped.len(), 2);
        assert_eq!(dumped[0].entity_id, "msg:1");
        assert_eq!(dumped[1].entity_id, "msg:2");
        assert_eq!(dumped[1].body["fields"]["after"], "msg:1");
    }

    fn event(text: &str) -> serde_json::Value {
        serde_json::json!({
            "schema_id": "test/event",
            "schema_version": 1,
            "fields": {"text": text},
        })
    }

    fn append_lines(store: &mut Store, book: &str, input: &str) -> usize {
        let mut count = 0;
        for line in input.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let entry: AppendEntry = serde_json::from_str(line).unwrap();
            store
                .append(book, &entry.entity_id, &entry.kind, entry.body)
                .unwrap();
            count += 1;
        }
        count
    }

    #[test]
    fn the_store_names_the_books_it_holds() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path(), &dir.path().join("device")).unwrap();
        store
            .append("test/agents/a", "evt:1", "record.put", event("hi"))
            .unwrap();
        store
            .append("test/agents/b", "evt:1", "record.put", event("hi"))
            .unwrap();
        store
            .append("test/contacts", "ada", "record.put", event("hi"))
            .unwrap();

        assert_eq!(
            store.books().unwrap(),
            ["test/agents/a", "test/agents/b", "test/contacts"],
            "every book, sorted, from the log itself"
        );
        assert_eq!(
            store
                .books()
                .unwrap()
                .into_iter()
                .filter(|book| book.starts_with("test/agents/"))
                .count(),
            2
        );
    }

    #[test]
    fn searches_books_by_body_substring() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path(), &dir.path().join("device")).unwrap();
        store
            .put_record(
                "test/contacts",
                "ada",
                "fungos.contacts/contact",
                1,
                serde_json::json!({"display_name": "Ada Lovelace", "emails": [{"value": "ada@example.invalid"}]}),
            )
            .unwrap();
        store
            .put_record(
                "test/contacts",
                "grace",
                "fungos.contacts/contact",
                1,
                serde_json::json!({"display_name": "Grace Hopper", "emails": [{"value": "grace@example.invalid"}]}),
            )
            .unwrap();
        let hits = store.search_book("test/contacts", "lovelace", 10).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].entity_id, "ada");
        assert!(
            store
                .search_book("test/contacts", "100%", 10)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store
                .search_books(&["test/contacts"], "example.invalid", 10)
                .unwrap()
                .len(),
            2
        );
    }

    #[tokio::test]
    async fn shared_peer_session_syncs_records() {
        use tokio::sync::mpsc;
        use unibus::PeerFuture;

        struct TestSession {
            peer: String,
            outgoing: mpsc::UnboundedSender<(Envelope, Vec<u8>)>,
            incoming: mpsc::UnboundedReceiver<(Envelope, Vec<u8>)>,
        }

        impl PeerSession for TestSession {
            fn peer_id(&self) -> &str {
                &self.peer
            }

            fn send<'a>(
                &'a mut self,
                envelope: &'a Envelope,
                payload: &'a [u8],
            ) -> PeerFuture<'a, ()> {
                Box::pin(async move {
                    self.outgoing
                        .send((envelope.clone(), payload.to_vec()))
                        .map_err(|error| unibus::PeerError(error.to_string()))
                })
            }

            fn receive(&mut self) -> PeerFuture<'_, (Envelope, Vec<u8>)> {
                Box::pin(async move {
                    self.incoming
                        .recv()
                        .await
                        .ok_or_else(|| unibus::PeerError("closed".into()))
                })
            }
        }

        fn pair(left: &str, right: &str) -> (TestSession, TestSession) {
            let (left_tx, left_rx) = mpsc::unbounded_channel();
            let (right_tx, right_rx) = mpsc::unbounded_channel();
            (
                TestSession {
                    peer: right.into(),
                    outgoing: right_tx,
                    incoming: left_rx,
                },
                TestSession {
                    peer: left.into(),
                    outgoing: left_tx,
                    incoming: right_rx,
                },
            )
        }

        let dir = tempfile::tempdir().unwrap();
        let mut server = Store::open(
            &dir.path().join("studio"),
            &dir.path().join("studio-device"),
        )
        .unwrap();
        let mut client =
            Store::open(&dir.path().join("neo"), &dir.path().join("neo-device")).unwrap();
        server
            .put_record(
                "test/contacts",
                "ada",
                "fungos.contacts/contact",
                1,
                serde_json::json!({"display_name": "Ada Lovelace"}),
            )
            .unwrap();

        let (mut client_session, mut server_session) = pair("records.macbook", "records.studio");
        let server_endpoint = PeerEndpoint {
            installation_id: "home".into(),
            producer_id: "records.studio".into(),
        };
        let client_endpoint = PeerEndpoint {
            installation_id: "home".into(),
            producer_id: "records.macbook".into(),
        };
        let server_task = tokio::spawn(async move {
            let _ = serve_peer_session(&mut server_session, &mut server, &server_endpoint).await;
        });
        let outcome = sync_peer_session(
            &mut client_session,
            &mut client,
            "test/contacts",
            &client_endpoint,
        )
        .await
        .unwrap();
        assert_eq!(outcome.pulled, 1);
        assert_eq!(outcome.pushed, 0);
        assert_eq!(client.list("test/contacts", None, 10).unwrap().len(), 1);
        server_task.abort();
    }

    #[test]
    fn outbox_is_durable_per_peer_and_does_not_echo_remote_ops() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path(), &dir.path().join("device")).unwrap();
        store
            .set_sync_peers("test/contacts", &["peer-a".into(), "peer-b".into()])
            .unwrap();
        let local = store
            .put_record(
                "test/contacts",
                "ada",
                "fungos.contacts/contact",
                1,
                serde_json::json!({"display_name": "Ada Lovelace"}),
            )
            .unwrap();
        for peer in ["peer-a", "peer-b"] {
            let pending = store
                .pending_outbox("test/contacts", peer, u64::MAX, 10)
                .unwrap();
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].op_id, local.op_id);
        }

        let mut remote = Op {
            op_id: String::new(),
            book_id: "test/contacts".into(),
            device_id: "remote-device".into(),
            seq: 1,
            hlc: local.hlc + 1,
            kind: "record.put".into(),
            entity_id: "grace".into(),
            body: serde_json::json!({
                "schema_id": "fungos.contacts/contact",
                "schema_version": 1,
                "fields": {"display_name": "Grace Hopper"}
            }),
        };
        remote.op_id = op_id(&remote).unwrap();
        store.apply_op(&remote).unwrap();
        assert_eq!(
            store
                .pending_outbox("test/contacts", "peer-a", u64::MAX, 10)
                .unwrap()
                .len(),
            1
        );

        store
            .defer_outbox("test/contacts", "peer-a", &[local.clone()], 100)
            .unwrap();
        assert!(
            store
                .pending_outbox("test/contacts", "peer-a", 99, 10)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store
                .pending_outbox("test/contacts", "peer-a", 100, 10)
                .unwrap()
                .len(),
            1
        );
        store
            .ack_outbox("test/contacts", "peer-a", &[local])
            .unwrap();
        assert_eq!(store.outbox_len("test/contacts", "peer-a").unwrap(), 0);
        assert_eq!(store.outbox_len("test/contacts", "peer-b").unwrap(), 1);
        store
            .ack_outbox(
                "test/contacts",
                "peer-b",
                &store
                    .pending_outbox("test/contacts", "peer-b", u64::MAX, 10)
                    .unwrap(),
            )
            .unwrap();
    }

    #[test]
    fn op_ids_are_deterministic() {
        let op = Op {
            op_id: String::new(),
            book_id: "test/contacts".into(),
            device_id: "device-a".into(),
            seq: 1,
            hlc: 42,
            kind: "contact.put".into(),
            entity_id: "test-1".into(),
            body: serde_json::json!({"display_name":"Sync Probe","emails":[]}),
        };
        assert_eq!(op_id(&op).unwrap(), op_id(&op).unwrap());
    }

    #[test]
    fn scan_records_prefix_pages_only_the_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("store"), &dir.path().join("device")).unwrap();
        for id in [
            "theseus:director-events:e1",
            "theseus:director-events:e2",
            "theseus:director-lanes:a",
            "theseus:director-lanes:b",
            "theseus:director-lanes:c",
            "theseus:events:x",
        ] {
            store
                .put_record("soil", id, "test.v1", 1, serde_json::json!({"id": id}))
                .unwrap();
        }
        let page = store
            .scan_records_prefix("soil", "theseus:director-lanes:", None, 2)
            .unwrap();
        let ids: Vec<_> = page.iter().map(|r| r.entity_id.as_str()).collect();
        assert_eq!(
            ids,
            ["theseus:director-lanes:a", "theseus:director-lanes:b"]
        );
        let page2 = store
            .scan_records_prefix(
                "soil",
                "theseus:director-lanes:",
                Some("theseus:director-lanes:b"),
                2,
            )
            .unwrap();
        let ids2: Vec<_> = page2.iter().map(|r| r.entity_id.as_str()).collect();
        assert_eq!(ids2, ["theseus:director-lanes:c"]);
        assert_eq!(prefix_upper_bound("a:b:"), "a:b;");
    }
}
