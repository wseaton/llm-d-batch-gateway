//! The Vector recording of the stack's metrics endpoints.
//!
//! Vector scrapes every endpoint once per interval and appends each scrape to
//! `<recordings>/metrics/<side>/<target>.ndjson`, where the side is `left`,
//! `right` or `shared` (recorded, never compared). The runner posts scenario markers
//! to Vector, which appends them to `<recordings>/markers.ndjson` with its own
//! timestamp, so samples and markers share one clock. A run reads only what
//! was appended after it started and copies that slice into its run
//! directory.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::clock::Nanos;
use crate::metrics::{Families, Sample, SampleValue, Window};
use crate::runner::Side;

/// Metrics files directory under the recordings directory.
const METRICS_DIR: &str = "metrics";
/// Markers file under the recordings directory.
const MARKERS_FILE: &str = "markers.ndjson";
/// Delay between reads while waiting for Vector.
const POLL: Duration = Duration::from_millis(200);

/// Errors raised while reading or extending the recording.
#[derive(Debug, thiserror::Error)]
pub enum RecordingError {
    /// The recordings directory does not exist.
    #[error(
        "no metrics recording at {0}: start the stack with stack.sh (it runs Vector), or pass --no-metrics"
    )]
    Missing(String),
    /// A file could not be read or written.
    #[error("{action} {path}: {source}")]
    Io {
        /// What was being done.
        action: &'static str,
        /// The file.
        path: String,
        /// Underlying error.
        source: std::io::Error,
    },
    /// Vector did not accept a marker.
    #[error("post marker to {url}: {source}")]
    Marker {
        /// Marker endpoint.
        url: String,
        /// Underlying error.
        source: reqwest::Error,
    },
    /// No endpoint of a side was recorded.
    #[error(
        "Vector recorded no {} metrics endpoint under {dir}; check its scrape targets or pass --no-metrics",
        side.as_str()
    )]
    NoTargets {
        /// The side without endpoints.
        side: Side,
        /// The recordings directory.
        dir: String,
    },
    /// Vector did not record something in time.
    #[error("timed out after {secs}s waiting for {what}")]
    Timeout {
        /// What was awaited.
        what: String,
        /// The wait.
        secs: u64,
    },
}

/// Where the recording is and how long to wait for it.
#[derive(Debug, Clone)]
pub struct RecordingSettings {
    /// Directory Vector writes to.
    pub dir: PathBuf,
    /// URL Vector accepts markers on.
    pub marker_url: String,
    /// Time after a scenario ends before its end sample may be taken.
    pub settle: Duration,
    /// Longest wait for a marker or scrape to be recorded.
    pub timeout: Duration,
}

/// Directory of the targets of each side, and of the shared services.
const SIDE_DIRS: [&str; 3] = ["left", "right", "shared"];

/// One Vector metric event.
#[derive(Debug, Deserialize)]
struct Event {
    name: String,
    #[serde(default)]
    namespace: Option<String>,
    #[serde(default)]
    tags: BTreeMap<String, String>,
    timestamp: String,
    #[serde(default)]
    counter: Option<Scalar>,
    #[serde(default)]
    gauge: Option<Scalar>,
    #[serde(default)]
    aggregated_histogram: Option<Histogram>,
    #[serde(default)]
    aggregated_summary: Option<Summary>,
}

#[derive(Debug, Deserialize)]
struct Scalar {
    value: f64,
}

#[derive(Debug, Deserialize)]
struct Histogram {
    buckets: Vec<Bucket>,
    count: f64,
    sum: f64,
}

#[derive(Debug, Deserialize)]
struct Bucket {
    upper_limit: f64,
}

#[derive(Debug, Deserialize)]
struct Summary {
    count: f64,
    sum: f64,
}

/// Tags Vector or the stack adds, which are not labels of the series.
fn recording_tag(name: &str) -> bool {
    matches!(name, "endpoint" | "instance") || name.starts_with("difftest_")
}

/// A parsed event: when it was scraped, and the sample.
struct Parsed {
    at: Nanos,
    sample: Sample,
}

fn parse_event(line: &str) -> Option<Parsed> {
    let event: Event = serde_json::from_str(line).ok()?;
    let at = Nanos::parse(&event.timestamp)?;
    let value = if let Some(counter) = event.counter {
        SampleValue::Counter(counter.value)
    } else if let Some(gauge) = event.gauge {
        SampleValue::Gauge(gauge.value)
    } else if let Some(histogram) = event.aggregated_histogram {
        SampleValue::Histogram {
            count: histogram.count,
            sum: histogram.sum,
            bounds: histogram
                .buckets
                .iter()
                .map(|bucket| bucket.upper_limit)
                .filter(|bound| bound.is_finite())
                .collect(),
        }
    } else {
        let summary = event.aggregated_summary?;
        SampleValue::Summary {
            count: summary.count,
            sum: summary.sum,
        }
    };
    let family = match event.namespace {
        Some(namespace) => format!("{namespace}_{}", event.name),
        None => event.name,
    };
    let labels = event
        .tags
        .into_iter()
        .filter(|(name, _)| !recording_tag(name))
        .collect();
    Some(Parsed {
        at,
        sample: Sample {
            family,
            labels,
            value,
        },
    })
}

/// Every sample of one scrape of one target.
#[derive(Debug)]
struct Scrape {
    at: Nanos,
    samples: Vec<Sample>,
}

/// An append-only file read from an offset.
#[derive(Debug)]
struct Tail {
    path: PathBuf,
    /// Size when the run started.
    origin: u64,
    /// Bytes consumed so far.
    offset: u64,
    /// Bytes of an incomplete last line.
    partial: Vec<u8>,
}

impl Tail {
    fn new(path: PathBuf, origin: u64) -> Self {
        Self {
            path,
            origin,
            offset: origin,
            partial: Vec::new(),
        }
    }

    /// Complete lines appended since the last read.
    fn read_lines(&mut self) -> Result<Vec<String>, RecordingError> {
        let io = |action, source| RecordingError::Io {
            action,
            path: self.path.display().to_string(),
            source,
        };
        let mut file = match std::fs::File::open(&self.path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(io("open", error)),
        };
        file.seek(SeekFrom::Start(self.offset))
            .map_err(|error| io("seek", error))?;
        let mut bytes = std::mem::take(&mut self.partial);
        let read = file
            .read_to_end(&mut bytes)
            .map_err(|error| io("read", error))?;
        self.offset += u64::try_from(read).unwrap_or(u64::MAX);
        let complete = bytes
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |index| index + 1);
        self.partial = bytes.split_off(complete);
        Ok(String::from_utf8_lossy(&bytes)
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(str::to_owned)
            .collect())
    }

    /// Copy what was appended since the run started to `to`.
    fn copy_run(&self, to: &Path) -> Result<(), RecordingError> {
        let io = |action, path: &Path, source| RecordingError::Io {
            action,
            path: path.display().to_string(),
            source,
        };
        let Ok(mut file) = std::fs::File::open(&self.path) else {
            return Ok(());
        };
        file.seek(SeekFrom::Start(self.origin))
            .map_err(|error| io("seek", &self.path, error))?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .map_err(|error| io("read", &self.path, error))?;
        if let Some(parent) = to.parent() {
            std::fs::create_dir_all(parent).map_err(|error| io("create", parent, error))?;
        }
        std::fs::write(to, bytes).map_err(|error| io("write", to, error))
    }
}

/// The scrapes of one target.
#[derive(Debug)]
struct Target {
    tail: Tail,
    scrapes: Vec<Scrape>,
    /// Scrapes already added to the side's families.
    counted: usize,
}

impl Target {
    fn read(&mut self) -> Result<(), RecordingError> {
        for line in self.tail.read_lines()? {
            let Some(parsed) = parse_event(&line) else {
                continue;
            };
            match self.scrapes.last_mut() {
                Some(scrape) if scrape.at == parsed.at => scrape.samples.push(parsed.sample),
                _ => self.scrapes.push(Scrape {
                    at: parsed.at,
                    samples: vec![parsed.sample],
                }),
            }
        }
        Ok(())
    }

    /// Scrapes known to be complete: every one but the last.
    fn complete(&self) -> &[Scrape] {
        self.scrapes
            .split_last()
            .map_or(&[][..], |(_, complete)| complete)
    }

    /// The last complete scrape at or before `at`.
    fn at_or_before(&self, at: Nanos) -> Option<&Scrape> {
        self.complete().iter().rev().find(|scrape| scrape.at <= at)
    }

    /// The first complete scrape at or after `at`.
    fn at_or_after(&self, at: Nanos) -> Option<&Scrape> {
        self.complete().iter().find(|scrape| scrape.at >= at)
    }
}

/// A marker posted to Vector.
#[derive(Debug, Serialize)]
struct MarkerBody<'a> {
    marker: String,
    run: &'a str,
    scenario: &'a str,
    side: &'a str,
    phase: &'a str,
    wall_clock: String,
}

/// A marker as Vector recorded it.
#[derive(Debug, Deserialize)]
struct RecordedMarker {
    marker: String,
    timestamp: String,
}

/// Phase of a marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Before the first request.
    Start,
    /// After the last request.
    End,
}

impl Phase {
    fn as_str(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::End => "end",
        }
    }
}

/// A posted marker, resolved to Vector's clock on demand.
#[derive(Debug, Clone)]
pub struct Marker(String);

/// The recording of one run.
#[derive(Debug)]
pub struct Recording {
    settings: RecordingSettings,
    run_id: String,
    client: reqwest::Client,
    sequence: AtomicU64,
    targets: BTreeMap<Side, BTreeMap<String, Target>>,
    shared: Vec<(String, Tail)>,
    markers: Tail,
    resolved: BTreeMap<String, Nanos>,
    families: BTreeMap<Side, Families>,
}

impl Recording {
    /// Start reading the recording at its current end, and wait until every
    /// recorded target has been scraped after a run marker.
    ///
    /// # Errors
    ///
    /// Returns [`RecordingError`] when the recording is missing, Vector does
    /// not accept the marker, or a side has no target.
    pub async fn open(settings: RecordingSettings, run_id: &str) -> Result<Self, RecordingError> {
        let metrics_dir = settings.dir.join(METRICS_DIR);
        if !metrics_dir.is_dir() {
            return Err(RecordingError::Missing(settings.dir.display().to_string()));
        }
        let mut targets: BTreeMap<Side, BTreeMap<String, Target>> = BTreeMap::new();
        let mut shared = Vec::new();
        for side_dir in SIDE_DIRS {
            for (name, tail) in tails(&metrics_dir.join(side_dir), side_dir) {
                match side_dir {
                    "left" | "right" => {
                        let side = if side_dir == "left" {
                            Side::Left
                        } else {
                            Side::Right
                        };
                        targets.entry(side).or_default().insert(
                            name,
                            Target {
                                tail,
                                scrapes: Vec::new(),
                                counted: 0,
                            },
                        );
                    }
                    _ => shared.push((name, tail)),
                }
            }
        }
        for side in [Side::Left, Side::Right] {
            if targets.get(&side).is_none_or(BTreeMap::is_empty) {
                return Err(RecordingError::NoTargets {
                    side,
                    dir: settings.dir.display().to_string(),
                });
            }
        }
        let markers_path = settings.dir.join(MARKERS_FILE);
        let markers_size = std::fs::metadata(&markers_path)
            .map(|metadata| metadata.len())
            .unwrap_or(0);
        let mut recording = Self {
            settings,
            run_id: run_id.to_owned(),
            client: reqwest::Client::new(),
            sequence: AtomicU64::new(0),
            targets,
            shared,
            markers: Tail::new(markers_path, markers_size),
            resolved: BTreeMap::new(),
            families: BTreeMap::new(),
        };
        let marker = recording.mark("run", "run", Phase::Start).await?;
        let at = recording.resolve(&marker).await?;
        for side in [Side::Left, Side::Right] {
            recording
                .wait_for(side, "a scrape after the run started", |target| {
                    target.at_or_after(at).is_some()
                })
                .await?;
        }
        Ok(recording)
    }

    /// Post a marker for `scenario` on `side`.
    ///
    /// # Errors
    ///
    /// Returns [`RecordingError::Marker`] when Vector does not accept it.
    pub async fn mark(
        &self,
        scenario: &str,
        side: &str,
        phase: Phase,
    ) -> Result<Marker, RecordingError> {
        let sequence = self.sequence.fetch_add(1, Ordering::Relaxed);
        let id = format!("{}:{sequence}", self.run_id);
        let body = MarkerBody {
            marker: id.clone(),
            run: &self.run_id,
            scenario,
            side,
            phase: phase.as_str(),
            wall_clock: Nanos::now().rfc3339_millis(),
        };
        let marker_error = |source| RecordingError::Marker {
            url: self.settings.marker_url.clone(),
            source,
        };
        self.client
            .post(&self.settings.marker_url)
            .json(&body)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(marker_error)?;
        Ok(Marker(id))
    }

    /// Vector's timestamp of `marker`, waiting until it is recorded.
    async fn resolve(&mut self, marker: &Marker) -> Result<Nanos, RecordingError> {
        let deadline = Instant::now() + self.settings.timeout;
        loop {
            for line in self.markers.read_lines()? {
                if let Ok(recorded) = serde_json::from_str::<RecordedMarker>(&line)
                    && let Some(at) = Nanos::parse(&recorded.timestamp)
                {
                    self.resolved.insert(recorded.marker, at);
                }
            }
            if let Some(at) = self.resolved.get(&marker.0) {
                return Ok(*at);
            }
            if Instant::now() >= deadline {
                return Err(self.timeout(format!("marker {}", marker.0)));
            }
            tokio::time::sleep(POLL).await;
        }
    }

    fn timeout(&self, what: String) -> RecordingError {
        RecordingError::Timeout {
            what,
            secs: self.settings.timeout.as_secs(),
        }
    }

    /// Read until `ready` holds for every target of `side`.
    async fn wait_for(
        &mut self,
        side: Side,
        what: &str,
        ready: impl Fn(&Target) -> bool,
    ) -> Result<(), RecordingError> {
        let deadline = Instant::now() + self.settings.timeout;
        let targets = self.targets.entry(side).or_default();
        loop {
            for target in targets.values_mut() {
                target.read()?;
            }
            let pending: Vec<&String> = targets
                .iter()
                .filter(|(_, target)| !ready(target))
                .map(|(name, _)| name)
                .collect();
            if pending.is_empty() {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(RecordingError::Timeout {
                    what: format!("{what} of {pending:?}"),
                    secs: self.settings.timeout.as_secs(),
                });
            }
            tokio::time::sleep(POLL).await;
        }
    }

    /// The window of one side: the last scrape at or before its first start
    /// marker, and the first scrape at least the settle time after its last
    /// end marker in which every gauge both sides export is back at its
    /// value at the start, so work a scenario left running is attributed to
    /// it. After the timeout the latest scrape is taken as it is, and the
    /// comparison reports the gauges that did not return.
    ///
    /// # Errors
    ///
    /// Returns [`RecordingError`] when a marker or scrape is not recorded in
    /// time.
    pub async fn window(
        &mut self,
        side: Side,
        start: &Marker,
        end: &Marker,
    ) -> Result<Window, RecordingError> {
        let start = self.resolve(start).await?;
        let mut settled = self
            .resolve(end)
            .await?
            .plus_millis(u64::try_from(self.settings.settle.as_millis()).unwrap_or(u64::MAX));
        let deadline = Instant::now() + self.settings.timeout;
        loop {
            self.wait_for(side, "the scrape after the scenario settled", |target| {
                target.at_or_after(settled).is_some()
            })
            .await?;
            self.count_families();
            let gauges = self.shared_gauges();
            let mut window = Window::default();
            let mut latest = settled;
            for target in self
                .targets
                .get(&side)
                .into_iter()
                .flat_map(BTreeMap::values)
            {
                if let Some(scrape) = target.at_or_before(start) {
                    window.start.add(&scrape.samples);
                }
                if let Some(scrape) = target.at_or_after(settled) {
                    window.end.add(&scrape.samples);
                    latest = latest.max(scrape.at);
                }
            }
            if window.restored(&gauges) || Instant::now() >= deadline {
                return Ok(window);
            }
            settled = latest.plus_nanos(1);
        }
    }

    /// Add every complete scrape not yet counted to its side's families.
    fn count_families(&mut self) {
        for (side, targets) in &mut self.targets {
            let families = self.families.entry(*side).or_default();
            for target in targets.values_mut() {
                let complete = target.scrapes.len().saturating_sub(1);
                for scrape in target
                    .scrapes
                    .get(target.counted..complete)
                    .unwrap_or_default()
                {
                    families.add(&scrape.samples);
                }
                target.counted = target.counted.max(complete);
            }
        }
    }

    /// Gauge families both sides export.
    fn shared_gauges(&self) -> BTreeSet<String> {
        let (Some(left), Some(right)) = (
            self.families.get(&Side::Left),
            self.families.get(&Side::Right),
        ) else {
            return BTreeSet::new();
        };
        left.gauges()
            .filter(|family| right.gauges().any(|other| other == *family))
            .cloned()
            .collect()
    }

    /// The families each side exported in the scrapes read so far.
    pub fn families(&mut self, side: Side) -> Families {
        self.count_families();
        self.families.get(&side).cloned().unwrap_or_default()
    }

    /// Names of the recorded targets: left, right and shared.
    pub fn targets(&self) -> [Vec<String>; 3] {
        let names = |side| {
            self.targets
                .get(&side)
                .map(|targets| targets.keys().cloned().collect())
                .unwrap_or_default()
        };
        [
            names(Side::Left),
            names(Side::Right),
            self.shared.iter().map(|(name, _)| name.clone()).collect(),
        ]
    }

    /// Post the run's end marker and copy what the run appended to
    /// `run_dir`: `metrics/<side>/<target>.ndjson` and `markers.ndjson`.
    ///
    /// # Errors
    ///
    /// Returns [`RecordingError`] when the marker is not accepted or a file
    /// cannot be copied.
    pub async fn finish(mut self, run_dir: &Path) -> Result<(), RecordingError> {
        let marker = self.mark("run", "run", Phase::End).await?;
        self.resolve(&marker).await?;
        let metrics_dir = run_dir.join(METRICS_DIR);
        for (side, targets) in &self.targets {
            for (name, target) in targets {
                target.tail.copy_run(
                    &metrics_dir
                        .join(side.as_str())
                        .join(format!("{name}.ndjson")),
                )?;
            }
        }
        for (name, tail) in &self.shared {
            tail.copy_run(&metrics_dir.join("shared").join(format!("{name}.ndjson")))?;
        }
        self.markers.copy_run(&run_dir.join(MARKERS_FILE))
    }
}

/// A tail at the current end of every `*.ndjson` file in `dir`, by file stem.
fn tails(dir: &Path, side: &str) -> Vec<(String, Tail)> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut tails = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path
            .extension()
            .is_none_or(|extension| extension != "ndjson")
        {
            continue;
        }
        let Some(name) = path
            .file_stem()
            .map(|stem| stem.to_string_lossy().into_owned())
        else {
            continue;
        };
        let size = entry.metadata().map(|metadata| metadata.len()).unwrap_or(0);
        tracing::debug!(side, target = %name, offset = size, "recorded target");
        tails.push((name, Tail::new(path, size)));
    }
    tails
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use crate::clock::Nanos;
    use crate::metrics::SampleValue;
    use crate::recording::{Tail, Target, parse_event};

    const HISTOGRAM: &str = r#"{"name":"job_queue_wait_duration_seconds","tags":{"endpoint":"http://go-processor:9090/metrics","instance":"go-processor:9090","difftest_side":"left","difftest_target":"go-processor"},"timestamp":"2026-12-09T21:08:58.536659259Z","kind":"absolute","aggregated_histogram":{"buckets":[{"upper_limit":0.1,"count":1},{"upper_limit":0.2,"count":0}],"count":3,"sum":1.5}}"#;

    #[test]
    fn events_become_samples() {
        let parsed = parse_event(HISTOGRAM).unwrap();
        assert_eq!(
            parsed.at,
            Nanos::parse("2026-12-09T21:08:58.536659259Z").unwrap()
        );
        assert_eq!(parsed.sample.family, "job_queue_wait_duration_seconds");
        assert!(parsed.sample.labels.is_empty());
        assert_eq!(
            parsed.sample.value,
            SampleValue::Histogram {
                count: 3.0,
                sum: 1.5,
                bounds: vec![0.1, 0.2]
            }
        );
        let counter = parse_event(r#"{"name":"http_requests_total","tags":{"method":"GET","path":"/","status":"404","difftest_side":"right","difftest_target":"rust-gateway"},"timestamp":"2026-12-09T21:08:58Z","kind":"absolute","counter":{"value":2.0}}"#).unwrap();
        assert_eq!(counter.sample.value, SampleValue::Counter(2.0));
        assert_eq!(
            counter.sample.labels.keys().collect::<Vec<_>>(),
            ["method", "path", "status"]
        );
        let summary = parse_event(r#"{"name":"go_gc_duration_seconds","tags":{"difftest_side":"left"},"timestamp":"2026-12-09T21:08:58Z","kind":"absolute","aggregated_summary":{"quantiles":[],"count":4.0,"sum":0.01}}"#).unwrap();
        assert_eq!(
            summary.sample.value,
            SampleValue::Summary {
                count: 4.0,
                sum: 0.01
            }
        );
        let gauge = parse_event(r#"{"name":"up","namespace":"vector","tags":{},"timestamp":"2026-12-09T21:08:58Z","kind":"absolute","gauge":{"value":1.0}}"#).unwrap();
        assert_eq!(gauge.sample.family, "vector_up");
        for invalid in [
            "not json",
            r#"{"name":"x","tags":{"difftest_side":"left"},"timestamp":"yesterday","counter":{"value":1}}"#,
            r#"{"name":"x","tags":{"difftest_side":"left"},"timestamp":"2026-12-09T21:08:58Z","set":{"values":[]}}"#,
        ] {
            assert!(parse_event(invalid).is_none(), "{invalid}");
        }
    }

    #[test]
    fn targets_group_scrapes_and_keep_the_last_one_open() {
        let dir = std::env::temp_dir().join(format!("difftest-recording-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("go-processor.ndjson");
        std::fs::write(&path, "old line from an earlier run\n").unwrap();
        let origin = std::fs::metadata(&path).unwrap().len();
        let mut target = Target {
            tail: Tail::new(path.clone(), origin),
            scrapes: Vec::new(),
            counted: 0,
        };
        let at = |second: u32| {
            HISTOGRAM.replace(
                "2026-12-09T21:08:58.536659259Z",
                &format!("2026-12-09T21:09:{second:02}Z"),
            )
        };
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        write!(file, "{}\n{}\n{}", at(1), at(1), &at(2)[..40]).unwrap();
        target.read().unwrap();
        assert_eq!(target.scrapes.len(), 1);
        assert!(
            target.complete().is_empty(),
            "the last scrape may still grow"
        );
        write!(file, "{}\n{}\n", &at(2)[40..], at(3)).unwrap();
        target.read().unwrap();
        assert_eq!(
            target
                .scrapes
                .iter()
                .map(|s| s.samples.len())
                .collect::<Vec<_>>(),
            [2, 1, 1]
        );
        let second = |s: u32| Nanos::parse(&format!("2026-12-09T21:09:{s:02}Z")).unwrap();
        assert_eq!(target.at_or_before(second(2)).unwrap().at, second(2));
        assert_eq!(target.at_or_after(second(2)).unwrap().at, second(2));
        assert!(
            target.at_or_after(second(3)).is_none(),
            "the last scrape is open"
        );
        assert!(target.at_or_before(second(0)).is_none());

        let copy = dir.join("run").join("copy.ndjson");
        target.tail.copy_run(&copy).unwrap();
        let copied = std::fs::read_to_string(&copy).unwrap();
        assert!(!copied.contains("earlier run"));
        assert_eq!(copied.lines().count(), 4);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
