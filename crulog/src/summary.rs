// Copyright 2026 Oxide Computer Company

//! Build a summary from the records in one or more log files.
use chrono::{DateTime, Utc};
use regex::Captures;
use serde::Serialize;

use crate::catalog::{self, Id};
use crate::record::Record;

#[derive(Debug, Serialize)]
pub struct Summary {
    /// The files read, oldest first.
    pub files: Vec<String>,
    pub runs: Vec<Run>,
}

/// One propolis-server process.
#[derive(Debug, Serialize)]
pub struct Run {
    pub pid: Option<u64>,
    /// None when the logs begin after this process started.
    pub started: Option<DateTime<Utc>>,
    pub first_record: DateTime<Utc>,
    pub propolis_version: Option<String>,
    pub propolis_commit: Option<String>,
    pub crucible_commit: Option<String>,
    pub vmm_id: Option<String>,
    pub instance: Option<Instance>,
    pub disks: Vec<Disk>,
    pub panic: Option<Panic>,
    /// Lines that mention a panic but don't parse, usually because log
    /// records were written into the middle of the panic message.  We
    /// keep each one whole, to be read and checked against the log.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub garbled_panics: Vec<String>,
}

impl Run {
    /// Find the upstairs with this session ID, and the disk it serves.
    pub fn upstairs(&self, session_id: &str) -> Option<(&Disk, &Crucible)> {
        self.disks.iter().find_map(|d| {
            d.upstairs()
                .find(|c| c.session_id.as_deref() == Some(session_id))
                .map(|c| (d, c))
        })
    }

    /// Find the upstairs that panicked, and the disk it serves.
    pub fn panic_upstairs(&self) -> Option<(&Disk, &Crucible)> {
        self.upstairs(self.panic.as_ref()?.session_id.as_ref()?)
    }
}

#[derive(Debug, Default, Serialize)]
pub struct Instance {
    pub id: Option<String>,
    pub name: Option<String>,
    pub silo_id: Option<String>,
    pub project_id: Option<String>,
    pub sled_id: Option<String>,
    pub sled_serial: Option<String>,
    pub cpus: Option<u32>,
    pub memory_mb: Option<u64>,
}

#[derive(Debug, Default, Serialize)]
pub struct Disk {
    /// The disk's serial number, which is the disk name.
    pub name: Option<String>,
    /// The disk name filled the whole serial number, so it may have been
    /// cut off to fit.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub name_truncated: bool,
    pub device_id: Option<String>,
    pub kind: Option<String>,
    /// bus.device.function
    pub pci: Option<String>,
    pub backend_id: Option<String>,
    /// The disk's own crucible upstairs.
    pub crucible: Option<Crucible>,
    /// The upstairs of the disk's read-only parents, in the order they
    /// started, which puts the nearest parent first.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub read_only_parents: Vec<Crucible>,
    /// Upstairs that logged for this disk, when the logs begin after they
    /// started and we can't tell the disk's own from a read-only parent.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub unidentified: Vec<Crucible>,
    #[serde(skip)]
    pci_order: Option<(u32, u32, u32)>,
}

impl Disk {
    /// Every crucible upstairs that logged for this disk.
    pub fn upstairs(&self) -> impl Iterator<Item = &Crucible> {
        self.crucible
            .iter()
            .chain(&self.read_only_parents)
            .chain(&self.unidentified)
    }

    /// The disk name, ending in "…" if it may have been cut off.
    pub fn display_name(&self) -> Option<String> {
        let name = self.name.as_ref()?;
        Some(if self.name_truncated {
            format!("{name}…")
        } else {
            name.clone()
        })
    }
}

#[derive(Debug, Serialize)]
pub struct Crucible {
    /// None when the logs begin after this upstairs started, and we can't
    /// tell which upstairs it is.
    pub upstairs_id: Option<String>,
    pub session_id: Option<String>,
    pub block_size: Option<u64>,
    /// Blocks per extent.
    pub extent_size: Option<u64>,
    pub extent_count: Option<u64>,
    pub size_bytes: Option<u64>,
    pub encrypted: Option<bool>,
    pub read_only: Option<bool>,
    pub downstairs: Vec<Downstairs>,
    /// The upstairs ID in the component field of its records.  An upstairs
    /// for a read-only parent logs under the component of the disk it is
    /// the parent of, so this is the disk's backend ID.
    #[serde(skip)]
    pub(crate) component: String,
}

impl Crucible {
    fn new(component: &str) -> Crucible {
        Crucible {
            upstairs_id: None,
            session_id: None,
            block_size: None,
            extent_size: None,
            extent_count: None,
            size_bytes: None,
            encrypted: None,
            read_only: None,
            downstairs: Vec::new(),
            component: component.to_string(),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct Downstairs {
    pub client: Option<u32>,
    pub ip: String,
    pub port: u16,
    /// Every region UUID this downstairs reported, normally just one.
    pub region_ids: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct Panic {
    /// Time of the last record before the panic.
    pub after: DateTime<Utc>,
    pub thread: String,
    pub location: String,
    /// The first line of the panic message.
    pub message: String,
    /// The crucible upstairs whose session or UUID the panic names.
    pub upstairs_id: Option<String>,
    /// The session of that upstairs.
    pub session_id: Option<String>,
    /// The IO a crucible upstairs panicked on, if the message names one.
    pub io: Option<PanicIo>,
}

#[derive(Debug, Serialize)]
pub struct PanicIo {
    pub session_id: String,
    /// The client whose reply caused the panic.
    pub client: u32,
    pub job_id: u64,
    pub error: String,
    pub op: Option<String>,
    pub start_block: Option<u64>,
    /// Number of blocks.
    pub count: Option<u64>,
    pub block_size: Option<u64>,
    /// Each client's state for the job, in client order.
    pub states: Vec<String>,
    /// Each client's state when the upstairs panicked, in client order.
    /// Only newer builds log this.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub client_states: Vec<String>,
    /// The live repair running when the upstairs panicked.  Only newer
    /// builds log this, so None may also mean we do not know.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub live_repair: Option<PanicLiveRepair>,
}

#[derive(Debug, Serialize)]
pub struct PanicLiveRepair {
    pub source: u32,
    /// The extent being repaired.
    pub extent: u64,
    /// The lowest job ID the clients under repair consider.
    pub min_id: u64,
}

impl PanicIo {
    /// The extents the IO covers, given the blocks per extent.
    pub fn extents(
        &self,
        extent_size: u64,
    ) -> Option<std::ops::RangeInclusive<u64>> {
        let start = self.start_block?;
        let end = start + self.count?.max(1) - 1;
        Some(start / extent_size..=end / extent_size)
    }
}

/// Summarize log files, given as (name, contents) pairs in any order.
pub fn summarize(files: &[(String, String)]) -> Summary {
    let files = ordered(files);
    let mut runs: Vec<RunBuilder> = Vec::new();
    // The run of the most recent record.
    let mut current: Option<usize> = None;
    // The run a panic message is being collected for.
    let mut panicking: Option<usize> = None;

    for (_, text) in &files {
        for line in text.lines() {
            if let Some(record) = Record::parse(line) {
                panicking = None;
                let i = run_for(&mut runs, &record);
                runs[i].add(&record);
                current = Some(i);
            } else if let Some(c) = catalog::captures_text(Id::Panic, line) {
                if let Some(i) = current {
                    runs[i].start_panic(&c);
                    panicking = Some(i);
                }
            } else if catalog::captures_text(Id::PanicGarbled, line).is_some() {
                if let Some(i) = current {
                    runs[i].run.garbled_panics.push(line.to_string());
                }
            } else if let Some(i) = panicking {
                // The message runs until the note Rust prints after it,
                // or until SMF says the service exited.
                if line.starts_with("note: ") || line.starts_with("[ ") {
                    panicking = None;
                } else {
                    runs[i].panic_line(line);
                }
            }
        }
    }

    Summary {
        files: files.iter().map(|(name, _)| name.clone()).collect(),
        runs: runs.into_iter().map(RunBuilder::finish).collect(),
    }
}

/// Rotated logs are each in order, so order the files by their first
/// record and read them one after the other.
pub(crate) fn ordered(files: &[(String, String)]) -> Vec<&(String, String)> {
    let mut files: Vec<&(String, String)> = files.iter().collect();
    files.sort_by_key(|(_, text)| {
        text.lines().find_map(Record::parse).map(|r| r.time)
    });
    files
}

/// Find the run a record belongs to, starting a new one if needed.
fn run_for(runs: &mut Vec<RunBuilder>, record: &Record) -> usize {
    let starting = catalog::captures(Id::PropolisVersion, record).is_some();
    if !starting
        && let Some(i) = runs.iter().rposition(|r| r.run.pid == record.pid)
    {
        return i;
    }
    runs.push(RunBuilder::new(record, starting));
    runs.len() - 1
}

struct RunBuilder {
    run: Run,
    last_time: DateTime<Utc>,
    /// The upstairs that have logged their session ID.
    crucibles: Vec<Crucible>,
    /// An upstairs that has logged its region definition, but not yet its
    /// session ID, which it logs next.
    starting: Option<Crucible>,
    /// The components crucible upstairs logged under, which are the
    /// backend IDs of crucible disks.
    components: Vec<String>,
    panic_text: String,
}

impl RunBuilder {
    fn new(record: &Record, starting: bool) -> RunBuilder {
        RunBuilder {
            run: Run {
                pid: record.pid,
                started: starting.then_some(record.time),
                first_record: record.time,
                propolis_version: None,
                propolis_commit: None,
                crucible_commit: None,
                vmm_id: None,
                instance: None,
                disks: Vec::new(),
                panic: None,
                garbled_panics: Vec::new(),
            },
            last_time: record.time,
            crucibles: Vec::new(),
            starting: None,
            components: Vec::new(),
            panic_text: String::new(),
        }
    }

    fn add(&mut self, record: &Record) {
        self.last_time = record.time;
        let run = &mut self.run;

        if run.vmm_id.is_none()
            && let Some(c) = catalog::captures(Id::ZoneName, record)
        {
            run.vmm_id = Some(c["vmm_id"].to_string());
        }

        if let Some(c) = catalog::captures(Id::PropolisVersion, record) {
            run.propolis_version = Some(c["version"].to_string());
            run.propolis_commit = Some(c["commit"].to_string());
        } else if catalog::captures(Id::StartingServer, record).is_some() {
            // The server starts once per process, just after the version
            // line, so if we didn't recognize that line, the process still
            // started in these logs, at its first record.
            run.started.get_or_insert(run.first_record);
        } else if let Some(c) = catalog::captures(Id::VmProperties, record) {
            let instance = run.instance.get_or_insert_default();
            instance.id = Some(c["id"].to_string());
            instance.name = Some(c["name"].to_string());
            instance.silo_id = Some(c["silo_id"].to_string());
            instance.project_id = Some(c["project_id"].to_string());
            instance.sled_id = Some(c["sled_id"].to_string());
            instance.sled_serial = Some(c["sled_serial"].to_string());
        } else if let Some(c) = catalog::captures(Id::StorageDevice, record) {
            run.disks.push(storage_device(&c, record));
        } else if catalog::captures(Id::CrucibleBackend, record).is_some()
            && let Some(id) = record.field("backend_id")
        {
            self.add_component(id);
        }

        // The board is in the same record as the properties.
        if let Some(c) = catalog::captures(Id::VmBoard, record) {
            let instance = self.run.instance.get_or_insert_default();
            instance.cpus = c["cpus"].parse().ok();
            instance.memory_mb = c["memory_mb"].parse().ok();
        }

        if let Some(c) = catalog::captures(Id::CrucibleComponent, record) {
            let component = c["upstairs_id"].to_string();
            self.add_crucible(&component, record);
        }
    }

    /// Handle a record logged by a crucible upstairs.
    ///
    /// The disk's upstairs and those of its read-only parents all log
    /// under the disk's component, so we tell them apart by session ID.
    fn add_crucible(&mut self, component: &str, record: &Record) {
        self.add_component(component);
        if let Some(c) = catalog::captures(Id::CrucibleVersion, record) {
            self.run.crucible_commit = Some(c["git_sha"].to_string());
            return;
        }

        if let Some(c) = catalog::captures(Id::RegionDefinition, record) {
            let mut cru = Crucible::new(component);
            cru.block_size = c["block_size"].parse().ok();
            cru.extent_size = c["extent_size"].parse().ok();
            cru.extent_count = c["extent_count"].parse().ok();
            cru.encrypted = c["encrypted"].parse().ok();
            cru.size_bytes =
                match (cru.block_size, cru.extent_size, cru.extent_count) {
                    (Some(b), Some(s), Some(n)) => Some(b * s * n),
                    _ => None,
                };
            self.starting = Some(cru);
            return;
        }

        if let Some(c) = catalog::captures(Id::SessionId, record) {
            let mut cru = self
                .starting
                .take()
                .filter(|c| c.component == component)
                .unwrap_or_else(|| Crucible::new(component));
            cru.upstairs_id = Some(c["upstairs_id"].to_string());
            cru.session_id = Some(c["session_id"].to_string());
            self.crucibles.push(cru);
            return;
        }

        // Other records an upstairs logs before its session ID tell us
        // nothing more.
        let Some(session_id) = record.field("session_id") else {
            return;
        };
        let cru = self.crucible(component, session_id);
        if let Some(c) = catalog::captures(Id::UpstairsOpts, record) {
            cru.read_only = c["read_only"].parse().ok();
            // The opts are logged once per upstairs, but don't repeat the
            // targets if they show up again.
            if cru.downstairs.is_empty() {
                for (client, t) in
                    catalog::captures_iter(Id::Target, &c["targets"])
                        .enumerate()
                {
                    let (ip, port) = target(&t);
                    cru.downstairs.push(Downstairs {
                        client: Some(client as u32),
                        ip,
                        port,
                        region_ids: Vec::new(),
                    });
                }
            }
        } else if let Some(c) = catalog::captures(Id::RegionUuid, record) {
            let client = record.field("client").and_then(|s| s.parse().ok());
            let Some(t) = catalog::captures_text(Id::Target, &c["target"])
            else {
                return;
            };
            let (ip, port) = target(&t);
            let region_id = c["region_id"].to_string();

            // A client at a new address is a replacement downstairs, so
            // give it its own entry.
            match cru
                .downstairs
                .iter_mut()
                .find(|d| d.client == client && d.ip == ip && d.port == port)
            {
                Some(d) => {
                    if !d.region_ids.contains(&region_id) {
                        d.region_ids.push(region_id);
                    }
                }
                None => cru.downstairs.push(Downstairs {
                    client,
                    ip,
                    port,
                    region_ids: vec![region_id],
                }),
            }
        }
    }

    fn add_component(&mut self, component: &str) {
        if !self.components.iter().any(|c| c == component) {
            self.components.push(component.to_string());
        }
    }

    /// Find the crucible upstairs with this session ID.  If the logs began
    /// after it logged its session ID, we don't know its upstairs ID.
    fn crucible(&mut self, component: &str, session_id: &str) -> &mut Crucible {
        let i = match self
            .crucibles
            .iter()
            .position(|c| c.session_id.as_deref() == Some(session_id))
        {
            Some(i) => i,
            None => {
                let mut cru = Crucible::new(component);
                cru.session_id = Some(session_id.to_string());
                self.crucibles.push(cru);
                self.crucibles.len() - 1
            }
        };
        &mut self.crucibles[i]
    }

    fn start_panic(&mut self, c: &Captures) {
        self.run.panic = Some(Panic {
            after: self.last_time,
            thread: c["thread"].to_string(),
            location: c["location"].to_string(),
            message: String::new(),
            upstairs_id: None,
            session_id: None,
            io: None,
        });
        self.panic_text.clear();
    }

    fn panic_line(&mut self, line: &str) {
        if let Some(panic) = &mut self.run.panic
            && panic.message.is_empty()
        {
            panic.message = line.to_string();
        }
        self.panic_text.push_str(line);
        self.panic_text.push('\n');
    }

    fn finish(mut self) -> Run {
        let run = &mut self.run;

        if let Some(panic) = &mut run.panic {
            // A read-only parent's upstairs ID may also appear in a panic
            // about the disk, so look for the session first.
            let named = |id: &Option<String>| {
                id.as_ref().is_some_and(|s| self.panic_text.contains(s))
            };
            let cru = self
                .crucibles
                .iter()
                .find(|c| named(&c.session_id))
                .or_else(|| {
                    self.crucibles.iter().find(|c| named(&c.upstairs_id))
                });
            panic.upstairs_id = cru.and_then(|c| c.upstairs_id.clone());
            panic.session_id = cru.and_then(|c| c.session_id.clone());
            panic.io = panic_io(&panic.message, &self.panic_text);
        }

        // Attach the upstairs to the disk they log for.  Upstairs with no
        // disk (the log began after the disks were created) still get
        // listed as a disk of their own.
        for component in self.components {
            let (found, rest): (Vec<Crucible>, Vec<Crucible>) = self
                .crucibles
                .into_iter()
                .partition(|c| c.component == component);
            self.crucibles = rest;
            let (crucible, read_only_parents, unidentified) =
                sort_upstairs(&component, found);
            let disk = match run
                .disks
                .iter()
                .position(|d| d.backend_id.as_deref() == Some(&component))
            {
                Some(i) => &mut run.disks[i],
                None => {
                    run.disks.push(Disk {
                        backend_id: Some(component),
                        ..Default::default()
                    });
                    run.disks.last_mut().unwrap()
                }
            };
            disk.crucible = crucible;
            disk.read_only_parents = read_only_parents;
            disk.unidentified = unidentified;
        }
        run.disks
            .sort_by_key(|d| (d.pci_order.is_none(), d.pci_order));

        self.run
    }
}

/// Sort the upstairs that logged under a disk's component into the disk's
/// own upstairs, those of its read-only parents, and those we can't tell
/// apart.
///
/// The disk's own upstairs has the disk's backend ID as its upstairs ID.
/// When the logs begin after the upstairs started, we only know the
/// session IDs, so we can tell which is the disk's only if there is one.
fn sort_upstairs(
    component: &str,
    mut found: Vec<Crucible>,
) -> (Option<Crucible>, Vec<Crucible>, Vec<Crucible>) {
    // The logs end before the disk's upstairs logged its session ID.
    if found.is_empty() {
        found.push(Crucible::new(component));
    }

    let own = found
        .iter()
        .position(|c| c.upstairs_id.as_deref() == Some(component))
        .or_else(|| match found.as_slice() {
            [c] if c.upstairs_id.is_none() => Some(0),
            _ => None,
        });
    match own {
        Some(i) => {
            let mut own = found.remove(i);
            own.upstairs_id = Some(component.to_string());
            (Some(own), found, Vec::new())
        }
        None => {
            let (parents, unidentified) =
                found.into_iter().partition(|c| c.upstairs_id.is_some());
            (None, parents, unidentified)
        }
    }
}

/// Pull the IO out of a crucible panic message.
fn panic_io(message: &str, text: &str) -> Option<PanicIo> {
    let c = catalog::captures_text(Id::PanicIoError, message)?;
    let job = catalog::captures_text(Id::PanicIo, text);
    let job_field = |name: &str| job.as_ref().map(|j| j[name].to_string());
    let job_number =
        |name: &str| job.as_ref().and_then(|j| j[name].parse::<u64>().ok());
    let context = catalog::captures_text(Id::PanicContext, text);
    let live_repair = context.as_ref().and_then(|c| {
        Some(PanicLiveRepair {
            source: c.name("source")?.as_str().parse().ok()?,
            extent: c.name("extent")?.as_str().parse().ok()?,
            min_id: c.name("min_id")?.as_str().parse().ok()?,
        })
    });
    Some(PanicIo {
        session_id: c["session_id"].to_string(),
        client: c["client"].parse().ok()?,
        job_id: c["job_id"].parse().ok()?,
        error: c["error"].to_string(),
        op: job_field("op"),
        start_block: job_number("start_block"),
        count: job_number("count"),
        block_size: job_number("block_size"),
        states: job_field("states").map_or(Vec::new(), |s| {
            s.split(", ").map(str::to_string).collect()
        }),
        client_states: context.as_ref().map_or(Vec::new(), |c| {
            c["states"].split(", ").map(str::to_string).collect()
        }),
        live_repair,
    })
}

fn storage_device(c: &Captures, record: &Record) -> Disk {
    let pci_order =
        match (c["bus"].parse(), c["device"].parse(), c["function"].parse()) {
            (Ok(b), Ok(d), Ok(f)) => Some((b, d, f)),
            _ => None,
        };
    let serial = c.name("serial").map(|m| serial_name(m.as_str()));
    Disk {
        name: serial.as_ref().map(|(name, _)| name.clone()),
        name_truncated: serial.is_some_and(|(_, truncated)| truncated),
        device_id: record.field("device_id").map(str::to_string),
        kind: Some(c["kind"].to_lowercase()),
        pci: pci_order.map(|(b, d, f)| format!("{b}.{d}.{f}")),
        backend_id: c
            .name("backend_uuid")
            .or(c.name("backend_name"))
            .map(|m| m.as_str().to_string()),
        crucible: None,
        read_only_parents: Vec::new(),
        unidentified: Vec::new(),
        pci_order,
    }
}

/// Length of an NVMe serial number in bytes.
const NVME_SERIAL_LEN: usize = 20;

/// Decode a serial number logged as a list of bytes, NUL padded.
///
/// Also return true if the name fills the whole serial number.  A disk name
/// longer than the serial number is cut off to fit, and a name that is
/// exactly that long looks the same, so we can't tell which it was.
fn serial_name(bytes: &str) -> (String, bool) {
    let bytes: Vec<u8> = bytes
        .split(',')
        .filter_map(|b| b.trim().parse().ok())
        .collect();
    let len = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    let truncated = len >= NVME_SERIAL_LEN;
    (
        String::from_utf8_lossy(&bytes[..len]).into_owned(),
        truncated,
    )
}

fn target(c: &Captures) -> (String, u16) {
    let ip = c.name("ip6").or(c.name("ip4")).map_or("", |m| m.as_str());
    (ip.to_string(), c["port"].parse().unwrap_or(0))
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn serial_names() {
        // "newallio-11-disk1", NUL padded.
        let short = "110, 101, 119, 97, 108, 108, 105, 111, 45, 49, 49, 45, \
                     100, 105, 115, 107, 49, 0, 0, 0";
        assert_eq!(serial_name(short), ("newallio-11-disk1".into(), false));

        // A longer name, cut off to the 20 bytes of the serial number.
        let full = "110, 105, 103, 104, 116, 108, 121, 100, 101, 98, 117, \
                    103, 45, 98, 116, 114, 105, 117, 109, 45";
        assert_eq!(serial_name(full), ("nightlydebug-btrium-".into(), true));
    }

    /// Test that "Starting server..." marks the start of a run when we
    /// don't recognize the propolis version line before it, and that the
    /// start is the time of that first record.
    #[test]
    fn starting_server() {
        let first = "2026-12-03T19:31:36.950596538Z";
        let record = |msg: &str, time: &str| {
            serde_json::json!({ "msg": msg, "time": time, "pid": 26054 })
                .to_string()
        };
        let starting = record("Starting server...", "2026-12-03T19:31:37Z");
        let started = |run: &Run| run.started.map(|t| t.to_rfc3339());
        let expected = Some("2026-12-03T19:31:36.950596538+00:00".to_string());

        let version = record(
            "Running v0.1.0-963 (926606e) master, bhyve API v20, \
             viona API v7, propolis-server API v1.0.0-v8.0.0",
            first,
        );
        let run = summarize_one([version, starting.clone()].join("\n"));
        assert_eq!(started(&run), expected);
        assert_eq!(run.propolis_commit.as_deref(), Some("926606e"));

        // The version line in a format we don't recognize.
        let version = record("Running v9 in some new format", first);
        let run = summarize_one([version, starting].join("\n"));
        assert_eq!(started(&run), expected);
        assert_eq!(run.propolis_commit, None);

        // The logs begin after the server started.
        let run = summarize_one(record("initializing new VM", first));
        assert_eq!(run.started, None);
    }

    /// Test that a panic line with a log record written into the middle of
    /// it is kept whole, without trying to parse it.
    #[test]
    fn garbled_panic() {
        let record = serde_json::json!({
            "msg": "could not claim IO permits when replaying job: NoPermits",
            "time": "2026-11-13T00:50:54.255329424Z",
            "pid": 1634,
        })
        .to_string();
        let garbled =
            format!("9) panicked at upstairs/src/client.rs:421:13{record}");
        let text = [
            record.clone(),
            format!("thread 'tokio-rt-vmm' ({record}"),
            garbled.clone(),
            ":".to_string(),
            "the panic message".to_string(),
        ]
        .join("\n");

        let run = summarize_one(text);
        assert!(run.panic.is_none());
        assert_eq!(run.garbled_panics, [garbled]);
    }

    const DISK: &str = "11111111-1111-1111-1111-111111111111";
    const PARENT: &str = "22222222-2222-2222-2222-222222222222";
    const DISK_SESSION: &str = "33333333-3333-3333-3333-333333333333";
    const PARENT_SESSION: &str = "44444444-4444-4444-4444-444444444444";

    /// Build a log line for a crucible record under the disk's component.
    fn line(
        msg: &str,
        session_id: Option<&str>,
        client: Option<&str>,
    ) -> String {
        let mut record = serde_json::json!({
            "msg": msg,
            "time": "2026-10-22T22:11:50.006141908Z",
            "pid": 16155,
            "component": format!("crucible-{DISK}"),
        });
        if let Some(s) = session_id {
            record["session_id"] = s.into();
        }
        if let Some(c) = client {
            record["client"] = c.into();
        }
        record.to_string()
    }

    /// The lines an upstairs logs as it starts, then its region UUID from
    /// client 0.
    fn start(id: &str, session: &str, extents: u64, read_only: bool) -> String {
        [
            line(
                &format!(
                    "Using region definition RegionDefinition {{ \
                     block_size: 512, extent_size: Block {{ value: 131072, \
                     shift: 9 }}, extent_count: {extents}, uuid: \
                     00000000-0000-0000-0000-000000000000, encrypted: true, \
                     database_read_version: 1, database_write_version: 1 }}"
                ),
                None,
                None,
            ),
            line(
                &format!("Crucible {id} has session id: {session}"),
                Some(session),
                None,
            ),
            line(
                &format!(
                    "Upstairs opts: Upstairs UUID: {id}, Targets: \
                     [[fd00::{extents}]:19000], lossy: false, flush_timeout: \
                     None, key populated: true,  cert_pem populated: false,  \
                     key_pem populated: false,  root_cert_pem populated: \
                     false,  Control: None,  read_only: {read_only}"
                ),
                Some(session),
                None,
            ),
            line(
                &format!(
                    "downstairs client at Some([fd00::{extents}]:19000) has \
                     region UUID {session}"
                ),
                Some(session),
                Some("0"),
            ),
        ]
        .join("\n")
    }

    fn summarize_one(text: String) -> Run {
        let mut summary = summarize(&[("propolis.log".to_string(), text)]);
        assert_eq!(summary.runs.len(), 1);
        summary.runs.remove(0)
    }

    /// Test that the upstairs of a read-only parent, which logs under the
    /// disk's component, is listed as the disk's parent and not mixed in
    /// with the disk's own upstairs.
    #[test]
    fn read_only_parent() {
        let text = [
            start(DISK, DISK_SESSION, 3840, false),
            start(PARENT, PARENT_SESSION, 160, true),
        ]
        .join("\n");
        let run = summarize_one(text);
        assert_eq!(run.disks.len(), 1);
        let disk = &run.disks[0];

        let own = disk.crucible.as_ref().unwrap();
        assert_eq!(own.upstairs_id.as_deref(), Some(DISK));
        assert_eq!(own.session_id.as_deref(), Some(DISK_SESSION));
        assert_eq!(own.extent_count, Some(3840));
        assert_eq!(own.read_only, Some(false));
        assert_eq!(own.downstairs.len(), 1);
        assert_eq!(own.downstairs[0].region_ids, [DISK_SESSION]);

        assert_eq!(disk.read_only_parents.len(), 1);
        let parent = &disk.read_only_parents[0];
        assert_eq!(parent.upstairs_id.as_deref(), Some(PARENT));
        assert_eq!(parent.session_id.as_deref(), Some(PARENT_SESSION));
        assert_eq!(parent.extent_count, Some(160));
        assert_eq!(parent.read_only, Some(true));
        assert_eq!(parent.downstairs.len(), 1);
        assert_eq!(parent.downstairs[0].region_ids, [PARENT_SESSION]);
        assert!(disk.unidentified.is_empty());
    }

    /// Test that when the logs begin after the upstairs started, a disk
    /// with one upstairs session takes it as its own, and a disk with more
    /// than one says it can't tell which is which.
    #[test]
    fn upstairs_started_before_logs() {
        let region = |session| {
            line(
                "downstairs client at Some([fd00::1]:19000) has region UUID \
                 55555555-5555-5555-5555-555555555555",
                Some(session),
                Some("0"),
            )
        };

        let run = summarize_one(region(DISK_SESSION));
        let disk = &run.disks[0];
        let own = disk.crucible.as_ref().unwrap();
        assert_eq!(own.upstairs_id.as_deref(), Some(DISK));
        assert_eq!(own.session_id.as_deref(), Some(DISK_SESSION));
        assert!(disk.read_only_parents.is_empty());
        assert!(disk.unidentified.is_empty());

        let run = summarize_one(
            [region(DISK_SESSION), region(PARENT_SESSION)].join("\n"),
        );
        let disk = &run.disks[0];
        assert!(disk.crucible.is_none());
        assert!(disk.read_only_parents.is_empty());
        let sessions: Vec<_> = disk
            .unidentified
            .iter()
            .map(|c| (c.upstairs_id.as_deref(), c.session_id.as_deref()))
            .collect();
        assert_eq!(
            sessions,
            [(None, Some(DISK_SESSION)), (None, Some(PARENT_SESSION))]
        );
    }
}
