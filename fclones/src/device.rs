use core::cmp;
use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::ops::Index;

use itertools::Itertools;
use lazy_init::Lazy;
use rayon::{ThreadPool, ThreadPoolBuilder};
use sysinfo::DiskKind;
#[cfg(not(target_os = "linux"))]
use sysinfo::{DiskExt, System, SystemExt};

use crate::config::Parallelism;
use crate::file::FileLen;
use crate::path::Path;

impl Parallelism {
    pub fn default_for(disk_kind: DiskKind) -> Parallelism {
        let cpu_count = num_cpus::get();
        match disk_kind {
            // SSDs typically benefit from a lot of parallelism.
            // Some users will probably want to increase it even more.
            DiskKind::SSD => Parallelism {
                random: 4 * cpu_count,
                sequential: 4 * cpu_count,
            },
            // Rotational drives can't serve multiple requests at once.
            // After introducing access ordering in fclones 0.9.0 it turns out
            // that we get slightly more IOPS when we schedule random access operations on a
            // single thread. For sequential scanning of big files, parallel access can hurt a lot,
            // so 1 is the only possible choice here.
            DiskKind::HDD => Parallelism {
                random: 1,
                sequential: 1,
            },
            // Unknown device here, so we need to stay away from potentially extremely bad defaults.
            // If the underlying device is an SSD, a single-threaded mode can
            // degrade random I/O performance many times. On the other hand making parallel random
            // access to a HDD didn't degrade performance by more than 30% in our tests,
            // and sometimes it can speed things up.
            // For sequential reads of big files we obviously stay single threaded,
            // as multithreading can hurt really a lot in case the underlying device is rotational.
            _ => Parallelism {
                random: 4 * cpu_count,
                sequential: 1,
            },
        }
    }
}

pub struct DiskDevice {
    pub index: usize,
    pub name: OsString,
    pub disk_kind: DiskKind,
    pub file_system: String,
    pub parallelism: Parallelism,
    seq_thread_pool: Lazy<ThreadPool>,
    rand_thread_pool: Lazy<ThreadPool>,
}

impl DiskDevice {
    fn new(
        index: usize,
        name: OsString,
        disk_kind: DiskKind,
        file_system: String,
        parallelism: Parallelism,
    ) -> DiskDevice {
        DiskDevice {
            index,
            name,
            disk_kind,
            file_system,
            parallelism,
            seq_thread_pool: Lazy::new(),
            rand_thread_pool: Lazy::new(),
        }
    }

    fn build_thread_pool(num_threads: usize) -> ThreadPool {
        ThreadPoolBuilder::default()
            .num_threads(num_threads)
            .build()
            .unwrap()
    }

    pub fn seq_thread_pool(&self) -> &ThreadPool {
        self.seq_thread_pool
            .get_or_create(|| Self::build_thread_pool(self.parallelism.sequential))
    }

    pub fn rand_thread_pool(&self) -> &ThreadPool {
        self.rand_thread_pool
            .get_or_create(|| Self::build_thread_pool(self.parallelism.random))
    }

    pub fn min_prefix_len(&self) -> FileLen {
        FileLen(match self.disk_kind {
            DiskKind::SSD => 4 * 1024,
            DiskKind::HDD => 4 * 1024,
            DiskKind::Unknown(_) => 4 * 1024,
        })
    }

    pub fn max_prefix_len(&self) -> FileLen {
        FileLen(match self.disk_kind {
            DiskKind::SSD => 4 * 1024,
            DiskKind::HDD => 16 * 1024,
            DiskKind::Unknown(_) => 16 * 1024,
        })
    }

    pub fn suffix_len(&self) -> FileLen {
        self.max_prefix_len()
    }

    pub fn suffix_threshold(&self) -> FileLen {
        FileLen(match self.disk_kind {
            DiskKind::HDD => 64 * 1024 * 1024, // 64 MB
            DiskKind::SSD => 64 * 1024,        // 64 kB
            DiskKind::Unknown(_) => 64 * 1024 * 1024,
        })
    }
}

/// Finds disk devices by file paths
pub struct DiskDevices {
    devices: Vec<DiskDevice>,
    mount_points: Vec<(Path, usize)>,
}

impl DiskDevices {
    #[cfg(test)]
    pub fn single(disk_kind: DiskKind, parallelism: usize) -> DiskDevices {
        let device = DiskDevice::new(
            0,
            OsString::from("/"),
            disk_kind,
            String::from("unknown"),
            Parallelism {
                random: parallelism,
                sequential: parallelism,
            },
        );
        DiskDevices {
            devices: vec![device],
            mount_points: vec![(Path::from("/"), 0)],
        }
    }

    /// Reads the preferred parallelism level for the device based on the
    /// device name or the device type (ssd/hdd) from `pool_sizes` map.
    /// Returns the value under the "default" key if device was not found,
    /// or 0 if "default" doesn't exist in the map.
    /// If found, the device key is removed from the map.
    fn get_parallelism(
        name: &OsStr,
        disk_kind: DiskKind,
        pool_sizes: &HashMap<OsString, Parallelism>,
    ) -> Parallelism {
        let mut dev_key = OsString::new();
        dev_key.push("dev:");
        dev_key.push(name);
        match pool_sizes.get(&dev_key) {
            Some(p) => *p,
            None => {
                let p = match disk_kind {
                    DiskKind::SSD => pool_sizes.get(OsStr::new("ssd")),
                    DiskKind::HDD => pool_sizes.get(OsStr::new("hdd")),
                    DiskKind::Unknown(_) => pool_sizes.get(OsStr::new("unknown")),
                };
                match p {
                    Some(p) => *p,
                    None => pool_sizes
                        .get(OsStr::new("default"))
                        .copied()
                        .unwrap_or_else(|| Parallelism::default_for(disk_kind)),
                }
            }
        }
    }

    /// If the device doesn't exist, adds a new device to devices vector and returns its index.
    /// If the device already exists, it returns the index of the existing device.
    fn add_device(
        &mut self,
        name: OsString,
        disk_kind: DiskKind,
        file_system: String,
        pool_sizes: &HashMap<OsString, Parallelism>,
    ) -> usize {
        if let Some((index, _)) = self.devices.iter().find_position(|d| d.name == name) {
            index
        } else {
            let index = self.devices.len();
            let parallelism = Self::get_parallelism(&name, disk_kind, pool_sizes);
            self.devices.push(DiskDevice::new(
                index,
                name,
                disk_kind,
                file_system,
                parallelism,
            ));
            index
        }
    }

    /// If `name` is a disk partition, it attempts to return the disk device name the partition
    /// resides on. Otherwise, and on failures, it just returns the same `name`.
    #[cfg(target_os = "linux")]
    fn physical_device_name(name: &OsStr) -> OsString {
        let regex = regex::Regex::new(r"^/dev/([fhs]d[a-z]|nvme[0-9]+).*").unwrap();
        let name_str = name.to_string_lossy();
        match regex.captures(name_str.as_ref()) {
            Some(captures) => {
                let parent = "/dev/".to_owned() + captures.get(1).unwrap().as_str();
                OsString::from(parent)
            }
            None => name.to_os_string(),
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn physical_device_name(name: &OsStr) -> OsString {
        name.to_os_string()
    }

    /// Reads the list of partitions and disks from the system and builds the `DiskDevices`
    /// structure from that information.
    #[cfg(target_os = "linux")]
    fn linux_disk_kind(dev: &OsStr) -> DiskKind {
        let dev_str = dev.to_string_lossy();
        if !dev_str.starts_with("/dev/") {
            return DiskKind::Unknown(-1);
        }
        let resolved = std::fs::canonicalize(dev).unwrap_or_else(|_| std::path::PathBuf::from(dev));
        let name = match resolved.file_name() {
            Some(n) => n,
            None => return DiskKind::Unknown(-1),
        };
        let sys_block = std::path::Path::new("/sys/class/block").join(name);
        let rotational =
            std::fs::read_to_string(sys_block.join("queue/rotational")).or_else(|_| {
                let canonical = std::fs::canonicalize(&sys_block)?;
                match canonical.parent() {
                    Some(parent) => std::fs::read_to_string(parent.join("queue/rotational")),
                    None => Err(std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        "no parent block device",
                    )),
                }
            });
        match rotational.as_deref().map(str::trim) {
            Ok("0") => DiskKind::SSD,
            Ok("1") => DiskKind::HDD,
            _ => DiskKind::Unknown(-1),
        }
    }

    pub fn new(pool_sizes: &HashMap<OsString, Parallelism>) -> DiskDevices {
        let mut result = DiskDevices {
            devices: Vec::new(),
            mount_points: Vec::new(),
        };

        // Default device used when we don't find any real device
        result.add_device(
            OsString::from("default"),
            DiskKind::Unknown(-1),
            String::from("unknown"),
            pool_sizes,
        );

        // On Linux, read `/proc/self/mounts` directly instead of `sysinfo::refresh_disks_list()`,
        // which calls `statvfs(2)` on every mount point and triggers autofs / systemd-automount
        // handlers (hanging startup when targets are slow or unreachable).
        #[cfg(target_os = "linux")]
        if let Ok(content) = std::fs::read_to_string("/proc/self/mounts") {
            for (dev, mount_point, fs_type) in parse_proc_mounts(&content) {
                let device_name = Self::physical_device_name(&dev);
                let disk_kind = Self::linux_disk_kind(&dev);
                let index = result.add_device(device_name, disk_kind, fs_type, pool_sizes);
                result.mount_points.push((mount_point, index));
            }
        }

        #[cfg(not(target_os = "linux"))]
        {
            let mut sys = System::new();
            sys.refresh_disks_list();
            for d in sys.disks() {
                let device_name = Self::physical_device_name(d.name());
                let index = result.add_device(
                    device_name,
                    d.kind(),
                    String::from_utf8_lossy(d.file_system()).to_string(),
                    pool_sizes,
                );

                // On macOS APFS disk users' data is mounted in '/System/Volumes/Data'
                // but fused transparently and presented as part of the root filesystem.
                // It requires remapping Data volume path for this DiskDevice to '/'.
                // https://www.swiftforensics.com/2019/10/macos-1015-volumes-firmlink-magic.html
                // https://eclecticlight.co/2020/01/23/catalina-boot-volumes/
                if cfg!(target_os = "macos")
                    && d.file_system() == b"apfs"
                    && d.mount_point().to_str() == Some("/System/Volumes/Data")
                {
                    result.mount_points.push((Path::from("/"), index));
                } else {
                    result
                        .mount_points
                        .push((Path::from(d.mount_point()), index));
                };
            }
        }

        result
            .mount_points
            .sort_by_key(|(p, _)| cmp::Reverse(p.component_count()));

        result
    }

    /// Returns the mount point holding given path
    pub fn get_mount_point(&self, path: &Path) -> &Path {
        self.mount_points
            .iter()
            .map(|(p, _)| p)
            .find(|p| p.is_prefix_of(path))
            .unwrap_or(&self.mount_points[0].0)
    }

    /// Returns the disk device which holds the given path
    pub fn get_by_path(&self, path: &Path) -> &DiskDevice {
        self.mount_points
            .iter()
            .find(|(p, _)| p.is_prefix_of(path))
            .map(|&(_, index)| &self.devices[index])
            .unwrap_or(&self.devices[0])
    }

    /// Returns the disk device by its device name (not mount point)
    pub fn get_by_name(&self, name: &OsStr) -> Option<&DiskDevice> {
        self.devices.iter().find(|&d| d.name == name)
    }

    /// Returns the first device on the list
    pub fn get_default(&self) -> &DiskDevice {
        &self.devices[0]
    }

    /// Returns the number of devices
    pub fn len(&self) -> usize {
        self.devices.len()
    }

    /// Always returns false, because the default device is guaranteed to exist
    pub fn is_empty(&self) -> bool {
        assert!(self.devices.is_empty());
        false
    }

    /// Returns an iterator over devices
    pub fn iter(&self) -> impl Iterator<Item = &DiskDevice> {
        self.devices.iter()
    }

    /// Returns device_group identifiers recognized by the constructor
    pub fn device_types() -> Vec<&'static str> {
        vec!["ssd", "hdd", "removable", "unknown"]
    }
}

impl Default for DiskDevices {
    fn default() -> Self {
        let pool_sizes = HashMap::new();
        Self::new(&pool_sizes)
    }
}

impl Index<usize> for DiskDevices {
    type Output = DiskDevice;

    fn index(&self, index: usize) -> &Self::Output {
        &self.devices[index]
    }
}

/// Decodes octal escape sequences (e.g. `\040`, `\011`, `\134`) from Linux `/proc/self/mounts`.
#[cfg(any(target_os = "linux", test))]
fn unescape_mount_field(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 3 < bytes.len() {
            let (d0, d1, d2) = (bytes[i + 1], bytes[i + 2], bytes[i + 3]);
            if (b'0'..=b'3').contains(&d0)
                && (b'0'..=b'7').contains(&d1)
                && (b'0'..=b'7').contains(&d2)
            {
                let val = ((d0 - b'0') << 6) | ((d1 - b'0') << 3) | (d2 - b'0');
                if val != 0 {
                    out.push(val);
                    i += 4;
                    continue;
                }
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Returns true for autofs triggers and virtual/pseudo filesystems that should be skipped.
#[cfg(any(target_os = "linux", test))]
fn is_virtual_or_autofs(fs_type: &str) -> bool {
    matches!(
        fs_type,
        "autofs"
            | "autofs4"
            | "rootfs"
            | "proc"
            | "sysfs"
            | "devtmpfs"
            | "devpts"
            | "cgroup"
            | "cgroup2"
            | "pstore"
            | "securityfs"
            | "debugfs"
            | "tracefs"
            | "configfs"
            | "fusectl"
            | "mqueue"
            | "hugetlbfs"
            | "binfmt_misc"
            | "bpf"
            | "rpc_pipefs"
            | "efivarfs"
            | "nsfs"
    )
}

/// Parses Linux `/proc/self/mounts` contents without calling `statvfs(2)`.
/// Later entries override earlier entries for the same mount point (topmost mount wins).
#[cfg(any(target_os = "linux", test))]
fn parse_proc_mounts(content: &str) -> Vec<(OsString, Path, String)> {
    let mut mounts = Vec::new();
    let mut seen_mount_points = std::collections::HashSet::new();
    for line in content.lines().rev() {
        let mut fields = line.split_whitespace();
        let (device, mount_point, fs_type) = match (fields.next(), fields.next(), fields.next()) {
            (Some(d), Some(m), Some(f)) => (d, m, f),
            _ => continue,
        };
        if is_virtual_or_autofs(fs_type) {
            continue;
        }
        let mp = Path::from(unescape_mount_field(mount_point));
        if !seen_mount_points.insert(mp.clone()) {
            continue;
        }
        let dev = OsString::from(unescape_mount_field(device));
        mounts.push((dev, mp, fs_type.to_string()));
    }
    mounts.reverse();
    mounts
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_unescape_mount_field() {
        assert_eq!(
            unescape_mount_field("/media/My\\040Drive"),
            "/media/My Drive"
        );
        assert_eq!(unescape_mount_field("a\\011b\\012c"), "a\tb\nc");
        assert_eq!(unescape_mount_field("a\\134b"), "a\\b");
        assert_eq!(unescape_mount_field("/dev/nvme0n1p2"), "/dev/nvme0n1p2");
        assert_eq!(unescape_mount_field("/mnt/\\400bad"), "/mnt/\\400bad");
        assert_eq!(unescape_mount_field("/mnt/\\000nul"), "/mnt/\\000nul");
        let _ = Path::from(unescape_mount_field("/mnt/\\400bad"));
        let _ = Path::from(unescape_mount_field("/mnt/\\000nul"));
    }

    #[test]
    fn test_parse_proc_mounts_topmost_overmount_wins_and_skips_rootfs() {
        let sample = "\
rootfs / rootfs rw 0 0
/dev/nvme0n1p1 / ext4 rw,relatime 0 0
/dev/sda1 /mnt/data ext4 rw,relatime 0 0
/dev/nvme0n1p2 /mnt/data btrfs rw,relatime 0 0
";
        let mounts = parse_proc_mounts(sample);
        assert_eq!(
            mounts,
            vec![
                (
                    OsString::from("/dev/nvme0n1p1"),
                    Path::from("/"),
                    String::from("ext4")
                ),
                (
                    OsString::from("/dev/nvme0n1p2"),
                    Path::from("/mnt/data"),
                    String::from("btrfs")
                ),
            ]
        );
    }

    #[test]
    fn test_parse_proc_mounts_skips_autofs_and_virtual() {
        let sample = "\
proc /proc proc rw,nosuid,nodev,noexec,relatime 0 0
sysfs /sys sysfs rw,nosuid,nodev,noexec,relatime 0 0
systemd-1 /mnt/nas autofs rw,relatime,fd=52,pgrp=1,timeout=0,minproto=5,maxproto=5,direct 0 0
/dev/nvme0n1p2 / ext4 rw,relatime 0 0
/dev/sda1 /media/My\\040Drive exfat rw,nosuid,nodev,relatime 0 0
nas:/export /mnt/active nfs4 rw,relatime 0 0
";
        let mounts = parse_proc_mounts(sample);
        assert_eq!(
            mounts,
            vec![
                (
                    OsString::from("/dev/nvme0n1p2"),
                    Path::from("/"),
                    String::from("ext4")
                ),
                (
                    OsString::from("/dev/sda1"),
                    Path::from("/media/My Drive"),
                    String::from("exfat")
                ),
                (
                    OsString::from("nas:/export"),
                    Path::from("/mnt/active"),
                    String::from("nfs4")
                ),
            ]
        );
    }

    #[test]
    #[cfg_attr(not(target_os = "linux"), ignore)]
    fn test_physical_device_name() {
        assert_eq!(
            DiskDevices::physical_device_name(OsStr::new("/dev/sda")),
            OsString::from("/dev/sda")
        );
        assert_eq!(
            DiskDevices::physical_device_name(OsStr::new("/dev/sda1")),
            OsString::from("/dev/sda")
        );
        assert_eq!(
            DiskDevices::physical_device_name(OsStr::new("/dev/hdc20")),
            OsString::from("/dev/hdc")
        );
        assert_eq!(
            DiskDevices::physical_device_name(OsStr::new("/dev/nvme0n1p3")),
            OsString::from("/dev/nvme0")
        );
        assert_eq!(
            DiskDevices::physical_device_name(OsStr::new("/dev/unknown")),
            OsString::from("/dev/unknown")
        );
    }
}
