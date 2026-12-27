//! Time that cannot be set: how long ago something happened on this host, even if the
//! wall clock was changed or the host slept in between.
//!
//! Readings of [`elapsed`] by different processes may be compared only if [`domain`] is
//! the same for both. Whatever cannot be read or looks wrong is an error, never a
//! reason to fall back to the wall clock.
//!
//! Neither sees a virtual machine that is paused, or restored from a snapshot, by its
//! host.

use crate::{Error, Result};
use std::time::Duration;

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
compile_error!("no clock is known here that cannot be set and counts sleep");

/// Time that has passed since some fixed point. Setting the wall clock does not change
/// it, and time asleep counts, which `Instant` leaves out on both systems.
pub(crate) fn elapsed() -> Result<Duration> {
    #[cfg(target_os = "macos")]
    const CLOCK: libc::clockid_t = libc::CLOCK_MONOTONIC_RAW;
    #[cfg(target_os = "linux")]
    const CLOCK: libc::clockid_t = libc::CLOCK_BOOTTIME;
    let mut t = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `t` is a valid timespec that the call only writes to.
    if unsafe { libc::clock_gettime(CLOCK, &mut t) } != 0 {
        return Err(Error::Internal);
    }
    let seconds = u64::try_from(t.tv_sec).map_err(|_| Error::Internal)?;
    let nanos = u32::try_from(t.tv_nsec).map_err(|_| Error::Internal)?;
    Ok(Duration::new(seconds, nanos))
}

/// Names the fixed point of [`elapsed`]: the boot of this host. Another boot has
/// another name.
///
/// That macOS gives each boot a new `kern.bootsessionuuid` is observed, not documented.
/// If it did not, a reading taken before a reboot would usually lie in the future after
/// it, which callers must refuse. A strict sandbox hides the value, which is an error.
#[cfg(target_os = "macos")]
pub(crate) fn domain() -> Result<String> {
    let mut raw = [0u8; 64];
    let mut len = raw.len();
    // SAFETY: the name is a C string, and at most `len` bytes are written to `raw`.
    let failed = unsafe {
        libc::sysctlbyname(
            c"kern.bootsessionuuid".as_ptr(),
            raw.as_mut_ptr().cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if failed != 0 {
        return Err(Error::Internal);
    }
    let raw = raw.get(..len).ok_or(Error::Internal)?;
    let raw = raw.strip_suffix(b"\0").ok_or(Error::Internal)?;
    let raw = std::str::from_utf8(raw).map_err(|_| Error::Internal)?;
    Ok(format!("macos {}", boot_id(raw)?))
}

/// Names the fixed point of [`elapsed`]: the boot of this kernel, and the time
/// namespace, because each may shift the clock. Its offsets are part of the name since
/// the number of a namespace that is gone can be given to another.
///
/// Needs a kernel with time namespaces (5.6, `CONFIG_TIME_NS`) and a real procfs.
#[cfg(target_os = "linux")]
pub(crate) fn domain() -> Result<String> {
    use std::{fs::File, io::Read, os::fd::AsRawFd, os::unix::fs::MetadataExt};

    /// Open `path` only if it lies on the kernel's own file system `magic`.
    fn open(path: &str, magic: Option<u64>) -> Result<File> {
        let file = File::open(path)?;
        // SAFETY: all zeros is a valid statfs, which the call only writes to, and the
        // descriptor is open.
        let mut found: libc::statfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::fstatfs(file.as_raw_fd(), &mut found) } != 0
            || magic.is_none()
            || u64::try_from(found.f_type).ok() != magic
        {
            return Err(Error::Internal);
        }
        Ok(file)
    }
    let proc = u64::try_from(libc::PROC_SUPER_MAGIC).ok();
    let nsfs = u64::try_from(libc::NSFS_MAGIC).ok();
    let read = |path: &str| {
        let mut text = String::new();
        open(path, proc)?.take(256).read_to_string(&mut text)?;
        Ok::<_, Error>(text)
    };
    let namespace = |path: &str| {
        let found = open(path, nsfs)?.metadata()?;
        Ok::<_, Error>((found.dev(), found.ino()))
    };
    let own = namespace("/proc/self/ns/time")?;
    // The offsets are those that children get. They are this process's own only if it
    // has not prepared another namespace for them.
    if namespace("/proc/self/ns/time_for_children")? != own {
        return Err(Error::Internal);
    }
    linux_domain(
        &read("/proc/sys/kernel/random/boot_id")?,
        own,
        &read("/proc/self/timens_offsets")?,
    )
}

#[cfg(any(target_os = "linux", test))]
fn linux_domain(boot: &str, (dev, ino): (u64, u64), offsets: &str) -> Result<String> {
    let boot = boot_id(boot.strip_suffix('\n').unwrap_or(boot))?;
    let mut name = format!("linux {boot} {dev}:{ino}");
    let mut lines = offsets.lines();
    for clock in ["monotonic", "boottime"] {
        let mut words = lines.next().ok_or(Error::Internal)?.split_whitespace();
        if words.next() != Some(clock) {
            return Err(Error::Internal);
        }
        for _ in 0..2 {
            let number = words.next().ok_or(Error::Internal)?;
            let number: i64 = number.parse().map_err(|_| Error::Internal)?;
            name.push_str(&format!(" {number}"));
        }
        if words.next().is_some() {
            return Err(Error::Internal);
        }
    }
    if lines.next().is_some() {
        return Err(Error::Internal);
    }
    Ok(name)
}

/// `raw` in lower case if it is a UUID other than the empty one.
fn boot_id(raw: &str) -> Result<String> {
    let form = raw.len() == 36
        && raw.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        });
    if !form || raw.bytes().all(|b| matches!(b, b'0' | b'-')) {
        return Err(Error::Internal);
    }
    Ok(raw.to_ascii_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;

    const BOOT: &str = "171fbbaa-7347-4291-b9a0-69286f1c27b9";
    const NONE: &str = "monotonic           0         0\nboottime            0         0\n";

    #[test]
    fn this_host_is_supported() {
        let start = elapsed().unwrap();
        std::thread::sleep(Duration::from_millis(5));
        assert!(elapsed().unwrap() - start >= Duration::from_millis(5));
        let name = domain().unwrap();
        assert_eq!(domain().unwrap(), name);
        let other = std::thread::spawn(|| domain().unwrap());
        assert_eq!(other.join().unwrap(), name);
    }

    #[test]
    fn a_linux_domain_is_one_boot_and_one_time_namespace() {
        let name = |boot: &str, ns, offsets: &str| linux_domain(boot, ns, offsets);
        let first = name(&format!("{BOOT}\n"), (4, 7), NONE).unwrap();
        assert_eq!(first, format!("linux {BOOT} 4:7 0 0 0 0"));
        let boot = BOOT.replace('1', "2");
        let shifted = "monotonic 0 0\nboottime -5 1\n";
        for other in [
            name(&boot, (4, 7), NONE),
            name(BOOT, (4, 8), NONE),
            name(BOOT, (5, 7), NONE),
            name(BOOT, (4, 7), shifted),
        ] {
            assert_ne!(other.unwrap(), first);
        }
    }

    #[test]
    fn a_malformed_domain_is_refused() {
        let nil = "00000000-0000-0000-0000-000000000000";
        let long = format!("{BOOT}0");
        let spaced = format!("{BOOT}\n\n");
        for boot in [
            "",
            "\n",
            nil,
            &BOOT[1..],
            &long,
            &spaced,
            &BOOT.replace('-', "0"),
        ] {
            assert!(linux_domain(boot, (4, 7), NONE).is_err(), "{boot:?}");
        }
        for offsets in [
            "",
            "monotonic 0 0\n",
            "boottime 0 0\nmonotonic 0 0\n",
            "monotonic 0 0\nboottime 0\n",
            "monotonic 0 0\nboottime 0 x\n",
            "monotonic 0 0\nboottime 0 0 0\n",
            "monotonic 0 0\nboottime 0 0\nother 0 0\n",
        ] {
            assert!(linux_domain(BOOT, (4, 7), offsets).is_err(), "{offsets:?}");
        }
    }
}
