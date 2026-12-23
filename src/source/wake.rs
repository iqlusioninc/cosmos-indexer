//! File notifications are wake-ups only. Always scan and sort the complete
//! directory before publishing, including after overflow or a missed event.
use std::{path::Path, time::Duration};

#[cfg(target_os = "linux")]
use {
    rustix::fs::inotify::{self, CreateFlags, WatchFlags},
    std::{io, os::fd::OwnedFd},
    tokio::io::{Interest, unix::AsyncFd},
};

pub struct SpoolWake {
    #[cfg(target_os = "linux")]
    descriptor: Option<AsyncFd<OwnedFd>>,
}

impl SpoolWake {
    /// Register before the first scan. Files arriving between the empty
    /// scan and the await will already have queued a notification.
    pub fn new(path: &Path) -> Self {
        #[cfg(not(target_os = "linux"))]
        let _ = path;
        Self {
            #[cfg(target_os = "linux")]
            descriptor: watch(path).ok(),
        }
    }
    pub async fn wait(&mut self) {
        #[cfg(target_os = "linux")]
        if let Some(fd) = &self.descriptor {
            // Both hard links and renames publish immutable files. We never
            // trust or parse a filename from the notification buffer.
            match tokio::time::timeout(Duration::from_millis(100), changed(fd)).await {
                Ok(Err(_)) => self.descriptor = None,
                Ok(Ok(())) | Err(_) => return,
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[cfg(target_os = "linux")]
fn watch(path: &Path) -> io::Result<AsyncFd<OwnedFd>> {
    let fd = inotify::init(CreateFlags::NONBLOCK | CreateFlags::CLOEXEC)?;
    inotify::add_watch(
        &fd,
        path,
        WatchFlags::CREATE | WatchFlags::MOVED_TO | WatchFlags::ONLYDIR | WatchFlags::DONT_FOLLOW,
    )?;
    // SAFETY: The private AsyncFd owns the freshly opened, nonblocking
    // descriptor until drop. The only access below borrows it for read.
    Ok(unsafe { AsyncFd::register_with_interest(fd, Interest::READABLE) }?)
}
#[cfg(target_os = "linux")]
async fn changed(fd: &AsyncFd<OwnedFd>) -> io::Result<()> {
    let mut events = [0u8; 4096];
    let n = fd
        .async_io(Interest::READABLE, |file| {
            rustix::io::read(file, &mut events[..]).map_err(io::Error::from)
        })
        .await?;
    if n == 0 {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn observes_publication_between_scan_and_wait() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("spool");
        assert!(SpoolWake::new(&path).descriptor.is_none());
        std::fs::create_dir(&path)?;
        let fd = watch(&path)?;
        let file = tmp.path().join("complete");
        std::fs::write(&file, b"data")?;
        assert_eq!(std::fs::read_dir(&path)?.count(), 0);
        std::fs::hard_link(&file, path.join("1.json"))?;
        tokio::time::timeout(Duration::from_secs(1), changed(&fd)).await??;
        std::fs::rename(file, path.join("2.json"))?;
        tokio::time::timeout(Duration::from_secs(1), changed(&fd)).await??;
        assert_eq!(std::fs::read_dir(&path)?.count(), 2);
        Ok(())
    }
}
