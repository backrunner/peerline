use std::time::Duration;

pub(super) fn percent(done: u64, total: u64) -> u64 {
    // Show 100% only after the last byte, even for a very large archive.
    if total == 0 {
        return 0;
    }
    (u128::from(done.min(total)) * 100 / u128::from(total)) as u64
}

pub(super) fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 7] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"];
    let mut value = bytes as f64;
    let mut unit = 0usize;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

pub(super) fn file_count(count: usize) -> String {
    if count == 1 {
        "1 file".into()
    } else {
        format!("{count} files")
    }
}

pub(super) fn clock(duration: Duration) -> String {
    let secs = duration.as_secs();
    if secs >= 3600 {
        format!("{}:{:02}:{:02}", secs / 3600, secs / 60 % 60, secs % 60)
    } else {
        format!("{:02}:{:02}", secs / 60, secs % 60)
    }
}

pub(super) fn estimated_rate(
    elapsed: Duration,
    offset: u64,
    done: u64,
    total: u64,
) -> Option<(String, String)> {
    if elapsed < Duration::from_millis(500) || done <= offset || done >= total {
        return None;
    }
    let speed = (done - offset) as f64 / elapsed.as_secs_f64();
    let seconds = ((total - done) as f64 / speed).ceil() as u64;
    Some((
        format!("{}/s", format_bytes(speed as u64)),
        format!("ETA {}", clock(Duration::from_secs(seconds))),
    ))
}
