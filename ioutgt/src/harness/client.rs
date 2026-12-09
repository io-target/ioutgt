//! Shared control-socket client pieces for a target binary's `ctl`-style
//! subcommands: the raw request round trip, the protocol-neutral `ctl`
//! passthrough, and CPU-placement rendering. Protocol-specific renderers
//! (e.g. NVMe's `list`/`stat`) live with their protocol and build on these.

use std::io::{BufRead, BufReader, Write};

/// Send one request line over the control socket; return the raw
/// response line (trailing newline stripped).
pub fn ctl_request(socket: &std::path::Path, request: &str) -> std::io::Result<String> {
    let mut stream = std::os::unix::net::UnixStream::connect(socket)?;
    stream.write_all(request.as_bytes())?;
    stream.write_all(b"\n")?;
    let mut response = String::new();
    BufReader::new(&stream).read_line(&mut response)?;
    response.truncate(response.trim_end().len());
    Ok(response)
}

/// `ctl`: forward one JSON request verbatim and echo the raw response
/// line.
///
/// Returns whether the server said `"ok": true`; the caller decides what
/// a `false` means for its exit status. A library must not end the
/// process on its caller's behalf.
pub fn ctl(socket: &std::path::Path, request: &str) -> std::io::Result<bool> {
    // Validate locally for a friendlier error than the server echo.
    serde_json::from_str::<serde_json::Value>(request)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    let response = ctl_request(socket, request)?;
    println!("{response}");
    let parsed = serde_json::from_str::<serde_json::Value>(&response)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    Ok(parsed.get("ok").and_then(serde_json::Value::as_bool) == Some(true))
}

/// Expand a kernel cpulist (`"0-1,32-33"`) into individual CPU ids.
pub fn expand_cpulist(s: &str) -> Vec<u32> {
    let mut cpus = Vec::new();
    for part in s.split(',') {
        match part.split_once('-') {
            Some((a, b)) => {
                if let (Ok(a), Ok(b)) = (a.trim().parse::<u32>(), b.trim().parse::<u32>()) {
                    cpus.extend(a..=b);
                }
            }
            None => {
                if let Ok(c) = part.trim().parse::<u32>() {
                    cpus.push(c);
                }
            }
        }
    }
    cpus
}

/// Render a queue thread's CPU placement: the full online `group` (all CPUs the
/// thread may use), with the `active` (pinned) CPU bracketed. Falls back to just
/// `active` when the group is unknown/unpinned (`"*"`).
pub fn render_cpu_group(group: &str, active: &str) -> String {
    if group == "*" || group.is_empty() {
        return active.to_owned();
    }
    let act = active.parse::<u32>().ok();
    expand_cpulist(group)
        .into_iter()
        .map(|c| {
            if Some(c) == act {
                format!("[{c}]")
            } else {
                c.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

#[cfg(test)]
mod tests {
    #[test]
    fn render_cpu_group_marks_active() {
        // Full group dumped, active CPU bracketed.
        assert_eq!(super::render_cpu_group("0-1,32-33", "32"), "0,1,[32],33");
        assert_eq!(super::render_cpu_group("12", "12"), "[12]");
        // Unknown/unpinned group falls back to just the active CPU.
        assert_eq!(super::render_cpu_group("*", "3"), "3");
        assert_eq!(super::render_cpu_group("*", "*"), "*");
    }
}
