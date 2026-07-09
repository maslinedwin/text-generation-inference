/// Process monitoring utilities for event-driven shutdown
///
/// This module provides abstractions for monitoring child processes without
/// relying on inefficient polling loops. Instead, monitoring threads watch
/// process state and signal changes via channels.

use std::io;
use std::process::{Child, ExitStatus};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

/// Spawns a monitoring thread that watches for process exit and sends the exit status via a channel.
///
/// # Arguments
/// * `mut child` - The child process to monitor
/// * `timeout` - Optional timeout after which monitoring stops
///
/// # Returns
/// An `mpsc::Receiver<io::Result<ExitStatus>>` that receives the exit status when the process exits
///
/// # Example
/// ```ignore
/// let child = Command::new("some_process").spawn()?;
/// let exit_rx = spawn_exit_monitor(child, None);
/// match exit_rx.recv() {
///     Ok(Ok(status)) => println!("Process exited with status: {}", status),
///     Ok(Err(e)) => println!("Error monitoring process: {}", e),
///     Err(_) => println!("Monitor thread died"),
/// }
/// ```
pub fn spawn_exit_monitor(
    mut child: Child,
    timeout: Option<Duration>,
) -> mpsc::Receiver<io::Result<ExitStatus>> {
    let (tx, rx) = mpsc::channel();

    thread::spawn(move || {
        let start = std::time::Instant::now();

        loop {
            match child.try_wait() {
                Ok(Some(status)) => {
                    let _ = tx.send(Ok(status));
                    break;
                }
                Ok(None) => {
                    // Process still running
                    if let Some(timeout_duration) = timeout {
                        if start.elapsed() > timeout_duration {
                            let _ = tx.send(Err(io::Error::new(
                                io::ErrorKind::TimedOut,
                                "Process monitoring timeout",
                            )));
                            break;
                        }
                    }
                    thread::sleep(Duration::from_millis(10));
                }
                Err(e) => {
                    let _ = tx.send(Err(e));
                    break;
                }
            }
        }
    });

    rx
}

/// Spawns a thread that signals after a specified duration.
///
/// # Arguments
/// * `duration` - Time to wait before signaling
///
/// # Returns
/// An `mpsc::Receiver<()>` that receives a signal after the duration elapses
///
/// # Example
/// ```ignore
/// let timeout_rx = spawn_timeout(Duration::from_secs(5));
/// match timeout_rx.recv_timeout(Duration::from_secs(10)) {
///     Ok(_) => println!("Timeout fired"),
///     Err(mpsc::RecvTimeoutError::Timeout) => println!("Didn't fire in 10s"),
///     Err(mpsc::RecvTimeoutError::Disconnected) => println!("Channel closed"),
/// }
/// ```
pub fn spawn_timeout(duration: Duration) -> mpsc::Receiver<()> {
    let (tx, rx) = mpsc::channel();

    thread::spawn(move || {
        thread::sleep(duration);
        let _ = tx.send(());
    });

    rx
}

/// Spawns a thread that monitors a condition (via callback) and signals when it changes.
///
/// Useful for monitoring atomic bools or file existence without continuous polling.
///
/// # Arguments
/// * `check_interval` - How often to check the condition
/// * `callback` - Closure that returns true when the monitored condition is met
///
/// # Returns
/// An `mpsc::Receiver<()>` that receives a signal when the condition is first met
///
/// # Example
/// ```ignore
/// let running = Arc::new(AtomicBool::new(true));
/// let r = running.clone();
/// let shutdown_rx = spawn_condition_monitor(
///     Duration::from_millis(50),
///     move || !r.load(Ordering::SeqCst),
/// );
/// // Will signal when running becomes false
/// shutdown_rx.recv();
/// ```
pub fn spawn_condition_monitor<F>(
    check_interval: Duration,
    callback: F,
) -> mpsc::Receiver<()>
where
    F: Fn() -> bool + Send + 'static,
{
    let (tx, rx) = mpsc::channel();

    thread::spawn(move || {
        while !callback() {
            thread::sleep(check_interval);
        }
        let _ = tx.send(());
    });

    rx
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;
    use std::time::Instant;

    #[test]
    fn test_exit_monitor_success() {
        let child = Command::new("true").spawn().unwrap();
        let exit_rx = spawn_exit_monitor(child, None);

        match exit_rx.recv_timeout(Duration::from_secs(5)) {
            Ok(Ok(status)) => assert!(status.success()),
            other => panic!("Unexpected result: {:?}", other),
        }
    }

    #[test]
    fn test_exit_monitor_failure() {
        let child = Command::new("false").spawn().unwrap();
        let exit_rx = spawn_exit_monitor(child, None);

        match exit_rx.recv_timeout(Duration::from_secs(5)) {
            Ok(Ok(status)) => assert!(!status.success()),
            other => panic!("Unexpected result: {:?}", other),
        }
    }

    #[test]
    fn test_timeout_fires() {
        let timeout_rx = spawn_timeout(Duration::from_millis(50));
        let start = Instant::now();

        timeout_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let elapsed = start.elapsed();

        // Should be close to 50ms, allow some variance
        assert!(elapsed > Duration::from_millis(40));
        assert!(elapsed < Duration::from_millis(200));
    }

    #[test]
    fn test_condition_monitor() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;

        let flag = Arc::new(AtomicBool::new(false));
        let flag_clone = flag.clone();

        let monitor_rx = spawn_condition_monitor(Duration::from_millis(10), move || {
            flag_clone.load(Ordering::SeqCst)
        });

        // Give the monitor thread time to start
        thread::sleep(Duration::from_millis(20));

        // Set the condition
        flag.store(true, Ordering::SeqCst);

        // Should receive the signal
        assert!(monitor_rx.recv_timeout(Duration::from_secs(5)).is_ok());
    }
}
