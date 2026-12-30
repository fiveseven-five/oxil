//! Per-seat public listeners and byte-stream proxying to woken children.

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use crate::http::write_error_response;
use crate::supervisor::Supervisor;

/// Accepts public connections for one seat and forwards them to its child.
pub(crate) fn serve_seat(supervisor: &Arc<Supervisor>, index: usize, listener: &TcpListener) {
    loop {
        match listener.accept() {
            Ok((stream, _peer)) => {
                let sup = Arc::clone(supervisor);
                let spawned = thread::Builder::new()
                    .name(format!("oxil-fleet-proxy-{index}"))
                    .spawn(move || handle_connection(&sup, index, stream));
                if let Err(error) = spawned {
                    eprintln!("fleet: cannot spawn proxy thread: {error}");
                }
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => {
                eprintln!("fleet: accept error on seat {index}: {error}");
                thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

fn handle_connection(supervisor: &Arc<Supervisor>, index: usize, mut client: TcpStream) {
    let _ = client.set_nodelay(true);
    let port = match supervisor.ensure_running(index) {
        Ok(port) => port,
        Err(error) => {
            write_error_response(&mut client, 503, "Service Unavailable", &error.to_string());
            return;
        }
    };
    let outcome = forward(supervisor, index, client, port);
    supervisor.mark_idle(index);
    if let Err(error) = outcome {
        eprintln!(
            "fleet: seat {} proxy error: {error}",
            supervisor.label(index)
        );
    }
}

fn forward(
    supervisor: &Arc<Supervisor>,
    index: usize,
    mut client: TcpStream,
    child_port: u16,
) -> std::io::Result<()> {
    let upstream = match TcpStream::connect(("127.0.0.1", child_port)) {
        Ok(stream) => stream,
        Err(error) => {
            write_error_response(
                &mut client,
                502,
                "Bad Gateway",
                &format!("seat child refused the connection: {error}"),
            );
            return Ok(());
        }
    };
    let _ = upstream.set_nodelay(true);
    let client_reader = client.try_clone()?;
    let upstream_writer = upstream.try_clone()?;
    let sup = Arc::clone(supervisor);
    let outbound = thread::Builder::new()
        .name(format!("oxil-fleet-up-{index}"))
        .spawn(move || copy_loop(&sup, index, client_reader, upstream_writer))?;
    copy_loop(supervisor, index, upstream, client)?;
    let _ = outbound.join();
    Ok(())
}

fn copy_loop(
    supervisor: &Arc<Supervisor>,
    index: usize,
    mut reader: TcpStream,
    mut writer: TcpStream,
) -> std::io::Result<()> {
    let mut buffer = [0u8; 16 * 1024];
    loop {
        match reader.read(&mut buffer) {
            Ok(0) => {
                let _ = writer.shutdown(Shutdown::Write);
                return Ok(());
            }
            Ok(count) => {
                supervisor.touch(index);
                let chunk = buffer.get(..count).unwrap_or(&[]);
                if writer.write_all(chunk).is_err() {
                    let _ = writer.shutdown(Shutdown::Write);
                    return Ok(());
                }
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => {
                let _ = writer.shutdown(Shutdown::Write);
                return Err(error);
            }
        }
    }
}
