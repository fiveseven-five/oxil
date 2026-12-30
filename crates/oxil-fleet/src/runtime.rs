//! Fleet supervisor entry point, public listeners, and idle reapers.

use std::sync::Arc;
use std::time::Duration;

use crate::error::{FleetError, io_error};
use crate::plan::FleetPlan;
use crate::process::RunOptions;
use crate::scheduler::{poll_interval_secs, should_reap};
use crate::supervisor::{Phase, Supervisor, now_secs};

/// Runs the fleet supervisor in the foreground until the process is stopped.
///
/// Binds every seat's public port, starts one idle reaper thread per
/// reapable seat, and serves wake-on-demand proxy listeners.
pub fn run(plan: &FleetPlan, options: RunOptions) -> Result<(), FleetError> {
    if !options.server_bin.is_file() {
        return Err(FleetError::Message(format!(
            "oxil-server binary not found at {}",
            options.server_bin.display()
        )));
    }
    let supervisor = Supervisor::new(plan, options)?;
    let mut listeners = Vec::new();
    for (index, seat) in supervisor.seat_cfgs.iter().enumerate() {
        let address = format!("{}:{}", supervisor.options.bind_host, seat.port);
        let listener = std::net::TcpListener::bind(&address)
            .map_err(|err| io_error(format!("cannot bind {address}"), err))?;
        listeners.push((index, listener));
    }
    for (index, seat) in supervisor.seat_cfgs.iter().enumerate() {
        if seat.idle_timeout == 0 {
            continue;
        }
        let sup = Arc::clone(&supervisor);
        let _ = std::thread::Builder::new()
            .name(format!("oxil-fleet-reaper-{index}"))
            .spawn(move || reap_loop(&sup, index));
    }
    let mut handles = Vec::new();
    for (index, listener) in listeners {
        println!(
            "fleet: seat {} listening on {}:{}",
            supervisor.label(index),
            supervisor.options.bind_host,
            supervisor.seat_cfgs.get(index).map_or(0, |seat| seat.port)
        );
        let sup = Arc::clone(&supervisor);
        let handle = std::thread::Builder::new()
            .name(format!("oxil-fleet-listen-{index}"))
            .spawn(move || crate::proxy::serve_seat(&sup, index, &listener))
            .map_err(|err| io_error("cannot start listener thread", err))?;
        handles.push(handle);
    }
    println!(
        "fleet: supervising {} seat(s); press Ctrl+C to stop",
        handles.len()
    );
    for handle in handles {
        let _ = handle.join();
    }
    Ok(())
}

fn reap_loop(supervisor: &Arc<Supervisor>, index: usize) {
    let Some(cfg) = supervisor.seat_cfgs.get(index) else {
        return;
    };
    let timeout = cfg.idle_timeout;
    let step = poll_interval_secs(timeout);
    if step == 0 {
        return;
    }
    loop {
        std::thread::sleep(Duration::from_secs(step));
        let now = now_secs();
        let child = {
            let mut state = supervisor.lock_state();
            let Some(runtime) = state.seats.get_mut(index) else {
                return;
            };
            if runtime.phase != Phase::Running {
                continue;
            }
            let last_active = supervisor.last_active_secs(index);
            if !should_reap(now, last_active, timeout, runtime.busy) {
                continue;
            }
            runtime.phase = Phase::Reaping;
            runtime.internal_port = None;
            runtime.child.take()
        };
        if let Some(child) = child {
            crate::process::stop_child(child);
        }
        {
            let mut state = supervisor.lock_state();
            if let Some(runtime) = state.seats.get_mut(index)
                && runtime.phase == Phase::Reaping
            {
                runtime.phase = Phase::Sleeping;
            }
        }
        supervisor.notify_seat(index);
    }
}
