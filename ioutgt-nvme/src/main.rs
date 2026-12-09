//! ioutgt-nvme — io_uring-based NVMe target binary (NVMe/TCP or NVMe/RDMA).
//!
//! Runs on the shared `ioutgt::harness` queue-thread pool (admin thread + N IO
//! threads, CPU-pinned), with the runtime control socket (`ctl`/`list`/`stat`
//! served by the harness with the NVMe ops). `--transport` picks the wire
//! transport; TCP-only knobs (digests, `--send-zc`, `--recv-buf-mb`) are
//! rejected with RDMA.

use ioutgt::harness::client::ctl;
use ioutgt_nvme::client::{list_target, stat_target};
use ioutgt_nvme::config;

use clap::{Parser, Subcommand, ValueEnum};

/// Wire transport the target serves.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Transport {
    /// NVMe/TCP.
    Tcp,
    /// NVMe/RDMA (RoCE / InfiniBand); needs the `rdma` build feature.
    Rdma,
}

#[derive(Parser, Debug)]
#[command(version, about = "io_uring-based NVMe target (TCP or RDMA)")]
struct Args {
    /// Transport to serve.
    #[arg(long, value_enum, default_value_t = Transport::Tcp)]
    transport: Transport,

    /// nvmetcli-format JSON config (kernel nvmet's save/restore
    /// schema). Its port of the selected transport supplies the listen address and
    /// subsystems, replacing --listen/--subsys-nqn/--backend; the
    /// engine flags below still apply.
    #[arg(long)]
    config: Option<std::path::PathBuf>,

    /// Listen address.
    #[arg(long, default_value = "0.0.0.0:4420")]
    listen: std::net::SocketAddr,

    /// Number of IO queue threads.
    #[arg(long, default_value_t = 2)]
    io_threads: usize,

    /// Refuse header digest negotiation (tcp only).
    #[arg(long)]
    no_hdgst: bool,

    /// Refuse data digest negotiation (tcp only).
    #[arg(long)]
    no_ddgst: bool,

    /// Disable topology-aware IO thread pinning (on by default).
    #[arg(long)]
    no_pin: bool,

    /// Zero-copy sends (SENDMSG_ZC), gating buffer reuse on the
    /// kernel's notification CQE. Experimental: loopback always
    /// copies; a real NIC is needed for any benefit. tcp only.
    #[arg(long)]
    send_zc: bool,

    /// Max IO queue depth in entries advertised to the host (MAXCMD);
    /// the host uses min(its queue-size, this). The admin queue is
    /// unaffected. Capped at CAP.MQES (256).
    #[arg(long, default_value_t = 128, value_parser = clap::value_parser!(u16).range(2..=256))]
    io_queue_size: u16,

    /// Per-IO-queue data-buffer pool size in MiB. Slots lease their
    /// read/write buffers from this shared arena on demand (4 KiB grain);
    /// deliberately smaller than depth × MDTS. Default 8 MiB.
    #[arg(long, default_value_t = ioutgt::engine::pool::DEFAULT_POOL_MB)]
    queue_buf_mb: usize,

    /// Per-CONNECTION receive-ring size in MiB for zero-copy receive; 0 = off
    /// (classic per-recv scratch). Each ring-enabled connection allocates its
    /// own ring, so memory scales as (connections × this). Default 0. tcp only.
    #[arg(long, default_value_t = 0)]
    recv_buf_mb: usize,

    /// Tear the queue-thread pool down after this many seconds with zero
    /// active connections, respawning it on the next connect; 0 keeps the
    /// pool alive for the process lifetime once spawned.
    #[arg(long, default_value_t = 30)]
    idle_teardown_secs: u64,

    /// NVM subsystem NQN.
    #[arg(long, default_value = "nqn.2026-06.io.ioutgt:test")]
    subsys_nqn: String,

    /// Memory/null-backend namespace size in MiB.
    #[arg(long, default_value_t = 64)]
    mem_size_mb: u64,

    /// Namespace backend: memory, null, or a file/blockdev path.
    #[arg(long, default_value = "memory")]
    backend: String,

    /// Busy-poll RDMA completions on the IO queue threads instead of sleeping
    /// on comp-channel events, in exchange for per-IO latency (SPDK-style).
    /// Adaptive: a thread spins only while its queue has commands in flight
    /// and sleeps event-driven when idle. Ignored by tcp.
    #[arg(long)]
    poll: bool,

    /// Unix socket path for the runtime control API. Also honored by the
    /// client subcommands (`ctl`/`list`/`stat`) when their `--socket` is not
    /// given.
    #[arg(long)]
    control_socket: Option<std::path::PathBuf>,

    #[command(subcommand)]
    command: Option<Command>,
}

/// Default control-socket path, shared by the target and every
/// ctl-style subcommand so out of the box the clients dial the socket
/// the server actually binds: `$XDG_RUNTIME_DIR/ioutgt.sock` (tcp) or
/// `ioutgt-rdma.sock` (rdma) — a per-user 0700 directory, no squatting, no
/// cross-user access — falling back to `/tmp/` where XDG_RUNTIME_DIR is unset.
fn default_control_socket(transport: Transport) -> std::path::PathBuf {
    let name = match transport {
        Transport::Tcp => "ioutgt.sock",
        Transport::Rdma => "ioutgt-rdma.sock",
    };
    match std::env::var_os("XDG_RUNTIME_DIR") {
        Some(dir) if !dir.is_empty() => std::path::Path::new(&dir).join(name),
        _ => std::path::Path::new("/tmp").join(name),
    }
}

/// Reject flags that only make sense for TCP when serving RDMA (exit 2, the
/// clap usage-error code), and RDMA itself when built without the feature.
/// Server path only: a client subcommand needs just a socket path, and
/// `--transport` there only picks the default one.
fn validate(args: &Args) {
    if args.transport != Transport::Rdma {
        return;
    }
    let tcp_only = [
        ("--send-zc", args.send_zc),
        ("--no-hdgst", args.no_hdgst),
        ("--no-ddgst", args.no_ddgst),
        ("--recv-buf-mb", args.recv_buf_mb != 0),
    ];
    for (flag, set) in tcp_only {
        if set {
            eprintln!("error: {flag} applies only to --transport tcp");
            std::process::exit(2);
        }
    }
    #[cfg(not(feature = "rdma"))]
    {
        eprintln!("error: built without the `rdma` feature");
        std::process::exit(2);
    }
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Send one JSON request to a running target's control socket.
    Ctl {
        /// Control socket path (defaults to `--control-socket`, then the
        /// per-user default path).
        #[arg(long)]
        socket: Option<std::path::PathBuf>,
        /// Request JSON, e.g. '{"op":"LIST_NAMESPACE"}'.
        request: String,
    },
    /// List the target: port inventory plus live controllers
    /// (queues, threads, namespaces).
    #[command(alias = "list-ctrl")]
    List {
        /// Control socket path (defaults to `--control-socket`, then the
        /// per-user default path).
        #[arg(long)]
        socket: Option<std::path::PathBuf>,
    },
    /// Per-thread ring and per-queue IO counters from a running target.
    Stat {
        /// Control socket path (defaults to `--control-socket`, then the
        /// per-user default path).
        #[arg(long)]
        socket: Option<std::path::PathBuf>,
        /// Repeat every N seconds, printing per-interval rates.
        #[arg(short, long, value_parser = clap::value_parser!(u64).range(1..))]
        interval: Option<u64>,
        /// Zero all counters after printing this (final) snapshot.
        #[arg(long, conflicts_with = "interval")]
        clear: bool,
    },
}

fn main() -> std::io::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let args = Args::parse();
    if let Some(command) = &args.command {
        // A client's socket: its own --socket, else the top-level
        // --control-socket, else the per-user default — so
        // `<bin> --control-socket X stat` reaches the same path a server
        // started with `--control-socket X` is serving.
        let sock = |own: &Option<std::path::PathBuf>| {
            own.clone()
                .or_else(|| args.control_socket.clone())
                .unwrap_or_else(|| default_control_socket(args.transport))
        };
        match command {
            Command::Ctl { socket, request } => {
                // The harness reports the server verdict; ending the
                // process on it is the binary's call, not the library's.
                return if ctl(&sock(socket), request)? {
                    Ok(())
                } else {
                    std::process::exit(1)
                };
            }
            Command::List { socket } => {
                return if list_target(&sock(socket))? {
                    Ok(())
                } else {
                    std::process::exit(1)
                };
            }
            Command::Stat {
                socket,
                interval,
                clear,
            } => return stat_target(&sock(socket), *interval, *clear),
        }
    }
    validate(&args);

    let mut cfg = config::single_memory(&args.subsys_nqn, args.mem_size_mb);
    cfg.listen = args.listen;
    cfg.io_threads = args.io_threads;
    cfg.pin_threads = !args.no_pin;
    cfg.queue_buf_bytes = args.queue_buf_mb.saturating_mul(1024 * 1024);
    cfg.idle_teardown = (args.idle_teardown_secs != 0)
        .then(|| std::time::Duration::from_secs(args.idle_teardown_secs));
    cfg.control_socket = Some(
        args.control_socket
            .unwrap_or_else(|| default_control_socket(args.transport)),
    );
    cfg.proto.allow_hdgst = !args.no_hdgst;
    cfg.proto.allow_ddgst = !args.no_ddgst;
    cfg.proto.send_zc = args.send_zc;
    cfg.proto.poll = args.poll;
    cfg.proto.io_queue_size = args.io_queue_size;
    cfg.proto.recv_buf_bytes = args.recv_buf_mb.saturating_mul(1024 * 1024);
    cfg.proto.subsystems[0].namespaces[0].backend = match args.backend.as_str() {
        "memory" => ioutgt::control::config::BackendConfig::Memory {
            size_mb: args.mem_size_mb,
        },
        "null" => ioutgt::control::config::BackendConfig::Null {
            size_mb: args.mem_size_mb,
        },
        path => ioutgt::control::config::BackendConfig::File { path: path.into() },
    };
    // The config file owns the target model (listen + subsystems,
    // replacing the flag-built ones); engine flags above still apply.
    if let Some(path) = &args.config {
        let transport_type = match args.transport {
            Transport::Tcp => ioutgt_nvme::subsystem::TransportType::Tcp,
            Transport::Rdma => ioutgt_nvme::subsystem::TransportType::Rdma,
        };
        config::apply_file(&mut cfg, path, transport_type)?;
    }
    let (addr, name) = match args.transport {
        Transport::Tcp => (ioutgt_nvme::tcp::spawn_target(cfg)?, "ioutgt"),
        #[cfg(feature = "rdma")]
        Transport::Rdma => (ioutgt_nvme::rdma::spawn_target(cfg)?, "ioutgt-nvme-rdma"),
        // `validate` exits before we get here without the feature.
        #[cfg(not(feature = "rdma"))]
        Transport::Rdma => unreachable!("rejected by validate"),
    };
    ioutgt::harness::announce_listening(name, addr);
    // The target runs on its own threads; park the main thread.
    loop {
        std::thread::park();
    }
}
