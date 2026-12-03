use clap::Parser;
use std::net::SocketAddr;
use std::path::PathBuf;
use xrpl_router::{config::Config, server};

#[derive(Parser)]
#[command(version, about = "Request router for xrpld live and range nodes")]
struct Args {
    /// Path to the TOML config file.
    #[arg(short, long, default_value = "router.toml")]
    config: PathBuf,
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "xrpl_router=info".into()),
        )
        .init();
    raise_open_files_limit();
    let args = Args::parse();
    let cfg = match Config::load(&args.config) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("config error: {e}");
            std::process::exit(2);
        }
    };
    let app = server::App::new(&cfg);
    app.start_pollers().await;
    let status = app.router.status();
    tracing::info!(
        "validated {}, live from {}, gaps {}",
        status["validated"],
        status["live_first"],
        status["gaps"]
    );
    let listener = match tokio::net::TcpListener::bind(&cfg.listen).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("cannot listen on {}: {e}", cfg.listen);
            std::process::exit(2);
        }
    };
    tracing::info!("listening on {}", cfg.listen);
    tokio::spawn(reload_on_change(app.clone(), args.config.clone()));
    let shutdown = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    axum::serve(
        listener,
        server::build(app).into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown)
    .await
    .expect("server");
}

/// Every WebSocket client holds two sockets (its own and the router's to a live node), so the usual
/// soft limit of 1024 open files stops the router at about 500 clients. Raise it to the hard limit.
fn raise_open_files_limit() {
    let mut l = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit/setrlimit only read and write the struct passed in.
    unsafe {
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut l) != 0 {
            return;
        }
        let was = l.rlim_cur;
        if was < l.rlim_max {
            l.rlim_cur = l.rlim_max;
            if libc::setrlimit(libc::RLIMIT_NOFILE, &l) == 0 {
                tracing::info!("open files limit raised from {was} to {}", l.rlim_cur);
            }
        }
        if l.rlim_cur < 65536 {
            tracing::warn!(
                "open files limit is {}: each WebSocket client needs two; raise LimitNOFILE / ulimit -n",
                l.rlim_cur
            );
        }
    }
}

/// Reload the nodes from the config file on SIGHUP, or when the file changes (checked every 5 s, so an
/// updated Kubernetes ConfigMap is picked up without a signal). A file that does not load leaves the
/// running configuration as it is.
async fn reload_on_change(app: std::sync::Arc<server::App>, path: PathBuf) {
    use tokio::signal::unix::{signal, SignalKind};
    let stamp = |p: &PathBuf| std::fs::metadata(p).and_then(|m| m.modified()).ok();
    let mut seen = stamp(&path);
    let mut hup = match signal(SignalKind::hangup()) {
        Ok(s) => Some(s),
        Err(e) => {
            tracing::warn!("no SIGHUP reload: {e}");
            None
        }
    };
    loop {
        let why = tokio::select! {
            _ = async { match hup.as_mut() { Some(h) => { h.recv().await; } None => std::future::pending().await } } => "SIGHUP",
            _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => {
                let now = stamp(&path);
                if now == seen {
                    continue;
                }
                seen = now;
                "config file changed"
            }
        };
        match Config::load(&path) {
            Ok(cfg) => match app.reload(&cfg).await {
                Ok(msg) => tracing::info!("reloaded ({why}): {msg}"),
                Err(e) => {
                    tracing::warn!("reload ({why}) refused, keeping the running configuration: {e}")
                }
            },
            Err(e) => {
                tracing::warn!("reload ({why}) failed, keeping the running configuration: {e}")
            }
        }
    }
}
