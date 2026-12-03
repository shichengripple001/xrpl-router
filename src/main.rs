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
