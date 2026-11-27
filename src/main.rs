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
