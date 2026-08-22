use api::route::note::build_note_routers;
use std::net::{Ipv4Addr, SocketAddrV4};

use axum::Router;
use registry::AppRegistry;
use tokio::net::TcpListener;
use tower_http::services::ServeDir;

use anyhow::Result;

fn main() -> Result<()> {
    dotenvy::dotenv()?;
    tracing_subscriber::fmt::init();
    bootstrap()
}

#[tokio::main]
async fn bootstrap() -> Result<()> {
    let registry = AppRegistry::new();
    let app = Router::new()
        .merge(build_note_routers())
        .fallback_service(ServeDir::new("static"))
        .with_state(registry);
    let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 8080);
    let listener = TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}
