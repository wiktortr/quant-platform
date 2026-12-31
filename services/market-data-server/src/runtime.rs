//! HTTP/1 listener with bounded connections, headers and graceful draining.
use crate::Config;
use crate::http::Application;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use std::{future::Future, sync::atomic::Ordering, time::Duration};
use tokio::{net::TcpListener, sync::watch, task::JoinSet};
pub async fn serve(
    listener: TcpListener,
    app: Application,
    shutdown: impl Future<Output = ()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let maximum = app.state.config.server.max_concurrent_requests as usize;
    let timeout = Duration::from_nanos(app.state.config.server.request_timeout.get());
    let drain = Duration::from_nanos(app.state.config.storage.shutdown_timeout.get());
    let router = app.router();
    let (stop, signal) = watch::channel(false);
    let mut tasks = JoinSet::new();
    tokio::pin!(shutdown);
    let mut listener_error = None;
    loop {
        tokio::select! {
            ()=&mut shutdown=>break,
            Some(_)=tasks.join_next(),if !tasks.is_empty()=>{},
            accepted=listener.accept()=>{let (socket,_)=match accepted {Ok(value)=>value,Err(error)=>{listener_error=Some(error);break;}};if tasks.len()>=maximum{drop(socket);continue;}
                let service=TowerToHyperService::new(router.clone());let mut signal=signal.clone();
                tasks.spawn(async move{
                    let mut builder=hyper::server::conn::http1::Builder::new();builder.max_buf_size(16384).header_read_timeout(timeout).timer(TokioTimer::new());
                    let connection=builder.serve_connection(TokioIo::new(socket),service);tokio::pin!(connection);
                    tokio::select!{_=&mut connection=>{},_=signal.changed()=>{connection.as_mut().graceful_shutdown();let _=tokio::time::timeout(drain,&mut connection).await;}}
                });
            }
        }
    }
    app.state.ready.store(false, Ordering::Release);
    let _ = stop.send(true);
    drop(listener);
    drop(router);
    while tasks.join_next().await.is_some() {}
    app.shutdown().await?;
    if let Some(error) = listener_error {
        return Err(error.into());
    }
    Ok(())
}
pub async fn run(
    config: Config,

    shutdown: impl Future<Output = ()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let host: std::net::IpAddr = config.server.host.parse()?;
    let port = u16::try_from(config.server.port)?;
    let settings = config.events.zeromq.clone();
    let mut listening: Option<TcpListener> = None;
    tokio::pin!(shutdown);
    let mut delay = 1;
    let app = loop {
        let cfg = config.clone();
        let startup = tokio::task::spawn_blocking(move || {
            Application::open(cfg, Some(market_metadata::Pool::new(10)?))
        });
        tokio::pin!(startup);
        let result = loop {
            if let Some(listener) = &listening {
                tokio::select! {
                    ()=&mut shutdown=>return Ok(()),
                    r=&mut startup=>break r?,
                    accepted=listener.accept()=>{startup_probe(accepted?.0).await;}
                }
            } else {
                tokio::select! {
                    ()=&mut shutdown=>return Ok(()),
                    r=&mut startup=>break r?,
                    ()=tokio::time::sleep(Duration::from_millis(250))=>{
                        listening=Some(TcpListener::bind((host,port)).await?);
                    }
                }
            }
        };
        match result {
            Ok(app) => break app,
            Err(_) => tracing::warn!("registry unavailable, waiting for verified metadata"),
        }
        if listening.is_none() {
            listening = Some(TcpListener::bind((host, port)).await?);
        }
        let listener = listening.as_ref().ok_or("listener")?;
        let retry = tokio::time::sleep(Duration::from_secs(delay));
        tokio::pin!(retry);
        loop {
            tokio::select! {
             ()=&mut shutdown=>return Ok(()),
             ()=&mut retry=>break,
             accepted=listener.accept()=>{startup_probe(accepted?.0).await;}
            }
        }
        delay = (delay * 2).min(15);
    };
    let publisher = crate::events::Publisher::start(settings, app.state.events.clone())?;
    app.state.engine.event_sink(Box::new(publisher))?;
    crate::http::metadata::monitor(&app.state);
    let _ingest = crate::http::ingest::start(&app.state)?;
    let listener = match listening {
        Some(l) => l,
        None => TcpListener::bind((host, port)).await?,
    };
    tracing::info!("REST listener ready");
    let result = serve(listener, app, shutdown).await;
    tracing::info!("REST listener stopped");
    result
}
async fn startup_probe(mut socket: tokio::net::TcpStream) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let _=tokio::time::timeout(Duration::from_millis(300),async{
 let mut b=[0;1024];
 let n=socket.read(&mut b).await?;
 let status=if b[..n].starts_with(b"GET /health/live "){"200 OK"}else{"503 Service Unavailable"};
 socket.write_all(format!("HTTP/1.1 {status}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{{}}").as_bytes()).await
 }).await;
}
pub async fn signal() {
    #[cfg(unix)]
    {
        if let Ok(mut term) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            tokio::select! {_=tokio::signal::ctrl_c()=>{},_=term.recv()=>{}}
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn stopped_listener_drains_owner_and_releases_the_data_root() {
        let root = tempfile::tempdir().unwrap();
        let mut config = Config::from_toml("", []).unwrap();
        config.storage.data_dir = root.path().to_str().unwrap().into();
        config.datasets.trades.retention.enabled = false;
        config.datasets.trades.compression.enabled = false;
        let app = Application::open(config, None).unwrap();
        assert!(matches!(
            market_storage::Registry::open(root.path(), 86_400_000_000_000),
            Err(market_storage::StorageError::Locked)
        ));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        serve(listener, app, async {}).await.unwrap();
        assert!(market_storage::Registry::open(root.path(), 86_400_000_000_000).is_ok());
    }
}
