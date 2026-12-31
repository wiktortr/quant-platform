use market_client::{Client, ClientConfig, ClientError, TradeQuery};
use market_data_server::{Config, http::Application};
use market_protocol::{Decimal, RegisterInstrument, Side, TradeRecord, WriteTrades};
use std::time::Duration;
fn config(root: &std::path::Path) -> Config {
    let mut c = Config::from_toml(
        r#"
[server]
max_batch_rows=100
max_query_rows=100
default_query_rows=10
max_concurrent_queries=2
max_concurrent_requests=8
max_request_bytes=65536
max_response_bytes=262144
max_inspection_items=10
[storage]
memory_budget_mb=48
maintenance_memory_reserve_mb=12
max_active_buffers=2
[datasets.trades.buffer]
max_size_mb=1
max_rows=10
[datasets.trades.segment]
block_rows=2
[datasets.trades.compression]
enabled=false
[datasets.trades.retention]
enabled=false
"#,
        [],
    )
    .unwrap();
    c.storage.data_dir = root.to_str().unwrap().into();
    c
}
fn registration() -> RegisterInstrument {
    RegisterInstrument {
        uuid: "019b2a1c-7f10-7000-8000-123456789abc".into(),
        price_scale: 8,
        quantity_scale: 6,
    }
}
fn row(ts: i64) -> TradeRecord {
    TradeRecord {
        trade_type: None,
        alias: None,
        sequence_id: None,
        exchange_ts: Decimal(ts),
        receive_ts: Decimal(i64::MAX),
        price: Decimal(i64::MIN),
        quantity: Decimal(i64::MAX),
        side: Side::Unknown,
        trade_id: format!("ą-{ts}"),
    }
}
fn client(base: String, limit: usize) -> Client {
    Client::new(ClientConfig {
        base_url: base,

        timeout: Duration::from_secs(5),
        max_request_bytes: 65536,
        max_response_bytes: limit,
        max_concurrent_requests: 2,
    })
    .unwrap()
}
#[tokio::test]
async fn real_http_client_roundtrip_inspection_metrics_and_shutdown_restart() {
    let root = tempfile::tempdir().unwrap();
    let c = config(root.path());
    let app = Application::open(c.clone(), None).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(market_data_server::runtime::serve(listener, app, async {
        let _ = shutdown.await;
    }));
    let sdk = client(base.clone(), 262144);
    let id: market_types::InstrumentId = registration().uuid.parse().unwrap();
    assert!(sdk.instruments(10, None).await.is_ok());
    assert_eq!(
        sdk.register_instrument(&registration()).await.unwrap(),
        registration()
    );
    assert_eq!(sdk.instrument(id).await.unwrap(), registration());
    assert_eq!(sdk.instruments(10, None).await.unwrap().items.len(), 1);
    sdk.write_trades(&WriteTrades {
        instrument_id: id.to_string(),
        trades: vec![row(2), row(1), row(1)],
    })
    .await
    .unwrap();
    let mut query = TradeQuery {
        from: 0,
        to: 3,
        columns: None,
        limit: 2,
        cursor: None,
    };
    let page = sdk.trades(id, &query).await.unwrap();
    assert_eq!(page.count, 2);
    assert_eq!(page.trades[0].price, Some(Decimal(i64::MIN)));
    query.cursor = page.next_cursor;
    assert_eq!(sdk.trades(id, &query).await.unwrap().count, 1);
    sdk.flush(Some(id)).await.unwrap();
    assert!(matches!(
        sdk.trades(id, &query).await,
        Err(ClientError::Api { status: 409, .. })
    ));
    let stats = sdk.inspect(&["storage", "stats"], &[]).await.unwrap();
    assert_eq!(stats["committed_rows"], "3");
    assert_eq!(
        sdk.inspect(&["storage", "trades", &id.to_string(), "partitions"], &[])
            .await
            .unwrap()["items"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert!(
        sdk.metrics()
            .await
            .unwrap()
            .contains("mdse_accepted_trades_total 3")
    );
    assert_eq!(sdk.health(true).await.unwrap()["status"], "ready");
    assert_eq!(sdk.openapi().await.unwrap()["openapi"], "3.1.0");
    let tiny = client(base, 8);
    assert!(matches!(
        tiny.instruments(10, None).await,
        Err(ClientError::Limit)
    ));
    drop(tiny);
    drop(sdk);

    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
    let reopened = market_storage::StorageEngine::open_with_maintenance(
        market_storage::EngineConfig {
            storage: c.storage,
            trades: c.datasets.trades,
            max_batch_rows: 100,
            queue_capacity: 8,
        },
        c.maintenance,
    )
    .unwrap();
    let page = reopened
        .scan_trades(
            id,
            market_storage::query::Query {
                from: 0,
                to: 3,
                columns: market_storage::query::Projection::ALL,
                limit: 10,
                max_bytes: 65536,
                cursor: None,
            },
        )
        .unwrap();
    assert_eq!(page.rows.len(), 3);
    reopened.shutdown().unwrap();
}
#[tokio::test]
async fn client_does_not_follow_redirects_or_accept_oversized_chunked_responses() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for response in [
        "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:1/leak\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n10\r\n0123456789abcdef\r\n0\r\n\r\n",
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut b = [0; 4096];
            let mut used = 0;
            while used < b.len() && !b[..used].windows(4).any(|w| w == b"\r\n\r\n") {
                let n = socket.read(&mut b[used..]).await.unwrap();
                assert!(n > 0);
                used += n;
            }
            assert!(b[..used].windows(4).any(|w| w == b"\r\n\r\n"));
            socket.write_all(response.as_bytes()).await.unwrap();
        });
        let sdk = client(base, 8);
        let result = sdk.health(false).await;
        assert!(matches!(
            result,
            Err(ClientError::Protocol) | Err(ClientError::Limit)
        ));
        server.await.unwrap();
    }
}

#[tokio::test]
async fn rest_reads_ram_and_compressed_generations_and_reports_retention_rejection() {
    let root = tempfile::tempdir().unwrap();
    let mut c = config(root.path());
    c.datasets.trades.compression.enabled = true;
    c.datasets.trades.compression.delay = "0s".to_owned().try_into().unwrap();
    c.datasets.trades.compression.check_interval = "10ms".to_owned().try_into().unwrap();
    c.datasets.trades.segment.max_rows = 2;
    let app = Application::open(c, None).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(market_data_server::runtime::serve(listener, app, async {
        let _ = shutdown.await;
    }));
    let sdk = client(base, 262144);
    let id: market_types::InstrumentId = registration().uuid.parse().unwrap();
    sdk.register_instrument(&registration()).await.unwrap();
    sdk.write_trades(&WriteTrades {
        instrument_id: id.to_string(),
        trades: vec![row(2), row(1), row(1), row(0), row(3)],
    })
    .await
    .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let page = sdk
            .inspect(&["storage", "trades", &id.to_string(), "segments"], &[])
            .await
            .unwrap();
        let compressed = page["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|s| s["compression_state"] == "compressed")
            .count();
        if compressed == 2 {
            break;
        }
        assert!(std::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let q = TradeQuery {
        from: 0,
        to: 4,
        columns: None,
        limit: 10,
        cursor: None,
    };
    let page = sdk.trades(id, &q).await.unwrap();
    assert_eq!(
        page.trades
            .iter()
            .map(|r| r.exchange_ts.unwrap().0)
            .collect::<Vec<_>>(),
        [0, 1, 1, 2, 3]
    );
    drop(sdk);
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
    let root = tempfile::tempdir().unwrap();
    let mut c = config(root.path());
    c.datasets.trades.retention.enabled = true;
    c.datasets.trades.retention.duration = "1s".to_owned().try_into().unwrap();
    let app = Application::open(c, None).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(market_data_server::runtime::serve(listener, app, async {
        let _ = shutdown.await;
    }));
    let sdk = client(base, 262144);
    sdk.register_instrument(&registration()).await.unwrap();
    match sdk
        .write_trades(&WriteTrades {
            instrument_id: id.to_string(),
            trades: vec![row(0)],
        })
        .await
    {
        Err(ClientError::Api { status: 422, error }) => {
            assert_eq!(error.error.code, "DATA_OUTSIDE_RETENTION")
        }
        result => panic!("unexpected result: {result:?}"),
    };
    assert_eq!(sdk.health(true).await.unwrap()["status"], "ready");
    drop(sdk);
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn candle_sdk_on_direct_only_instrument() {
    let root = tempfile::tempdir().unwrap();
    let app = Application::open(config(root.path()), None).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sdk = client(format!("http://{}", listener.local_addr().unwrap()), 262144);
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(market_data_server::runtime::serve(listener, app, async {
        let _ = shutdown.await;
    }));
    let id = registration().uuid.parse().unwrap();
    let mut settings = market_types::Settings {
        mode: market_types::Mode::Direct,
        intervals: vec!["1m".into()],
        ..Default::default()
    };
    assert_eq!(
        sdk.register_with_candles(&registration(), &settings)
            .await
            .unwrap(),
        registration()
    );
    let batch = market_protocol::IngestBatch {
        schema_version: 1,
        operation: "ingest.trades".into(),
        batch_id: "sdk".into(),
        instrument_id: registration().uuid,
        price_scale: 8,
        quantity_scale: 6,
        settings_revision: 1,
        trades: vec![row(2), row(2)],
    };
    let ack = sdk.ingest_trades(&batch).await.unwrap();
    assert_eq!((ack.inserted, ack.duplicates), (1, 1));
    assert_eq!(sdk.ingest_trades(&batch).await.unwrap().duplicates, 2);
    let stats = sdk.ingest_stats().await.unwrap();
    assert_eq!(stats["accepted"], "1");
    assert_eq!(stats["duplicates"], "3");
    settings.intervals.push("1h".into());
    assert_eq!(
        sdk.configure_candles(id, 1, &settings)
            .await
            .unwrap()
            .revision,
        2
    );
    assert!(matches!(
        sdk.configure_candles(id, 1, &settings).await,
        Err(ClientError::Api { status: 412, .. })
    ));
    let batch = serde_json::from_str(include_str!(
        "../../../docs/candles-v3/examples/direct.json"
    ))
    .unwrap();
    assert_eq!(sdk.import_candles(&batch).await.unwrap()["inserted"], 1);
    let page = sdk
        .candles(
            id,
            &[
                ("interval".into(), "1m".into()),
                ("from".into(), "1797465600000000000".into()),
                ("to".into(), "1797465660000000000".into()),
            ],
        )
        .await
        .unwrap();
    assert_eq!(page["items"][0]["volume"], "50");
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

#[tokio::test]
#[ignore = "uses the isolated HTTP fixture started by scripts/m11_smoke.py"]
async fn catalog_sdk_roundtrip() {
    let sdk = client(std::env::var("M11_TEST_HTTP").unwrap(), 262144);
    let list = sdk
        .metadata("GET", "providers", &[], None, None, None)
        .await
        .unwrap();
    assert_eq!(list["items"][0]["code"], "KRAKEN");
    let hits = sdk
        .search_catalog(&[("q".into(), "BTC".into()), ("limit".into(), "1".into())])
        .await
        .unwrap();
    assert_eq!(hits.items.len(), 1);
    assert_eq!(hits.items[0].provider, "KRAKEN");
    let req = serde_json::json!({"job_type":"catalog","feed_id":1});
    let job = sdk
        .metadata(
            "POST",
            "sync/jobs",
            &[],
            Some(&req),
            None,
            Some("sdk-roundtrip"),
        )
        .await
        .unwrap();
    let id = job["id"].as_str().unwrap();
    let cancel = sdk
        .metadata(
            "POST",
            &format!("sync/jobs/{id}/cancel"),
            &[],
            Some(&serde_json::json!({})),
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(cancel["state"], "cancelled");
}
