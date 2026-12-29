//! Bounded public schema probe. No credentials or subscriptions to private data.
fn main() -> anyhow::Result<()> {
    let (mut ws, _) = tungstenite::connect("wss://uws.kraken.com/v2/public")?;
    if let tungstenite::stream::MaybeTlsStream::Rustls(s) = ws.get_mut() {
        s.sock
            .set_read_timeout(Some(std::time::Duration::from_secs(8)))?;
    }
    for (i, s) in ["derivatives"].iter().enumerate() {
        ws.send(tungstenite::Message::text(serde_json::json!({"method":"subscribe","params":{"channel":"instrument","asset_class":s},"req_id":i}).to_string()))?;
    }
    for _ in 0..10 {
        let msg = ws.read()?;
        if let Ok(t) = msg.to_text() {
            let v: serde_json::Value = serde_json::from_str(t)?;
            if v["channel"] == "instrument" {
                println!(
                    "instrument keys {:?}",
                    v["data"].as_object().map(|o| o.keys().collect::<Vec<_>>())
                );
                for k in ["pairs", "instruments", "derivatives"] {
                    if let Some(row) = v["data"][k].as_array().and_then(|a| a.first()) {
                        println!("{row}")
                    }
                }
            } else {
                println!("{}", t.chars().take(400).collect::<String>());
            }
        }
    }
    Ok(())
}
