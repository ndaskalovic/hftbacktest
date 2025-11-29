use std::collections::HashMap;

use anyhow::Result;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{error, info};

#[derive(Debug, Deserialize)]
struct SymbolsResponse {
    code: i32,
    data: Vec<SymbolData>,
}

#[derive(Debug, Deserialize)]
struct SymbolData {
    #[serde(rename = "dn")]
    display_name: String,
    #[serde(rename = "sc")]
    symbol: String,
}

#[derive(Debug, Deserialize)]
struct FullMbpResponse {
    status: String,
    ts: i64,
    tick: Option<FullMbpTick>,
}

#[derive(Debug, Deserialize)]
struct FullMbpTick {
    bids: Vec<[f64; 2]>,
    asks: Vec<[f64; 2]>,
    version: i64,
    ts: i64,
}

pub async fn fetch_symbols() -> Result<Vec<String>> {
    let url = "https://api.huobi.pro/v2/settings/common/symbols";
    let resp = reqwest::get(url).await?;
    let symbols_response: SymbolsResponse = resp.json().await?;
    
    if symbols_response.code != 200 {
        anyhow::bail!("Failed to fetch symbols: code {}", symbols_response.code);
    }
    
    Ok(symbols_response
        .data
        .into_iter()
        .map(|s| s.symbol)
        .collect())
}

pub async fn fetch_depth_snapshot(symbol: &str) -> Result<String> {
    // Use fullMbp endpoint for maximum depth
    let url = format!(
        "https://api-aws.huobi.pro/market/fullMbp?symbol={}",
        symbol
    );
    
    let resp = reqwest::get(&url).await?;
    let text = resp.text().await?;
    
    let snapshot: FullMbpResponse = serde_json::from_str(&text)?;
    
    if snapshot.status != "ok" {
        anyhow::bail!("Failed to fetch full MBP for {}: status {}", symbol, snapshot.status);
    }
    
    if let Some(tick) = &snapshot.tick {
        info!(
            symbol = symbol,
            bid_levels = tick.bids.len(),
            ask_levels = tick.asks.len(),
            "Fetched full MBP snapshot"
        );
    }
    
    Ok(text)
}

pub async fn keep_connection(
    url: &str,
    channels: Vec<String>,
    ws_tx: tokio::sync::mpsc::UnboundedSender<(chrono::DateTime<Utc>, Vec<u8>)>,
) -> Result<()> {
    loop {
        info!(url = url, "Connecting to HTX WebSocket");
        
        match connect_async(url).await {
            Ok((mut ws_stream, _)) => {
                info!(url = url, "Connected to HTX WebSocket");
                
                // Subscribe to all channels
                for channel in &channels {
                    let sub_msg = serde_json::json!({
                        "sub": channel,
                        "id": format!("sub_{}", channel)
                    });
                    
                    if let Err(error) = ws_stream.send(Message::Text(sub_msg.to_string().into())).await {
                        error!(?error, "Failed to send subscription");
                        break;
                    }
                    
                    info!(channel = channel, "Subscribed to channel");
                }
                
                // Read messages
                while let Some(message) = ws_stream.next().await {
                    match message {
                        Ok(Message::Binary(data)) => {
                            let recv_time = Utc::now();
                            
                            // Check if this is a ping message (HTX sends JSON ping in binary format)
                            if let Ok(decompressed) = decompress_gzip(&data) {
                                if let Ok(json) = serde_json::from_str::<serde_json::Value>(&decompressed) {
                                    // Handle HTX ping - respond with TEXT message
                                    if let Some(ping) = json.get("ping") {
                                        let pong = serde_json::json!({
                                            "pong": ping
                                        });
                                        
                                        // Send as TEXT message (HTX expects uncompressed text pong)
                                        if let Err(error) = ws_stream.send(Message::Text(pong.to_string().into())).await {
                                            error!(?error, "Failed to send pong");
                                            break;
                                        }
                                        continue;
                                    }
                                }
                            }
                            
                            // Forward all non-ping messages to handler
                            if let Err(error) = ws_tx.send((recv_time, data.to_vec())) {
                                error!(?error, "Failed to send message to handler");
                                break;
                            }
                        }
                        Ok(Message::Ping(ping)) => {
                            if let Err(error) = ws_stream.send(Message::Pong(ping)).await {
                                error!(?error, "Failed to send WebSocket pong");
                                break;
                            }
                        }
                        Ok(Message::Close(frame)) => {
                            info!(?frame, url = url, "WebSocket closed by server");
                            break;
                        }
                        Err(error) => {
                            error!(?error, url = url, "WebSocket error");
                            break;
                        }
                        _ => {}
                    }
                }
            }
            Err(error) => {
                error!(?error, url = url, "Failed to connect to WebSocket");
            }
        }
        
        info!(url = url, "Reconnecting in 5 seconds...");
        tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
    }
}

// Helper to decompress gzip data
fn decompress_gzip(data: &[u8]) -> Result<String, std::io::Error> {
    use flate2::read::GzDecoder;
    use std::io::Read;
    
    let mut decoder = GzDecoder::new(data);
    let mut decompressed = String::new();
    decoder.read_to_string(&mut decompressed)?;
    Ok(decompressed)
}