mod http;

use std::collections::HashMap;
use std::io::Read;

use chrono::{DateTime, Utc};
pub use http::{fetch_depth_snapshot, keep_connection};
use flate2::read::GzDecoder;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tracing::{error, warn, info};

use crate::{error::ConnectorError, throttler::Throttler};

fn decompress_gzip(data: &[u8]) -> Result<String, std::io::Error> {
    let mut decoder = GzDecoder::new(data);
    let mut decompressed = String::new();
    decoder.read_to_string(&mut decompressed)?;
    Ok(decompressed)
}

fn handle(
    prev_version_map: &mut HashMap<String, i64>,
    writer_tx: &UnboundedSender<(DateTime<Utc>, String, String)>,
    recv_time: DateTime<Utc>,
    data: Vec<u8>,
    _throttler: &Throttler,
) -> Result<(), ConnectorError> {
    // HTX sends gzip compressed data
    let decompressed = decompress_gzip(&data)
        .map_err(|_| ConnectorError::FormatError)?;
    
    let j: serde_json::Value = serde_json::from_str(&decompressed)?;
    
    // Handle ping/pong
    if j.get("ping").is_some() {
        return Ok(());
    }
    
    // Handle subscription confirmation
    if let Some(subbed) = j.get("subbed") {
        info!("Subscription confirmed: {}", subbed);
        return Ok(());
    }
    
    // Determine symbol from channel or rep field
    let symbol = if let Some(ch) = j.get("ch") {
        let channel = ch.as_str().ok_or(ConnectorError::FormatError)?;
        
        // Extract symbol from channel name: "market.{symbol}.{type}"
        let parts: Vec<&str> = channel.split('.').collect();
        if parts.len() < 2 {
            return Err(ConnectorError::FormatError);
        }
        
        let symbol = parts[1];
        
        // Log based on message type
        if channel.contains("mbp") {
            if let Some(tick) = j.get("tick") {
                if let (Some(bids), Some(asks)) = (tick.get("bids"), tick.get("asks")) {
                    if let (Some(bids_arr), Some(asks_arr)) = (bids.as_array(), asks.as_array()) {
                        // info!(
                        //     symbol = symbol,
                        //     channel = channel,
                        //     bid_levels = bids_arr.len(),
                        //     ask_levels = asks_arr.len(),
                        //     "MBP depth update"
                        // );
                    }
                }
                
                // Check sequence/version to detect gaps
                if let Some(version) = tick.get("seqNum").and_then(|v| v.as_i64()) {
                    let prev_version = prev_version_map.get(symbol);
                    
                    if let Some(&prev) = prev_version {
                        if version < prev {
                            warn!(%symbol, prev, version, "seqNum went backwards");
                        } else if version - prev > 1000 {
                            warn!(%symbol, prev, version, gap = version - prev, "large seqNum gap");
                        }
                    }
                    
                    *prev_version_map.entry(symbol.to_string()).or_insert(0) = version;
                }
            }
        } else if channel.contains("bbo") {
            // info!(symbol = symbol, channel = channel, "BBO update");
        } else if channel.contains("trade") {
            if let Some(tick) = j.get("tick") {
                if let Some(data_arr) = tick.get("data").and_then(|d| d.as_array()) {
                    // info!(
                    //     symbol = symbol,
                    //     channel = channel,
                    //     trades = data_arr.len(),
                    //     "Trade update"
                    // );
                }
            }
        }
        
        symbol
    } else if let Some(rep) = j.get("rep") {
        let rep_str = rep.as_str().ok_or(ConnectorError::FormatError)?;
        let parts: Vec<&str> = rep_str.split('.').collect();
        if parts.len() < 2 {
            return Err(ConnectorError::FormatError);
        }
        parts[1]
    } else {
        warn!("Message without 'ch' or 'rep' field");
        return Ok(());
    };
    
    // Write all messages to file
    let _ = writer_tx.send((recv_time, symbol.to_string(), decompressed));
    
    Ok(())
}

pub async fn run_collection(
    feed_topics: Vec<String>,
    basic_topics: Vec<String>,
    symbols: Vec<String>,
    writer_tx: UnboundedSender<(DateTime<Utc>, String, String)>,
) -> Result<(), anyhow::Error> {
    let mut prev_version_map = HashMap::new();
    let (ws_tx, mut ws_rx) = unbounded_channel();
    
    // Fetch initial FULL MBP snapshots for all symbols
    let throttler = Throttler::new(10);
    for symbol in &symbols {
        match throttler.clone().execute(fetch_depth_snapshot(symbol)).await {
            Some(Ok(data)) => {
                let recv_time = Utc::now();
                info!(symbol = symbol, "Fetched full MBP snapshot");
                let _ = writer_tx.send((recv_time, symbol.clone(), data));
            }
            Some(Err(error)) => {
                error!(symbol = symbol, ?error, "couldn't fetch snapshot");
            }
            None => {
                warn!(symbol = symbol, "snapshot fetch rate-limited");
            }
        }
    }
    
    // Build channel lists with symbols substituted
    let feed_channels: Vec<String> = feed_topics
        .iter()
        .flat_map(|topic| {
            symbols.iter().map(move |symbol| {
                topic.replace("$symbol", symbol)
            })
        })
        .collect();
    
    let basic_channels: Vec<String> = basic_topics
        .iter()
        .flat_map(|topic| {
            symbols.iter().map(move |symbol| {
                topic.replace("$symbol", symbol)
            })
        })
        .collect();
    
    info!(
        feed_channels = feed_channels.len(),
        basic_channels = basic_channels.len(),
        "Starting HTX WebSocket connections"
    );
    
    // Spawn two separate WebSocket connections
    let ws_tx_feed = ws_tx.clone();
    let h_feed = tokio::spawn(keep_connection(
        "wss://api-aws.huobi.pro/feed",
        feed_channels,
        ws_tx_feed,
    ));
    
    let ws_tx_basic = ws_tx.clone();
    let h_basic = tokio::spawn(keep_connection(
        "wss://api-aws.huobi.pro/ws",
        basic_channels,
        ws_tx_basic,
    ));
    
    // Handle messages from both connections
    while let Some((recv_time, data)) = ws_rx.recv().await {
        if let Err(error) = handle(&mut prev_version_map, &writer_tx, recv_time, data, &throttler) {
            error!(?error, "couldn't handle received data");
        }
    }
    
    let _ = tokio::try_join!(h_feed, h_basic);
    Ok(())
}