use futures::{StreamExt, SinkExt};
use serde::Deserialize;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tokio_tungstenite::connect_async;
use tungstenite::protocol::Message;
use std::env;
use std::collections::HashMap;

#[derive(Debug, Clone)]
struct OrderbookLevel {
    price: f64,
    size: f64,
    exchange: String,
    timestamp: Instant,
}

#[derive(Debug, Clone)]
struct ExchangeMetrics {
    last_update: Instant,
    update_count: u64,
    avg_update_interval: Duration,
    last_latency: Duration,
    is_delayed: bool,
    delay_threshold_exceeded_count: u32,
    consecutive_timeouts: u32,
}

impl ExchangeMetrics {
    fn new() -> Self {
        Self {
            last_update: Instant::now(),
            update_count: 0,
            avg_update_interval: Duration::from_secs(0),
            last_latency: Duration::from_secs(0),
            is_delayed: false,
            delay_threshold_exceeded_count: 0,
            consecutive_timeouts: 0,
        }
    }

    fn update(&mut self, latency: Duration) {
        let now = Instant::now();
        
        if self.update_count > 0 {
            let interval = now.duration_since(self.last_update);
            
            let avg_millis = if self.update_count == 1 {
                interval.as_millis() as u64
            } else {
                let prev_avg = self.avg_update_interval.as_millis() as u64;
                let new_interval = interval.as_millis() as u64;
                (prev_avg * 7 + new_interval * 3) / 10
            };
            
            self.avg_update_interval = Duration::from_millis(avg_millis);
        }
        
        self.last_update = now;
        self.update_count += 1;
        self.last_latency = latency;
        self.consecutive_timeouts = 0;
    }

    fn record_timeout(&mut self) {
        self.consecutive_timeouts += 1;
    }
}

#[derive(Debug, Clone)]
struct AggregatedOrderbook {
    bids: Vec<OrderbookLevel>,
    asks: Vec<OrderbookLevel>,
    last_update: Instant,
    binance_connected: bool,
    bybit_connected: bool,
    exchange_metrics: HashMap<String, ExchangeMetrics>,
    
    max_age_ms: u64,
    delay_threshold_ms: u64,
}

impl AggregatedOrderbook {
    fn new() -> Self {
        let mut exchange_metrics = HashMap::new();
        exchange_metrics.insert("BINANCE".to_string(), ExchangeMetrics::new());
        exchange_metrics.insert("BYBIT".to_string(), ExchangeMetrics::new());
        
        Self {
            bids: Vec::new(),
            asks: Vec::new(),
            last_update: Instant::now(),
            binance_connected: false,
            bybit_connected: false,
            exchange_metrics,
            max_age_ms: 5000,
            delay_threshold_ms: 2000,
        }
    }

    fn set_connection_status(&mut self, exchange: &str, connected: bool) {
        match exchange {
            "BINANCE" => self.binance_connected = connected,
            "BYBIT" => self.bybit_connected = connected,
            _ => {}
        }
    }

    fn update_exchange_with_latency(&mut self, exchange: &str, bids: Vec<(f64, f64)>, asks: Vec<(f64, f64)>, latency: Duration) {
        let now = Instant::now();
        
        if let Some(metrics) = self.exchange_metrics.get_mut(exchange) {
            metrics.update(latency);
        }
        
        for (exch_name, metrics) in self.exchange_metrics.iter_mut() {
            let time_since_last = now.duration_since(metrics.last_update);
            
            if time_since_last.as_millis() > self.delay_threshold_ms as u128 {
                if !metrics.is_delayed {
                    println!("⚠️  {} marked as delayed ({}ms since last update)", 
                        exch_name, time_since_last.as_millis());
                }
                metrics.is_delayed = true;
                metrics.delay_threshold_exceeded_count += 1;
                
                if time_since_last.as_secs() > 10 {
                    match exch_name.as_str() {
                        "BINANCE" => {
                            if self.binance_connected {
                                println!("🔴 BINANCE connection appears to be dead ({}s without updates)", 
                                    time_since_last.as_secs());
                                self.binance_connected = false;
                            }
                        },
                        "BYBIT" => {
                            if self.bybit_connected {
                                println!("🔴 BYBIT connection appears to be dead ({}s without updates)", 
                                    time_since_last.as_secs());
                                self.bybit_connected = false;
                            }
                        },
                        _ => {}
                    }
                }
            } else if exch_name == exchange {
                metrics.is_delayed = false;
                metrics.delay_threshold_exceeded_count = 0;
            }
        }
        
        self.bids.retain(|level| level.exchange != exchange);
        self.asks.retain(|level| level.exchange != exchange);

        for (price, size) in bids {
            if size > 0.0 {
                self.bids.push(OrderbookLevel {
                    price,
                    size,
                    exchange: exchange.to_string(),
                    timestamp: now,
                });
            }
        }

        for (price, size) in asks {
            if size > 0.0 {
                self.asks.push(OrderbookLevel {
                    price,
                    size,
                    exchange: exchange.to_string(),
                    timestamp: now,
                });
            }
        }

        self.remove_stale_entries();
        
        self.bids.sort_by(|a, b| b.price.partial_cmp(&a.price).unwrap());
        self.asks.sort_by(|a, b| a.price.partial_cmp(&b.price).unwrap());
        
        self.bids.truncate(10);
        self.asks.truncate(10);
        self.last_update = now;
    }

    fn remove_stale_entries(&mut self) {
        let now = Instant::now();
        let max_age = Duration::from_millis(self.max_age_ms);
        
        self.bids.retain(|level| now.duration_since(level.timestamp) < max_age);
        self.asks.retain(|level| now.duration_since(level.timestamp) < max_age);
    }

    fn display(&self, symbol: &str) {
        let now = Instant::now();
        let binance_status = if self.binance_connected { "🟢" } else { "🔴" };
        let bybit_status = if self.bybit_connected { "🟢" } else { "🔴" };
        
        println!("\n📊 ===== AGGREGATED ORDERBOOK: {} ===== [Binance: {} | Bybit: {}]", 
            symbol.to_uppercase(), binance_status, bybit_status);
        
        println!("📈 Exchange Metrics:");
        for (exchange, metrics) in &self.exchange_metrics {
            let status = if metrics.is_delayed { 
                if now.duration_since(metrics.last_update).as_secs() > 10 {
                    "🔴 DEAD"
                } else {
                    "🟡 DELAYED"
                }
            } else { 
                "🟢 OK" 
            };
            let age = now.duration_since(metrics.last_update).as_millis();
            println!("  {}: {} ({}ms ago, avg interval: {}ms, timeouts: {})", 
                exchange, 
                status, 
                age,
                metrics.avg_update_interval.as_millis(),
                metrics.consecutive_timeouts
            );
        }
        
        if self.bids.is_empty() || self.asks.is_empty() {
            println!("⚠️  Waiting for orderbook data...");
            return;
        }
        
        if let (Some(best_bid), Some(best_ask)) = (self.bids.first(), self.asks.first()) {
            let bid_age = now.duration_since(best_bid.timestamp).as_millis();
            let ask_age = now.duration_since(best_ask.timestamp).as_millis();
            
            println!("\n Best Bid: {:.2} [{}] ({}ms old)", best_bid.price, best_bid.exchange, bid_age);
            println!(" Best Ask: {:.2} [{}] ({}ms old)", best_ask.price, best_ask.exchange, ask_age);
            
            let spread = best_ask.price - best_bid.price;
            let spread_bps = (spread / best_bid.price) * 10000.0;
            println!(" Spread: {:.2} ({:.1} bps)", spread, spread_bps);
            
            let total_bid_size: f64 = self.bids.iter().map(|b| b.size).sum();
            let total_ask_size: f64 = self.asks.iter().map(|a| a.size).sum();
            println!(" Liquidity - Bids: {:.3} | Asks: {:.3}\n", total_bid_size, total_ask_size);
        }

        println!(" ASKS (Best to Worst):");
        for (i, ask) in self.asks.iter().rev().enumerate() {
            let age = now.duration_since(ask.timestamp).as_millis();
            let freshness = if age < 500 { "✨" } else if age < 2000 { "⚡" } else { "🐌" };
            println!("  {:2}. {:.2} @ {:.6} [{}] {}ms {}", 
                i+1, ask.price, ask.size, ask.exchange, age, freshness);
        }
        
        println!("  ─────────────────────────────────────");
        
        println!(" BIDS (Best to Worst):");
        for (i, bid) in self.bids.iter().enumerate() {
            let age = now.duration_since(bid.timestamp).as_millis();
            let freshness = if age < 500 { "✨" } else if age < 2000 { "⚡" } else { "🐌" };
            println!("  {:2}. {:.2} @ {:.6} [{}] {}ms {}", 
                i+1, bid.price, bid.size, bid.exchange, age, freshness);
        }
        
        println!("═══════════════════════════════════════\n");
    }
}

struct ReconnectManager {
    base_delay: Duration,
    max_delay: Duration,
    current_delay: Duration,
    attempt_count: u32,
}

impl ReconnectManager {
    fn new() -> Self {
        Self {
            base_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(60),
            current_delay: Duration::from_secs(1),
            attempt_count: 0,
        }
    }

    fn reset(&mut self) {
        self.current_delay = self.base_delay;
        self.attempt_count = 0;
        println!("✅ Connection successful, reset reconnect backoff");
    }

    async fn wait_and_increment(&mut self) {
        self.attempt_count += 1;
        println!("⏳ Reconnect attempt {} in {:.1}s... (backoff: {:.1}s)", 
            self.attempt_count, 
            self.current_delay.as_secs_f64(),
            self.current_delay.as_secs_f64());
        
        tokio::time::sleep(self.current_delay).await;
        
        let jitter_ms = (self.attempt_count % 1000) as u64;
        let jitter = Duration::from_millis(jitter_ms);
        
        self.current_delay = std::cmp::min(
            self.current_delay * 2 + jitter,
            self.max_delay
        );
    }
}

// Binance structures
#[derive(Debug, Deserialize)]
struct BinanceDepthUpdate {
    bids: Vec<Vec<String>>,
    asks: Vec<Vec<String>>,
}

async fn binance_stream(
    symbol: &str,
    orderbook: Arc<RwLock<AggregatedOrderbook>>,
) {
    let mut reconnect_mgr = ReconnectManager::new();
    // Use depth20 stream without throttling for best performance
    let url = format!("wss://stream.binance.com:9443/ws/{}@depth20@100ms", symbol.to_lowercase());
    
    loop {
        println!("🔌 [BINANCE] Attempting connection to {} (depth20 stream)...", symbol);
        
        {
            let mut book = orderbook.write().await;
            book.set_connection_status("BINANCE", false);
        }
        
        match connect_async(&url).await {
            Ok((ws, response)) => {
                println!("✅ [BINANCE] Connected successfully (Status: {})", response.status());
                reconnect_mgr.reset();
                
                {
                    let mut book = orderbook.write().await;
                    book.set_connection_status("BINANCE", true);
                }
                
                let (mut write, mut read) = ws.split();
                let mut last_message_time = Instant::now();
                let mut messages_received = 0u64;

                loop {
                    match tokio::time::timeout(Duration::from_secs(5), read.next()).await {
                        Ok(Some(msg_result)) => {
                            match msg_result {
                                Ok(Message::Text(txt)) => {
                                    let receive_time = Instant::now();
                                    let time_since_last = receive_time.duration_since(last_message_time);
                                    last_message_time = receive_time;
                                    messages_received += 1;
                                    
                                    if let Ok(depth) = serde_json::from_str::<BinanceDepthUpdate>(&txt) {
                                        let bids: Vec<(f64, f64)> = depth.bids.iter()
                                            .filter_map(|bid| {
                                                if bid.len() >= 2 {
                                                    let price = bid[0].parse().ok()?;
                                                    let size = bid[1].parse().ok()?;
                                                    Some((price, size))
                                                } else {
                                                    None
                                                }
                                            })
                                            .collect();

                                        let asks: Vec<(f64, f64)> = depth.asks.iter()
                                            .filter_map(|ask| {
                                                if ask.len() >= 2 {
                                                    let price = ask[0].parse().ok()?;
                                                    let size = ask[1].parse().ok()?;
                                                    Some((price, size))
                                                } else {
                                                    None
                                                }
                                            })
                                            .collect();

                                        if messages_received % 100 == 0 {
                                            println!("✅ [BINANCE] Update #{} ({}ms since last)", 
                                                messages_received, time_since_last.as_millis());
                                        }

                                        {
                                            let mut book = orderbook.write().await;
                                            book.update_exchange_with_latency("BINANCE", bids, asks, time_since_last);
                                        }
                                    }
                                }
                                Ok(Message::Ping(data)) => {
                                    last_message_time = Instant::now();
                                    if let Err(e) = write.send(Message::Pong(data)).await {
                                        println!("❌ [BINANCE] Failed to send pong: {}", e);
                                        break;
                                    }
                                }
                                Ok(Message::Close(frame)) => {
                                    println!("🔒 [BINANCE] Connection closed: {:?}", frame);
                                    break;
                                }
                                Err(e) => {
                                    println!("❌ [BINANCE] WebSocket error: {}", e);
                                    break;
                                }
                                _ => {}
                            }
                        }
                        Ok(None) => {
                            println!("❌ [BINANCE] Stream ended");
                            break;
                        }
                        Err(_) => {
                            println!("⏰ [BINANCE] Timeout (5s)");
                            {
                                let mut book = orderbook.write().await;
                                if let Some(metrics) = book.exchange_metrics.get_mut("BINANCE") {
                                    metrics.record_timeout();
                                }
                            }
                            break;
                        }
                    }
                }
            }
            Err(e) => {
                println!("❌ [BINANCE] Failed to connect: {}", e);
            }
        }

        {
            let mut book = orderbook.write().await;
            book.set_connection_status("BINANCE", false);
        }

        reconnect_mgr.wait_and_increment().await;
    }
}

// Bybit structures
#[derive(Debug, Deserialize)]
struct BybitMessage {
    topic: String,
    #[serde(rename = "type")]
    msg_type: Option<String>,
    data: Option<BybitOrderbook>,
}

#[derive(Debug, Deserialize)]
struct BybitOrderbook {
    s: String,
    b: Vec<[String; 2]>,
    a: Vec<[String; 2]>,
}

async fn bybit_stream(
    symbol: &str,
    orderbook: Arc<RwLock<AggregatedOrderbook>>,
) {
    let mut reconnect_mgr = ReconnectManager::new();
    let url = "wss://stream.bybit.com/v5/public/spot";
    
    loop {
        println!("🔌 [BYBIT] Attempting connection to {}...", symbol);
        
        {
            let mut book = orderbook.write().await;
            book.set_connection_status("BYBIT", false);
        }
        
        match connect_async(url).await {
            Ok((ws, response)) => {
                println!("✅ [BYBIT] Connected successfully (Status: {})", response.status());
                reconnect_mgr.reset();

                let (mut write, mut read) = ws.split();
                
                let sub = format!(
                    r#"{{"op":"subscribe","args":["orderbook.50.{}"]}}"#,
                    symbol.to_uppercase()
                );
                
                match write.send(Message::Text(sub)).await {
                    Ok(_) => {
                        println!("📤 [BYBIT] Subscription sent for orderbook.50.{}", symbol);
                    }
                    Err(e) => {
                        println!("❌ [BYBIT] Failed to send subscription: {}", e);
                        continue;
                    }
                }

                let mut last_message_time = Instant::now();
                let mut subscription_confirmed = false;
                let mut messages_received = 0u64;

                loop {
                    match tokio::time::timeout(Duration::from_secs(5), read.next()).await {
                        Ok(Some(msg_result)) => {
                            match msg_result {
                                Ok(Message::Text(txt)) => {
                                    let receive_time = Instant::now();
                                    let time_since_last = receive_time.duration_since(last_message_time);
                                    last_message_time = receive_time;
                                    
                                    if !subscription_confirmed && txt.contains("\"op\":\"subscribe\"") {
                                        if txt.contains("\"success\":true") {
                                            println!("✅ [BYBIT] Subscription confirmed");
                                            subscription_confirmed = true;
                                            
                                            {
                                                let mut book = orderbook.write().await;
                                                book.set_connection_status("BYBIT", true);
                                            }
                                        } else {
                                            println!("❌ [BYBIT] Subscription failed: {}", txt);
                                            break;
                                        }
                                        continue;
                                    }
                                    
                                    if let Ok(parsed) = serde_json::from_str::<BybitMessage>(&txt) {
                                        if let Some(book) = parsed.data {
                                            messages_received += 1;
                                            
                                            if messages_received % 100 == 0 {
                                                println!("✅ [BYBIT] Orderbook update #{} ({}ms since last)", 
                                                    messages_received, time_since_last.as_millis());
                                            }
                                            
                                            let bids: Vec<(f64, f64)> = book.b.iter()
                                                .filter_map(|level| {
                                                    let price = level[0].parse().ok()?;
                                                    let size = level[1].parse().ok()?;
                                                    if size > 0.0 { Some((price, size)) } else { None }
                                                })
                                                .collect();

                                            let asks: Vec<(f64, f64)> = book.a.iter()
                                                .filter_map(|level| {
                                                    let price = level[0].parse().ok()?;
                                                    let size = level[1].parse().ok()?;
                                                    if size > 0.0 { Some((price, size)) } else { None }
                                                })
                                                .collect();

                                            {
                                                let mut agg_book = orderbook.write().await;
                                                agg_book.update_exchange_with_latency("BYBIT", bids, asks, time_since_last);
                                            }
                                        }
                                    }
                                }
                                Ok(Message::Ping(data)) => {
                                    if let Err(e) = write.send(Message::Pong(data)).await {
                                        println!("❌ [BYBIT] Failed to send pong: {}", e);
                                        break;
                                    }
                                }
                                Ok(Message::Close(frame)) => {
                                    println!("🔒 [BYBIT] Connection closed: {:?}", frame);
                                    break;
                                }
                                Err(e) => {
                                    println!("❌ [BYBIT] WebSocket error: {}", e);
                                    break;
                                }
                                _ => {}
                            }
                        }
                        Ok(None) => {
                            println!("❌ [BYBIT] Stream ended");
                            break;
                        }
                        Err(_) => {
                            println!("⏰ [BYBIT] Timeout (5s)");
                            {
                                let mut book = orderbook.write().await;
                                if let Some(metrics) = book.exchange_metrics.get_mut("BYBIT") {
                                    metrics.record_timeout();
                                }
                            }
                            break;
                        }
                    }
                }
            }
            Err(e) => {
                println!("❌ [BYBIT] Failed to connect: {}", e);
            }
        }

        {
            let mut book = orderbook.write().await;
            book.set_connection_status("BYBIT", false);
        }

        reconnect_mgr.wait_and_increment().await;
    }
}

async fn display_loop(
    symbol: String,
    orderbook: Arc<RwLock<AggregatedOrderbook>>,
) {
    let mut interval = tokio::time::interval(Duration::from_secs(3));
    
    loop {
        interval.tick().await;
        let book = orderbook.read().await;
        book.display(&symbol);
    }
}

async fn health_monitor(orderbook: Arc<RwLock<AggregatedOrderbook>>) {
    let mut interval = tokio::time::interval(Duration::from_secs(30));
    
    loop {
        interval.tick().await;
        let book = orderbook.read().await;
        
        println!("🏥 Health Check:");
        println!("  Binance: {}", if book.binance_connected { "🟢 Connected" } else { "🔴 Disconnected" });
        println!("  Bybit:   {}", if book.bybit_connected { "🟢 Connected" } else { "🔴 Disconnected" });
        println!("  Last Update: {:.1}s ago", book.last_update.elapsed().as_secs_f64());
        println!("  Active Levels: {} bids, {} asks", book.bids.len(), book.asks.len());
        
        for (exchange, metrics) in &book.exchange_metrics {
            if metrics.is_delayed {
                println!("  ⚠️  {} is delayed ({}ms since last update, {} consecutive timeouts)", 
                    exchange, 
                    Instant::now().duration_since(metrics.last_update).as_millis(),
                    metrics.consecutive_timeouts
                );
            }
        }
        
        if !book.binance_connected && !book.bybit_connected {
            println!("🚨 WARNING: All exchanges disconnected!");
        } else if book.last_update.elapsed() > Duration::from_secs(30) {
            println!("⚠️ WARNING: Stale orderbook data detected!");
        }
    }
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = env::args().collect();
    let symbol = if args.len() > 1 {
        args[1].clone()
    } else {
        "BTCUSDT".to_string()
    };

    println!("🚀 Multi-Exchange Orderbook Aggregator (Simple Version)");
    println!("📈 Symbol: {}", symbol);
    println!("🏢 Exchanges: Binance + Bybit");
    println!("📊 Features:");
    println!("  • Binance depth20 stream (unthrottled, top 20 levels)");
    println!("  • Bybit orderbook.50 stream (top 50 levels)");
    println!("  • Automatic reconnection with exponential backoff");
    println!("  • 5-second timeout for fast failure detection");
    println!("  • Real-time latency tracking");
    println!("💡 Press Ctrl+C to stop\n");

    let orderbook = Arc::new(RwLock::new(AggregatedOrderbook::new()));

    tokio::join!(
        binance_stream(&symbol, orderbook.clone()),
        bybit_stream(&symbol, orderbook.clone()),
        display_loop(symbol.clone(), orderbook.clone()),
        health_monitor(orderbook.clone()),
    );
}