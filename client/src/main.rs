// ============================================================================
// src/client.rs - WebSocket Client Application
// ============================================================================

use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use futures_util::StreamExt;
use url::Url;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
struct TimerState {
    remaining_seconds: u32,
    is_running: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("╔════════════════════════════════════════╗");
    println!("║   Countdown Timer Client v1.0          ║");
    println!("╚════════════════════════════════════════╝");
    println!();

    // กำหนด URL ปลายทาง
    // let url = Url::parse("ws://192.168.1.49:9001")?;
    let url = Url::parse("ws://192.168.1.238:8089/ws?token=VK0gZQIUzWCqL36cUXbUvkQ1hDpjj5vMwDZwfCzpG8Fij4nWFYCuiMkv4qw6dBsq")?;
    
    println!("🔌 กำลังเชื่อมต่อไปยัง: {}", url);
    println!();

    // เชื่อมต่อ WebSocket
    let (ws_stream, response) = match connect_async(url).await {
        Ok(t) => t,
        Err(e) => {
            eprintln!("❌ การเชื่อมต่อล้มเหลว!");
            eprintln!("   กรุณาตรวจสอบว่า Desktop Application เปิดอยู่หรือไม่");
            eprintln!("   Error: {}", e);
            return Err(e.into());
        }
    };
    
    println!("✅ เชื่อมต่อสำเร็จ!");
    println!("   สถานะ: {}", response.status());
    println!();
    println!("📡 กำลังรับข้อมูล Timer...");
    println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
    println!();

    // แยก Stream
    let (_write, mut read) = ws_stream.split();
    
    // รับข้อความจาก Server
    while let Some(message) = read.next().await {
        match message? {
            Message::Text(text) => {
                // Parse JSON
                if let Ok(state) = serde_json::from_str::<TimerState>(&text) {
                    display_timer_state(&state);
                } else {
                    println!("📨 Raw message: {}", text);
                }
            }
            Message::Binary(bin) => {
                println!("📦 Received binary message (size: {})", bin.len());
            }
            Message::Ping(_) => {
                println!("🏓 Received Ping (auto-ponged)");
            }
            Message::Pong(_) => {
                println!("🏓 Received Pong");
            }
            Message::Close(cf) => {
                println!();
                println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
                println!("👋 Connection closed by server");
                if let Some(close_frame) = cf {
                    println!("   Code: {}", close_frame.code);
                    println!("   Reason: {}", close_frame.reason);
                }
                break;
            }
            _ => {}
        }
    }

    println!();
    println!("🔌 Disconnected from server");

    Ok(())
}

fn display_timer_state(state: &TimerState) {
    let minutes = state.remaining_seconds / 60;
    let seconds = state.remaining_seconds % 60;
    
    let status_icon = if state.is_running { "▶" } else { "⏸" };
    let status_text = if state.is_running { "Running" } else { "Stopped" };
    
    // แสดงผลแบบสวยงาม
    print!("\r⏱️  {:02}:{:02}  {}  {}  ", 
        minutes, 
        seconds, 
        status_icon,
        status_text
    );
    
    // Flush เพื่อให้แสดงผลทันที
    use std::io::{self, Write};
    io::stdout().flush().unwrap();
}