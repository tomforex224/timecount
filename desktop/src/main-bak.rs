use dioxus::prelude::*;
use std::sync::Arc;
use std::time::Duration;
use serde::{Deserialize, Serialize};
use tokio::sync::{RwLock, mpsc};
use tokio_tungstenite::tungstenite::protocol::Message;
use futures_util::{StreamExt, SinkExt, stream::SplitSink};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::WebSocketStream;

type WsSink = SplitSink<WebSocketStream<TcpStream>, Message>;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
struct TimerState {
    remaining_seconds: u32,
    is_running: bool,
}

// ============================================================================
// WebSocket Connection Manager
// ============================================================================

#[derive(Clone)]
struct ConnectionManager {
    connections: Arc<RwLock<Vec<mpsc::UnboundedSender<Message>>>>,
}

impl ConnectionManager {
    fn new() -> Self {
        Self {
            connections: Arc::new(RwLock::new(Vec::new())),
        }
    }

    async fn add_connection(&self, tx: mpsc::UnboundedSender<Message>) {
        let mut conns = self.connections.write().await;
        conns.push(tx);
        println!("✅ Added connection. Total: {}", conns.len());
    }

    async fn broadcast(&self, message: Message) {
        let mut conns = self.connections.write().await;
        
        conns.retain(|tx| {
            tx.send(message.clone()).is_ok()
        });
        
        println!("📡 Broadcast to {} clients", conns.len());
    }

    async fn connection_count(&self) -> usize {
        self.connections.read().await.len()
    }
}

lazy_static::lazy_static! {
    static ref MANAGER: ConnectionManager = ConnectionManager::new();
}

// ============================================================================
// WebSocket Server
// ============================================================================

async fn run_websocket_server() {
    let listener = TcpListener::bind("127.0.0.1:9001")
        .await
        .expect("Failed to bind");
    
    println!("🚀 WebSocket server running on ws://127.0.0.1:9001");

    while let Ok((stream, addr)) = listener.accept().await {
        println!("📥 New connection from: {}", addr);
        
        tokio::spawn(async move {
            handle_connection(stream).await;
        });
    }
}

async fn handle_connection(stream: TcpStream) {
    let ws_stream = match tokio_tungstenite::accept_async(stream).await {
        Ok(ws) => ws,
        Err(e) => {
            eprintln!("❌ WebSocket handshake failed: {}", e);
            return;
        }
    };

    let (mut write, mut read) = ws_stream.split();
    
    let (tx, mut rx) = mpsc::unbounded_channel::<Message>();
    
    MANAGER.add_connection(tx).await;

    let write_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if write.send(msg).await.is_err() {
                break;
            }
        }
    });

    let read_task = tokio::spawn(async move {
        while let Some(msg) = read.next().await {
            match msg {
                Ok(Message::Close(_)) => {
                    println!("👋 Client requested close");
                    break;
                }
                Ok(Message::Text(text)) => {
                    println!("📨 Received from client: {}", text);
                }
                Err(e) => {
                    eprintln!("❌ Error reading message: {}", e);
                    break;
                }
                _ => {}
            }
        }
    });

    tokio::select! {
        _ = write_task => {},
        _ = read_task => {},
    }

    println!("🔌 Client disconnected. Remaining: {}", MANAGER.connection_count().await);
}

async fn broadcast_timer_state(state: TimerState) {
    let json = serde_json::to_string(&state).unwrap();
    let message = Message::Text(json);
    MANAGER.broadcast(message).await;
}

// ============================================================================
// Desktop Application UI
// ============================================================================

fn main() {
    // Launch WebSocket server in background
    std::thread::spawn(|| {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            run_websocket_server().await;
        });
    });
    
    dioxus::LaunchBuilder::desktop()
        .with_cfg(dioxus::desktop::Config::new()
            .with_window(dioxus::desktop::WindowBuilder::new()
                .with_title("Countdown Timer Controller")
                .with_decorations(true)
                .with_resizable(true)
                .with_inner_size(dioxus::desktop::LogicalSize::new(600.0, 700.0))
            )
        )
        .launch(DesktopApp);
}

#[component]
fn DesktopApp() -> Element {
    let mut remaining_seconds = use_signal(|| 180u32);
    let mut is_running = use_signal(|| false);
    let mut input_minutes = use_signal(|| String::from("3"));
    let mut input_seconds = use_signal(|| String::from("0"));
    let mut client_count = use_signal(|| 0usize);

    // Update client count periodically
    use_future(move || async move {
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let count = MANAGER.connection_count().await;
            client_count.set(count);
        }
    });

    // Timer countdown
    use_future(move || async move {
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            
            if is_running() && remaining_seconds() > 0 {
                tokio::time::sleep(Duration::from_millis(900)).await;
                remaining_seconds.set(remaining_seconds() - 1);
                
                broadcast_timer_state(TimerState {
                    remaining_seconds: remaining_seconds(),
                    is_running: is_running(),
                }).await;
                
                if remaining_seconds() == 0 {
                    is_running.set(false);
                    broadcast_timer_state(TimerState {
                        remaining_seconds: 0,
                        is_running: false,
                    }).await;
                }
            }
        }
    });

    let handle_start = move |_| {
        if remaining_seconds() > 0 {
            is_running.set(true);
            let state = TimerState {
                remaining_seconds: remaining_seconds(),
                is_running: true,
            };
            tokio::spawn(async move {
                broadcast_timer_state(state).await;
            });
        }
    };

    let handle_stop = move |_| {
        is_running.set(false);
        let state = TimerState {
            remaining_seconds: remaining_seconds(),
            is_running: false,
        };
        tokio::spawn(async move {
            broadcast_timer_state(state).await;
        });
    };

    let handle_reset = move |_| {
        is_running.set(false);
        let mins = input_minutes().parse::<u32>().unwrap_or(3);
        let secs = input_seconds().parse::<u32>().unwrap_or(0);
        let total = mins * 60 + secs;
        remaining_seconds.set(total);
        
        let state = TimerState {
            remaining_seconds: total,
            is_running: false,
        };
        tokio::spawn(async move {
            broadcast_timer_state(state).await;
        });
    };

    let handle_set_time = move |_| {
        let mins = input_minutes().parse::<u32>().unwrap_or(3);
        let secs = input_seconds().parse::<u32>().unwrap_or(0);
        let total = mins * 60 + secs;
        remaining_seconds.set(total);
        is_running.set(false);
        
        let state = TimerState {
            remaining_seconds: total,
            is_running: false,
        };
        tokio::spawn(async move {
            broadcast_timer_state(state).await;
        });
    };

    let minutes = remaining_seconds() / 60;
    let seconds = remaining_seconds() % 60;

    rsx! {
        style { {DESKTOP_CSS} }
        
        div {
            class: "desktop-container",
            
            div {
                class: "header",
                h1 { "⏱️ Countdown Timer Controller" }
                p { class: "subtitle", "Desktop Control Panel" }
            }

            div {
                class: "timer-display",
                div { class: "time-value", "{minutes:02}:{seconds:02}" }
                div { 
                    class: if is_running() { "status-indicator running" } else { "status-indicator stopped" },
                    {if is_running() { "▶ Running" } else { "⏸ Stopped" }}
                }
            }

            div {
                class: "controls-section",
                
                div {
                    class: "time-input-group",
                    h3 { "⚙️ Set Time" }
                    div {
                        class: "input-row",
                        div {
                            class: "input-group",
                            label { "Minutes" }
                            input {
                                r#type: "number",
                                class: "time-input",
                                value: "{input_minutes}",
                                min: "0",
                                max: "99",
                                oninput: move |evt| input_minutes.set(evt.value())
                            }
                        }
                        div {
                            class: "input-group",
                            label { "Seconds" }
                            input {
                                r#type: "number",
                                class: "time-input",
                                value: "{input_seconds}",
                                min: "0",
                                max: "59",
                                oninput: move |evt| input_seconds.set(evt.value())
                            }
                        }
                        button {
                            class: "btn btn-secondary",
                            onclick: handle_set_time,
                            "Set Time"
                        }
                    }
                }

                div {
                    class: "button-group",
                    button {
                        class: "btn btn-primary btn-large",
                        onclick: handle_start,
                        disabled: is_running() || remaining_seconds() == 0,
                        "▶ Start"
                    }
                    button {
                        class: "btn btn-warning btn-large",
                        onclick: handle_stop,
                        disabled: !is_running(),
                        "⏸ Stop"
                    }
                    button {
                        class: "btn btn-danger btn-large",
                        onclick: handle_reset,
                        "↻ Reset"
                    }
                }
            }

            div {
                class: "info-section",
                h3 { "🌐 WebSocket Server" }
                p { "Status: 🟢 Running on ws://127.0.0.1:9001" }
                p { 
                    "Connected clients: ",
                    span { class: "client-count", "{client_count}" }
                }
                p { class: "info-text", "Web clients can connect to view the timer in real-time" }
            }

            div {
                class: "instructions",
                h3 { "📖 Instructions" }
                ul {
                    li { "Set the desired time using Minutes and Seconds inputs" }
                    li { "Click 'Start' to begin countdown" }
                    li { "Click 'Stop' to pause the timer" }
                    li { "Click 'Reset' to reset to the set time" }
                    li { "Run client program to connect: cargo run --bin client" }
                }
            }
        }
    }
}

const DESKTOP_CSS: &str = r#"
* {
    margin: 0;
    padding: 0;
    box-sizing: border-box;
}

body {
    font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
    background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
}

.desktop-container {
    max-width: 600px;
    margin: 0 auto;
    padding: 20px;
    min-height: 100vh;
}

.header {
    text-align: center;
    color: white;
    margin-bottom: 30px;
}

.header h1 {
    font-size: 32px;
    margin-bottom: 5px;
}

.subtitle {
    font-size: 14px;
    opacity: 0.9;
}

.timer-display {
    background: white;
    border-radius: 20px;
    padding: 40px;
    text-align: center;
    box-shadow: 0 10px 40px rgba(0, 0, 0, 0.2);
    margin-bottom: 30px;
}

.time-value {
    font-size: 96px;
    font-weight: bold;
    color: #667eea;
    font-family: 'Courier New', monospace;
    letter-spacing: 5px;
}

.status-indicator {
    margin-top: 15px;
    padding: 8px 20px;
    border-radius: 20px;
    display: inline-block;
    font-weight: bold;
    font-size: 14px;
    transition: all 0.3s;
}

.status-indicator.running {
    background: #48bb78;
    color: white;
    animation: pulse 2s infinite;
}

.status-indicator.stopped {
    background: #cbd5e0;
    color: #4a5568;
}

@keyframes pulse {
    0%, 100% { opacity: 1; }
    50% { opacity: 0.7; }
}

.controls-section {
    background: white;
    border-radius: 20px;
    padding: 30px;
    box-shadow: 0 10px 40px rgba(0, 0, 0, 0.2);
    margin-bottom: 20px;
}

.time-input-group {
    margin-bottom: 25px;
}

.time-input-group h3 {
    color: #4a5568;
    margin-bottom: 15px;
    font-size: 18px;
}

.input-row {
    display: flex;
    gap: 15px;
    align-items: flex-end;
}

.input-group {
    flex: 1;
}

.input-group label {
    display: block;
    margin-bottom: 5px;
    color: #718096;
    font-size: 12px;
    font-weight: 600;
}

.time-input {
    width: 100%;
    padding: 12px;
    border: 2px solid #e2e8f0;
    border-radius: 8px;
    font-size: 20px;
    text-align: center;
    font-weight: bold;
}

.time-input:focus {
    outline: none;
    border-color: #667eea;
}

.button-group {
    display: flex;
    gap: 10px;
}

.btn {
    flex: 1;
    padding: 15px 20px;
    border: none;
    border-radius: 10px;
    font-size: 16px;
    font-weight: bold;
    cursor: pointer;
    transition: all 0.2s;
}

.btn:hover:not(:disabled) {
    transform: translateY(-2px);
    box-shadow: 0 5px 15px rgba(0, 0, 0, 0.2);
}

.btn:disabled {
    opacity: 0.5;
    cursor: not-allowed;
    transform: none;
}

.btn-primary {
    background: #48bb78;
    color: white;
}

.btn-warning {
    background: #ed8936;
    color: white;
}

.btn-danger {
    background: #f56565;
    color: white;
}

.btn-secondary {
    background: #667eea;
    color: white;
}

.btn-large {
    padding: 18px 20px;
    font-size: 18px;
}

.info-section {
    background: rgba(255, 255, 255, 0.95);
    border-radius: 15px;
    padding: 20px;
    margin-bottom: 20px;
}

.info-section h3 {
    color: #4a5568;
    margin-bottom: 10px;
    font-size: 16px;
}

.info-section p {
    color: #718096;
    font-size: 14px;
    margin: 5px 0;
}

.client-count {
    font-weight: bold;
    color: #667eea;
    font-size: 16px;
}

.info-text {
    font-style: italic;
}

.instructions {
    background: rgba(255, 255, 255, 0.95);
    border-radius: 15px;
    padding: 20px;
}

.instructions h3 {
    color: #4a5568;
    margin-bottom: 15px;
    font-size: 16px;
}

.instructions ul {
    list-style-position: inside;
    color: #718096;
    font-size: 14px;
}

.instructions li {
    margin: 8px 0;
    padding-left: 10px;
}
"#;