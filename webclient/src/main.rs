// web-client/src/main.rs

use dioxus::prelude::*;
use serde::{Deserialize, Serialize};
use std::env;

#[derive(Clone, Debug)]
struct AppConfig {
    ws_address: String,
    ws_port: u16,
    web_address: String,
    web_port: u16,
}

impl AppConfig {
    fn from_env() -> Self {
        // โหลด .env ถ้ามี
        dotenv::dotenv().ok();
        
        let ws_address = env::var("REMORT_WS_ADDRESS").unwrap_or_else(|_| "127.0.0.1".to_string());
        let ws_port = env::var("REMORT_WS_PORT")
            .unwrap_or_else(|_| "9001".to_string())
            .parse()
            .unwrap_or(9001);
        
        let web_address = env::var("REMORT_WEB_ADDRESS").unwrap_or_else(|_| "127.0.0.1".to_string());
        let web_port = env::var("REMORT_WEB_PORT")
            .unwrap_or_else(|_| "8080".to_string())
            .parse()
            .unwrap_or(8080);
        
        Self {
            ws_address,
            ws_port,
            web_address,
            web_port,
        }
    }
    
    fn ws_bind_address(&self) -> String {
        format!("{}:{}", self.ws_address, self.ws_port)
    }
    
    fn ws_url(&self) -> String {
        format!("ws://{}:{}", self.ws_address, self.ws_port)
    }
    
    fn web_bind_address(&self) -> ([u8; 4], u16) {
        let parts: Vec<u8> = self.web_address
            .split('.')
            .filter_map(|s| s.parse().ok())
            .collect();
        
        if parts.len() == 4 {
            ([parts[0], parts[1], parts[2], parts[3]], self.web_port)
        } else {
            ([127, 0, 0, 1], self.web_port)
        }
    }
    
    fn web_url(&self) -> String {
        format!("http://{}:{}", self.web_address, self.web_port)
    }
}
lazy_static::lazy_static! {
    static ref CONFIG: AppConfig = AppConfig::from_env();
}


#[cfg(target_arch = "wasm32")]
use wasm_bindgen::JsValue;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
struct TimerState {
    remaining_seconds: u32,
    is_running: bool,
}

#[derive(Clone, PartialEq)]
enum ConnectionStatus {
    Connecting,
    Connected,
    Running,
    Stopped,
    Disconnected,
    Error(String),
}

// Guard: ป้องกันไม่ให้รันบน non-WASM
#[cfg(not(target_arch = "wasm32"))]
fn main() {
    eprintln!("❌ This application must be built for WASM!");
    eprintln!("📝 Use: trunk serve");
    eprintln!("📝 Or: dx serve --platform web");
    std::process::exit(1);
}

// Main function สำหรับ WASM เท่านั้น
#[cfg(target_arch = "wasm32")]
fn main() {
    console_error_panic_hook::set_once();
    wasm_logger::init(wasm_logger::Config::default());
    log::info!("🚀 Starting web client...");
    
    dioxus::launch(App);
}

#[component]
fn App() -> Element {
    let timer_state = use_signal(|| TimerState {
        remaining_seconds: 180,
        is_running: false,
    });
    
    let connection_status = use_signal(|| ConnectionStatus::Connecting);
    let left_score = use_signal(|| 12333u32);
    let right_score = use_signal(|| 12333u32);

    // WebSocket connection - WASM only
    #[cfg(target_arch = "wasm32")]
    {
        use_effect(move || {
            spawn(async move {
                connect_websocket(timer_state, connection_status).await;
            });
        });
    }

    let minutes = timer_state.read().remaining_seconds / 60;
    let seconds = timer_state.read().remaining_seconds % 60;
    let ws_url = CONFIG.ws_url();

    let (status_class, status_icon, status_text) = match connection_status() {
        ConnectionStatus::Connecting => ("connecting", "⏳", "กำลังเชื่อมต่อ..."),
        ConnectionStatus::Connected => ("running", "🔗", "เชื่อมต่อแล้ว"),
        ConnectionStatus::Running => ("running", "▶️", "กำลังนับเวลา"),
        ConnectionStatus::Stopped => ("stopped", "⏸️", "หยุดชั่วคราว"),
        ConnectionStatus::Disconnected => ("disconnected", "🔌", "ตัดการเชื่อมต่อ"),
        ConnectionStatus::Error(_) => ("disconnected", "❌", "เกิดข้อผิดพลาด"),
    };

    rsx! {
        style { {CSS} }
        
        div {
            class: "container",
            
            div {
                class: "game-header",
                
                div {
                    class: "team team-left",
                    div { class: "team-icon", "🌹 💐 🌺" }
                    div { class: "team-score", "{left_score}" }
                }
                
                div {
                    class: "timer-main",
                    "{minutes}:{seconds:02}"
                }
                
                div {
                    class: "team team-right",
                    div { class: "team-score", "{right_score}" }
                    div { class: "team-icon", "🦋 🐠 🐳" }
                }
            }

            div {
                class: "score-section",
                
                div {
                    class: "score-team",
                    div { class: "score-label", "Team Pink" }
                    div { class: "score-value", "{left_score}" }
                }
                
                div {
                    class: "score-team",
                    div { class: "score-label", "Team Blue" }
                    div { class: "score-value", "{right_score}" }
                }
            }

            div {
                class: "status-bar",
                
                div {
                    class: "status-indicator {status_class}",
                    span { "{status_icon}" }
                    span { " {status_text}" }
                }
                
                div {
                    class: "connection-info",
                    {match connection_status() {
                        ConnectionStatus::Running => "Timer กำลังทำงาน",
                        ConnectionStatus::Stopped => "Timer หยุดอยู่",
                        ConnectionStatus::Connected => "เชื่อมต่อสำเร็จ - รอรับข้อมูล...",
                        ConnectionStatus::Disconnected => "กำลังลองเชื่อมต่อใหม่...",
                        ConnectionStatus::Error(ref e) => e.as_str(),
                        _ => "กำลังเชื่อมต่อกับเซิร์ฟเวอร์...{ws_url}",
                    }}
                }
            }
        }
    }
}

#[cfg(target_arch = "wasm32")]
async fn connect_websocket(
    mut timer_state: Signal<TimerState>,
    mut connection_status: Signal<ConnectionStatus>,
) {
    use wasm_bindgen::prelude::*;
    use wasm_bindgen::JsCast;
    
    loop {
        connection_status.set(ConnectionStatus::Connecting);
        log::info!("🔌 Attempting to connect...");
        
        if let Err(e) = try_connect_websocket(timer_state, connection_status).await {
            log::error!("❌ WebSocket error: {:?}", e);
        }
        
        connection_status.set(ConnectionStatus::Disconnected);
        
        // Wait 3 seconds
        let promise = js_sys::Promise::new(&mut |resolve, _| {
            let window = web_sys::window().unwrap();
            let closure = Closure::once(move || {
                resolve.call0(&JsValue::NULL).unwrap();
            });
            window.set_timeout_with_callback_and_timeout_and_arguments_0(
                closure.as_ref().unchecked_ref(),
                3000,
            ).unwrap();
            closure.forget();
        });
        
        let _ = wasm_bindgen_futures::JsFuture::from(promise).await;
    }
}

#[cfg(target_arch = "wasm32")]
async fn try_connect_websocket(
     timer_state: Signal<TimerState>,
     connection_status: Signal<ConnectionStatus>,
) -> Result<(), JsValue> {
    use wasm_bindgen::prelude::*;
    use wasm_bindgen::JsCast;
    let bind_addr = CONFIG.ws_address.clone();
    let bind_port = CONFIG.ws_port.clone();
    let ws = web_sys::WebSocket::new(&format!("ws://{}:{}", bind_addr, bind_port))?;
    log::info!("WebSocket created");
    
    // Create promise for connection lifecycle
    let (sender, receiver) = futures_channel::oneshot::channel::<Result<(), JsValue>>();
    let sender = std::rc::Rc::new(std::cell::RefCell::new(Some(sender)));
    
    // onopen
    {
        let mut status = connection_status.clone();
        let onopen = Closure::wrap(Box::new(move |_: JsValue| {
            log::info!("✅ Connected to server");
            status.set(ConnectionStatus::Connected);
        }) as Box<dyn FnMut(JsValue)>);
        ws.set_onopen(Some(onopen.as_ref().unchecked_ref()));
        onopen.forget();
    }
    
    // onmessage
    {
        let mut timer = timer_state.clone();
        let mut status = connection_status.clone();
        let onmessage = Closure::wrap(Box::new(move |e: web_sys::MessageEvent| {
            if let Ok(txt) = e.data().dyn_into::<js_sys::JsString>() {
                let data: String = txt.into();
                log::info!("📨 Received: {}", data);
                
                if let Ok(state) = serde_json::from_str::<TimerState>(&data) {
                    log::info!("⏱️ Timer: {}s, running: {}", state.remaining_seconds, state.is_running);
                    timer.set(state.clone());
                    
                    if state.is_running {
                        status.set(ConnectionStatus::Running);
                    } else {
                        status.set(ConnectionStatus::Stopped);
                    }
                }
            }
        }) as Box<dyn FnMut(web_sys::MessageEvent)>);
        ws.set_onmessage(Some(onmessage.as_ref().unchecked_ref()));
        onmessage.forget();
    }
    
    // onerror
    {
        let sender = sender.clone();
        let onerror = Closure::wrap(Box::new(move |e: web_sys::ErrorEvent| {
            log::error!("❌ WebSocket error: {:?}", e);
            if let Some(s) = sender.borrow_mut().take() {
                let _ = s.send(Err(JsValue::from_str("WebSocket error")));
            }
        }) as Box<dyn FnMut(web_sys::ErrorEvent)>);
        ws.set_onerror(Some(onerror.as_ref().unchecked_ref()));
        onerror.forget();
    }
    
    // onclose
    {
        let sender = sender.clone();
        let onclose = Closure::wrap(Box::new(move |_: web_sys::CloseEvent| {
            log::info!("🔌 WebSocket closed");
            if let Some(s) = sender.borrow_mut().take() {
                let _ = s.send(Ok(()));
            }
        }) as Box<dyn FnMut(web_sys::CloseEvent)>);
        ws.set_onclose(Some(onclose.as_ref().unchecked_ref()));
        onclose.forget();
    }
    
    // Wait for connection to close
    receiver.await.unwrap_or(Ok(()))
}

const CSS: &str = r#"
* {
    margin: 0;
    padding: 0;
    box-sizing: border-box;
}

body {
    font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
    background: linear-gradient(135deg, #1a1a2e 0%, #16213e 100%);
    min-height: 100vh;
    display: flex;
    align-items: center;
    justify-content: center;
    padding: 20px;
}

.container {
    width: 100%;
    max-width: 600px;
}

.game-header {
    background: linear-gradient(135deg, #4a148c 0%, #880e4f 50%, #1565c0 100%);
    border-radius: 20px 20px 0 0;
    padding: 20px;
    display: flex;
    justify-content: space-between;
    align-items: center;
    box-shadow: 0 4px 20px rgba(0, 0, 0, 0.3);
}

.team {
    display: flex;
    align-items: center;
    gap: 10px;
    flex: 1;
}

.team-left {
    justify-content: flex-start;
}

.team-right {
    justify-content: flex-end;
}

.team-icon {
    font-size: 28px;
    filter: drop-shadow(0 2px 4px rgba(0, 0, 0, 0.3));
}

.team-score {
    background: rgba(255, 255, 255, 0.95);
    padding: 8px 20px;
    border-radius: 12px;
    font-size: 24px;
    font-weight: bold;
    color: #1a1a2e;
    min-width: 80px;
    text-align: center;
    box-shadow: 0 2px 8px rgba(0, 0, 0, 0.2);
}

.timer-main {
    font-size: 72px;
    font-weight: bold;
    color: white;
    text-align: center;
    font-family: 'Courier New', monospace;
    letter-spacing: 8px;
    text-shadow: 0 4px 12px rgba(0, 0, 0, 0.4);
}

.score-section {
    background: linear-gradient(90deg, #ec407a 0%, #1565c0 100%);
    padding: 15px;
    display: flex;
    justify-content: space-between;
    align-items: center;
    border-radius: 0 0 20px 20px;
    box-shadow: 0 4px 20px rgba(0, 0, 0, 0.3);
}

.score-team {
    flex: 1;
    text-align: center;
}

.score-label {
    color: rgba(255, 255, 255, 0.9);
    font-size: 14px;
    font-weight: bold;
    margin-bottom: 8px;
    text-transform: uppercase;
    letter-spacing: 1px;
}

.score-value {
    background: rgba(255, 255, 255, 0.95);
    padding: 12px 24px;
    border-radius: 15px;
    font-size: 32px;
    font-weight: bold;
    color: #1a1a2e;
    display: inline-block;
    min-width: 100px;
    box-shadow: 0 4px 12px rgba(0, 0, 0, 0.2);
}

.status-bar {
    background: rgba(255, 255, 255, 0.1);
    backdrop-filter: blur(10px);
    border-radius: 15px;
    padding: 20px;
    margin-top: 30px;
    text-align: center;
}

.status-indicator {
    display: inline-flex;
    align-items: center;
    gap: 10px;
    padding: 12px 24px;
    border-radius: 25px;
    font-weight: bold;
    font-size: 18px;
    margin-bottom: 15px;
    transition: all 0.3s;
}

.status-indicator.running {
    background: linear-gradient(135deg, #43a047, #66bb6a);
    color: white;
    animation: pulse 2s infinite;
}

.status-indicator.stopped {
    background: rgba(255, 255, 255, 0.2);
    color: #ffffff;
}

.status-indicator.connecting {
    background: linear-gradient(135deg, #fb8c00, #ffa726);
    color: white;
    animation: blink 1s infinite;
}

.status-indicator.disconnected {
    background: linear-gradient(135deg, #e53935, #ef5350);
    color: white;
}

@keyframes pulse {
    0%, 100% { 
        opacity: 1;
        transform: scale(1);
    }
    50% { 
        opacity: 0.8;
        transform: scale(0.98);
    }
}

@keyframes blink {
    0%, 100% { opacity: 1; }
    50% { opacity: 0.5; }
}

.connection-info {
    color: rgba(255, 255, 255, 0.8);
    font-size: 14px;
}

@media (max-width: 768px) {
    .timer-main {
        font-size: 56px;
        letter-spacing: 4px;
    }
    .team-icon {
        font-size: 22px;
    }
    .team-score {
        font-size: 20px;
        padding: 6px 16px;
        min-width: 70px;
    }
    .score-value {
        font-size: 28px;
        padding: 10px 20px;
        min-width: 90px;
    }
    .game-header {
        padding: 15px;
    }
}

@media (max-width: 480px) {
    .timer-main {
        font-size: 48px;
        letter-spacing: 2px;
    }
    .team-icon {
        font-size: 20px;
    }
    .team-score {
        font-size: 18px;
        padding: 5px 12px;
        min-width: 60px;
    }
    .score-value {
        font-size: 24px;
        padding: 8px 16px;
        min-width: 80px;
    }
    .score-label {
        font-size: 12px;
    }
    .status-indicator {
        font-size: 16px;
        padding: 10px 20px;
    }
    .game-header {
        padding: 12px;
    }
    .score-section {
        padding: 12px;
    }
}
"#;