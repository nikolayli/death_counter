use axum::{
    Json, Router,
    extract::{
        State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    response::{Html, IntoResponse},
    routing::{get, post},
};
use evdev::{Device, EventSummary, KeyCode};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
};
use tokio::sync::{broadcast, watch};
use twitch_irc::{
    ClientConfig, SecureTCPTransport, TwitchIRCClient, login::StaticLoginCredentials,
    message::ServerMessage,
};

const WIDGET_HTML: &str = include_str!("widget.html");
const SETTINGS_HTML: &str = include_str!("settings.html");

#[derive(Serialize, Deserialize, Clone)]
struct AppConfig {
    channel: String,
    hotkey_add: String,
    hotkey_sub: String,
    hotkey_reset: String,
    label_text: String,
    label_font: String,
    label_size: u32,
    label_color: String,
    label_italic: bool,
    count_font: String,
    count_size: u32,
    count_color: String,
    count_italic: bool,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            channel: String::new(),
            hotkey_add: "Ctrl+Alt+KEY_F9".into(),
            hotkey_sub: "Ctrl+Alt+KEY_F10".into(),
            hotkey_reset: "Ctrl+Alt+KEY_F11".into(),
            label_text: "DEATHS:".into(),
            label_font: "Cinzel".into(),
            label_size: 42,
            label_color: "#ffffff".into(),
            label_italic: true,
            count_font: "Montserrat".into(),
            count_size: 52,
            count_color: "#ff3b3b".into(),
            count_italic: false,
        }
    }
}

#[derive(Clone, Copy)]
struct HotkeyCombo {
    ctrl: bool,
    alt: bool,
    shift: bool,
    key: KeyCode,
}

impl HotkeyCombo {
    fn parse(spec: &str) -> Result<Self, String> {
        let mut ctrl = false;
        let mut alt = false;
        let mut shift = false;
        let mut main_key = None;

        for part in spec.split('+').map(|s| s.trim()).filter(|s| !s.is_empty()) {
            match part.to_uppercase().as_str() {
                "CTRL" | "CONTROL" => ctrl = true,
                "ALT" => alt = true,
                "SHIFT" => shift = true,
                key_name => {
                    main_key = Some(
                        key_name
                            .parse::<KeyCode>()
                            .map_err(|_| format!("Неизвестная клавиша: {}", part))?,
                    );
                }
            }
        }

        Ok(Self {
            ctrl,
            alt,
            shift,
            key: main_key.ok_or_else(|| "Не указана основная клавиша".to_string())?,
        })
    }

    fn matches(&self, key: KeyCode, ctrl: bool, alt: bool, shift: bool) -> bool {
        self.key == key && self.ctrl == ctrl && self.alt == alt && self.shift == shift
    }
}

#[derive(Clone, Copy)]
struct ParsedHotkeys {
    add: HotkeyCombo,
    sub: HotkeyCombo,
    reset: HotkeyCombo,
}

impl ParsedHotkeys {
    fn from_config(cfg: &AppConfig) -> Result<Self, String> {
        Ok(Self {
            add: HotkeyCombo::parse(&cfg.hotkey_add)?,
            sub: HotkeyCombo::parse(&cfg.hotkey_sub)?,
            reset: HotkeyCombo::parse(&cfg.hotkey_reset)?,
        })
    }
}

#[derive(Serialize)]
struct WsPayload {
    count: u32,
    config: Option<AppConfig>,
}

struct AppState {
    count: AtomicU32,
    config: RwLock<AppConfig>,
    hotkeys: RwLock<ParsedHotkeys>,
    has_input_access: bool,
    ws_tx: broadcast::Sender<String>,
    channel_tx: watch::Sender<String>,
}

impl AppState {
    fn broadcast(&self, include_config: bool) {
        let payload = WsPayload {
            count: self.count.load(Ordering::SeqCst),
            config: if include_config {
                Some(self.config.read().unwrap().clone())
            } else {
                None
            },
        };
        if let Ok(json) = serde_json::to_string(&payload) {
            let _ = self.ws_tx.send(json);
        }
    }

    fn set_count(&self, val: u32) -> u32 {
        self.count.store(val, Ordering::SeqCst);
        let _ = fs::write("deaths.txt", val.to_string());
        self.broadcast(false);
        val
    }

    fn inc(&self) -> u32 {
        self.set_count(self.count.load(Ordering::SeqCst).saturating_add(1))
    }

    fn dec(&self) -> u32 {
        self.set_count(self.count.load(Ordering::SeqCst).saturating_sub(1))
    }

    fn reset(&self) -> u32 {
        self.set_count(0)
    }
}

#[tokio::main]
async fn main() {
    let config: AppConfig = fs::read_to_string("config.toml")
        .ok()
        .and_then(|s| toml::from_str(&s).ok())
        .unwrap_or_else(|| {
            let def = AppConfig::default();
            if let Ok(toml_str) = toml::to_string_pretty(&def) {
                let _ = fs::write("config.toml", toml_str);
            }
            def
        });

    let parsed_hk = ParsedHotkeys::from_config(&config)
        .unwrap_or_else(|_| ParsedHotkeys::from_config(&AppConfig::default()).unwrap());

    let initial_count: u32 = fs::read_to_string("deaths.txt")
        .unwrap_or_default()
        .trim()
        .parse()
        .unwrap_or(0);

    let keyboards: Vec<Device> = evdev::enumerate()
        .map(|(_, dev)| dev)
        .filter(|dev| {
            dev.supported_keys()
                .map_or(false, |keys| keys.contains(KeyCode::KEY_ENTER))
        })
        .collect();

    let has_input_access = !keyboards.is_empty();
    let (ws_tx, _) = broadcast::channel(32);
    let (channel_tx, mut channel_rx) = watch::channel(config.channel.clone());

    let state = Arc::new(AppState {
        count: AtomicU32::new(initial_count),
        config: RwLock::new(config),
        hotkeys: RwLock::new(parsed_hk),
        has_input_access,
        ws_tx,
        channel_tx,
    });

    // 1. Поток глобальных горячих клавиш (X11 + Wayland)
    let ctrl_pressed = Arc::new(AtomicBool::new(false));
    let alt_pressed = Arc::new(AtomicBool::new(false));
    let shift_pressed = Arc::new(AtomicBool::new(false));

    for mut device in keyboards {
        let hk_state = state.clone();
        let ctrl = ctrl_pressed.clone();
        let alt = alt_pressed.clone();
        let shift = shift_pressed.clone();

        std::thread::spawn(move || {
            loop {
                if let Ok(events) = device.fetch_events() {
                    for ev in events {
                        if let EventSummary::Key(_, key, value) = ev.destructure() {
                            match value {
                                1 => match key {
                                    KeyCode::KEY_LEFTCTRL | KeyCode::KEY_RIGHTCTRL => {
                                        ctrl.store(true, Ordering::SeqCst)
                                    }
                                    KeyCode::KEY_LEFTALT | KeyCode::KEY_RIGHTALT => {
                                        alt.store(true, Ordering::SeqCst)
                                    }
                                    KeyCode::KEY_LEFTSHIFT | KeyCode::KEY_RIGHTSHIFT => {
                                        shift.store(true, Ordering::SeqCst)
                                    }
                                    k => {
                                        let c = ctrl.load(Ordering::SeqCst);
                                        let a = alt.load(Ordering::SeqCst);
                                        let s = shift.load(Ordering::SeqCst);
                                        let hk = *hk_state.hotkeys.read().unwrap();

                                        if hk.add.matches(k, c, a, s) {
                                            hk_state.inc();
                                        } else if hk.sub.matches(k, c, a, s) {
                                            hk_state.dec();
                                        } else if hk.reset.matches(k, c, a, s) {
                                            hk_state.reset();
                                        }
                                    }
                                },
                                0 => match key {
                                    KeyCode::KEY_LEFTCTRL | KeyCode::KEY_RIGHTCTRL => {
                                        ctrl.store(false, Ordering::SeqCst)
                                    }
                                    KeyCode::KEY_LEFTALT | KeyCode::KEY_RIGHTALT => {
                                        alt.store(false, Ordering::SeqCst)
                                    }
                                    KeyCode::KEY_LEFTSHIFT | KeyCode::KEY_RIGHTSHIFT => {
                                        shift.store(false, Ordering::SeqCst)
                                    }
                                    _ => {}
                                },
                                _ => {}
                            }
                        }
                    }
                }
            }
        });
    }

    // 2. Поток Twitch-чата с живым переподключением при смене ника
    let tw_state = state.clone();
    tokio::spawn(async move {
        let client_cfg = ClientConfig::default();
        let (mut incoming_messages, client) =
            TwitchIRCClient::<SecureTCPTransport, StaticLoginCredentials>::new(client_cfg);

        let mut current_channel = channel_rx.borrow().trim().to_lowercase();
        if !current_channel.is_empty() {
            let _ = client.join(current_channel.clone());
        }

        loop {
            tokio::select! {
            Some(message) = incoming_messages.recv() => {
                if let ServerMessage::Privmsg(msg) = message {
                    let is_mod = msg.badges.iter().any(|b| b.name == "moderator" || b.name == "broadcaster");
                    if is_mod {
                        match msg.message_text.trim() {
                            "d+" => { tw_state.inc(); }
                            "d-" => { tw_state.dec(); }
                            _ => {}
                        }
                    }
                }
            }
            Ok(_) = channel_rx.changed() => {
            let new_ch = channel_rx.borrow().trim().to_lowercase();
            if new_ch != current_channel {
            if !current_channel.is_empty() {
            client.part(current_channel);
            }
            if !new_ch.is_empty() {
            let _ = client.join(new_ch.clone());
            }
            current_channel = new_ch;
            }
            }
            }
        }
    });
    // 3. Веб-сервер
    let app = Router::new()
        .route("/", get(|| async { Html(WIDGET_HTML) }))
        .route("/settings", get(|| async { Html(SETTINGS_HTML) }))
        .route("/ws", get(ws_handler))
        .route("/api/state", get(get_state))
        .route("/api/config", post(save_config))
        .route(
            "/api/inc",
            post(|State(s): State<Arc<AppState>>| async move { s.inc().to_string() }),
        )
        .route(
            "/api/dec",
            post(|State(s): State<Arc<AppState>>| async move { s.dec().to_string() }),
        )
        .route(
            "/api/reset",
            post(|State(s): State<Arc<AppState>>| async move { s.reset().to_string() }),
        )
        .with_state(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:8080")
        .await
        .expect("Порт 8080 уже занят");
    println!("Settings: http://127.0.0.1:8080/settings");
    println!("Виджет OBS: http://127.0.0.1:8080");

    let _ = open::that("http://127.0.0.1:8080/settings");
    axum::serve(listener, app).await.unwrap();
}

async fn get_state(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    #[derive(Serialize)]
    struct StateResp {
        count: u32,
        has_input_access: bool,
        config: AppConfig,
    }
    Json(StateResp {
        count: state.count.load(Ordering::SeqCst),
        has_input_access: state.has_input_access,
        config: state.config.read().unwrap().clone(),
    })
}

async fn save_config(
    State(state): State<Arc<AppState>>,
    Json(new_cfg): Json<AppConfig>,
) -> impl IntoResponse {
    let parsed = match ParsedHotkeys::from_config(&new_cfg) {
        Ok(hk) => hk,
        Err(e) => return (axum::http::StatusCode::BAD_REQUEST, e).into_response(),
    };

    *state.hotkeys.write().unwrap() = parsed;
    *state.config.write().unwrap() = new_cfg.clone();

    if let Ok(toml_str) = toml::to_string_pretty(&new_cfg) {
        let _ = fs::write("config.toml", toml_str);
    }

    let _ = state.channel_tx.send(new_cfg.channel);
    state.broadcast(true);
    axum::http::StatusCode::OK.into_response()
}

async fn ws_handler(ws: WebSocketUpgrade, State(state): State<Arc<AppState>>) -> impl IntoResponse {
    ws.on_upgrade(|socket| handle_socket(socket, state))
}

async fn handle_socket(mut socket: WebSocket, state: Arc<AppState>) {
    let mut rx = state.ws_tx.subscribe();
    let init = WsPayload {
        count: state.count.load(Ordering::SeqCst),
        config: Some(state.config.read().unwrap().clone()),
    };
    if let Ok(json) = serde_json::to_string(&init) {
        let _ = socket.send(Message::Text(json.into())).await;
    }

    while let Ok(msg) = rx.recv().await {
        if socket.send(Message::Text(msg.into())).await.is_err() {
            break;
        }
    }
}
