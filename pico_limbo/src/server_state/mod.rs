use crate::configuration::boss_bar::EnabledBossBarConfig;
use crate::configuration::commands::CommandsConfig;
use crate::configuration::fly_config::FlyConfig;
use crate::floodgate::FloodgateSettings;
use crate::server::game_mode::GameMode;
use base64::engine::general_purpose;
use base64::{Engine, alphabet, engine};
use minecraft_packets::play::boss_bar_packet::{BossBarColor, BossBarDivision};
use minecraft_protocol::prelude::{BinaryReaderError, Dimension, ProtocolVersion};
use pico_structures::prelude::{Schematic, SchematicError, World, WorldLoadingError};
use pico_text_component::prelude::{Component, MiniMessageError, parse_mini_message};
pub use server_commands::{ServerCommand, ServerCommands};
use std::fs::File;
use std::io::Read;
use std::num::TryFromIntError;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;
use thiserror::Error;
use tracing::debug;

mod server_commands;

#[derive(Clone)]
pub struct CompressionSettings {
    pub threshold: usize,
    pub level: u32,
}

#[derive(PartialEq, Eq, Default)]
pub enum ForwardingMode {
    #[default]
    Disabled,
    Legacy,
    BungeeGuard {
        tokens: Vec<String>,
    },
    Modern {
        secret: Vec<u8>,
    },
}

#[derive(Debug, Error)]
#[error("secret key not set")]
pub struct MisconfiguredForwardingError;

#[derive(Default)]
pub struct Boundaries {
    pub min_y: i32,
    pub teleport_message: Option<Component>,
}

#[derive(Default)]
pub struct TabList {
    pub header: Component,
    pub footer: Component,
}

pub struct BossBar {
    pub title: Component,
    pub health: f32,
    pub color: BossBarColor,
    pub division: BossBarDivision,
}

pub enum TitleType {
    Title(Component),
    Subtitle(Component),
    Both {
        title: Component,
        subtitle: Component,
    },
}

pub struct Title {
    pub content: TitleType,
    pub fade_in: i32,
    pub stay: i32,
    pub fade_out: i32,
}

pub struct Fly {
    pub allow_flight: bool,
    pub flying: bool,
    pub flying_speed: f32,
}

impl Default for Fly {
    fn default() -> Self {
        Self {
            allow_flight: false,
            flying: false,
            flying_speed: 0.05,
        }
    }
}

#[derive(Default)]
#[allow(clippy::struct_excessive_bools)]
pub struct ServerState {
    forwarding_mode: ForwardingMode,
    floodgate: FloodgateSettings,
    spawn_dimension: Dimension,
    motd: Component,
    time_world: i64,
    lock_time: bool,
    max_players: u32,
    welcome_message: Option<Component>,
    connected_clients: Arc<AtomicU32>,
    show_online_player_count: bool,
    game_mode: GameMode,
    hardcore: bool,
    spawn_position: (f64, f64, f64),
    spawn_rotation: (f32, f32),
    view_distance: i32,
    world: Option<Arc<World>>,
    boundaries: Option<Boundaries>,
    tab_list: Option<TabList>,
    fetch_player_skins: bool,
    boss_bar: Option<BossBar>,
    fav_icon: Option<String>,
    compression_settings: Option<CompressionSettings>,
    title: Option<Title>,
    action_bar: Option<Component>,
    reduced_debug_info: bool,
    is_player_listed: bool,
    reply_to_status: bool,
    accept_transfers: bool,
    allow_unsupported_versions: bool,
    fly: Fly,
    server_commands: ServerCommands,
    upstream_status_addr: String,
    upstream_poll_secs: u64,
    upstream_transfer_host: String,
    upstream_transfer_port: i32,
    upstream_retry_secs: u64,
    upstream_fallback_port: i32,
    dev_hosts: Vec<String>,
    dev_status_addr: String,
    dev_transfer_port: i32,
    dev_denied_message: String,
    upstream_transfer_rate_slot_ms: u64,
    vg_min_protocol: i32,
    vg_max_protocol: i32,
    vg_kick_message: String,
    /// Cached JSON status response from the upstream game server (polled periodically).
    cached_upstream_status: Arc<std::sync::RwLock<Option<String>>>,
    /// [Dynastia] Cached JSON status of the dev server (polled when `dev.status_addr` is set).
    cached_dev_status: Arc<std::sync::RwLock<Option<String>>>,
    /// [Dynastia] Live flag: true when the last upstream poll succeeded.
    /// Read by the transfer decision in `process_packet` to decide whether to
    /// transfer the player immediately (alive) or hold them on the limbo and
    /// retry on recovery (down). Updated by `poll_upstream_status_thread`.
    upstream_alive: Arc<AtomicBool>,
    /// [Dynastia] Monotonic cursor for rate-limiting deferred transfers on
    /// backend recovery. When a held player wakes up and sees `upstream_alive`
    /// true, they claim the next slot from this cursor (advancing it by
    /// `TRANSFER_SLOT_MS`) and wait until their assigned instant before
    /// sending the Transfer packet. Prevents a thundering herd of N players
    /// all reconnecting to the backend within the same tick.
    /// `Option` wrapper because `Instant` has no `Default` impl — lazily
    /// initialized to `now()` on first claim.
    transfer_slot_cursor: Arc<std::sync::Mutex<Option<std::time::Instant>>>,
    keep_alive_interval_secs: u64,
}

impl ServerState {
    /// Start building a new `ServerState`.
    pub fn builder() -> ServerStateBuilder {
        ServerStateBuilder::default()
    }

    pub const fn floodgate(&self) -> &FloodgateSettings {
        &self.floodgate
    }

    pub const fn is_legacy_forwarding(&self) -> bool {
        matches!(self.forwarding_mode, ForwardingMode::Legacy)
    }

    pub const fn is_modern_forwarding(&self) -> bool {
        matches!(self.forwarding_mode, ForwardingMode::Modern { .. })
    }

    pub fn secret_key(&self) -> Result<Vec<u8>, MisconfiguredForwardingError> {
        match &self.forwarding_mode {
            ForwardingMode::Modern { secret } => Ok(secret.clone()),
            _ => Err(MisconfiguredForwardingError),
        }
    }

    pub const fn is_bungee_guard_forwarding(&self) -> bool {
        matches!(self.forwarding_mode, ForwardingMode::BungeeGuard { .. })
    }

    pub fn tokens(&self) -> Result<Vec<String>, MisconfiguredForwardingError> {
        match &self.forwarding_mode {
            ForwardingMode::BungeeGuard { tokens } => Ok(tokens.clone()),
            _ => Err(MisconfiguredForwardingError),
        }
    }

    pub const fn motd(&self) -> &Component {
        &self.motd
    }

    pub const fn max_players(&self) -> u32 {
        self.max_players
    }

    pub const fn welcome_message(&self) -> Option<&Component> {
        self.welcome_message.as_ref()
    }

    /// Returns the current number of connected clients.
    pub fn online_players(&self) -> u32 {
        if self.show_online_player_count {
            self.connected_clients.load(Ordering::SeqCst)
        } else {
            0
        }
    }

    pub const fn spawn_dimension(&self) -> Dimension {
        self.spawn_dimension
    }

    pub const fn reduced_debug_info(&self) -> bool {
        self.reduced_debug_info
    }

    pub const fn game_mode(&self) -> GameMode {
        self.game_mode
    }

    pub const fn is_hardcore(&self) -> bool {
        self.hardcore
    }

    pub const fn spawn_position(&self) -> (f64, f64, f64) {
        self.spawn_position
    }

    pub const fn spawn_rotation(&self) -> (f32, f32) {
        self.spawn_rotation
    }

    pub const fn view_distance(&self) -> i32 {
        self.view_distance
    }

    /// Keep-alive interval used for clients on 1.8+ (CONFIGURATION + PLAY).
    /// Clients <= 1.7.6 use a hard-coded 2-second period required by the
    /// legacy protocol, independent of this value.
    pub const fn keep_alive_interval(&self) -> Duration {
        Duration::from_secs(self.keep_alive_interval_secs)
    }

    pub fn world(&self) -> Option<Arc<World>> {
        self.world.clone()
    }

    pub const fn time_world_ticks(&self) -> i64 {
        self.time_world
    }

    pub const fn is_time_locked(&self) -> bool {
        self.lock_time
    }

    pub const fn boundaries(&self) -> Option<&Boundaries> {
        self.boundaries.as_ref()
    }

    pub const fn tab_list(&self) -> Option<&TabList> {
        self.tab_list.as_ref()
    }

    pub const fn fetch_player_skins(&self) -> bool {
        self.fetch_player_skins
    }

    pub const fn boss_bar(&self) -> Option<&BossBar> {
        self.boss_bar.as_ref()
    }

    pub fn fav_icon(&self) -> Option<String> {
        self.fav_icon.clone()
    }

    pub const fn compression_settings(&self) -> Option<&CompressionSettings> {
        self.compression_settings.as_ref()
    }

    pub const fn title(&self) -> Option<&Title> {
        self.title.as_ref()
    }

    pub const fn action_bar(&self) -> Option<&Component> {
        self.action_bar.as_ref()
    }

    pub const fn is_player_listed(&self) -> bool {
        self.is_player_listed
    }

    pub const fn reply_to_status(&self) -> bool {
        self.reply_to_status
    }
    /// [Dynastia] Toggle status reply (disabled until first upstream poll succeeds)
    pub fn upstream_status_addr(&self) -> &str { &self.upstream_status_addr }
    pub fn upstream_poll_secs(&self) -> u64 { self.upstream_poll_secs }
    pub fn upstream_transfer_host(&self) -> &str { &self.upstream_transfer_host }
    pub fn upstream_transfer_port(&self) -> i32 { self.upstream_transfer_port }
    pub fn upstream_retry_secs(&self) -> u64 { self.upstream_retry_secs }
    pub fn upstream_fallback_port(&self) -> i32 { self.upstream_fallback_port }
    pub fn dev_status_addr(&self) -> &str { &self.dev_status_addr }
    pub fn dev_transfer_port(&self) -> i32 { self.dev_transfer_port }
    pub fn dev_denied_message(&self) -> &str { &self.dev_denied_message }
    pub fn cached_dev_status(&self) -> Option<String> { self.cached_dev_status.read().ok()?.clone() }
    pub fn dev_status_handle(&self) -> Arc<std::sync::RwLock<Option<String>>> { self.cached_dev_status.clone() }
    /// [Dynastia] True when a handshake hostname targets the dev server. Drops
    /// a Forge/FML suffix and a trailing dot, case-insensitive.
    pub fn is_dev_host(&self, hostname: &str) -> bool {
        let host = normalize_host(hostname);
        !host.is_empty() && self.dev_hosts.contains(&host)
    }
    pub fn upstream_transfer_rate_slot_ms(&self) -> u64 { self.upstream_transfer_rate_slot_ms }

    pub fn vg_min_protocol(&self) -> i32 { self.vg_min_protocol }
    pub fn vg_max_protocol(&self) -> i32 { self.vg_max_protocol }
    pub fn vg_kick_message(&self) -> String { self.vg_kick_message.clone() }

    /// Effective lower bound for the version gate. Clamped to 766 (1.20.5), the
    /// hard floor since Transfer packets don't exist below that version.
    pub fn vg_effective_min(&self) -> i32 {
        std::cmp::max(766, self.vg_min_protocol)
    }

    /// Effective upper bound. Clamped to the latest protocol PicoLimbo can parse —
    /// beyond that, login would fail silently (unknown packet formats).
    pub fn vg_effective_max(&self) -> i32 {
        std::cmp::min(ProtocolVersion::latest().version_number(), self.vg_max_protocol)
    }

    pub fn vg_in_range(&self, proto: i32) -> bool {
        proto >= self.vg_effective_min() && proto <= self.vg_effective_max()
    }

    /// Human-readable version string derived from the configured protocol range.
    /// Used by the kick message (`<version>` placeholder).
    ///
    /// Resolves `vg_effective_min` / `vg_effective_max` to their humanized
    /// version names via `ProtocolVersion::from().humanize()`. If min == max,
    /// returns a single version (e.g. "1.21.2"); otherwise a range
    /// (e.g. "1.21.2 – 1.21.4").
    pub fn backend_version_name(&self) -> String {
        let min_ver = ProtocolVersion::from(self.vg_effective_min());
        let max_ver = ProtocolVersion::from(self.vg_effective_max());
        let min_name = min_ver.humanize();
        let max_name = max_ver.humanize();
        if min_name == max_name {
            min_name.to_string()
        } else {
            format!("{min_name} \u{2013} {max_name}")
        }
    }

    pub fn set_reply_to_status_live(&mut self, val: bool) {
        self.reply_to_status = val;
    }

    pub const fn allow_unsupported_versions(&self) -> bool {
        self.allow_unsupported_versions
    }

    pub const fn fly(&self) -> &Fly {
        &self.fly
    }

    pub const fn accept_transfers(&self) -> bool {
        self.accept_transfers
    }

    /// Get the cached upstream status JSON, if available.
    pub fn cached_upstream_status(&self) -> Option<String> {
        self.cached_upstream_status.read().ok()?.clone()
    }

    /// Get the shared handle to update the cached status.
    pub fn upstream_status_handle(&self) -> Arc<std::sync::RwLock<Option<String>>> {
        self.cached_upstream_status.clone()
    }

    /// [Dynastia] Whether the upstream game server is currently reachable.
    /// Reads from an AtomicBool flipped by `poll_upstream_status_thread`.
    pub fn upstream_alive(&self) -> bool {
        self.upstream_alive.load(Ordering::Acquire)
    }

    /// [Dynastia] Shared handle for the poller thread to update the live flag.
    pub fn upstream_alive_handle(&self) -> Arc<AtomicBool> {
        self.upstream_alive.clone()
    }

    /// [Dynastia] Claim the next transfer slot from the rate-limit cursor.
    /// Returns the `Instant` at which the caller is allowed to send the
    /// Transfer packet. Each call advances the cursor by `slot_ms` so that
    /// concurrent callers receive strictly spaced slots. Slots never move
    /// backwards in time — if the cursor is in the past, it snaps to now.
    pub fn claim_transfer_slot(&self, slot_ms: u64) -> std::time::Instant {
        let mut cursor = self.transfer_slot_cursor.lock().unwrap();
        let now = std::time::Instant::now();
        let slot = cursor.map_or(now, |c| c.max(now));
        *cursor = Some(slot + std::time::Duration::from_millis(slot_ms));
        slot
    }

    pub const fn server_commands(&self) -> &ServerCommands {
        &self.server_commands
    }

    pub fn increment(&self) {
        self.connected_clients.fetch_add(1, Ordering::SeqCst);
    }

    pub fn decrement(&self) {
        self.connected_clients.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Default)]
#[allow(clippy::struct_excessive_bools)]
pub struct ServerStateBuilder {
    forwarding_mode: ForwardingMode,
    floodgate: Option<FloodgateSettings>,
    dimension: Option<Dimension>,
    time_world: i64,
    lock_time: bool,
    description_text: String,
    max_players: u32,
    welcome_message: String,
    show_online_player_count: bool,
    game_mode: GameMode,
    hardcore: bool,
    spawn_position: (f64, f64, f64),
    spawn_rotation: (f32, f32),
    view_distance: i32,
    schematic_file_path: String,
    boundaries: Option<Boundaries>,
    tab_list: Option<TabList>,
    fetch_player_skins: bool,
    boss_bar: Option<BossBar>,
    fav_icon: Option<String>,
    compression_settings: Option<CompressionSettings>,
    title: Option<Title>,
    action_bar: Option<Component>,
    reduced_debug_info: bool,
    is_player_listed: bool,
    reply_to_status: bool,
    allow_unsupported_versions: bool,
    fly: Fly,
    accept_transfers: bool,
    server_commands: ServerCommands,
    upstream_status_addr: String,
    upstream_poll_secs: u64,
    upstream_transfer_host: String,
    upstream_transfer_port: i32,
    upstream_retry_secs: u64,
    upstream_fallback_port: i32,
    dev_hosts: Vec<String>,
    dev_status_addr: String,
    dev_transfer_port: i32,
    dev_denied_message: String,
    upstream_transfer_rate_slot_ms: u64,
    vg_min_protocol: i32,
    vg_max_protocol: i32,
    vg_kick_message: String,
    keep_alive_interval_secs: Option<u64>,
}

#[derive(Debug, Error)]
pub enum ServerStateBuilderError {
    #[error(transparent)]
    SchematicLoadingFailed(#[from] SchematicError),
    #[error(transparent)]
    BinaryReader(#[from] BinaryReaderError),
    #[error(transparent)]
    WorldLoading(#[from] WorldLoadingError),
    #[error(transparent)]
    MiniMessage(#[from] MiniMessageError),
    #[error("the configured spawn position Y is below the configured minimum Y position")]
    InvalidSpawnPosition,
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("Floodgate configuration error: {0}")]
    Floodgate(String),
    #[error(transparent)]
    TryFromInt(#[from] TryFromIntError),
}

impl ServerStateBuilder {
    pub fn floodgate(&mut self, config: FloodgateSettings) -> &mut Self {
        self.floodgate = Some(config);
        self
    }

    pub fn enable_legacy_forwarding(&mut self) -> &mut Self {
        self.forwarding_mode = ForwardingMode::Legacy;
        self
    }

    pub fn enable_bungee_guard_forwarding(&mut self, tokens: Vec<String>) -> &mut Self {
        self.forwarding_mode = ForwardingMode::BungeeGuard { tokens };
        self
    }

    pub fn enable_modern_forwarding<K>(&mut self, key: K) -> &mut Self
    where
        K: Into<Vec<u8>>,
    {
        self.forwarding_mode = ForwardingMode::Modern { secret: key.into() };
        self
    }

    pub fn disable_forwarding(&mut self) -> &mut Self {
        self.forwarding_mode = ForwardingMode::Disabled;
        self
    }

    /// Set the spawn dimension
    pub const fn dimension(&mut self, dimension: Dimension) -> &mut Self {
        self.dimension = Some(dimension);
        self
    }

    /// Set the time of the world
    pub const fn time_world(&mut self, time_world: i64) -> &mut Self {
        self.time_world = time_world;
        self
    }

    pub const fn lock_time(&mut self, lock_time: bool) -> &mut Self {
        self.lock_time = lock_time;
        self
    }

    pub fn description_text<S>(&mut self, text: S) -> &mut Self
    where
        S: Into<String>,
    {
        self.description_text = text.into();
        self
    }

    pub const fn max_players(&mut self, max_players: u32) -> &mut Self {
        self.max_players = max_players;
        self
    }

    pub fn welcome_message<S>(&mut self, message: S) -> &mut Self
    where
        S: Into<String>,
    {
        self.welcome_message = message.into();
        self
    }

    pub fn action_bar<S>(&mut self, message: S) -> Result<&mut Self, ServerStateBuilderError>
    where
        S: AsRef<str>,
    {
        self.action_bar = optional_mini_message(message.as_ref())?;
        Ok(self)
    }

    pub const fn show_online_player_count(&mut self, show: bool) -> &mut Self {
        self.show_online_player_count = show;
        self
    }

    pub const fn game_mode(&mut self, game_mode: GameMode) -> &mut Self {
        self.game_mode = game_mode;
        self
    }

    pub const fn reduced_debug_info(&mut self, reduced_debug_info: bool) -> &mut Self {
        self.reduced_debug_info = reduced_debug_info;
        self
    }

    pub const fn set_player_listed(&mut self, is_player_listed: bool) -> &mut Self {
        self.is_player_listed = is_player_listed;
        self
    }

    pub const fn set_reply_to_status(&mut self, reply_to_status: bool) -> &mut Self {
        self.reply_to_status = reply_to_status;
        self
    }

    pub const fn set_allow_unsupported_versions(
        &mut self,
        allow_unsupported_versions: bool,
    ) -> &mut Self {
        self.allow_unsupported_versions = allow_unsupported_versions;
        self
    }

    pub const fn set_fly(&mut self, fly: &FlyConfig) -> &mut Self {
        self.fly = Fly {
            allow_flight: fly.allow_flight,
            flying_speed: fly.flying_speed,
            flying: fly.flying,
        };
        self
    }

    pub const fn set_accept_transfers(&mut self, accept_transfers: bool) -> &mut Self {
        self.accept_transfers = accept_transfers;
        self
    }

    pub const fn hardcore(&mut self, hardcore: bool) -> &mut Self {
        self.hardcore = hardcore;
        self
    }

    pub const fn spawn_position(&mut self, position: (f64, f64, f64)) -> &mut Self {
        self.spawn_position = position;
        self
    }

    pub const fn spawn_rotation(&mut self, rotation: (f32, f32)) -> &mut Self {
        self.spawn_rotation = rotation;
        self
    }

    pub fn view_distance(&mut self, view_distance: i32) -> &mut Self {
        self.view_distance = view_distance.max(0);
        self
    }

    /// Set the keep-alive interval, in seconds, for clients on 1.8+.
    /// Defaults to 15 (vanilla) when this method is not called.
    pub const fn keep_alive_interval_secs(&mut self, secs: u64) -> &mut Self {
        self.keep_alive_interval_secs = Some(secs);
        self
    }

    pub fn schematic(&mut self, schematic_file_path: String) -> &mut Self {
        self.schematic_file_path = schematic_file_path;
        self
    }

    pub fn tab_list(
        &mut self,
        header: &str,
        footer: &str,
    ) -> Result<&mut Self, ServerStateBuilderError> {
        self.tab_list = Some(TabList {
            header: parse_mini_message(header)?,
            footer: parse_mini_message(footer)?,
        });

        Ok(self)
    }

    pub fn boundaries<S>(
        &mut self,
        min_y: i32,
        teleport_message: S,
    ) -> Result<&mut Self, ServerStateBuilderError>
    where
        S: AsRef<str>,
    {
        let teleport_message = optional_mini_message(teleport_message.as_ref())?;
        self.boundaries = Some(Boundaries {
            min_y,
            teleport_message,
        });
        Ok(self)
    }

    pub fn fav_icon<P>(&mut self, file_path: P) -> Result<&mut Self, ServerStateBuilderError>
    where
        P: AsRef<Path>,
    {
        let mut file = File::open(file_path)?;

        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer)?;

        let engine = engine::GeneralPurpose::new(&alphabet::STANDARD, general_purpose::PAD);
        let base64_encoded = engine.encode(&buffer);

        self.fav_icon = Some(format!("data:image/png;base64,{base64_encoded}"));
        Ok(self)
    }

    pub const fn fetch_player_skins(&mut self, fetch_player_skins: bool) -> &mut Self {
        self.fetch_player_skins = fetch_player_skins;
        self
    }

    pub fn enable_compression(
        &mut self,
        threshold: i32,
        level: u32,
    ) -> Result<&mut Self, ServerStateBuilderError> {
        self.compression_settings = if threshold >= 0 {
            let threshold = usize::try_from(threshold)?;
            let level = level.clamp(0, 9);
            Some(CompressionSettings { threshold, level })
        } else {
            None
        };
        Ok(self)
    }

    pub fn boss_bar(
        &mut self,
        boss_bar_config: EnabledBossBarConfig,
    ) -> Result<&mut Self, ServerStateBuilderError> {
        let title = parse_mini_message(boss_bar_config.title.as_ref())?;
        self.boss_bar = Some(BossBar {
            title,
            health: boss_bar_config.health.clamp(0.0, 1.0),
            color: boss_bar_config.color.into(),
            division: boss_bar_config.division.into(),
        });
        Ok(self)
    }

    pub fn title(
        &mut self,
        title: &str,
        subtitle: &str,
        fade_in: i32,
        stay: i32,
        fade_out: i32,
    ) -> Result<&mut Self, ServerStateBuilderError> {
        let title_type = match (
            optional_mini_message(title)?,
            optional_mini_message(subtitle)?,
        ) {
            (Some(title), Some(subtitle)) => Some(TitleType::Both { title, subtitle }),
            (Some(title), None) => Some(TitleType::Title(title)),
            (None, Some(subtitle)) => Some(TitleType::Subtitle(subtitle)),
            (None, None) => None,
        };

        if let Some(title_type) = title_type {
            self.title = Some(Title {
                content: title_type,
                fade_in,
                stay,
                fade_out,
            });
        }
        Ok(self)
    }

    pub fn server_commands(&mut self, commands_config: CommandsConfig) -> &mut Self {
        self.server_commands = commands_config.into();
        self
    }

    /// Finish building, returning an error if any required fields are missing.

    pub fn set_upstream(&mut self, cfg: &crate::configuration::config::UpstreamConfig) -> &mut Self {
        self.upstream_status_addr = cfg.status_addr.clone();
        self.upstream_poll_secs = cfg.poll_secs;
        self.upstream_transfer_host = cfg.transfer_host.clone();
        self.upstream_transfer_port = cfg.transfer_port;
        self.upstream_retry_secs = cfg.retry_secs;
        self.upstream_fallback_port = cfg.fallback_port;
        self.upstream_transfer_rate_slot_ms = cfg.transfer_rate_slot_ms;
        self
    }

    pub fn set_dev_route(&mut self, cfg: &crate::configuration::config::DevRouteConfig) -> &mut Self {
        self.dev_hosts = cfg.hosts.iter().map(|h| normalize_host(h)).collect();
        self.dev_status_addr.clone_from(&cfg.status_addr);
        self.dev_transfer_port = cfg.transfer_port;
        self.dev_denied_message.clone_from(&cfg.denied_message);
        self
    }

    pub fn set_version_gate(&mut self, cfg: &crate::configuration::config::VersionGateConfig) -> &mut Self {
        self.vg_min_protocol = cfg.min_protocol;
        self.vg_max_protocol = cfg.max_protocol;
        self.vg_kick_message = cfg.kick_message.clone();
        self
    }
    pub fn build(self) -> Result<ServerState, ServerStateBuilderError> {
        let world = if self.schematic_file_path.is_empty() {
            None
        } else {
            let schematic = time_operation("Loading schematic", || {
                let internal_mapping = blocks_report::load_internal_mapping()?;
                let schematic_file_path = PathBuf::from(self.schematic_file_path);
                Schematic::load_schematic_file(&schematic_file_path, &internal_mapping)
            })?;
            let world = time_operation("Loading world", || World::from_schematic(&schematic))?;
            Some(Arc::new(world))
        };

        Ok(ServerState {
            forwarding_mode: self.forwarding_mode,
            floodgate: self.floodgate.unwrap_or_default(),
            spawn_dimension: self.dimension.unwrap_or_default(),
            motd: parse_mini_message(&self.description_text)?,
            time_world: self.time_world,
            lock_time: self.lock_time,
            max_players: self.max_players,
            welcome_message: optional_mini_message(&self.welcome_message)?,
            action_bar: self.action_bar,
            connected_clients: Arc::new(AtomicU32::new(0)),
            show_online_player_count: self.show_online_player_count,
            game_mode: self.game_mode,
            hardcore: self.hardcore,
            spawn_position: self.spawn_position,
            spawn_rotation: self.spawn_rotation,
            view_distance: self.view_distance,
            world,
            boundaries: self.boundaries,
            tab_list: self.tab_list,
            fetch_player_skins: self.fetch_player_skins,
            boss_bar: self.boss_bar,
            fav_icon: self.fav_icon,
            compression_settings: self.compression_settings,
            title: self.title,
            reduced_debug_info: self.reduced_debug_info,
            is_player_listed: self.is_player_listed,
            reply_to_status: self.reply_to_status,
            allow_unsupported_versions: self.allow_unsupported_versions,
            fly: self.fly,
            accept_transfers: self.accept_transfers,
            server_commands: self.server_commands,
            upstream_status_addr: self.upstream_status_addr,
            upstream_poll_secs: self.upstream_poll_secs,
            upstream_transfer_host: self.upstream_transfer_host,
            upstream_transfer_port: self.upstream_transfer_port,
            upstream_retry_secs: self.upstream_retry_secs,
            upstream_fallback_port: self.upstream_fallback_port,
            dev_hosts: self.dev_hosts,
            dev_status_addr: self.dev_status_addr,
            dev_transfer_port: self.dev_transfer_port,
            dev_denied_message: self.dev_denied_message,
            upstream_transfer_rate_slot_ms: self.upstream_transfer_rate_slot_ms,
            vg_min_protocol: self.vg_min_protocol,
            vg_max_protocol: self.vg_max_protocol,
            vg_kick_message: if self.vg_kick_message.is_empty() { "This server accepts Minecraft <version> only.".into() } else { self.vg_kick_message },
            cached_upstream_status: Arc::new(std::sync::RwLock::new(None)),
            cached_dev_status: Arc::new(std::sync::RwLock::new(None)),
            upstream_alive: Arc::new(AtomicBool::new(false)),
            transfer_slot_cursor: Arc::new(std::sync::Mutex::new(None)),
            keep_alive_interval_secs: self.keep_alive_interval_secs.unwrap_or(15),
        })
    }
}

fn optional_mini_message(content: &str) -> Result<Option<Component>, MiniMessageError> {
    let component = if content.is_empty() {
        None
    } else {
        Some(parse_mini_message(content)?)
    };
    Ok(component)
}

fn format_duration(duration: Duration) -> String {
    let total_secs = duration.as_secs_f64();

    if total_secs >= 1.0 {
        format!("{total_secs:.1}s")
    } else {
        format!("{}ms", duration.as_millis())
    }
}

fn time_operation<T, F>(operation_name: &str, operation: F) -> T
where
    F: FnOnce() -> T,
{
    debug!("{operation_name}...");
    let start = std::time::Instant::now();
    let result = operation();
    let elapsed = start.elapsed();
    debug!("Time elapsed: {}", format_duration(elapsed));
    result
}

/// [Dynastia] Handshake hostname as compared against the dev route's hosts:
/// before any Forge/FML `\0` suffix, without a trailing dot, lowercase.
pub fn normalize_host(hostname: &str) -> String {
    hostname
        .split('\0')
        .next()
        .unwrap_or("")
        .trim_end_matches('.')
        .to_ascii_lowercase()
}

#[cfg(test)]
mod dev_route_tests {
    use super::normalize_host;

    #[test]
    fn normalizes_case_dot_and_forge_suffix() {
        assert_eq!(normalize_host("Dev.Dynastia.FR."), "dev.dynastia.fr");
        assert_eq!(normalize_host("dev.vps-c.play.dynastia.fr\0FML3\0"), "dev.vps-c.play.dynastia.fr");
        assert_eq!(normalize_host(""), "");
    }

    #[test]
    fn production_host_is_not_dev() {
        assert_ne!(normalize_host("play.dynastia.fr"), "dev.dynastia.fr");
    }
}
