use anyhow::Context;
use clap::{Parser, Subcommand, ValueEnum};
use immich_config::AppConfig;
use immich_db::Db;
use immich_geo::{GeoDatasetImporter, GeoNamesLookups};
use immich_server::workers::WorkerPool;
use immich_server::{build_openapi, build_production_state, build_router};
use immich_storage::{IntegrityScanner, LocalFsBackend};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(name = "immich-rs", version = "3.4.2-2027.1", about = "Ground-up 2027 Rust Immich server")]
struct Cli {
    /// Optional YAML config file path (overrides defaults; env vars still apply if omitted)
    #[arg(long, env = "IMMICH_CONFIG_FILE")]
    config: Option<PathBuf>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum GeoImportKind {
    Geonames,
    OsmAddresses,
    Pois,
    Naturalearth,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Start the HTTP + Socket.IO 4 API server (and embedded worker pool if enabled)
    Serve,
    /// Run background job workers only
    Worker,
    /// Apply PostgreSQL 17 + pgvector database migrations and exit
    Migrate,
    /// Import Reverse Geocoding v2 datasets (GeoNames, OSM addresses, POIs, Natural Earth)
    GeoImport {
        #[arg(long, value_enum)]
        kind: GeoImportKind,
        #[arg(long)]
        file: PathBuf,
        #[arg(long, default_value = "2027.1")]
        version: String,
    },
    /// Run storage integrity scan (missing, untracked, optional checksum verification)
    IntegrityCheck {
        #[arg(long, default_value_t = false)]
        verify_checksums: bool,
    },
    /// Mirror users, sessions, API keys, and assets read-only from an existing Immich PostgreSQL DB
    Mirror {
        /// Run a single drain sync pass and print JSON stats, then exit
        #[arg(long, default_value_t = false)]
        once: bool,
    },
    /// Print or write the generated OpenAPI 3.1 JSON specification
    Openapi {
        #[arg(long)]
        out: Option<PathBuf>,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    let cfg = match cli.config {
        Some(ref p) => AppConfig::from_yaml_file(p)?,
        None => AppConfig::from_env(),
    };

    init_tracing(&cfg);

    match cli.command {
        Commands::Openapi { out } => {
            let spec = build_openapi();
            let json = serde_json::to_string_pretty(&spec)?;
            if let Some(path) = out {
                std::fs::write(&path, json)?;
                info!(path = %path.display(), "wrote OpenAPI specification");
            } else {
                println!("{json}");
            }
        }
        Commands::Migrate => {
            let db = Db::connect(&cfg.database_url, cfg.timeouts.clone()).await?;
            db.migrate().await?;
            info!("database migrations applied successfully");
        }
        Commands::GeoImport {
            kind,
            file,
            version,
        } => {
            let db = Db::connect(&cfg.database_url, cfg.timeouts.clone()).await?;
            db.migrate().await?;
            let importer = GeoDatasetImporter::new(db);
            let data = std::fs::read_to_string(&file)
                .with_context(|| format!("failed to read {}", file.display()))?;
            let stats = match kind {
                GeoImportKind::Geonames => {
                    importer
                        .import_geonames_tsv_with_lookups(
                            data.as_bytes(),
                            &version,
                            &GeoNamesLookups::default(),
                        )
                        .await?
                }
                GeoImportKind::OsmAddresses => {
                    importer
                        .import_osm_addresses_ndjson(data.as_bytes(), &version)
                        .await?
                }
                GeoImportKind::Pois => {
                    importer.import_pois_ndjson(data.as_bytes(), &version).await?
                }
                GeoImportKind::Naturalearth => {
                    importer
                        .import_naturalearth_countries_json(data.as_bytes(), &version)
                        .await?
                }
            };
            println!("{}", serde_json::to_string_pretty(&stats)?);
        }
        Commands::IntegrityCheck { verify_checksums } => {
            let db = Db::connect(&cfg.database_url, cfg.timeouts.clone()).await?;
            db.migrate().await?;
            std::fs::create_dir_all(&cfg.media_location)?;
            let storage = Arc::new(LocalFsBackend::new(
                cfg.media_location.clone(),
                cfg.timeouts.clone(),
            )?);
            let scanner = IntegrityScanner::new(db, storage);
            let summary = scanner.scan(verify_checksums).await?;
            println!("{}", serde_json::to_string_pretty(&summary)?);
        }
        Commands::Mirror { once } => {
            let db = Db::connect(&cfg.database_url, cfg.timeouts.clone()).await?;
            db.migrate().await?;
            let jobs = immich_db::JobQueue::new(db.clone());
            let mirror = immich_server::overlay::LegacyMirror::connect(
                db,
                jobs,
                cfg.overlay.clone(),
                &cfg.timeouts,
            )
            .await?;
            if once {
                let stats = mirror.sync_once().await?;
                println!("{}", serde_json::to_string_pretty(&stats)?);
            } else {
                let cancel = CancellationToken::new();
                let handle = tokio::spawn(mirror.run(cancel.clone()));
                shutdown_signal().await;
                cancel.cancel();
                let _ = handle.await;
            }
        }
        Commands::Worker => {
            let (state, _sio, _mirror) = build_production_state(cfg, true).await?;
            let cancel = CancellationToken::new();
            let pool = WorkerPool::new(state, format!("worker-{}", uuid::Uuid::now_v7()));
            let cron_pool = pool.clone();
            let handle = tokio::spawn(pool.run(cancel.clone()));
            let cron_handle = tokio::spawn(cron_pool.run_cron(cancel.clone()));
            shutdown_signal().await;
            cancel.cancel();
            let _ = handle.await;
            let _ = cron_handle.await;
        }
        Commands::Serve => {
            let bind_addr = cfg.bind_addr.clone();
            let enable_workers = cfg.enable_workers;
            let (state, socket_layer, maybe_mirror) = build_production_state(cfg, true).await?;
            let cancel = CancellationToken::new();

            let mirror_handle = maybe_mirror.map(|m| tokio::spawn(m.run(cancel.clone())));

            let (worker_handle, cron_handle) = if enable_workers {
                let pool = WorkerPool::new(state.clone(), format!("embedded-{}", uuid::Uuid::now_v7()));
                let cron_pool = pool.clone();
                (
                    Some(tokio::spawn(pool.run(cancel.clone()))),
                    Some(tokio::spawn(cron_pool.run_cron(cancel.clone()))),
                )
            } else {
                (None, None)
            };

            let (router, _spec) = build_router(state, Some(socket_layer));
            let listener = TcpListener::bind(&bind_addr)
                .await
                .with_context(|| format!("failed to bind {bind_addr}"))?;
            info!(addr = %bind_addr, "immich-rs listening");

            axum::serve(listener, router)
                .with_graceful_shutdown(shutdown_signal())
                .await?;

            cancel.cancel();
            if let Some(h) = mirror_handle {
                let _ = h.await;
            }
            if let Some(h) = worker_handle {
                let _ = h.await;
            }
            if let Some(h) = cron_handle {
                let _ = h.await;
            }
        }
    }

    Ok(())
}

fn init_tracing(cfg: &AppConfig) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(&cfg.log_level));
    if cfg.log_format.eq_ignore_ascii_case("json") {
        let _ = tracing_subscriber::fmt().with_env_filter(filter).json().try_init();
    } else {
        let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
    }
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    info!("received shutdown signal");
}
