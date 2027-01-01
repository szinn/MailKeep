#[cfg(feature = "server")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(all(not(feature = "server"), feature = "web"))]
fn main() {
    mk_frontend::web::launch_web_frontend();
}

#[cfg(not(any(feature = "server", feature = "web")))]
fn main() {
    eprintln!("No feature selected. Build with --features server or --features web.");
}

#[cfg(feature = "server")]
fn main() -> std::process::ExitCode {
    mailkeep::runtime::run(run_command(), mailkeep::runtime::EXIT_LIMIT)
}

#[cfg(feature = "server")]
async fn run_command() -> anyhow::Result<std::process::ExitCode> {
    use std::process::ExitCode;

    use anyhow::Context;
    use mailkeep::{
        commands::{CommandLine, Commands},
        config::Config,
        logging::init_logging,
    };

    let cli: CommandLine = clap::Parser::parse();

    match cli.command {
        Commands::Server => {
            let config = Config::load().context("Cannot load configuration")?;
            init_logging()?;

            cmd_server(config).await?;
            Ok(ExitCode::SUCCESS)
        }
        Commands::Imap(args) => {
            mailkeep::imap_inspect::run(args).await?;
            Ok(ExitCode::SUCCESS)
        }
        Commands::Leftovers(args) => Ok(mailkeep::leftovers::run(args).await),
        Commands::Check => Ok(mailkeep::check::run().await),
    }
}

#[cfg(feature = "server")]
async fn cmd_server(config: mailkeep::config::Config) -> anyhow::Result<()> {
    use std::time::Duration;

    use anyhow::Context;
    use mailkeep::{config::database_url, storage::open_storage};
    use mk_core::{ExternalServicesBuilder, create_core_subsystem, create_services};
    use mk_database::{create_database_health_service, create_repository_service, open_database};
    use mk_frontend::server::create_frontend_subsystem;
    use tokio_graceful_shutdown::{IntoSubsystem, SubsystemBuilder, SubsystemHandle, Toplevel};

    tracing::info!("MailKeep {}", clap::crate_version!());

    let span = tracing::span!(tracing::Level::TRACE, "MailKeep Startup").entered();

    let database = open_database(&database_url(&config.metadata_path))
        .await
        .context("Couldn't create database connection")?;
    let database_health_service = create_database_health_service(&database).await.context("Couldn't create database connection")?;
    let repository_service = create_repository_service(database).await.context("Couldn't create database connection")?;

    let cipher_service = mk_core::crypto::create_cipher_service(&config.encryption_secret);
    // Before anything else that writes files, as those could be in the same
    // folder.
    let storage_service = open_storage(&config.storage_path, cipher_service.clone(), repository_service.clone()).await?;

    let search_index_dir = config.metadata_path.join("index");
    let search_index = mk_search::open_search_index(&search_index_dir).context("Couldn't open search index")?;
    let search_service = mk_search::create_search_service(search_index.clone(), repository_service.clone());

    let external = ExternalServicesBuilder::default()
        .repository_service(repository_service.clone())
        .cipher_service(cipher_service)
        .raw_storage_service(storage_service.raw_storage_service)
        .attachment_storage_service(storage_service.attachment_storage_service)
        .database_health_service(database_health_service)
        .storage_health_service(storage_service.storage_health_service)
        .search_service(search_service)
        .imap_port_factory(mk_imap::create_imap_port_factory(Duration::from_secs(config.imap_poll_interval_secs)))
        .job_concurrency(config.job_concurrency)
        .build()
        .context("ExternalServices missing required field")?;
    let core_services = create_services(external).context("Couldn't create core services")?;

    mk_core::register_handlers(&core_services);
    mk_parser::register_handlers(&core_services);

    let search_subsystem = mk_search::create_search_subsystem(&core_services, search_index.clone());

    let oidc_config = if config.oidc.is_set() { Some(config.oidc.clone()) } else { None };
    let frontend_subsystem = create_frontend_subsystem(&config.frontend, oidc_config, core_services.clone());

    let core_subsystem = create_core_subsystem(&core_services);
    let imap_subsystem = mk_imap::create_imap_subsystem(core_services.imap_account_service.clone());

    span.exit();

    Toplevel::new(async |s: &mut SubsystemHandle| {
        s.start(SubsystemBuilder::new("Core", core_subsystem.into_subsystem()));
        s.start(SubsystemBuilder::new("Imap", imap_subsystem.into_subsystem()));
        s.start(SubsystemBuilder::new("Search", search_subsystem.into_subsystem()));
        s.start(SubsystemBuilder::new("Frontend", frontend_subsystem.into_subsystem()));
    })
    .catch_signals()
    .handle_shutdown_requests(Duration::from_secs(10))
    .await?;

    repository_service.repository().close().await.context("Couldn't close database")?;
    Ok(())
}
