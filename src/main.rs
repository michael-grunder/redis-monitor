#![warn(clippy::all, clippy::nursery, clippy::pedantic)]
// This nursery lint misfires on values held across `.await` points and moved
// into later calls (such as byte-budget permits and output handles), where an
// earlier drop is impossible or would change behavior.
#![allow(clippy::significant_drop_tightening)]
use std::{
    str::FromStr,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use clap::{CommandFactory, Parser};
use clap_complete::generate;
use tokio::{sync::watch, task::JoinSet};

use crate::{
    cli::{Cmd, Options},
    config::{Map, ServerAuth},
    connection::{Cluster, Monitor, ServerAddr, TlsConfig},
    output::Formatter,
    pipeline::{BatchConfig, IoMessage, OUTPUT_BYTE_BUDGET, Pipeline},
    topology::ClusterGroup,
};

mod cli;
mod config;
mod connection;
mod filter;
mod output;
mod pipeline;
mod stats;
mod topology;

#[derive(Default)]
struct Sources {
    standalone: Vec<Monitor>,
    clusters: Vec<ClusterGroup>,
}

impl Sources {
    fn monitors(&self) -> Vec<Monitor> {
        self.standalone
            .iter()
            .cloned()
            .chain(self.clusters.iter().flat_map(ClusterGroup::monitors))
            .collect()
    }
}

// Preserve support for seeds from multiple clusters. Seeds discovering the same
// cluster share a supervisor and serve as fallback candidates on later refreshes.
async fn process_cluster_instances(
    opt: &Options,
    tls: Option<&Arc<TlsConfig>>,
    auth: &ServerAuth,
) -> Result<Sources> {
    let mut sources = Sources::default();
    for input in &opt.instances {
        let address = ServerAddr::from_str(input).with_context(|| {
            format!("Invalid Redis Cluster seed address '{input}'")
        })?;
        let cluster = Cluster::from_seed(&address, auth, tls.map(Arc::as_ref))
            .await
            .with_context(|| {
                format!(
                    "Failed to discover a Redis Cluster from seed '{input}' \
                     (resolved to {address}). The seed must be reachable and have \
                     Redis Cluster enabled; remove --cluster to monitor a \
                     standalone instance"
                )
            })?;
        let mut group = ClusterGroup {
            name: None,
            seeds: vec![address],
            auth: auth.clone(),
            tls: tls.cloned(),
            replicas: opt.replicas,
            cluster,
        };
        let mut index = 0;
        while index < sources.clusters.len() {
            if sources.clusters[index].overlaps(&group) {
                let previous = sources.clusters.swap_remove(index);
                group.seeds.extend(previous.seeds);
            } else {
                index += 1;
            }
        }
        sources.clusters.push(group);
    }
    Ok(sources)
}

async fn process_instances(
    cfg: &Map,
    opt: &Options,
    tls: Option<&Arc<TlsConfig>>,
    auth: &ServerAuth,
) -> Result<Sources> {
    let mut sources = Sources::default();
    for instance in &opt.instances {
        if let Some(entry) = cfg.get(instance) {
            let addresses = entry.get_addresses().with_context(|| {
                format!("Invalid configuration for instance '{instance}'")
            })?;
            let tls = entry.connection.tls_config().with_context(|| {
                format!("Failed to configure TLS for instance '{instance}'")
            })?;
            let auth = entry.connection.auth();
            if entry.cluster {
                // Selecting the same named cluster twice should not duplicate
                // its discovery loop or its MONITOR connections.
                if sources
                    .clusters
                    .iter()
                    .any(|c| c.name.as_ref() == Some(instance))
                {
                    continue;
                }
                let cluster = Cluster::from_seeds(&addresses, &auth, tls.as_deref())
                    .await.with_context(|| {
                        format!("Failed to discover the cluster for configured instance '{instance}'")
                    })?;
                sources.clusters.push(ClusterGroup {
                    name: Some(instance.clone()),
                    seeds: addresses,
                    auth,
                    tls,
                    replicas: opt.replicas,
                    cluster,
                });
            } else {
                sources.standalone.extend(addresses.into_iter().map(
                    |address| {
                        Monitor::new(
                            Some(instance),
                            address,
                            tls.clone(),
                            auth.clone(),
                        )
                    },
                ));
            }
        } else {
            let address = ServerAddr::from_str(instance).with_context(|| {
                format!(
                    "Unable to parse '{instance}' as a Redis address, and no \
                     configuration entry with that name exists"
                )
            })?;
            sources.standalone.push(Monitor::new(
                None,
                address,
                tls.cloned(),
                auth.clone(),
            ));
        }
    }
    Ok(sources)
}

fn format_preamble(monitors: &[Monitor]) -> String {
    let addresses = monitors
        .iter()
        .map(|m| m.address.to_string())
        .collect::<Vec<_>>()
        .join(", ");

    format!("MONITOR: {addresses}")
}

/// Start the output thread and build the settings shared by every source.
fn start_pipeline(
    opt: &Options,
    formatter: Formatter,
    shutdown: &watch::Sender<bool>,
) -> Result<(Pipeline, std::thread::JoinHandle<Result<()>>)> {
    let filter = opt.line_filter()?;
    let formatter = Arc::new(formatter);
    let batch = BatchConfig::new(opt.batch);
    let stats = opt
        .stats_interval()
        .map(|interval| (interval, Arc::new(Mutex::default())));

    let (io, output) = pipeline::start_output(
        formatter.header().map(<[u8]>::to_vec),
        batch.queue_capacity(),
        OUTPUT_BYTE_BUDGET,
        stats.clone(),
        shutdown.clone(),
    )?;

    let pipeline = Pipeline {
        io,
        filter,
        formatter,
        batch,
        stats: stats.map(|(_, shared)| shared),
    };
    Ok((pipeline, output))
}

async fn run_stdin(opt: Options, shutdown: watch::Sender<bool>) -> Result<()> {
    if !opt.key_filter.is_empty() {
        bail!(
            "--key-filter needs COMMAND metadata from a live server and cannot \
             be used with --stdin"
        );
    }
    if !opt.flags.is_empty() {
        bail!(
            "--flags needs COMMAND metadata from a live server and cannot be \
             used with --stdin"
        );
    }

    let formatter =
        Formatter::new(opt.output, opt.format.as_deref(), opt.source)?;
    let (pipeline, output) = start_pipeline(&opt, formatter, &shutdown)?;
    let io = pipeline.io.clone();

    io.send(IoMessage::Preamble("MONITOR: stdin".into()))
        .await?;
    pipeline::run_from_reader(
        "stdin",
        pipeline::ReadAhead::spawn(std::io::stdin())?,
        pipeline,
        shutdown.subscribe(),
    )
    .await;

    pipeline::finish_output(io, output).await?;
    pipeline::print_final_stats();

    Ok(())
}

async fn run_wire(opt: Options, shutdown: watch::Sender<bool>) -> Result<()> {
    // Validate filters and compile the output configuration before connecting.
    opt.line_filter()?;
    let formatter =
        Formatter::new(opt.output, opt.format.as_deref(), opt.source)?;
    let cfg = Map::load(opt.config_file.as_deref())?;
    let instances: Vec<String> = if opt.instances.is_empty() {
        vec!["localhost:6379".to_string()]
    } else {
        opt.instances.clone()
    };

    let tls = opt.connection.tls_config()?;
    let auth = opt.connection.auth();
    let opt = Options { instances, ..opt };

    let mut stopping = shutdown.subscribe();
    let sources = tokio::select! {
        biased;
        _ = stopping.wait_for(|stop| *stop) => return Ok(()),
        sources = async {
            if opt.cluster {
                process_cluster_instances(&opt, tls.as_ref(), &auth).await
            } else {
                process_instances(&cfg, &opt, tls.as_ref(), &auth).await
            }
        } => sources?,
    };
    let monitors = sources.monitors();

    let (pipeline, output) = start_pipeline(&opt, formatter, &shutdown)?;
    let io = pipeline.io.clone();

    io.send(IoMessage::Preamble(format_preamble(&monitors)))
        .await?;

    let mut tasks = JoinSet::new();
    for mon in sources.standalone {
        let pipeline = pipeline.clone();
        let shutdown = shutdown.subscribe();
        tasks.spawn(async move {
            pipeline::run_monitor(mon, pipeline, shutdown).await;
            Ok(())
        });
    }
    for group in sources.clusters {
        tasks.spawn(topology::run(
            group,
            opt.cluster_refresh,
            pipeline.clone(),
            shutdown.subscribe(),
        ));
    }
    drop(pipeline);

    let mut failure = None;
    while let Some(result) = tasks.join_next().await {
        if let Err(error) = result
            .context("Monitor supervisor task failed")
            .and_then(|r| r)
        {
            failure.get_or_insert(error);
            shutdown.send_replace(true);
        }
    }

    pipeline::finish_output(io, output).await?;
    pipeline::print_final_stats();

    failure.map_or(Ok(()), Err)
}

async fn run(opt: Options, shutdown: watch::Sender<bool>) -> Result<()> {
    if opt.stdin {
        run_stdin(opt, shutdown).await
    } else {
        run_wire(opt, shutdown).await
    }
}

async fn async_main(opt: Options) -> Result<()> {
    let (shutdown_tx, _) = watch::channel(false);
    let run = run(opt, shutdown_tx.clone());
    tokio::pin!(run);

    tokio::select! {
        r = &mut run => r,
        _ = tokio::signal::ctrl_c() => {
            eprintln!(
                "\nCtrl-C received, shutting down (press again to force)..."
            );
            shutdown_tx.send_replace(true);
            tokio::select! {
                r = &mut run => r,
                _ = tokio::signal::ctrl_c() => std::process::exit(130),
            }
        }
    }
}

fn main() -> Result<()> {
    let opt: Options = Options::parse();

    if opt.version {
        eprintln!("{}", cli::version_string());
        return Ok(());
    }

    if let Some(Cmd::Completions { shell }) = opt.cmd {
        let mut cmd = Options::command();
        generate(shell, &mut cmd, "redis-monitor", &mut std::io::stdout());
        return Ok(());
    }

    if opt.debug {
        let filter = opt.line_filter()?;
        eprintln!("{filter:#?}");
    }

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(opt.worker_threads())
        .enable_all()
        .build()
        .context("Failed to start the async runtime")?;
    let result = runtime.block_on(async_main(opt));
    // A DNS lookup on the blocking pool cannot be cancelled; don't let it hold
    // the process open after everything else has finished.
    runtime.shutdown_timeout(Duration::from_millis(100));
    result
}

#[cfg(test)]
#[path = "../tests/common/mod.rs"]
mod key_fixture;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stdin_rejects_flag_filters_it_cannot_apply() {
        let opt = Options::try_parse_from([
            "redis-monitor",
            "--stdin",
            "--flags",
            "write",
        ])
        .unwrap();
        let (shutdown, _) = watch::channel(false);

        let error = run(opt, shutdown).await.unwrap_err();

        assert!(error.to_string().contains("--flags"));
    }

    #[tokio::test]
    async fn stdin_rejects_key_filters_without_metadata() {
        let opt = Options::try_parse_from([
            "redis-monitor",
            "--stdin",
            "--key-filter",
            "user:",
        ])
        .unwrap();
        let (shutdown, _) = watch::channel(false);
        assert!(
            run(opt, shutdown)
                .await
                .unwrap_err()
                .to_string()
                .contains("--key-filter")
        );
        assert!(
            Options::try_parse_from(["redis-monitor", "--key-filter", "/[/"])
                .is_err()
        );
    }
}
