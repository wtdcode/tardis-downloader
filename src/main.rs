use clap::Parser;
use color_eyre::{Result, eyre::eyre};
use log::info;
use std::{
    io::{BufReader, Cursor, Read},
    net::IpAddr,
    path::PathBuf,
    str::FromStr,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::{io::AsyncWriteExt, sync::mpsc};

use crate::types::ExchangeInfo;

const TARDIS_URL: &str = "https://api.tardis.dev";

mod types;

#[derive(Debug, Clone)]
struct DownloadTask {
    pub cex: String,
    pub symbol: String,
    pub ty: String,
    pub year: u16,
    pub month: u16,
    pub day: u16,
}

impl DownloadTask {
    pub async fn download(
        &self,
        output: PathBuf,
        key: String,
        client: reqwest::Client,
    ) -> Result<()> {
        let folder = output
            .join(&self.cex)
            .join(&self.symbol)
            .join(&self.ty)
            .join(self.year.to_string())
            .join(self.month.to_string());
        let path = folder
            .join(format!("{}-{}-{}.csv", self.year, self.month, self.day));
        let tmp_path = folder
            .join(format!("{}-{}-{}.csv.tmp", self.year, self.month, self.day));
        if path.exists() {
            log::debug!("{} already there, skipped", path.display());
            return Ok(());
        } else {
            if !folder.exists() {
                std::fs::create_dir_all(folder)?;
            }
        }
        let url = format!(
            "https://datasets.tardis.dev/v1/{}/{}/{:04}/{:02}/{:02}/{}.csv.gz",
            self.cex, self.ty, self.year, self.month, self.day, self.symbol
        );
        log::info!("Dowloading to {} from {}", path.display(), &url);
        let bs = client
            .get(url.clone())
            .header("Authorization", format!("Bearer {}", key))
            .send()
            .await?
            .bytes()
            .await?;
        let rdr = Cursor::new(&bs);
        let mut dmp = flate2::read::GzDecoder::new(rdr);
        let mut out = vec![];
        dmp.read_to_end(&mut out).map_err(|e| {
            eyre!(
                "can not decode {} resp: {:?}",
                url,
                String::from_utf8_lossy(&bs)
            )
        })?;
        let mut fp = tokio::fs::File::create(&tmp_path).await?;
        fp.write_all(&out).await?;
        std::fs::rename(tmp_path, &path)?;
        log::info!("Written to {}", path.display());
        Ok(())
    }
}

struct RunnerHandle {
    pub tx: mpsc::Sender<DownloadTask>,
    pub handle: tokio::task::JoinHandle<()>,
}

impl RunnerHandle {
    pub async fn wait(self) {
        drop(self.tx);
        self.handle.await.unwrap();
    }
}

struct RunnersManager {
    pub runners: Vec<RunnerHandle>,
    pub idx: AtomicUsize,
}

impl RunnersManager {
    pub fn new(runners: Vec<RunnerHandle>) -> Self {
        Self {
            runners,
            idx: AtomicUsize::new(0),
        }
    }

    pub async fn send_msg(&self, msg: DownloadTask) {
        let idx = self.idx.fetch_add(1, Ordering::SeqCst) % self.runners.len();
        self.runners
            .get(idx)
            .unwrap()
            .tx
            .send(msg)
            .await
            .expect("can not send msg?!")
    }

    pub async fn wait(self) {
        for runner in self.runners.into_iter() {
            info!("Waiting runner...");
            runner.wait().await;
        }
    }
}

#[derive(Parser)]
struct DownloadArgs {
    #[arg(short, long, default_value = "binance-futures")]
    pub cex: String,
    #[arg(short, long, default_value = "perpetual")]
    pub symbol_type: String,
    #[arg(short, long, value_delimiter = ',')]
    pub locals: Vec<String>,
    #[arg(short, long)]
    pub output: PathBuf,
    #[arg(short, long)]
    pub key: String,
    #[arg(short, long)]
    pub runners: usize,
    #[arg(
        short,
        long,
        value_delimiter = ',',
        default_value = "trades,quotes,derivative_ticker,liquidations,book_ticker"
    )]
    pub filters: Vec<String>,
    #[arg(short, long)]
    pub start_date: Option<chrono::DateTime<chrono::Utc>>,
    #[arg(short, long)]
    pub days: Option<i64>,
    #[arg(short, long)]
    pub end_date: Option<chrono::DateTime<chrono::Utc>>,
}

async fn main_entry() -> Result<()> {
    let args = DownloadArgs::parse();
    let mut clients = vec![];

    log::info!("Filters are: {:?}", &args.filters);
    for local in args.locals {
        let client = reqwest::Client::builder()
            .local_address(IpAddr::from_str(&local).ok())
            .build()?;
        clients.push(client);
    }

    let bs = clients[0]
        .get(format!("{}/v1/exchanges/{}", TARDIS_URL, args.cex))
        .send()
        .await?
        .bytes()
        .await?;
    let symbols: ExchangeInfo = serde_json::from_slice(&bs)?;
    let mut runners = vec![];

    for idx in 0..args.runners {
        let (tx, mut rx) = mpsc::channel::<DownloadTask>(16);
        let client = clients.get(idx % clients.len()).unwrap().clone();
        let key = args.key.clone();
        let output = args.output.clone();
        let handle = tokio::spawn(async move {
            while let Some(task) = rx.recv().await {
                loop {
                    match tokio::time::timeout(
                        Duration::from_secs(5 * 60),
                        task.download(output.clone(), key.clone(), client.clone()),
                    )
                    .await
                    {
                        Ok(Ok(_)) => {
                            break;
                        }
                        Ok(Err(e)) => {
                            log::warn!("Has error: {}, retry", e);
                            tokio::time::sleep(Duration::from_secs(1)).await;
                            continue;
                        }
                        Err(_) => {
                            log::warn!("Timeout after 300 s");
                            continue;
                        }
                    }
                }
            }
        });
        runners.push(RunnerHandle { tx, handle });
    }
    let mgr = RunnersManager::new(runners);
    let start = chrono::Utc::now();
    let mut now = if let Some(start) = args.start_date {
        start
    } else {
        chrono::Utc::now()
    };
    let end = if let Some(end) = args.end_date {
        Some(end)
    } else if let Some(days) = args.days {
        Some(now - chrono::Duration::days(days))
    } else {
        None
    };
    loop {
        log::debug!("Trying date {}", now);
        let tasks = symbols.tasks(now, &args.symbol_type, &args.filters);
        for task in tasks {
            log::debug!("Sending a task {:?}", &task);
            mgr.send_msg(task).await;
        }
        now = if let Some(next) = now.checked_sub_signed(chrono::Duration::days(1)) {
            if (start - next).num_days() > (365 * 20) {
                break;
            }
            info!("See if {} has datas", next);
            next
        } else {
            break;
        };
        if let Some(end) = &end {
            if now <= *end {
                break;
            }
        }
    }
    info!("Waiting all runners!");
    mgr.wait().await;

    Ok(())
}

fn main() {
    color_eyre::install().unwrap();
    env_logger::init();
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(main_entry())
        .unwrap()
}
