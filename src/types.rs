use chrono::{DateTime, Datelike, Utc};
use serde::{Deserialize, Serialize};

use crate::DownloadTask;

/// Represents the top-level information about a futures exchange.
#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct ExchangeInfo {
    pub id: String,
    pub name: String,
    pub enabled: bool,
    pub available_since: DateTime<Utc>,
    pub available_channels: Vec<String>,
    pub available_symbols: Vec<AvailableSymbol>,
    pub datasets: Datasets,
    pub incident_reports: Vec<IncidentReport>,
}

impl ExchangeInfo {
    pub fn tasks(&self, date: DateTime<Utc>, ty: &str, filters: &Vec<String>) -> Vec<DownloadTask> {
        let mut out = vec![];
        for sym in self.datasets.symbols.iter() {
            if sym.r#type == ty
                && sym.id.contains("USDT")
                && date <= sym.available_to
                && date >= sym.available_since
            {
                for ty in sym.data_types.iter() {
                    if filters.contains(ty) {
                        let task = DownloadTask {
                            cex: self.id.clone(),
                            symbol: sym.id.clone(),
                            ty: ty.clone(),
                            year: date.year() as _,
                            month: date.month() as _,
                            day: date.day() as _,
                        };
                        out.push(task);
                    }
                }
            }
        }
        out
    }
}

/// Represents a symbol available for live data channels.
#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct AvailableSymbol {
    pub id: String,
    #[serde(rename = "type")]
    pub r#type: String,
    pub available_since: DateTime<Utc>,
}

/// Contains information about historical datasets.
#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct Datasets {
    pub formats: Vec<String>,
    pub exported_from: DateTime<Utc>,
    pub exported_until: DateTime<Utc>,
    pub stats: Stats,
    pub symbols: Vec<DatasetSymbol>,
}

/// Represents a symbol within the historical datasets.
#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct DatasetSymbol {
    pub id: String,
    pub data_types: Vec<String>,
    #[serde(rename = "type")]
    pub r#type: String,
    pub available_since: DateTime<Utc>,
    pub available_to: DateTime<Utc>,
    pub stats: Stats,
}

/// General statistics for trades and book changes.
#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct Stats {
    pub trades: u64,
    pub book_changes: u64,
}

/// Represents a reported service incident.
#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct IncidentReport {
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    pub status: String,
    pub details: String,
}
