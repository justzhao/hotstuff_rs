use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::Path,
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};

use log::{Level, LevelFilter, Log, Metadata, Record};

struct NodeLogger {
    file: Mutex<Option<File>>,
}

impl Log for NodeLogger {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.level() <= Level::Info
            && (metadata.target().starts_with("hotstuff_node::")
                || metadata.target() == "hotstuff_block_rs::logging")
    }

    fn log(&self, record: &Record<'_>) {
        if !self.enabled(record.metadata()) {
            return;
        }

        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let line = format!(
            "{}.{:03} {:5} {}",
            timestamp.as_secs(),
            timestamp.subsec_millis(),
            record.level(),
            record.args()
        );

        let mut file = self.file.lock().unwrap_or_else(|error| error.into_inner());
        let mut console = io::stderr().lock();
        let _ = writeln!(console, "{line}");

        if let Some(file) = file.as_mut() {
            if let Err(error) = writeln!(file, "{line}") {
                let _ = writeln!(console, "写入节点日志失败：{error}");
            }
        }
    }

    fn flush(&self) {
        if let Some(file) = self
            .file
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_mut()
        {
            let _ = file.flush();
        }
    }
}

pub(crate) fn init(log_dir: Option<&Path>) -> io::Result<()> {
    let file = match log_dir {
        Some(dir) => {
            fs::create_dir_all(dir)?;
            Some(
                OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(dir.join("node.log"))?,
            )
        }
        None => None,
    };

    log::set_boxed_logger(Box::new(NodeLogger {
        file: Mutex::new(file),
    }))
    .map_err(io::Error::other)?;
    log::set_max_level(LevelFilter::Info);

    if let Some(dir) = log_dir {
        log::info!("节点日志：{}", dir.join("node.log").display());
    }

    Ok(())
}
