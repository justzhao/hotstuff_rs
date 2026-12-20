use std::{
    fs::{self, OpenOptions},
    io::{self, Write},
    path::Path,
};

use base64::{engine::general_purpose::STANDARD, Engine};
use ed25519_dalek::SigningKey;
use rand_core::OsRng;

pub(crate) fn keygen(out: &Path) -> io::Result<()> {
    let key = match fs::read(out) {
        Ok(bytes) => {
            let secret: [u8; 32] = bytes.try_into().map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "私钥文件格式错误：应为 32 字节")
            })?;
            println!("使用已有私钥：{}", out.display());
            SigningKey::from_bytes(&secret)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            if let Some(parent) = out.parent().filter(|parent| !parent.as_os_str().is_empty()) {
                fs::create_dir_all(parent)?;
            }

            let key = SigningKey::generate(&mut OsRng);
            let mut options = OpenOptions::new();
            options.write(true).create_new(true);

            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }

            let mut file = options.open(out)?;
            file.write_all(&key.to_bytes())?;
            file.sync_all()?;
            println!("新私钥已保存至：{}", out.display());

            key
        }
        Err(error) => return Err(error),
    };

    println!(
        "public_key: {}",
        STANDARD.encode(key.verifying_key().to_bytes())
    );
    Ok(())
}

pub(crate) fn load_signing_key(path: &Path) -> io::Result<SigningKey> {
    let bytes = fs::read(path).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("读取私钥文件 {} 失败：{error}", path.display()),
        )
    })?;

    let secret: [u8; 32] = bytes.try_into().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("私钥文件 {} 必须为 32 字节", path.display()),
        )
    })?;

    Ok(SigningKey::from_bytes(&secret))
}
