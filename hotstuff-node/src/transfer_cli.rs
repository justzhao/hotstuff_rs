use std::{
    fs::{self, OpenOptions},
    io::{self, Write},
    path::PathBuf,
};

use base64::{engine::general_purpose::STANDARD, Engine};
use borsh::BorshSerialize;
use clap::Args;
use ed25519_dalek::SigningKey;

use crate::number_app::Tx;

#[derive(Args)]
pub(crate) struct SignTransferArgs {
    #[arg(long)]
    from_key: PathBuf,
    #[arg(long)]
    to: String,
    #[arg(long)]
    amount: u64,
    #[arg(long)]
    out: PathBuf,
}

/*

使用已有私钥：./keys/alice.key
public_key: YwfJl4am1fTJlSaeKkd5mn9KdKKa/ZFW0gJzxLisntc=

新私钥已保存至：./keys/bob.key
public_key: KTy2d563W5pauzfPsGGNpQ/PAfP5MlV/y4Iauy/XYqM=


cargo run -p hotstuff-node -- sign-transfer \
  --from-key ./keys/alice.key \
  --to 'KTy2d563W5pauzfPsGGNpQ/PAfP5MlV/y4Iauy/XYqM=' \
  --amount 7 \
  --out ./alice-to-bob.tx

*/

pub(crate) fn sign_transfer(args: SignTransferArgs) -> Result<(), Box<dyn std::error::Error>> {
    let secret: [u8; 32] = fs::read(&args.from_key)?.try_into().map_err(|_| {
        io::Error::new(io::ErrorKind::InvalidData, "私钥文件应为 32 字节")
    })?;
    let sender = SigningKey::from_bytes(&secret);

    let recipient: [u8; 32] = STANDARD.decode(&args.to)?.try_into().map_err(|_| {
        io::Error::new(io::ErrorKind::InvalidInput, "收款公钥应为 32 字节")
    })?;

    let tx = Tx::new_transfer(&sender, recipient, args.amount)?;
    let bytes = tx.try_to_vec()?;

    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&args.out)?;
    file.write_all(&bytes)?;

    println!("已签名交易保存到 {}", args.out.display());
    Ok(())
}


pub(crate) fn load_signed_transfer(path: &std::path::Path) -> io::Result<Tx> {
    use borsh::BorshDeserialize;

    let bytes = fs::read(path)?;
    let tx = Tx::try_from_slice(&bytes)?;

    if !matches!(&tx, Tx::Transfer { .. }) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "交易文件必须包含一笔转账",
        ));
    }

    Ok(tx)
}