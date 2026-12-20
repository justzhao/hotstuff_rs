from pathlib import Path
import subprocess


ROOT = Path(__file__).resolve().parents[1]
NODES = range(4)
P2P_PORT = 9100
HTTP_PORT = 8100


def read_public_keys():
    key_files = [f"keys/node{i}.key" for i in NODES]
    for key_file in key_files:
        if not (ROOT / key_file).is_file():
            raise SystemExit(f"找不到节点密钥：{key_file}")

    public_keys = []
    for key_file in key_files:
        result = subprocess.run(
            ["cargo", "run", "--quiet", "-p", "hotstuff-node", "--", "keygen", "--out", key_file],
            cwd=ROOT,
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            raise SystemExit(f"读取 {key_file} 的公钥失败：\n{result.stderr}")

        for line in result.stdout.splitlines():
            if line.startswith("public_key: "):
                public_keys.append(line.removeprefix("public_key: "))
                break
        else:
            raise SystemExit(f"没有从 {key_file} 的命令输出中找到公钥")

    if len(set(public_keys)) != len(NODES):
        raise SystemExit("四个验证者必须使用不同的密钥")

    return public_keys


def generate_configs(output_dir):
    destinations = [output_dir / f"node{i}.toml" for i in NODES]
    for destination in destinations:
        if destination.exists():
            raise SystemExit(f"配置已存在：{destination}")

    public_keys = read_public_keys()
    output_dir.mkdir(parents=True, exist_ok=True)

    for i, destination in enumerate(destinations):
        lines = [
            'chain_id = "local-test"',
            f'listen = "127.0.0.1:{P2P_PORT + i}"',
            f'http_api = "127.0.0.1:{HTTP_PORT + i}"',
            f'data_dir = "./data/consensus/node{i}"',
            f'keypair_path = "./keys/node{i}.key"',
            f'log_dir = "./logs/node{i}"',
        ]

        for j, key in enumerate(public_keys):
            if j != i:
                lines.extend([
                    "", "[[peers]]",
                    f'public_key = "{key}"',
                    f'address = "127.0.0.1:{P2P_PORT + j}"',
                ])

        for key in public_keys:
            lines.extend(["", "[[validators]]", f'public_key = "{key}"', "power = 1"])

        with destination.open("x", encoding="utf-8") as config:
            config.write("\n".join(lines) + "\n")
        print(destination)


if __name__ == "__main__":
    generate_configs(ROOT / "configs" / "consensus")
