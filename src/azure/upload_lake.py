"""Upload local lake files to ADLS Gen2 using Azure Identity, never account keys."""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")


def upload_tree(data_root: Path, filesystem_name: str, account_name: str) -> int:
    try:
        from azure.identity import DefaultAzureCredential
        from azure.storage.filedatalake import DataLakeServiceClient
    except ImportError as exc:
        raise RuntimeError("Install Azure support with: python -m pip install -r requirements-azure.txt") from exc
    if not account_name:
        raise ValueError("Set AZURE_STORAGE_ACCOUNT to the ADLS Gen2 storage account name")
    service = DataLakeServiceClient(
        account_url=f"https://{account_name}.dfs.core.windows.net",
        credential=DefaultAzureCredential(),
    )
    filesystem = service.get_file_system_client(filesystem_name)
    try:
        filesystem.get_file_system_properties()
    except Exception as exc:
        if exc.__class__.__name__ not in {"ResourceNotFoundError", "FileSystemNotFoundError"}:
            raise
        filesystem.create_file_system()

    uploaded = 0
    for path in sorted(data_root.rglob("*")):
        if not path.is_file() or path.name == ".gitkeep" or path.name.startswith("."):
            continue
        remote_path = path.relative_to(data_root).as_posix()
        file_client = filesystem.get_file_client(remote_path)
        with path.open("rb") as local_file:
            file_client.upload_data(local_file, overwrite=True)
        uploaded += 1
        print(f"Uploaded {path} → {filesystem_name}/{remote_path}")
    return uploaded


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=Path("data"))
    parser.add_argument("--account", default=os.getenv("AZURE_STORAGE_ACCOUNT", ""))
    parser.add_argument("--filesystem", default=os.getenv("AZURE_STORAGE_FILESYSTEM", "banking-lake"))
    args = parser.parse_args()
    count = upload_tree(args.data_root, args.filesystem, args.account)
    print(f"ADLS upload complete: {count:,} file(s). Authentication used DefaultAzureCredential.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
