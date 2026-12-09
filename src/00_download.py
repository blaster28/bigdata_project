"""00 - Download the raw dataset (SNCF, monthly TGV punctuality by route) into data/raw/.

Idempotent: if the file is already present, it is kept (use --force to download it again).
A metadata file records the source, the license, the download date, the size and the SHA-256.
"""

import json
import sys
import urllib.request

import common

MIN_BYTES, MAX_BYTES = 1_000_000, 5_000_000


def download(url: str, target) -> None:
    tmp = target.with_suffix(target.suffix + ".part")
    request = urllib.request.Request(url, headers={"User-Agent": "bigdata-project-ece/0.1"})
    with urllib.request.urlopen(request, timeout=120) as response, open(tmp, "wb") as f:
        while chunk := response.read(1 << 16):
            f.write(chunk)
    tmp.replace(target)  # atomic: never a partial file under the final name


def main() -> None:
    args = common.parse_args(
        __doc__.splitlines()[0],
        lambda p: p.add_argument("--force", action="store_true", help="download again even if the file exists"),
    )
    cfg = common.Config.from_mode(args.mode)
    common.banner("00_download.py", cfg)

    target = common.local_raw_path(common.RAW_FILE)
    meta_path = common.local_raw_path(common.RAW_METADATA_FILE)
    target.parent.mkdir(parents=True, exist_ok=True)

    if target.exists() and meta_path.exists() and not args.force:
        print(f"Already present, not downloaded again: {target} (use --force to override)")
        metadata = json.loads(meta_path.read_text(encoding="utf-8"))
    else:
        print(f"Downloading {common.DATASET['url']}")
        download(common.DATASET["url"], target)
        with open(target, encoding="utf-8-sig", newline="") as f:
            physical_lines = sum(1 for _ in f)
        metadata = {
            **common.DATASET,
            "file": common.RAW_FILE,
            "downloaded_at_utc": common.now_utc().isoformat(timespec="seconds"),
            "size_bytes": target.stat().st_size,
            "sha256": common.sha256_of(target),
            "physical_lines": physical_lines,
        }
        meta_path.write_text(json.dumps(metadata, ensure_ascii=False, indent=2), encoding="utf-8")

    size = target.stat().st_size
    print(f"File          : {target}")
    print(f"Size          : {size:,} bytes ({size / 1e6:.2f} MB)")
    print(f"SHA-256       : {metadata['sha256']}")
    print(f"Downloaded at : {metadata['downloaded_at_utc']}")
    print(f"License       : {metadata['license']}")
    if not MIN_BYTES <= size <= MAX_BYTES:
        sys.exit(f"ERROR: size outside the required range [1 MB, 5 MB]: {size} bytes")
    print("Check         : size between 1 MB and 5 MB -> OK")


if __name__ == "__main__":
    main()
