"""06 - Evidence: list the raw and processed objects of the bucket and show the final answer.

Prints the banner (date, time, Kubernetes namespace), every object under bigdata_project/raw/ and
bigdata_project/processed/ with its size and last modification date, then the top 5 of the gold table.
One run gives a screenshot of the bucket content that carries the Onyxia identifier and the date.
Read only: nothing is written.
"""

import datetime
import io

import pandas as pd

import common


def list_s3(cfg, layer: str) -> None:
    prefix = f"{common.PROJECT_PREFIX}/{layer}/"
    print(f"\ns3://{cfg.bucket}/{prefix}")
    count, total = 0, 0
    paginator = common.s3_client().get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=cfg.bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            print(f"  {obj['LastModified']:%Y-%m-%d %H:%M:%S}  {obj['Size']:>12,}  {obj['Key']}")
            count, total = count + 1, total + obj["Size"]
    print(f"  -> {count} objects, {total:,} bytes")


def list_local(layer: str) -> None:
    root = common.LOCAL_DATA_DIR / layer
    print(f"\n{root.as_posix()}/")
    count, total = 0, 0
    for path in sorted(p for p in root.rglob("*") if p.is_file()):
        stat = path.stat()
        modified = datetime.datetime.fromtimestamp(stat.st_mtime)
        print(f"  {modified:%Y-%m-%d %H:%M:%S}  {stat.st_size:>12,}  {path.relative_to(common.LOCAL_DATA_DIR).as_posix()}")
        count, total = count + 1, total + stat.st_size
    print(f"  -> {count} files, {total:,} bytes")


def main() -> None:
    args = common.parse_args(__doc__.splitlines()[0])
    cfg = common.Config.from_mode(args.mode)
    common.banner("06_list_s3.py", cfg)

    for layer in ("raw", "processed"):
        if cfg.is_s3:
            list_s3(cfg, layer)
        else:
            list_local(layer)

    gold = pd.read_parquet(io.BytesIO(common.read_bytes(cfg.processed(common.GOLD_FILE))))
    top = gold[gold["rank"] <= common.TOP_N].sort_values("rank")
    print(f"\nFinal dataset {cfg.processed(common.GOLD_FILE)}: {len(gold)} routes, top {common.TOP_N}:")
    for row in top.itertuples():
        print(f"  {int(row.rank)}. {row.departure_station} -> {row.arrival_station}: {row.late15_rate_pct:.2f} % "
              f"of {int(row.trains_run)} trains late > 15 min | main cause: {row.main_cause}")


if __name__ == "__main__":
    main()
