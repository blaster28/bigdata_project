"""01 - Upload the raw files of data/raw/ to s3://<bucket>/bigdata_project/raw/.

Idempotent: an object already present with the same MD5 (ETag of a single PUT) is not sent again.
In LOCAL mode, nothing is sent: the raw data stays in data/raw/.
"""

import hashlib
import json
import sys

from botocore.exceptions import ClientError

import common


def md5_of(path) -> str:
    return hashlib.md5(path.read_bytes()).hexdigest()


def main() -> None:
    args = common.parse_args(__doc__.splitlines()[0])
    cfg = common.Config.from_mode(args.mode)
    common.banner("01_upload_raw_s3.py", cfg)

    raw_file = common.local_raw_path(common.RAW_FILE)
    meta_file = common.local_raw_path(common.RAW_METADATA_FILE)
    if not raw_file.exists() or not meta_file.exists():
        sys.exit("ERREUR: données brutes absentes, lancer d'abord src/00_download.py")

    if not cfg.is_s3:
        print(f"Mode LOCAL : pas d'envoi S3, les données brutes restent dans {raw_file.parent}")
        for path in sorted(raw_file.parent.iterdir()):
            print(f"  {path.stat().st_size:>10}  {path.name}")
        return

    metadata = json.loads(meta_file.read_text(encoding="utf-8"))
    s3 = common.s3_client()
    for path, content_type in ((raw_file, "text/csv"), (meta_file, "application/json")):
        bucket, key = common.split_s3_uri(cfg.raw(path.name))
        local_md5 = md5_of(path)
        try:
            remote_etag = s3.head_object(Bucket=bucket, Key=key)["ETag"].strip('"')
        except ClientError:
            remote_etag = None
        if remote_etag == local_md5:
            print(f"Déjà présent et identique (md5 {local_md5}) : s3://{bucket}/{key}")
            continue
        s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=path.read_bytes(),
            ContentType=content_type,
            # S3 user metadata must be ASCII
            Metadata={
                "source": "SNCF regularite-mensuelle-tgv-aqst",
                "license": "ODbL-1.0",
                "downloaded-at-utc": metadata["downloaded_at_utc"],
                "sha256": metadata["sha256"],
            },
        )
        print(f"Envoyé : {path.name} -> s3://{bucket}/{key} ({path.stat().st_size} octets)")

    print(f"\nContenu de s3://{cfg.bucket}/{common.PROJECT_PREFIX}/raw/ :")
    listing = s3.list_objects_v2(Bucket=cfg.bucket, Prefix=f"{common.PROJECT_PREFIX}/raw/")
    for obj in listing.get("Contents", []):
        print(f"  {obj['LastModified']:%Y-%m-%d %H:%M:%S}  {obj['Size']:>10}  {obj['Key']}")


if __name__ == "__main__":
    main()
