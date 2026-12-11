"""Shared configuration of the pipeline scripts.

- Execution mode: LOCAL (files in data/) or ONYXIA (reads and writes on S3),
  chosen with the --mode argument or the PIPELINE_MODE environment variable.
- Banner printed at the start of every script: date and time, Kubernetes namespace, mode.
- S3 access: credentials come only from the environment variables (or the AWS profile),
  never from the code.
"""

import argparse
import datetime
import hashlib
import io
import json
import os
import platform
import shutil
import socket
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
LOCAL_DATA_DIR = REPO_ROOT / "data"
EVIDENCE_DIR = REPO_ROOT / "evidence"
PROJECT_PREFIX = "bigdata_project"

# Source dataset (official French title, English translation)
DATASET = {
    "name": "Régularité mensuelle TGV par liaisons",
    "name_en": "Monthly TGV punctuality by route",
    "producer": "SNCF Voyageurs (AQST data)",
    "page": "https://www.data.gouv.fr/datasets/regularite-mensuelle-tgv-par-liaisons",
    "url": (
        "https://ressources.data.sncf.com/api/explore/v2.1/catalog/datasets/"
        "regularite-mensuelle-tgv-aqst/exports/csv?use_labels=true"
    ),
    "license": "Open Database License (ODbL) 1.0",
    "license_url": "https://opendatacommons.org/licenses/odbl/1-0/",
}
RAW_FILE = "regularite-mensuelle-tgv-aqst.csv"
RAW_METADATA_FILE = "regularite-mensuelle-tgv-aqst.metadata.json"

# Raw CSV header (French labels of the source) -> English snake_case column names used from silver onwards
COLUMNS = {
    "Date": "month",
    "Service": "service",
    "Gare de départ": "departure_station",
    "Gare d'arrivée": "arrival_station",
    "Durée moyenne du trajet": "avg_journey_min",
    "Nombre de circulations prévues": "planned_trains",
    "Nombre de trains annulés": "cancelled_trains",
    "Commentaire annulations": "cancellation_comment",
    "Nombre de trains en retard au départ": "late_departures",
    "Retard moyen des trains en retard au départ": "avg_departure_delay_late_min",
    "Retard moyen de tous les trains au départ": "avg_departure_delay_all_min",
    "Commentaire retards au départ": "departure_delay_comment",
    "Nombre de trains en retard à l'arrivée": "late_arrivals",
    "Retard moyen des trains en retard à l'arrivée": "avg_arrival_delay_late_min",
    "Retard moyen de tous les trains à l'arrivée": "avg_arrival_delay_all_min",
    "Commentaire retards à l'arrivée": "arrival_delay_comment",
    "Nombre trains en retard > 15min": "late_over_15",
    "Retard moyen trains en retard > 15 (si liaison concurrencée par vol)": "avg_delay_late_over_15_min",
    "Nombre trains en retard > 30min": "late_over_30",
    "Nombre trains en retard > 60min": "late_over_60",
    "Prct retard pour causes externes": "pct_cause_external",
    "Prct retard pour cause infrastructure": "pct_cause_infrastructure",
    "Prct retard pour cause gestion trafic": "pct_cause_traffic_management",
    "Prct retard pour cause matériel roulant": "pct_cause_rolling_stock",
    "Prct retard pour cause gestion en gare et réutilisation de matériel": "pct_cause_station_operations",
    "Prct retard pour cause prise en compte voyageurs (affluence, gestions PSH, correspondances)":
        "pct_cause_passengers",
}
INT_COLUMNS = [
    "avg_journey_min", "planned_trains", "cancelled_trains", "late_departures", "late_arrivals",
    "late_over_15", "late_over_30", "late_over_60",
]
CAUSE_COLUMNS = [
    "pct_cause_external", "pct_cause_infrastructure", "pct_cause_traffic_management",
    "pct_cause_rolling_stock", "pct_cause_station_operations", "pct_cause_passengers",
]
DOUBLE_COLUMNS = [
    "avg_departure_delay_late_min", "avg_departure_delay_all_min", "avg_arrival_delay_late_min",
    "avg_arrival_delay_all_min", "avg_delay_late_over_15_min", *CAUSE_COLUMNS,
]


def share_column(cause_column: str) -> str:
    """pct_cause_external -> share_external (weighted share of a cause in the gold table)."""
    return "share_" + cause_column.removeprefix("pct_cause_")


# Outputs (relative to processed/)
SILVER_FILE = "silver/tgv_punctuality_clean.parquet"
QUALITY_FILE = "quality/quality_checks.json"
GOLD_FILE = "gold/routes_late15_2018_2025.parquet"
GOLD_CSV_FILE = "gold/routes_late15_2018_2025.csv"
GOLD_YEARLY_FILE = "gold/top5_late15_by_year.csv"
VERIFY_FILE = "verification/verification_pandas_vs_duckdb.csv"
VERIFY_SUMMARY_FILE = "verification/verification_summary.json"
BENCHMARK_FILE = "benchmark/benchmark_results.csv"

# Scope of the research question
PERIOD_START = "2018-01-01"
PERIOD_END = "2025-12-01"
SERVICE = "National"
MIN_MONTHS = 48  # a route must have at least 48 valid months out of 96 to be ranked
TOP_N = 5
CAUSE_SUM_TOLERANCE = 1.0  # cause percentages must sum to 100 +/- 1
ABERRANT_MEAN_DELAY = -30.0  # mean delay of all trains below -30 min (30 min early on average): aberrant
MAX_DURATION_MIN = 600  # a TGV route above 10 h on average: aberrant


def now_utc() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def kubernetes_namespace() -> tuple[str, str]:
    """Return (namespace, source) or ("unavailable", reason)."""
    value = os.environ.get("KUBERNETES_NAMESPACE")
    if value:
        return value, "KUBERNETES_NAMESPACE variable"
    sa_file = Path("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
    if sa_file.exists():
        return sa_file.read_text().strip(), str(sa_file)
    if shutil.which("kubectl"):
        try:
            out = subprocess.run(
                ["kubectl", "config", "view", "--minify", "--output", "jsonpath={..namespace}"],
                capture_output=True, text=True, timeout=5,
            ).stdout.strip()
            if out:
                return out, "kubectl config view"
        except (subprocess.SubprocessError, OSError):
            pass
    return "unavailable", "not running on Kubernetes"


def parse_args(description: str, extra=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument(
        "--mode",
        type=str.upper,
        choices=["LOCAL", "ONYXIA"],
        default=os.environ.get("PIPELINE_MODE", "LOCAL").upper(),
        help="LOCAL: files in data/; ONYXIA: read/write on S3 (default: $PIPELINE_MODE, else LOCAL)",
    )
    if extra:
        extra(parser)
    return parser.parse_args()


@dataclass
class Config:
    mode: str
    bucket: str | None = None

    @classmethod
    def from_mode(cls, mode: str) -> "Config":
        if mode == "LOCAL":
            return cls(mode="LOCAL")
        bucket = os.environ.get("S3_BUCKET") or os.environ.get("KUBERNETES_NAMESPACE")
        if not bucket:
            sys.exit("ERROR: ONYXIA mode without a bucket. Set S3_BUCKET (or KUBERNETES_NAMESPACE).")
        return cls(mode="ONYXIA", bucket=bucket)

    @property
    def is_s3(self) -> bool:
        return self.mode == "ONYXIA"

    def _uri(self, layer: str, name: str) -> str:
        if self.is_s3:
            return f"s3://{self.bucket}/{PROJECT_PREFIX}/{layer}/{name}"
        return (LOCAL_DATA_DIR / layer / name).as_posix()

    def raw(self, name: str = "") -> str:
        return self._uri("raw", name)

    def processed(self, name: str = "") -> str:
        return self._uri("processed", name)


def local_raw_path(name: str) -> Path:
    """Raw files are always downloaded locally first (00), then sent to S3 (01)."""
    return LOCAL_DATA_DIR / "raw" / name


def spark_uri(uri: str) -> str:
    """Spark's Hadoop connector uses the s3a:// scheme."""
    return "s3a://" + uri[len("s3://"):] if uri.startswith("s3://") else uri


def banner(script: str, cfg: Config) -> None:
    local = datetime.datetime.now().astimezone()
    namespace, source = kubernetes_namespace()
    lines = [
        f"Script        : {script}",
        f"Date/time     : {local:%Y-%m-%d %H:%M:%S %Z} (UTC {now_utc():%Y-%m-%d %H:%M:%S})",
        f"K8s namespace : {namespace} ({source})",
        f"Host / pod    : {os.environ.get('HOSTNAME') or socket.gethostname()}",
        f"Mode          : {cfg.mode}" + (f" (bucket {cfg.bucket})" if cfg.is_s3 else " (local files in data/)"),
        f"Raw           : {cfg.raw()}",
        f"Processed     : {cfg.processed()}",
        f"Python        : {platform.python_version()} ({platform.system()} {platform.machine()})",
    ]
    width = min(max(len(line) for line in lines), 100)
    print("=" * width)
    print("\n".join(lines))
    print("=" * width, flush=True)


# ---------------------------------------------------------------------------
# S3 access
# ---------------------------------------------------------------------------

def s3_endpoint_url() -> str:
    for var in ("AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL", "S3_ENDPOINT_URL"):
        if os.environ.get(var):
            return os.environ[var].rstrip("/")
    host = os.environ.get("AWS_S3_ENDPOINT")
    if not host:
        sys.exit("ERROR: unknown S3 endpoint. Set AWS_S3_ENDPOINT (provided by Onyxia).")
    return host.rstrip("/") if host.startswith("http") else f"https://{host.rstrip('/')}"


def s3_region() -> str:
    return os.environ.get("AWS_DEFAULT_REGION") or os.environ.get("AWS_REGION") or "us-east-1"


def s3_client():
    import boto3
    from botocore.config import Config as BotoConfig

    # Credentials: AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN
    # (or the "default" profile), read by boto3 itself.
    return boto3.client(
        "s3",
        endpoint_url=s3_endpoint_url(),
        region_name=s3_region(),
        config=BotoConfig(
            s3={"addressing_style": "path"},
            # S3-compatible backends (SeaweedFS, MinIO) do not all support the new default checksums
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )


def split_s3_uri(uri: str) -> tuple[str, str]:
    bucket, _, key = uri[len("s3://"):].partition("/")
    return bucket, key


def read_bytes(uri: str) -> bytes:
    if uri.startswith("s3://"):
        bucket, key = split_s3_uri(uri)
        return s3_client().get_object(Bucket=bucket, Key=key)["Body"].read()
    return Path(uri).read_bytes()


def size_of(uri: str) -> int:
    if uri.startswith("s3://"):
        bucket, key = split_s3_uri(uri)
        return s3_client().head_object(Bucket=bucket, Key=key)["ContentLength"]
    return Path(uri).stat().st_size


def write_bytes(uri: str, data: bytes, content_type: str = "application/octet-stream") -> None:
    if uri.startswith("s3://"):
        bucket, key = split_s3_uri(uri)
        s3_client().put_object(Bucket=bucket, Key=key, Body=data, ContentType=content_type)
    else:
        path = Path(uri)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)


def write_json(uri: str, payload: dict) -> None:
    data = json.dumps(payload, ensure_ascii=False, indent=2, default=str).encode("utf-8")
    write_bytes(uri, data, "application/json")


def write_csv(uri: str, df) -> None:
    buffer = io.StringIO()
    df.to_csv(buffer, index=False)
    write_bytes(uri, buffer.getvalue().encode("utf-8"), "text/csv")


def ensure_local_parent(uri: str) -> None:
    if not uri.startswith("s3://"):
        Path(uri).parent.mkdir(parents=True, exist_ok=True)


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sql_str(value: str) -> str:
    """SQL string literal with escaped quotes."""
    return "'" + value.replace("'", "''") + "'"


def duckdb_connect(cfg: Config):
    """DuckDB connection; in ONYXIA mode, S3 secret built from the environment variables."""
    import duckdb

    con = duckdb.connect()
    if not cfg.is_s3:
        return con
    con.execute("INSTALL httpfs")
    con.execute("LOAD httpfs")
    if os.environ.get("AWS_ACCESS_KEY_ID") and os.environ.get("AWS_SECRET_ACCESS_KEY"):
        endpoint = s3_endpoint_url()
        options = {
            "TYPE": "s3",
            "KEY_ID": sql_str(os.environ["AWS_ACCESS_KEY_ID"]),
            "SECRET": sql_str(os.environ["AWS_SECRET_ACCESS_KEY"]),
            "ENDPOINT": sql_str(endpoint.split("://", 1)[1]),
            "USE_SSL": "true" if endpoint.startswith("https") else "false",
            "URL_STYLE": "'path'",
            "REGION": sql_str(s3_region()),
            # Scope longer than the one of the Onyxia persistent secret: this secret wins
            "SCOPE": sql_str(f"s3://{cfg.bucket}"),
        }
        if os.environ.get("AWS_SESSION_TOKEN"):
            options["SESSION_TOKEN"] = sql_str(os.environ["AWS_SESSION_TOKEN"])
        body = ", ".join(f"{k} {v}" for k, v in options.items())
        con.execute(f"CREATE OR REPLACE SECRET bigdata_project_s3 ({body})")
    else:
        print("Info: AWS_ACCESS_KEY_ID not set, DuckDB uses the Onyxia persistent secret (s3_onyxia_connection).")
    return con


# ---------------------------------------------------------------------------
# Spark
# ---------------------------------------------------------------------------

def java_major_version() -> int | None:
    """Major version of the java used by Spark ($JAVA_HOME, else PATH), None if not found."""
    java_home = os.environ.get("JAVA_HOME")
    java = str(Path(java_home) / "bin" / "java") if java_home else shutil.which("java")
    if not java:
        return None
    try:
        out = subprocess.run([java, "-version"], capture_output=True, text=True, timeout=20).stderr
    except (subprocess.SubprocessError, OSError):
        return None
    version = out.split('"')[1] if '"' in out else ""
    parts = version.split(".")
    if not parts[0].isdigit():
        return None
    return int(parts[1]) if parts[0] == "1" and len(parts) > 1 else int(parts[0])


def _import_pyspark() -> None:
    """Use the pyspark of the venv (local), otherwise the one of the image ($SPARK_HOME/python)."""
    try:
        import pyspark  # noqa: F401
        return
    except ImportError:
        pass
    spark_home = os.environ.get("SPARK_HOME")
    if spark_home and (Path(spark_home) / "python" / "pyspark").exists():
        sys.path.insert(0, str(Path(spark_home) / "python"))
        for py4j in sorted((Path(spark_home) / "python" / "lib").glob("py4j-*.zip")):
            sys.path.insert(0, str(py4j))
    import pyspark  # noqa: F401  (raises a clear ImportError if still missing)


def spark_session(cfg: Config, app_name: str):
    major = java_major_version()
    if major is None or major < 17:
        # Spark 4 needs Java 17+; with an older JVM the session start can hang instead of failing
        raise RuntimeError(f"Spark 4 requires Java 17 or later (found: {major or 'none'})")
    _import_pyspark()
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )
    if cfg.is_s3:
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", s3_endpoint_url())
            .config("spark.hadoop.fs.s3a.access.key", os.environ.get("AWS_ACCESS_KEY_ID", ""))
            .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("AWS_SECRET_ACCESS_KEY", ""))
            .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            )
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
        spark_home = os.environ.get("SPARK_HOME")
        jars = Path(spark_home) / "jars" if spark_home else None
        if jars and jars.exists() and not list(jars.glob("hadoop-aws-*.jar")):
            # hadoop-aws missing from the image: download the version matching hadoop-client
            client = sorted(jars.glob("hadoop-client-api-*.jar"))
            if client:
                version = client[0].stem.removeprefix("hadoop-client-api-")
                builder = builder.config("spark.jars.packages", f"org.apache.hadoop:hadoop-aws:{version}")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
