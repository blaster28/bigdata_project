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

# Source dataset
DATASET = {
    "name": "Régularité mensuelle TGV par liaisons",
    "producer": "SNCF Voyageurs (données AQST)",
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

# Raw CSV header (labels) -> official field names of the SNCF API (snake_case, ASCII)
COLUMNS = {
    "Date": "date",
    "Service": "service",
    "Gare de départ": "gare_depart",
    "Gare d'arrivée": "gare_arrivee",
    "Durée moyenne du trajet": "duree_moyenne",
    "Nombre de circulations prévues": "nb_train_prevu",
    "Nombre de trains annulés": "nb_annulation",
    "Commentaire annulations": "commentaire_annulation",
    "Nombre de trains en retard au départ": "nb_train_depart_retard",
    "Retard moyen des trains en retard au départ": "retard_moyen_depart",
    "Retard moyen de tous les trains au départ": "retard_moyen_tous_trains_depart",
    "Commentaire retards au départ": "commentaire_retards_depart",
    "Nombre de trains en retard à l'arrivée": "nb_train_retard_arrivee",
    "Retard moyen des trains en retard à l'arrivée": "retard_moyen_arrivee",
    "Retard moyen de tous les trains à l'arrivée": "retard_moyen_tous_trains_arrivee",
    "Commentaire retards à l'arrivée": "commentaires_retard_arrivee",
    "Nombre trains en retard > 15min": "nb_train_retard_sup_15",
    "Retard moyen trains en retard > 15 (si liaison concurrencée par vol)": "retard_moyen_trains_retard_sup15",
    "Nombre trains en retard > 30min": "nb_train_retard_sup_30",
    "Nombre trains en retard > 60min": "nb_train_retard_sup_60",
    "Prct retard pour causes externes": "prct_cause_externe",
    "Prct retard pour cause infrastructure": "prct_cause_infra",
    "Prct retard pour cause gestion trafic": "prct_cause_gestion_trafic",
    "Prct retard pour cause matériel roulant": "prct_cause_materiel_roulant",
    "Prct retard pour cause gestion en gare et réutilisation de matériel": "prct_cause_gestion_gare",
    "Prct retard pour cause prise en compte voyageurs (affluence, gestions PSH, correspondances)":
        "prct_cause_prise_en_charge_voyageurs",
}
INT_COLUMNS = [
    "duree_moyenne", "nb_train_prevu", "nb_annulation", "nb_train_depart_retard", "nb_train_retard_arrivee",
    "nb_train_retard_sup_15", "nb_train_retard_sup_30", "nb_train_retard_sup_60",
]
CAUSE_COLUMNS = [
    "prct_cause_externe", "prct_cause_infra", "prct_cause_gestion_trafic",
    "prct_cause_materiel_roulant", "prct_cause_gestion_gare", "prct_cause_prise_en_charge_voyageurs",
]
DOUBLE_COLUMNS = [
    "retard_moyen_depart", "retard_moyen_tous_trains_depart", "retard_moyen_arrivee",
    "retard_moyen_tous_trains_arrivee", "retard_moyen_trains_retard_sup15", *CAUSE_COLUMNS,
]

# Outputs (relative to processed/)
SILVER_FILE = "silver/regularite_tgv_clean.parquet"
QUALITY_FILE = "quality/quality_checks.json"
GOLD_FILE = "gold/liaisons_retard15_2018_2025.parquet"
GOLD_CSV_FILE = "gold/liaisons_retard15_2018_2025.csv"
GOLD_YEARLY_FILE = "gold/top5_retard15_par_annee.csv"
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
    """Return (namespace, source) or ("indisponible", reason)."""
    value = os.environ.get("KUBERNETES_NAMESPACE")
    if value:
        return value, "variable KUBERNETES_NAMESPACE"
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
    return "indisponible", "exécution hors Kubernetes"


def parse_args(description: str, extra=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument(
        "--mode",
        type=str.upper,
        choices=["LOCAL", "ONYXIA"],
        default=os.environ.get("PIPELINE_MODE", "LOCAL").upper(),
        help="LOCAL: fichiers dans data/ ; ONYXIA: lecture/écriture sur S3 (défaut: $PIPELINE_MODE ou LOCAL)",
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
            sys.exit("ERREUR: mode ONYXIA sans bucket. Définir S3_BUCKET (ou KUBERNETES_NAMESPACE).")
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
        f"Date/heure    : {local:%Y-%m-%d %H:%M:%S %Z} (UTC {now_utc():%Y-%m-%d %H:%M:%S})",
        f"Namespace K8s : {namespace} ({source})",
        f"Hôte / pod    : {os.environ.get('HOSTNAME') or socket.gethostname()}",
        f"Mode          : {cfg.mode}" + (f" (bucket {cfg.bucket})" if cfg.is_s3 else " (fichiers locaux data/)"),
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
        sys.exit("ERREUR: endpoint S3 inconnu. Définir AWS_S3_ENDPOINT (fourni par Onyxia).")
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


def _sql_str(value: str) -> str:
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
            "KEY_ID": _sql_str(os.environ["AWS_ACCESS_KEY_ID"]),
            "SECRET": _sql_str(os.environ["AWS_SECRET_ACCESS_KEY"]),
            "ENDPOINT": _sql_str(endpoint.split("://", 1)[1]),
            "USE_SSL": "true" if endpoint.startswith("https") else "false",
            "URL_STYLE": "'path'",
            "REGION": _sql_str(s3_region()),
            # Scope longer than the one of the Onyxia persistent secret: this secret wins
            "SCOPE": _sql_str(f"s3://{cfg.bucket}"),
        }
        if os.environ.get("AWS_SESSION_TOKEN"):
            options["SESSION_TOKEN"] = _sql_str(os.environ["AWS_SESSION_TOKEN"])
        body = ", ".join(f"{k} {v}" for k, v in options.items())
        con.execute(f"CREATE OR REPLACE SECRET bigdata_project_s3 ({body})")
    else:
        print("Info: AWS_ACCESS_KEY_ID absent, DuckDB utilise le secret persistant d'Onyxia (s3_onyxia_connection).")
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
        raise RuntimeError(f"Java 17 ou plus requis par Spark 4 (trouvé : {major or 'aucun'})")
    _import_pyspark()
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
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
