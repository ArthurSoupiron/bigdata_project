"""Fonctions partagees : session Spark configuree pour le S3 d'Onyxia et chemins."""
import os
from pyspark.sql import SparkSession

BUCKET = os.environ["BUCKET"]
PREFIX = os.environ.get("PREFIX", "bigdata_project")
# LOCAL_DATA permet de tester hors Onyxia (ex. LOCAL_DATA=/tmp/data) sans S3.
LOCAL = os.environ.get("LOCAL_DATA")
BASE = f"file://{LOCAL}" if LOCAL else f"s3a://{BUCKET}"

RAW = f"{BASE}/{PREFIX}/raw/openflights"
CLEAN = f"{BASE}/{PREFIX}/processed/clean"
RESULTS = f"{BASE}/{PREFIX}/processed/results"


def get_spark(app_name: str) -> SparkSession:
    """Sur le service Jupyter-PySpark d'Onyxia, les identifiants S3 (s3a) sont deja
    injectes dans la configuration Spark : getOrCreate() suffit."""
    builder = SparkSession.builder.appName(app_name).config("spark.sql.session.timeZone", "UTC")
    # Filet de securite si la config s3a n'est pas pre-remplie (ex. autre image) :
    # on reprend les variables d'environnement injectees par Onyxia.
    endpoint = os.environ.get("AWS_S3_ENDPOINT")
    if endpoint and not LOCAL:
        builder = (builder
            .config("spark.hadoop.fs.s3a.endpoint", f"https://{endpoint}")
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
            .config("spark.hadoop.fs.s3a.access.key", os.environ.get("AWS_ACCESS_KEY_ID", ""))
            .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("AWS_SECRET_ACCESS_KEY", ""))
            .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", "")))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
