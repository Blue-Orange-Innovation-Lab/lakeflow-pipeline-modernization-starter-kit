# Databricks notebook source

# MAGIC %md
# MAGIC # Airflow DAG Migration Assessment
# MAGIC
# MAGIC **Blue Orange Digital -- Lakeflow Pipeline Modernization Starter Kit**
# MAGIC
# MAGIC This notebook parses Airflow DAG Python files, scores their migration complexity
# MAGIC across six dimensions, and writes the results to a Delta table. The scored output
# MAGIC lets the migration team prioritize DAGs for conversion to Databricks Lakeflow
# MAGIC Declarative Pipelines and Lakeflow Jobs.
# MAGIC
# MAGIC ### Complexity Dimensions (each scored 1-5)
# MAGIC | Dimension | 1 (Low) | 5 (High) |
# MAGIC |---|---|---|
# MAGIC | Task Count | 1-3 tasks | 20+ tasks |
# MAGIC | Cross-System Dependencies | None | 3+ external systems |
# MAGIC | Custom Operators | All standard | Majority custom |
# MAGIC | Retry / SLA Complexity | Simple defaults | Per-task retries, SLA callbacks |
# MAGIC | External Triggers | Self-contained | TriggerDagRunOperator, sensors |
# MAGIC | Data-Aware Scheduling | Time-only | Dataset-aware / dynamic scheduling |
# MAGIC
# MAGIC ### Usage
# MAGIC 1. Upload or mount your Airflow DAG files to a volume or DBFS path.
# MAGIC 2. Set the widgets below and run all cells.
# MAGIC 3. Query the output Delta table for prioritized migration order.

# COMMAND ----------

dbutils.widgets.text("airflow_dags_path", "/Volumes/main/migration/airflow_dags", "Path to Airflow DAG files")  # CUSTOMIZE
dbutils.widgets.text("catalog", "main", "Unity Catalog name")  # CUSTOMIZE
dbutils.widgets.text("schema", "migration", "Schema name")  # CUSTOMIZE

airflow_dags_path = dbutils.widgets.get("airflow_dags_path")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

output_table = f"{catalog}.{schema}.dag_assessment_scores"

print(f"DAG source path : {airflow_dags_path}")
print(f"Output table    : {output_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 -- Operator and Pattern Registry
# MAGIC
# MAGIC Maps every Airflow operator / sensor / hook we recognise to a category so the
# MAGIC scoring functions can reason about *what kind* of work the DAG does.

# COMMAND ----------

import ast
import os
import re
import textwrap
from dataclasses import dataclass, field, asdict
from datetime import datetime
from typing import Optional

# ---------------------------------------------------------------------------
# Operator classification registry
# ---------------------------------------------------------------------------

STANDARD_OPERATORS = {
    "BashOperator",
    "PythonOperator",
    "PythonVirtualenvOperator",
    "BranchPythonOperator",
    "ShortCircuitOperator",
    "DummyOperator",
    "EmptyOperator",
    "TriggerDagRunOperator",
    "BranchDayOfWeekOperator",
    "LatestOnlyOperator",
}

SPARK_OPERATORS = {
    "SparkSubmitOperator",
    "SparkSqlOperator",
    "DatabricksSubmitRunOperator",
    "DatabricksRunNowOperator",
    "DatabricksNotebookOperator",
}

DATABASE_OPERATORS = {
    "PostgresOperator",
    "MySqlOperator",
    "MsSqlOperator",
    "OracleOperator",
    "SqliteOperator",
    "JdbcOperator",
    "SnowflakeOperator",
    "BigQueryInsertJobOperator",
    "BigQueryExecuteQueryOperator",
    "RedshiftSQLOperator",
    "RedshiftDataOperator",
}

CLOUD_OPERATORS = {
    "S3CopyObjectOperator",
    "S3CreateBucketOperator",
    "S3DeleteObjectsOperator",
    "S3ToRedshiftOperator",
    "GCSToS3Operator",
    "GCSToBigQueryOperator",
    "AzureDataFactoryRunPipelineOperator",
    "AzureBlobStorageToGCSOperator",
    "WasbBlobSensor",
    "AdlsGen2Sensor",
}

SENSORS = {
    "ExternalTaskSensor",
    "S3KeySensor",
    "HttpSensor",
    "SqlSensor",
    "FileSensor",
    "TimeDeltaSensor",
    "TimeSensor",
    "DateTimeSensor",
    "HdfsSensor",
    "WasbBlobSensor",
    "AdlsGen2Sensor",
    "GCSObjectExistenceSensor",
    "BigQueryTableExistenceSensor",
    "RedshiftClusterSensor",
    "DatasetTriggeredSensor",
}

TRANSFER_OPERATORS = {
    "S3ToGCSOperator",
    "GCSToS3Operator",
    "SFTPOperator",
    "SFTPToGCSOperator",
    "GCSToSFTPOperator",
    "FTPToGCSOperator",
    "LocalFilesystemToGCSOperator",
    "GenericTransfer",
    "S3ToRedshiftOperator",
    "RedshiftToS3Operator",
}

ALL_KNOWN_OPERATORS = (
    STANDARD_OPERATORS
    | SPARK_OPERATORS
    | DATABASE_OPERATORS
    | CLOUD_OPERATORS
    | SENSORS
    | TRANSFER_OPERATORS
)

# Patterns that signal cross-system integration
CROSS_SYSTEM_IMPORT_PATTERNS = [
    re.compile(r"from airflow\.providers\.amazon"),
    re.compile(r"from airflow\.providers\.google"),
    re.compile(r"from airflow\.providers\.microsoft"),
    re.compile(r"from airflow\.providers\.snowflake"),
    re.compile(r"from airflow\.providers\.jdbc"),
    re.compile(r"from airflow\.providers\.ssh"),
    re.compile(r"from airflow\.providers\.sftp"),
    re.compile(r"from airflow\.providers\.slack"),
    re.compile(r"from airflow\.providers\.pagerduty"),
    re.compile(r"from airflow\.providers\.http"),
    re.compile(r"from airflow\.providers\.postgres"),
    re.compile(r"from airflow\.providers\.mysql"),
    re.compile(r"from airflow\.providers\.oracle"),
    re.compile(r"from airflow\.providers\.databricks"),
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 -- AST-Based DAG Parser
# MAGIC
# MAGIC We parse each DAG file into an AST and extract structural metadata without
# MAGIC executing the file (safe for untrusted DAG code).

# COMMAND ----------

@dataclass
class DagMetadata:
    """Structured metadata extracted from a single Airflow DAG file."""

    file_path: str
    dag_id: Optional[str] = None
    parse_error: Optional[str] = None

    # Raw counts
    task_count: int = 0
    operator_names: list = field(default_factory=list)
    custom_operator_names: list = field(default_factory=list)
    sensor_names: list = field(default_factory=list)
    provider_imports: list = field(default_factory=list)

    # Boolean flags
    has_sla_callback: bool = False
    has_on_failure_callback: bool = False
    has_per_task_retries: bool = False
    has_retry_exponential_backoff: bool = False
    has_trigger_dag_run: bool = False
    has_external_task_sensor: bool = False
    has_dataset_scheduling: bool = False
    has_dynamic_task_mapping: bool = False
    has_task_group: bool = False
    has_branching: bool = False
    has_xcom_usage: bool = False
    has_variable_usage: bool = False
    has_connection_usage: bool = False

    # Schedule info
    schedule_interval: Optional[str] = None
    catchup: Optional[bool] = None


def _extract_string_value(node: ast.expr) -> Optional[str]:
    """Return the string value of a Constant/Str AST node, or None."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def _walk_call_keywords(call_node: ast.Call) -> dict:
    """Return a dict of keyword argument names to their AST value nodes."""
    return {kw.arg: kw.value for kw in call_node.keywords if kw.arg is not None}


class DagFileParser:
    """Parses a single Airflow DAG Python file via AST inspection."""

    def __init__(self, file_path: str, source: str):
        self.file_path = file_path
        self.source = source
        self.meta = DagMetadata(file_path=file_path)
        self._imported_names: dict[str, str] = {}  # alias -> fully-qualified name

    def parse(self) -> DagMetadata:
        try:
            tree = ast.parse(self.source, filename=self.file_path)
        except SyntaxError as exc:
            self.meta.parse_error = f"SyntaxError: {exc}"
            return self.meta

        self._collect_imports(tree)
        self._collect_dag_definition(tree)
        self._collect_tasks(tree)
        self._collect_behavioral_flags(tree)
        return self.meta

    # ------------------------------------------------------------------
    # Import collection
    # ------------------------------------------------------------------

    def _collect_imports(self, tree: ast.Module) -> None:
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                for alias in node.names:
                    fq = f"{node.module}.{alias.name}"
                    local_name = alias.asname if alias.asname else alias.name
                    self._imported_names[local_name] = fq

                # Check cross-system provider imports
                module_str = f"from {node.module}"
                for pat in CROSS_SYSTEM_IMPORT_PATTERNS:
                    if pat.search(module_str):
                        self.meta.provider_imports.append(node.module)
                        break

            elif isinstance(node, ast.Import):
                for alias in node.names:
                    local_name = alias.asname if alias.asname else alias.name
                    self._imported_names[local_name] = alias.name

    # ------------------------------------------------------------------
    # DAG-level metadata (dag_id, schedule, catchup)
    # ------------------------------------------------------------------

    def _collect_dag_definition(self, tree: ast.Module) -> None:
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func_name = self._resolve_call_name(node)
            if func_name not in ("DAG", "dag"):
                continue

            # dag_id is the first positional arg or the 'dag_id' keyword
            if node.args:
                self.meta.dag_id = _extract_string_value(node.args[0])
            kws = _walk_call_keywords(node)
            if "dag_id" in kws and self.meta.dag_id is None:
                self.meta.dag_id = _extract_string_value(kws["dag_id"])
            if "schedule_interval" in kws:
                self.meta.schedule_interval = _extract_string_value(kws["schedule_interval"])
            if "schedule" in kws:
                val = _extract_string_value(kws["schedule"])
                if val:
                    self.meta.schedule_interval = val
                # Dataset-based scheduling uses a list or Dataset() call
                if isinstance(kws["schedule"], (ast.List, ast.Tuple, ast.Call)):
                    call_src = ast.dump(kws["schedule"])
                    if "Dataset" in call_src:
                        self.meta.has_dataset_scheduling = True
            if "catchup" in kws:
                if isinstance(kws["catchup"], ast.Constant):
                    self.meta.catchup = bool(kws["catchup"].value)
            if "sla_miss_callback" in kws:
                self.meta.has_sla_callback = True
            if "on_failure_callback" in kws:
                self.meta.has_on_failure_callback = True
            break  # first DAG definition is enough

    # ------------------------------------------------------------------
    # Task collection
    # ------------------------------------------------------------------

    def _collect_tasks(self, tree: ast.Module) -> None:
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            name = self._resolve_call_name(node)
            if name is None:
                continue

            # Detect .expand() for dynamic task mapping
            if isinstance(node.func, ast.Attribute) and node.func.attr == "expand":
                self.meta.has_dynamic_task_mapping = True

            # TaskGroup usage
            if name == "TaskGroup":
                self.meta.has_task_group = True
                continue

            # Classify the operator
            fq = self._imported_names.get(name, name)
            is_operator = (
                name.endswith("Operator")
                or name.endswith("Sensor")
                or name in ALL_KNOWN_OPERATORS
                or "operator" in fq.lower()
                or "sensor" in fq.lower()
            )
            if not is_operator:
                continue

            self.meta.task_count += 1
            self.meta.operator_names.append(name)

            if name in SENSORS:
                self.meta.sensor_names.append(name)
            if name == "ExternalTaskSensor":
                self.meta.has_external_task_sensor = True
            if name == "TriggerDagRunOperator":
                self.meta.has_trigger_dag_run = True
            if name in ("BranchPythonOperator", "BranchDayOfWeekOperator", "ShortCircuitOperator"):
                self.meta.has_branching = True

            # Per-task retry configuration
            kws = _walk_call_keywords(node)
            if "retries" in kws or "retry_delay" in kws:
                self.meta.has_per_task_retries = True
            if "retry_exponential_backoff" in kws:
                self.meta.has_retry_exponential_backoff = True
            if "sla" in kws:
                self.meta.has_sla_callback = True

            # Custom operator detection
            if name not in ALL_KNOWN_OPERATORS:
                self.meta.custom_operator_names.append(name)

    # ------------------------------------------------------------------
    # Behavioural flags from source text (fast regex fallback)
    # ------------------------------------------------------------------

    def _collect_behavioral_flags(self, tree: ast.Module) -> None:
        src = self.source
        if "xcom_push" in src or "xcom_pull" in src or "ti.xcom" in src:
            self.meta.has_xcom_usage = True
        if "Variable.get" in src or "Variable.set" in src:
            self.meta.has_variable_usage = True
        if "BaseHook.get_connection" in src or "Connection(" in src:
            self.meta.has_connection_usage = True

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _resolve_call_name(self, node: ast.Call) -> Optional[str]:
        if isinstance(node.func, ast.Name):
            return node.func.id
        if isinstance(node.func, ast.Attribute):
            return node.func.attr
        return None

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 -- Complexity Scoring Engine
# MAGIC
# MAGIC Each dimension is scored 1-5 based on thresholds calibrated from real-world
# MAGIC migration engagements. The total (6-30) determines migration priority.

# COMMAND ----------

@dataclass
class DagScore:
    dag_id: str
    file_path: str
    task_count_raw: int
    score_task_count: int
    score_cross_system: int
    score_custom_operators: int
    score_retry_sla: int
    score_external_triggers: int
    score_data_aware_scheduling: int
    total_score: int
    priority: str  # "LOW", "MEDIUM", "HIGH", "CRITICAL"
    operator_summary: str
    custom_operators: str
    sensors: str
    notes: str
    assessed_at: str


def _clamp(value: int, lo: int = 1, hi: int = 5) -> int:
    return max(lo, min(hi, value))


def score_task_count(meta: DagMetadata) -> int:
    """More tasks = higher migration effort."""
    n = meta.task_count
    if n <= 3:
        return 1
    if n <= 6:
        return 2
    if n <= 12:
        return 3
    if n <= 20:
        return 4
    return 5


def score_cross_system(meta: DagMetadata) -> int:
    """Count distinct external provider families referenced."""
    families = set()
    for imp in meta.provider_imports:
        # Extract the provider family: airflow.providers.<family>
        parts = imp.split(".")
        if len(parts) >= 3:
            families.add(parts[2])

    # Also count database and cloud operators as cross-system signals
    for op in meta.operator_names:
        if op in DATABASE_OPERATORS:
            families.add("database")
        if op in CLOUD_OPERATORS:
            families.add("cloud")
        if op in TRANSFER_OPERATORS:
            families.add("transfer")

    n = len(families)
    if n == 0:
        return 1
    if n == 1:
        return 2
    if n == 2:
        return 3
    if n == 3:
        return 4
    return 5


def score_custom_operators(meta: DagMetadata) -> int:
    """Custom operators require manual rewrite -- high effort."""
    total = max(meta.task_count, 1)
    n_custom = len(meta.custom_operator_names)
    ratio = n_custom / total
    if n_custom == 0:
        return 1
    if ratio < 0.2:
        return 2
    if ratio < 0.4:
        return 3
    if ratio < 0.7:
        return 4
    return 5


def score_retry_sla(meta: DagMetadata) -> int:
    """Retry logic and SLA callbacks need careful mapping."""
    points = 0
    if meta.has_per_task_retries:
        points += 1
    if meta.has_retry_exponential_backoff:
        points += 1
    if meta.has_sla_callback:
        points += 2
    if meta.has_on_failure_callback:
        points += 1
    return _clamp(points + 1)


def score_external_triggers(meta: DagMetadata) -> int:
    """External sensors and cross-DAG triggers add migration complexity."""
    points = 0
    if meta.has_external_task_sensor:
        points += 2
    if meta.has_trigger_dag_run:
        points += 2
    points += len(meta.sensor_names)
    if points == 0:
        return 1
    if points <= 2:
        return 2
    if points <= 4:
        return 3
    if points <= 6:
        return 4
    return 5


def score_data_aware_scheduling(meta: DagMetadata) -> int:
    """Dataset-aware, dynamic mapping, and XCom-heavy DAGs are harder."""
    points = 0
    if meta.has_dataset_scheduling:
        points += 3
    if meta.has_dynamic_task_mapping:
        points += 2
    if meta.has_xcom_usage:
        points += 1
    if meta.has_branching:
        points += 1
    if meta.has_task_group:
        points += 1
    if points == 0:
        return 1
    if points <= 2:
        return 2
    if points <= 4:
        return 3
    if points <= 6:
        return 4
    return 5


def classify_priority(total: int) -> str:
    if total <= 10:
        return "LOW"
    if total <= 16:
        return "MEDIUM"
    if total <= 22:
        return "HIGH"
    return "CRITICAL"


def build_notes(meta: DagMetadata) -> str:
    notes = []
    if meta.parse_error:
        notes.append(f"PARSE ERROR: {meta.parse_error}")
    if meta.has_dataset_scheduling:
        notes.append("Uses Airflow 2.4+ Dataset scheduling -- requires Lakeflow event-based trigger design.")
    if meta.has_dynamic_task_mapping:
        notes.append("Uses dynamic task mapping (.expand()) -- convert to parameterised Lakeflow Jobs tasks.")
    if meta.has_variable_usage:
        notes.append("Uses Airflow Variables -- migrate to Databricks secrets or job parameters.")
    if meta.has_connection_usage:
        notes.append("Uses Airflow Connections -- migrate to Unity Catalog connections or Databricks secrets.")
    if meta.has_xcom_usage:
        notes.append("Uses XCom for inter-task data -- replace with Delta tables or job task values.")
    if meta.custom_operator_names:
        notes.append(f"Custom operators need manual rewrite: {', '.join(set(meta.custom_operator_names))}")
    if meta.has_retry_exponential_backoff:
        notes.append("Uses exponential backoff retries -- configure equivalent in Lakeflow Jobs retry policy.")
    return " | ".join(notes) if notes else "Straightforward migration candidate."


def score_dag(meta: DagMetadata) -> DagScore:
    s1 = score_task_count(meta)
    s2 = score_cross_system(meta)
    s3 = score_custom_operators(meta)
    s4 = score_retry_sla(meta)
    s5 = score_external_triggers(meta)
    s6 = score_data_aware_scheduling(meta)
    total = s1 + s2 + s3 + s4 + s5 + s6

    return DagScore(
        dag_id=meta.dag_id or os.path.basename(meta.file_path),
        file_path=meta.file_path,
        task_count_raw=meta.task_count,
        score_task_count=s1,
        score_cross_system=s2,
        score_custom_operators=s3,
        score_retry_sla=s4,
        score_external_triggers=s5,
        score_data_aware_scheduling=s6,
        total_score=total,
        priority=classify_priority(total),
        operator_summary=", ".join(sorted(set(meta.operator_names))) or "none",
        custom_operators=", ".join(sorted(set(meta.custom_operator_names))) or "none",
        sensors=", ".join(sorted(set(meta.sensor_names))) or "none",
        notes=build_notes(meta),
        assessed_at=datetime.utcnow().isoformat(),
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 -- Scan DAG Files and Score

# COMMAND ----------

def discover_dag_files(base_path: str) -> list[str]:
    """Discover Python files under base_path using dbutils or os.walk."""
    dag_files = []
    try:
        # Try dbutils for Volumes / DBFS
        entries = dbutils.fs.ls(base_path)
        for entry in entries:
            if entry.name.endswith(".py"):
                # Convert dbfs:/ path to local /dbfs/ mount if needed
                local_path = entry.path.replace("dbfs:", "/dbfs")
                dag_files.append(local_path)
            elif entry.isDir():
                dag_files.extend(discover_dag_files(entry.path))
    except Exception:
        # Fallback: local filesystem walk (works for repos / Volumes mounted locally)
        for root, _dirs, files in os.walk(base_path):
            for fname in files:
                if fname.endswith(".py") and not fname.startswith("__"):
                    dag_files.append(os.path.join(root, fname))
    return dag_files


dag_files = discover_dag_files(airflow_dags_path)
print(f"Discovered {len(dag_files)} DAG file(s) under {airflow_dags_path}")

# COMMAND ----------

scores: list[dict] = []

for fpath in dag_files:
    try:
        with open(fpath, "r", encoding="utf-8") as fh:
            source = fh.read()
    except Exception as exc:
        scores.append(
            asdict(
                DagScore(
                    dag_id=os.path.basename(fpath),
                    file_path=fpath,
                    task_count_raw=0,
                    score_task_count=1,
                    score_cross_system=1,
                    score_custom_operators=1,
                    score_retry_sla=1,
                    score_external_triggers=1,
                    score_data_aware_scheduling=1,
                    total_score=6,
                    priority="LOW",
                    operator_summary="UNREADABLE",
                    custom_operators="",
                    sensors="",
                    notes=f"Could not read file: {exc}",
                    assessed_at=datetime.utcnow().isoformat(),
                )
            )
        )
        continue

    parser = DagFileParser(fpath, source)
    meta = parser.parse()
    dag_score = score_dag(meta)
    scores.append(asdict(dag_score))

print(f"Scored {len(scores)} DAG(s)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 -- Write Results to Delta

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType
)

assessment_schema = StructType([
    StructField("dag_id", StringType(), False),
    StructField("file_path", StringType(), False),
    StructField("task_count_raw", IntegerType(), False),
    StructField("score_task_count", IntegerType(), False),
    StructField("score_cross_system", IntegerType(), False),
    StructField("score_custom_operators", IntegerType(), False),
    StructField("score_retry_sla", IntegerType(), False),
    StructField("score_external_triggers", IntegerType(), False),
    StructField("score_data_aware_scheduling", IntegerType(), False),
    StructField("total_score", IntegerType(), False),
    StructField("priority", StringType(), False),
    StructField("operator_summary", StringType(), True),
    StructField("custom_operators", StringType(), True),
    StructField("sensors", StringType(), True),
    StructField("notes", StringType(), True),
    StructField("assessed_at", StringType(), False),
])

if scores:
    df = spark.createDataFrame(scores, schema=assessment_schema)
    df = df.orderBy(F.col("total_score").desc())

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(output_table)

    print(f"Wrote {df.count()} rows to {output_table}")
    display(df)
else:
    print("No DAG files found. Verify the airflow_dags_path widget value.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 -- Summary View

# COMMAND ----------

if scores:
    summary_df = spark.sql(f"""
        SELECT
            priority,
            COUNT(*)                       AS dag_count,
            ROUND(AVG(total_score), 1)     AS avg_score,
            MIN(total_score)               AS min_score,
            MAX(total_score)               AS max_score,
            SUM(task_count_raw)            AS total_tasks
        FROM {output_table}
        GROUP BY priority
        ORDER BY
            CASE priority
                WHEN 'CRITICAL' THEN 1
                WHEN 'HIGH'     THEN 2
                WHEN 'MEDIUM'   THEN 3
                WHEN 'LOW'      THEN 4
            END
    """)
    display(summary_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 -- Recommended Migration Order
# MAGIC
# MAGIC Start with LOW-complexity DAGs to build confidence, then tackle MEDIUM and HIGH.
# MAGIC CRITICAL DAGs may need architectural redesign before migration.

# COMMAND ----------

if scores:
    display(
        spark.sql(f"""
            SELECT
                dag_id,
                priority,
                total_score,
                task_count_raw,
                operator_summary,
                notes
            FROM {output_table}
            ORDER BY
                CASE priority
                    WHEN 'LOW'      THEN 1
                    WHEN 'MEDIUM'   THEN 2
                    WHEN 'HIGH'     THEN 3
                    WHEN 'CRITICAL' THEN 4
                END,
                total_score ASC
        """)
    )
