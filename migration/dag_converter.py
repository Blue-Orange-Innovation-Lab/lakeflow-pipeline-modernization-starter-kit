# Databricks notebook source

# MAGIC %md
# MAGIC # Airflow DAG to Lakeflow Jobs Converter
# MAGIC
# MAGIC **Blue Orange Digital -- Lakeflow Pipeline Modernization Starter Kit**
# MAGIC
# MAGIC This notebook converts common Airflow DAG patterns into equivalent Databricks
# MAGIC Lakeflow Jobs YAML configurations. It handles:
# MAGIC
# MAGIC - **Linear chains** -- sequential task dependencies
# MAGIC - **Fan-out / fan-in** -- parallel branches that converge
# MAGIC - **Sensor-based triggers** -- converted to file-arrival or time-based triggers
# MAGIC - **Scheduled intervals** -- cron-to-Lakeflow schedule mapping
# MAGIC
# MAGIC ### Operator Mapping
# MAGIC | Airflow Operator | Lakeflow Jobs Task Type |
# MAGIC |---|---|
# MAGIC | `PythonOperator` | `notebook_task` |
# MAGIC | `BashOperator` | `shell_command_task` (via notebook) |
# MAGIC | `SparkSubmitOperator` | `spark_python_task` or `notebook_task` |
# MAGIC | `DatabricksSubmitRunOperator` | `notebook_task` / `spark_jar_task` |
# MAGIC | `PostgresOperator` / `MySqlOperator` | `sql_task` |
# MAGIC | `S3KeySensor` | File-arrival trigger |
# MAGIC | `ExternalTaskSensor` | Job dependency (`depends_on`) |
# MAGIC | `DummyOperator` | (elided -- structural only) |
# MAGIC
# MAGIC ### Usage
# MAGIC 1. Set the widget parameters below.
# MAGIC 2. Place your Airflow DAG files in the source path.
# MAGIC 3. Run all cells; YAML configs are written to the output path.

# COMMAND ----------

dbutils.widgets.text("airflow_dags_path", "/Volumes/main/migration/airflow_dags", "Path to Airflow DAG files")  # CUSTOMIZE
dbutils.widgets.text("output_path", "/Volumes/main/migration/lakeflow_jobs_yaml", "Path for generated YAML")  # CUSTOMIZE
dbutils.widgets.text("catalog", "main", "Unity Catalog name")  # CUSTOMIZE
dbutils.widgets.text("schema", "migration", "Schema name")  # CUSTOMIZE
dbutils.widgets.text("default_cluster_id", "", "Default cluster ID (leave blank for job clusters)")  # CUSTOMIZE

airflow_dags_path = dbutils.widgets.get("airflow_dags_path")
output_path = dbutils.widgets.get("output_path")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
default_cluster_id = dbutils.widgets.get("default_cluster_id")

print(f"DAG source path     : {airflow_dags_path}")
print(f"YAML output path    : {output_path}")
print(f"Target catalog      : {catalog}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 -- Cron Expression Converter
# MAGIC
# MAGIC Airflow uses standard 5-field cron (minute hour day month dow) plus presets.
# MAGIC Lakeflow Jobs uses Quartz cron (second minute hour day month dow year).
# MAGIC This section handles the translation.

# COMMAND ----------

import ast
import os
import re
import json
from dataclasses import dataclass, field
from typing import Optional

# ---------------------------------------------------------------------------
# Airflow schedule presets -> Quartz cron
# ---------------------------------------------------------------------------

AIRFLOW_PRESET_TO_QUARTZ: dict[str, str] = {
    "@once":       "",  # No recurring schedule; manual trigger only
    "@hourly":     "0 0 * * * ?",
    "@daily":      "0 0 0 * * ?",
    "@midnight":   "0 0 0 * * ?",
    "@weekly":     "0 0 0 ? * SUN",
    "@monthly":    "0 0 0 1 * ?",
    "@quarterly":  "0 0 0 1 1,4,7,10 ?",
    "@yearly":     "0 0 0 1 1 ?",
    "@annually":   "0 0 0 1 1 ?",
}

# Airflow timedelta shorthand -> Quartz approximation
TIMEDELTA_APPROX: dict[str, str] = {
    "timedelta(hours=1)":   "0 0 * * * ?",
    "timedelta(days=1)":    "0 0 0 * * ?",
    "timedelta(minutes=30)": "0 0,30 * * * ?",
    "timedelta(minutes=15)": "0 0,15,30,45 * * * ?",
}


def airflow_cron_to_quartz(schedule: Optional[str]) -> Optional[str]:
    """Convert a 5-field Airflow cron or preset to 6-field Quartz cron.

    Returns None for expressions that cannot be directly converted (e.g., @once,
    dataset triggers, or None schedules).
    """
    if schedule is None:
        return None

    schedule = schedule.strip()

    # Preset lookup
    if schedule in AIRFLOW_PRESET_TO_QUARTZ:
        result = AIRFLOW_PRESET_TO_QUARTZ[schedule]
        return result if result else None

    # Timedelta approximation
    for td_str, quartz in TIMEDELTA_APPROX.items():
        if td_str in schedule:
            return quartz

    # Standard 5-field cron -> 6-field Quartz
    parts = schedule.split()
    if len(parts) == 5:
        minute, hour, dom, month, dow = parts
        # Quartz requires '?' for one of day-of-month or day-of-week
        if dom != "*" and dow != "*":
            dow = "?"
        elif dow != "*":
            dom = "?"
        else:
            dow = "?"
        return f"0 {minute} {hour} {dom} {month} {dow}"

    return None  # Cannot auto-convert

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 -- Operator-to-Task Mapper
# MAGIC
# MAGIC Each Airflow operator maps to a Lakeflow Jobs task type with appropriate
# MAGIC configuration scaffolding.

# COMMAND ----------

@dataclass
class LakeflowTask:
    """A single task within a Lakeflow Jobs definition."""
    task_key: str
    task_type: str  # notebook_task, spark_python_task, sql_task, shell_command_task, etc.
    depends_on: list[str] = field(default_factory=list)
    description: str = ""
    config: dict = field(default_factory=dict)
    timeout_seconds: int = 3600


@dataclass
class LakeflowJobDefinition:
    """Complete Lakeflow Jobs definition ready for YAML serialization."""
    name: str
    tasks: list[LakeflowTask] = field(default_factory=list)
    schedule_cron: Optional[str] = None
    tags: dict[str, str] = field(default_factory=dict)
    max_concurrent_runs: int = 1
    timeout_seconds: int = 7200
    email_notifications: dict = field(default_factory=dict)
    source_dag_id: str = ""
    conversion_notes: list[str] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Operator -> Lakeflow task type mapping
# ---------------------------------------------------------------------------

OPERATOR_TASK_MAP: dict[str, dict] = {
    "PythonOperator": {
        "task_type": "notebook_task",
        "config": {
            "notebook_path": "/Workspace/Repos/migrated/{dag_id}/{task_id}",  # CUSTOMIZE
            "source": "WORKSPACE",
        },
        "note": "Wrap Python callable in a Databricks notebook.",
    },
    "BashOperator": {
        "task_type": "notebook_task",
        "config": {
            "notebook_path": "/Workspace/Repos/migrated/{dag_id}/{task_id}_shell",  # CUSTOMIZE
            "source": "WORKSPACE",
        },
        "note": "Wrap bash_command in a notebook cell using %sh magic or subprocess.",
    },
    "SparkSubmitOperator": {
        "task_type": "spark_python_task",
        "config": {
            "python_file": "dbfs:/migrated/{dag_id}/{task_id}.py",  # CUSTOMIZE
            "parameters": [],
        },
        "note": "Map application jar/py to spark_python_task or spark_jar_task.",
    },
    "DatabricksSubmitRunOperator": {
        "task_type": "notebook_task",
        "config": {
            "notebook_path": "/Workspace/Repos/migrated/{dag_id}/{task_id}",  # CUSTOMIZE
            "source": "WORKSPACE",
        },
        "note": "Already targets Databricks; extract notebook_path from existing config.",
    },
    "DatabricksRunNowOperator": {
        "task_type": "run_job_task",
        "config": {
            "job_id": 0,  # CUSTOMIZE: set to the target Lakeflow Job ID
        },
        "note": "Maps directly to a run_job_task referencing the migrated Lakeflow Job.",
    },
    "DatabricksNotebookOperator": {
        "task_type": "notebook_task",
        "config": {
            "notebook_path": "",  # extracted from operator args
            "source": "WORKSPACE",
        },
        "note": "Direct notebook reference; update path for new workspace layout.",
    },
    "PostgresOperator": {
        "task_type": "sql_task",
        "config": {
            "warehouse_id": "",  # CUSTOMIZE
            "query": {
                "query_text": "-- CUSTOMIZE: paste SQL from Airflow task here"
            },
        },
        "note": "Migrate SQL to Databricks SQL warehouse. Verify dialect compatibility.",
    },
    "MySqlOperator": {
        "task_type": "sql_task",
        "config": {
            "warehouse_id": "",  # CUSTOMIZE
            "query": {
                "query_text": "-- CUSTOMIZE: paste SQL from Airflow task here"
            },
        },
        "note": "Migrate SQL to Databricks SQL warehouse. Verify dialect compatibility.",
    },
    "SnowflakeOperator": {
        "task_type": "sql_task",
        "config": {
            "warehouse_id": "",  # CUSTOMIZE
            "query": {
                "query_text": "-- CUSTOMIZE: translate Snowflake SQL to Spark SQL"
            },
        },
        "note": "Requires SQL dialect translation from Snowflake to Spark SQL.",
    },
    "BigQueryInsertJobOperator": {
        "task_type": "sql_task",
        "config": {
            "warehouse_id": "",  # CUSTOMIZE
            "query": {
                "query_text": "-- CUSTOMIZE: translate BigQuery SQL to Spark SQL"
            },
        },
        "note": "Requires SQL dialect translation from BigQuery to Spark SQL.",
    },
    "S3KeySensor": {
        "task_type": "condition_task",
        "config": {
            "condition": "file_arrival",
            "path": "s3://bucket/key",  # CUSTOMIZE
        },
        "note": "Convert to file-arrival trigger or Lakeflow auto-loader source.",
    },
    "ExternalTaskSensor": {
        "task_type": "depends_on_task",
        "config": {
            "depends_on": [],  # Will be populated with referenced job/task
        },
        "note": "Map to Lakeflow Jobs task dependency or cross-job trigger.",
    },
    "FileSensor": {
        "task_type": "condition_task",
        "config": {
            "condition": "file_arrival",
            "path": "",  # CUSTOMIZE
        },
        "note": "Convert to file-arrival trigger on Volumes or cloud storage.",
    },
    "HttpSensor": {
        "task_type": "notebook_task",
        "config": {
            "notebook_path": "/Workspace/Repos/migrated/{dag_id}/{task_id}_http_check",
            "source": "WORKSPACE",
        },
        "note": "Wrap HTTP health check in a notebook with retry logic.",
    },
    "DummyOperator": {
        "task_type": "_skip",
        "config": {},
        "note": "Structural-only; elided from Lakeflow output. Dependencies re-wired.",
    },
    "EmptyOperator": {
        "task_type": "_skip",
        "config": {},
        "note": "Structural-only; elided from Lakeflow output. Dependencies re-wired.",
    },
    "BranchPythonOperator": {
        "task_type": "notebook_task",
        "config": {
            "notebook_path": "/Workspace/Repos/migrated/{dag_id}/{task_id}_branch",
            "source": "WORKSPACE",
        },
        "note": "Branching logic must be re-implemented using run_if conditions or conditional tasks.",
    },
    "ShortCircuitOperator": {
        "task_type": "notebook_task",
        "config": {
            "notebook_path": "/Workspace/Repos/migrated/{dag_id}/{task_id}_gate",
            "source": "WORKSPACE",
        },
        "note": "Gate logic via condition_task or notebook that raises dbutils.notebook.exit() on skip.",
    },
    "TriggerDagRunOperator": {
        "task_type": "run_job_task",
        "config": {
            "job_id": 0,  # CUSTOMIZE: set to the target Lakeflow Job ID
        },
        "note": "Cross-DAG trigger becomes a run_job_task referencing the downstream Lakeflow Job.",
    },
    "SFTPOperator": {
        "task_type": "notebook_task",
        "config": {
            "notebook_path": "/Workspace/Repos/migrated/{dag_id}/{task_id}_sftp",
            "source": "WORKSPACE",
        },
        "note": "SFTP transfers via notebook using paramiko or dbutils. Consider Auto Loader for ingestion.",
    },
    "S3ToRedshiftOperator": {
        "task_type": "notebook_task",
        "config": {
            "notebook_path": "/Workspace/Repos/migrated/{dag_id}/{task_id}_ingest",
            "source": "WORKSPACE",
        },
        "note": "Replace with Spark read from S3 and write to Delta table. Eliminate Redshift dependency.",
    },
}

# Fallback for unknown operators
DEFAULT_TASK_MAP = {
    "task_type": "notebook_task",
    "config": {
        "notebook_path": "/Workspace/Repos/migrated/{dag_id}/{task_id}_custom",  # CUSTOMIZE
        "source": "WORKSPACE",
    },
    "note": "Unknown operator -- requires manual conversion.",
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 -- DAG Structure Parser (AST-Based)
# MAGIC
# MAGIC Extracts tasks and their dependency graph from Airflow DAG files without
# MAGIC executing them.

# COMMAND ----------

@dataclass
class AirflowTask:
    """A parsed Airflow task with its operator and dependencies."""
    task_id: str
    operator_name: str
    downstream: list[str] = field(default_factory=list)
    upstream: list[str] = field(default_factory=list)
    kwargs: dict = field(default_factory=dict)


@dataclass
class ParsedDag:
    """A fully parsed Airflow DAG structure."""
    dag_id: str
    file_path: str
    schedule: Optional[str] = None
    tasks: dict[str, AirflowTask] = field(default_factory=dict)  # task_id -> AirflowTask
    default_args: dict = field(default_factory=dict)
    parse_notes: list[str] = field(default_factory=list)


class DagStructureParser:
    """Extract DAG structure (tasks, dependencies, schedule) from Python AST."""

    def __init__(self, file_path: str, source: str):
        self.file_path = file_path
        self.source = source
        self._var_to_task_id: dict[str, str] = {}  # Python variable -> task_id

    def parse(self) -> ParsedDag:
        dag = ParsedDag(dag_id="unknown", file_path=self.file_path)

        try:
            tree = ast.parse(self.source, filename=self.file_path)
        except SyntaxError as exc:
            dag.parse_notes.append(f"SyntaxError: {exc}")
            return dag

        self._extract_dag_meta(tree, dag)
        self._extract_tasks(tree, dag)
        self._extract_dependencies(tree, dag)
        return dag

    def _extract_dag_meta(self, tree: ast.Module, dag: ParsedDag) -> None:
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            name = self._call_name(node)
            if name not in ("DAG", "dag"):
                continue
            if node.args:
                if isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str):
                    dag.dag_id = node.args[0].value
            for kw in node.keywords:
                if kw.arg == "dag_id" and isinstance(kw.value, ast.Constant):
                    dag.dag_id = str(kw.value.value)
                if kw.arg in ("schedule_interval", "schedule") and isinstance(kw.value, ast.Constant):
                    dag.schedule = str(kw.value.value) if kw.value.value is not None else None
            break

    def _extract_tasks(self, tree: ast.Module, dag: ParsedDag) -> None:
        for node in ast.walk(tree):
            if not isinstance(node, ast.Assign):
                continue
            if not isinstance(node.value, ast.Call):
                continue
            op_name = self._call_name(node.value)
            if op_name is None:
                continue
            if not (
                op_name.endswith("Operator")
                or op_name.endswith("Sensor")
                or op_name in ("DummyOperator", "EmptyOperator")
            ):
                continue

            # Extract task_id from keyword args
            task_id = None
            task_kwargs = {}
            for kw in node.value.keywords:
                if kw.arg == "task_id" and isinstance(kw.value, ast.Constant):
                    task_id = str(kw.value.value)
                elif kw.arg and isinstance(kw.value, ast.Constant):
                    task_kwargs[kw.arg] = kw.value.value

            if task_id is None:
                task_id = f"task_{len(dag.tasks)}"

            # Map Python variable name to task_id for dependency resolution
            for target in node.targets:
                if isinstance(target, ast.Name):
                    self._var_to_task_id[target.id] = task_id

            dag.tasks[task_id] = AirflowTask(
                task_id=task_id,
                operator_name=op_name,
                kwargs=task_kwargs,
            )

    def _extract_dependencies(self, tree: ast.Module, dag: ParsedDag) -> None:
        """Parse >> and << operators as well as set_downstream/set_upstream calls."""
        for node in ast.walk(tree):
            # Handle: task_a >> task_b >> task_c  (BinOp with RShift)
            if isinstance(node, ast.Expr) and isinstance(node.value, ast.BinOp):
                chain = self._flatten_shift_chain(node.value)
                if chain:
                    for i in range(len(chain) - 1):
                        up = self._resolve_task_ref(chain[i])
                        down = self._resolve_task_ref(chain[i + 1])
                        if up and down:
                            # Handle lists (fan-out / fan-in)
                            up_list = up if isinstance(up, list) else [up]
                            down_list = down if isinstance(down, list) else [down]
                            for u in up_list:
                                for d in down_list:
                                    if u in dag.tasks and d in dag.tasks:
                                        dag.tasks[d].upstream.append(u)
                                        dag.tasks[u].downstream.append(d)

            # Handle: task_a.set_downstream(task_b)
            if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call):
                call = node.value
                if isinstance(call.func, ast.Attribute) and call.func.attr in ("set_downstream", "set_upstream"):
                    src_var = self._call_name_of_attr_base(call.func)
                    src_id = self._var_to_task_id.get(src_var) if src_var else None
                    if call.args and src_id:
                        tgt = self._resolve_task_ref(call.args[0])
                        tgt_list = tgt if isinstance(tgt, list) else ([tgt] if tgt else [])
                        for t in tgt_list:
                            if t in dag.tasks and src_id in dag.tasks:
                                if call.func.attr == "set_downstream":
                                    dag.tasks[t].upstream.append(src_id)
                                    dag.tasks[src_id].downstream.append(t)
                                else:
                                    dag.tasks[src_id].upstream.append(t)
                                    dag.tasks[t].downstream.append(src_id)

    def _flatten_shift_chain(self, node: ast.expr) -> list:
        """Recursively flatten a >> b >> c into [a, b, c]."""
        if isinstance(node, ast.BinOp) and isinstance(node.op, (ast.RShift, ast.LShift)):
            left = self._flatten_shift_chain(node.left)
            right = self._flatten_shift_chain(node.right)
            return left + right
        return [node]

    def _resolve_task_ref(self, node: ast.expr) -> Optional[str | list[str]]:
        """Resolve an AST node to a task_id or list of task_ids."""
        if isinstance(node, ast.Name):
            return self._var_to_task_id.get(node.id)
        if isinstance(node, ast.List):
            refs = []
            for elt in node.elts:
                r = self._resolve_task_ref(elt)
                if isinstance(r, str):
                    refs.append(r)
                elif isinstance(r, list):
                    refs.extend(r)
            return refs if refs else None
        return None

    def _call_name(self, node: ast.Call) -> Optional[str]:
        if isinstance(node.func, ast.Name):
            return node.func.id
        if isinstance(node.func, ast.Attribute):
            return node.func.attr
        return None

    def _call_name_of_attr_base(self, node: ast.Attribute) -> Optional[str]:
        if isinstance(node.value, ast.Name):
            return node.value.id
        return None

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 -- Lakeflow Jobs YAML Generator

# COMMAND ----------

import yaml


class LakeflowJobGenerator:
    """Converts a ParsedDag into a LakeflowJobDefinition and serializes to YAML."""

    def __init__(self, dag: ParsedDag, cluster_id: str = ""):
        self.dag = dag
        self.cluster_id = cluster_id

    def generate(self) -> LakeflowJobDefinition:
        job = LakeflowJobDefinition(
            name=f"lakeflow_{self.dag.dag_id}",
            source_dag_id=self.dag.dag_id,
            tags={"migrated_from": "airflow", "source_dag": self.dag.dag_id},
        )

        # Schedule
        quartz_cron = airflow_cron_to_quartz(self.dag.schedule)
        if quartz_cron:
            job.schedule_cron = quartz_cron
        elif self.dag.schedule:
            job.conversion_notes.append(
                f"Schedule '{self.dag.schedule}' could not be auto-converted. Set manually."
            )

        # Build a set of dummy/empty task IDs so we can skip them and re-wire deps
        skip_ids = set()
        for tid, task in self.dag.tasks.items():
            mapping = OPERATOR_TASK_MAP.get(task.operator_name, DEFAULT_TASK_MAP)
            if mapping["task_type"] == "_skip":
                skip_ids.add(tid)

        # Re-wire dependencies around skipped tasks
        resolved_upstream: dict[str, list[str]] = {}
        for tid, task in self.dag.tasks.items():
            if tid in skip_ids:
                continue
            resolved = []
            for u in task.upstream:
                if u in skip_ids:
                    # Inherit the skipped task's upstreams
                    resolved.extend(
                        up for up in self.dag.tasks[u].upstream if up not in skip_ids
                    )
                else:
                    resolved.append(u)
            resolved_upstream[tid] = list(dict.fromkeys(resolved))  # deduplicate, preserve order

        # Convert each non-skipped task
        for tid, task in self.dag.tasks.items():
            if tid in skip_ids:
                job.conversion_notes.append(
                    f"Skipped DummyOperator/EmptyOperator '{tid}'; dependencies re-wired."
                )
                continue

            mapping = OPERATOR_TASK_MAP.get(task.operator_name, DEFAULT_TASK_MAP)

            # Template the config paths
            config = {}
            for k, v in mapping["config"].items():
                if isinstance(v, str):
                    config[k] = v.format(dag_id=self.dag.dag_id, task_id=tid)
                else:
                    config[k] = v

            lf_task = LakeflowTask(
                task_key=tid,
                task_type=mapping["task_type"],
                depends_on=resolved_upstream.get(tid, []),
                description=f"Migrated from Airflow {task.operator_name} (task_id={tid})",
                config=config,
            )
            job.tasks.append(lf_task)

            if mapping.get("note"):
                job.conversion_notes.append(f"[{tid}] {mapping['note']}")

        return job

    def to_yaml(self, job: Optional[LakeflowJobDefinition] = None) -> str:
        """Serialize the job definition to Lakeflow Jobs YAML format."""
        if job is None:
            job = self.generate()

        # Build the YAML structure matching Databricks Jobs API / Bundles format
        tasks_yaml = []
        for task in job.tasks:
            task_dict = {
                "task_key": task.task_key,
                "description": task.description,
                "timeout_seconds": task.timeout_seconds,
            }

            # Task dependencies
            if task.depends_on:
                task_dict["depends_on"] = [{"task_key": d} for d in task.depends_on]

            # Task type configuration
            if task.task_type == "notebook_task":
                task_dict["notebook_task"] = {
                    "notebook_path": task.config.get("notebook_path", ""),
                    "source": task.config.get("source", "WORKSPACE"),
                }
            elif task.task_type == "spark_python_task":
                task_dict["spark_python_task"] = {
                    "python_file": task.config.get("python_file", ""),
                    "parameters": task.config.get("parameters", []),
                }
            elif task.task_type == "sql_task":
                task_dict["sql_task"] = {
                    "warehouse_id": task.config.get("warehouse_id", ""),
                    "query": task.config.get("query", {}),
                }
            elif task.task_type == "run_job_task":
                task_dict["run_job_task"] = {
                    "job_id": task.config.get("job_id", 0),
                }
            elif task.task_type in ("condition_task", "depends_on_task"):
                task_dict["notebook_task"] = {
                    "notebook_path": f"/Workspace/Repos/migrated/{job.source_dag_id}/{task.task_key}_condition",
                    "source": "WORKSPACE",
                }

            # Cluster assignment
            if self.cluster_id:
                task_dict["existing_cluster_id"] = self.cluster_id
            else:
                task_dict["job_cluster_key"] = "migration_cluster"  # CUSTOMIZE

            tasks_yaml.append(task_dict)

        # Top-level job structure
        job_yaml = {
            "name": job.name,
            "tags": job.tags,
            "max_concurrent_runs": job.max_concurrent_runs,
            "timeout_seconds": job.timeout_seconds,
            "tasks": tasks_yaml,
        }

        # Schedule
        if job.schedule_cron:
            job_yaml["schedule"] = {
                "quartz_cron_expression": job.schedule_cron,
                "timezone_id": "UTC",  # CUSTOMIZE
                "pause_status": "PAUSED",  # Start paused for validation
            }

        # Job cluster definition (when no existing cluster specified)
        if not self.cluster_id:
            job_yaml["job_clusters"] = [
                {
                    "job_cluster_key": "migration_cluster",
                    "new_cluster": {
                        "spark_version": "15.4.x-scala2.12",  # CUSTOMIZE
                        "node_type_id": "Standard_DS3_v2",  # CUSTOMIZE
                        "num_workers": 2,  # CUSTOMIZE
                        "spark_conf": {
                            "spark.databricks.delta.preview.enabled": "true"
                        },
                        "data_security_mode": "SINGLE_USER",  # CUSTOMIZE
                    },
                }
            ]

        # Header comment with conversion notes
        header_lines = [
            f"# Lakeflow Jobs configuration",
            f"# Migrated from Airflow DAG: {job.source_dag_id}",
            f"# Source file: {self.dag.file_path}",
            f"#",
        ]
        if job.conversion_notes:
            header_lines.append("# Conversion notes:")
            for note in job.conversion_notes:
                header_lines.append(f"#   - {note}")
            header_lines.append("#")

        header = "\n".join(header_lines) + "\n\n"
        yaml_body = yaml.dump(job_yaml, default_flow_style=False, sort_keys=False, width=120)
        return header + yaml_body

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 -- Conversion Examples (Before / After)
# MAGIC
# MAGIC Embedded examples so you can see the converter output before running on
# MAGIC your own DAGs.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Example A: Linear ETL Pipeline

# COMMAND ----------

example_a_source = '''
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "data-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    "daily_etl_pipeline",
    default_args=default_args,
    schedule_interval="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    extract = BashOperator(
        task_id="extract_data",
        bash_command="python /opt/scripts/extract.py",
    )

    transform = PythonOperator(
        task_id="transform_data",
        python_callable=lambda: None,  # placeholder
    )

    validate = PythonOperator(
        task_id="validate_output",
        python_callable=lambda: None,
    )

    load = PythonOperator(
        task_id="load_to_warehouse",
        python_callable=lambda: None,
    )

    extract >> transform >> validate >> load
'''

parser_a = DagStructureParser("example_a.py", example_a_source)
dag_a = parser_a.parse()
gen_a = LakeflowJobGenerator(dag_a)
print("=" * 80)
print("EXAMPLE A: Linear ETL Pipeline")
print("=" * 80)
print()
print("--- BEFORE (Airflow DAG) ---")
print(example_a_source.strip())
print()
print("--- AFTER (Lakeflow Jobs YAML) ---")
print(gen_a.to_yaml())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Example B: Fan-Out / Fan-In with Sensors

# COMMAND ----------

example_b_source = '''
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.postgres.operators.postgres import PostgresOperator
from datetime import datetime

with DAG(
    "fan_out_fan_in_pipeline",
    schedule_interval="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    wait_for_file = S3KeySensor(
        task_id="wait_for_source_file",
        bucket_name="data-lake",
        bucket_key="raw/events/{{ ds }}/*.parquet",
        aws_conn_id="aws_default",
    )

    branch_start = DummyOperator(task_id="branch_start")

    process_users = PythonOperator(
        task_id="process_users",
        python_callable=lambda: None,
    )

    process_events = PythonOperator(
        task_id="process_events",
        python_callable=lambda: None,
    )

    process_transactions = PythonOperator(
        task_id="process_transactions",
        python_callable=lambda: None,
    )

    merge_results = DummyOperator(task_id="merge_results")

    write_summary = PostgresOperator(
        task_id="write_summary",
        postgres_conn_id="warehouse",
        sql="INSERT INTO summary SELECT * FROM staging_summary;",
    )

    wait_for_file >> branch_start
    branch_start >> [process_users, process_events, process_transactions]
    [process_users, process_events, process_transactions] >> merge_results
    merge_results >> write_summary
'''

parser_b = DagStructureParser("example_b.py", example_b_source)
dag_b = parser_b.parse()
gen_b = LakeflowJobGenerator(dag_b)
print("=" * 80)
print("EXAMPLE B: Fan-Out / Fan-In with Sensors")
print("=" * 80)
print()
print("--- BEFORE (Airflow DAG) ---")
print(example_b_source.strip())
print()
print("--- AFTER (Lakeflow Jobs YAML) ---")
print(gen_b.to_yaml())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Example C: Complex DAG with External Triggers and SLA

# COMMAND ----------

example_c_source = '''
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from datetime import datetime, timedelta

def choose_branch(**context):
    return "fast_path" if context["params"].get("fast") else "full_path"

with DAG(
    "complex_orchestrator",
    schedule_interval="30 */4 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    sla_miss_callback=lambda *a: None,
    on_failure_callback=lambda ctx: None,
) as dag:

    wait_for_upstream = ExternalTaskSensor(
        task_id="wait_for_upstream_dag",
        external_dag_id="upstream_ingestion",
        external_task_id="final_task",
        timeout=7200,
    )

    branch = BranchPythonOperator(
        task_id="choose_processing_path",
        python_callable=choose_branch,
    )

    fast_path = DatabricksSubmitRunOperator(
        task_id="fast_path",
        json={"notebook_task": {"notebook_path": "/ETL/fast_process"}},
        retries=3,
        retry_delay=timedelta(minutes=10),
        retry_exponential_backoff=True,
    )

    full_path = PythonOperator(
        task_id="full_path",
        python_callable=lambda: None,
        retries=2,
        sla=timedelta(hours=1),
    )

    trigger_downstream = TriggerDagRunOperator(
        task_id="trigger_reporting",
        trigger_dag_id="reporting_pipeline",
    )

    wait_for_upstream >> branch
    branch >> fast_path >> trigger_downstream
    branch >> full_path >> trigger_downstream
'''

parser_c = DagStructureParser("example_c.py", example_c_source)
dag_c = parser_c.parse()
gen_c = LakeflowJobGenerator(dag_c)
print("=" * 80)
print("EXAMPLE C: Complex DAG with External Triggers and SLA")
print("=" * 80)
print()
print("--- BEFORE (Airflow DAG) ---")
print(example_c_source.strip())
print()
print("--- AFTER (Lakeflow Jobs YAML) ---")
print(gen_c.to_yaml())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 -- Batch Conversion of DAG Files

# COMMAND ----------

def discover_dag_files(base_path: str) -> list[str]:
    """Discover Python files under base_path using dbutils or os.walk."""
    dag_files = []
    try:
        entries = dbutils.fs.ls(base_path)
        for entry in entries:
            if entry.name.endswith(".py"):
                local_path = entry.path.replace("dbfs:", "/dbfs")
                dag_files.append(local_path)
            elif entry.isDir():
                dag_files.extend(discover_dag_files(entry.path))
    except Exception:
        for root, _dirs, files in os.walk(base_path):
            for fname in files:
                if fname.endswith(".py") and not fname.startswith("__"):
                    dag_files.append(os.path.join(root, fname))
    return dag_files


dag_files = discover_dag_files(airflow_dags_path)
print(f"Discovered {len(dag_files)} DAG file(s)")

# COMMAND ----------

conversion_results = []

for fpath in dag_files:
    try:
        with open(fpath, "r", encoding="utf-8") as fh:
            source = fh.read()
    except Exception as exc:
        conversion_results.append({
            "source_file": fpath,
            "dag_id": os.path.basename(fpath),
            "status": "ERROR",
            "error": str(exc),
            "output_file": "",
        })
        continue

    try:
        parser = DagStructureParser(fpath, source)
        dag = parser.parse()
        generator = LakeflowJobGenerator(dag, cluster_id=default_cluster_id)
        job_def = generator.generate()
        yaml_content = generator.to_yaml(job_def)

        # Write YAML output
        output_file = os.path.join(output_path, f"{job_def.name}.yaml")
        os.makedirs(output_path, exist_ok=True)
        with open(output_file, "w", encoding="utf-8") as out:
            out.write(yaml_content)

        conversion_results.append({
            "source_file": fpath,
            "dag_id": dag.dag_id,
            "status": "CONVERTED",
            "error": "",
            "output_file": output_file,
            "task_count": len(job_def.tasks),
            "notes": " | ".join(job_def.conversion_notes) if job_def.conversion_notes else "",
        })
        print(f"  Converted: {dag.dag_id} -> {output_file}")

    except Exception as exc:
        conversion_results.append({
            "source_file": fpath,
            "dag_id": os.path.basename(fpath),
            "status": "ERROR",
            "error": str(exc),
            "output_file": "",
        })
        print(f"  ERROR: {fpath}: {exc}")

print(f"\nConverted {sum(1 for r in conversion_results if r['status'] == 'CONVERTED')} / {len(conversion_results)} DAG(s)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 -- Conversion Summary Table

# COMMAND ----------

if conversion_results:
    df = spark.createDataFrame(conversion_results)
    display(df.orderBy("status", "dag_id"))

    # Persist to Delta for tracking
    summary_table = f"{catalog}.{schema}.dag_conversion_log"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
    df.write.mode("append").option("mergeSchema", "true").saveAsTable(summary_table)
    print(f"Conversion log appended to {summary_table}")
else:
    print("No DAG files found to convert. Check the airflow_dags_path widget.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 -- Next Steps
# MAGIC
# MAGIC After running this converter:
# MAGIC
# MAGIC 1. **Review generated YAML** in the output directory. Look for `# CUSTOMIZE` markers.
# MAGIC 2. **Create migrated notebooks** for each `notebook_task` referenced in the YAML.
# MAGIC 3. **Migrate secrets and connections** -- Airflow Connections become Databricks secrets
# MAGIC    or Unity Catalog connections.
# MAGIC 4. **Deploy via Databricks Asset Bundles** -- copy YAML into your bundle config and run
# MAGIC    `databricks bundle deploy`.
# MAGIC 5. **Validate** -- run the Lakeflow Job in a non-production workspace first.
# MAGIC 6. **Set up monitoring** -- configure email/Slack notifications and SLA alerts in the
# MAGIC    Lakeflow Jobs UI.
