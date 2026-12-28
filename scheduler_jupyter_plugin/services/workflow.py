# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import asyncio
import json
import logging
import os
import re
import shlex
import subprocess
import sys
import tempfile
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
import yaml
from google.cloud.jupyter_config.config import async_run_gcloud_subcommand

from scheduler_jupyter_plugin import credentials, urls
from scheduler_jupyter_plugin.commons.constants import (
    COMPOSER_SERVICE_NAME,
    CONTENT_TYPE,
    HTTP_STATUS_BAD_REQUEST,
    HTTP_STATUS_INTERNAL_SERVER_ERROR,
    HTTP_STATUS_NOT_FOUND,
    HTTP_STATUS_OK,
    WORKFLOW_ORCHESTRATION_REQUIRED_APIS,
)

PIPELINE_YAML_TEMPLATE = """pipelineId: {pipeline_id}
description: TODO - describe your pipeline
runner: 'airflow'
owner: 'data-eng-team'
modelVersion: '1.0'
defaults:
  projectId: {{{{ project }}}}
  location: {{{{ region }}}}
  executionConfig:
    retries: 1

triggers:
  - schedule:
      interval: '0 2 * * *'  # 2 AM daily
      startTime: '2025-11-01T00:00:00'
      endTime: '2026-12-01T00:00:00'
      catchup: false
      timezone: 'UTC'

# Add your jobs here
actions: []
"""

SAFE_IDENTIFIER_PATTERN = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_.-]*$")
SAFE_NAME_PATTERN = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_-]*$")
SAFE_PROJECT_PATTERN = re.compile(r"^[a-zA-Z0-9:.-]+$")
SAFE_REGION_PATTERN = re.compile(r"^[a-z0-9-]+$")
SAFE_COMPOSER_PATTERN = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_-]*$")
SAFE_SERVICE_ACCOUNT_PATTERN = re.compile(r"^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9.-]+$")
BUCKET_NAME_PATTERN = re.compile(r"^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$")
ALLOWED_PIPELINE_ACTIONS = ("trigger", "pause", "unpause")
MAX_PIPELINE_FILE_BYTES = 2 * 1024 * 1024
JINJA_VALUE_PATTERN = re.compile(
    r"^(\s*(?:[^:#\n]+:|-\s))\s*(\{\{[^{}]+\}\})(\s*(?:#.*)?)$", re.MULTILINE
)
_PIPELINE_KNOWN_KEYS = {
    "pipelineId", "description", "runner", "owner",
    "modelVersion", "defaults", "triggers", "actions",
}
_ACTION_KEY_TO_TASK_TYPE = {
    "bigquery": "bigquery_sql", "bigQuery": "bigquery_sql",
    "bigquerySql": "bigquery_sql", "sql": "bigquery_sql",
    "sparkSql": "spark_sql", "spark_sql": "spark_sql",
    "notebook": "notebook_spark", "sparkNotebook": "notebook_spark",
    "pyspark": "pyspark", "pySpark": "pyspark",
    "python": "python_airflow", "pythonScript": "python_airflow",
    "dbt": "dbt", "dataform": "dataform",
    "dts": "bigquery_dts", "bigqueryDataTransfer": "bigquery_dts",
    "dataTransfer": "bigquery_dts",
}


def _err(status_code: int, message: str) -> Dict[str, Any]:
    return {"success": False, "status_code": status_code, "error": message}


def _safe_load_pipeline_yaml(raw_text: str) -> Any:
    """Quotes unquoted Jinja placeholders like {{ project }} before yaml.safe_load."""
    sanitized = JINJA_VALUE_PATTERN.sub(r'\1 "\2"\3', raw_text)
    return yaml.safe_load(sanitized)


def _infer_task_type(action_key: str, body: Dict[str, Any]) -> str:
    """Maps a pipeline YAML action wrapper key and body to a canonical taskType."""
    if action_key in _ACTION_KEY_TO_TASK_TYPE:
        return _ACTION_KEY_TO_TASK_TYPE[action_key]
    if action_key == "pipeline":
        if "dataform" in body:
            return "dataform"
        if "dbt" in body:
            return "dbt"
    return "custom"


def _atomic_write_text(file_path: str, content: str, prefix: str) -> None:
    """Atomically writes UTF-8 text to file_path via temp file + os.replace."""
    tmp_path: Optional[str] = None
    try:
        fd, tmp_path = tempfile.mkstemp(
            prefix=prefix, suffix=".yaml.tmp", dir=os.path.dirname(file_path)
        )
        with os.fdopen(fd, "w", encoding="utf-8") as tmp_file:
            tmp_file.write(content)
        os.replace(tmp_path, file_path)
        tmp_path = None
    finally:
        if tmp_path and os.path.exists(tmp_path):
            try:
                os.unlink(tmp_path)
            except OSError:
                pass


def _extract_subprocess_error(err: subprocess.CalledProcessError) -> str:
    """Extracts a concise, user-friendly error message from CalledProcessError."""
    for attr in ("stderr", "output"):
        raw = getattr(err, attr, None)
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", errors="replace")
        if isinstance(raw, str) and raw.strip():
            return raw.strip()
    return str(err)


class Client:
    """Client for managing GCP Workflow Orchestration configurations and validations."""

    def __init__(
        self,
        creds: Dict[str, Any],
        log: logging.Logger,
        client_session: Optional[aiohttp.ClientSession] = None,
    ):
        self.log = log

        required_keys = ["access_token", "project_id", "region_id"]
        if not all(k in creds for k in required_keys):
            self.log.exception("Missing required basic credentials")
            raise ValueError("Missing required basic credentials")

        self._access_token: str = creds["access_token"]
        self.project_id: str = creds["project_id"]
        self.region_id: str = creds.get("region") or creds["region_id"]
        self.client_session: Optional[aiohttp.ClientSession] = client_session

        self.artifacts_bucket: str = creds.get("artifacts_bucket", "")
        self.environment_id: str = creds.get("environment_id", "")
        self.gcp_project_id: str = creds.get("gcp_project_id") or self.project_id
        self.path: str = creds.get("path", "").strip()

        self.composer_environment: str = (
            creds.get("composer_environment")
            or creds.get("scheduler_service", "")
        )
        self.pipeline_id: str = creds.get("pipeline_id") or "orchestration_pipeline"
        self.service_account: str = creds.get("service_account", "")

    def create_headers(self) -> Dict[str, str]:
        return {
            "Content-Type": CONTENT_TYPE,
            "Authorization": f"Bearer {self._access_token}",
        }

    def _validate_inputs(self, bucket_name: str) -> List[str]:
        if not BUCKET_NAME_PATTERN.match(bucket_name):
            return [
                f"Invalid bucket name format: '{bucket_name}'. "
                "Must contain only lowercase letters, numbers, hyphens, underscores, or dots."
            ]
        return []

    async def _run_gcloud_subcommand_in_dir(self, cmd: Any, cwd: str) -> str:
        """Executes a gcloud subcommand in `cwd` without mutating server process cwd."""
        cmd_args = list(cmd) if isinstance(cmd, list) else shlex.split(str(cmd))
        if cmd_args and cmd_args[0] == "gcloud":
            cmd_args = cmd_args[1:]

        process = await asyncio.create_subprocess_exec(
            "gcloud",
            *cmd_args,
            cwd=cwd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        stdout_bytes, stderr_bytes = await process.communicate()
        stdout = stdout_bytes.decode("utf-8", errors="replace").strip()
        stderr = stderr_bytes.decode("utf-8", errors="replace").strip()
        if process.returncode != 0:
            raise subprocess.CalledProcessError(
                process.returncode,
                ["gcloud", *cmd_args],
                output=stdout,
                stderr=stderr,
            )
        return stdout

    def _open_jupyter_lab_in_dir(self, target_dir: str) -> None:
        python_executable = sys.executable or "python"
        subprocess.Popen(
            [
                python_executable,
                "-m",
                "jupyter",
                "lab",
                "--SchedulerPluginConfig.enable_workflow_scheduler=True",
                target_dir,
            ],
            cwd=target_dir,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )

    async def _check_single_api_status(
        self, api: str, project_id: str
    ) -> Dict[str, Any]:
        service_url = ""
        try:
            service_url = await urls.gcp_service_url(api)
            service_domain_name = (
                service_url.split("//")[-1].split("/")[0] if service_url else ""
            )

            if not service_domain_name or not re.match(
                r"^[a-zA-Z0-9.-]+$", service_domain_name
            ):
                error_msg = (
                    f"Invalid service domain name or service URL not found for {api}."
                )
                self.log.error(error_msg)
                return {
                    "service_name": api,
                    "service_url": service_url,
                    "is_enabled": False,
                    "error": error_msg,
                }

            cmd = [
                "services",
                "list",
                "--enabled",
                f"--project={project_id}",
                f"--filter=NAME={service_domain_name}",
            ]
            result = await async_run_gcloud_subcommand(" ".join(cmd))
            return {
                "service_name": api,
                "service_url": service_url,
                "is_enabled": bool(result and result.strip()),
            }
        except Exception as e:
            self.log.error(
                f"Error checking status for service {api}: {e}", exc_info=True
            )
            return {
                "service_name": api,
                "service_url": service_url,
                "is_enabled": False,
                "error": str(e),
            }

    async def check_api_status(self) -> List[Dict[str, Any]]:
        try:
            project_id = await credentials._gcp_project()
        except Exception as e:
            self.log.error(f"Failed to fetch GCP project ID: {e}")
            return []

        if not project_id or not SAFE_PROJECT_PATTERN.match(project_id):
            self.log.error(f"Invalid project ID: {project_id}")
            return []

        tasks = [
            self._check_single_api_status(api, project_id)
            for api in WORKFLOW_ORCHESTRATION_REQUIRED_APIS
        ]
        return list(await asyncio.gather(*tasks))

    def load_workflow_files(self) -> Dict[str, Any]:
        try:
            current_dir = os.getcwd()
            deployment_file_path = os.path.join(current_dir, "deployment.yaml")

            if not os.path.isfile(deployment_file_path):
                self.log.info("Deployment file (deployment.yaml) not found.")
                return {
                    "success": True,
                    "status_code": HTTP_STATUS_OK,
                    "hasWorkflowConfig": False,
                    "workflow_files": [],
                    "current_dir": current_dir,
                }

            self.log.info(f"Deployment file found at: {deployment_file_path}")
            workflow_files = sorted(
                [
                    {"file_name": file, "file_path": os.path.join(current_dir, file)}
                    for file in os.listdir(current_dir)
                    if file.endswith(".yaml")
                    and file != "deployment.yaml"
                    and os.path.isfile(os.path.join(current_dir, file))
                ],
                key=lambda item: item["file_name"],
            )

            return {
                "success": True,
                "status_code": HTTP_STATUS_OK,
                "hasWorkflowConfig": True,
                "workflow_files": workflow_files,
                "deployment_file_path": deployment_file_path,
                "current_dir": current_dir,
            }

        except Exception as e:
            self.log.error(f"Error loading workflow files: {e}", exc_info=True)
            return {
                "success": False,
                "status_code": HTTP_STATUS_INTERNAL_SERVER_ERROR,
                "error": str(e),
            }

    async def initialize_orchestration_pipeline(self) -> Dict[str, Any]:
        try:
            bucket_name = (
                self.artifacts_bucket.strip() if self.artifacts_bucket else ""
            )
            if bucket_name.startswith("file://"):
                bucket_name = bucket_name[7:]
            if bucket_name.startswith("gs://"):
                bucket_name = bucket_name[5:]
            if bucket_name.endswith("/"):
                bucket_name = bucket_name[:-1]

            target_dir = os.getcwd()
            if self.path:
                target_dir = os.path.abspath(os.path.expanduser(self.path))
                if not os.path.exists(target_dir):
                    error_msg = f"Initialization directory does not exist: {target_dir}"
                    self.log.error(error_msg)
                    return {
                        "success": False,
                        "status_code": HTTP_STATUS_BAD_REQUEST,
                        "error": error_msg,
                    }
                if not os.path.isdir(target_dir):
                    error_msg = (
                        f"Initialization directory is not a directory: {target_dir}"
                    )
                    self.log.error(error_msg)
                    return {
                        "success": False,
                        "status_code": HTTP_STATUS_BAD_REQUEST,
                        "error": error_msg,
                    }

            if not bucket_name:
                self.log.error("Artifacts bucket name is missing.")
                return {
                    "success": False,
                    "status_code": HTTP_STATUS_BAD_REQUEST,
                    "error": "Artifacts bucket name is required.",
                }

            if not self.environment_id:
                error_msg = "Environment ID is required."
                self.log.error(error_msg)
                return {
                    "success": False,
                    "status_code": HTTP_STATUS_BAD_REQUEST,
                    "error": error_msg,
                }

            validation_errors = self._validate_inputs(bucket_name)
            if not SAFE_NAME_PATTERN.match(self.environment_id.strip()):
                validation_errors.append(
                    f"Invalid environment ID format: '{self.environment_id}'."
                )
            if not SAFE_NAME_PATTERN.match(self.pipeline_id.strip()):
                validation_errors.append(
                    f"Invalid pipeline ID format: '{self.pipeline_id}'."
                )
            if not SAFE_PROJECT_PATTERN.match(self.gcp_project_id.strip()):
                validation_errors.append(
                    f"Invalid GCP project ID format: '{self.gcp_project_id}'."
                )
            if not SAFE_REGION_PATTERN.match(self.region_id.strip()):
                validation_errors.append(
                    f"Invalid region format: '{self.region_id}'."
                )
            if self.composer_environment and not SAFE_COMPOSER_PATTERN.match(
                self.composer_environment.strip()
            ):
                validation_errors.append(
                    f"Invalid Composer environment name: '{self.composer_environment}'."
                )
            if self.service_account and not SAFE_SERVICE_ACCOUNT_PATTERN.match(
                self.service_account.strip()
            ):
                validation_errors.append(
                    f"Invalid service account format: '{self.service_account}'."
                )

            if validation_errors:
                error_label = "; ".join(validation_errors)
                self.log.error(f"Input validation failed: {error_label}")
                return {
                    "success": False,
                    "status_code": HTTP_STATUS_BAD_REQUEST,
                    "error": f"Input validation failed: {error_label}",
                }

            bucket_check_cmd = [
                "storage",
                "buckets",
                "describe",
                f"gs://{bucket_name}",
                f"--project={self.gcp_project_id}",
            ]
            try:
                result = await async_run_gcloud_subcommand(" ".join(bucket_check_cmd))
                if not result or bucket_name not in result:
                    error_msg = (
                        f"Bucket {bucket_name} does not exist or is not accessible."
                    )
                    self.log.error(error_msg)
                    return {
                        "success": False,
                        "status_code": HTTP_STATUS_BAD_REQUEST,
                        "error": error_msg,
                    }
            except subprocess.CalledProcessError:
                error_msg = (
                    f"Bucket '{bucket_name}' does not exist or is not accessible "
                    f"in project '{self.gcp_project_id}'."
                )
                self.log.error(error_msg)
                return {
                    "success": False,
                    "status_code": HTTP_STATUS_BAD_REQUEST,
                    "error": error_msg,
                }

            if self.composer_environment:
                composer_check_cmd = [
                    "composer",
                    "environments",
                    "describe",
                    self.composer_environment,
                    f"--location={self.region_id}",
                    f"--project={self.gcp_project_id}",
                    "--format=json(config.softwareConfig.imageVersion, config.softwareConfig.pypiPackages)",
                ]
                try:
                    composer_result = await async_run_gcloud_subcommand(
                        " ".join(composer_check_cmd)
                    )
                except subprocess.CalledProcessError:
                    composer_result = None

                if composer_result:
                    try:
                        composer_info = json.loads(composer_result)
                        software_config = composer_info.get("config", {}).get(
                            "softwareConfig", {}
                        )
                        image_version = software_config.get("imageVersion", "")
                        pypi_packages = software_config.get("pypiPackages", {})

                        supported_prefixes = [
                            "composer-3-airflow-",
                            "composer-2.16.11-airflow-",
                        ]
                        is_compatible = any(
                            image_version.startswith(p) for p in supported_prefixes
                        ) or "orchestration-pipelines" in pypi_packages
                        if not is_compatible:
                            self.log.warning(
                                f"Composer environment {self.composer_environment} may not be fully compatible! "
                                f"Image: {image_version}, PyPI Packages: {list(pypi_packages.keys())}"
                            )
                    except Exception as parse_err:
                        self.log.warning(
                            f"Could not parse composer check output: {parse_err}"
                        )

            deployment_file_path = os.path.join(target_dir, "deployment.yaml")

            if os.path.exists(deployment_file_path):
                self.log.info(
                    "deployment.yaml already exists. Skipping scaffolding initialization."
                )
            else:
                self.log.info(
                    "Running gcloud beta orchestration-pipelines init command..."
                )
                init_cmd = [
                    "beta",
                    "orchestration-pipelines",
                    "init",
                    self.pipeline_id.strip(),
                    f"--environment={self.environment_id.strip()}",
                    f"--project={self.gcp_project_id.strip()}",
                    f"--region={self.region_id.strip()}",
                ]
                if bucket_name:
                    init_cmd.append(f"--artifacts-bucket={bucket_name}")
                if self.composer_environment:
                    init_cmd.append(
                        f"--composer-environment={self.composer_environment.strip()}"
                    )
                if self.service_account:
                    init_cmd.append(f"--service-account={self.service_account.strip()}")

                try:
                    init_result = await self._run_gcloud_subcommand_in_dir(
                        init_cmd, target_dir
                    )
                    self.log.info(f"Init command output: {init_result}")
                except subprocess.CalledProcessError as init_err:
                    detail = _extract_subprocess_error(init_err)
                    error_msg = (
                        f"Failed to initialize orchestration pipeline scaffolding: {detail}"
                    )
                    self.log.error(error_msg)
                    return {
                        "success": False,
                        "status_code": HTTP_STATUS_INTERNAL_SERVER_ERROR,
                        "error": error_msg,
                    }

            opened_new_window = False
            if self.path and os.path.abspath(os.path.expanduser(self.path)) != os.getcwd():
                try:
                    self._open_jupyter_lab_in_dir(target_dir)
                    opened_new_window = True
                    self.log.info(f"Opened Jupyter Lab at {target_dir}")
                except Exception as launch_err:
                    self.log.error(
                        f"Failed to open new Jupyter Lab for {target_dir}: {launch_err}",
                        exc_info=True,
                    )
                    return {
                        "success": False,
                        "status_code": HTTP_STATUS_INTERNAL_SERVER_ERROR,
                        "error": f"Pipeline created, but failed to launch Jupyter Lab at {target_dir}: {launch_err}",
                    }

            return {
                "success": True,
                "status_code": HTTP_STATUS_OK,
                "opened_new_window": opened_new_window,
                "target_dir": target_dir,
                "message": "Orchestration pipeline initialized successfully.",
            }

        except Exception as e:
            self.log.error(
                f"Error initializing orchestration pipeline: {e}", exc_info=True
            )
            return {
                "success": False,
                "status_code": HTTP_STATUS_INTERNAL_SERVER_ERROR,
                "error": str(e),
            }

    def create_pipeline(self, pipeline_name: str) -> Dict[str, Any]:
        try:
            raw_name = (pipeline_name or "").strip()
            if not raw_name:
                return {
                    "success": False,
                    "status_code": HTTP_STATUS_BAD_REQUEST,
                    "error": "Pipeline name is required.",
                }

            if raw_name.endswith(".yaml"):
                pipeline_id = raw_name[:-5]
            elif raw_name.endswith(".yml"):
                pipeline_id = raw_name[:-4]
            else:
                pipeline_id = raw_name

            if not pipeline_id or not SAFE_NAME_PATTERN.match(pipeline_id):
                return {
                    "success": False,
                    "status_code": HTTP_STATUS_BAD_REQUEST,
                    "error": (
                        "Invalid pipeline name. Use only letters, numbers, "
                        "hyphens, and underscores, starting with a letter or number."
                    ),
                }

            if pipeline_id == "deployment":
                return {
                    "success": False,
                    "status_code": HTTP_STATUS_BAD_REQUEST,
                    "error": "'deployment' is reserved for deployment.yaml.",
                }

            current_dir = os.getcwd()
            file_name = f"{pipeline_id}.yaml"
            file_path = os.path.join(current_dir, file_name)

            if os.path.exists(file_path):
                return {
                    "success": False,
                    "status_code": HTTP_STATUS_BAD_REQUEST,
                    "error": f"Pipeline file '{file_name}' already exists.",
                }

            content = PIPELINE_YAML_TEMPLATE.format(pipeline_id=pipeline_id)
            with open(file_path, "w", encoding="utf-8") as pipeline_file:
                pipeline_file.write(content)

            return {
                "success": True,
                "status_code": HTTP_STATUS_OK,
                "pipeline_id": pipeline_id,
                "file_name": file_name,
                "file_path": file_path,
                "message": f"Pipeline '{file_name}' created successfully.",
            }
        except Exception as e:
            self.log.error(f"Error creating pipeline file: {e}", exc_info=True)
            return {
                "success": False,
                "status_code": HTTP_STATUS_INTERNAL_SERVER_ERROR,
                "error": str(e),
            }

    def get_deployment_config(self) -> Dict[str, Any]:
        try:
            current_dir = os.getcwd()
            deployment_file_path = os.path.join(current_dir, "deployment.yaml")
            if not os.path.isfile(deployment_file_path):
                return {
                    "success": True,
                    "status_code": HTTP_STATUS_OK,
                    "exists": False,
                    "environments": {},
                    "file_path": deployment_file_path,
                }

            with open(deployment_file_path, "r", encoding="utf-8") as f:
                try:
                    parsed = yaml.safe_load(f) or {}
                except yaml.YAMLError as ye:
                    return {
                        "success": False,
                        "status_code": HTTP_STATUS_BAD_REQUEST,
                        "error": f"Invalid YAML syntax in deployment.yaml: {ye}",
                    }

            if not isinstance(parsed, dict):
                return {
                    "success": False,
                    "status_code": HTTP_STATUS_BAD_REQUEST,
                    "error": "deployment.yaml must contain a YAML mapping at the root.",
                }

            raw_envs = parsed.get("environments") or {}
            if not isinstance(raw_envs, dict):
                return {
                    "success": False,
                    "status_code": HTTP_STATUS_BAD_REQUEST,
                    "error": "'environments' in deployment.yaml must be a mapping.",
                }

            normalized_envs: Dict[str, Any] = {}

            for env_name, env_data in raw_envs.items():
                env_dict = env_data if isinstance(env_data, dict) else {}
                artifact_storage = (
                    env_dict.get("artifact_storage")
                    if isinstance(env_dict.get("artifact_storage"), dict)
                    else {}
                )
                raw_pipelines = env_dict.get("pipelines") or []
                pipelines = []
                for p in raw_pipelines:
                    if isinstance(p, dict):
                        pipelines.append({"source": str(p.get("source", ""))})
                    elif isinstance(p, str):
                        pipelines.append({"source": p})

                raw_vars = (
                    env_dict.get("variables")
                    if isinstance(env_dict.get("variables"), dict)
                    else {}
                )
                variables = {
                    str(k): "" if v is None else str(v) for k, v in raw_vars.items()
                }

                raw_resources = env_dict.get("resources") or []
                resources = []
                for r in raw_resources:
                    if not isinstance(r, dict):
                        continue
                    res_type = str(r.get("type", ""))
                    res_item: Dict[str, Any] = {
                        "type": res_type,
                        "name": str(r.get("name", "")),
                    }
                    if res_type == "resourceProfile":
                        res_item["path"] = str(r.get("path", ""))
                    else:
                        res_item["parent"] = (
                            str(r.get("parent", ""))
                            if r.get("parent") is not None
                            else ""
                        )
                        definition = r.get("definition")
                        if definition is None or definition == {}:
                            res_item["definition"] = "{}"
                        elif isinstance(definition, str):
                            res_item["definition"] = definition
                        else:
                            res_item["definition"] = yaml.safe_dump(
                                definition, sort_keys=False, default_flow_style=False
                            ).strip()
                    resources.append(res_item)

                normalized_envs[str(env_name)] = {
                    "project": str(env_dict.get("project", "") or ""),
                    "region": str(env_dict.get("region", "") or ""),
                    "composer_environment": str(
                        env_dict.get("composer_environment", "") or ""
                    ),
                    "artifact_storage": {
                        "bucket": str(artifact_storage.get("bucket", "") or ""),
                        "path_prefix": str(
                            artifact_storage.get("path_prefix", "") or ""
                        ),
                    },
                    "pipelines": pipelines,
                    "variables": variables,
                    "resources": resources,
                }

            return {
                "success": True,
                "status_code": HTTP_STATUS_OK,
                "exists": True,
                "environments": normalized_envs,
                "file_path": deployment_file_path,
            }
        except Exception as e:
            self.log.error(f"Error reading deployment.yaml: {e}", exc_info=True)
            return {
                "success": False,
                "status_code": HTTP_STATUS_INTERNAL_SERVER_ERROR,
                "error": str(e),
            }

    def save_deployment_config(self, environments: Dict[str, Any]) -> Dict[str, Any]:
        tmp_path: Optional[str] = None
        try:
            current_dir = os.getcwd()
            deployment_file_path = os.path.join(current_dir, "deployment.yaml")
            yaml_envs: Dict[str, Any] = {}

            for env_name, env_data in environments.items():
                clean_name = str(env_name).strip()
                if not clean_name:
                    return {
                        "success": False,
                        "status_code": HTTP_STATUS_BAD_REQUEST,
                        "error": "Environment name cannot be empty.",
                    }

                env_entry: Dict[str, Any] = {}
                project = (env_data.get("project") or "").strip()
                region = (env_data.get("region") or "").strip()
                composer_env = (env_data.get("composer_environment") or "").strip()

                if project:
                    env_entry["project"] = project
                if region:
                    env_entry["region"] = region
                if composer_env:
                    env_entry["composer_environment"] = composer_env

                artifact_storage = env_data.get("artifact_storage") or {}
                bucket = (artifact_storage.get("bucket") or "").strip()
                path_prefix = (artifact_storage.get("path_prefix") or "").strip()
                if bucket or path_prefix:
                    storage_entry: Dict[str, str] = {}
                    if bucket:
                        storage_entry["bucket"] = bucket
                    if path_prefix:
                        storage_entry["path_prefix"] = path_prefix
                    env_entry["artifact_storage"] = storage_entry

                pipelines_list = []
                for p in env_data.get("pipelines") or []:
                    source = (p.get("source") or "").strip()
                    if source:
                        pipelines_list.append({"source": source})
                if pipelines_list:
                    env_entry["pipelines"] = pipelines_list

                variables_dict = {}
                for k, v in (env_data.get("variables") or {}).items():
                    key_str = str(k).strip()
                    if key_str:
                        variables_dict[key_str] = "" if v is None else str(v)
                if variables_dict:
                    env_entry["variables"] = variables_dict

                resources_list = []
                for r in env_data.get("resources") or []:
                    res_type = (r.get("type") or "").strip()
                    if not res_type:
                        continue
                    res_entry: Dict[str, Any] = {
                        "type": res_type,
                        "name": (r.get("name") or "").strip(),
                    }
                    if res_type == "resourceProfile":
                        res_entry["path"] = (r.get("path") or "").strip()
                    else:
                        parent = (r.get("parent") or "").strip()
                        if parent:
                            res_entry["parent"] = parent
                        definition = r.get("definition")
                        if isinstance(definition, str):
                            stripped = definition.strip()
                            if stripped and stripped != "{}":
                                try:
                                    parsed_def = yaml.safe_load(stripped)
                                except yaml.YAMLError as ye:
                                    return {
                                        "success": False,
                                        "status_code": HTTP_STATUS_BAD_REQUEST,
                                        "error": (
                                            f"Invalid YAML definition for resource "
                                            f"'{res_entry['name'] or res_type}' in environment "
                                            f"'{clean_name}': {ye}"
                                        ),
                                    }
                                res_entry["definition"] = parsed_def
                            else:
                                res_entry["definition"] = {}
                        elif definition is not None:
                            res_entry["definition"] = definition
                    resources_list.append(res_entry)

                if resources_list:
                    env_entry["resources"] = resources_list

                yaml_envs[clean_name] = env_entry

            output_yaml = yaml.safe_dump(
                {"environments": yaml_envs},
                sort_keys=False,
                default_flow_style=False,
            )

            # Atomic write to prevent corrupting deployment.yaml on failure
            fd, tmp_path = tempfile.mkstemp(
                prefix=".deployment.", suffix=".yaml.tmp", dir=current_dir
            )
            with os.fdopen(fd, "w", encoding="utf-8") as tmp_file:
                tmp_file.write(output_yaml)
            os.replace(tmp_path, deployment_file_path)
            tmp_path = None

            return {
                "success": True,
                "status_code": HTTP_STATUS_OK,
                "file_path": deployment_file_path,
                "message": "Deployment configuration saved successfully.",
            }
        except Exception as e:
            if tmp_path and os.path.exists(tmp_path):
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
            self.log.error(f"Error saving deployment.yaml: {e}", exc_info=True)
            return {
                "success": False,
                "status_code": HTTP_STATUS_INTERNAL_SERVER_ERROR,
                "error": str(e),
            }

    async def list_resource_types(self) -> Dict[str, Any]:
        default_profile = {
            "type": "resourceProfile",
            "description": "Reusable resource profile configuration file.",
            "parent_type": None,
        }
        try:
            cmd = "beta orchestration-pipelines resource-types list --format=json"
            result = await async_run_gcloud_subcommand(cmd)
            parsed = json.loads(result) if result and result.strip() else []
            types_list = [default_profile]
            seen = {"resourceProfile"}
            if isinstance(parsed, list):
                for item in parsed:
                    if isinstance(item, dict) and item.get("type"):
                        t_name = str(item["type"])
                        if t_name not in seen:
                            seen.add(t_name)
                            types_list.append(
                                {
                                    "type": t_name,
                                    "description": item.get("description", ""),
                                    "parent_type": item.get("parent_type"),
                                }
                            )
            return {
                "success": True,
                "status_code": HTTP_STATUS_OK,
                "resource_types": types_list,
            }
        except Exception as e:
            self.log.error(f"Error listing resource types: {e}", exc_info=True)
            return {
                "success": False,
                "status_code": HTTP_STATUS_INTERNAL_SERVER_ERROR,
                "error": str(e),
                "resource_types": [default_profile],
            }

    async def _build_composer_runner(
        self, project_id: str, region_id: str, composer_environment: str
    ) -> str:
        composer_url = await urls.gcp_service_url(COMPOSER_SERVICE_NAME)
        service_domain = (
            composer_url.split("//")[-1].split("/")[0]
            if composer_url
            else "composer.googleapis.com"
        )
        if not service_domain:
            service_domain = "composer.googleapis.com"
        return (
            f"//{service_domain}/projects/{project_id}"
            f"/locations/{region_id}/environments/{composer_environment}"
        )

    async def list_pipelines(
        self, project_id: str, region_id: str, composer_environment: str
    ) -> Dict[str, Any]:
        try:
            project_id = (project_id or "").strip()
            region_id = (region_id or "").strip()
            composer_environment = (composer_environment or "").strip()

            if not project_id or not region_id or not composer_environment:
                return {
                    "success": False,
                    "status_code": HTTP_STATUS_BAD_REQUEST,
                    "error": "project_id, region_id, and composer_environment are required.",
                }

            if (
                not SAFE_PROJECT_PATTERN.match(project_id)
                or not SAFE_REGION_PATTERN.match(region_id)
                or not SAFE_COMPOSER_PATTERN.match(composer_environment)
            ):
                return {
                    "success": False,
                    "status_code": HTTP_STATUS_BAD_REQUEST,
                    "error": "Invalid project_id, region_id, or composer_environment format.",
                }

            runner = await self._build_composer_runner(
                project_id, region_id, composer_environment
            )
            cmd = (
                f"beta orchestration-pipelines list "
                f"--runner={runner} --format=json"
            )
            result = await async_run_gcloud_subcommand(cmd)
            raw_data = json.loads(result) if result and result.strip() else []
            if isinstance(raw_data, dict):
                raw_list = raw_data.get("pipelines") or raw_data.get("items") or []
            elif isinstance(raw_data, list):
                raw_list = raw_data
            else:
                raw_list = []

            pipelines: List[Dict[str, Any]] = []
            for item in raw_list:
                if not isinstance(item, dict):
                    continue
                is_paused_raw = item.get("is_paused")
                if is_paused_raw is None:
                    is_paused_raw = item.get("isPaused")
                if is_paused_raw is None:
                    is_paused_raw = item.get("paused")

                raw_status = (
                    item.get("status")
                    or item.get("health")
                    or item.get("state")
                    or ""
                )
                is_paused = (
                    bool(is_paused_raw)
                    if is_paused_raw is not None
                    else str(raw_status).lower() == "paused"
                )
                status = (
                    str(raw_status)
                    if raw_status
                    else ("Paused" if is_paused else "Healthy")
                )

                pipelines.append(
                    {
                        "pipeline_id": str(
                            item.get("pipeline_id")
                            or item.get("pipelineId")
                            or item.get("name")
                            or item.get("id")
                            or ""
                        ),
                        "version": str(
                            item.get("version")
                            or item.get("bundle_version")
                            or item.get("bundleVersion")
                            or ""
                        ),
                        "deployment": str(
                            item.get("deployment")
                            or item.get("deployment_id")
                            or item.get("deploymentId")
                            or item.get("environment")
                            or ""
                        ),
                        "bundle": str(
                            item.get("bundle")
                            or item.get("bundle_id")
                            or item.get("bundleId")
                            or ""
                        ),
                        "owner": str(item.get("owner") or ""),
                        "status": status,
                        "is_paused": is_paused,
                    }
                )

            return {
                "success": True,
                "status_code": HTTP_STATUS_OK,
                "pipelines": pipelines,
            }
        except subprocess.CalledProcessError as cpe:
            detail = _extract_subprocess_error(cpe)
            error_msg = f"Failed to list orchestration pipelines: {detail}"
            self.log.error(error_msg, exc_info=True)
            return {
                "success": False,
                "status_code": HTTP_STATUS_INTERNAL_SERVER_ERROR,
                "error": error_msg,
            }
        except Exception as e:
            self.log.error(f"Error listing pipelines: {e}", exc_info=True)
            return {
                "success": False,
                "status_code": HTTP_STATUS_INTERNAL_SERVER_ERROR,
                "error": str(e),
            }

    async def execute_pipeline_action(
        self,
        action: str,
        pipeline_id: str,
        bundle: str,
        project_id: str,
        region_id: str,
        composer_environment: str,
    ) -> Dict[str, Any]:
        try:
            action = (action or "").strip().lower()
            pipeline_id = (pipeline_id or "").strip()
            bundle = (bundle or "").strip()
            project_id = (project_id or "").strip()
            region_id = (region_id or "").strip()
            composer_environment = (composer_environment or "").strip()

            if action not in ALLOWED_PIPELINE_ACTIONS:
                return {
                    "success": False,
                    "status_code": HTTP_STATUS_BAD_REQUEST,
                    "error": f"Unsupported action '{action}'. Allowed: {', '.join(ALLOWED_PIPELINE_ACTIONS)}.",
                }

            if (
                not pipeline_id
                or not bundle
                or not project_id
                or not region_id
                or not composer_environment
            ):
                return {
                    "success": False,
                    "status_code": HTTP_STATUS_BAD_REQUEST,
                    "error": "pipeline_id, bundle, project_id, region_id, and composer_environment are required.",
                }

            if (
                not SAFE_IDENTIFIER_PATTERN.match(pipeline_id)
                or not SAFE_IDENTIFIER_PATTERN.match(bundle)
                or not SAFE_PROJECT_PATTERN.match(project_id)
                or not SAFE_REGION_PATTERN.match(region_id)
                or not SAFE_COMPOSER_PATTERN.match(composer_environment)
            ):
                return {
                    "success": False,
                    "status_code": HTTP_STATUS_BAD_REQUEST,
                    "error": "Invalid identifier format in pipeline action request.",
                }

            runner = await self._build_composer_runner(
                project_id, region_id, composer_environment
            )
            cmd = (
                f"beta orchestration-pipelines {action} "
                f"--bundle={bundle} --pipeline={pipeline_id} "
                f"--runner={runner} --async"
            )
            output = await async_run_gcloud_subcommand(cmd)
            action_past = {
                "trigger": "triggered",
                "pause": "paused",
                "unpause": "unpaused",
            }[action]
            return {
                "success": True,
                "status_code": HTTP_STATUS_OK,
                "message": f"Pipeline '{pipeline_id}' {action_past} successfully.",
                "output": output,
            }
        except subprocess.CalledProcessError as cpe:
            detail = _extract_subprocess_error(cpe)
            error_msg = f"Failed to {action} pipeline '{pipeline_id}': {detail}"
            self.log.error(error_msg, exc_info=True)
            return {
                "success": False,
                "status_code": HTTP_STATUS_INTERNAL_SERVER_ERROR,
                "error": error_msg,
            }
        except Exception as e:
            self.log.error(f"Error executing pipeline action: {e}", exc_info=True)
            return {
                "success": False,
                "status_code": HTTP_STATUS_INTERNAL_SERVER_ERROR,
                "error": str(e),
            }

    def _resolve_existing_pipeline(
        self, file_name: str
    ) -> Tuple[Optional[str], Optional[str], Optional[Dict[str, Any]]]:
        """Validates pipeline file_name, workspace boundary, and existence."""
        clean = (file_name or "").strip()
        if not clean:
            return None, None, _err(HTTP_STATUS_BAD_REQUEST, "Pipeline file name is required.")
        if "/" in clean or "\\" in clean or ".." in clean:
            return None, None, _err(HTTP_STATUS_BAD_REQUEST, "Invalid pipeline file name: path traversal is not allowed.")
        if not clean.endswith((".yaml", ".yml")):
            return None, None, _err(HTTP_STATUS_BAD_REQUEST, "Pipeline file must have a .yaml or .yml extension.")
        stem = clean.rsplit(".", 1)[0]
        if not stem or not SAFE_NAME_PATTERN.match(stem):
            return None, None, _err(HTTP_STATUS_BAD_REQUEST, "Invalid pipeline file name format.")
        if stem == "deployment":
            return None, None, _err(HTTP_STATUS_BAD_REQUEST, "'deployment.yaml' cannot be edited as a pipeline.")

        workspace_dir = os.path.realpath(os.getcwd())
        resolved = os.path.realpath(os.path.join(workspace_dir, clean))
        if not resolved.startswith(workspace_dir + os.sep):
            return None, None, _err(HTTP_STATUS_BAD_REQUEST, "Pipeline path escapes workspace directory.")
        if not os.path.isfile(resolved):
            return None, None, _err(HTTP_STATUS_NOT_FOUND, f"Pipeline file '{clean}' not found.")
        return clean, resolved, None

    def _normalize_pipeline_doc(
        self, parsed: Dict[str, Any], default_id: str
    ) -> Dict[str, Any]:
        """Normalizes a parsed pipeline YAML mapping for frontend DAG editing."""
        triggers = [
            dict(t) for t in (parsed.get("triggers") or []) if isinstance(t, dict)
        ] if isinstance(parsed.get("triggers"), list) else []

        actions: List[Dict[str, Any]] = []
        raw_actions = parsed.get("actions")
        if isinstance(raw_actions, list):
            for idx, entry in enumerate(raw_actions):
                if not isinstance(entry, dict) or not entry:
                    continue
                if len(entry) == 1 and isinstance(next(iter(entry.values())), dict):
                    action_key = str(next(iter(entry.keys())))
                    body = dict(next(iter(entry.values())))
                else:
                    action_key, body = "custom", dict(entry)
                raw_deps = body.get("dependsOn")
                depends_on = [str(d) for d in raw_deps if d] if isinstance(raw_deps, list) else []
                actions.append({
                    "actionKey": action_key,
                    "taskType": _infer_task_type(action_key, body),
                    "name": str(body.get("name") or f"task_{idx + 1}"),
                    "dependsOn": depends_on,
                    "config": body,
                })

        defaults = parsed.get("defaults")
        extra_fields = {str(k): v for k, v in parsed.items() if str(k) not in _PIPELINE_KNOWN_KEYS}
        return {
            "pipelineId": str(parsed.get("pipelineId") or default_id),
            "description": str(parsed.get("description") or ""),
            "runner": str(parsed.get("runner") or "airflow"),
            "owner": str(parsed.get("owner") or ""),
            "modelVersion": str(parsed.get("modelVersion") or "1.0"),
            "defaults": dict(defaults) if isinstance(defaults, dict) else {},
            "triggers": triggers,
            "actions": actions,
            "extraFields": extra_fields,
        }

    def get_pipeline_content(self, file_name: str) -> Dict[str, Any]:
        """Reads and normalizes a workspace pipeline YAML file."""
        clean_name, resolved, err_resp = self._resolve_existing_pipeline(file_name)
        if err_resp or not clean_name or not resolved:
            return err_resp or _err(HTTP_STATUS_BAD_REQUEST, "Invalid pipeline file.")
        try:
            if os.path.getsize(resolved) > MAX_PIPELINE_FILE_BYTES:
                return _err(HTTP_STATUS_BAD_REQUEST, f"Pipeline file '{clean_name}' exceeds maximum size limit.")
            with open(resolved, "r", encoding="utf-8") as f:
                raw_yaml = f.read()
            parsed = (_safe_load_pipeline_yaml(raw_yaml) if raw_yaml.strip() else {}) or {}
            if not isinstance(parsed, dict):
                return _err(HTTP_STATUS_BAD_REQUEST, f"'{clean_name}' must contain a YAML mapping at the root.")
            stem = clean_name.rsplit(".", 1)[0]
            return {
                "success": True,
                "status_code": HTTP_STATUS_OK,
                "file_name": clean_name,
                "file_path": resolved,
                "pipeline": self._normalize_pipeline_doc(parsed, stem),
                "raw_yaml": raw_yaml,
            }
        except yaml.YAMLError as ye:
            return _err(HTTP_STATUS_BAD_REQUEST, f"Invalid YAML syntax in '{clean_name}': {ye}")
        except Exception as e:
            self.log.error(f"Error reading pipeline '{clean_name}': {e}", exc_info=True)
            return _err(HTTP_STATUS_INTERNAL_SERVER_ERROR, str(e))

    def save_pipeline_content(
        self, file_name: str, pipeline: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Validates and atomically writes normalized pipeline changes back to YAML."""
        clean_name, resolved, err_resp = self._resolve_existing_pipeline(file_name)
        if err_resp or not clean_name or not resolved:
            return err_resp or _err(HTTP_STATUS_BAD_REQUEST, "Invalid pipeline file.")
        try:
            stem = clean_name.rsplit(".", 1)[0]
            seen_names = set()
            serialized_actions: List[Dict[str, Any]] = []
            for action in pipeline.get("actions") or []:
                if not isinstance(action, dict):
                    continue
                task_name = str(action.get("name") or "").strip()
                if not task_name:
                    return _err(HTTP_STATUS_BAD_REQUEST, "Each task must have a non-empty name.")
                if task_name in seen_names:
                    return _err(HTTP_STATUS_BAD_REQUEST, f"Duplicate task name '{task_name}'.")
                seen_names.add(task_name)

                action_key = str(action.get("actionKey") or "custom").strip() or "custom"
                body = dict(action["config"]) if isinstance(action.get("config"), dict) else {}
                body["name"] = task_name
                deps = [str(d).strip() for d in (action.get("dependsOn") or []) if str(d).strip()]
                if deps:
                    body["dependsOn"] = deps
                else:
                    body.pop("dependsOn", None)
                serialized_actions.append({action_key: body})

            yaml_doc: Dict[str, Any] = {
                "pipelineId": str(pipeline.get("pipelineId") or stem),
                "description": str(pipeline.get("description") or ""),
                "runner": str(pipeline.get("runner") or "airflow"),
                "owner": str(pipeline.get("owner") or ""),
                "modelVersion": str(pipeline.get("modelVersion") or "1.0"),
                "defaults": dict(pipeline["defaults"]) if isinstance(pipeline.get("defaults"), dict) else {},
            }
            if isinstance(pipeline.get("triggers"), list) and pipeline["triggers"]:
                yaml_doc["triggers"] = pipeline["triggers"]
            yaml_doc["actions"] = serialized_actions
            if isinstance(pipeline.get("extraFields"), dict):
                for k, v in pipeline["extraFields"].items():
                    if str(k) not in yaml_doc:
                        yaml_doc[str(k)] = v

            output_yaml = yaml.safe_dump(
                yaml_doc, sort_keys=False, default_flow_style=False, allow_unicode=True
            )
            _atomic_write_text(resolved, output_yaml, ".pipeline.")
            return {
                "success": True,
                "status_code": HTTP_STATUS_OK,
                "file_name": clean_name,
                "file_path": resolved,
                "pipeline": self._normalize_pipeline_doc(yaml_doc, stem),
                "raw_yaml": output_yaml,
                "message": f"Pipeline '{clean_name}' saved successfully.",
            }
        except Exception as e:
            self.log.error(f"Error saving pipeline '{clean_name}': {e}", exc_info=True)
            return _err(HTTP_STATUS_INTERNAL_SERVER_ERROR, str(e))

    def delete_pipeline_file(self, file_name: str) -> Dict[str, Any]:
        """Soft-deletes a local pipeline YAML and removes its deployment.yaml references."""
        clean_name, resolved, err_resp = self._resolve_existing_pipeline(file_name)
        if err_resp or not clean_name or not resolved:
            return err_resp or _err(HTTP_STATUS_BAD_REQUEST, "Invalid pipeline file.")
        try:
            os.unlink(resolved)
            removed_from_deployment = False
            deployment_path = os.path.join(os.path.realpath(os.getcwd()), "deployment.yaml")
            if os.path.isfile(deployment_path):
                with open(deployment_path, "r", encoding="utf-8") as df:
                    dep_doc = yaml.safe_load(df) or {}
                if isinstance(dep_doc, dict) and isinstance(dep_doc.get("environments"), dict):
                    changed = False
                    for env_cfg in dep_doc["environments"].values():
                        if isinstance(env_cfg, dict) and isinstance(env_cfg.get("pipelines"), list):
                            kept = [
                                p for p in env_cfg["pipelines"]
                                if os.path.basename((p.get("source", "") if isinstance(p, dict) else str(p)).strip()) != clean_name
                            ]
                            if len(kept) != len(env_cfg["pipelines"]):
                                changed = True
                                removed_from_deployment = True
                                env_cfg["pipelines"] = kept
                    if changed:
                        _atomic_write_text(
                            deployment_path,
                            yaml.safe_dump(dep_doc, sort_keys=False, default_flow_style=False),
                            ".deployment.",
                        )
            return {
                "success": True,
                "status_code": HTTP_STATUS_OK,
                "file_name": clean_name,
                "removed_from_deployment": removed_from_deployment,
                "message": f"Pipeline '{clean_name}' deleted successfully.",
            }
        except Exception as e:
            self.log.error(f"Error deleting pipeline '{clean_name}': {e}", exc_info=True)
            return _err(HTTP_STATUS_INTERNAL_SERVER_ERROR, str(e))
