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
from typing import Any, Dict, List, Optional

import aiohttp
import yaml
from google.cloud.jupyter_config.config import async_run_gcloud_subcommand

from scheduler_jupyter_plugin import credentials, urls
from scheduler_jupyter_plugin.commons.constants import (
    COMPOSER_SERVICE_NAME,
    CONTENT_TYPE,
    HTTP_STATUS_BAD_REQUEST,
    HTTP_STATUS_INTERNAL_SERVER_ERROR,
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
