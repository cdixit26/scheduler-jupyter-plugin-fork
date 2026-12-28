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

from typing import Any, Dict, Optional, Type, TypeVar

from jupyter_server.base.handlers import APIHandler
from pydantic import BaseModel, ValidationError
import tornado

from scheduler_jupyter_plugin import credentials
from scheduler_jupyter_plugin.commons.constants import (
    HTTP_STATUS_BAD_REQUEST,
    HTTP_STATUS_INTERNAL_SERVER_ERROR,
)
from scheduler_jupyter_plugin.models.workflowSchemas import (
    CreatePipelineSchema,
    DeploymentConfigSchema,
    PipelineActionSchema,
    PipelineDeleteSchema,
    PipelineInitializationSchema,
    PipelineSaveSchema,
)
from scheduler_jupyter_plugin.services import workflow

TModel = TypeVar("TModel", bound=BaseModel)


class _BaseWorkflowController(APIHandler):
    """Shared helpers for workflow orchestration API controllers."""

    async def _create_client(
        self, extra_fields: Optional[Dict[str, Any]] = None
    ) -> workflow.Client:
        creds = await credentials.get_cached()
        if extra_fields:
            creds = {**creds, **extra_fields}
        return workflow.Client(creds, self.log)

    def _parse_json_model(self, schema: Type[TModel]) -> Optional[TModel]:
        try:
            input_data = self.get_json_body()
        except tornado.web.HTTPError as http_err:
            self.set_status(HTTP_STATUS_BAD_REQUEST)
            self.finish(
                {
                    "success": False,
                    "error": http_err.log_message or "Malformed JSON request body",
                }
            )
            return None

        if not input_data:
            self.set_status(HTTP_STATUS_BAD_REQUEST)
            self.finish({"success": False, "error": "Missing request body"})
            return None

        try:
            return schema(**input_data)
        except ValidationError as ve:
            self.log.warning(f"Validation error in {schema.__name__}: {ve}")
            self.set_status(HTTP_STATUS_BAD_REQUEST)
            self.finish(
                {
                    "success": False,
                    "error": "Validation error",
                    "details": ve.errors(),
                }
            )
            return None

    def _send_result(self, result: Dict[str, Any]) -> None:
        if "status_code" in result:
            self.set_status(result["status_code"])
        self.finish(result)

    def _handle_unexpected_error(self, context: str, exc: Exception) -> None:
        self.log.exception(f"Error {context}: {exc}")
        self.set_status(HTTP_STATUS_INTERNAL_SERVER_ERROR)
        self.finish({"success": False, "error": str(exc)})


class CheckApiStatusController(_BaseWorkflowController):
    @tornado.web.authenticated
    async def get(self) -> None:
        """Handles GET request to check necessary orchestration APIs."""
        try:
            client = await self._create_client()
            results = await client.check_api_status()
            self.finish({"success": True, "results": results})
        except Exception as e:
            self._handle_unexpected_error("checking API status", e)


class LoadWorkflowFilesController(_BaseWorkflowController):
    @tornado.web.authenticated
    async def get(self) -> None:
        """Handles GET request to fetch available pipeline configuration files."""
        try:
            client = await self._create_client()
            self._send_result(client.load_workflow_files())
        except Exception as e:
            self._handle_unexpected_error("loading workflow files", e)


class InitializeOrchestrationPipelineController(_BaseWorkflowController):
    @tornado.web.authenticated
    async def post(self) -> None:
        """Handles POST request to validate and spin up an orchestration pipeline."""
        validated = self._parse_json_model(PipelineInitializationSchema)
        if validated is None:
            return
        try:
            client = await self._create_client(validated.dict())
            result = await client.initialize_orchestration_pipeline()
            self._send_result(result)
        except Exception as e:
            self._handle_unexpected_error("initializing orchestration pipeline", e)


class CreatePipelineController(_BaseWorkflowController):
    @tornado.web.authenticated
    async def post(self) -> None:
        """Handles POST request to create a new pipeline YAML file from template."""
        validated = self._parse_json_model(CreatePipelineSchema)
        if validated is None:
            return
        try:
            client = await self._create_client()
            result = client.create_pipeline(validated.pipeline_name)
            self._send_result(result)
        except Exception as e:
            self._handle_unexpected_error("creating pipeline", e)


class DeploymentConfigController(_BaseWorkflowController):
    @tornado.web.authenticated
    async def get(self) -> None:
        """Handles GET request to load deployment.yaml configuration."""
        try:
            client = await self._create_client()
            self._send_result(client.get_deployment_config())
        except Exception as e:
            self._handle_unexpected_error("loading deployment configuration", e)

    @tornado.web.authenticated
    async def post(self) -> None:
        """Handles POST request to save deployment.yaml configuration."""
        validated = self._parse_json_model(DeploymentConfigSchema)
        if validated is None:
            return
        try:
            client = await self._create_client()
            result = client.save_deployment_config(
                validated.dict()["environments"]
            )
            self._send_result(result)
        except Exception as e:
            self._handle_unexpected_error("saving deployment configuration", e)


class ResourceTypesController(_BaseWorkflowController):
    @tornado.web.authenticated
    async def get(self) -> None:
        """Handles GET request to list supported orchestration pipeline resource types."""
        try:
            client = await self._create_client()
            self._send_result(await client.list_resource_types())
        except Exception as e:
            self._handle_unexpected_error("listing resource types", e)


class ListPipelinesController(_BaseWorkflowController):
    @tornado.web.authenticated
    async def get(self) -> None:
        """Handles GET request to list deployed orchestration pipelines."""
        try:
            project_id = self.get_argument("project_id", "")
            region_id = self.get_argument("region_id", "")
            composer_environment = self.get_argument("composer_environment", "")
            client = await self._create_client()
            result = await client.list_pipelines(
                project_id, region_id, composer_environment
            )
            self._send_result(result)
        except Exception as e:
            self._handle_unexpected_error("listing pipelines", e)


class PipelineActionController(_BaseWorkflowController):
    @tornado.web.authenticated
    async def post(self) -> None:
        """Handles POST request to trigger, pause, or unpause a pipeline."""
        validated = self._parse_json_model(PipelineActionSchema)
        if validated is None:
            return
        try:
            client = await self._create_client()
            result = await client.execute_pipeline_action(
                action=validated.action,
                pipeline_id=validated.pipeline_id,
                bundle=validated.bundle,
                project_id=validated.project_id,
                region_id=validated.region_id,
                composer_environment=validated.composer_environment,
            )
            self._send_result(result)
        except Exception as e:
            self._handle_unexpected_error("executing pipeline action", e)


class PipelineContentController(_BaseWorkflowController):
    @tornado.web.authenticated
    async def get(self) -> None:
        """Handles GET request to read and normalize a pipeline YAML file."""
        try:
            file_name = self.get_argument("file_name", "")
            client = await self._create_client()
            self._send_result(client.get_pipeline_content(file_name))
        except Exception as e:
            self._handle_unexpected_error("reading pipeline content", e)

    @tornado.web.authenticated
    async def post(self) -> None:
        """Handles POST request to validate and save a pipeline YAML file."""
        validated = self._parse_json_model(PipelineSaveSchema)
        if validated is None:
            return
        try:
            client = await self._create_client()
            self._send_result(
                client.save_pipeline_content(validated.file_name, validated.pipeline)
            )
        except Exception as e:
            self._handle_unexpected_error("saving pipeline content", e)


class DeletePipelineController(_BaseWorkflowController):
    @tornado.web.authenticated
    async def post(self) -> None:
        """Handles POST request to delete a local pipeline YAML file."""
        validated = self._parse_json_model(PipelineDeleteSchema)
        if validated is None:
            return
        try:
            client = await self._create_client()
            self._send_result(client.delete_pipeline_file(validated.file_name))
        except Exception as e:
            self._handle_unexpected_error("deleting pipeline file", e)
