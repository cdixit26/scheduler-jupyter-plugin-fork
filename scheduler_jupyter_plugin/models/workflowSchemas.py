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

from typing import Any, Dict, List, Optional
from pydantic import BaseModel


def to_camel(string: str) -> str:
    parts = string.split("_")
    return parts[0] + "".join(word.capitalize() for word in parts[1:])


class PipelineInitializationSchema(BaseModel):
    artifacts_bucket: str
    environment_id: str
    gcp_project_id: str
    pipeline_id: str
    region: str
    scheduler_service: str = ""
    path: str = ""

    class Config:
        alias_generator = to_camel
        allow_population_by_field_name = True


class CreatePipelineSchema(BaseModel):
    pipeline_name: str

    class Config:
        alias_generator = to_camel
        allow_population_by_field_name = True


class ArtifactStorageSchema(BaseModel):
    bucket: str = ""
    path_prefix: str = ""

    class Config:
        alias_generator = to_camel
        allow_population_by_field_name = True


class DeploymentPipelineSchema(BaseModel):
    source: str

    class Config:
        alias_generator = to_camel
        allow_population_by_field_name = True


class DeploymentResourceSchema(BaseModel):
    type: str
    name: str = ""
    path: Optional[str] = None
    parent: Optional[str] = None
    definition: Optional[Any] = None

    class Config:
        alias_generator = to_camel
        allow_population_by_field_name = True


class DeploymentEnvironmentSchema(BaseModel):
    project: str = ""
    region: str = ""
    composer_environment: str = ""
    artifact_storage: Optional[ArtifactStorageSchema] = None
    pipelines: List[DeploymentPipelineSchema] = []
    variables: Dict[str, Any] = {}
    resources: List[DeploymentResourceSchema] = []

    class Config:
        alias_generator = to_camel
        allow_population_by_field_name = True


class DeploymentConfigSchema(BaseModel):
    environments: Dict[str, DeploymentEnvironmentSchema] = {}

    class Config:
        alias_generator = to_camel
        allow_population_by_field_name = True


class PipelineActionSchema(BaseModel):
    action: str
    pipeline_id: str
    bundle: str
    project_id: str
    region_id: str
    composer_environment: str

    class Config:
        alias_generator = to_camel
        allow_population_by_field_name = True


class PipelineSaveSchema(BaseModel):
    file_name: str
    pipeline: Dict[str, Any]

    class Config:
        alias_generator = to_camel
        allow_population_by_field_name = True


class PipelineDeleteSchema(BaseModel):
    file_name: str

    class Config:
        alias_generator = to_camel
        allow_population_by_field_name = True
