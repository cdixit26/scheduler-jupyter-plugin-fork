/**
 * @license
 * Copyright 2026 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

export interface IWorkflowApiStatusItem {
  service_name: string;
  service_url: string;
  is_enabled: boolean;
  error?: string;
}

export interface IWorkflowApiStatusResponse {
  success: boolean;
  results?: IWorkflowApiStatusItem[];
  error?: string;
}

export interface IWorkflowFile {
  file_name: string;
  file_path: string;
}

export interface ILoadWorkflowFilesResponse {
  success: boolean;
  status_code?: number;
  hasWorkflowConfig: boolean;
  workflow_files: IWorkflowFile[];
  deployment_file_path?: string;
  current_dir?: string;
  error?: string;
}

export interface IInitializePipelinePayload {
  artifactsBucket: string;
  environmentId: string;
  gcpProjectId: string;
  pipelineId: string;
  region: string;
  schedulerService: string;
  path: string;
}

export interface IInitializePipelineResponse {
  success: boolean;
  status_code?: number;
  opened_new_window?: boolean;
  target_dir?: string;
  message?: string;
  error?: string;
}

export interface ICreatePipelineResponse {
  success: boolean;
  status_code?: number;
  pipeline_id?: string;
  file_name?: string;
  file_path?: string;
  message?: string;
  error?: string;
}

export interface IArtifactStorageConfig {
  bucket: string;
  path_prefix: string;
}

export interface IDeploymentPipelineConfig {
  source: string;
}

export interface IDeploymentResourceConfig {
  type: string;
  name: string;
  path?: string;
  parent?: string;
  definition?: string;
}

export interface IDeploymentEnvironmentConfig {
  project: string;
  region: string;
  composer_environment: string;
  artifact_storage: IArtifactStorageConfig;
  pipelines: IDeploymentPipelineConfig[];
  variables: Record<string, string>;
  resources: IDeploymentResourceConfig[];
}

export interface IDeploymentConfigResponse {
  success: boolean;
  status_code?: number;
  exists?: boolean;
  environments: Record<string, IDeploymentEnvironmentConfig>;
  file_path?: string;
  message?: string;
  error?: string;
}

export interface IResourceTypeInfo {
  type: string;
  description?: string;
  parent_type?: string | null;
}

export interface IResourceTypesResponse {
  success: boolean;
  status_code?: number;
  resource_types: IResourceTypeInfo[];
  error?: string;
}

export interface IDeployedPipeline {
  pipeline_id: string;
  version: string;
  deployment: string;
  bundle: string;
  owner: string;
  status: string;
  is_paused: boolean;
}

export interface IListPipelinesResponse {
  success: boolean;
  status_code?: number;
  pipelines: IDeployedPipeline[];
  error?: string;
}

export type PipelineActionType = 'trigger' | 'pause' | 'unpause';

export interface IPipelineActionPayload {
  action: PipelineActionType;
  pipelineId: string;
  bundle: string;
  projectId: string;
  regionId: string;
  composerEnvironment: string;
}

export interface IPipelineActionResponse {
  success: boolean;
  status_code?: number;
  message?: string;
  output?: string;
  error?: string;
}

export interface IComposerEnvOption {
  name: string;
  label?: string;
  state?: string;
}

export interface IComposerEnvListResult {
  environments: IComposerEnvOption[];
  error?: string;
}
