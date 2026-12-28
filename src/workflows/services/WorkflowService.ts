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

import { URLExt } from '@jupyterlab/coreutils';
import { ServerConnection } from '@jupyterlab/services';
import {
  IComposerEnvListResult,
  ICreatePipelineResponse,
  IDeletePipelineResponse,
  IDeploymentConfigResponse,
  IDeploymentEnvironmentConfig,
  IGetPipelineContentResponse,
  IInitializePipelinePayload,
  IInitializePipelineResponse,
  IListPipelinesResponse,
  ILoadWorkflowFilesResponse,
  IPipelineActionPayload,
  IPipelineActionResponse,
  IPipelineDocument,
  IResourceTypesResponse,
  ISavePipelineContentResponse,
  IWorkflowApiStatusResponse
} from '../types/WorkflowTypes';

async function workflowFetch<T>(
  endPoint: string,
  init: RequestInit = {}
): Promise<T> {
  const settings = ServerConnection.makeSettings();
  const requestUrl = URLExt.join(
    settings.baseUrl,
    'scheduler-plugin',
    endPoint
  );

  let response: Response;
  try {
    response = await ServerConnection.makeRequest(requestUrl, init, settings);
  } catch (error) {
    throw new ServerConnection.NetworkError(error as Error);
  }

  const rawText = await response.text();
  let data: any = {};
  if (rawText.length > 0) {
    try {
      data = JSON.parse(rawText);
    } catch {
      data = { success: response.ok, error: rawText };
    }
  }

  if (!response.ok) {
    const errorMsg =
      data?.error ||
      data?.message ||
      `Request failed with status ${response.status}`;
    return {
      ...data,
      success: false,
      status_code: response.status,
      error: errorMsg
    } as T;
  }

  return data as T;
}

export class WorkflowService {
  static async checkApiStatus(): Promise<IWorkflowApiStatusResponse> {
    return workflowFetch<IWorkflowApiStatusResponse>(
      'api/workflow-orchestration/api-enable-check',
      { method: 'GET' }
    );
  }

  static async loadWorkflowFiles(): Promise<ILoadWorkflowFilesResponse> {
    return workflowFetch<ILoadWorkflowFilesResponse>(
      'api/workflow-orchestration/load-workflow-files',
      { method: 'GET' }
    );
  }

  static async initializePipeline(
    payload: IInitializePipelinePayload
  ): Promise<IInitializePipelineResponse> {
    return workflowFetch<IInitializePipelineResponse>(
      'api/workflow-orchestration/initialize-pipeline',
      {
        method: 'POST',
        body: JSON.stringify(payload)
      }
    );
  }

  static async createPipeline(
    pipelineName: string
  ): Promise<ICreatePipelineResponse> {
    return workflowFetch<ICreatePipelineResponse>(
      'api/workflow-orchestration/create-pipeline',
      {
        method: 'POST',
        body: JSON.stringify({ pipelineName })
      }
    );
  }

  static async getDeploymentConfig(): Promise<IDeploymentConfigResponse> {
    return workflowFetch<IDeploymentConfigResponse>(
      'api/workflow-orchestration/deployment-config',
      { method: 'GET' }
    );
  }

  static async saveDeploymentConfig(
    environments: Record<string, IDeploymentEnvironmentConfig>
  ): Promise<IDeploymentConfigResponse> {
    return workflowFetch<IDeploymentConfigResponse>(
      'api/workflow-orchestration/deployment-config',
      {
        method: 'POST',
        body: JSON.stringify({ environments })
      }
    );
  }

  static async listResourceTypes(): Promise<IResourceTypesResponse> {
    return workflowFetch<IResourceTypesResponse>(
      'api/workflow-orchestration/resource-types',
      { method: 'GET' }
    );
  }

  static async listComposerEnvironments(
    projectId: string,
    regionId: string
  ): Promise<IComposerEnvListResult> {
    if (!projectId || !regionId) {
      return { environments: [] };
    }
    const params = new URLSearchParams({
      project_id: projectId,
      region_id: regionId
    });
    const response: any = await workflowFetch<any>(
      `composerList?${params.toString()}`,
      { method: 'GET' }
    );
    if (Array.isArray(response)) {
      return {
        environments: response.map(item => ({
          name: item.name,
          label: item.label || item.name,
          state: item.state
        }))
      };
    }

    const errorMessage =
      response?.error?.message ||
      (typeof response?.error === 'string' ? response.error : undefined) ||
      response?.['Error fetching environments list'];

    return {
      environments: [],
      error: errorMessage
    };
  }

  static async listPipelines(
    projectId: string,
    regionId: string,
    composerEnvironment: string
  ): Promise<IListPipelinesResponse> {
    const params = new URLSearchParams({
      project_id: projectId,
      region_id: regionId,
      composer_environment: composerEnvironment
    });
    return workflowFetch<IListPipelinesResponse>(
      `api/workflow-orchestration/pipelines?${params.toString()}`,
      { method: 'GET' }
    );
  }

  static async executePipelineAction(
    payload: IPipelineActionPayload
  ): Promise<IPipelineActionResponse> {
    return workflowFetch<IPipelineActionResponse>(
      'api/workflow-orchestration/pipeline-action',
      {
        method: 'POST',
        body: JSON.stringify(payload)
      }
    );
  }

  static async getPipelineContent(
    fileName: string
  ): Promise<IGetPipelineContentResponse> {
    const params = new URLSearchParams({ file_name: fileName });
    return workflowFetch<IGetPipelineContentResponse>(
      `api/workflow-orchestration/pipeline-content?${params.toString()}`,
      { method: 'GET' }
    );
  }

  static async savePipelineContent(
    fileName: string,
    pipeline: IPipelineDocument
  ): Promise<ISavePipelineContentResponse> {
    return workflowFetch<ISavePipelineContentResponse>(
      'api/workflow-orchestration/pipeline-content',
      {
        method: 'POST',
        body: JSON.stringify({ fileName, pipeline })
      }
    );
  }

  static async deletePipeline(
    fileName: string
  ): Promise<IDeletePipelineResponse> {
    return workflowFetch<IDeletePipelineResponse>(
      'api/workflow-orchestration/delete-pipeline',
      {
        method: 'POST',
        body: JSON.stringify({ fileName })
      }
    );
  }
}
