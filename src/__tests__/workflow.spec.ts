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

import { ServerConnection } from '@jupyterlab/services';
import {
  normalizePipelineId,
  validatePipelineName,
  validateWorkflowIdentifier
} from '../workflows/utils/WorkflowValidation';
import { WorkflowService } from '../workflows/services/WorkflowService';

describe('WorkflowUtils validation helpers', () => {
  it('normalizes optional .yaml and .yml extensions', () => {
    expect(normalizePipelineId('  my-pipe.yaml  ')).toBe('my-pipe');
    expect(normalizePipelineId('my-pipe.yml')).toBe('my-pipe');
    expect(normalizePipelineId('my_pipe_1')).toBe('my_pipe_1');
  });

  it('validates pipeline names safely', () => {
    expect(validatePipelineName('')).toBe('Pipeline name is required.');
    expect(validatePipelineName('deployment')).toBe(
      "'deployment' is reserved for deployment.yaml."
    );
    expect(validatePipelineName('deployment.yaml')).toBe(
      "'deployment' is reserved for deployment.yaml."
    );
    expect(validatePipelineName('../escape')).not.toBe('');
    expect(validatePipelineName('-leading-dash')).not.toBe('');
    expect(validatePipelineName('valid_pipe-1')).toBe('');
    expect(validatePipelineName('valid-pipe.yaml')).toBe('');
  });

  it('validates workflow identifiers', () => {
    expect(validateWorkflowIdentifier('', 'Environment ID')).toBe(
      'Environment ID is required.'
    );
    expect(validateWorkflowIdentifier('dev env', 'Environment ID')).toContain(
      'Environment ID must start with'
    );
    expect(validateWorkflowIdentifier('prod_1', 'Environment ID')).toBe('');
  });
});

describe('WorkflowService', () => {
  const mockMakeRequest = jest.spyOn(ServerConnection, 'makeRequest');

  beforeEach(() => {
    mockMakeRequest.mockReset();
  });

  it('normalizes HTTP 400 error responses cleanly', async () => {
    mockMakeRequest.mockResolvedValue({
      ok: false,
      status: 400,
      text: async () =>
        JSON.stringify({
          success: false,
          error: "Pipeline file 'demo.yaml' already exists."
        })
    } as unknown as Response);

    const res = await WorkflowService.createPipeline('demo');
    expect(res.success).toBe(false);
    expect(res.status_code).toBe(400);
    expect(res.error).toBe("Pipeline file 'demo.yaml' already exists.");
  });

  it('returns environments and surfaces API errors in listComposerEnvironments', async () => {
    mockMakeRequest.mockResolvedValueOnce({
      ok: true,
      status: 200,
      text: async () =>
        JSON.stringify([{ name: 'env-1', label: 'env-1', state: 'RUNNING' }])
    } as unknown as Response);

    const okResult = await WorkflowService.listComposerEnvironments(
      'my-proj',
      'us-central1'
    );
    expect(okResult.error).toBeUndefined();
    expect(okResult.environments).toEqual([
      { name: 'env-1', label: 'env-1', state: 'RUNNING' }
    ]);

    mockMakeRequest.mockResolvedValueOnce({
      ok: true,
      status: 200,
      text: async () =>
        JSON.stringify({
          error: { code: 403, message: 'Cloud Composer API is disabled.' }
        })
    } as unknown as Response);

    const errResult = await WorkflowService.listComposerEnvironments(
      'my-proj',
      'us-central1'
    );
    expect(errResult.environments).toEqual([]);
    expect(errResult.error).toBe('Cloud Composer API is disabled.');
  });

  it('skips network request when project or region is missing', async () => {
    const res = await WorkflowService.listComposerEnvironments(
      '',
      'us-central1'
    );
    expect(res.environments).toEqual([]);
    expect(mockMakeRequest).not.toHaveBeenCalled();
  });

  it('calls pipeline content get, save, and delete endpoints', async () => {
    const sampleDoc = {
      pipelineId: 'demo',
      description: '',
      runner: 'airflow',
      owner: 'eng',
      modelVersion: '1.0',
      defaults: {},
      triggers: [],
      actions: []
    };
    mockMakeRequest.mockResolvedValue({
      ok: true,
      status: 200,
      text: async () => JSON.stringify({ success: true, pipeline: sampleDoc })
    } as unknown as Response);

    const getRes = await WorkflowService.getPipelineContent('demo.yaml');
    expect(getRes.success).toBe(true);
    expect(mockMakeRequest.mock.calls[0][0]).toContain(
      'api/workflow-orchestration/pipeline-content?file_name=demo.yaml'
    );

    const saveRes = await WorkflowService.savePipelineContent(
      'demo.yaml',
      sampleDoc
    );
    expect(saveRes.success).toBe(true);

    const delRes = await WorkflowService.deletePipeline('demo.yaml');
    expect(delRes.success).toBe(true);
  });
});
