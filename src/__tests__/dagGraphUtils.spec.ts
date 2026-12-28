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

import { IPipelineDocument } from '../workflows/types/WorkflowTypes';
import {
  SCHEDULE_NODE_ID,
  addDependencyEdge,
  pipelineToDagGraph,
  removeDependencyEdge,
  updateTaskMetadata,
  wouldCreateCycle
} from '../workflows/utils/DagGraphUtils';

const samplePipeline = (): IPipelineDocument => ({
  pipelineId: 'test-aditee',
  description: '',
  runner: 'airflow',
  owner: 'data-eng',
  modelVersion: '1.0',
  defaults: {},
  triggers: [
    {
      schedule: {
        interval: '0 2 * * *',
        timezone: 'UTC',
        startTime: '2025-11-01T00:00:00',
        endTime: '2026-12-01T00:00:00'
      }
    }
  ],
  actions: [
    {
      actionKey: 'bigquery',
      taskType: 'bigquery_sql',
      name: 'new_bq_sql_1',
      dependsOn: [],
      config: { name: 'new_bq_sql_1', query: 'SELECT 1;' }
    },
    {
      actionKey: 'pyspark',
      taskType: 'pyspark',
      name: 'spark_job',
      dependsOn: ['new_bq_sql_1'],
      config: {
        name: 'spark_job',
        dependsOn: ['new_bq_sql_1'],
        mainFilePath: 'scripts/job.py'
      }
    }
  ]
});

describe('DagGraphUtils', () => {
  it('builds schedule node only for empty pipeline', () => {
    const empty = { ...samplePipeline(), actions: [] };
    const { nodes, edges } = pipelineToDagGraph(empty);
    expect(nodes).toHaveLength(1);
    expect(nodes[0].id).toBe(SCHEDULE_NODE_ID);
    expect(edges).toHaveLength(0);
  });

  it('builds hierarchical nodes, edges, and footer labels', () => {
    const { nodes, edges } = pipelineToDagGraph(samplePipeline());
    expect(nodes.map(n => n.id)).toEqual([
      SCHEDULE_NODE_ID,
      'new_bq_sql_1',
      'spark_job'
    ]);
    expect(nodes[1].position.y).toBeLessThan(nodes[2].position.y);
    expect((nodes[1].data as any).footerLabel).toBe('inline script');
    expect((nodes[2].data as any).footerLabel).toBe('scripts/job.py');
    expect(edges).toEqual([
      {
        id: `${SCHEDULE_NODE_ID}->new_bq_sql_1`,
        source: SCHEDULE_NODE_ID,
        target: 'new_bq_sql_1'
      },
      {
        id: 'new_bq_sql_1->spark_job',
        source: 'new_bq_sql_1',
        target: 'spark_job'
      }
    ]);
  });

  it('detects cycles and blocks invalid edges', () => {
    const doc = samplePipeline();
    expect(wouldCreateCycle(doc.actions, 'new_bq_sql_1', 'new_bq_sql_1')).toBe(
      true
    );
    expect(wouldCreateCycle(doc.actions, 'spark_job', 'new_bq_sql_1')).toBe(
      true
    );
    expect(addDependencyEdge(doc, 'spark_job', 'new_bq_sql_1')).toBeNull();
    expect(addDependencyEdge(doc, 'new_bq_sql_1', 'spark_job')).toBeNull();
    expect(addDependencyEdge(doc, SCHEDULE_NODE_ID, 'new_bq_sql_1')).toBeNull();
  });

  it('adds, removes dependencies and cascades renames with configUpdates', () => {
    const doc: IPipelineDocument = {
      ...samplePipeline(),
      actions: [
        ...samplePipeline().actions,
        {
          actionKey: 'dbt',
          taskType: 'dbt',
          name: 'dbt_step',
          dependsOn: [],
          config: { name: 'dbt_step' }
        }
      ]
    };
    const linked = addDependencyEdge(doc, 'spark_job', 'dbt_step')!;
    expect(linked.actions[2].dependsOn).toEqual(['spark_job']);

    const renamed = updateTaskMetadata(linked, 'spark_job', {
      name: 'spark_step_renamed',
      configUpdates: { region: 'us-central1' }
    });
    expect(renamed.actions[1].name).toBe('spark_step_renamed');
    expect(renamed.actions[1].config.region).toBe('us-central1');
    expect(renamed.actions[2].dependsOn).toEqual(['spark_step_renamed']);

    const unlinked = removeDependencyEdge(
      renamed,
      'spark_step_renamed',
      'dbt_step'
    );
    expect(unlinked.actions[2].dependsOn).toEqual([]);
  });
});
