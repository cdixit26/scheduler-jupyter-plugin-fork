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

import {
  TASK_TYPE_DEFINITIONS,
  TASK_TYPE_FORM_MAP,
  filterTaskTypes,
  getTaskTypeDefinition
} from '../workflows/components/dag/taskTypes/TaskTypeRegistry';
import { IPipelineDocument } from '../workflows/types/WorkflowTypes';
import {
  addTaskToPipeline,
  generateUniqueTaskName,
  getTaskFooterSummary,
  pairsToRecord,
  recordToPairs,
  updateTaskMetadata
} from '../workflows/utils/DagGraphUtils';

const baseDoc = (): IPipelineDocument => ({
  pipelineId: 'demo',
  description: '',
  runner: 'airflow',
  owner: 'eng',
  modelVersion: '1.0',
  defaults: {},
  triggers: [],
  actions: [
    {
      actionKey: 'bigquery',
      taskType: 'bigquery_sql',
      name: 'new_bq_sql_1',
      dependsOn: [],
      config: { name: 'new_bq_sql_1', query: 'SELECT 1;' }
    }
  ]
});

describe('TaskTypeRegistry & TaskProperties helpers', () => {
  it('exposes all 8 unique task definitions and BigQuery form mapping', () => {
    expect(TASK_TYPE_DEFINITIONS).toHaveLength(8);
    expect(new Set(TASK_TYPE_DEFINITIONS.map(d => d.taskType)).size).toBe(8);
    expect(new Set(TASK_TYPE_DEFINITIONS.map(d => d.actionKey)).size).toBe(8);
    expect(TASK_TYPE_FORM_MAP).toEqual({});
    expect(getTaskTypeDefinition('spark_sql')?.actionKey).toBe('sparkSql');
    expect(filterTaskTypes('dataproc').map(d => d.taskType)).toEqual([
      'spark_sql',
      'notebook_spark',
      'pyspark'
    ]);
    expect(filterTaskTypes('  ').length).toBe(8);
  });

  it('generates unique names and adds tasks without mutating existing actions', () => {
    const doc = baseDoc();
    expect(generateUniqueTaskName(doc.actions, 'new_bq_sql')).toBe(
      'new_bq_sql_2'
    );
    const bqDef = getTaskTypeDefinition('bigquery_sql')!;
    const { pipeline, taskName } = addTaskToPipeline(doc, bqDef);
    expect(taskName).toBe('new_bq_sql_2');
    expect(pipeline.actions).toHaveLength(2);
    expect(pipeline.actions[1].config.query).toBe('SELECT 1;');
  });

  it('round-trips key-value pairs safely and strips prototype pollution keys', () => {
    const pairs = recordToPairs({ env: 'prod', empty: null });
    expect(pairs).toEqual([
      { key: 'env', value: 'prod' },
      { key: 'empty', value: '' }
    ]);
    expect(
      pairsToRecord([
        { key: '  env ', value: 'prod' },
        { key: '  ', value: 'ignored' },
        { key: '__proto__', value: 'bad' },
        { key: 'constructor', value: 'bad' }
      ])
    ).toEqual({ env: 'prod' });
    expect(pairsToRecord([{ key: ' ', value: 'x' }])).toBeUndefined();
  });

  it('strips undefined config keys and resolves object query / dts summaries', () => {
    const updated = updateTaskMetadata(baseDoc(), 'new_bq_sql_1', {
      configUpdates: { location: undefined, triggerRule: 'all_done' }
    });
    expect('location' in updated.actions[0].config).toBe(false);
    expect(updated.actions[0].config.triggerRule).toBe('all_done');
    expect(
      getTaskFooterSummary({
        actionKey: 'sql',
        taskType: 'spark_sql',
        name: 's1',
        dependsOn: [],
        config: { query: { inline: 'SELECT 1' } }
      })
    ).toBe('inline script');
    expect(
      getTaskFooterSummary({
        actionKey: 'dts',
        taskType: 'bigquery_dts',
        name: 'd1',
        dependsOn: [],
        config: { transferConfigId: 'cfg-123' }
      })
    ).toBe('cfg-123');
  });
});
