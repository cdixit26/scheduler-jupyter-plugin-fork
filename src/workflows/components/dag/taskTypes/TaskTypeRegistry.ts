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

import React from 'react';
import { DagTaskType, ITaskTypeFormProps } from '../../../types/WorkflowTypes';

export interface ITaskTypeDefinition {
  taskType: DagTaskType;
  actionKey: string;
  label: string;
  subtitle: string;
  drawerTitle: string;
  runtime: string;
  defaultNamePrefix: string;
  defaultConfig: Record<string, any>;
}

const makeDef = (
  taskType: DagTaskType,
  actionKey: string,
  subtitle: string,
  runtime: string,
  defaultNamePrefix: string,
  defaultConfig: Record<string, any> = {},
  drawerTitle = `Execute ${subtitle}`
): ITaskTypeDefinition => ({
  taskType,
  actionKey,
  label: `Execute ${subtitle}`,
  subtitle,
  drawerTitle,
  runtime,
  defaultNamePrefix,
  defaultConfig
});

export const TASK_TYPE_DEFINITIONS: readonly ITaskTypeDefinition[] = [
  makeDef(
    'bigquery_sql',
    'bigquery',
    'BigQuery SQL script',
    'BigQuery',
    'new_bq_sql',
    { query: 'SELECT 1;' }
  ),
  makeDef(
    'spark_sql',
    'sparkSql',
    'Spark SQL script',
    'Dataproc Serverless',
    'new_spark_sql'
  ),
  makeDef(
    'notebook_spark',
    'notebook',
    'notebook on Spark',
    'Dataproc Serverless',
    'new_notebook'
  ),
  makeDef('pyspark', 'pyspark', 'PySpark script', 'Dataproc', 'new_pyspark'),
  makeDef(
    'python_airflow',
    'python',
    'Python script on Managed Airflow',
    'Cloud Composer',
    'new_python'
  ),
  makeDef('dbt', 'dbt', 'DBT pipeline', 'DBT', 'new_dbt'),
  makeDef(
    'dataform',
    'dataform',
    'Dataform pipeline',
    'Dataform',
    'new_dataform'
  ),
  makeDef(
    'bigquery_dts',
    'dts',
    'BigQuery Data Transfer task',
    'BigQuery DTS',
    'new_bq_dts'
  )
];

export const TASK_TYPE_FORM_MAP: Partial<
  Record<DagTaskType, React.FC<ITaskTypeFormProps>>
> = {};

export function getTaskTypeDefinition(
  taskType: DagTaskType
): ITaskTypeDefinition | undefined {
  return TASK_TYPE_DEFINITIONS.find(def => def.taskType === taskType);
}

export function filterTaskTypes(query: string): ITaskTypeDefinition[] {
  const q = query.trim().toLowerCase();
  if (!q) {
    return [...TASK_TYPE_DEFINITIONS];
  }
  return TASK_TYPE_DEFINITIONS.filter(def =>
    [def.label, def.subtitle, def.runtime, def.taskType].some(s =>
      s.toLowerCase().includes(q)
    )
  );
}
