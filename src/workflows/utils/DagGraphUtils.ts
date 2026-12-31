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
  DagTaskType,
  IDagGraphEdge,
  IDagGraphNode,
  IKeyValuePair,
  IPipelineAction,
  IPipelineDocument,
  IPipelineScheduleConfig
} from '../types/WorkflowTypes';

const FORBIDDEN_RECORD_KEYS = new Set([
  '__proto__',
  'constructor',
  'prototype'
]);

export const SCHEDULE_NODE_ID = '__schedule_trigger__';
const VERTICAL_GAP = 165;
const HORIZONTAL_GAP = 310;

export const TASK_TYPE_LABELS: Record<
  DagTaskType,
  { subtitle: string; drawerTitle: string }
> = {
  bigquery_sql: {
    subtitle: 'BigQuery SQL script',
    drawerTitle: 'Execute BigQuery SQL script'
  },
  spark_sql: {
    subtitle: 'Spark SQL script',
    drawerTitle: 'Execute Spark SQL script'
  },
  notebook_spark: {
    subtitle: 'Notebook on Spark',
    drawerTitle: 'Execute notebook on Spark'
  },
  pyspark: {
    subtitle: 'PySpark script',
    drawerTitle: 'Execute PySpark script'
  },
  python_airflow: {
    subtitle: 'Python script on Managed Airflow',
    drawerTitle: 'Execute Python script on Managed Airflow'
  },
  dbt: { subtitle: 'DBT pipeline', drawerTitle: 'Execute DBT pipeline' },
  dataform: {
    subtitle: 'Dataform pipeline',
    drawerTitle: 'Execute Dataform pipeline'
  },
  bigquery_dts: {
    subtitle: 'BigQuery Data Transfer',
    drawerTitle: 'Execute BigQuery Data Transfer task'
  },
  custom: { subtitle: 'Custom task', drawerTitle: 'Task Properties' }
};

export function getTaskFooterSummary(action: IPipelineAction): string {
  const cfg = action.config || {};
  if (
    typeof cfg.query === 'string' ||
    typeof cfg.sql === 'string' ||
    typeof cfg.query?.inline === 'string'
  ) {
    return 'inline script';
  }
  const path = [
    cfg.sqlFilePath,
    cfg.query?.path,
    cfg.mainFilePath,
    cfg.notebookPath,
    cfg.scriptPath,
    cfg.projectDirectoryPath,
    cfg.transferConfigId,
    cfg.dataform?.dataform?.localWorker?.projectDirectoryPath
  ].find(v => typeof v === 'string' && v.trim().length > 0);
  return path ? path.trim() : action.actionKey;
}

export function extractScheduleConfig(
  pipeline: IPipelineDocument
): IPipelineScheduleConfig {
  const schedule = pipeline.triggers?.[0]?.schedule;
  return schedule ? { ...schedule } : {};
}

export function pipelineToDagGraph(pipeline: IPipelineDocument): {
  nodes: IDagGraphNode[];
  edges: IDagGraphEdge[];
} {
  const scheduleNode: IDagGraphNode = {
    id: SCHEDULE_NODE_ID,
    type: 'scheduleTrigger',
    position: { x: 0, y: 30 },
    data: { kind: 'schedule', schedule: extractScheduleConfig(pipeline) }
  };
  const actions = pipeline.actions || [];
  const byName = new Map(actions.map(a => [a.name, a]));
  const depthMemo = new Map<string, number>();
  const visiting = new Set<string>();

  const computeDepth = (name: string): number => {
    if (depthMemo.has(name)) {
      return depthMemo.get(name)!;
    }
    if (visiting.has(name)) {
      return 0;
    }
    visiting.add(name);
    const deps = (byName.get(name)?.dependsOn || []).filter(d => byName.has(d));
    const depth =
      deps.length === 0 ? 0 : 1 + Math.max(...deps.map(computeDepth));
    visiting.delete(name);
    depthMemo.set(name, depth);
    return depth;
  };

  const levels = new Map<number, IPipelineAction[]>();
  actions.forEach(action => {
    const level = computeDepth(action.name);
    levels.set(level, [...(levels.get(level) || []), action]);
  });

  const taskNodes: IDagGraphNode[] = [];
  const edges: IDagGraphEdge[] = [];
  Array.from(levels.keys())
    .sort((a, b) => a - b)
    .forEach(level => {
      const row = levels.get(level) || [];
      const rowOffset = ((row.length - 1) * HORIZONTAL_GAP) / 2;
      row.forEach((action, idx) => {
        const meta =
          TASK_TYPE_LABELS[action.taskType] || TASK_TYPE_LABELS.custom;
        taskNodes.push({
          id: action.name,
          type: 'taskNode',
          position: {
            x: idx * HORIZONTAL_GAP - rowOffset,
            y: 30 + (level + 1) * VERTICAL_GAP
          },
          data: {
            kind: 'task',
            action,
            subtitle: meta.subtitle,
            footerLabel: getTaskFooterSummary(action)
          }
        });
        const deps = (action.dependsOn || []).filter(d => byName.has(d));
        const sources = deps.length === 0 ? [SCHEDULE_NODE_ID] : deps;
        sources.forEach(source =>
          edges.push({
            id: `${source}->${action.name}`,
            source,
            target: action.name
          })
        );
      });
    });

  return { nodes: [scheduleNode, ...taskNodes], edges };
}

export function wouldCreateCycle(
  actions: IPipelineAction[],
  sourceTask: string,
  targetTask: string
): boolean {
  if (sourceTask === targetTask) {
    return true;
  }
  const depsByTask = new Map(actions.map(a => [a.name, a.dependsOn || []]));
  const visited = new Set<string>();
  const stack = [sourceTask];
  while (stack.length > 0) {
    const curr = stack.pop()!;
    if (curr === targetTask) {
      return true;
    }
    if (!visited.has(curr)) {
      visited.add(curr);
      (depsByTask.get(curr) || []).forEach(
        u => !visited.has(u) && stack.push(u)
      );
    }
  }
  return false;
}

export function addDependencyEdge(
  pipeline: IPipelineDocument,
  sourceId: string,
  targetId: string
): IPipelineDocument | null {
  if (
    !sourceId ||
    !targetId ||
    sourceId === SCHEDULE_NODE_ID ||
    targetId === SCHEDULE_NODE_ID
  ) {
    return null;
  }
  const actions = pipeline.actions || [];
  const target = actions.find(a => a.name === targetId);
  if (
    !actions.some(a => a.name === sourceId) ||
    !target ||
    target.dependsOn.includes(sourceId) ||
    wouldCreateCycle(actions, sourceId, targetId)
  ) {
    return null;
  }
  return {
    ...pipeline,
    actions: actions.map(a => {
      if (a.name !== targetId) {
        return a;
      }
      const nextDeps = [...a.dependsOn, sourceId];
      return {
        ...a,
        dependsOn: nextDeps,
        config: { ...a.config, dependsOn: nextDeps }
      };
    })
  };
}

export function removeDependencyEdge(
  pipeline: IPipelineDocument,
  sourceId: string,
  targetId: string
): IPipelineDocument {
  if (sourceId === SCHEDULE_NODE_ID) {
    return pipeline;
  }
  return {
    ...pipeline,
    actions: (pipeline.actions || []).map(a => {
      if (a.name !== targetId) {
        return a;
      }
      const nextDeps = a.dependsOn.filter(d => d !== sourceId);
      const nextConfig: Record<string, any> = { ...a.config };
      if (nextDeps.length > 0) {
        nextConfig.dependsOn = nextDeps;
      } else {
        delete nextConfig.dependsOn;
      }
      return { ...a, dependsOn: nextDeps, config: nextConfig };
    })
  };
}

export function updateTaskMetadata(
  pipeline: IPipelineDocument,
  oldName: string,
  updates: {
    name?: string;
    dependsOn?: string[];
    configUpdates?: Record<string, any>;
  }
): IPipelineDocument {
  const nextName = updates.name !== undefined ? updates.name.trim() : oldName;
  const renamed = Boolean(nextName && nextName !== oldName);
  return {
    ...pipeline,
    actions: (pipeline.actions || []).map(a => {
      if (a.name === oldName) {
        const finalName = nextName || oldName;
        const finalDeps =
          updates.dependsOn !== undefined
            ? updates.dependsOn.filter(d => d !== finalName)
            : a.dependsOn;
        const nextConfig: Record<string, any> = {
          ...a.config,
          ...(updates.configUpdates || {}),
          name: finalName
        };
        Object.keys(nextConfig).forEach(k => {
          if (nextConfig[k] === undefined) {
            delete nextConfig[k];
          }
        });
        if (finalDeps.length > 0) {
          nextConfig.dependsOn = finalDeps;
        } else {
          delete nextConfig.dependsOn;
        }
        return {
          ...a,
          name: finalName,
          dependsOn: finalDeps,
          config: nextConfig
        };
      }
      if (renamed && a.dependsOn.includes(oldName)) {
        const nextDeps = a.dependsOn.map(d => (d === oldName ? nextName : d));
        return {
          ...a,
          dependsOn: nextDeps,
          config: { ...a.config, dependsOn: nextDeps }
        };
      }
      return a;
    })
  };
}

export function recordToPairs(record?: Record<string, any>): IKeyValuePair[] {
  return record && typeof record === 'object'
    ? Object.entries(record).map(([key, v]) => ({
        key,
        value: v === null || v === undefined ? '' : String(v)
      }))
    : [];
}

export function pairsToRecord(
  pairs: IKeyValuePair[]
): Record<string, string> | undefined {
  const out: Record<string, string> = {};
  pairs.forEach(({ key, value }) => {
    const k = key.trim();
    if (k && !FORBIDDEN_RECORD_KEYS.has(k)) {
      out[k] = value;
    }
  });
  return Object.keys(out).length > 0 ? out : undefined;
}

export function generateUniqueTaskName(
  actions: IPipelineAction[],
  prefix: string
): string {
  const used = new Set(actions.map(a => a.name));
  let idx = 1;
  while (used.has(`${prefix}_${idx}`)) {
    idx += 1;
  }
  return `${prefix}_${idx}`;
}

export function addTaskToPipeline(
  pipeline: IPipelineDocument,
  spec: {
    actionKey: string;
    taskType: DagTaskType;
    defaultNamePrefix: string;
    defaultConfig: Record<string, any>;
  }
): { pipeline: IPipelineDocument; taskName: string } {
  const actions = pipeline.actions || [];
  const taskName = generateUniqueTaskName(actions, spec.defaultNamePrefix);
  const newAction: IPipelineAction = {
    actionKey: spec.actionKey,
    taskType: spec.taskType,
    name: taskName,
    dependsOn: [],
    config: { ...spec.defaultConfig, name: taskName }
  };
  return {
    pipeline: { ...pipeline, actions: [...actions, newAction] },
    taskName
  };
}
