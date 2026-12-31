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
import { Handle, NodeProps, Position } from 'reactflow';
import AccessTimeOutlinedIcon from '@mui/icons-material/AccessTimeOutlined';
import AccountTreeOutlinedIcon from '@mui/icons-material/AccountTreeOutlined';
import AutoAwesomeOutlinedIcon from '@mui/icons-material/AutoAwesomeOutlined';
import CodeIcon from '@mui/icons-material/Code';
import MenuBookOutlinedIcon from '@mui/icons-material/MenuBookOutlined';
import SearchIcon from '@mui/icons-material/Search';
import SyncAltIcon from '@mui/icons-material/SyncAlt';
import {
  DagTaskType,
  IScheduleNodeData,
  ITaskNodeData
} from '../../types/WorkflowTypes';

export function renderTaskIcon(taskType: DagTaskType): React.ReactElement {
  switch (taskType) {
    case 'bigquery_sql':
      return <SearchIcon fontSize="small" />;
    case 'spark_sql':
      return <AutoAwesomeOutlinedIcon fontSize="small" />;
    case 'notebook_spark':
      return <MenuBookOutlinedIcon fontSize="small" />;
    case 'pyspark':
    case 'python_airflow':
      return <CodeIcon fontSize="small" />;
    case 'dbt':
    case 'dataform':
      return <AccountTreeOutlinedIcon fontSize="small" />;
    default:
      return <SyncAltIcon fontSize="small" />;
  }
}

export const ScheduleTriggerNode: React.FC<NodeProps<IScheduleNodeData>> = ({
  data,
  selected
}) => {
  const s = data.schedule || {};
  return (
    <div
      className={`workflow-dag-schedule-card${
        selected ? ' workflow-dag-card-selected' : ''
      }`}
    >
      <div className="workflow-dag-schedule-header">
        <AccessTimeOutlinedIcon fontSize="small" />
        <span>Schedule trigger</span>
      </div>
      <div className="workflow-dag-schedule-meta">
        <div>Schedule interval: {s.interval || 'Not set'}</div>
        <div>Timezone: {s.timezone || 'UTC'}</div>
        <div>Start: {s.startTime || '—'}</div>
        <div>End: {s.endTime || '—'}</div>
      </div>
      <Handle
        type="source"
        position={Position.Bottom}
        className="workflow-dag-handle"
      />
    </div>
  );
};

export const TaskNode: React.FC<NodeProps<ITaskNodeData>> = ({
  data,
  selected
}) => {
  return (
    <div
      className={`workflow-dag-task-card${
        selected ? ' workflow-dag-card-selected' : ''
      }`}
    >
      <Handle
        type="target"
        position={Position.Top}
        className="workflow-dag-handle"
      />
      <div className="workflow-dag-task-body">
        <span className="workflow-dag-task-icon">
          {renderTaskIcon(data.action.taskType)}
        </span>
        <div className="workflow-dag-task-text">
          <div className="workflow-dag-task-name" title={data.action.name}>
            {data.action.name}
          </div>
          <div className="workflow-dag-task-subtitle">{data.subtitle}</div>
        </div>
      </div>
      <div
        className={`workflow-dag-task-footer${
          selected ? ' workflow-dag-task-footer-selected' : ''
        }`}
        title={data.footerLabel}
      >
        {data.footerLabel}
      </div>
      <Handle
        type="source"
        position={Position.Bottom}
        className="workflow-dag-handle"
      />
    </div>
  );
};

export const DAG_NODE_TYPES = {
  scheduleTrigger: ScheduleTriggerNode,
  taskNode: TaskNode
};
