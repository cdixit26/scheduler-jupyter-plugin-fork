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

import React, { useCallback, useEffect, useMemo, useState } from 'react';
import { JupyterLab } from '@jupyterlab/application';
import { IThemeManager, Notification } from '@jupyterlab/apputils';
import ReactFlow, {
  Background,
  BackgroundVariant,
  Connection,
  Edge,
  MarkerType,
  Node,
  ReactFlowProvider,
  useReactFlow
} from 'reactflow';
import 'reactflow/dist/style.css';
import {
  Alert,
  Button,
  Chip,
  CircularProgress,
  Dialog,
  DialogActions,
  DialogContent,
  DialogContentText,
  DialogTitle,
  FormControlLabel,
  IconButton,
  Menu,
  MenuItem,
  Radio,
  RadioGroup,
  TextField
} from '@mui/material';
import AddIcon from '@mui/icons-material/Add';
import CloseIcon from '@mui/icons-material/Close';
import KeyboardArrowDownIcon from '@mui/icons-material/KeyboardArrowDown';
import MoreHorizIcon from '@mui/icons-material/MoreHoriz';
import RefreshIcon from '@mui/icons-material/Refresh';
import SettingsOutlinedIcon from '@mui/icons-material/SettingsOutlined';
import ZoomInIcon from '@mui/icons-material/ZoomIn';
import ZoomOutIcon from '@mui/icons-material/ZoomOut';
import { SchedulerWidget } from '../../../controls/SchedulerWidget';
import { WorkflowService } from '../../services/WorkflowService';
import {
  IPipelineAction,
  IPipelineDocument,
  IPipelineScheduleConfig
} from '../../types/WorkflowTypes';
import {
  SCHEDULE_NODE_ID,
  TASK_TYPE_LABELS,
  addDependencyEdge,
  addTaskToPipeline,
  extractScheduleConfig,
  pipelineToDagGraph,
  removeDependencyEdge,
  updateTaskMetadata,
  wouldCreateCycle
} from '../../utils/DagGraphUtils';
import { AddTaskDialog } from './AddTaskDialog';
import { DAG_NODE_TYPES } from './DagNodes';
import { ITaskTypeDefinition } from './taskTypes/TaskTypeRegistry';

interface IDagEditorProps {
  app: JupyterLab;
  fileName: string;
  onOpenDeploymentConfig: () => void;
  onOpenPipelinesManagement: () => void;
  onPipelineDeleted: () => void;
  onCloseWidget: () => void;
}

const DagEditorInner: React.FC<IDagEditorProps> = ({
  app,
  fileName,
  onOpenDeploymentConfig,
  onOpenPipelinesManagement,
  onPipelineDeleted,
  onCloseWidget
}) => {
  const { zoomIn, zoomOut, fitView } = useReactFlow();
  const [pipeline, setPipeline] = useState<IPipelineDocument | null>(null);
  const [isLoading, setIsLoading] = useState<boolean>(true);
  const [isSaving, setIsSaving] = useState<boolean>(false);
  const [error, setError] = useState<string>('');
  const [zoomPct, setZoomPct] = useState<number>(100);
  const [selectedNodeId, setSelectedNodeId] = useState<string | null>(null);

  const [runAnchor, setRunAnchor] = useState<null | HTMLElement>(null);
  const [moreAnchor, setMoreAnchor] = useState<null | HTMLElement>(null);
  const [addTaskOpen, setAddTaskOpen] = useState<boolean>(false);
  const [deleteConfirmOpen, setDeleteConfirmOpen] = useState<boolean>(false);

  const [scheduleDraft, setScheduleDraft] = useState<IPipelineScheduleConfig>(
    {}
  );
  const [taskNameDraft, setTaskNameDraft] = useState<string>('');
  const [depsDraft, setDepsDraft] = useState<string[]>([]);
  const [timeoutDraft, setTimeoutDraft] = useState<string>('');
  const [regionDraft, setRegionDraft] = useState<string>('');
  const [execAsDraft, setExecAsDraft] = useState<string>('');
  const [destTableDraft, setDestTableDraft] = useState<string>('');
  const [queryModeDraft, setQueryModeDraft] = useState<'inline' | 'file'>(
    'inline'
  );
  const [queryDraft, setQueryDraft] = useState<string>('');
  const [sqlFileDraft, setSqlFileDraft] = useState<string>('');

  const syncDrawerDrafts = useCallback(
    (doc: IPipelineDocument, nodeId: string | null) => {
      if (!nodeId) {
        return;
      }
      if (nodeId === SCHEDULE_NODE_ID) {
        setScheduleDraft(extractScheduleConfig(doc));
        return;
      }
      const act = doc.actions.find(a => a.name === nodeId);
      if (!act) {
        return;
      }
      const cfg = act.config || {};
      setTaskNameDraft(act.name);
      setDepsDraft([...act.dependsOn]);
      setTimeoutDraft(String(cfg.executionTimeout || ''));
      setRegionDraft(String(cfg.location || cfg.region || ''));
      setExecAsDraft(String(cfg.serviceAccount || cfg.executeAs || ''));
      setDestTableDraft(String(cfg.destinationTable || ''));
      const hasFile =
        typeof cfg.sqlFilePath === 'string' && cfg.sqlFilePath.length > 0;
      setQueryModeDraft(hasFile ? 'file' : 'inline');
      setQueryDraft(String(cfg.query ?? cfg.sql ?? ''));
      setSqlFileDraft(String(cfg.sqlFilePath || ''));
    },
    []
  );

  const loadPipeline = useCallback(async () => {
    setIsLoading(true);
    setError('');
    try {
      const resp = await WorkflowService.getPipelineContent(fileName);
      if (resp.success && resp.pipeline) {
        setPipeline(resp.pipeline);
        setSelectedNodeId(prev => {
          if (!prev || prev === SCHEDULE_NODE_ID) {
            return prev;
          }
          const exists = resp.pipeline!.actions.some(a => a.name === prev);
          if (exists) {
            syncDrawerDrafts(resp.pipeline!, prev);
            return prev;
          }
          return null;
        });
      } else {
        setError(resp.error || `Failed to load '${fileName}'.`);
      }
    } catch (err) {
      setError(`Failed to load '${fileName}': ${err}`);
    } finally {
      setIsLoading(false);
    }
  }, [fileName, syncDrawerDrafts]);

  useEffect(() => {
    loadPipeline();
  }, [loadPipeline]);

  const selectedAction: IPipelineAction | undefined = useMemo(() => {
    if (!pipeline || !selectedNodeId || selectedNodeId === SCHEDULE_NODE_ID) {
      return undefined;
    }
    return pipeline.actions.find(a => a.name === selectedNodeId);
  }, [pipeline, selectedNodeId]);

  const persistPipeline = useCallback(
    async (nextDoc: IPipelineDocument, nextSelected?: string | null) => {
      setIsSaving(true);
      try {
        const resp = await WorkflowService.savePipelineContent(
          fileName,
          nextDoc
        );
        if (resp.success && resp.pipeline) {
          setPipeline(resp.pipeline);
          if (nextSelected !== undefined) {
            setSelectedNodeId(nextSelected);
            if (nextSelected) {
              syncDrawerDrafts(resp.pipeline, nextSelected);
            }
          }
          Notification.success(resp.message || 'Pipeline saved.', {
            autoClose: 3000
          });
        } else {
          Notification.error(resp.error || 'Failed to save pipeline.', {
            autoClose: 5000
          });
        }
      } catch (err) {
        Notification.error(`Failed to save pipeline: ${err}`, {
          autoClose: 5000
        });
      } finally {
        setIsSaving(false);
      }
    },
    [fileName, syncDrawerDrafts]
  );

  const graph = useMemo(() => {
    if (!pipeline) {
      return { nodes: [] as Node[], edges: [] as Edge[] };
    }
    const raw = pipelineToDagGraph(pipeline);
    const nodes: Node[] = raw.nodes.map(n => ({
      ...n,
      selected: n.id === selectedNodeId
    }));
    const edges: Edge[] = raw.edges.map(e => ({
      ...e,
      type: 'smoothstep',
      markerEnd: { type: MarkerType.ArrowClosed, color: '#1976d2' },
      style: { stroke: '#1976d2', strokeWidth: 1.5 }
    }));
    return { nodes, edges };
  }, [pipeline, selectedNodeId]);

  const handleConnect = useCallback(
    (conn: Connection) => {
      if (!pipeline || !conn.source || !conn.target) {
        return;
      }
      const updated = addDependencyEdge(pipeline, conn.source, conn.target);
      if (!updated) {
        Notification.warning(
          'Cannot add dependency: duplicate or cyclic connection.',
          { autoClose: 4000 }
        );
        return;
      }
      persistPipeline(updated);
    },
    [pipeline, persistPipeline]
  );

  const handleEdgesDelete = useCallback(
    (deleted: Edge[]) => {
      if (!pipeline) {
        return;
      }
      let nextDoc = pipeline;
      let changed = false;
      deleted.forEach(edge => {
        if (edge.source !== SCHEDULE_NODE_ID) {
          nextDoc = removeDependencyEdge(nextDoc, edge.source, edge.target);
          changed = true;
        }
      });
      if (changed) {
        persistPipeline(nextDoc);
      }
    },
    [pipeline, persistPipeline]
  );

  const handleSaveDrawer = () => {
    if (!pipeline || !selectedNodeId) {
      return;
    }
    if (selectedNodeId === SCHEDULE_NODE_ID) {
      const rest = (pipeline.triggers || []).slice(1);
      const nextDoc: IPipelineDocument = {
        ...pipeline,
        triggers: [
          { ...(pipeline.triggers?.[0] || {}), schedule: scheduleDraft },
          ...rest
        ]
      };
      persistPipeline(nextDoc);
      return;
    }
    if (!selectedAction) {
      return;
    }
    const trimmedName = taskNameDraft.trim();
    if (!trimmedName) {
      Notification.warning('Task Name is required.', { autoClose: 4000 });
      return;
    }
    const configUpdates: Record<string, any> = {
      executionTimeout: timeoutDraft.trim() || undefined,
      location: regionDraft.trim() || undefined,
      serviceAccount: execAsDraft.trim() || undefined
    };
    if (selectedAction.taskType === 'bigquery_sql') {
      configUpdates.destinationTable = destTableDraft.trim() || undefined;
      if (queryModeDraft === 'inline') {
        configUpdates.query = queryDraft;
        configUpdates.sqlFilePath = undefined;
      } else {
        configUpdates.sqlFilePath = sqlFileDraft.trim();
        configUpdates.query = undefined;
        configUpdates.sql = undefined;
      }
    }
    const nextDoc = updateTaskMetadata(pipeline, selectedAction.name, {
      name: trimmedName,
      dependsOn: depsDraft,
      configUpdates
    });
    persistPipeline(nextDoc, trimmedName);
  };

  const handleConfirmDelete = async () => {
    setDeleteConfirmOpen(false);
    try {
      const resp = await WorkflowService.deletePipeline(fileName);
      if (resp.success) {
        Notification.success(resp.message || `'${fileName}' deleted.`, {
          autoClose: 4000
        });
        onPipelineDeleted();
        onCloseWidget();
      } else {
        Notification.error(resp.error || `Failed to delete '${fileName}'.`, {
          autoClose: 5000
        });
      }
    } catch (err) {
      Notification.error(`Failed to delete '${fileName}': ${err}`, {
        autoClose: 5000
      });
    }
  };

  const handleSelectTaskType = (def: ITaskTypeDefinition) => {
    setAddTaskOpen(false);
    if (!pipeline) {
      return;
    }
    const { pipeline: nextDoc, taskName } = addTaskToPipeline(pipeline, def);
    persistPipeline(nextDoc, taskName);
  };

  const notifyInfo = (msg: string) =>
    Notification.info(msg, { autoClose: 3000 });

  const availableDeps = useMemo(() => {
    if (!pipeline || !selectedAction) {
      return [];
    }
    return pipeline.actions
      .filter(
        a =>
          a.name !== selectedAction.name &&
          !depsDraft.includes(a.name) &&
          !wouldCreateCycle(pipeline.actions, a.name, selectedAction.name)
      )
      .map(a => a.name);
  }, [pipeline, selectedAction, depsDraft]);

  return (
    <div className="workflow-dag-root">
      <div className="workflow-dag-toolbar">
        <div className="workflow-dag-toolbar-left">
          <button
            type="button"
            className="workflow-dag-toolbar-btn"
            disabled={!pipeline || isSaving}
            onClick={() => setAddTaskOpen(true)}
          >
            <AddIcon fontSize="small" />
            <span>Add task</span>
          </button>
          <button
            type="button"
            className="workflow-dag-toolbar-btn"
            onClick={() => notifyInfo('Pipeline settings coming in next step.')}
          >
            <SettingsOutlinedIcon fontSize="small" />
            <span>Pipeline settings</span>
          </button>
          <span className="workflow-dag-divider" />
          <span className="workflow-dag-zoom-label">{zoomPct}%</span>
          <IconButton
            size="small"
            aria-label="Zoom in"
            onClick={() => zoomIn()}
          >
            <ZoomInIcon fontSize="small" />
          </IconButton>
          <IconButton
            size="small"
            aria-label="Zoom out"
            onClick={() => zoomOut()}
          >
            <ZoomOutIcon fontSize="small" />
          </IconButton>
          <IconButton
            size="small"
            aria-label="Refresh DAG"
            onClick={() => {
              loadPipeline();
              fitView({ padding: 0.25 });
            }}
          >
            <RefreshIcon fontSize="small" />
          </IconButton>
        </div>

        <div className="workflow-dag-toolbar-right">
          <div className="workflow-dag-split-btn">
            <button
              type="button"
              className="workflow-dag-split-main"
              onClick={() =>
                notifyInfo('Run pipeline flow coming in next step.')
              }
            >
              Run pipeline
            </button>
            <button
              type="button"
              aria-label="Pipeline run options"
              className="workflow-dag-split-caret"
              onClick={e => setRunAnchor(e.currentTarget)}
            >
              <KeyboardArrowDownIcon fontSize="small" />
            </button>
          </div>
          <IconButton
            size="small"
            aria-label="More pipeline actions"
            onClick={e => setMoreAnchor(e.currentTarget)}
          >
            <MoreHorizIcon fontSize="small" />
          </IconButton>
        </div>
      </div>

      <Menu
        anchorEl={runAnchor}
        open={Boolean(runAnchor)}
        onClose={() => setRunAnchor(null)}
      >
        <MenuItem
          onClick={() => {
            setRunAnchor(null);
            notifyInfo('Schedule pipeline flow coming in next step.');
          }}
        >
          Schedule pipeline
        </MenuItem>
      </Menu>

      <Menu
        anchorEl={moreAnchor}
        open={Boolean(moreAnchor)}
        onClose={() => setMoreAnchor(null)}
      >
        <MenuItem
          onClick={() => {
            setMoreAnchor(null);
            app.commands.execute('docmanager:open', { path: fileName });
          }}
        >
          View source code
        </MenuItem>
        <MenuItem
          onClick={() => {
            setMoreAnchor(null);
            onOpenDeploymentConfig();
          }}
        >
          Configure deployment
        </MenuItem>
        <MenuItem
          onClick={() => {
            setMoreAnchor(null);
            onOpenPipelinesManagement();
          }}
        >
          Pipelines management
        </MenuItem>
        <MenuItem
          onClick={() => {
            setMoreAnchor(null);
            setDeleteConfirmOpen(true);
          }}
        >
          Remove pipeline
        </MenuItem>
      </Menu>

      <div className="workflow-dag-workspace">
        <div className="workflow-dag-canvas-wrap">
          {isLoading ? (
            <div className="workflow-center-state">
              <CircularProgress size={24} />
              <span>Loading pipeline DAG...</span>
            </div>
          ) : error ? (
            <div className="workflow-api-error-container">
              <Alert severity="error">{error}</Alert>
              <Button variant="outlined" size="small" onClick={loadPipeline}>
                Retry
              </Button>
            </div>
          ) : (
            <ReactFlow
              nodes={graph.nodes}
              edges={graph.edges}
              nodeTypes={DAG_NODE_TYPES}
              fitView
              fitViewOptions={{ padding: 0.28 }}
              onMove={(_, vp) => setZoomPct(Math.round(vp.zoom * 100))}
              onNodeClick={(_, node) => {
                setSelectedNodeId(node.id);
                if (pipeline) {
                  syncDrawerDrafts(pipeline, node.id);
                }
              }}
              onPaneClick={() => setSelectedNodeId(null)}
              onConnect={handleConnect}
              onEdgesDelete={handleEdgesDelete}
            >
              <Background
                variant={BackgroundVariant.Lines}
                gap={20}
                color="var(--jp-border-color3, #e5e7eb)"
              />
            </ReactFlow>
          )}
        </div>

        {selectedNodeId && pipeline && (
          <div className="workflow-dag-drawer">
            <div className="workflow-dag-drawer-header">
              <span>
                {selectedNodeId === SCHEDULE_NODE_ID
                  ? 'Schedule trigger'
                  : TASK_TYPE_LABELS[selectedAction?.taskType || 'custom']
                      .drawerTitle}
              </span>
              <IconButton
                size="small"
                aria-label="Close properties panel"
                onClick={() => setSelectedNodeId(null)}
              >
                <CloseIcon fontSize="small" />
              </IconButton>
            </div>

            <div className="workflow-dag-drawer-body">
              {selectedNodeId === SCHEDULE_NODE_ID ? (
                <>
                  {(
                    [
                      ['interval', 'Schedule Interval'],
                      ['timezone', 'Timezone'],
                      ['startTime', 'Start Time'],
                      ['endTime', 'End Time']
                    ] as Array<[keyof IPipelineScheduleConfig, string]>
                  ).map(([key, label]) => (
                    <TextField
                      key={String(key)}
                      fullWidth
                      size="small"
                      label={label}
                      value={scheduleDraft[key] || ''}
                      onChange={e =>
                        setScheduleDraft(p => ({ ...p, [key]: e.target.value }))
                      }
                    />
                  ))}
                </>
              ) : (
                <>
                  <TextField
                    fullWidth
                    size="small"
                    label="Task Name*"
                    value={taskNameDraft}
                    onChange={e => setTaskNameDraft(e.target.value)}
                  />
                  <div>
                    <div className="workflow-section-title">Runs After</div>
                    <div className="workflow-dag-chips-box">
                      {depsDraft.map(dep => (
                        <Chip
                          key={dep}
                          size="small"
                          label={dep}
                          onDelete={() =>
                            setDepsDraft(p => p.filter(d => d !== dep))
                          }
                        />
                      ))}
                      {depsDraft.length === 0 && (
                        <span className="workflow-env-caption">
                          Runs after Schedule trigger
                        </span>
                      )}
                    </div>
                    {availableDeps.length > 0 && (
                      <TextField
                        select
                        fullWidth
                        size="small"
                        label="Add dependency"
                        value=""
                        onChange={e => {
                          if (e.target.value) {
                            setDepsDraft(p => [...p, e.target.value]);
                          }
                        }}
                      >
                        {availableDeps.map(name => (
                          <MenuItem key={name} value={name}>
                            {name}
                          </MenuItem>
                        ))}
                      </TextField>
                    )}
                  </div>
                  <TextField
                    fullWidth
                    size="small"
                    label="Execution Timeout"
                    value={timeoutDraft}
                    onChange={e => setTimeoutDraft(e.target.value)}
                  />
                  <TextField
                    fullWidth
                    size="small"
                    label="Region"
                    value={regionDraft}
                    onChange={e => setRegionDraft(e.target.value)}
                  />
                  <TextField
                    fullWidth
                    size="small"
                    label="Execute As"
                    value={execAsDraft}
                    onChange={e => setExecAsDraft(e.target.value)}
                  />
                  {selectedAction?.taskType === 'bigquery_sql' && (
                    <>
                      <TextField
                        fullWidth
                        size="small"
                        label="Destination Table"
                        value={destTableDraft}
                        onChange={e => setDestTableDraft(e.target.value)}
                      />
                      <div>
                        <div className="workflow-section-title">Query</div>
                        <RadioGroup
                          row
                          value={queryModeDraft}
                          onChange={e =>
                            setQueryModeDraft(
                              e.target.value as 'inline' | 'file'
                            )
                          }
                        >
                          <FormControlLabel
                            value="inline"
                            control={<Radio size="small" />}
                            label="Inline"
                          />
                          <FormControlLabel
                            value="file"
                            control={<Radio size="small" />}
                            label="SQL File"
                          />
                        </RadioGroup>
                        {queryModeDraft === 'inline' ? (
                          <TextField
                            fullWidth
                            multiline
                            minRows={5}
                            size="small"
                            className="workflow-code-textarea"
                            label="Query"
                            value={queryDraft}
                            onChange={e => setQueryDraft(e.target.value)}
                          />
                        ) : (
                          <TextField
                            fullWidth
                            size="small"
                            label="SQL File Path"
                            value={sqlFileDraft}
                            onChange={e => setSqlFileDraft(e.target.value)}
                          />
                        )}
                      </div>
                    </>
                  )}
                </>
              )}
            </div>

            <div className="workflow-dag-drawer-footer">
              <Button
                size="small"
                onClick={() => syncDrawerDrafts(pipeline, selectedNodeId)}
              >
                Cancel
              </Button>
              <Button
                size="small"
                variant="contained"
                className="workflow-action-btn"
                disabled={isSaving}
                onClick={handleSaveDrawer}
              >
                {isSaving ? 'Saving...' : 'Save'}
              </Button>
            </div>
          </div>
        )}
      </div>

      <AddTaskDialog
        open={addTaskOpen}
        onClose={() => setAddTaskOpen(false)}
        onSelectTaskType={handleSelectTaskType}
      />

      <Dialog
        open={deleteConfirmOpen}
        onClose={() => setDeleteConfirmOpen(false)}
        maxWidth="xs"
        fullWidth
      >
        <DialogTitle>Remove Pipeline</DialogTitle>
        <DialogContent>
          <DialogContentText>
            Delete <strong>{fileName}</strong> from your local workspace and
            remove its reference from <code>deployment.yaml</code>?
          </DialogContentText>
        </DialogContent>
        <DialogActions>
          <Button onClick={() => setDeleteConfirmOpen(false)}>Cancel</Button>
          <Button
            color="error"
            variant="contained"
            onClick={handleConfirmDelete}
          >
            Remove
          </Button>
        </DialogActions>
      </Dialog>
    </div>
  );
};

export const DagEditorComponent: React.FC<IDagEditorProps> = props => (
  <ReactFlowProvider>
    <DagEditorInner {...props} />
  </ReactFlowProvider>
);

export class DagEditorWidget extends SchedulerWidget {
  private readonly props: IDagEditorProps;

  constructor(themeManager: IThemeManager, props: IDagEditorProps) {
    super(themeManager);
    this.props = props;
    this.node.style.height = '100%';
    this.node.style.display = 'flex';
    this.node.style.flexDirection = 'column';
  }

  protected renderInternal(): React.ReactElement {
    return <DagEditorComponent {...this.props} />;
  }
}
