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

import React, {
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState
} from 'react';
import { JupyterLab } from '@jupyterlab/application';
import { IThemeManager, Notification } from '@jupyterlab/apputils';
import {
  Alert,
  Autocomplete,
  Button,
  CircularProgress,
  IconButton,
  ListItemIcon,
  ListItemText,
  Menu,
  MenuItem,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TablePagination,
  TableRow,
  TextField
} from '@mui/material';
import CheckCircleOutlineIcon from '@mui/icons-material/CheckCircleOutline';
import ErrorOutlineIcon from '@mui/icons-material/ErrorOutline';
import MoreVertIcon from '@mui/icons-material/MoreVert';
import PauseCircleOutlineIcon from '@mui/icons-material/PauseCircleOutline';
import PauseOutlinedIcon from '@mui/icons-material/PauseOutlined';
import PlayArrowOutlinedIcon from '@mui/icons-material/PlayArrowOutlined';
import PlayCircleOutlineIcon from '@mui/icons-material/PlayCircleOutline';
import RefreshIcon from '@mui/icons-material/Refresh';
import SettingsOutlinedIcon from '@mui/icons-material/SettingsOutlined';
import { SchedulerWidget } from '../../controls/SchedulerWidget';
import { DynamicDropdown } from '../../controls/DynamicDropdown';
import { RegionDropdown } from '../../controls/RegionDropdown';
import { projectListAPI } from '../../services/ProjectService';
import { authApi } from '../../utils/Config';
import { WorkflowService } from '../services/WorkflowService';
import { IDeployedPipeline, PipelineActionType } from '../types/WorkflowTypes';
import { openSchedulerSettings } from '../utils/WorkflowUtils';

interface IPipelinesManagementProps {
  app: JupyterLab;
}

export const PipelinesManagementComponent: React.FC<
  IPipelinesManagementProps
> = ({ app }) => {
  const [projectId, setProjectId] = useState<string>('');
  const [region, setRegion] = useState<string>('');
  const [composerEnv, setComposerEnv] = useState<string>('');

  const [loaderRegion, setLoaderRegion] = useState<boolean>(false);
  const [composerOptions, setComposerOptions] = useState<string[]>([]);
  const [composerError, setComposerError] = useState<string>('');
  const [loadingComposers, setLoadingComposers] = useState<boolean>(false);

  const [pipelines, setPipelines] = useState<IDeployedPipeline[]>([]);
  const [isLoading, setIsLoading] = useState<boolean>(false);
  const [error, setError] = useState<string>('');
  const [filterText, setFilterText] = useState<string>('');
  const [page, setPage] = useState<number>(0);
  const [rowsPerPage, setRowsPerPage] = useState<number>(10);

  const [menuAnchorEl, setMenuAnchorEl] = useState<null | HTMLElement>(null);
  const [menuPipeline, setMenuPipeline] = useState<IDeployedPipeline | null>(
    null
  );
  const [busyRowKey, setBusyRowKey] = useState<string>('');

  const fetchReqIdRef = useRef<number>(0);

  useEffect(() => {
    let active = true;
    const initCreds = async () => {
      try {
        const creds = await authApi();
        if (!active) {
          return;
        }
        if (creds?.project_id) {
          setProjectId(creds.project_id);
        }
        if (creds?.region_id) {
          setRegion(creds.region_id);
        }
      } catch (err) {
        if (active) {
          setError(`Failed to load Google Cloud credentials: ${err}`);
        }
      }
    };
    initCreds();
    return () => {
      active = false;
    };
  }, []);

  useEffect(() => {
    let active = true;
    const fetchComposers = async () => {
      if (!projectId || !region) {
        setComposerOptions([]);
        setComposerError('');
        return;
      }
      setLoadingComposers(true);
      setComposerError('');
      try {
        const result = await WorkflowService.listComposerEnvironments(
          projectId,
          region
        );
        if (active) {
          setComposerOptions(result.environments.map(e => e.name));
          setComposerError(result.error || '');
        }
      } catch (err) {
        if (active) {
          setComposerOptions([]);
          setComposerError(`Failed to fetch Composer environments: ${err}`);
        }
      } finally {
        if (active) {
          setLoadingComposers(false);
        }
      }
    };
    fetchComposers();
    return () => {
      active = false;
    };
  }, [projectId, region]);

  const fetchPipelines = useCallback(async () => {
    const reqId = ++fetchReqIdRef.current;
    if (!projectId || !region || !composerEnv) {
      setPipelines([]);
      setIsLoading(false);
      return;
    }
    setIsLoading(true);
    setError('');
    try {
      const response = await WorkflowService.listPipelines(
        projectId,
        region,
        composerEnv
      );
      if (reqId !== fetchReqIdRef.current) {
        return;
      }
      if (response.success) {
        setPipelines(response.pipelines || []);
        setPage(0);
      } else {
        setPipelines([]);
        setError(response.error || 'Failed to fetch orchestration pipelines.');
      }
    } catch (err) {
      if (reqId === fetchReqIdRef.current) {
        setPipelines([]);
        setError(`Failed to fetch orchestration pipelines: ${err}`);
      }
    } finally {
      if (reqId === fetchReqIdRef.current) {
        setIsLoading(false);
      }
    }
  }, [projectId, region, composerEnv]);

  useEffect(() => {
    fetchPipelines();
    return () => {
      fetchReqIdRef.current += 1;
    };
  }, [fetchPipelines]);

  const filteredPipelines = useMemo(() => {
    const q = filterText.trim().toLowerCase();
    if (!q) {
      return pipelines;
    }
    return pipelines.filter(item =>
      [
        item.status,
        item.pipeline_id,
        item.version,
        item.deployment,
        item.bundle,
        item.owner
      ]
        .join(' ')
        .toLowerCase()
        .includes(q)
    );
  }, [pipelines, filterText]);

  const paginatedPipelines = useMemo(() => {
    const start = page * rowsPerPage;
    return filteredPipelines.slice(start, start + rowsPerPage);
  }, [filteredPipelines, page, rowsPerPage]);

  const getRowKey = (row: IDeployedPipeline, index: number) =>
    `${row.bundle}::${row.pipeline_id}::${row.version}::${index}`;

  const handleOpenMenu = (
    event: React.MouseEvent<HTMLElement>,
    row: IDeployedPipeline
  ) => {
    setMenuAnchorEl(event.currentTarget);
    setMenuPipeline(row);
  };

  const handleCloseMenu = () => {
    setMenuAnchorEl(null);
    setMenuPipeline(null);
  };

  const handleExecuteAction = async (
    action: PipelineActionType,
    row: IDeployedPipeline
  ) => {
    handleCloseMenu();
    const rowId = `${row.bundle}::${row.pipeline_id}`;
    setBusyRowKey(rowId);
    try {
      const response = await WorkflowService.executePipelineAction({
        action,
        pipelineId: row.pipeline_id,
        bundle: row.bundle,
        projectId,
        regionId: region,
        composerEnvironment: composerEnv
      });
      if (response.success) {
        Notification.success(
          response.message ||
            `Action '${action}' executed for '${row.pipeline_id}'.`,
          { autoClose: 5000 }
        );
        if (action === 'pause' || action === 'unpause') {
          await fetchPipelines();
        }
      } else {
        Notification.error(
          response.error ||
            `Failed to ${action} pipeline '${row.pipeline_id}'.`,
          { autoClose: 6000 }
        );
      }
    } catch (err) {
      Notification.error(
        `Failed to ${action} pipeline '${row.pipeline_id}': ${err}`,
        { autoClose: 6000 }
      );
    } finally {
      setBusyRowKey('');
    }
  };

  const renderStatus = (row: IDeployedPipeline) => {
    const lower = (row.status || '').toLowerCase();
    if (row.is_paused || lower === 'paused') {
      return (
        <span className="workflow-status-cell">
          <PauseCircleOutlineIcon fontSize="small" sx={{ color: '#ed6c02' }} />
          <span>Paused</span>
        </span>
      );
    }
    if (lower === 'healthy' || lower === 'active' || !lower) {
      return (
        <span className="workflow-status-cell">
          <CheckCircleOutlineIcon fontSize="small" sx={{ color: '#4caf50' }} />
          <span>{row.status || 'Healthy'}</span>
        </span>
      );
    }
    return (
      <span className="workflow-status-cell">
        <ErrorOutlineIcon fontSize="small" sx={{ color: '#d32f2f' }} />
        <span>{row.status}</span>
      </span>
    );
  };

  const headerTitle =
    projectId && region && composerEnv
      ? `Pipelines Management - ${projectId} / ${region} / ${composerEnv}`
      : 'Pipelines Management';

  const canRunActions = Boolean(
    menuPipeline?.pipeline_id && menuPipeline?.bundle
  );

  return (
    <div className="workflow-mgmt-page">
      <div className="workflow-mgmt-header">
        <h1 className="workflow-mgmt-title">{headerTitle}</h1>
        <div className="workflow-mgmt-actions">
          <Button
            variant="contained"
            size="small"
            className="workflow-action-btn"
            startIcon={<SettingsOutlinedIcon fontSize="small" />}
            onClick={() => openSchedulerSettings(app)}
          >
            Scheduler Settings
          </Button>
          <Button
            variant="contained"
            size="small"
            className="workflow-action-btn"
            startIcon={<RefreshIcon fontSize="small" />}
            disabled={!projectId || !region || !composerEnv || isLoading}
            onClick={fetchPipelines}
          >
            Refresh
          </Button>
        </div>
      </div>

      <div className="workflow-mgmt-env-bar">
        <div className="workflow-mgmt-env-field">
          <DynamicDropdown
            value={projectId}
            onChange={(_, selectedProject: string | null) => {
              const nextProject = selectedProject ?? '';
              setProjectId(nextProject);
              if (nextProject !== projectId) {
                setRegion('');
                setComposerEnv('');
                setPipelines([]);
              }
            }}
            fetchFunc={projectListAPI}
            label="GCP Project ID"
          />
        </div>

        <div className="workflow-mgmt-env-field">
          <RegionDropdown
            projectId={projectId}
            region={region}
            regionDisable={!projectId}
            onRegionChange={nextRegion => {
              setRegion(nextRegion);
              if (nextRegion !== region) {
                setComposerEnv('');
                setPipelines([]);
              }
            }}
            loaderRegion={loaderRegion}
            setLoaderRegion={setLoaderRegion}
            label="Region"
          />
        </div>

        <div className="workflow-mgmt-env-field">
          <Autocomplete
            options={composerOptions}
            value={composerEnv || null}
            disabled={!projectId || !region}
            onChange={(_, val) => setComposerEnv(val ?? '')}
            loading={loadingComposers}
            renderInput={params => (
              <TextField
                {...params}
                size="small"
                label="Composer Environment*"
                placeholder="Select an environment"
                InputProps={{
                  ...params.InputProps,
                  endAdornment: (
                    <>
                      {loadingComposers ? (
                        <CircularProgress color="inherit" size={16} />
                      ) : null}
                      {params.InputProps.endAdornment}
                    </>
                  )
                }}
              />
            )}
          />
        </div>
      </div>

      {composerError && (
        <div className="workflow-alert-spacer">
          <Alert severity="warning">{composerError}</Alert>
        </div>
      )}

      {error && (
        <div className="workflow-alert-spacer">
          <Alert severity="error">{error}</Alert>
        </div>
      )}

      {!composerEnv ? (
        <div className="workflow-mgmt-table-wrap">
          <div className="workflow-mgmt-empty">
            Select a Composer environment above to view and manage deployed
            orchestration pipelines.
          </div>
        </div>
      ) : (
        <>
          <div className="workflow-mgmt-filter-bar">
            <TextField
              fullWidth
              size="small"
              placeholder="Filter"
              value={filterText}
              onChange={e => {
                setFilterText(e.target.value);
                setPage(0);
              }}
            />
          </div>

          <div className="workflow-mgmt-table-wrap">
            {isLoading ? (
              <div className="workflow-center-state">
                <CircularProgress size={24} />
                <span>Loading pipelines...</span>
              </div>
            ) : (
              <>
                <Table size="small">
                  <TableHead>
                    <TableRow>
                      <TableCell>Status</TableCell>
                      <TableCell>Pipeline Name</TableCell>
                      <TableCell>Version</TableCell>
                      <TableCell>Deployment</TableCell>
                      <TableCell>Bundle</TableCell>
                      <TableCell>Owner</TableCell>
                      <TableCell align="right">Actions</TableCell>
                    </TableRow>
                  </TableHead>
                  <TableBody>
                    {paginatedPipelines.length === 0 ? (
                      <TableRow>
                        <TableCell colSpan={7} align="center">
                          <div className="workflow-mgmt-empty">
                            No pipelines found.
                          </div>
                        </TableCell>
                      </TableRow>
                    ) : (
                      paginatedPipelines.map((row, idx) => {
                        const rowKey = getRowKey(row, idx);
                        const isBusy =
                          busyRowKey === `${row.bundle}::${row.pipeline_id}`;
                        return (
                          <TableRow key={rowKey} hover>
                            <TableCell>{renderStatus(row)}</TableCell>
                            <TableCell>
                              <button
                                type="button"
                                className="workflow-pipeline-link"
                                onClick={() => {
                                  // Clickable link; detail view to be added in a future phase
                                }}
                              >
                                {row.pipeline_id}
                              </button>
                            </TableCell>
                            <TableCell>{row.version}</TableCell>
                            <TableCell>{row.deployment}</TableCell>
                            <TableCell>{row.bundle}</TableCell>
                            <TableCell>{row.owner}</TableCell>
                            <TableCell align="right">
                              {isBusy ? (
                                <CircularProgress size={18} />
                              ) : (
                                <IconButton
                                  size="small"
                                  disabled={Boolean(busyRowKey)}
                                  aria-label={`Actions for ${row.pipeline_id}`}
                                  onClick={e => handleOpenMenu(e, row)}
                                >
                                  <MoreVertIcon fontSize="small" />
                                </IconButton>
                              )}
                            </TableCell>
                          </TableRow>
                        );
                      })
                    )}
                  </TableBody>
                </Table>

                <TablePagination
                  component="div"
                  count={filteredPipelines.length}
                  page={page}
                  onPageChange={(_, newPage) => setPage(newPage)}
                  rowsPerPage={rowsPerPage}
                  onRowsPerPageChange={e => {
                    setRowsPerPage(parseInt(e.target.value, 10));
                    setPage(0);
                  }}
                  rowsPerPageOptions={[10, 25, 50, 100]}
                  labelRowsPerPage="Items per page:"
                />
              </>
            )}
          </div>
        </>
      )}

      <Menu
        anchorEl={menuAnchorEl}
        open={Boolean(menuAnchorEl && menuPipeline)}
        onClose={handleCloseMenu}
        anchorOrigin={{ vertical: 'bottom', horizontal: 'right' }}
        transformOrigin={{ vertical: 'top', horizontal: 'right' }}
      >
        <MenuItem
          disabled={!canRunActions}
          onClick={() => {
            if (menuPipeline) {
              handleExecuteAction('trigger', menuPipeline);
            }
          }}
        >
          <ListItemIcon>
            <PlayCircleOutlineIcon fontSize="small" />
          </ListItemIcon>
          <ListItemText>Trigger run</ListItemText>
        </MenuItem>
        {menuPipeline?.is_paused ? (
          <MenuItem
            disabled={!canRunActions}
            onClick={() => {
              if (menuPipeline) {
                handleExecuteAction('unpause', menuPipeline);
              }
            }}
          >
            <ListItemIcon>
              <PlayArrowOutlinedIcon fontSize="small" />
            </ListItemIcon>
            <ListItemText>Unpause</ListItemText>
          </MenuItem>
        ) : (
          <MenuItem
            disabled={!canRunActions}
            onClick={() => {
              if (menuPipeline) {
                handleExecuteAction('pause', menuPipeline);
              }
            }}
          >
            <ListItemIcon>
              <PauseOutlinedIcon fontSize="small" />
            </ListItemIcon>
            <ListItemText>Pause</ListItemText>
          </MenuItem>
        )}
      </Menu>
    </div>
  );
};

export class PipelinesManagementWidget extends SchedulerWidget {
  private readonly app: JupyterLab;

  constructor(app: JupyterLab, themeManager: IThemeManager) {
    super(themeManager);
    this.app = app;
  }

  protected renderInternal(): React.ReactElement {
    return <PipelinesManagementComponent app={this.app} />;
  }
}
