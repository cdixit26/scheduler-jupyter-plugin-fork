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

import React, { useEffect, useState } from 'react';
import { JupyterLab } from '@jupyterlab/application';
import { IThemeManager, Notification } from '@jupyterlab/apputils';
import {
  Alert,
  Autocomplete,
  Button,
  CircularProgress,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  FormControl,
  FormControlLabel,
  IconButton,
  InputAdornment,
  Radio,
  RadioGroup,
  TextField,
  Tooltip,
  Typography
} from '@mui/material';
import InfoOutlinedIcon from '@mui/icons-material/InfoOutlined';
import { SchedulerWidget } from '../../controls/SchedulerWidget';
import { DynamicDropdown } from '../../controls/DynamicDropdown';
import { RegionDropdown } from '../../controls/RegionDropdown';
import { projectListAPI } from '../../services/ProjectService';
import { authApi } from '../../utils/Config';
import { WORKFLOW_ARTIFACTS_BUCKET_TOOLTIP } from '../../utils/Const';
import { WorkflowService } from '../services/WorkflowService';
import {
  refreshFileBrowser,
  validateWorkflowIdentifier
} from '../utils/WorkflowUtils';

interface IInitializePipelineProps {
  app: JupyterLab;
  currentDir?: string;
  onInitialized: () => void;
  onCloseWidget: () => void;
}

export const InitializePipelineComponent: React.FC<
  IInitializePipelineProps
> = ({ app, currentDir, onInitialized, onCloseWidget }) => {
  const [environmentId, setEnvironmentId] = useState<string>('');
  const [pipelineId, setPipelineId] = useState<string>('');
  const [projectId, setProjectId] = useState<string>('');
  const [region, setRegion] = useState<string>('');
  const [composerEnvironment, setComposerEnvironment] = useState<string>('');
  const [artifactsBucket, setArtifactsBucket] = useState<string>('');

  const [composerOptions, setComposerOptions] = useState<string[]>([]);
  const [composerError, setComposerError] = useState<string>('');
  const [loadingComposers, setLoadingComposers] = useState<boolean>(false);
  const [loaderRegion, setLoaderRegion] = useState<boolean>(false);
  const [loadingCreds, setLoadingCreds] = useState<boolean>(true);
  const [formError, setFormError] = useState<string>('');

  // Directory selection modal state
  const [dirModalOpen, setDirModalOpen] = useState<boolean>(false);
  const [dirMode, setDirMode] = useState<'current' | 'custom'>('current');
  const [customDirPath, setCustomDirPath] = useState<string>('');
  const [modalError, setModalError] = useState<string>('');
  const [isInitializing, setIsInitializing] = useState<boolean>(false);

  useEffect(() => {
    let active = true;
    const loadDefaults = async () => {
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
        console.error('Error loading credentials for init form:', err);
      } finally {
        if (active) {
          setLoadingCreds(false);
        }
      }
    };
    loadDefaults();
    return () => {
      active = false;
    };
  }, []);

  useEffect(() => {
    let active = true;
    const loadComposers = async () => {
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
        if (!active) {
          return;
        }
        setComposerOptions(result.environments.map(env => env.name));
        setComposerError(result.error || '');
      } catch (err) {
        console.error('Failed to fetch composer environments:', err);
        if (active) {
          setComposerOptions([]);
          setComposerError(`Failed to load Composer environments: ${err}`);
        }
      } finally {
        if (active) {
          setLoadingComposers(false);
        }
      }
    };
    loadComposers();
    return () => {
      active = false;
    };
  }, [projectId, region]);

  const validateForm = (): string => {
    const envErr = validateWorkflowIdentifier(environmentId, 'Environment ID');
    if (envErr) {
      return envErr;
    }
    const pipeErr = validateWorkflowIdentifier(pipelineId, 'Pipeline ID');
    if (pipeErr) {
      return pipeErr;
    }
    if (!projectId.trim()) {
      return 'GCP Project ID is required.';
    }
    if (!region.trim()) {
      return 'Region is required.';
    }
    if (!artifactsBucket.trim()) {
      return 'Artifacts Bucket is required.';
    }
    return '';
  };

  const handleOpenDirModal = () => {
    const err = validateForm();
    if (err) {
      setFormError(err);
      return;
    }
    setFormError('');
    setModalError('');
    setDirMode('current');
    setCustomDirPath('');
    setDirModalOpen(true);
  };

  const handleConfirmInitialize = async () => {
    if (dirMode === 'custom' && !customDirPath.trim()) {
      setModalError('Please enter a custom directory path.');
      return;
    }

    setIsInitializing(true);
    setModalError('');

    const targetPath = dirMode === 'custom' ? customDirPath.trim() : '';

    try {
      const response = await WorkflowService.initializePipeline({
        environmentId: environmentId.trim(),
        pipelineId: pipelineId.trim(),
        gcpProjectId: projectId.trim(),
        region: region.trim(),
        schedulerService: composerEnvironment.trim(),
        artifactsBucket: artifactsBucket.trim(),
        path: targetPath
      });

      if (response.success) {
        setDirModalOpen(false);
        if (dirMode === 'custom' && response.opened_new_window) {
          Notification.success(
            `Orchestration pipeline initialized successfully. Opening JupyterLab at ${
              response.target_dir || targetPath
            }.`,
            { autoClose: 6000 }
          );
          onCloseWidget();
        } else {
          Notification.success(
            response.message ||
              'Orchestration pipeline initialized successfully.',
            { autoClose: 5000 }
          );
          refreshFileBrowser(app);
          onInitialized();
          onCloseWidget();
        }
      } else {
        setModalError(
          response.error || 'Failed to initialize orchestration pipeline.'
        );
      }
    } catch (err) {
      setModalError(`Failed to initialize orchestration pipeline: ${err}`);
    } finally {
      setIsInitializing(false);
    }
  };

  const isFormIncomplete =
    !environmentId.trim() ||
    !pipelineId.trim() ||
    !projectId.trim() ||
    !region.trim() ||
    !artifactsBucket.trim();

  if (loadingCreds) {
    return (
      <div className="workflow-init-page">
        <div className="workflow-center-state">
          <CircularProgress size={24} />
          <span>Loading environment settings...</span>
        </div>
      </div>
    );
  }

  return (
    <div className="workflow-init-page">
      <div className="workflow-init-card">
        <div className="workflow-init-header">
          <h1 className="workflow-init-title">Development Environment Setup</h1>
          <p className="workflow-init-subtitle">
            Connect to your Google Cloud environment to enable orchestration
            pipeline deployments.
          </p>
        </div>

        {formError && <Alert severity="error">{formError}</Alert>}
        {composerError && <Alert severity="warning">{composerError}</Alert>}

        <TextField
          fullWidth
          size="small"
          label="Environment ID*"
          placeholder="DEV"
          value={environmentId}
          onChange={e => {
            setEnvironmentId(e.target.value);
            if (formError) {
              setFormError('');
            }
          }}
        />

        <TextField
          fullWidth
          size="small"
          label="Pipeline ID*"
          placeholder="my-pipeline"
          value={pipelineId}
          onChange={e => {
            setPipelineId(e.target.value);
            if (formError) {
              setFormError('');
            }
          }}
        />

        <DynamicDropdown
          value={projectId}
          onChange={(_, selectedProject: string | null) => {
            const nextProject = selectedProject ?? '';
            setProjectId(nextProject);
            if (nextProject !== projectId) {
              setRegion('');
              setComposerEnvironment('');
            }
          }}
          fetchFunc={projectListAPI}
          label="GCP Project ID"
        />

        <RegionDropdown
          projectId={projectId}
          region={region}
          regionDisable={!projectId}
          onRegionChange={nextRegion => {
            setRegion(nextRegion);
            if (nextRegion !== region) {
              setComposerEnvironment('');
            }
          }}
          loaderRegion={loaderRegion}
          setLoaderRegion={setLoaderRegion}
          label="Region"
        />

        <Autocomplete
          freeSolo
          options={composerOptions}
          value={composerEnvironment}
          onChange={(_, val) => setComposerEnvironment(val ?? '')}
          onInputChange={(_, val, reason) => {
            if (reason === 'input' || reason === 'clear') {
              setComposerEnvironment(val ?? '');
            }
          }}
          loading={loadingComposers}
          renderInput={params => (
            <TextField
              {...params}
              size="small"
              label="Scheduler Managed Service for Apache Airflow Environment"
              placeholder="my-apache-airflow"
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

        <TextField
          fullWidth
          size="small"
          label="Artifacts Bucket*"
          placeholder="my-bucket"
          value={artifactsBucket}
          onChange={e => {
            setArtifactsBucket(e.target.value);
            if (formError) {
              setFormError('');
            }
          }}
          InputProps={{
            endAdornment: (
              <InputAdornment position="end">
                <Tooltip
                  title={WORKFLOW_ARTIFACTS_BUCKET_TOOLTIP}
                  arrow
                  placement="top"
                >
                  <IconButton
                    size="small"
                    edge="end"
                    aria-label="Artifacts bucket information"
                    tabIndex={-1}
                  >
                    <InfoOutlinedIcon fontSize="small" />
                  </IconButton>
                </Tooltip>
              </InputAdornment>
            )
          }}
        />

        <div className="workflow-init-actions">
          <Button
            variant="contained"
            className="workflow-action-btn"
            onClick={handleOpenDirModal}
            disabled={isFormIncomplete}
          >
            Initialize
          </Button>
        </div>
      </div>

      <Dialog
        open={dirModalOpen}
        onClose={() => {
          if (!isInitializing) {
            setDirModalOpen(false);
          }
        }}
        fullWidth
        maxWidth="sm"
      >
        <DialogTitle>Select Initialization Directory</DialogTitle>
        <DialogContent>
          <div className="workflow-dialog-stack">
            {modalError && <Alert severity="error">{modalError}</Alert>}
            <FormControl component="fieldset">
              <RadioGroup
                value={dirMode}
                onChange={e => {
                  setDirMode(e.target.value as 'current' | 'custom');
                  setModalError('');
                }}
              >
                <FormControlLabel
                  value="current"
                  control={<Radio size="small" />}
                  disabled={isInitializing}
                  label={
                    <div>
                      <Typography variant="body2" fontWeight={500}>
                        Initialize in current directory
                      </Typography>
                      {currentDir && (
                        <Typography variant="caption" color="text.secondary">
                          {currentDir}
                        </Typography>
                      )}
                    </div>
                  }
                />
                <FormControlLabel
                  value="custom"
                  control={<Radio size="small" />}
                  disabled={isInitializing}
                  label={
                    <Typography variant="body2" fontWeight={500}>
                      Initialize in a custom directory
                    </Typography>
                  }
                />
              </RadioGroup>
            </FormControl>

            {dirMode === 'custom' && (
              <TextField
                autoFocus
                fullWidth
                size="small"
                label="Directory Path*"
                placeholder="/path/to/directory"
                value={customDirPath}
                disabled={isInitializing}
                onChange={e => {
                  setCustomDirPath(e.target.value);
                  if (modalError) {
                    setModalError('');
                  }
                }}
                onKeyDown={e => {
                  if (e.key === 'Enter' && !isInitializing) {
                    e.preventDefault();
                    handleConfirmInitialize();
                  }
                }}
                helperText="Enter an existing directory path. A new JupyterLab window will open at this location."
              />
            )}
          </div>
        </DialogContent>
        <DialogActions>
          <Button
            onClick={() => setDirModalOpen(false)}
            disabled={isInitializing}
          >
            Cancel
          </Button>
          <Button
            variant="contained"
            className="workflow-action-btn"
            onClick={handleConfirmInitialize}
            disabled={
              isInitializing || (dirMode === 'custom' && !customDirPath.trim())
            }
            startIcon={
              isInitializing ? (
                <CircularProgress size={14} color="inherit" />
              ) : null
            }
          >
            {isInitializing ? 'Initializing...' : 'Initialize'}
          </Button>
        </DialogActions>
      </Dialog>
    </div>
  );
};

export class InitializePipelineWidget extends SchedulerWidget {
  private readonly app: JupyterLab;
  private readonly currentDir?: string;
  private readonly onInitialized: () => void;
  private readonly onCloseWidget: () => void;

  constructor(
    app: JupyterLab,
    themeManager: IThemeManager,
    onInitialized: () => void,
    onCloseWidget: () => void,
    currentDir?: string
  ) {
    super(themeManager);
    this.app = app;
    this.currentDir = currentDir;
    this.onInitialized = onInitialized;
    this.onCloseWidget = onCloseWidget;
  }

  protected renderInternal(): React.ReactElement {
    return (
      <InitializePipelineComponent
        app={this.app}
        currentDir={this.currentDir}
        onInitialized={this.onInitialized}
        onCloseWidget={this.onCloseWidget}
      />
    );
  }
}
