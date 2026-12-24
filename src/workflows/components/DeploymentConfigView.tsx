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

import React, { useCallback, useEffect, useRef, useState } from 'react';
import { IThemeManager, Notification } from '@jupyterlab/apputils';
import {
  Alert,
  Autocomplete,
  Button,
  CircularProgress,
  Dialog,
  DialogActions,
  DialogContent,
  DialogContentText,
  DialogTitle,
  IconButton,
  TextField
} from '@mui/material';
import AddIcon from '@mui/icons-material/Add';
import CloseIcon from '@mui/icons-material/Close';
import RefreshIcon from '@mui/icons-material/Refresh';
import { SchedulerWidget } from '../../controls/SchedulerWidget';
import { DynamicDropdown } from '../../controls/DynamicDropdown';
import { RegionDropdown } from '../../controls/RegionDropdown';
import { projectListAPI } from '../../services/ProjectService';
import { WorkflowService } from '../services/WorkflowService';
import {
  IDeploymentEnvironmentConfig,
  IDeploymentResourceConfig
} from '../types/WorkflowTypes';

interface IPipelineEntry {
  id: string;
  source: string;
}

interface IVariableEntry {
  id: string;
  key: string;
  value: string;
}

interface IResourceEntry {
  id: string;
  type: string;
  name: string;
  path: string;
  parent: string;
  definition: string;
}

interface IEnvFormItem {
  id: string;
  envName: string;
  project: string;
  region: string;
  composer_environment: string;
  bucket: string;
  path_prefix: string;
  pipelines: IPipelineEntry[];
  variables: IVariableEntry[];
  resources: IResourceEntry[];
}

let uniqueIdCounter = 0;
function nextLocalId(prefix: string): string {
  uniqueIdCounter += 1;
  return `${prefix}-${uniqueIdCounter}`;
}

interface IEnvironmentCardProps {
  env: IEnvFormItem;
  resourceTypeOptions: string[];
  localPipelineFiles: string[];
  onChange: (updated: IEnvFormItem) => void;
  onRequestRemove: () => void;
}

const EnvironmentCard: React.FC<IEnvironmentCardProps> = ({
  env,
  resourceTypeOptions,
  localPipelineFiles,
  onChange,
  onRequestRemove
}) => {
  const [loaderRegion, setLoaderRegion] = useState<boolean>(false);
  const [composerOptions, setComposerOptions] = useState<string[]>([]);
  const [composerError, setComposerError] = useState<string>('');
  const [loadingComposers, setLoadingComposers] = useState<boolean>(false);

  useEffect(() => {
    let active = true;
    const fetchComposers = async () => {
      if (!env.project || !env.region) {
        setComposerOptions([]);
        setComposerError('');
        return;
      }
      setLoadingComposers(true);
      setComposerError('');
      try {
        const result = await WorkflowService.listComposerEnvironments(
          env.project,
          env.region
        );
        if (active) {
          setComposerOptions(result.environments.map(item => item.name));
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
  }, [env.project, env.region]);

  const updateField = <K extends keyof IEnvFormItem>(
    field: K,
    value: IEnvFormItem[K]
  ) => {
    onChange({ ...env, [field]: value });
  };

  return (
    <div className="workflow-env-card">
      <div className="workflow-env-card-header">
        <div className="workflow-env-name-group">
          <TextField
            size="small"
            className="workflow-env-name-input"
            value={env.envName}
            placeholder="dev"
            onChange={e => updateField('envName', e.target.value)}
          />
          <span className="workflow-env-caption">Environment</span>
        </div>
        <Button
          variant="contained"
          size="small"
          className="workflow-action-btn"
          onClick={onRequestRemove}
        >
          Remove
        </Button>
      </div>

      <div>
        <div className="workflow-section-title">EXECUTION CONTEXT</div>
        <div className="workflow-section-fields">
          {composerError && <Alert severity="warning">{composerError}</Alert>}
          <DynamicDropdown
            value={env.project}
            onChange={(_, selectedProject: string | null) => {
              const nextProj = selectedProject ?? '';
              onChange({
                ...env,
                project: nextProj,
                region: nextProj !== env.project ? '' : env.region,
                composer_environment:
                  nextProj !== env.project ? '' : env.composer_environment
              });
            }}
            fetchFunc={projectListAPI}
            label="GCP Project ID"
          />

          <RegionDropdown
            projectId={env.project}
            region={env.region}
            regionDisable={!env.project}
            onRegionChange={nextRegion => {
              onChange({
                ...env,
                region: nextRegion,
                composer_environment:
                  nextRegion !== env.region ? '' : env.composer_environment
              });
            }}
            loaderRegion={loaderRegion}
            setLoaderRegion={setLoaderRegion}
            label="Region"
          />

          <Autocomplete
            freeSolo
            options={composerOptions}
            value={env.composer_environment}
            onChange={(_, val) =>
              updateField('composer_environment', val ?? '')
            }
            onInputChange={(_, val, reason) => {
              if (reason === 'input' || reason === 'clear') {
                updateField('composer_environment', val ?? '');
              }
            }}
            loading={loadingComposers}
            renderInput={params => (
              <TextField
                {...params}
                size="small"
                label="Managed Service for Apache Airflow Environment"
                placeholder="e.g. my-composer-env"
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

      <div>
        <div className="workflow-section-title">ARTIFACT STORAGE</div>
        <div className="workflow-section-fields">
          <TextField
            fullWidth
            size="small"
            label="Bucket"
            placeholder="e.g. my-bucket"
            value={env.bucket}
            onChange={e => updateField('bucket', e.target.value)}
          />
          <TextField
            fullWidth
            size="small"
            label="Path Prefix"
            placeholder="e.g. my-path-prefix"
            value={env.path_prefix}
            onChange={e => updateField('path_prefix', e.target.value)}
          />
        </div>
      </div>

      <div>
        <div className="workflow-section-title">PIPELINES</div>
        <div className="workflow-section-fields">
          {env.pipelines.map((pipeline, idx) => (
            <div key={pipeline.id} className="workflow-kv-row">
              <Autocomplete
                freeSolo
                fullWidth
                options={localPipelineFiles}
                value={pipeline.source}
                onChange={(_, val) => {
                  const next = [...env.pipelines];
                  next[idx] = { ...pipeline, source: val ?? '' };
                  updateField('pipelines', next);
                }}
                onInputChange={(_, val, reason) => {
                  if (reason === 'input' || reason === 'clear') {
                    const next = [...env.pipelines];
                    next[idx] = { ...pipeline, source: val ?? '' };
                    updateField('pipelines', next);
                  }
                }}
                renderInput={params => (
                  <TextField
                    {...params}
                    size="small"
                    label="Source Path"
                    placeholder="my-pipeline.yaml"
                  />
                )}
              />
              <IconButton
                size="small"
                aria-label="Remove pipeline"
                onClick={() => {
                  updateField(
                    'pipelines',
                    env.pipelines.filter((_, i) => i !== idx)
                  );
                }}
              >
                <CloseIcon fontSize="small" />
              </IconButton>
            </div>
          ))}
          <div>
            <Button
              variant="contained"
              size="small"
              className="workflow-action-btn"
              startIcon={<AddIcon />}
              onClick={() => {
                updateField('pipelines', [
                  ...env.pipelines,
                  { id: nextLocalId('pipe'), source: '' }
                ]);
              }}
            >
              Add Pipeline
            </Button>
          </div>
        </div>
      </div>

      <div>
        <div className="workflow-section-title">VARIABLES</div>
        <div className="workflow-section-fields">
          {env.variables.map((variable, idx) => (
            <div key={variable.id} className="workflow-kv-row">
              <TextField
                fullWidth
                size="small"
                label="Key"
                value={variable.key}
                onChange={e => {
                  const next = [...env.variables];
                  next[idx] = { ...variable, key: e.target.value };
                  updateField('variables', next);
                }}
              />
              <TextField
                fullWidth
                size="small"
                label="Value"
                value={variable.value}
                onChange={e => {
                  const next = [...env.variables];
                  next[idx] = { ...variable, value: e.target.value };
                  updateField('variables', next);
                }}
              />
              <IconButton
                size="small"
                aria-label="Remove variable"
                onClick={() => {
                  updateField(
                    'variables',
                    env.variables.filter((_, i) => i !== idx)
                  );
                }}
              >
                <CloseIcon fontSize="small" />
              </IconButton>
            </div>
          ))}
          <div>
            <Button
              variant="contained"
              size="small"
              className="workflow-action-btn"
              startIcon={<AddIcon />}
              onClick={() => {
                updateField('variables', [
                  ...env.variables,
                  { id: nextLocalId('var'), key: '', value: '' }
                ]);
              }}
            >
              Add Variable
            </Button>
          </div>
        </div>
      </div>

      <div>
        <div className="workflow-section-title">RESOURCES</div>
        <div className="workflow-section-fields">
          {env.resources.map((resource, idx) => (
            <div key={resource.id} className="workflow-resource-card">
              <div className="workflow-resource-top-row">
                <Autocomplete
                  freeSolo
                  fullWidth
                  options={resourceTypeOptions}
                  value={resource.type}
                  onChange={(_, val) => {
                    const nextType = val ?? '';
                    const next = [...env.resources];
                    next[idx] = {
                      ...resource,
                      type: nextType,
                      definition: resource.definition || '{}'
                    };
                    updateField('resources', next);
                  }}
                  onInputChange={(_, val, reason) => {
                    if (reason === 'input' || reason === 'clear') {
                      const next = [...env.resources];
                      next[idx] = {
                        ...resource,
                        type: val ?? '',
                        definition: resource.definition || '{}'
                      };
                      updateField('resources', next);
                    }
                  }}
                  renderInput={params => (
                    <TextField
                      {...params}
                      size="small"
                      label="Type"
                      placeholder="resourceProfile"
                    />
                  )}
                />
                <IconButton
                  size="small"
                  aria-label="Remove resource"
                  onClick={() => {
                    updateField(
                      'resources',
                      env.resources.filter((_, i) => i !== idx)
                    );
                  }}
                >
                  <CloseIcon fontSize="small" />
                </IconButton>
              </div>

              <TextField
                fullWidth
                size="small"
                label="Name"
                placeholder="Resource Name"
                value={resource.name}
                onChange={e => {
                  const next = [...env.resources];
                  next[idx] = { ...resource, name: e.target.value };
                  updateField('resources', next);
                }}
              />

              {resource.type === 'resourceProfile' ? (
                <TextField
                  fullWidth
                  size="small"
                  label="Path"
                  placeholder="Path"
                  value={resource.path}
                  onChange={e => {
                    const next = [...env.resources];
                    next[idx] = { ...resource, path: e.target.value };
                    updateField('resources', next);
                  }}
                />
              ) : (
                <>
                  <TextField
                    fullWidth
                    size="small"
                    label="Parent (optional)"
                    value={resource.parent}
                    onChange={e => {
                      const next = [...env.resources];
                      next[idx] = { ...resource, parent: e.target.value };
                      updateField('resources', next);
                    }}
                  />
                  <TextField
                    fullWidth
                    multiline
                    minRows={3}
                    size="small"
                    className="workflow-code-textarea"
                    label="Definition (YAML)"
                    value={resource.definition}
                    onChange={e => {
                      const next = [...env.resources];
                      next[idx] = { ...resource, definition: e.target.value };
                      updateField('resources', next);
                    }}
                  />
                </>
              )}
            </div>
          ))}
          <div>
            <Button
              variant="contained"
              size="small"
              className="workflow-action-btn"
              startIcon={<AddIcon />}
              onClick={() => {
                updateField('resources', [
                  ...env.resources,
                  {
                    id: nextLocalId('res'),
                    type: 'resourceProfile',
                    name: '',
                    path: '',
                    parent: '',
                    definition: '{}'
                  }
                ]);
              }}
            >
              Add Resource
            </Button>
          </div>
        </div>
      </div>
    </div>
  );
};

export const DeploymentConfigComponent: React.FC = () => {
  const [environments, setEnvironments] = useState<IEnvFormItem[]>([]);
  const [resourceTypes, setResourceTypes] = useState<string[]>([
    'resourceProfile'
  ]);
  const [localPipelineFiles, setLocalPipelineFiles] = useState<string[]>([]);
  const [isLoading, setIsLoading] = useState<boolean>(true);
  const [isSaving, setIsSaving] = useState<boolean>(false);
  const [isDirty, setIsDirty] = useState<boolean>(false);
  const [error, setError] = useState<string>('');
  const [pendingRemoveIndex, setPendingRemoveIndex] = useState<number | null>(
    null
  );
  const [confirmReloadOpen, setConfirmReloadOpen] = useState<boolean>(false);

  const loadReqIdRef = useRef<number>(0);

  const loadConfig = useCallback(async () => {
    const reqId = ++loadReqIdRef.current;
    setIsLoading(true);
    setError('');
    try {
      const [configResp, typesResp, filesResp] = await Promise.all([
        WorkflowService.getDeploymentConfig(),
        WorkflowService.listResourceTypes(),
        WorkflowService.loadWorkflowFiles()
      ]);

      if (reqId !== loadReqIdRef.current) {
        return;
      }

      if (typesResp.resource_types && typesResp.resource_types.length > 0) {
        setResourceTypes(typesResp.resource_types.map(t => t.type));
      }

      if (filesResp.success && Array.isArray(filesResp.workflow_files)) {
        setLocalPipelineFiles(filesResp.workflow_files.map(f => f.file_name));
      }

      if (!configResp.success) {
        setError(configResp.error || 'Failed to load deployment.yaml.');
        return;
      }

      const envEntries: IEnvFormItem[] = Object.entries(
        configResp.environments || {}
      ).map(([envName, data]) => ({
        id: nextLocalId('env'),
        envName,
        project: data.project || '',
        region: data.region || '',
        composer_environment: data.composer_environment || '',
        bucket: data.artifact_storage?.bucket || '',
        path_prefix: data.artifact_storage?.path_prefix || '',
        pipelines: (data.pipelines || []).map(p => ({
          id: nextLocalId('pipe'),
          source: p.source || ''
        })),
        variables: Object.entries(data.variables || {}).map(([key, value]) => ({
          id: nextLocalId('var'),
          key,
          value: value ?? ''
        })),
        resources: (data.resources || []).map(r => ({
          id: nextLocalId('res'),
          type: r.type || 'resourceProfile',
          name: r.name || '',
          path: r.path || '',
          parent: r.parent || '',
          definition: r.definition || '{}'
        }))
      }));

      setEnvironments(envEntries);
      setIsDirty(false);
    } catch (err) {
      if (reqId === loadReqIdRef.current) {
        setError(`Failed to load deployment configuration: ${err}`);
      }
    } finally {
      if (reqId === loadReqIdRef.current) {
        setIsLoading(false);
      }
    }
  }, []);

  useEffect(() => {
    loadConfig();
    return () => {
      loadReqIdRef.current += 1;
    };
  }, [loadConfig]);

  const handleAddEnvironment = () => {
    const existingNames = new Set(environments.map(e => e.envName.trim()));
    let candidate = 'new-env';
    let counter = 2;
    while (existingNames.has(candidate)) {
      candidate = `new-env-${counter}`;
      counter += 1;
    }
    setEnvironments(prev => [
      ...prev,
      {
        id: nextLocalId('env'),
        envName: candidate,
        project: '',
        region: '',
        composer_environment: '',
        bucket: '',
        path_prefix: '',
        pipelines: [],
        variables: [],
        resources: []
      }
    ]);
    setIsDirty(true);
  };

  const handleConfirmRemove = () => {
    if (pendingRemoveIndex === null) {
      return;
    }
    setEnvironments(prev => prev.filter((_, i) => i !== pendingRemoveIndex));
    setPendingRemoveIndex(null);
    setIsDirty(true);
  };

  const handleSave = async () => {
    setError('');
    const seen = new Set<string>();
    const payload: Record<string, IDeploymentEnvironmentConfig> = {};

    for (const env of environments) {
      const trimmedName = env.envName.trim();
      if (!trimmedName) {
        setError('Each environment must have a non-empty name.');
        return;
      }
      if (seen.has(trimmedName)) {
        setError(`Duplicate environment name: '${trimmedName}'.`);
        return;
      }
      seen.add(trimmedName);

      const variablesObj: Record<string, string> = {};
      for (const v of env.variables) {
        const k = v.key.trim();
        if (k) {
          variablesObj[k] = v.value;
        }
      }

      const resourcesList: IDeploymentResourceConfig[] = env.resources
        .filter(r => r.type.trim())
        .map(r => {
          const t = r.type.trim();
          if (t === 'resourceProfile') {
            return {
              type: t,
              name: r.name.trim(),
              path: r.path.trim()
            };
          }
          return {
            type: t,
            name: r.name.trim(),
            parent: r.parent.trim() || undefined,
            definition: r.definition || '{}'
          };
        });

      payload[trimmedName] = {
        project: env.project.trim(),
        region: env.region.trim(),
        composer_environment: env.composer_environment.trim(),
        artifact_storage: {
          bucket: env.bucket.trim(),
          path_prefix: env.path_prefix.trim()
        },
        pipelines: env.pipelines
          .filter(p => p.source.trim())
          .map(p => ({ source: p.source.trim() })),
        variables: variablesObj,
        resources: resourcesList
      };
    }

    setIsSaving(true);
    try {
      const response = await WorkflowService.saveDeploymentConfig(payload);
      if (response.success) {
        setIsDirty(false);
        Notification.success(
          response.message || 'Deployment configuration saved successfully.',
          { autoClose: 5000 }
        );
      } else {
        setError(response.error || 'Failed to save deployment configuration.');
        Notification.error(
          response.error || 'Failed to save deployment configuration.',
          { autoClose: 6000 }
        );
      }
    } catch (err) {
      const msg = `Failed to save deployment configuration: ${err}`;
      setError(msg);
      Notification.error(msg, { autoClose: 6000 });
    } finally {
      setIsSaving(false);
    }
  };

  if (isLoading) {
    return (
      <div className="workflow-deploy-page">
        <div className="workflow-center-state">
          <CircularProgress size={24} />
          <span>Loading deployment configuration...</span>
        </div>
      </div>
    );
  }

  const pendingEnvName =
    pendingRemoveIndex !== null
      ? environments[pendingRemoveIndex]?.envName || 'this environment'
      : '';

  return (
    <div className="workflow-deploy-page">
      <div className="workflow-deploy-header">
        <div>
          <h1 className="workflow-deploy-title">Deployment configuration</h1>
          {isDirty && (
            <span className="workflow-env-dirty-badge">Unsaved changes</span>
          )}
        </div>
        <div className="workflow-deploy-header-actions">
          <Button
            variant="outlined"
            size="small"
            startIcon={<RefreshIcon fontSize="small" />}
            disabled={isSaving}
            onClick={() => {
              if (isDirty) {
                setConfirmReloadOpen(true);
              } else {
                loadConfig();
              }
            }}
          >
            Reload
          </Button>
          <Button
            variant="contained"
            size="small"
            className="workflow-action-btn"
            onClick={handleAddEnvironment}
          >
            Add Environment
          </Button>
          <Button
            variant="contained"
            size="small"
            className="workflow-action-btn"
            onClick={handleSave}
            disabled={isSaving}
            startIcon={
              isSaving ? <CircularProgress size={14} color="inherit" /> : null
            }
          >
            {isSaving ? 'Saving...' : 'Save Configuration'}
          </Button>
        </div>
      </div>

      <p className="workflow-deploy-subtitle">
        Configure target deployment environments (e.g., dev, prod) and their
        associated resources. Deployments are triggered via standard Git
        workflows: pushing commits to the configured branch will automatically
        trigger the deployment pipeline
      </p>

      {error && (
        <div className="workflow-alert-spacer">
          <Alert severity="error">{error}</Alert>
        </div>
      )}

      {environments.length === 0 ? (
        <div className="workflow-mgmt-empty">
          No deployment environments configured yet. Click{' '}
          <strong>Add Environment</strong> to add one.
        </div>
      ) : (
        <div className="workflow-env-list">
          {environments.map((env, index) => (
            <EnvironmentCard
              key={env.id}
              env={env}
              resourceTypeOptions={resourceTypes}
              localPipelineFiles={localPipelineFiles}
              onChange={updated => {
                setEnvironments(prev => {
                  const copy = [...prev];
                  copy[index] = updated;
                  return copy;
                });
                setIsDirty(true);
              }}
              onRequestRemove={() => setPendingRemoveIndex(index)}
            />
          ))}
        </div>
      )}

      <Dialog
        open={pendingRemoveIndex !== null}
        onClose={() => setPendingRemoveIndex(null)}
        maxWidth="xs"
        fullWidth
      >
        <DialogTitle>Remove Environment</DialogTitle>
        <DialogContent>
          <DialogContentText>
            Are you sure you want to remove environment{' '}
            <strong>{pendingEnvName}</strong> from this configuration?
          </DialogContentText>
        </DialogContent>
        <DialogActions>
          <Button onClick={() => setPendingRemoveIndex(null)}>Cancel</Button>
          <Button
            color="error"
            variant="contained"
            onClick={handleConfirmRemove}
          >
            Remove
          </Button>
        </DialogActions>
      </Dialog>

      <Dialog
        open={confirmReloadOpen}
        onClose={() => setConfirmReloadOpen(false)}
        maxWidth="xs"
        fullWidth
      >
        <DialogTitle>Discard Unsaved Changes?</DialogTitle>
        <DialogContent>
          <DialogContentText>
            Reloading from <code>deployment.yaml</code> will discard your
            unsaved changes. Continue?
          </DialogContentText>
        </DialogContent>
        <DialogActions>
          <Button onClick={() => setConfirmReloadOpen(false)}>Cancel</Button>
          <Button
            variant="contained"
            className="workflow-action-btn"
            onClick={() => {
              setConfirmReloadOpen(false);
              loadConfig();
            }}
          >
            Reload
          </Button>
        </DialogActions>
      </Dialog>
    </div>
  );
};

export class DeploymentConfigWidget extends SchedulerWidget {
  constructor(themeManager: IThemeManager) {
    super(themeManager);
  }

  protected renderInternal(): React.ReactElement {
    return <DeploymentConfigComponent />;
  }
}
