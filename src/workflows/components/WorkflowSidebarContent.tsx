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
import { JupyterLab } from '@jupyterlab/application';
import { Button, CircularProgress } from '@mui/material';
import AddIcon from '@mui/icons-material/Add';
import ChevronRightIcon from '@mui/icons-material/ChevronRight';
import ExpandMoreIcon from '@mui/icons-material/ExpandMore';
import SettingsOutlinedIcon from '@mui/icons-material/SettingsOutlined';
import { authApi } from '../../utils/Config';
import LoginErrorComponent from '../../utils/LoginErrorComponent';
import {
  iconDeploymentConfig,
  iconOrchestrationPipeline,
  iconPipelinesManagement,
  iconYamlFile
} from '../../utils/Icons';
import { WorkflowService } from '../services/WorkflowService';
import { IWorkflowApiStatusItem, IWorkflowFile } from '../types/WorkflowTypes';
import {
  openSchedulerSettings,
  refreshFileBrowser
} from '../utils/WorkflowUtils';
import { CreatePipelineModal } from './CreatePipelineModal';

export interface IWorkflowSidebarContentProps {
  app: JupyterLab;
  refreshSignal: number;
  onLoadingChange?: (loading: boolean) => void;
  onOpenInitialize: (currentDir?: string) => void;
  onOpenDeploymentConfig: () => void;
  onOpenPipelinesManagement: () => void;
  onOpenLearnMore: () => void;
  onOpenDagEditor?: (file: IWorkflowFile) => void;
}

export const WorkflowSidebarContent: React.FC<IWorkflowSidebarContentProps> = ({
  app,
  refreshSignal,
  onLoadingChange,
  onOpenInitialize,
  onOpenDeploymentConfig,
  onOpenPipelinesManagement,
  onOpenLearnMore,
  onOpenDagEditor
}) => {
  const [isLoading, setIsLoading] = useState<boolean>(true);
  const [loginError, setLoginError] = useState<boolean>(false);
  const [configError, setConfigError] = useState<boolean>(false);
  const [projectId, setProjectId] = useState<string>('');
  const [disabledApis, setDisabledApis] = useState<IWorkflowApiStatusItem[]>(
    []
  );
  const [apiCheckError, setApiCheckError] = useState<string>('');

  const [hasWorkflowConfig, setHasWorkflowConfig] = useState<boolean>(false);
  const [workflowFiles, setWorkflowFiles] = useState<IWorkflowFile[]>([]);
  const [currentDir, setCurrentDir] = useState<string>('');
  const [loadFilesError, setLoadFilesError] = useState<string>('');

  const [isExpanded, setIsExpanded] = useState<boolean>(true);
  const [selectedItem, setSelectedItem] = useState<string>('');
  const [createModalOpen, setCreateModalOpen] = useState<boolean>(false);

  const requestIdRef = useRef<number>(0);

  const runChecks = useCallback(async () => {
    const reqId = ++requestIdRef.current;
    setIsLoading(true);
    onLoadingChange?.(true);
    setLoginError(false);
    setConfigError(false);
    setDisabledApis([]);
    setApiCheckError('');
    setLoadFilesError('');

    try {
      // 1. Login & 2. Settings (project & region) check
      const credentials = await authApi();
      if (reqId !== requestIdRef.current) {
        return;
      }
      if (!credentials || credentials.login_error === 1) {
        setLoginError(true);
        return;
      }
      if (
        credentials.config_error === 1 ||
        !credentials.project_id ||
        !credentials.region_id
      ) {
        setConfigError(true);
        return;
      }

      setProjectId(credentials.project_id);

      // 3. Required APIs check
      const apiStatusResp = await WorkflowService.checkApiStatus();
      if (reqId !== requestIdRef.current) {
        return;
      }
      if (!apiStatusResp.success) {
        setApiCheckError(
          apiStatusResp.error || 'Failed to verify required Google Cloud APIs.'
        );
        return;
      }
      const notEnabled = (apiStatusResp.results || []).filter(
        api => !api.is_enabled
      );
      if (notEnabled.length > 0) {
        setDisabledApis(notEnabled);
        return;
      }

      // 4. Existing deployment.yaml & pipeline YAML files check
      const filesResp = await WorkflowService.loadWorkflowFiles();
      if (reqId !== requestIdRef.current) {
        return;
      }
      if (!filesResp.success) {
        setLoadFilesError(
          filesResp.error || 'Failed to load orchestration pipeline files.'
        );
        return;
      }

      setHasWorkflowConfig(Boolean(filesResp.hasWorkflowConfig));
      setWorkflowFiles(filesResp.workflow_files || []);
      setCurrentDir(filesResp.current_dir || '');
    } catch (error) {
      if (reqId === requestIdRef.current) {
        setLoadFilesError(`Failed to load Cloud Workflows: ${error}`);
      }
    } finally {
      if (reqId === requestIdRef.current) {
        setIsLoading(false);
        onLoadingChange?.(false);
      }
    }
  }, [onLoadingChange]);

  useEffect(() => {
    runChecks();
    return () => {
      requestIdRef.current += 1;
    };
  }, [runChecks, refreshSignal]);

  if (isLoading) {
    return (
      <div className="workflow-center-state">
        <CircularProgress size={22} aria-label="Loading Spinner" />
        <span>Loading...</span>
      </div>
    );
  }

  if (loginError || configError) {
    return (
      <div className="workflow-center-state">
        <LoginErrorComponent
          loginError={loginError}
          configError={configError}
          setLoginError={setLoginError}
        />
      </div>
    );
  }

  if (apiCheckError || disabledApis.length > 0) {
    return (
      <div className="workflow-api-error-container">
        <div className="workflow-api-error-title">
          Required Google Cloud APIs are not enabled
        </div>
        {apiCheckError ? (
          <div className="workflow-error-detail-text">{apiCheckError}</div>
        ) : (
          <div className="workflow-api-error-list">
            {disabledApis.map(api => {
              const apiDomain = `${api.service_name}.googleapis.com`;
              const enableUrl = projectId
                ? `https://console.cloud.google.com/apis/library/${apiDomain}?project=${encodeURIComponent(
                    projectId
                  )}`
                : `https://console.cloud.google.com/apis/library/${apiDomain}`;
              return (
                <div key={api.service_name} className="workflow-api-error-item">
                  <strong>{apiDomain}</strong>
                  {api.error && <span>{api.error}</span>}
                  <a
                    href={enableUrl}
                    target="_blank"
                    rel="noopener noreferrer"
                    className="workflow-api-enable-link"
                  >
                    Enable API in Google Cloud Console
                  </a>
                </div>
              );
            })}
          </div>
        )}
        <Button variant="outlined" size="small" onClick={runChecks}>
          Retry
        </Button>
      </div>
    );
  }

  if (loadFilesError) {
    return (
      <div className="workflow-api-error-container">
        <div className="workflow-api-error-title">Error</div>
        <div className="workflow-error-detail-text">{loadFilesError}</div>
        <Button variant="outlined" size="small" onClick={runChecks}>
          Retry
        </Button>
      </div>
    );
  }

  return (
    <div className="workflow-sidebar-content">
      <div className="workflow-sidebar-body">
        {!hasWorkflowConfig ? (
          <div className="workflow-empty-state">
            <p className="workflow-empty-text">
              No orchestration pipelines found.
            </p>
            <button
              type="button"
              className="workflow-primary-btn"
              onClick={() => onOpenInitialize(currentDir)}
            >
              Initialize Orchestration Pipeline
            </button>
            <button
              type="button"
              className="workflow-primary-btn"
              onClick={onOpenPipelinesManagement}
            >
              Pipeline Management
            </button>
            <div className="workflow-learn-more-text">
              Learn more about{' '}
              <button
                type="button"
                className="workflow-learn-more-link"
                onClick={onOpenLearnMore}
              >
                Orchestration Pipelines
              </button>
              .
            </div>
          </div>
        ) : (
          <div className="workflow-tree-container">
            <div
              role="button"
              tabIndex={0}
              aria-expanded={isExpanded}
              className="workflow-tree-row"
              onClick={() => setIsExpanded(prev => !prev)}
              onKeyDown={e => {
                if (e.key === 'Enter' || e.key === ' ') {
                  e.preventDefault();
                  setIsExpanded(prev => !prev);
                }
              }}
            >
              <div className="workflow-tree-row-left">
                <span className="workflow-tree-chevron">
                  {isExpanded ? (
                    <ExpandMoreIcon fontSize="small" />
                  ) : (
                    <ChevronRightIcon fontSize="small" />
                  )}
                </span>
                <span className="workflow-tree-icon">
                  <iconOrchestrationPipeline.react
                    tag="span"
                    width="16px"
                    height="16px"
                  />
                </span>
                <span className="workflow-tree-label">
                  Orchestration Pipelines
                </span>
              </div>
              <button
                type="button"
                className="workflow-tree-add-btn"
                title="Create New Pipeline"
                aria-label="Create New Pipeline"
                onClick={e => {
                  e.stopPropagation();
                  setCreateModalOpen(true);
                }}
              >
                <AddIcon fontSize="small" />
              </button>
            </div>

            {isExpanded && workflowFiles.length === 0 && (
              <div className="workflow-tree-empty-hint">
                No pipeline YAML files yet
              </div>
            )}

            {isExpanded &&
              workflowFiles.map(file => (
                <div
                  key={file.file_path}
                  role="button"
                  tabIndex={0}
                  title={file.file_path}
                  className={`workflow-tree-row workflow-tree-child-row${
                    selectedItem === file.file_path
                      ? ' workflow-tree-row-selected'
                      : ''
                  }`}
                  onClick={() => {
                    setSelectedItem(file.file_path);
                    onOpenDagEditor?.(file);
                  }}
                  onKeyDown={e => {
                    if (e.key === 'Enter' || e.key === ' ') {
                      e.preventDefault();
                      setSelectedItem(file.file_path);
                      onOpenDagEditor?.(file);
                    }
                  }}
                >
                  <div className="workflow-tree-row-left">
                    <span className="workflow-tree-icon">
                      <iconYamlFile.react
                        tag="span"
                        width="15px"
                        height="15px"
                      />
                    </span>
                    <span className="workflow-tree-label">
                      {file.file_name}
                    </span>
                  </div>
                </div>
              ))}

            <div
              role="button"
              tabIndex={0}
              className={`workflow-tree-row workflow-tree-top-item${
                selectedItem === 'deployment-config'
                  ? ' workflow-tree-row-selected'
                  : ''
              }`}
              onClick={() => {
                setSelectedItem('deployment-config');
                onOpenDeploymentConfig();
              }}
              onKeyDown={e => {
                if (e.key === 'Enter' || e.key === ' ') {
                  e.preventDefault();
                  setSelectedItem('deployment-config');
                  onOpenDeploymentConfig();
                }
              }}
            >
              <div className="workflow-tree-row-left">
                <span className="workflow-tree-icon">
                  <iconDeploymentConfig.react
                    tag="span"
                    width="16px"
                    height="16px"
                  />
                </span>
                <span className="workflow-tree-label">
                  Deployment configuration
                </span>
              </div>
            </div>

            <div
              role="button"
              tabIndex={0}
              className={`workflow-tree-row workflow-tree-top-item${
                selectedItem === 'pipelines-management'
                  ? ' workflow-tree-row-selected'
                  : ''
              }`}
              onClick={() => {
                setSelectedItem('pipelines-management');
                onOpenPipelinesManagement();
              }}
              onKeyDown={e => {
                if (e.key === 'Enter' || e.key === ' ') {
                  e.preventDefault();
                  setSelectedItem('pipelines-management');
                  onOpenPipelinesManagement();
                }
              }}
            >
              <div className="workflow-tree-row-left">
                <span className="workflow-tree-icon">
                  <iconPipelinesManagement.react
                    tag="span"
                    width="16px"
                    height="16px"
                  />
                </span>
                <span className="workflow-tree-label">
                  Pipelines management
                </span>
              </div>
            </div>
          </div>
        )}
      </div>

      <div className="workflow-settings-section">
        <button
          type="button"
          className="workflow-settings-row"
          onClick={() => openSchedulerSettings(app)}
        >
          <SettingsOutlinedIcon fontSize="small" />
          <span>Scheduler Settings</span>
        </button>
      </div>

      <CreatePipelineModal
        open={createModalOpen}
        onClose={() => setCreateModalOpen(false)}
        onCreated={() => {
          refreshFileBrowser(app);
          runChecks();
        }}
      />
    </div>
  );
};
