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

import React, { useCallback, useState } from 'react';
import { JupyterLab } from '@jupyterlab/application';
import { IThemeManager, MainAreaWidget } from '@jupyterlab/apputils';
import { SchedulerWidget } from '../../controls/SchedulerWidget';
import {
  WORKFLOW_DEPLOYMENT_CONFIG_WIDGET_ID,
  WORKFLOW_INFO_WIDGET_ID,
  WORKFLOW_INIT_WIDGET_ID,
  WORKFLOW_PIPELINES_MGMT_WIDGET_ID,
  WORKFLOW_WIDGET_TITLE
} from '../../utils/Const';
import {
  iconDeploymentConfig,
  iconOrchestrationPipeline,
  iconPipelinesManagement
} from '../../utils/Icons';
import { TitleComponent } from './components/TitleBarWidget';
import { WorkflowSidebarContent } from '../components/WorkflowSidebarContent';
import { InitializePipelineWidget } from '../components/InitializePipelineForm';
import { DeploymentConfigWidget } from '../components/DeploymentConfigView';
import { PipelinesManagementWidget } from '../components/PipelinesManagementView';
import { OrchestrationPipelineInfoWidget } from '../components/OrchestrationPipelineInfo';
import { DagEditorWidget } from '../components/dag/DagEditorView';
import { IWorkflowFile } from '../types/WorkflowTypes';
import {
  openOrFocusMainWidget,
  refreshFileBrowser
} from '../utils/WorkflowUtils';

interface IWorkflowPanelProps {
  app: JupyterLab;
  themeManager: IThemeManager;
}

const WorkflowPanelComponent: React.FC<IWorkflowPanelProps> = ({
  app,
  themeManager
}) => {
  const [refreshSignal, setRefreshSignal] = useState<number>(0);
  const [isRefreshing, setIsRefreshing] = useState<boolean>(true);

  const handleRefresh = useCallback(() => {
    setRefreshSignal(prev => prev + 1);
  }, []);

  const handleOpenInitialize = useCallback(
    (currentDir?: string) => {
      openOrFocusMainWidget(app, WORKFLOW_INIT_WIDGET_ID, () => {
        const widgetRef: {
          current: MainAreaWidget<InitializePipelineWidget> | null;
        } = { current: null };
        const content = new InitializePipelineWidget(
          app,
          themeManager,
          handleRefresh,
          () => {
            widgetRef.current?.close();
          },
          currentDir
        );
        const mainWidget = new MainAreaWidget<InitializePipelineWidget>({
          content
        });
        widgetRef.current = mainWidget;
        mainWidget.title.label = 'Initialize Orchestration Pipeline';
        mainWidget.title.icon = iconOrchestrationPipeline;
        mainWidget.title.closable = true;
        return mainWidget;
      });
    },
    [app, themeManager, handleRefresh]
  );

  const handleOpenDeploymentConfig = useCallback(() => {
    openOrFocusMainWidget(app, WORKFLOW_DEPLOYMENT_CONFIG_WIDGET_ID, () => {
      const content = new DeploymentConfigWidget(themeManager);
      const widget = new MainAreaWidget<DeploymentConfigWidget>({ content });
      widget.title.label = 'Deployment Configuration';
      widget.title.icon = iconDeploymentConfig;
      widget.title.closable = true;
      return widget;
    });
  }, [app, themeManager]);

  const handleOpenPipelinesManagement = useCallback(() => {
    openOrFocusMainWidget(app, WORKFLOW_PIPELINES_MGMT_WIDGET_ID, () => {
      const content = new PipelinesManagementWidget(app, themeManager);
      const widget = new MainAreaWidget<PipelinesManagementWidget>({ content });
      widget.title.label = 'Pipelines Management';
      widget.title.icon = iconPipelinesManagement;
      widget.title.closable = true;
      return widget;
    });
  }, [app, themeManager]);

  const handleOpenLearnMore = useCallback(() => {
    openOrFocusMainWidget(app, WORKFLOW_INFO_WIDGET_ID, () => {
      const content = new OrchestrationPipelineInfoWidget(themeManager);
      const widget = new MainAreaWidget<OrchestrationPipelineInfoWidget>({
        content
      });
      widget.title.label = 'Orchestration Pipeline';
      widget.title.icon = iconOrchestrationPipeline;
      widget.title.closable = true;
      return widget;
    });
  }, [app, themeManager]);

  const handleOpenDagEditor = useCallback(
    (file: IWorkflowFile) => {
      const widgetId = `workflow-dag-${file.file_name}`;
      const stem = file.file_name.replace(/\.ya?ml$/i, '');
      openOrFocusMainWidget(app, widgetId, () => {
        const ref: { current: MainAreaWidget<DagEditorWidget> | null } = {
          current: null
        };
        const content = new DagEditorWidget(themeManager, {
          app,
          fileName: file.file_name,
          onOpenDeploymentConfig: handleOpenDeploymentConfig,
          onOpenPipelinesManagement: handleOpenPipelinesManagement,
          onPipelineDeleted: () => {
            refreshFileBrowser(app);
            handleRefresh();
          },
          onCloseWidget: () => ref.current?.close()
        });
        const widget = new MainAreaWidget<DagEditorWidget>({ content });
        ref.current = widget;
        widget.title.label = `DAG of ${stem}`;
        widget.title.icon = iconOrchestrationPipeline;
        widget.title.closable = true;
        return widget;
      });
    },
    [
      app,
      themeManager,
      handleOpenDeploymentConfig,
      handleOpenPipelinesManagement,
      handleRefresh
    ]
  );

  return (
    <div className="workflow-panel-root">
      <TitleComponent
        titleStr={WORKFLOW_WIDGET_TITLE}
        isPreview={true}
        showRefresh={true}
        isRefreshing={isRefreshing}
        onRefresh={handleRefresh}
      />
      <WorkflowSidebarContent
        app={app}
        refreshSignal={refreshSignal}
        onLoadingChange={setIsRefreshing}
        onOpenInitialize={handleOpenInitialize}
        onOpenDeploymentConfig={handleOpenDeploymentConfig}
        onOpenPipelinesManagement={handleOpenPipelinesManagement}
        onOpenLearnMore={handleOpenLearnMore}
        onOpenDagEditor={handleOpenDagEditor}
      />
    </div>
  );
};

export class WorkflowWidget extends SchedulerWidget {
  private readonly app: JupyterLab;

  constructor(app: JupyterLab, themeManager: IThemeManager) {
    super(themeManager);
    this.app = app;
    this.node.style.height = '100%';
    this.node.style.display = 'flex';
    this.node.style.flexDirection = 'column';
  }

  protected renderInternal(): React.ReactElement {
    return (
      <WorkflowPanelComponent app={this.app} themeManager={this.themeManager} />
    );
  }
}
