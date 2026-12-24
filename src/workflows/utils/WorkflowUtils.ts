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

import { JupyterLab } from '@jupyterlab/application';
import { MainAreaWidget, Notification } from '@jupyterlab/apputils';
import { Widget } from '@lumino/widgets';
import { SCHEDULER_SETTINGS_COMMAND } from '../../utils/Const';

export {
  WORKFLOW_NAME_PATTERN,
  normalizePipelineId,
  validatePipelineName,
  validateWorkflowIdentifier
} from './WorkflowValidation';

/**
 * Activates an existing main-area widget with the given ID, or creates and adds it.
 */
export function openOrFocusMainWidget(
  app: JupyterLab,
  widgetId: string,
  createWidget: () => MainAreaWidget<Widget>
): MainAreaWidget<Widget> {
  const existing = Array.from(app.shell.widgets('main')).find(
    widget => widget.id === widgetId
  );
  if (existing) {
    app.shell.activateById(widgetId);
    return existing as MainAreaWidget<Widget>;
  }
  const widget = createWidget();
  widget.id = widgetId;
  app.shell.add(widget, 'main');
  app.shell.activateById(widgetId);
  return widget;
}

/**
 * Triggers the shared Google Cloud / Scheduler Settings command.
 */
export function openSchedulerSettings(app: JupyterLab): void {
  if (app.commands.hasCommand(SCHEDULER_SETTINGS_COMMAND)) {
    app.commands.execute(SCHEDULER_SETTINGS_COMMAND).catch(error => {
      Notification.error(`Failed to open Scheduler Settings: ${error}`, {
        autoClose: 5000
      });
    });
  } else {
    Notification.info(
      'Scheduler settings command is not available in this JupyterLab session.',
      { autoClose: 5000 }
    );
  }
}

/**
 * Refreshes JupyterLab's default file browser if available.
 */
export function refreshFileBrowser(app: JupyterLab): void {
  if (app.commands.hasCommand('filebrowser:refresh')) {
    app.commands.execute('filebrowser:refresh').catch(() => {
      // Non-critical if filebrowser is unavailable
    });
  }
}
