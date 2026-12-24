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
import { ReactWidget } from '@jupyterlab/apputils';
import RefreshIcon from '@mui/icons-material/Refresh';

export const TitleComponent = function ({
  titleStr,
  isPreview,
  showRefresh = false,
  isRefreshing = false,
  onRefresh,
  styles
}: {
  titleStr: string;
  isPreview: boolean;
  showRefresh?: boolean;
  isRefreshing?: boolean;
  onRefresh?: () => void;
  styles?: React.CSSProperties;
}) {
  return (
    <div className="workflow-title-bar" style={styles}>
      <div className="workflow-title-container">
        <div className="workflow-title-left">
          <span>{titleStr}</span>
          {isPreview ? (
            <span className="workflow-preview-badge">PREVIEW</span>
          ) : null}
        </div>
        {showRefresh && onRefresh ? (
          <button
            type="button"
            className="workflow-title-refresh-btn"
            title="Refresh Orchestration Pipelines"
            aria-label="Refresh Orchestration Pipelines"
            disabled={isRefreshing}
            onClick={onRefresh}
          >
            <RefreshIcon
              fontSize="small"
              className={
                isRefreshing ? 'workflow-title-refresh-spinning' : undefined
              }
            />
          </button>
        ) : null}
      </div>
    </div>
  );
};

export class TitleWidget extends ReactWidget {
  constructor(
    private readonly titleStr: string,
    private readonly isPreview: boolean,
    private readonly onRefresh?: () => void
  ) {
    super();
    this.node.style.flexShrink = '0';
  }
  render() {
    return (
      <TitleComponent
        titleStr={this.titleStr}
        isPreview={this.isPreview}
        showRefresh={Boolean(this.onRefresh)}
        onRefresh={this.onRefresh}
      />
    );
  }
}
