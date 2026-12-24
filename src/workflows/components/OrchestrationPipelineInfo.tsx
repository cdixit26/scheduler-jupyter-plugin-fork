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
import { IThemeManager } from '@jupyterlab/apputils';
import { SchedulerWidget } from '../../controls/SchedulerWidget';

const EXAMPLE_PIPELINE_SPEC = `modelVersion: "1.0"
pipelineId: financial-fraud-detection
defaults:
  projectId: "your-project-id"
  location: "us-central1"
  executionConfig:
    retries: 1
actions:
  - pyspark:
      name: ingest-raw-events
      mainFilePath: "scripts/my_spark_job.py"
      engine:
        dataprocOnGce:
          existingCluster:
            clusterName: "cluster-my-cluster"
  - pipeline:
      name: transform-features
      dependsOn:
        - ingest-raw-events
      dataform:
        dataform:
          localWorker:
            projectDirectoryPath: "dataform_pipeline/financial_fraud_detection"`;

export const OrchestrationPipelineInfoComponent: React.FC = () => {
  return (
    <div className="workflow-info-page">
      <div className="workflow-info-container">
        <h1 className="workflow-info-heading">Orchestration Pipeline</h1>

        <div className="workflow-info-overview">
          <strong>Overview:</strong> Define your data, ML, and analytical
          orchestrations as a single, unified YAML file natively understood by
          Google Cloud infrastructure.
        </div>

        <p className="workflow-info-paragraph">
          The{' '}
          <code className="workflow-info-code-inline">
            orchestration-pipeline.yaml
          </code>{' '}
          serves as the single source of truth for your logical data flow.
          Unlike legacy tools that require scattering configurations across
          Python files, JSON/INI, and UI clicks, this framework allows you to
          express the intent of your data pipeline.
        </p>

        <h2 className="workflow-info-subheading">Key Concepts</h2>
        <ul className="workflow-info-concepts-list">
          <li>
            <span className="workflow-info-pill">Unified</span>
            Supports BQ SQL transforms, Spark jobs, ML inference, dbt pipelines,
            and Dataform in a single spec.
          </li>
          <li>
            <span className="workflow-info-pill">Logical</span>
            Focuses exclusively on data lineage and execution order, separating
            physical compute components to{' '}
            <code className="workflow-info-code-inline">deployment.yaml</code>.
          </li>
          <li>
            <span className="workflow-info-pill">Versionable</span>
            Perfect for GitOps. Review pipeline changes in pull requests like
            any other code.
          </li>
        </ul>

        <h2 className="workflow-info-subheading">Example Spec</h2>
        <pre className="workflow-info-spec-block">
          <code>{EXAMPLE_PIPELINE_SPEC}</code>
        </pre>
      </div>
    </div>
  );
};

export class OrchestrationPipelineInfoWidget extends SchedulerWidget {
  constructor(themeManager: IThemeManager) {
    super(themeManager);
  }

  protected renderInternal(): React.ReactElement {
    return <OrchestrationPipelineInfoComponent />;
  }
}
