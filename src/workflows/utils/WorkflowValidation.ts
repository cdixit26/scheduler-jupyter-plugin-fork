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

export const WORKFLOW_NAME_PATTERN = /^[a-zA-Z0-9][a-zA-Z0-9_-]*$/;

/**
 * Strips optional .yaml / .yml extension and whitespace from a pipeline name.
 */
export function normalizePipelineId(rawName: string): string {
  const trimmed = rawName.trim();
  if (trimmed.endsWith('.yaml')) {
    return trimmed.slice(0, -5);
  }
  if (trimmed.endsWith('.yml')) {
    return trimmed.slice(0, -4);
  }
  return trimmed;
}

/**
 * Validates a pipeline filename/ID and returns an error message or empty string.
 */
export function validatePipelineName(rawName: string): string {
  const normalized = normalizePipelineId(rawName);
  if (!normalized) {
    return 'Pipeline name is required.';
  }
  if (normalized === 'deployment') {
    return "'deployment' is reserved for deployment.yaml.";
  }
  if (!WORKFLOW_NAME_PATTERN.test(normalized)) {
    return 'Use only letters, numbers, hyphens, and underscores, starting with a letter or number.';
  }
  return '';
}

/**
 * Validates an environment or pipeline identifier.
 */
export function validateWorkflowIdentifier(
  value: string,
  fieldLabel: string
): string {
  const trimmed = value.trim();
  if (!trimmed) {
    return `${fieldLabel} is required.`;
  }
  if (!WORKFLOW_NAME_PATTERN.test(trimmed)) {
    return `${fieldLabel} must start with a letter or number and contain only letters, numbers, hyphens, or underscores.`;
  }
  return '';
}
