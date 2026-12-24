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
import {
  Alert,
  Button,
  CircularProgress,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  TextField
} from '@mui/material';
import { Notification } from '@jupyterlab/apputils';
import { WorkflowService } from '../services/WorkflowService';
import {
  normalizePipelineId,
  validatePipelineName
} from '../utils/WorkflowUtils';

interface ICreatePipelineModalProps {
  open: boolean;
  onClose: () => void;
  onCreated: (fileName: string) => void;
}

export const CreatePipelineModal: React.FC<ICreatePipelineModalProps> = ({
  open,
  onClose,
  onCreated
}) => {
  const [pipelineName, setPipelineName] = useState<string>('');
  const [error, setError] = useState<string>('');
  const [isSubmitting, setIsSubmitting] = useState<boolean>(false);

  useEffect(() => {
    if (open) {
      setPipelineName('');
      setError('');
      setIsSubmitting(false);
    }
  }, [open]);

  const handleSubmit = async () => {
    const validationErr = validatePipelineName(pipelineName);
    if (validationErr) {
      setError(validationErr);
      return;
    }

    setIsSubmitting(true);
    setError('');
    try {
      const response = await WorkflowService.createPipeline(
        pipelineName.trim()
      );
      if (response.success) {
        Notification.success(
          response.message || 'Pipeline created successfully.',
          { autoClose: 5000 }
        );
        onCreated(
          response.file_name || `${normalizePipelineId(pipelineName)}.yaml`
        );
        onClose();
      } else {
        setError(response.error || 'Failed to create pipeline.');
      }
    } catch (err) {
      setError(`Failed to create pipeline: ${err}`);
    } finally {
      setIsSubmitting(false);
    }
  };

  const normalizedPreview = normalizePipelineId(pipelineName);

  return (
    <Dialog
      open={open}
      onClose={() => {
        if (!isSubmitting) {
          onClose();
        }
      }}
      fullWidth
      maxWidth="xs"
    >
      <DialogTitle>Create New Pipeline</DialogTitle>
      <DialogContent>
        <div className="workflow-dialog-stack">
          {error && <Alert severity="error">{error}</Alert>}
          <TextField
            autoFocus
            fullWidth
            size="small"
            label="Pipeline Name*"
            placeholder="my-pipeline"
            value={pipelineName}
            disabled={isSubmitting}
            onChange={e => {
              setPipelineName(e.target.value);
              if (error) {
                setError('');
              }
            }}
            onKeyDown={e => {
              if (e.key === 'Enter' && !isSubmitting) {
                e.preventDefault();
                handleSubmit();
              }
            }}
            helperText={
              normalizedPreview
                ? `Creates ${normalizedPreview}.yaml in the current directory`
                : 'Enter pipeline filename (e.g. my-pipeline)'
            }
          />
        </div>
      </DialogContent>
      <DialogActions>
        <Button onClick={onClose} disabled={isSubmitting}>
          Cancel
        </Button>
        <Button
          variant="contained"
          className="workflow-action-btn"
          onClick={handleSubmit}
          disabled={isSubmitting || !pipelineName.trim()}
          startIcon={
            isSubmitting ? <CircularProgress size={14} color="inherit" /> : null
          }
        >
          {isSubmitting ? 'Creating...' : 'Create'}
        </Button>
      </DialogActions>
    </Dialog>
  );
};
