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

import React, { useEffect, useMemo, useState } from 'react';
import { Dialog, DialogContent, IconButton, TextField } from '@mui/material';
import CloseIcon from '@mui/icons-material/Close';
import { renderTaskIcon } from './DagNodes';
import {
  ITaskTypeDefinition,
  filterTaskTypes
} from './taskTypes/TaskTypeRegistry';

export interface IAddTaskDialogProps {
  open: boolean;
  onClose: () => void;
  onSelectTaskType: (def: ITaskTypeDefinition) => void;
}

/** Keyboard-accessible command palette for adding a new task to the DAG. */
export const AddTaskDialog: React.FC<IAddTaskDialogProps> = ({
  open,
  onClose,
  onSelectTaskType
}) => {
  const [query, setQuery] = useState<string>('');
  const [activeIdx, setActiveIdx] = useState<number>(0);

  const filtered = useMemo(() => filterTaskTypes(query), [query]);

  useEffect(() => {
    if (open) {
      setQuery('');
      setActiveIdx(0);
    }
  }, [open]);

  useEffect(() => {
    setActiveIdx(prev => (prev >= filtered.length ? 0 : prev));
  }, [filtered.length]);

  const handleKeyDown = (e: React.KeyboardEvent) => {
    if (e.key === 'Escape') {
      e.preventDefault();
      onClose();
      return;
    }
    if (filtered.length === 0) {
      return;
    }
    if (e.key === 'ArrowDown') {
      e.preventDefault();
      setActiveIdx(prev => (prev + 1) % filtered.length);
    } else if (e.key === 'ArrowUp') {
      e.preventDefault();
      setActiveIdx(prev => (prev - 1 + filtered.length) % filtered.length);
    } else if (e.key === 'Enter') {
      e.preventDefault();
      const chosen = filtered[activeIdx];
      if (chosen) {
        onSelectTaskType(chosen);
      }
    }
  };

  return (
    <Dialog open={open} onClose={onClose} maxWidth="sm" fullWidth>
      <div className="workflow-add-task-header">
        <span>Add new task</span>
        <IconButton
          size="small"
          aria-label="Close add task dialog"
          onClick={onClose}
        >
          <CloseIcon fontSize="small" />
        </IconButton>
      </div>
      <DialogContent className="workflow-add-task-content">
        <TextField
          autoFocus
          fullWidth
          size="small"
          placeholder="Search task types..."
          value={query}
          onChange={e => setQuery(e.target.value)}
          onKeyDown={handleKeyDown}
        />
        <div role="listbox" className="workflow-add-task-list">
          {filtered.map((def, idx) => (
            <button
              key={def.taskType}
              type="button"
              role="option"
              aria-selected={idx === activeIdx}
              className={`workflow-add-task-item${
                idx === activeIdx ? ' workflow-add-task-item-active' : ''
              }`}
              onMouseEnter={() => setActiveIdx(idx)}
              onClick={() => onSelectTaskType(def)}
            >
              <span className="workflow-dag-task-icon">
                {renderTaskIcon(def.taskType)}
              </span>
              <span className="workflow-add-task-label">{def.label}</span>
              <span className="workflow-add-task-badge">{def.runtime}</span>
            </button>
          ))}
          {filtered.length === 0 && (
            <div className="workflow-add-task-empty">
              No matching task types.
            </div>
          )}
        </div>
        <div className="workflow-add-task-footer">
          ↑↓ to navigate · Enter to select · Esc to cancel
        </div>
      </DialogContent>
    </Dialog>
  );
};
