package tasks

import (
	"strconv"
	"sync"
	"time"
)

// ExtractionTask holds the state of a subtitle extraction task.
type ExtractionTask struct {
	ID         string      `json:"id"`
	Status     string      `json:"status"`
	Progress   float64     `json:"progress"`
	VTTPath    string      `json:"vtt_path,omitempty"`
	Error      string      `json:"error,omitempty"`
	LastUpdate time.Time    `json:"last_update"`
	mu         sync.Mutex
}

// TaskManager manages the lifecycle of asynchronous tasks.
type TaskManager struct {
	tasks map[string]*ExtractionTask
	mu    sync.RWMutex
}

// NewTaskManager creates a new TaskManager.
func NewTaskManager() *TaskManager {
	return &TaskManager{
		tasks: make(map[string]*ExtractionTask),
	}
}

// NewTask creates a new ExtractionTask and adds it to the manager.
func (tm *TaskManager) NewTask() *ExtractionTask {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	taskID := "task-" + strconv.FormatInt(time.Now().UnixNano(), 10)

	task := &ExtractionTask{
		ID:         taskID,
		Status:     "pending",
		LastUpdate: time.Now(),
	}

	tm.tasks[taskID] = task
	return task
}

// GetTask retrieves a task by its ID.
func (tm *TaskManager) GetTask(id string) (*ExtractionTask, bool) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	task, found := tm.tasks[id]
	return task, found
}

// CleanupStaleTasks removes tasks older than the given duration.
func (tm *TaskManager) CleanupStaleTasks(maxAge time.Duration) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	cutoff := time.Now().Add(-maxAge)
	for id, task := range tm.tasks {
		task.mu.Lock()
		ts := task.LastUpdate
		task.mu.Unlock()
		if ts.Before(cutoff) {
			delete(tm.tasks, id)
		}
	}
}

// UpdateProgress updates the progress of a task.
func (t *ExtractionTask) UpdateProgress(progress float64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Status = "extracting"
	t.Progress = progress
	t.LastUpdate = time.Now()
}

// SetComplete marks a task as complete.
func (t *ExtractionTask) SetComplete(vttPath string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Status = "complete"
	t.Progress = 100.0
	t.VTTPath = vttPath
	t.LastUpdate = time.Now()
}

// SetError marks a task as failed.
func (t *ExtractionTask) SetError(err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Status = "error"
	t.Error = err.Error()
	t.LastUpdate = time.Now()
}
