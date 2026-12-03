package model

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUnfinishedTaskQueriesRespectStatusesAndProgress(t *testing.T) {
	DB.Exec("DELETE FROM tasks")
	truncateTables(t)

	now := time.Now().Unix()

	insertTask(t, &Task{TaskID: "t-success", Status: TaskStatusSuccess, Progress: "100%", SubmitTime: now - 3600})
	insertTask(t, &Task{TaskID: "t-failure", Status: TaskStatusFailure, Progress: "20%", SubmitTime: now - 3600})
	insertTask(t, &Task{TaskID: "t-inprog-done-pct", Status: TaskStatusInProgress, Progress: "100%", SubmitTime: now - 3600})

	assert.False(t, HasUnfinishedSyncTasks(), "仅含终态或 100% 进度任务时应返回 false")
	assert.Empty(t, GetAllUnFinishSyncTasks(10))
	assert.Empty(t, GetTimedOutUnfinishedTasks(now-600, 10))

	insertTask(t, &Task{TaskID: "t-inprog", Status: TaskStatusInProgress, Progress: "50%", SubmitTime: now - 1200})
	insertTask(t, &Task{TaskID: "t-queued", Status: TaskStatusQueued, Progress: "0%", SubmitTime: now - 100})
	insertTask(t, &Task{TaskID: "t-empty-status", Status: "", Progress: "", SubmitTime: now - 1500})

	assert.True(t, HasUnfinishedSyncTasks(), "存在未完成任务时必须精确命中")

	all := GetAllUnFinishSyncTasks(10)
	require.Len(t, all, 3)
	gotIDs := make([]string, 0, len(all))
	for _, item := range all {
		gotIDs = append(gotIDs, item.TaskID)
	}
	assert.ElementsMatch(t, []string{"t-inprog", "t-queued", "t-empty-status"}, gotIDs)

	timedOut := GetTimedOutUnfinishedTasks(now-600, 10)
	require.Len(t, timedOut, 2)
	timedOutIDs := make([]string, 0, len(timedOut))
	for _, item := range timedOut {
		timedOutIDs = append(timedOutIDs, item.TaskID)
	}
	assert.ElementsMatch(t, []string{"t-inprog", "t-empty-status"}, timedOutIDs)
}
