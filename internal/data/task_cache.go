package data

import (
	"context"
	"fmt"
	"github.com/BitofferHub/xtimer/internal/biz"
	"github.com/BitofferHub/xtimer/internal/conf"
	"github.com/BitofferHub/xtimer/internal/constant"
	"github.com/BitofferHub/xtimer/internal/utils"
	"github.com/redis/go-redis/v9"
	"strconv"
	"time"
)

type TaskCache struct {
	confData *conf.Data
	data     *Data
}

func NewTaskCache(confData *conf.Data, data *Data) *TaskCache {
	return &TaskCache{confData: confData, data: data}
}

func (t *TaskCache) BatchCreateTasks(ctx context.Context, tasks []*biz.TimerTask) error {
	if len(tasks) == 0 {
		return nil
	}

	// 按分片key分组，减少pipeline操作
	taskGroups := make(map[string][]redis.Z)
	expireMap := make(map[string]time.Duration)

	for _, task := range tasks {
		tableName := t.GetTableName(task)
		member := redis.Z{Score: float64(task.RunTimer), Member: utils.UnionTimerIDUnix(uint(task.TimerID), task.RunTimer)}
		taskGroups[tableName] = append(taskGroups[tableName], member)

		// 冷热分区：zset根据执行时间自动过期，实现数据冷热分离
		if _, exists := expireMap[tableName]; !exists {
			expireMap[tableName] = time.Until(time.UnixMilli(task.RunTimer).Add(24 * time.Hour))
		}
	}

	err := t.data.cache.Pipeline(ctx, func(pipe redis.Pipeliner) error {
		for tableName, members := range taskGroups {
			pipe.ZAdd(ctx, tableName, members...)
			pipe.Expire(ctx, tableName, expireMap[tableName])
		}
		return nil
	})
	return err
}

func (t *TaskCache) GetTasksByTime(ctx context.Context, table string, start, end int64) ([]*biz.TimerTask, error) {
	timerIDUnixs, err := t.data.cache.ZRangeByScore(ctx, table, strconv.FormatInt(start, 10), strconv.FormatInt(end-1, 10))
	if err != nil {
		return nil, err
	}

	tasks := make([]*biz.TimerTask, 0, len(timerIDUnixs))
	for _, timerIDUnix := range timerIDUnixs {
		timerID, unix, _ := utils.SplitTimerIDUnix(timerIDUnix)
		tasks = append(tasks, &biz.TimerTask{
			TimerID:  int64(timerID),
			RunTimer: unix,
		})
	}

	return tasks, nil
}

func (t *TaskCache) GetTableName(task *biz.TimerTask) string {
	maxBucket := t.confData.Scheduler.BucketsNum
	return fmt.Sprintf("%s_%d", time.UnixMilli(task.RunTimer).Format(constant.MinuteFormat), int64(task.TimerID)%int64(maxBucket))
}

// DeleteExecutedTasks 删除已执行的任务，避免重复触发
func (t *TaskCache) DeleteExecutedTasks(ctx context.Context, tasks []*biz.TimerTask) error {
	if len(tasks) == 0 {
		return nil
	}

	taskGroups := make(map[string][]any)
	for _, task := range tasks {
		tableName := t.GetTableName(task)
		member := utils.UnionTimerIDUnix(uint(task.TimerID), task.RunTimer)
		taskGroups[tableName] = append(taskGroups[tableName], member)
	}

	return t.data.cache.Pipeline(ctx, func(pipe redis.Pipeliner) error {
		for tableName, members := range taskGroups {
			pipe.ZRem(ctx, tableName, members...)
		}
		return nil
	})
}
