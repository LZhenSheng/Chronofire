package biz

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/BitofferHub/pkg/middlewares/lock"
	"github.com/BitofferHub/pkg/middlewares/log"
	v1 "github.com/BitofferHub/proto_center/api/xtimer/v1"
	"github.com/BitofferHub/xtimer/internal/conf"
	"github.com/BitofferHub/xtimer/internal/constant"
	"github.com/BitofferHub/xtimer/internal/utils"
	"time"
)

// xtimerUseCase is a User usecase.
type ExecutorUseCase struct {
	confData   *conf.Data
	httpClient *JSONClient
	timerRepo  TimerRepo
	taskRepo   TimerTaskRepo
}

// NewUserUseCase new a User usecase.
func NewExecutorUseCase(confData *conf.Data, timerRepo TimerRepo, taskRepo TimerTaskRepo, taskCache TaskCache, httpClient *JSONClient) *ExecutorUseCase {
	return &ExecutorUseCase{
		confData:   confData,
		timerRepo:  timerRepo,
		taskRepo:   taskRepo,
		httpClient: httpClient,
	}
}

func (w *ExecutorUseCase) Work(ctx context.Context, timerIDUnixKey string) error {
	// 拿到消息，查询一次完整的 timer 定义
	timerID, unix, err := utils.SplitTimerIDUnix(timerIDUnixKey)
	if err != nil {
		return err
	}
	return w.executeAndPostProcess(ctx, timerID, unix)
}

func (w *ExecutorUseCase) executeAndPostProcess(ctx context.Context, timerID int64, unix int64) error {
	execStart := time.Now()
	defer func() {
		log.InfoContextf(ctx, "[性能埋点-执行] timerId=%d, runTimer=%d, cost=%dms", timerID, unix, time.Since(execStart).Milliseconds())
	}()

	// 分布式锁：确保多节点并发下只执行一次
	lockKey := fmt.Sprintf("exec_lock_%d_%d", timerID, unix)
	locker := lock.NewRedisLock(lockKey, lock.WithExpireSeconds(60))
	if err := locker.Lock(ctx); err != nil {
		log.InfoContextf(ctx, "task already locked by another node, skip: %s", lockKey)
		return nil
	}
	defer locker.Unlock(ctx)

	// 查询任务状态，确保幂等性
	task, err := w.taskRepo.GetTasksByTimerIdAndRunTimer(ctx, timerID, unix)
	if err != nil {
		return fmt.Errorf("get task failed, timerID: %d, runTimer: %d, err: %w", timerID, unix, err)
	}

	// 状态机保护：已执行的任务不再重复执行
	if task.Status != constant.NotRunned.ToInt() {
		log.WarnContextf(ctx, "task already executed, timerID: %d, runTimer: %d, status: %d", timerID, unix, task.Status)
		return nil
	}

	// 未执行，则查询 timer 完整的定义，执行回调
	timer, err := w.timerRepo.FindByID(ctx, timerID)
	if err != nil {
		return fmt.Errorf("get timer failed, id: %d, err: %w", timerID, err)
	}

	// 定时器已经处于去激活态，则无需处理任务
	if timer.Status != constant.Enabled.ToInt() {
		log.WarnContextf(ctx, "timer has alread been unabled, timerID: %d", timerID)
		return nil
	}

	execTime := time.Now()
	resp, err := w.execute(ctx, timer)
	return w.postProcess(ctx, resp, err, uint(timerID), unix, execTime)
}

func (w *ExecutorUseCase) execute(ctx context.Context, timer *Timer) (map[string]any, error) {
	var (
		resp map[string]any
		err  error
	)

	notifyHTTPParam := v1.NotifyHTTPParam{}
	err = json.Unmarshal([]byte(timer.NotifyHTTPParam), &notifyHTTPParam)
	if err != nil {
		log.Errorf("json unmarshal for NotifyHTTPParam err %s", err.Error())
		return nil, err
	}

	// 简单支持POST就行
	err = w.httpClient.Post(ctx, notifyHTTPParam.Url, notifyHTTPParam.Header, notifyHTTPParam.Body, &resp)
	return resp, err
}

func (w *ExecutorUseCase) postProcess(ctx context.Context, resp map[string]any, execErr error, timerID uint, unix int64, execTime time.Time) error {

	task, err := w.taskRepo.GetTasksByTimerIdAndRunTimer(ctx, int64(timerID), unix)
	if err != nil {
		return fmt.Errorf("get task failed, timerID: %d, runTimer: %d, err: %w", timerID, unix, err)
	}

	// 状态机：NotRunned -> Successed/Failed
	// output
	if execErr != nil {
		task.Output = execErr.Error()
		task.Status = constant.Failed.ToInt()
	} else {
		respBody, _ := json.Marshal(resp)
		task.Output = string(respBody)
		task.Status = constant.Successed.ToInt()
	}

	// 执行耗时（实际执行时间 - 预定执行时间）
	task.CostTime = int(execTime.UnixMilli() - task.RunTimer)

	// 原子更新状态，确保一致性
	_, err = w.taskRepo.Update(ctx, task)
	if err != nil {
		return fmt.Errorf("task postProcess failed, timerID: %d, runTimer: %d, err: %w", timerID, unix, err)
	}

	return nil
}
