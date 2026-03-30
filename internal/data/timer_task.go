package data

import (
	"context"
	"github.com/BitofferHub/xtimer/internal/biz"
	"gorm.io/gorm/clause"
)

type timerTaskRepo struct {
	data *Data
}

func NewTimerTaskRepo(data *Data) biz.TimerTaskRepo {
	return &timerTaskRepo{
		data: data,
	}
}

func (r *timerTaskRepo) BatchSave(ctx context.Context, g []*biz.TimerTask) error {
	// 性能优化：批量插入，使用OnConflict避免重复
	if len(g) == 0 {
		return nil
	}

	// 分批插入，避免单次插入过多
	batchSize := 500
	for i := 0; i < len(g); i += batchSize {
		end := min(i+batchSize, len(g))

		err := r.data.DB(ctx).Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "timer_id"}, {Name: "run_timer"}},
			DoUpdates: clause.AssignmentColumns([]string{}),
		}).Create(g[i:end]).Error

		if err != nil {
			return err
		}
	}
	return nil
}

func (r *timerTaskRepo) Update(ctx context.Context, g *biz.TimerTask) (*biz.TimerTask, error) {
	err := r.data.db.WithContext(ctx).Where("task_id = ?", g.TaskID).Updates(g).Error
	return g, err
}

func (r *timerTaskRepo) GetTasksByTimeRange(ctx context.Context, startTime int64, endTime int64, status int) ([]*biz.TimerTask, error) {
	var tasks []*biz.TimerTask
	// 性能优化：使用索引 idx_run_timer_status，限制返回数量
	err := r.data.db.WithContext(ctx).
		Where("run_timer >= ? AND run_timer <= ? AND status = ?", startTime, endTime, status).
		Limit(10000).
		Find(&tasks).Error
	if err != nil {
		return nil, err
	}
	return tasks, nil
}

func (r *timerTaskRepo) GetTasksByTimerIdAndRunTimer(ctx context.Context, timerId int64, runTimer int64) (*biz.TimerTask, error) {
	var task *biz.TimerTask
	err := r.data.db.WithContext(ctx).
		Where("timer_id = ?", timerId).
		Where("run_timer = ?", runTimer).
		First(&task).Error
	if err != nil {
		return nil, err
	}
	return task, nil
}
