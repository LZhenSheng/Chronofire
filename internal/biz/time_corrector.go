package biz

import (
	"context"
	"github.com/BitofferHub/pkg/middlewares/log"
	"sync"
	"time"
)

// TimeCorrector 时钟校正器，周期性校正系统时钟漂移
type TimeCorrector struct {
	offset    time.Duration
	mu        sync.RWMutex
	tickerSec int64
}

func NewTimeCorrector(tickerSec int64) *TimeCorrector {
	return &TimeCorrector{
		offset:    0,
		tickerSec: tickerSec,
	}
}

// Now 返回校正后的当前时间
func (tc *TimeCorrector) Now() time.Time {
	tc.mu.RLock()
	defer tc.mu.RUnlock()
	return time.Now().Add(tc.offset)
}

// SetOffset 设置时间偏移量
func (tc *TimeCorrector) SetOffset(offset time.Duration) {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	tc.offset = offset
}

// Start 启动周期性校正
func (tc *TimeCorrector) Start(ctx context.Context) {
	ticker := time.NewTicker(time.Duration(tc.tickerSec) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tc.correctTime(ctx)
		}
	}
}

func (tc *TimeCorrector) correctTime(ctx context.Context) {
	// 简单实现：检测系统时间与预期时间的偏差
	now := time.Now()
	expected := tc.Now()
	drift := now.Sub(expected)

	if drift > time.Second || drift < -time.Second {
		log.WarnContextf(ctx, "时钟漂移检测: %v, 自动校正", drift)
		tc.SetOffset(tc.offset - drift)
	}
}
