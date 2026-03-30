-- 性能优化：添加索引支持高效查询

-- timer_task表索引优化
-- 1. 时间范围查询索引（trigger查询使用）
CREATE INDEX idx_run_timer_status ON timer_task(run_timer, status);

-- 2. 复合索引优化（已有唯一索引 idx_timer_id_run_timer 可复用）

-- xtimer表索引优化
-- 1. 状态查询索引（migrator批量查询使用）
CREATE INDEX idx_status ON xtimer(status);

-- 2. app查询索引
CREATE INDEX idx_app ON xtimer(app);
