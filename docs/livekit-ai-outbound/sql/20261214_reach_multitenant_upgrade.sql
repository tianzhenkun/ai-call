-- ============================================================================
-- Reach AI 多租户商业化接入：核心表归属字段、动态 BillingOwner 与 SIP 共享池增量迁移（幂等）
-- 适用库：ai_call (PostgreSQL)
-- ============================================================================

BEGIN;

-- 1. ai_call_record：放宽 tenant_id 长度并补齐 created_by 归属列
ALTER TABLE ai_call_record
    ALTER COLUMN tenant_id TYPE VARCHAR(64);
ALTER TABLE ai_call_record
    ADD COLUMN IF NOT EXISTS created_by BIGINT;
CREATE INDEX IF NOT EXISTS idx_ai_call_record_tenant_creator_started
    ON ai_call_record (tenant_id, created_by, started_at);

-- 历史记录通过 attempt -> outbound_task 回填 created_by
UPDATE ai_call_record r
SET created_by = t.created_by
FROM ai_call_outbound_attempt a
JOIN ai_call_outbound_task t ON t.id = a.task_id
WHERE a.call_id = r.call_id
  AND r.created_by IS NULL;

-- 2. ai_call_event / ai_call_asr_job / ai_call_semantic_analysis：补齐 tenant_id 并回填
ALTER TABLE ai_call_event
    ADD COLUMN IF NOT EXISTS tenant_id VARCHAR(64);
CREATE INDEX IF NOT EXISTS idx_ai_call_event_tenant_call
    ON ai_call_event (tenant_id, call_id);
UPDATE ai_call_event e
SET tenant_id = r.tenant_id
FROM ai_call_record r
WHERE r.call_id = e.call_id
  AND e.tenant_id IS NULL
  AND r.tenant_id IS NOT NULL;

ALTER TABLE ai_call_asr_job
    ADD COLUMN IF NOT EXISTS tenant_id VARCHAR(64);
UPDATE ai_call_asr_job j
SET tenant_id = r.tenant_id
FROM ai_call_record r
WHERE r.call_id = j.call_id
  AND j.tenant_id IS NULL
  AND r.tenant_id IS NOT NULL;

ALTER TABLE ai_call_semantic_analysis
    ADD COLUMN IF NOT EXISTS tenant_id VARCHAR(64);
UPDATE ai_call_semantic_analysis s
SET tenant_id = r.tenant_id
FROM ai_call_record r
WHERE r.call_id = s.call_id
  AND s.tenant_id IS NULL
  AND r.tenant_id IS NOT NULL;

-- 3. ai_call_prompt_profile：放宽 tenant_id 并补审计归属列
ALTER TABLE ai_call_prompt_profile
    ALTER COLUMN tenant_id TYPE VARCHAR(64);
ALTER TABLE ai_call_prompt_profile
    ADD COLUMN IF NOT EXISTS created_by BIGINT,
    ADD COLUMN IF NOT EXISTS updated_by BIGINT;

-- 4. 外呼任务 / 异常补呼批次 / 邮件任务 / 计费 Outbox：固化 billing_owner_type 与 billing_owner_id
ALTER TABLE ai_call_outbound_task
    ADD COLUMN IF NOT EXISTS billing_owner_type VARCHAR(16) NOT NULL DEFAULT 'USER',
    ADD COLUMN IF NOT EXISTS billing_owner_id VARCHAR(64);
UPDATE ai_call_outbound_task
SET billing_owner_id = created_by::text
WHERE billing_owner_id IS NULL;

ALTER TABLE ai_call_outbound_exception_batch
    ALTER COLUMN active_slot TYPE VARCHAR(64);
ALTER TABLE ai_call_outbound_exception_batch
    ADD COLUMN IF NOT EXISTS billing_owner_type VARCHAR(16) NOT NULL DEFAULT 'USER',
    ADD COLUMN IF NOT EXISTS billing_owner_id VARCHAR(64);
UPDATE ai_call_outbound_exception_batch
SET billing_owner_id = created_by::text
WHERE billing_owner_id IS NULL;

ALTER TABLE reach_credit_usage_outbox
    ADD COLUMN IF NOT EXISTS owner_type VARCHAR(16) NOT NULL DEFAULT 'USER';

ALTER TABLE reach_email_task
    ADD COLUMN IF NOT EXISTS billing_owner_type VARCHAR(16) NOT NULL DEFAULT 'USER',
    ADD COLUMN IF NOT EXISTS billing_owner_id VARCHAR(64);
UPDATE reach_email_task
SET billing_owner_id = owner_id
WHERE billing_owner_id IS NULL;

-- 5. SIP 线路表：补齐管理归属、共享池范围与物理全局并发上限
ALTER TABLE ai_call_sip_line
    ADD COLUMN IF NOT EXISTS managed_by VARCHAR(16) NOT NULL DEFAULT 'PLATFORM',
    ADD COLUMN IF NOT EXISTS trunk_scope VARCHAR(32) NOT NULL DEFAULT 'TENANT_DEDICATED',
    ADD COLUMN IF NOT EXISTS global_max_concurrency INTEGER;

-- 将 000000 下当前已启用且标记为默认正式外呼的线路提升为平台共享池默认线路（供新租户开箱回落）
UPDATE ai_call_sip_line
SET managed_by = 'PLATFORM',
    trunk_scope = 'PLATFORM_SHARED',
    global_max_concurrency = COALESCE(global_max_concurrency, max_concurrency)
WHERE tenant_id = '000000'
  AND default_marker = 'OUTBOUND'
  AND enabled IS TRUE
  AND deleted IS FALSE;

COMMIT;
