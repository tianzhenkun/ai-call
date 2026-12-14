-- 发布 Python 服务前执行。首次写入时按租户收集存量变量，不改历史场景和任务。
CREATE TABLE IF NOT EXISTS ai_call_prompt_variable_library (
    tenant_id varchar(20) PRIMARY KEY,
    revision integer NOT NULL DEFAULT 0,
    definitions_json text NOT NULL,
    updated_at timestamptz NOT NULL,
    updated_by bigint
);
