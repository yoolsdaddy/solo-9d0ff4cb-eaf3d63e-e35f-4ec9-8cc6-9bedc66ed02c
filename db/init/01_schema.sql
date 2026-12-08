-- 样例心跳数据：普通堆表（非分区、非日志表）
CREATE TABLE IF NOT EXISTS device_heartbeat (
    device_id    text PRIMARY KEY,
    heartbeat_at timestamptz NOT NULL,
    updated_at   timestamptz NOT NULL DEFAULT now()
);

INSERT INTO device_heartbeat (device_id, heartbeat_at) VALUES
    ('dev-01', '2026-12-07 08:00:00+08'),
    ('dev-02', '2026-12-07 08:00:00+08'),
    ('dev-03', '2026-12-07 08:00:00+08'),
    ('dev-04', '2026-12-07 08:00:00+08'),
    ('dev-05', '2026-12-07 08:00:00+08')
ON CONFLICT (device_id) DO NOTHING;
