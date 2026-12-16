-- +goose Up
CREATE INDEX IF NOT EXISTS idx_request_logs_request_id ON request_logs (request_id);
CREATE INDEX IF NOT EXISTS idx_request_logs_model_ts ON request_logs (model, ts DESC);
CREATE INDEX IF NOT EXISTS idx_request_logs_status_id ON request_logs (status, id DESC);

-- +goose Down
DROP INDEX IF EXISTS idx_request_logs_status_id;
DROP INDEX IF EXISTS idx_request_logs_model_ts;
DROP INDEX IF EXISTS idx_request_logs_request_id;
