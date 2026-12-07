UPDATE units_io
SET is_data_pipe_active = true,
    data_pipe_yml = '{
        "active_period": {"type": "Permanent"},
        "filters": {"type_input_value": "Text", "max_rate": 0, "last_unique_check": false, "max_size": 0},
        "processing_policy": {"policy_type": "TimeWindow", "time_window_size": 86400}
    }'
WHERE type = 'Output' AND topic_name = 'log'
    AND NULLIF(btrim(data_pipe_yml), '') IS NULL;

ALTER TABLE instance_settings DROP COLUMN pu_instance_unit_log_expiration;
