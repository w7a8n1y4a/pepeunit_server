CREATE INDEX units_io_visibility_created_idx ON units_io (visibility_level, create_datetime) INCLUDE (uuid, type);
