ALTER TABLE instance_settings
    ALTER COLUMN pu_mqtt_max_clients SET DEFAULT 8192,
    ALTER COLUMN pu_mqtt_max_client_connection_rate SET DEFAULT '100/s',
    ALTER COLUMN pu_mqtt_client_max_messages_rate SET DEFAULT '30000/s',
    ALTER COLUMN pu_mqtt_client_max_bytes_rate SET DEFAULT '4MB/s';

UPDATE instance_settings SET pu_mqtt_max_clients = 8192
WHERE pu_mqtt_max_clients = 1024;

UPDATE instance_settings SET pu_mqtt_max_client_connection_rate = '100/s'
WHERE pu_mqtt_max_client_connection_rate = '20/s';

UPDATE instance_settings SET pu_mqtt_client_max_messages_rate = '30000/s'
WHERE pu_mqtt_client_max_messages_rate = '30/s';

UPDATE instance_settings SET pu_mqtt_client_max_bytes_rate = '4MB/s'
WHERE pu_mqtt_client_max_bytes_rate = '1MB/s';
