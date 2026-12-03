ALTER TABLE instance_settings
    ALTER COLUMN pu_mqtt_max_clients SET DEFAULT 1024,
    ALTER COLUMN pu_mqtt_max_client_connection_rate SET DEFAULT '20/s',
    ALTER COLUMN pu_mqtt_client_max_messages_rate SET DEFAULT '30/s',
    ALTER COLUMN pu_mqtt_client_max_bytes_rate SET DEFAULT '1MB/s';

UPDATE instance_settings SET pu_mqtt_max_clients = 1024
WHERE pu_mqtt_max_clients = 8192;

UPDATE instance_settings SET pu_mqtt_max_client_connection_rate = '20/s'
WHERE pu_mqtt_max_client_connection_rate = '100/s';

UPDATE instance_settings SET pu_mqtt_client_max_messages_rate = '30/s'
WHERE pu_mqtt_client_max_messages_rate = '30000/s';

UPDATE instance_settings SET pu_mqtt_client_max_bytes_rate = '1MB/s'
WHERE pu_mqtt_client_max_bytes_rate = '4MB/s';
