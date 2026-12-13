ALTER TABLE instance_settings ALTER COLUMN pu_instance_user_auth_token_expiration SET DEFAULT 604800;

UPDATE instance_settings
   SET pu_instance_user_auth_token_expiration = 604800
 WHERE pu_instance_user_auth_token_expiration = 2678400;
