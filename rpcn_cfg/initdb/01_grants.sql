-- Grant replication privileges to cdc_user.
-- MYSQL_USER/MYSQL_PASSWORD already create the user; we just add replication grants.
-- In MySQL 8, GRANT flushes privileges automatically so FLUSH PRIVILEGES is not needed.
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'cdc_user'@'%';
GRANT RELOAD ON *.* TO 'cdc_user'@'%';
GRANT FLUSH_TABLES ON *.* TO 'cdc_user'@'%';
FLUSH PRIVILEGES;
