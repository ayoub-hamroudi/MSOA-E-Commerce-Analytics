#!/bin/sh
# Official MySQL NEW-volume bootstrap; works both sourced and executable on Windows bind mounts.
set -eu
test -s /run/analytics-bootstrap/runtime-password || exit 1
runtime_hex=$(od -An -tx1 -v /run/analytics-bootstrap/runtime-password | tr -d ' \n')
MYSQL_PWD="${MYSQL_ROOT_PASSWORD:?Official bootstrap context required}" mysql --protocol=SOCKET -uroot --database=analytics_db <<SQL
SET @runtime_password = CONVERT(0x${runtime_hex} USING utf8mb4);
SET @create_runtime = CONCAT('CREATE USER ''analytics_runtime''@''%'' IDENTIFIED BY ', QUOTE(@runtime_password));
PREPARE create_runtime FROM @create_runtime;
EXECUTE create_runtime;
DEALLOCATE PREPARE create_runtime;
GRANT SELECT,INSERT,UPDATE,DELETE ON analytics_db.* TO 'analytics_runtime'@'%';
SET @runtime_password=NULL;
SET @create_runtime=NULL;
SQL
unset runtime_hex
