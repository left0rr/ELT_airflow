#!/bin/bash

set -e
set -u

function create_user_and_database() {
    local username="$1"
    local password="$2"
    local database="$3"

    echo "Creating user '$username' with password '$password' and database '$database'..."
    psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" <<-EOSQL
        CREATE USER $username WITH PASSWORD '$password';
        CREATE DATABASE $database;
        GRANT ALL PRIVILEGES ON DATABASE $database TO $username;
EOSQL
}

#metadata database
create_user_and_database "$METADATA_DATABASE_USERNAME" "$METADATA_DATABASE_PASSWORD" "$METADATA_DATABASE_NAME"

#celery database
create_user_and_database "$CELERY_DATABASE_USERNAME" "$CELERY_DATABASE_PASSWORD" "$CELERY_DATABASE_NAME"

#airflow database
create_user_and_database "$ELT_DATABASE_USERNAME" "$ELT_DATABASE_PASSWORD" "$ELT_DATABASE_NAME"

echo "All users and databases created successfully."