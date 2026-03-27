# Database

This folder contains the local PostgreSQL assets for the persistence assignment.

## Start PostgreSQL

```bash
cd database
docker compose -f docker-compose.postgres.yml up -d
```

Default connection settings:

- Host: `localhost`
- Port: `5432`
- Database: `chatflow`
- Username: `chatflow`
- Password: `chatflowpass`

## Schema

- `01-schema.sql` creates the base message table, rollup tables, the analytics guard table, and the required indexes.

## Backup / Restore

Backup:

```bash
./database/backup-local.sh
```

Restore:

```bash
./database/restore-local.sh database/backups/<file>.sql
```
