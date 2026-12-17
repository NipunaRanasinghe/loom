-- Principal groups, their members and the collection tree under the Postgres authority
-- (server/core/pg_groups.py): the heads of every row, copied once from the ClickHouse
-- tables `loom.principal_groups` and `loom.collections` at the first boot, whose rows stay
-- frozen. The columns are the ClickHouse tables' under the same names and defaults
-- (tests/unit/test_pg_groups.py keeps them alike), except a group's `members` array: each
-- member is a row of `principal_group_members`. `version` is set by Postgres under the row
-- lock.
CREATE TABLE IF NOT EXISTS loom.principal_groups (
    org text COLLATE "C" NOT NULL,
    group_id text COLLATE "C" NOT NULL,
    display_name text NOT NULL DEFAULT '',
    external_id text NOT NULL DEFAULT '',
    deleted boolean NOT NULL DEFAULT false,
    created_at timestamptz(3) NOT NULL DEFAULT now(),
    updated_at timestamptz(3) NOT NULL DEFAULT now(),
    version bigint NOT NULL DEFAULT 0 CHECK (version >= 0),
    PRIMARY KEY (org, group_id)
) WITH (fillfactor = 90);
-- One row a member: a SCIM change inserts or deletes the members it changes.
CREATE TABLE IF NOT EXISTS loom.principal_group_members (
    org text COLLATE "C" NOT NULL,
    group_id text COLLATE "C" NOT NULL,
    member text COLLATE "C" NOT NULL,
    PRIMARY KEY (org, group_id, member),
    FOREIGN KEY (org, group_id) REFERENCES loom.principal_groups ON DELETE CASCADE
);
-- A principal's groups, which a request's grants expand to: one range a principal.
CREATE INDEX IF NOT EXISTS principal_group_members_by_member
ON loom.principal_group_members (org, member);
CREATE TABLE IF NOT EXISTS loom.collections (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    parent text COLLATE "C" NOT NULL DEFAULT '',
    owner text COLLATE "C" NOT NULL DEFAULT '',
    created_at timestamptz(3) NOT NULL DEFAULT now(),
    deleted boolean NOT NULL DEFAULT false,
    version bigint NOT NULL DEFAULT 0 CHECK (version >= 0),
    PRIMARY KEY (org, namespace)
) WITH (fillfactor = 90);
-- The collections a user created, which a user erasure blanks.
CREATE INDEX IF NOT EXISTS collections_by_owner ON loom.collections (org, owner);
-- A collection's live children, which a create by title and a delete read.
CREATE INDEX IF NOT EXISTS collections_by_parent
ON loom.collections (org, parent) WHERE NOT deleted;
