-- A per-row format lets newer engines upgrade projects lazily.
ALTER TABLE projects ADD COLUMN format INTEGER NOT NULL DEFAULT 1;
