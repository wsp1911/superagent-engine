-- A per-row format lets newer engines upgrade instances lazily.
ALTER TABLE instances ADD COLUMN format INTEGER NOT NULL DEFAULT 1;
