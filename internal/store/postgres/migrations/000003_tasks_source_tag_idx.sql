-- +goose Up

CREATE INDEX tasks_source_tag_idx
    ON tasks (atespace, (data #>> '{status,sourceTag}'), saved_at DESC, name)
    WHERE (data #>> '{status,sourceTag}') IS NOT NULL;
