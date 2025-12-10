-- Add down migration script here
DROP INDEX schedule_train_id_idx;
DROP INDEX schedule_depart_loc_idx;

DROP materialized view schedule;
