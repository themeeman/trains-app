-- Add down migration script here
DROP INDEX journey_leg_arrive_loc_idx;
DROP INDEX journey_leg_depart_loc_idx;
create index idx_rid_depart on journey_leg (rid, depart_loc);
create index idx_rid_arrive on journey_leg (rid, arrive_loc);
