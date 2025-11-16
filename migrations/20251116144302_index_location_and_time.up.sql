-- Add up migration script here
CREATE INDEX IF NOT EXISTS journey_leg_arrive_loc_idx ON public.journey_leg USING btree (arrive_loc, arrive_time);
CREATE INDEX IF NOT EXISTS journey_leg_depart_loc_idx ON public.journey_leg USING btree (depart_loc, depart_time);
DROP index idx_rid_depart;
DROP index idx_rid_arrive;

