DROP materialized view schedule;
ALTER TABLE public.journey_date DROP CONSTRAINT journey_date_unique;
DROP TABLE cancellation;