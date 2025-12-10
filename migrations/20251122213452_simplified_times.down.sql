ALTER TABLE public.journey_leg 
	DROP CONSTRAINT journey_leg_journey_fk;

ALTER TABLE public.journey_date 
  DROP CONSTRAINT journey_date_journey_fk;

ALTER TABLE journey DROP CONSTRAINT journey_pk;
ALTER TABLE journey DROP schedule_type;
ALTER TABLE journey RENAME start_date to "date";
ALTER TABLE journey ADD CONSTRAINT journey_pk PRIMARY KEY (train_id, "date");
ALTER TABLE public.journey_leg DROP schedule_type;


DROP TABLE public.journey_date;
DROP TABLE public.schedule_type;

ALTER TABLE public.journey_leg RENAME COLUMN start_date TO "date";

ALTER TABLE public.journey_leg ALTER COLUMN depart_time TYPE timestamp with time zone USING NOW();
ALTER TABLE public.journey_leg ALTER COLUMN arrive_time TYPE timestamp with time zone USING NOW();
ALTER TABLE public.journey_leg DROP arrive_time_date;
ALTER TABLE public.journey_leg DROP depart_time_date;
