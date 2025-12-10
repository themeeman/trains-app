CREATE TABLE public.schedule_type (
	"type" varchar NOT NULL PRIMARY KEY
);
INSERT INTO public.schedule_type ("type") VALUES
	 ('permanent'),
	 ('overlay'),
	 ('new');
ALTER TABLE public.journey_leg 
	DROP CONSTRAINT IF EXISTS journey_leg_journey_fk;

ALTER TABLE journey DROP CONSTRAINT journey_pk;
ALTER TABLE journey ADD schedule_type varchar REFERENCES public.schedule_type;
ALTER TABLE journey RENAME COLUMN "date" TO start_date;
ALTER TABLE journey ADD CONSTRAINT journey_pk PRIMARY KEY (train_id, "start_date", "schedule_type");

CREATE TABLE public.journey_date (
	train_id varchar NOT NULL,
	start_date date NOT NULL,
	schedule_type varchar NOT NULL REFERENCES public.schedule_type,
	"date" date NOT NULL,
	utc_offset int2 NOT NULL,
	PRIMARY KEY (train_id,start_date,schedule_type,"date")
);

ALTER TABLE public.journey_date 
	ADD CONSTRAINT journey_date_journey_fk FOREIGN KEY (train_id, start_date, "schedule_type") REFERENCES journey;

ALTER TABLE public.journey_leg DROP CONSTRAINT IF EXISTS chk_arrive_after_depart;
ALTER TABLE public.journey_leg ALTER COLUMN depart_time TYPE time without time zone USING depart_time::time without time zone;
ALTER TABLE public.journey_leg ALTER COLUMN arrive_time TYPE time without time zone USING arrive_time::time without time zone;
ALTER TABLE public.journey_leg ADD arrive_time_date int2 NOT NULL;
ALTER TABLE public.journey_leg ADD depart_time_date int2 NOT NULL;
ALTER TABLE public.journey_leg ADD schedule_type varchar NOT NULL;
ALTER TABLE public.journey_leg RENAME COLUMN "date" TO start_date;

ALTER TABLE public.journey_leg 
	ADD CONSTRAINT journey_leg_journey_fk FOREIGN KEY (train_id, start_date, "schedule_type") REFERENCES journey;
