CREATE INDEX IF NOT EXISTS journey_date_date_idx ON public.journey_date USING btree (date);
CREATE TABLE public.journey_date_offset (
	train_id varchar NOT NULL,
	start_date date NOT NULL,
	schedule_type varchar NOT NULL REFERENCES public.schedule_type,
	train_date date NOT NULL,
	date_offset int2 NOT NULL,
	"date" date NOT NULL,

  PRIMARY KEY (train_id, start_date, schedule_type, train_date, date_offset),
  CONSTRAINT journey_date_offset_fk FOREIGN KEY (train_id, start_date, schedule_type, train_date) REFERENCES journey_date
);
