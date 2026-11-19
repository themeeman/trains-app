ALTER TABLE public.journey_date ADD CONSTRAINT journey_date_unique UNIQUE (train_id, schedule_type, date);


ALTER TABLE public.schedule_type ADD "order" int2 DEFAULT 0 NOT NULL;
UPDATE public.schedule_type SET "order" = 1 WHERE "type" = 'overlay';

CREATE TABLE public.cancellation (
	train_id bpchar(6) NOT NULL,
	start_date date NOT NULL,
	"date" date NOT NULL,
	CONSTRAINT cancellation_pk PRIMARY KEY (train_id, date)
);

create materialized view schedule AS
select 
	journey_date.train_id,
	journey_date."date",
	journey_date.schedule_type,
	journey_date.utc_offset,
	journey_leg.depart_loc,
	journey_leg.arrive_loc,
	(
	journey_date."date"
	+ journey_leg.depart_time 
	+ journey_leg.depart_time_date * '1 day'::interval
	)
	as depart_date,
	(
	journey_date."date"
	+ journey_leg.arrive_time
	+ journey_leg.arrive_time_date  * '1 day'::interval
	)
	as arrive_date
from journey_date
inner join journey_leg ON
	journey_leg.train_id  = journey_date.train_id 
	and journey_leg.start_date = journey_date.start_date
	and journey_leg.schedule_type = journey_date.schedule_type
inner join (
	select * from (
		select 
			journey_date.train_id, schedule_type, journey_date."date",
			RANK() OVER(
				PARTITION BY journey_date.train_id, journey_date."date" 
				ORDER BY schedule_type."order" desc
			) AS r
		from journey_date
		inner join schedule_type on journey_date.schedule_type = schedule_type."type"
	) t where t.r = 1
) journey on journey_date.train_id = journey.train_id and journey_date.schedule_type  = journey.schedule_type and journey_date.date = journey.date
where 
(journey_date.date >= NOW()::date or (journey_date.date = NOW()::date - '1 day'::interval and journey_leg.arrive_time_date = 1))
and (journey_date.schedule_type = 'overlay' or (journey_date.train_id, journey_date."date") not in (
select cancellation.train_id, cancellation."date" from cancellation
))
with no data
;

CREATE INDEX schedule_depart_loc_idx ON public.schedule (depart_loc,depart_date);
CREATE INDEX schedule_train_id_idx ON public.schedule (train_id, date);
