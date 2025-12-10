-- Add up migration script here
create or replace function schedule_type_max(a varchar, b varchar) returns varchar
		language sql
		immutable
		RETURNS NULL ON NULL input
		return case 
	when a = 'overlay' then 'overlay' else b
end;

CREATE or replace AGGREGATE schedule_max (varchar)
(
    sfunc = schedule_type_max,
    stype = varchar,
    initcond = 'new'
);

create materialized view schedule AS
select 
  journey_date_offset.train_id,
	journey_date_offset.start_date,
	journey_date_offset.schedule_type as schedule_type,
	journey_date.utc_offset,
	journey_leg.depart_loc,
	journey_leg.arrive_loc,
	(
	journey_date_offset."date"
	+ journey_leg.depart_time 
	)
	as depart_date,
	(
	journey_date_offset."date"
	+ journey_leg.arrive_time 
	)
	as arrive_date
from journey_date_offset
inner join journey_leg ON
	journey_leg.train_id  = journey_date_offset.train_id 
	and journey_leg.start_date = journey_date_offset.start_date
	and journey_leg.schedule_type = journey_date_offset.schedule_type
	and journey_leg.depart_time_date  = journey_date_offset.date_offset
inner join journey_date ON
	journey_date.train_id  = journey_date_offset.train_id 
	and journey_date.start_date = journey_date_offset.start_date
	and journey_date.schedule_type = journey_date_offset.schedule_type
	and journey_date.date = journey_date_offset.train_date
inner join (
    select 
		train_id, 
        schedule_max(journey.schedule_type) as schedule_type, 
        start_date
	from journey  
	group by train_id, journey.start_date
	) journey 
    on journey_date_offset.train_id = journey.train_id 
    and journey_date_offset.schedule_type  = journey.schedule_type 
    and journey_date_offset.start_date  = journey.start_date 
where journey_date_offset.date >= NOW()::date
WITH NO DATA
;

CREATE INDEX schedule_depart_loc_idx ON public.schedule (depart_loc,depart_date);
CREATE INDEX schedule_train_id_idx ON public.schedule (train_id, start_date, schedule_type);
