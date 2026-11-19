CREATE TABLE public.location_ord (
	tiploc varchar(7) NOT NULL,
	east int2 NOT NULL,
	north int2 NOT NULL,
	CONSTRAINT location_ord_pk PRIMARY KEY (tiploc)
);

CREATE TABLE public.other_links (
	"type" varchar NOT NULL,
	origin_crs bpchar(3) NOT NULL,
	dest_crs bpchar(3) NOT NULL,
	start_time time NOT NULL,
	end_time time NOT NULL,
	length interval minute NOT NULL,
	day_of_week int2 NOT NULL,
	start_date date NOT NULL,
	end_date date NOT NULL,
	CONSTRAINT other_links_pk PRIMARY KEY (type, origin_crs, dest_crs, start_time, end_time, day_of_week, start_date, end_date)
);