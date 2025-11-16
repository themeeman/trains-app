-- public.location_long_lat foreign keys


CREATE TABLE IF NOT EXISTS public.location_long_lat (
	tpl varchar NOT NULL,
	long float8 NOT NULL,
	lat float8 NOT NULL,
	CONSTRAINT location_long_lat_pk PRIMARY KEY (tpl)
);

-- ALTER TABLE public.location_long_lat ADD CONSTRAINT location_long_lat_location_fk FOREIGN KEY (tpl) REFERENCES public."location"(tpl);
