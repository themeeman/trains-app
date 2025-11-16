DROP VIEW public.journey_leg_train;

ALTER TABLE public.journey_leg DROP CONSTRAINT journey_leg_rid_fkey;
ALTER TABLE public.journey_leg RENAME COLUMN rid TO train_id;
ALTER TABLE public.journey_leg ALTER COLUMN train_id TYPE bpchar(6) USING train_id::bpchar(6);
ALTER TABLE public.journey_leg ADD "date" date NOT NULL;
CREATE INDEX journey_leg_train_id_idx ON public.journey_leg (train_id,"date");

ALTER TABLE public.journey DROP CONSTRAINT journey_pkey;
ALTER TABLE public.journey DROP CONSTRAINT journey_train_id_fkey;
ALTER TABLE public.journey DROP COLUMN train_id;
ALTER TABLE public.journey RENAME COLUMN rid TO train_id;
ALTER TABLE public.journey ALTER COLUMN train_id TYPE bpchar(6) USING train_id::bpchar(6);
ALTER TABLE public.journey ADD CONSTRAINT journey_pk PRIMARY KEY (train_id,"date");
ALTER TABLE public.journey ADD CONSTRAINT journey_train_fk FOREIGN KEY (train_id) REFERENCES public.train(train_id);
ALTER TABLE public.journey_leg ADD CONSTRAINT journey_leg_journey_fk FOREIGN KEY (train_id,"date") REFERENCES public.journey(train_id,"date");


ALTER TABLE public.train ALTER COLUMN train_id TYPE bpchar(6) USING train_id::bpchar(6);
