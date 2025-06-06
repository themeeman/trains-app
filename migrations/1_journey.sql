create table journey (
    rid CHAR(15) not null primary key,
    date date not null
);

create table location (
    tpl VARCHAR(7) not null primary key
);

create table location_platform (
    tpl CHAR(7) not null references location (tpl),
    plat VARCHAR(3) not null,
    primary key (tpl, plat),
    constraint chk_plat_nonempty check ( length(plat) > 0 )
);

create table journey_leg (
    id integer primary key generated always as identity,
    rid CHAR(15) not null references journey (rid),
    depart_loc VARCHAR(7) not null references location (tpl),
    arrive_loc VARCHAR(7) not null references location (tpl),
    depart_time timestamp with time zone not null,
    arrive_time timestamp with time zone not null,
    constraint chk_arrive_after_depart check ( arrive_time >= depart_time )
);

create unique index idx_id_depart on journey_leg (id, depart_loc);
create unique index idx_id_arrive on journey_leg (id, arrive_loc);
create index idx_rid_depart on journey_leg (rid, depart_loc);
create index idx_rid_arrive on journey_leg (rid, arrive_loc);
create index idx_depart on journey_leg (depart_time);
create index idx_arrive on journey_leg (arrive_time);

create table journey_leg_departure_platform (
    leg_id integer not null primary key,
    loc CHAR(7) not null references location (tpl),
    plat VARCHAR(3) not null,

    constraint fk_journey_leg foreign key (leg_id, loc) references journey_leg (id, depart_loc),
    constraint fk_plat foreign key (loc, plat) references location_platform (tpl, plat)
);

create table journey_leg_arrival_platform (
    leg_id integer not null primary key,
    loc CHAR(7) not null references location (tpl),
    plat VARCHAR(3) not null,

    constraint fk_journey_leg foreign key (leg_id, loc) references journey_leg (id, arrive_loc),
    constraint fk_plat foreign key (loc, plat) references location_platform (tpl, plat)
);
