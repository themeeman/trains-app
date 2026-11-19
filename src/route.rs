use std::{cmp::Reverse, collections::{BinaryHeap, HashMap}, fmt, mem};

use chrono::{DateTime, Duration, NaiveDate, NaiveDateTime};
use chrono_tz::{Europe::London, Tz};
use juniper::{GraphQLEnum, GraphQLObject, GraphQLScalar, GraphQLUnion, Scalar, ScalarValue};
use sqlx::{Connection, PgPool};

use juniper::{graphql_object};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, GraphQLEnum)]
pub enum OtherLinkType {
    Bus,
    Tube,
    Walk,
    Ferry,
    Metro,
    Tram,
    Transfer,
} 

impl OtherLinkType {
    pub fn from_str(s: &str) -> Self {
        match s {
            "bus" => Self::Bus,
            "tube" => Self::Tube,
            "walk" => Self::Walk,
            "ferry" => Self::Ferry,
            "metro" => Self::Metro,
            "tram" => Self::Tram,
            "transfer" => Self::Transfer,
            s => unreachable!("Unexpected value {s}"),
        }
    }

    pub fn to_str(&self) -> &'static str {
        match self {
            Self::Bus => "bus",
            Self::Tube => "tube",
            Self::Walk => "walk",
            Self::Ferry => "ferry",
            Self::Metro => "metro",
            Self::Tram => "tram",
            Self::Transfer => "transfer",
        }
    }
}

// impl TrainID {
//     fn to_output(&self) -> String {
//         format!("{}{}", self.0, self.1.format("%y%m%d"))
//     }

//     fn from_input(v: &str) -> Result<Self, Box<str>> {
//         let (train_id, date_str) = v.split_at_checked(6).ok_or_else(|| "Invalid train ID".into())?;

//         let date = NaiveDate::parse_from_str(date_str, "%y%m%d").map_err(|_| "Invalid date part of train ID".into())?;
//         Ok(Self(train_id.to_string(), date))
//     }
// }

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Transport {
    Train(String, NaiveDate),
    Other(OtherLinkType),
}

#[derive(Debug, Clone)]
pub struct Neighbour {
    pub rid: Transport,
    pub depart_time: NaiveDateTime,
    pub arrival: Arrival,
    pub position: (i16, i16),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Leg(pub Departure, pub Arrival);

#[derive(Debug, Clone, PartialEq)]
pub struct Arrival {
    pub id: String,
    pub time: NaiveDateTime,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Departure {
    pub id: String,
    pub time: NaiveDateTime,
}

async fn get_neighbors(conn: &PgPool, loc: &str, start_time: NaiveDateTime) -> Result<impl Iterator<Item = Neighbour>, sqlx::Error> {
    let train_stops = sqlx::query!(
    r#"
        select * from (
        select 
            schedule.train_id, 
            schedule.utc_offset,
            schedule.date,
            schedule.depart_loc,
            schedule.arrive_loc,
            schedule.depart_date as depart_time,
            schedule.arrive_date as arrive_time,
            arrive_pos.east as arrive_east,
            arrive_pos.north as arrive_north,
            RANK() OVER(PARTITION BY arrive_loc ORDER BY arrive_date) AS r
        from schedule 
        INNER JOIN location_ord arrive_pos ON arrive_pos.tiploc = schedule.arrive_loc
        where schedule.depart_date >= $1 and schedule.depart_date <= $1 + (interval '6 hours') and schedule.depart_loc = $2
        order by schedule.depart_date
        ) t where t.r = 1
    "#, start_time, loc)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(|rec| Neighbour { 
        rid: Transport::Train(rec.train_id.unwrap(), rec.date.unwrap()),
        depart_time: rec.depart_time.unwrap(),
        arrival: Arrival { id: rec.arrive_loc.unwrap(), time: rec.arrive_time.unwrap() },
        position: (rec.arrive_east, rec.arrive_north),
    });

    let other_stops =    sqlx::query!(r#"
        select * from (
            select 
            *,
            RANK() over (partition by arrive_loc order by arrive_time asc) as r
            from (
                select 
                    other_links.type,
                    origin_location_name.tiploc as depart_loc,
                    dest_location_name.tiploc as arrive_loc,
                    other_links.start_time,
                    other_links.end_time,
                    other_links.start_date, 
                    other_links.end_date,
                    greatest(
                    $1::timestamp::date + case when (day_of_week = (6 + EXTRACT (dow from $1::date)) % 7) then 0 else 1 end + other_links.start_time,
                    $1) as depart_time,
                    greatest(
                    $1::date + case when (day_of_week = (6 + EXTRACT (dow from $1::date)) % 7) then 0 else 1 end + other_links.start_time,
                    $1) + length as arrive_time,
                    other_links.length,
                    arrive_pos.east as arrive_east,
                    arrive_pos.north as arrive_north,
                    day_of_week
                from other_links 
                inner join location_name as origin_location_name on other_links.origin_crs = origin_location_name.crs 
                inner join location_name as dest_location_name on other_links.dest_crs = dest_location_name.crs
                INNER JOIN location_ord arrive_pos ON arrive_pos.tiploc = dest_location_name.tiploc
                where day_of_week in ((6 + EXTRACT (dow from $1::date)) % 7, (7 + EXTRACT (dow from $1::date)) % 7) 
                and (day_of_week = (7 + EXTRACT (dow from $1::date)) % 7 or $1::time <= end_time)
                and end_date >= $1::timestamp::date 
                and origin_location_name.tiploc = $2
                ) t
            ) t
        where t.r = 1
    "#,  start_time, loc)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(|rec| Neighbour {
        rid: Transport::Other(OtherLinkType::from_str(&rec.r#type)),
        depart_time: rec.depart_time.unwrap(),
        arrival: Arrival { id: rec.arrive_loc, time: rec.arrive_time.unwrap() },
        position: (rec.arrive_east, rec.arrive_north),
    });

    Ok( train_stops.chain(other_stops) )
}


#[derive(Clone, Debug)]
pub struct Train {
    pub transport: Transport,
    pub from: String,
    pub to: String,
    pub departs: NaiveDateTime,
    pub arrives: NaiveDateTime,
    pub legs: Vec<Leg>,
}

#[derive(Clone, Debug, GraphQLObject)]
pub struct Journey {
    pub origin: String,
    pub dest: String,
    pub trains: Vec<Train>,
}


async fn get_pos(conn: &PgPool, loc: &str) -> Result<(i16, i16), sqlx::Error> {
    sqlx::query!(
    r#"
    SELECT
        east,
        north
    FROM location_ord WHERE tiploc = $1
    "#, loc
    )
    .fetch_one(conn)
    .await
    .map(|rec| (rec.east, rec.north))
}

#[derive(Clone, Debug)]
struct LegsIter<'a> {
    path: &'a HashMap<String, (Transport, Leg)>,
    current_location: String,
}

impl<'a> Iterator for LegsIter<'a> {
    type Item = &'a (Transport, Leg);

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(res) = self.path.get(&self.current_location) {
            self.current_location = res.1.0.id.clone();

            Some(res)
        } else {
            None
        }
    }
}

async fn train_from(conn: &PgPool, train_id: &str, date: NaiveDate, arrive_time: NaiveDateTime, depart_loc: &str) -> Result<Option<Vec<Leg>>, sqlx::Error> {
    let journey = sqlx::query!(r#"
        select 
            depart_loc,
            depart_date,
            arrive_loc,
            arrive_date 
        from schedule s 
        where s.train_id = $1 and s."date" = $2 and arrive_date <= $3 
        and depart_date >= 
        (select MIN(depart_date) from schedule where train_id = $1 and "date" = $2 and arrive_date <= $3 and depart_loc = $4)
        order by depart_date asc
    "#, train_id, date, arrive_time, depart_loc)
    .fetch_all(conn)
    .await?;

    Ok(if journey.len() == 0 {
        None
    } else {
        Some(
            journey.into_iter().map(|rec| Leg(
                Departure { id: rec.depart_loc.unwrap(), time: rec.depart_date.unwrap() },
                Arrival { id: rec.arrive_loc.unwrap(), time: rec.arrive_date.unwrap() },
            )).collect()
        )
    })
}

pub fn print(route: &Journey) {
    println!("{:?}", route);

    println!("{} {}", route.dest, route.origin);

    for r in &route.trains {
        println!("{:?} {} {} {} {}", r.transport, r.from, r.to, r.departs, r.arrives);
        for leg in &r.legs {
            println!("{leg:?}");
        }
    }

    println!("--------------");
}


async fn shorten_route(conn: &PgPool, mut journey: Journey) -> Result<(Journey, bool), sqlx::Error> {
    let mut iter = journey.trains.iter().enumerate();
    while let Some((end, arrive)) = iter.next_back() {
        if let Transport::Train(train_id, date) = arrive.transport.clone() {
            let mut inner = iter.clone().enumerate();
            while let Some((start, (_, depart))) = inner.next() {
                if let Some(new_legs) = train_from(conn, &train_id, date, arrive.arrives, &depart.from).await? {
                    return Ok({
                        println!("{train_id}");
                        for leg in &new_legs {
                            println!("{:?}", leg);
                        }

                        let departs = new_legs.first().unwrap().0.clone();
                        let arrives = new_legs.last().unwrap().1.clone();

                        journey.trains[start] = Train {
                            transport: Transport::Train(train_id.clone(), date),
                            departs: departs.time,
                            arrives: arrives.time,
                            from: departs.id,
                            to: arrives.id,
                            legs: new_legs,
                        };
                        journey.trains.drain(start+1..=end);

                        print(&journey);

                        (journey, true)
                    });
                }
            }
        }
    };

    return Ok((journey, false));
}

pub async fn reconcile_path(conn: &PgPool, mut journey: Journey) -> Result<Journey, sqlx::Error> {
    let mut more = true;
    print(&journey);
    while more {
        (journey, more) = shorten_route(conn, journey).await?
    }
    Ok(journey)
}

pub fn reconstruct_path(
    path: HashMap<String, (Transport, Leg)>,
    current: String,
) -> Journey {
    let first = path.get(&current).unwrap().1.clone();

    let mut journey = Journey { origin: "".to_string(), dest: first.1.id, trains: vec![] };

    let mut iter = LegsIter{ path: &path, current_location: current }.peekable();
    let mut legs = vec![];

    while let Some(
        (
            current_train_id, 
            Leg(
                d,
                arrival,
            )
        )
    ) = iter.clone().peek() {
        while let Some((_, Leg(depart, prev_arrival)  )) = iter.next() {
            legs.push(Leg(depart.clone(), prev_arrival.clone()));
            if let Some((next_train_id, Leg(_, _)  )) = iter.peek() {
                if next_train_id != current_train_id {
                    legs.reverse();
                    journey.trains.push(
                        Train { 
                            transport: current_train_id.clone(),
                            from: depart.id.clone(), 
                            to: arrival.id.clone(), 
                            departs: depart.time.clone(), 
                            arrives: arrival.time.clone(), 
                            legs: std::mem::replace(&mut legs, vec![]),
                        }
                    );
                    break;
                }
            } else {
                legs.reverse();
                journey.trains.push(
                    Train { 
                        transport: current_train_id.clone(), 
                        from: depart.id.clone(), 
                        to: arrival.id.clone(), 
                        departs: depart.time.clone(), 
                        arrives: arrival.time.clone(),
                        legs: std::mem::replace(&mut legs, vec![]),
                    }
                );
            }
        }
        journey.origin = d.id.clone();
    }

    journey.trains.reverse();
    journey
}

pub async fn shortest_route<'a>(conn: &PgPool, start: &str, end: &str, start_time: NaiveDateTime) -> Result<Journey, sqlx::Error> {
    let start_coord = get_pos(conn, start).await?;
    let end_coord = get_pos(conn, end).await?;

    let heuristic = |position: (i16, i16)| {
        fn square(x: i32) -> i32 { x * x }
        let distanceKm = f64::from(
            square((position.0 - end_coord.0).into()) 
            + square((position.1 - end_coord.1).into())).sqrt() / 10.;
        const TRAIN_SPEED_KMH: f64 = 95.;
        let time_seconds = (distanceKm / TRAIN_SPEED_KMH) * 60. * 60.;
        Duration::seconds(time_seconds as i64)
    };
    
    let mut discovered = BinaryHeap::new();
    discovered.push(Reverse((heuristic(start_coord), start.to_string(), start_time)));

    let mut gScore = HashMap::new();
    gScore.insert(start.to_string(), Duration::zero());

    let mut legs = HashMap::new();
    println!("{}", heuristic(start_coord).num_minutes());
    
    while let Some(Reverse((h, current, last_arrive_time))) = discovered.pop() {   
        // println!("{} {}", current, h.num_minutes());
        if current == end {
            return Ok(reconstruct_path(legs, current))
        }

        for Neighbour { rid, depart_time: current_depart_time, arrival: neighbor, position } 
        in get_neighbors(conn, &current, last_arrive_time).await? {
            // println!("{} {} {}", discovered.capacity(), gScore.capacity(), legs.capacity());
            // println!("{} {}", current_departure.id, heuristic(current_departure.position).num_minutes());
            let distance = neighbor.time - last_arrive_time;
            let tentative_gScore = gScore
                .get(&current)
                .map(|gScore| *gScore + distance)
                .unwrap_or(Duration::MAX);

            if tentative_gScore < *gScore.get(&neighbor.id).unwrap_or(&Duration::MAX) {
                // println!("{} {} {} {} {} {} {}", current, neighbor.id, start_time, neighbor.time, gScore.get(&current).unwrap().num_minutes(), tentative_gScore.num_minutes(), distance.num_minutes());
                legs.insert(neighbor.id.clone(), (
                    rid, 
                    Leg(
                        Departure { id: current.clone(), time: current_depart_time },
                        neighbor.clone(),
                    ),
                ));
                gScore.insert(neighbor.id.clone(), tentative_gScore);

                let h = tentative_gScore + heuristic(position);

                discovered.push(Reverse((h, neighbor.id.clone(), neighbor.time)));
            }
        }
    };

    unreachable!("No route between {} and {} starting at {} exists", start, end, start_time)
}

async fn find_identical_routes(journey: &Journey) {
    
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Coord(f64, f64);

fn haversine(x: Coord, y: Coord) -> f64 {
    let sin2 = |x| {
        let y = f64::sin(x);
        y * y
    };

    const RADIUS: f64 = 6371.2;
    
    RADIUS * 2. * f64::asin( 
        f64::sqrt( 
            sin2((x.0 - y.0) / 2.)
            + f64::cos(x.0) * f64::cos(y.0) * sin2((x.1 - y.1) / 2.)
        )
    )
}

fn to_coord(pos: (f64, f64)) -> Coord {
    let to_rad = |x| x * std::f64::consts::PI / 180.;
    
    Coord(to_rad(pos.0), to_rad(pos.1))
}

