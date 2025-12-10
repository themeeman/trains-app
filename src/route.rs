use std::{cmp::Reverse, collections::{BinaryHeap, HashMap}};

use chrono::{DateTime, Duration, NaiveDate, NaiveDateTime};
use chrono_tz::{Europe::London, Tz};
use sqlx::PgPool;
use trains::{Arrival, Departure, JourneyLeg, Leg};

async fn get_neighbors(conn: &PgPool, loc: &str, start_time: NaiveDateTime) -> Result<impl Iterator<Item = JourneyLeg>, sqlx::Error> {
    Ok(sqlx::query!(
    r#"
        select * from (
        select 
            schedule.train_id, 
            schedule.utc_offset,
            schedule.start_date,
            schedule.depart_loc,
            schedule.arrive_loc,
            schedule.depart_date,
            schedule.arrive_date,
            depart_pos.long as depart_long,
            depart_pos.lat as depart_lat,
            arrive_pos.long as arrive_long,
            arrive_pos.lat as arrive_lat,
            RANK() OVER(PARTITION BY arrive_loc ORDER BY arrive_date) AS r
        from schedule 
        INNER JOIN location_long_lat depart_pos ON depart_pos.tpl = schedule.depart_loc
        INNER JOIN location_long_lat arrive_pos ON arrive_pos.tpl = schedule.arrive_loc
        where schedule.depart_date >= $1 and schedule.depart_date <= $1 + (interval '6 hours') and schedule.depart_loc = $2
        order by schedule.depart_date
        ) t where t.r = 1
    "#, start_time, loc)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(|rec| 
        JourneyLeg  { 
            rid: (rec.train_id.unwrap(), rec.start_date.unwrap()),
            arrival: Arrival { id: rec.arrive_loc.unwrap(), time: rec.arrive_date.unwrap(), position: (rec.arrive_long, rec.arrive_lat) },
            departure: Departure { id:  rec.depart_loc.unwrap(), time: rec.depart_date.unwrap(), position: (rec.depart_long, rec.depart_lat) },
        })
    )
}

async fn get_pos(conn: &PgPool, loc: &str) -> Result<(f64, f64), sqlx::Error> {
    sqlx::query!(
    r#"
    SELECT
        long,
        lat
    FROM location_long_lat WHERE tpl = $1
    "#, loc
    )
    .fetch_one(conn)
    .await
    .map(|rec| (rec.long, rec.lat))
}

pub async fn shortest_route<'a>(conn: &PgPool, start: &str, end: &str, start_time: NaiveDateTime) -> Result<Vec<((String, NaiveDate), Leg)>, sqlx::Error> {
    fn reconstruct_path<'a>(
        legs: &HashMap<(String, String), ((String, NaiveDate), Leg)>,
        came_from: &HashMap<String, String>,
        mut current: String
    ) -> Vec<((String, NaiveDate), Leg)> {
        let mut path = vec![];

        while let Some(node) = came_from.get(&current) {
            let (rid, departure) = legs.get(&(node.clone(), current))
                .cloned()
                .unwrap();
            path.push((rid, departure));
            current = node.clone();
        };
    
        path.reverse();
        path
    }

    let start_coord = to_coord(get_pos(conn, start).await?);
    let end_coord = to_coord(get_pos(conn, end).await?);

    let heuristic = |position| {
        let distanceKm = haversine(position, end_coord);
        const TRAIN_SPEED_KMH: f64 = 115.;
        let time_seconds = (distanceKm / TRAIN_SPEED_KMH) * 60. * 60.;
        Duration::seconds(time_seconds as i64)
    };
    
    let mut discovered = BinaryHeap::new();
    discovered.push(Reverse((heuristic(start_coord), (start.to_string(), Duration::zero()))));

    let mut came_from = HashMap::new();
    let mut gScore = HashMap::new();
    gScore.insert(start.to_string(), Duration::zero());

    let mut legs = HashMap::new();
    println!("{}", heuristic(start_coord).num_minutes());
    
    while let Some(Reverse((_, (current, duration)))) = discovered.pop() {   
        if current == end {
            return Ok(reconstruct_path(&legs, &came_from, current))
        }

        for JourneyLeg { rid, departure: current_departure, arrival: neighbor } 
            in get_neighbors(conn, &current, start_time + duration).await? {

            let distance = neighbor.time - (start_time + duration);
            let tentative_gScore = gScore
                .get(&current)
                .map(|gScore| *gScore + distance)
                .unwrap_or(Duration::MAX);

            if tentative_gScore < *gScore.get(&neighbor.id).unwrap_or(&Duration::MAX) {
                came_from.insert(neighbor.id.clone(), current.to_string());
                legs.insert((current.clone(), neighbor.id.clone()), (rid, Leg(current_departure, neighbor.clone())));
                gScore.insert(neighbor.id.clone(), tentative_gScore);

                let h = tentative_gScore + heuristic(to_coord(neighbor.position));

                discovered.push(Reverse((h, (neighbor.id.clone(), tentative_gScore))));
            }
        }
    };

    unreachable!("No route between {} and {} starting at {} exists", start, end, start_time)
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

