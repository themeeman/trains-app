use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, TimeDelta, TimeZone};
use chrono_tz::{Europe::London, Tz};
use roxmltree::Document;
use sqlx::{PgPool, Postgres, Transaction};
use trains::{Arrival, Departure};


async fn add_journey(conn: &mut Transaction<'static, Postgres>, train_id: &str, date: NaiveDate) -> Result<bool, sqlx::Error> {
    sqlx::query!("
        INSERT INTO train (train_id) VALUES ($1) ON CONFLICT DO NOTHING
    ", train_id).execute(&mut **conn).await?;

    Ok(sqlx::query!("
        INSERT INTO journey (train_id, date) VALUES ($1, $2) ON CONFLICT DO NOTHING
    ", train_id, date)
    .execute(&mut **conn)
    .await?
    .rows_affected() == 1)
}


async fn add_journey_leg(conn: &mut sqlx::Transaction<'static, Postgres>, train_id: &str, date: NaiveDate, departure: Departure, arrival: Arrival) -> Result<(), sqlx::Error> {
    sqlx::query!("
        INSERT INTO location (tpl) VALUES ($1) ON CONFLICT DO NOTHING
    ", arrival.id).execute(&mut **conn).await?;
    sqlx::query!("
        INSERT INTO location (tpl) VALUES ($1) ON CONFLICT DO NOTHING
    ", departure.id).execute(&mut **conn).await?;
    sqlx::query!("
        INSERT INTO journey_leg (train_id, depart_loc, arrive_loc, depart_time, arrive_time, date) VALUES ($1, $2, $3, $4, $5, $6)
    ", train_id, departure.id, arrival.id, departure.time, arrival.time, date).execute(&mut **conn).await?;

    Ok(())
}

pub async fn parse(conn: &PgPool, doc: &Document<'_>) -> Result<(), sqlx::Error> {
    let pportNode = doc.root()
        .first_child()
        .unwrap();

    fn parse_date_pair(date: &mut NaiveDate, depart_time: &str, arrive_time: &str) -> (DateTime<Tz>, DateTime<Tz>) {
        let time_fmt_string = |time: &str| match time.len() {
            5 => "%H:%M",
            8 => "%H:%M:%S",
            _ => unreachable!("Unsupported time format"),
        };

        let depart = London.from_local_datetime(&NaiveDateTime::new(
            date.clone(),
            NaiveTime::parse_from_str(depart_time, time_fmt_string(depart_time)).unwrap()
        )).unwrap();

        let mut arrive = London.from_local_datetime(&NaiveDateTime::new(
            date.clone(),
            NaiveTime::parse_from_str(arrive_time, time_fmt_string(arrive_time)).unwrap()
        )).unwrap();

        if arrive < depart && depart - arrive >= TimeDelta::hours(6) {
            arrive += TimeDelta::days(1);
            *date += TimeDelta::days(1);
        }
        (depart, arrive)
    }

    for journey in pportNode 
        .children()
        .filter(|node| node.has_tag_name("Journey"))
        .filter(|node|
            node.attribute("isPassengerSvc").map(|x| x == "true").unwrap_or(true)
            && node.attribute("deleted").map(|x| x == "false").unwrap_or(true)
        ) {
            let train_id = journey.attribute("uid").unwrap();
            let date = NaiveDate::parse_from_str(journey.attribute("ssd").unwrap(), "%Y-%m-%d").unwrap();
            let mut current_date = date;
            let mut tx = conn.begin().await?;

            if !add_journey(&mut tx, train_id, date).await? {
                // println!("journey {} already exists", rid);
                continue;
            }

            let stops = journey
                .children()
                .filter(|node| node.is_element())
                .filter(|node| match node.tag_name().name() {
                    "OR" | "DT" | "IP" => true,
                    _ => false,
                })
                .filter(|node| node.attribute("can").unwrap_or("false") == "false");

            for (departure, arrival) in stops.clone().zip(stops.skip(1)) {
                if departure.attribute("wtd").is_none() || arrival.attribute("wta").is_none() {
                    println!("Missing wtd or wta on journey {}", train_id);
                    continue;
                }

                let (depart_time, arrive_time) = parse_date_pair(
                    &mut current_date, 
                    departure.attribute("wtd").unwrap(), 
                    arrival.attribute("wta").unwrap(),
                );
                add_journey_leg(
                    &mut tx, 
                    train_id,
                    date, 
                    Departure { 
                        id: departure.attribute("tpl").unwrap().to_string(), 
                        time: depart_time,
                        position: (0., 0.),
                    }, 
                    Arrival { 
                        id: arrival.attribute("tpl").unwrap().to_string(), 
                        time: arrive_time,
                        position: (0., 0.),
                    }, 
                ).await?;
            }

            tx.commit().await?;
        };
    
    Ok(())
}
