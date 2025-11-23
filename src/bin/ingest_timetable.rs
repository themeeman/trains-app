use std::{collections::{HashMap, HashSet}, fs::File, io::{self, BufRead}};

use chrono::{DateTime, Duration, NaiveDate, NaiveDateTime, NaiveTime, Datelike, TimeZone};
use chrono_tz::Europe::London;
use dotenvy::dotenv;
use sqlx::{PgPool, Postgres, postgres::PgPoolOptions};
use trains::darwin_timetable;

struct DateRange(NaiveDate, NaiveDate);

impl Iterator for DateRange {
    type Item = NaiveDate;
    fn next(&mut self) -> Option<Self::Item> {
        if self.0 <= self.1 {
            let next = self.0 + Duration::days(1);
            Some(std::mem::replace(&mut self.0, next))
        } else {
            None
        }
    }
}


async fn parse_journey(conn: &mut sqlx::Transaction<'static, Postgres>, iter: &mut impl Iterator<Item = String>) -> Result<(), sqlx::Error> {
    let basic_sched = iter.next().unwrap();

    fn parse_date(str: &str) -> NaiveDate {
        NaiveDate::parse_from_str(str, "%y%m%d").unwrap()
    }

    fn parse_time(str: &str) -> NaiveTime {
        let mut time = NaiveTime::parse_from_str(&str[0..4], "%H%M").unwrap();
        if str.get(4..5) == Some("H") {
            time += Duration::seconds(30);
        }
        time
    }

    if basic_sched.starts_with("BS") {
        if &basic_sched[2..3] == "N" && &basic_sched[79..80] != "C" {
            let mut days_offset = Duration::zero();

            let train_id = &basic_sched[3..9];
            // println!("{train_id}");
            let from_date = parse_date(&basic_sched[9..15]);
            let to_date = parse_date(&basic_sched[15..21]);
            let days_of_week = &basic_sched[21..28];

            let is_day_of_week = |date: &NaiveDate| {
                let weekday = date.weekday().num_days_from_monday() as usize;
                &days_of_week[weekday..=weekday] == "1"
            };

            iter.next(); // extra data

            let origin = iter.next().unwrap();
            if !origin.starts_with("LO") {
                unreachable!("Basic schedule must begin with LO");
            }

            let mut depart_tiploc = origin[2..9].trim().to_string();
            let mut depart_time = parse_time(&origin[10..15]);
            let mut ignore = HashSet::new();
            let mut utc_offsets = HashMap::new();
            let mut num_dates = 0;

            for date in DateRange(from_date, to_date).filter(is_day_of_week) {
                num_dates += 1;
                if !darwin_timetable::add_journey(conn, train_id, date).await? {
                    ignore.insert(date);
                }

                let naive = NaiveDateTime::new(date, depart_time);
                let arrive = match London.from_local_datetime(
                    &naive,
                ) {
                    chrono::offset::LocalResult::Single(time) => time,
                    chrono::offset::LocalResult::Ambiguous(early, _) => early,
                    chrono::offset::LocalResult::None => unreachable!("Impossible datetime detected {naive}"),
                };
                utc_offsets.insert(date, *arrive.offset());
            }

            if num_dates == ignore.len() {
                return Ok(());
            }

            let mut destination = String::default();

            for row in iter
            .inspect(|s| { if s.starts_with("LT") { destination = s.clone() } })
            .take_while(|s| !s.starts_with("LT")) {
                if !row.starts_with("CR") && &row[15..19] != "    " {
                    let arrive_tiploc = row[2..9].trim_end();           
                    let arrive_time = parse_time(&row[10..15]);
                    let mut this_offset = days_offset;

                    for date in DateRange(from_date, to_date).filter(is_day_of_week) {
                        if ignore.contains(&date) {
                            continue;
                        }

                        let &utc_offset = utc_offsets.get(&date).expect(
                            &format!("Date {date} missing from utc_offsets"));
                        this_offset = days_offset;

                        let depart = DateTime::from_naive_utc_and_offset(
                            NaiveDateTime::new(date, depart_time),
                            utc_offset,
                        ) + this_offset;


                        if arrive_time < depart_time {
                            this_offset += Duration::days(1);
                        }
                        
                        let arrive = DateTime::from_naive_utc_and_offset(
                            NaiveDateTime::new(date, arrive_time),
                            utc_offset,
                        ) + this_offset;

                        darwin_timetable::add_journey_leg(
                            conn, 
                            train_id,
                            date, 
                            &depart_tiploc,
                            depart,
                            arrive_tiploc,
                            arrive,
                        ).await?;
                    }

                    depart_tiploc = row[2..9].trim().to_string();
                    depart_time = parse_time(&row[15..20]);
                    days_offset =  this_offset;
                    // timetable::add_journey_leg();
                }
            }

            let arrive_tiploc = destination[2..9].trim();
            let arrive_time = parse_time(&destination[10..15]);

            for date in DateRange(from_date, to_date).filter(is_day_of_week) {
                if ignore.contains(&date) {
                    continue;
                }

                let &utc_offset = utc_offsets.get(&date).expect(
                    &format!("Date {date} missing from utc_offsets"));

                let depart = DateTime::from_naive_utc_and_offset(
                    NaiveDateTime::new(date, depart_time),
                    utc_offset,
                ) + days_offset;

                if arrive_time < depart_time {
                    days_offset += Duration::days(1);
                }

                let arrive = DateTime::from_naive_utc_and_offset(
                    NaiveDateTime::new(date, arrive_time),
                    utc_offset,
                ) + days_offset;

                darwin_timetable::add_journey_leg(
                    conn, 
                    train_id,
                    date, 
                    &depart_tiploc,
                    depart,
                    arrive_tiploc,
                    arrive,
                ).await?;
            }
        }
    }

    Ok(())
}

async fn parse_timetable(conn: &PgPool) {
    let file = File::open("./data/RJTTF652MCA.txt").unwrap();
    // let file = File::open("./data/test.txt").unwrap();

    let mut iter = io::BufReader::new(file).lines().map_while(Result::ok).peekable();

    while let Some(s) = iter.peek() {
        if s.starts_with("BS") {
            let mut tx = conn.begin().await.unwrap();
            if let Err(err) = parse_journey(&mut tx, &mut iter).await {
                println!("{:?}", err);
            } else {
                tx.commit().await.unwrap();
            }
        } else {
            iter.next();
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), sqlx::Error> {
  dotenv().unwrap();

  let conn = PgPoolOptions::new()
      .max_connections(5)
      .connect(&std::env::var("DATABASE_URL").unwrap())
      .await?;

  parse_timetable(&conn).await;
  Ok(())
}