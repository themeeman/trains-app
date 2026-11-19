use std::{fs::File, io::{self, BufRead, Write}, path::{Path, PathBuf}, str::FromStr};

use aws_config::BehaviorVersion;
use chrono::{Datelike, Duration, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, TimeZone};
use chrono_tz::Europe::London;
use dotenvy::dotenv;
use juniper::AnyExt;
use ripunzip::{NullProgressReporter, UnzipEngine, UnzipOptions};
use sqlx::{Executor, PgPool, Postgres, postgres::{PgPoolOptions, types::PgInterval}};
use sqlx_postgres::PgDatabaseError;
use trains::darwin_timetable::{self, ScheduleType};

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

#[derive(Clone, Copy, Debug)]
struct BasicSchedule<'a> {
    train_id: &'a str,
    from_date: NaiveDate,
    to_date: NaiveDate,
    days_of_week: &'a str,
    schedule_type: ScheduleType,
}

impl BasicSchedule<'_> {
    fn is_day_of_week(&self, date: NaiveDate) -> bool {
        let weekday = date.weekday().num_days_from_monday() as usize;
        &self.days_of_week[weekday..=weekday] == "1"
    }


    fn parse_time(str: &str) -> NaiveTime {
        let mut time = NaiveTime::parse_from_str(&str[0..4], "%H%M").unwrap();
        if str.get(4..5) == Some("H") {
            time += Duration::seconds(30);
        }
        time
    }

    fn date_range(&self) -> impl Iterator<Item = NaiveDate> {
        DateRange(self.from_date, self.to_date).filter(|d| self.is_day_of_week(*d))
    }
}

trait ScheduleParser<Err> {
    async fn journey(&mut self, basic_schedule: BasicSchedule<'_>, iter: &mut dyn Iterator<Item = String>) -> Result<(), Err>;
}

struct IngestSchedule<'conn> {
    conn: &'conn mut sqlx::Transaction<'static, Postgres>,
}

impl ScheduleParser<sqlx::Error> for IngestSchedule<'_> {
    async fn journey(
        &mut self, 
        bs @ BasicSchedule { days_of_week, from_date, schedule_type, to_date, train_id }: BasicSchedule<'_>,
        iter: &mut dyn Iterator<Item = String>,
    ) -> Result<(), sqlx::Error> {
        if schedule_type == ScheduleType::Cancelled {
            for date in bs.date_range() {
                sqlx::query!("
                    INSERT INTO cancellation (train_id, start_date, date) VALUES ($1, $2, $3)
                ", train_id, from_date, date)
                .execute(&mut **self.conn)
                .await?;
            }

            Ok(())
        } else {
            iter.next(); // extra data

            let origin = iter.next().unwrap();
            if !origin.starts_with("LO") {
                unreachable!("Basic schedule must begin with LO");
            }

            let mut depart_tiploc = origin[2..9].trim().to_string();
            let mut depart_time = BasicSchedule::parse_time(&origin[10..15]);

            if !darwin_timetable::add_journey(self.conn, train_id, from_date, schedule_type).await? {
                return Ok(())
            }

            for date in bs.date_range() {
                let naive = NaiveDateTime::new(date, depart_time);
                let depart = match London.from_local_datetime(
                    &naive,
                ) { 
                    chrono::offset::LocalResult::Single(time) => *time.fixed_offset().offset(),
                    chrono::offset::LocalResult::Ambiguous(early, _) => *early.fixed_offset().offset(),
                    chrono::offset::LocalResult::None => FixedOffset::east_opt(3600).unwrap(),
                };

                darwin_timetable::add_journey_date(
                    self.conn, 
                    train_id,
                    from_date,
                    schedule_type, 
                    date, 
                    depart.local_minus_utc() as i16 / 3600
                ).await?
            }

            let mut depart_offset = 0i16;

            let mut destination = String::default();

            for row in iter
            .inspect(|s| { if s.starts_with("LT") { destination = s.clone() } })
            .take_while(|s| !s.starts_with("LT")) {
                if !row.starts_with("CR") && &row[15..19] != "    " {
                    let arrive_tiploc = row[2..9].trim_end();           
                    let arrive_time = BasicSchedule::parse_time(&row[10..15]);

                    let arrive_offset = if arrive_time < depart_time {
                        depart_offset + 1
                    } else {
                        depart_offset
                    };

                    darwin_timetable::add_journey_leg(
                        self.conn, 
                        train_id,
                        from_date, 
                        &depart_tiploc,
                        depart_time,
                        arrive_tiploc,
                        arrive_time,
                        schedule_type,
                        depart_offset,
                        arrive_offset,
                    ).await?;

                    depart_tiploc = row[2..9].trim().to_string();
                    depart_time = BasicSchedule::parse_time(&row[15..20]);
                    depart_offset = arrive_offset;
                    // timetable::add_journey_leg();
                }


            }

            let arrive_tiploc = destination[2..9].trim();
            let arrive_time = BasicSchedule::parse_time(&destination[10..15]);

            let arrive_offset = if arrive_time < depart_time {
                depart_offset + 1
            } else {
                depart_offset
            };

            darwin_timetable::add_journey_leg(
                self.conn, 
                train_id,
                from_date, 
                &depart_tiploc,
                depart_time,
                arrive_tiploc,
                arrive_time,
                schedule_type,
                depart_offset,
                arrive_offset,
            ).await?;

            Ok(())
        }
    }
} 

async fn parse_journey<Err, T: ScheduleParser<Err>> (
    iter: &mut impl Iterator<Item = String>,
    parser: &mut T,
) -> Result<(), Err> {
    let basic_sched = iter.next().unwrap();

    fn parse_date(str: &str) -> NaiveDate {
        NaiveDate::parse_from_str(str, "%y%m%d").unwrap()
    }

    if basic_sched.starts_with("BS") && &basic_sched[2..3] == "N" {
        let train_id = &basic_sched[3..9];
        // println!("{train_id}");
        let from_date = parse_date(&basic_sched[9..15]);
        let to_date = parse_date(&basic_sched[15..21]);
        let days_of_week = &basic_sched[21..28];

        let schedule_type = match &basic_sched[79..80] {
            "P" => ScheduleType::Permanent,
            "O" => ScheduleType::Overlay,
            "N" => ScheduleType::New,
            "C" => ScheduleType::Cancelled,
            x => unreachable!("Unexpected schedule type {x}"),
        };

        parser.journey(BasicSchedule { train_id, from_date, to_date, days_of_week, schedule_type }, iter).await?;
    }

    Ok(())
}

async fn parse_timetable(timetable_file: &Path, conn: &PgPool) {
    let file = File::open(timetable_file).unwrap();
    // let file = File::open("./data/test.txt").unwrap();

    let mut iter = io::BufReader::new(file).lines().map_while(Result::ok).peekable();

    while let Some(s) = iter.peek() {
        if s.starts_with("BS") {
            // cancelled.write(s.as_bytes()).unwrap();
            // cancelled.write(&[b'\n']).unwrap();
            // iter.next();
            let mut tx = conn.begin().await.unwrap();
            if let Err(err) = parse_journey(&mut iter, &mut IngestSchedule { conn: &mut tx }).await {
                println!("{:?}", err);
            } else {
                tx.commit().await.unwrap();
            }
        } else {
            iter.next();
        }
    }
}

async fn parse_links(links_file: &Path, conn: &PgPool) {
    sqlx::query!("
        TRUNCATE TABLE other_links
    " ).execute(conn)
    .await.unwrap();

    let file = File::open(links_file).unwrap();

    let iter = io::BufReader::new(file).lines().map_while(Result::ok);
    for line in iter {
        let mut iter = line.split(',').peekable();
        let mut next_with_prefix = 
            |prefix: &'static str| iter.next().and_then(|x| x.strip_prefix(prefix)).unwrap_or_else(|| panic!("expected a value, got nothing"));
        let r#type = match next_with_prefix("M=") {
            "BUS" => "bus",
            "TUBE" => "tube",
            "WALK" => "walk",
            "FERRY" => "ferry",
            "METRO" => "metro",
            "TRAM" => "tram",
            "TRANSFER" => "transfer",
            s => panic!("type {s} unknown"),
        };
        let origin = next_with_prefix("O=");
        let dest = next_with_prefix("D=");
        let length = Duration::minutes(str::parse(next_with_prefix("T=")).unwrap());
        let start_time = NaiveTime::parse_from_str(next_with_prefix("S="), "%H%M").unwrap();
        let end_time = NaiveTime::parse_from_str(next_with_prefix("E="), "%H%M").unwrap();
        iter.next(); // who gives a shit

        let mut get_if_prefix = |prefix: &'static str| if let Some(s) = iter.peek().and_then(|s| s.strip_prefix(prefix)) {
            iter.next();
            Some(s)
        } else {
            None
        };

        let start_date = get_if_prefix("F=")
            .map(|s| NaiveDate::parse_from_str(s, "%d/%m/%Y").unwrap())
            .unwrap_or(NaiveDate::from_ymd_opt(2001, 1, 1).unwrap());

        let end_date = get_if_prefix("U=")
            .map(|s| NaiveDate::parse_from_str(s, "%d/%m/%Y").unwrap())
            .unwrap_or(NaiveDate::from_ymd_opt(2099, 12, 31).unwrap());
        let days_of_week = get_if_prefix("R=");

        for i in 0..7 {
            if days_of_week.is_none_or(|s| s.get(i..=i) == Some("1")) {
                if let Err(err) = sqlx::query!("
                    INSERT INTO other_links (type, origin_crs, dest_crs, start_time, end_time, length, day_of_week, start_date, end_date)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                ", r#type, origin, dest, start_time, end_time, PgInterval::try_from(length).unwrap(), i as i16, start_date, end_date
                ).execute(conn)
                .await {
                    if let Some(err) = err.into_database_error().downcast_ref::<PgDatabaseError>() {
                        eprintln!("{:?}", err.detail());
                    }
                };
            }
        }
    }
}

enum Empty {}

struct Cancellations<'conn> {
    conn: &'conn mut sqlx::Transaction<'static, Postgres>,
}
impl ScheduleParser<sqlx::Error> for Cancellations<'_> {
    async fn journey(&mut self, basic_schedule: BasicSchedule<'_>, iter: &mut dyn Iterator<Item = String>) -> Result<(), sqlx::Error> {
        println!("{}", basic_schedule.train_id);
        if basic_schedule.schedule_type == ScheduleType::Cancelled {
            for date in basic_schedule.date_range() {
                sqlx::query!("
                    INSERT INTO cancellation (train_id, start_date, date) VALUES ($1, $2, $3)
                ", basic_schedule.train_id, basic_schedule.from_date, date)
                .execute(&mut **self.conn)
                .await?;
            }
        }

        Ok(())
    }
}

async fn parse_station_names(links_file: &Path, conn: &PgPool) {
    let file = File::open(links_file).unwrap();

    let iter = io::BufReader::new(file).lines().map_while(Result::ok);
    for line in iter.filter(|s| s.starts_with("A")).skip(1) {
        let tiploc = line[36..43].trim();
        let crs_code = &line[49..52];
        let name = line[5..31].trim();
        let min_change_time = Duration::minutes(str::parse(line[63..65].trim()).unwrap());

        if let Err(err) = sqlx::query!("
            INSERT INTO location_name (tiploc, crs, name, min_change_time)
            VALUES ($1, $2, $3, $4)
        ", tiploc, crs_code, name, PgInterval::try_from(min_change_time).unwrap())
        .execute(conn)
        .await {
            eprintln!("{err:?}");
        }

        let east: i16 = str::parse(&line[53..57]).unwrap_or_else(|_| panic!("Cannot parse {} as int", &line[53..57]));
        let north: i16 = str::parse(&line[59..63]).unwrap_or_else(|_| panic!("Cannot parse {} as int", &line[60..64]));

        if let Err(err) = sqlx::query!("
            INSERT INTO location_ord (tiploc, east, north)
            VALUES ($1, $2, $3)
        ", tiploc, east, north)
        .execute(conn)
        .await {
            eprintln!("{err:?}");
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), sqlx::Error> {
    dotenv().unwrap();

    let config = aws_config::load_defaults(BehaviorVersion::latest()).await;
    let client = aws_sdk_s3::Client::new(&config);

    let path = Path::new("./data/timetable_full.zip");

    let file = {
        let mut file = File::create(path).unwrap();
        match client
            .get_object()
            .bucket("darwin-timetables")
            .key("timetable_full.zip")
            .send()
            .await {
                Ok(mut object) => {
                    while let Some(bytes) = object.body.try_next().await.unwrap() {
                        file.write_all(&bytes).unwrap();
                    }
                },
                Err(err) => {
                    println!("{:?}", err);
                },
            }
        file
    };
    let mut timetable_file = None; 
    let mut links_file = None;
    let mut station_name_file = None;
    {
        let list_engine =  UnzipEngine::for_file(File::open(path).unwrap()).unwrap();
        for name in list_engine.list().unwrap() {
            if name.ends_with("ALF.txt") {
                links_file = Some(name);
            } else if name.ends_with("MCA.txt") {
                timetable_file = Some(name);
            } else if name.ends_with("MSN.txt") {
                station_name_file = Some(name);
            }
        }
    }

    let timetable_file = timetable_file.unwrap_or_else(|| panic!("No timetable found"));
    let links_file = links_file.unwrap_or_else(|| panic!("No links found"));
    let station_name_file = station_name_file.unwrap_or_else(|| panic!("No links found"));

    let unzip_engine = UnzipEngine::for_file(File::open(path).unwrap()).unwrap();

    unzip_engine.unzip(UnzipOptions { 
        output_directory: Some(PathBuf::from_str("./data").unwrap()), 
        password: None, 
        single_threaded: false, 
        filename_filter: None,
        progress_reporter: Box::new(NullProgressReporter),
    }).unwrap();

    let conn = PgPoolOptions::new()
        .max_connections(5)
        .connect(&std::env::var("DATABASE_URL").unwrap())
        .await?;

    parse_station_names(&PathBuf::from("./data").join(station_name_file), &conn).await;
    parse_links(&PathBuf::from("./data").join(links_file), &conn).await;
    // parse_timetable(&PathBuf::from("./data").join(timetable_file), &conn).await;
    Ok(())
}