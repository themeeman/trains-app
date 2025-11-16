use std::{collections::{HashMap, HashSet}, fs::File, io::{self, BufRead}, ops::RangeInclusive};
use aws_config::BehaviorVersion;
use chrono_tz::{Europe::London, Tz};
use dotenvy::dotenv;
use chrono::{DateTime, Datelike, Duration, NaiveDate, NaiveDateTime, NaiveTime, TimeZone};
use rdkafka::{config::RDKafkaLogLevel, consumer::{CommitMode, Consumer, StreamConsumer}, error::KafkaResult, message::Headers, ClientConfig, Message};
use roxmltree::Node;
use sqlx::postgres::PgPoolOptions;
use aws_sdk_s3::Client;

mod naptan;
mod timetable;
mod route;

async fn receive2() -> KafkaResult<()> {

    let consumer: StreamConsumer = ClientConfig::new()
        .set("group.id", std::env::var("DARWIN_REALTIME_GROUP").unwrap())
        .set("bootstrap.servers", std::env::var("DARWIN_REALTIME_HOST").unwrap())
        .set("enable.partition.eof", "false")
        .set("session.timeout.ms", "6000")
        .set("enable.auto.commit", "true")
        .set("auto.offset.reset", "earliest")
        .set("sasl.username", std::env::var("DARWIN_REALTIME_USER").unwrap())
        .set("security.protocol", "sasl_ssl")
        .set("sasl.mechanism", "PLAIN") 
        .set("sasl.password", std::env::var("DARWIN_REALTIME_PASS").unwrap())
        .set_log_level(RDKafkaLogLevel::Debug)
        .create()?;

    consumer.subscribe(&vec!["prod-1010-Darwin-Train-Information-Push-Port-IIII2_0-JSON"])?;
    loop {
        match consumer.recv().await {
            Err(e) => println!("Kafka error: {}", e),
            Ok(m) => {
                let payload = match m.payload_view::<str>() {
                    None => "",
                    Some(Ok(s)) => s,
                    Some(Err(e)) => {
                        println!("Error while deserializing message payload: {:?}", e);
                        ""
                    }
                };

                let payload: HashMap<String, serde_json::Value> = serde_json::from_str(&payload).unwrap();
                let payload: serde_json::Value = serde_json::from_str(payload.get("bytes").unwrap().as_str().unwrap()).unwrap();


                println!("key: '{:?}', payload: {:?}, topic: {}, partition: {}, offset: {}, timestamp: {:?}",
                      String::from_utf8(m.key().unwrap().into()).unwrap(), payload, m.topic(), m.partition(), m.offset(), m.timestamp());

                if let Some(headers) = m.headers() {
                    for header in headers.iter() {
                        println!("  Header {:#?}: {:?}", header.key, header.value);
                    }
                }
                consumer.commit_message(&m, CommitMode::Async).unwrap();
            }
        };
    }
}

#[derive(Debug, Clone)]
struct Journey {
    rid: String,
    locations: Vec<ScheduledLocation>
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ScheduledLocation {
    id: String,
    platform: Option<String>,
    arrives: Option<DateTime<Tz>>,
    departs: Option<DateTime<Tz>>,
}

struct TIPLOC(String);

struct ScheduledLocationAttributes {
    tiploc: TIPLOC,
}

struct Dest {

}

struct Queue {

}

fn get<'a>(node: &Node<'a, '_>, attr: &str) -> &'a str {
    assert!(node.has_attribute(attr), "Node {} id {} expected to have required attribute {}, not present", node.tag_name().name(), node.id().get_usize(), attr);
    node.attribute(attr).unwrap()
}


// fn build_to_map(journeys: impl Iterator<Item = Journey>) -> BTreeMap<Arrival, Journey> {
//     let mut result = BTreeMap::new();
    
//     for j in journeys {
//         for (i, l) in  j.locations.iter().enumerate() {
//             if let Some(arrives) = l.arrives {
//                 result.insert(
//                     Arrival { id: l.id.clone(), time: arrives }, 
//                     Journey { rid: j.rid.clone(), locations: j.locations.iter().skip(i).cloned().collect() }
//                 );
//             }
//         }
//     }

//     result
// }

fn build_range(id: &str, start_time: DateTime<Tz>, end_time: DateTime<Tz>) -> RangeInclusive<(String, DateTime<Tz>)> {
    (id.to_string(), start_time)..=(id.to_string(), end_time) 
}

fn parse_journey(iter: &mut impl Iterator<Item = String>) -> Option<()> {
    let basic_sched = iter.next()?;

    fn parse_date(str: &str) -> NaiveDate {
        NaiveDate::parse_from_str(str, "%y%m%d").unwrap()
    }

    fn parse_hm_time(str: &str) -> NaiveTime {
        NaiveTime::parse_from_str(str, "%H%M").unwrap()
    }

    if basic_sched.starts_with("BS") {
        if &basic_sched[2..3] == "N" {
            let uid = &basic_sched[3..9];
            let from_date = parse_date(&basic_sched[9..15]);
            let to_date = parse_date(&basic_sched[15..21]);
            let days_of_week = &basic_sched[21..28];
            
            iter.next(); // extra data

            let origin = iter.next()?;
            if !origin.starts_with("LO") {
                return None;
            }

            let mut depart_tiploc = &origin[2..9];
            let mut depart_time = parse_hm_time(&origin[10..14]);
            if &origin[14..15] == "H" {
                depart_time += Duration::seconds(30);
            }

            for row in iter.take_while(|s| !s.starts_with("LT")) {
                let arrive_loc = &row[2..9];

                if &row[15..19] != "    " {                
                    let arrive_time = parse_hm_time(&row[15..19]);

                    // timetable::add_journey_leg();

                    let depart = London.from_local_datetime(
                        &NaiveDateTime::new(from_date, depart_time)
                    ).unwrap();
                }
            }
        }
    }

    Some(())
}

fn parse_timetable() {
    let file = File::open("./data/RJTTF652MCA.txt").unwrap();

    let mut iter = io::BufReader::new(file).lines().map_while(Result::ok);


    parse_journey(&mut iter);
}

#[tokio::main]
async fn main() -> Result<(), sqlx::Error> {
    dotenv().unwrap();

    // receive2().await;

    // return Ok(());

    // let config = aws_config::load_defaults(BehaviorVersion::latest()).await;
    // let client = aws_sdk_s3::Client::new(&config);

    // let mut objects = client
    //     .list_objects_v2()
    //     .bucket("darwin-timetables")
    //     .max_keys(10)
    //     .into_paginator()
    //     .send();

    // let mut size = 0i64;

    //  while let Some(result) = objects.next().await {
    //     match result {
    //         Ok(output) => {
    //             for object in output.contents() {
    //                 size += object.size.unwrap_or(0);
    //             }
    //         }
    //         Err(err) => {
    //             eprintln!("{err:?}")
    //         }
    //     }
    // }

    // println!("{size}");
    // return Ok(());

    // println!("{}", haversine(
    //     to_coord(50.874614, 0.005115),
    //     to_coord(52.292155, -1.535699),
    // ));

    // println!("{}", haversine(
    //     to_coord(38.898, -77.037),
    //     to_coord(48.858, 2.294),
    // ));
    // receive2().await.unwrap();

    let conn = PgPoolOptions::new()
        .max_connections(5)
        .connect(&std::env::var("DATABASE_URL").unwrap())
        .await?;

    // let text = std::fs::read_to_string("data/PPTimetable_20251022020500_v8.xml").unwrap();
    // let doc = roxmltree::Document::parse(&text).unwrap();

    // timetable::parse(&conn, &doc).await?;
    // return Ok(());


    // naptan::parse_naptan_locations(&conn).await?;

    // return Ok(());

    // let heap = parse(&doc).collect::<BinaryHeap<_>>();
    let date = NaiveDate::from_ymd_opt(2025, 10, 22).unwrap();
    let date2 = NaiveDate::from_ymd_opt(2025, 11, 22).unwrap();

    let time  = NaiveTime::from_hms_opt(8, 0, 0).unwrap();
    let start_date = London.from_local_datetime(&NaiveDateTime::new(date, time)).unwrap();
    // let text = std::fs::read_to_string("data/PPTimetable_20251022020500_v8.xml").unwrap();
    // let doc = roxmltree::Document::parse(&text).unwrap();

    // parse(&conn, &doc).await?;
    // return Ok(());

    let route = route::shortest_route(&conn, "EUSTON", "LEWES", start_date).await?;
    
    for (rid, leg) in route.iter() {
        println!("{:?}", (rid,leg));
    }

    let duration = route.last().unwrap().1.1.time - route.first().unwrap().1.0.time;
    println!("{}", duration.num_minutes());
    println!("Time: {:0>2}:{:0>2}", duration.num_hours(), duration.num_minutes() % 60);
    println!("Number of trains: {}", route.iter().map(|(id, _)| id).cloned().collect::<HashSet<_>>().len());

    Ok(())

    // let map = build_to_map(parse(&doc));

    // let range = map.range(build_range(
    //     "LMNGTNS", 
    //     start_date, 
    //     start_date + Duration::hours(3),
    // ));

    // // let neighbors = get_neighbors(range, start_date);
    // // let (n, d) = neighbors[0].clone();
    // // let next_date = start_date + d;
    // // let range2 =  map.range(build_range("COVNTRY", next_date, next_date + Duration::hours(3)));

    // // let neighbors2: = get_neighbors(range2, next_date);

    // let route = shortest_route(&map, "LMNGTNS", "LEWES", start_date);

    // for stop in route.iter() {
    //     println!("{:?}", stop);
    // }

    // let duration = route.last().unwrap().1.1.time - start_date;
    // println!("Time: {:0>2}:{:0>2}", duration.num_hours(), duration.num_minutes() % 60);
    // println!("Number of trains: {}", route.iter().map(|(id, _)| id).cloned().collect::<HashSet<_>>().len())
}
