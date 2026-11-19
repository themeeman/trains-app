use std::{collections::HashMap, ops::RangeInclusive};
use chrono_tz::Tz;
use dotenvy::dotenv;
use chrono::{DateTime, NaiveDate, NaiveDateTime};
use rdkafka::{config::RDKafkaLogLevel, consumer::{CommitMode, Consumer, StreamConsumer}, error::KafkaResult, message::Headers, ClientConfig, Message};
use roxmltree::Node;
use sqlx::postgres::PgPoolOptions;

mod naptan;
mod darwin_timetable;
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

fn build_range(id: &str, start_time: DateTime<Tz>, end_time: DateTime<Tz>) -> RangeInclusive<(&str, DateTime<Tz>)> {
    (id, start_time)..=(id, end_time) 
}

#[tokio::main]
async fn main() -> Result<(), sqlx::Error> {
    dotenv().unwrap();
    let conn = PgPoolOptions::new()
        .max_connections(5)
        .connect(&std::env::var("DATABASE_URL").unwrap())
        .await?;

    let start_date = NaiveDateTime::parse_from_str("2026-02-02T12:00:00", "%Y-%m-%dT%H:%M:%S").unwrap();

    let mut route = route::shortest_route(&conn, "LMNGTNS", "LEWES", start_date).await?;

    // print(&route);

    route = route::reconcile_path(&conn, route).await?;

    route::print(&route);

    let dt = |str| NaiveDateTime::parse_from_str(str, "%Y-%m-%dT%H:%M:%S").unwrap();
    let d = |str| NaiveDate::parse_from_str(str, "%Y-%m-%d").unwrap();

    // let journey = Journey { 
    //     origin: "LMNGTNS".to_string(), 
    //     dest: "LEWES".to_string(), 
    //     trains: vec![
    //         Train { 
    //             transport: Transport::Train("C75197".to_string(), d("2026-01-03")), 
    //             from: "LMNGTNS".to_string(), 
    //             to: "BNBR".to_string(), 
    //             departs: dt("2026-01-03T10:00:30"), 
    //             arrives: dt("2026-01-03T10:16:00"), 
    //             legs: vec![
    //                 Leg(
    //                     Departure { id: "LMNGTNS".to_string(), time: dt("2026-01-03T10:00:30"), position: (4462, 2405) }, 
    //                     Arrival { id: "BNBR".to_string(), time: dt("2026-01-03T10:16:00"), position: (4317, 2653) }
    //                 )
    //             ] 
    //         }, 
    //         Train { 
    //             transport: Train("C90779", 2026-01-03),
    //             from: "BNBR", 
    //             to: "MARYLBN", 
    //             departs: 2026-01-03T10:40:00, 
    //             arrives: 2026-01-03T11:45:00, 
    //             legs: [
    //                 Leg(
    //                     Departure { id: "BNBR", time: 2026-01-03T10:40:00, position: (4586, 2231) },
    //                     Arrival { id: "BCSTN", time: 2026-01-03T10:52:30, position: (4462, 2405) }), 
    //                 Leg(
    //                     Departure { id: "BCSTN", time: 2026-01-03T10:54:00, position: (4734, 2090) },
    //                     Arrival { id: "HADMATP", time: 2026-01-03T11:05:30, position: (4586, 2231) }
    //                 ), 
    //                 Leg(
    //                     Departure { id: "HADMATP", time: 2026-01-03T11:07:00, position: (4869, 1930) }, 
    //                     Arrival { id: "HWYCOMB", time: 2026-01-03T11:19:00, position: (4734, 2090) }), 
    //                 Leg(
    //                     Departure { id: "HWYCOMB", time: 2026-01-03T11:20:00, position: (5275, 1820) },
    //                     Arrival { id: "MARYLBN", time: 2026-01-03T11:45:00, position: (4869, 1930) }
    //                 )
    //             ] 
    //         }, 
    //         Train { 
    //             transport: Other(Tube), 
    //             from: "MARYLBN",
    //             to: "VICTRIC",
    //             departs: 2026-01-03T11:45:00,
    //             arrives: 2026-01-03T12:03:00,
    //             legs:[
    //                 Leg(
    //                     Departure { id: "MARYLBN", time: 2026-01-03T11:45:00, position: (5275, 1820) }, 
    //                     Arrival { id: "VICTRIC", time: 2026-01-03T12:03:00, position: (5289, 1790) }
    //                 )
    //             ] 
    //         }, 
    //         Train { 
    //             transport: Train("W60142", 2026-01-03), 
    //             from: "VICTRIC", 
    //             to: "THBDGS", 
    //             departs: 
    //             2026-01-03T12:05:00, 
    //             arrives: 2026-01-03T12:43:30, 
    //             legs: [
    //                 Leg(
    //                     Departure { id: "VICTRIC", time: 2026-01-03T12:05:00, position: (5272, 1755) }, Arrival { id: "CLPHMJC", time: 2026-01-03T12:11:00, position: (5289, 1790) }), Leg(Departure { id: "CLPHMJC", time: 2026-01-03T12:12:00, position: (5328, 1658) }, Arrival { id: "ECROYDN", time: 2026-01-03T12:21:30, position: (5272, 1755) }), Leg(Departure { id: "ECROYDN", time: 2026-01-03T12:23:30, position: (5287, 1413) }, Arrival { id: "GTWK", time: 2026-01-03T12:37:30, position: (5328, 1658) }), Leg(Departure { id: "GTWK", time: 2026-01-03T12:39:00, position: (5288, 1369) }, Arrival { id: "THBDGS", time: 2026-01-03T12:43:30, position: (5287, 1413) })] }, Train { transport: Train("G84492", 2026-01-03), from: "THBDGS", to: "HYWRDSH", departs: 2026-01-03T12:50:30, arrives: 2026-01-03T12:59:00, legs: [Leg(Departure { id: "THBDGS", time: 2026-01-03T12:50:30, position: (5330, 1246) }, Arrival { id: "HYWRDSH", time: 2026-01-03T12:59:00, position: (5288, 1369) })] }, Train { transport: Train("W60257", 2026-01-03), from: "HYWRDSH", to: "LEWES", departs: 2026-01-03T13:08:00, arrives: 2026-01-03T13:25:30, legs: [Leg(Departure { id: "HYWRDSH", time: 2026-01-03T13:08:00, position: (5320, 1200) }, Arrival { id: "WVLSFLD", time: 2026-01-03T13:11:30, position: (5330, 1246) }), Leg(Departure { id: "WVLSFLD", time: 2026-01-03T13:12:00, position: (5400, 1135) }, Arrival { id: "COKSBDG", time: 2026-01-03T13:20:30, position: (5320, 1200) }), Leg(Departure { id: "COKSBDG", time: 2026-01-03T13:21:00, position: (5417, 1098) }, Arrival { id: "LEWES", time: 2026-01-03T13:25:30, position: (5400, 1135) })] }] }

    // println!("{}", duration.num_minutes());
    // println!("Time: {:0>2}:{:0>2}", duration.num_hours(), duration.num_minutes() % 60);

    Ok(())

}
