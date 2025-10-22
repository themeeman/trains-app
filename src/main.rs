use std::{cmp::Reverse, collections::{btree_map, BTreeMap, BinaryHeap, HashMap}, f64, ops::RangeInclusive};
use chrono_tz::{Europe::London, Tz};
use dotenvy::dotenv;
use chrono::{DateTime, Duration, NaiveDate, NaiveDateTime, NaiveTime, TimeDelta, TimeZone};
use rdkafka::{config::RDKafkaLogLevel, consumer::{CommitMode, Consumer, StreamConsumer}, error::KafkaResult, message::Headers, ClientConfig, Message};
use roxmltree::{Document, Node};
use smallvec::SmallVec;
use sqlx::{postgres::PgPoolOptions, PgPool, Postgres, Transaction};

mod path;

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

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Leg(Departure, Arrival);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Arrival {
    id: String,
    time: DateTime<Tz>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Departure {
    id: String,
    time: DateTime<Tz>,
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

async fn add_journey(conn: &mut Transaction<'static, Postgres>, rid: &str, train_id: &str, date: NaiveDate) -> Result<bool, sqlx::Error> {
    sqlx::query!("
        INSERT INTO train (train_id) VALUES ($1) ON CONFLICT DO NOTHING
    ", train_id).execute(&mut **conn).await?;

    Ok(sqlx::query!("
        INSERT INTO journey (rid, date, train_id) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING
    ", rid, date, train_id)
    .execute(&mut **conn)
    .await?
    .rows_affected() == 1)
}

struct JourneyLeg {
    rid: String,
    departure: Departure,
    arrival: Arrival,
}

async fn add_journey_leg(conn: &mut sqlx::Transaction<'static, Postgres>, rid: &str, departure: Departure, arrival: Arrival) -> Result<(), sqlx::Error> {
    sqlx::query!("
        INSERT INTO location (tpl) VALUES ($1) ON CONFLICT DO NOTHING
    ", arrival.id).execute(&mut **conn).await?;
    sqlx::query!("
        INSERT INTO location (tpl) VALUES ($1) ON CONFLICT DO NOTHING
    ", departure.id).execute(&mut **conn).await?;
    sqlx::query!("
        INSERT INTO journey_leg (rid, depart_loc, arrive_loc, depart_time, arrive_time) VALUES ($1, $2, $3, $4, $5)
    ", rid, departure.id, arrival.id, departure.time, arrival.time).execute(&mut **conn).await?;

    Ok(())
}

async fn parse(conn: &PgPool, doc: &Document<'_>) -> Result<(), sqlx::Error> {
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
            let rid = journey.attribute("rid").unwrap();
            let train_id = journey.attribute("trainId").unwrap();
            let mut date = NaiveDate::parse_from_str(journey.attribute("ssd").unwrap(), "%Y-%m-%d").unwrap();
            let mut tx = conn.begin().await?;

            if !add_journey(&mut tx, rid, train_id, date).await? {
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
                    println!("Missing wtd or wta on journey {}", rid);
                    continue;
                }

                let (depart_time, arrive_time) = parse_date_pair(
                    &mut date, 
                    departure.attribute("wtd").unwrap(), 
                    arrival.attribute("wta").unwrap(),
                );
                add_journey_leg(
                    &mut tx, 
                    rid, 
                    Departure { 
                        id: departure.attribute("tpl").unwrap().to_string(), 
                        time: depart_time,
                    }, 
                    Arrival { 
                        id: arrival.attribute("tpl").unwrap().to_string(), 
                        time: arrive_time,
                    }, 
                ).await?;
            }

            tx.commit().await?;
        };
    
    Ok(())
}

fn build_to_map(journeys: impl Iterator<Item = Journey>) -> BTreeMap<Arrival, Journey> {
    let mut result = BTreeMap::new();
    
    for j in journeys {
        for (i, l) in  j.locations.iter().enumerate() {
            if let Some(arrives) = l.arrives {
                result.insert(
                    Arrival { id: l.id.clone(), time: arrives }, 
                    Journey { rid: j.rid.clone(), locations: j.locations.iter().skip(i).cloned().collect() }
                );
            }
        }
    }

    result
}

fn build_range(id: &str, start_time: DateTime<Tz>, end_time: DateTime<Tz>) -> RangeInclusive<Arrival> {
    Arrival{ id: id.to_string(), time: start_time }..=Arrival{ id: id.to_string(), time: end_time }
}

async fn get_neighbors(conn: &PgPool, loc: &str, start_time: DateTime<Tz>) -> Result<Vec<JourneyLeg>, sqlx::Error> {
    Ok(sqlx::query!(
    r#"
    SELECT * from (
        SELECT 
            rid,
            depart_loc,
            arrive_loc,
            depart_time,
            arrive_time,
            RANK() OVER(PARTITION BY arrive_loc ORDER BY depart_time ASC) AS r
        FROM journey_leg 
        WHERE depart_loc = $1 
        AND depart_time >= $2
        ORDER BY depart_time ASC
    ) t WHERE t.r = 1
    "#, loc, start_time)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(|rec| 
        JourneyLeg  { 
            rid: rec.rid,
            arrival: Arrival { id: rec.arrive_loc, time: rec.arrive_time.with_timezone(&London) }, 
            departure: Departure { id:  rec.depart_loc, time: rec.depart_time.with_timezone(&London) }, 
        })
    .collect::<Vec<_>>())
}

async fn shortest_route<'a>(conn: &PgPool, start: &str, end: &str, start_time: DateTime<Tz>) -> Result<Vec<(String, Leg)>, sqlx::Error> {
    fn reconstruct_path<'a>(
        legs: &HashMap<(String, String), (String, Leg)>,
        came_from: &HashMap<String, String>,
        mut current: String
    ) -> Vec<(String, Leg)> {
        let mut path = vec![];

        while let Some(node) = came_from.get(&current) {
            let (rid, departure) = legs.get(&(node.clone(), current))
                .cloned()
                .unwrap();
            path.push((rid, departure.clone()));
            current = node.clone();
        };
    
        path.reverse();
        path
    }
    
    let mut discovered = BinaryHeap::new();
    discovered.push(Reverse((Duration::zero(), start.to_string())));

    let mut came_from = HashMap::new();
    let mut gScore = HashMap::new();
    gScore.insert(start.to_string(), Duration::zero());

    let mut legs = HashMap::new();
    // let mut arrivals: HashMap<_, _> = HashMap::new();
    
    while let Some(Reverse((duration, current))) = discovered.pop() {   
        println!("{} {:?}", duration.num_minutes(), current);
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
                discovered.push(Reverse((tentative_gScore, neighbor.id.clone())));
            }
        }
    };

    unreachable!("No route between {} and {} starting at {} exists", start, end, start_time)
}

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

fn to_coord(long: f64, lat: f64) -> Coord {
    let to_rad = |x| x * f64::consts::PI / 180.;
    
    Coord(to_rad(long), to_rad(lat))
}

fn get_child_of_name<'a, 'input>(node: Node<'a, 'input>, name: &'_ str) -> Option<Node<'a, 'input>> {
    node.children().find(|x| x.has_tag_name(name))
}

fn get_children_of_name<'a, 'input>(node: Node<'a, 'input>, name: &'_ str) -> impl Iterator<Item = Node<'a, 'input>> {
    node.children().filter(move |x| x.has_tag_name(name))
}

struct StopPoint<'a> {
    tiploc_ref: &'a str,
    long: f64,
    lat: f64,
}

fn parse_stop_point<'a, 'input>(node: Node<'a, 'input>) -> Option<StopPoint<'a>> {
    let mut tiploc_ref = None;
    let mut long: Option<&str> = None;
    let mut lat: Option<&str> = None;
    for child in node.descendants() {
        if child.has_tag_name("StopType") {
            println!("{:?}", child.first_child().and_then(|s| s.text()));
        }
        if child.has_tag_name("Longitude") {
            long = child.text();
        } else if child.has_tag_name("Latitude") {
            lat = child.text();
        } else if child.has_tag_name("TiplocRef") {
            tiploc_ref = child.first_child().and_then(|s| s.text());
        } else if child.has_tag_name("StopType") && child.first_child().and_then(|s| s.text()).map(|s| s.trim()) != Some("RLY") {
            return None;
        }
    }
    
    if let (Some(tiploc_ref), Some(Ok(long)), Some(Ok(lat))) = (tiploc_ref, long.map(|x| x.parse::<f64>()), lat.map(|x| x.parse::<f64>())) {
        Some(StopPoint { tiploc_ref: tiploc_ref, long: long, lat: lat })
    } else {
        None
    }
}

async fn parse_naptan_locations(conn: &PgPool) -> Result<(), sqlx::Error> {
    let text = std::fs::read_to_string("data/NaPTAN.xml").unwrap();
    let doc = roxmltree::Document::parse(&text).unwrap();

    for stopPoints in get_children_of_name(doc.root_element(), "StopPoints") {
        for stopPoint in get_children_of_name(stopPoints, "StopPoint") {
            if let Some(StopPoint { tiploc_ref, lat, long }) = parse_stop_point(stopPoint) {
                println!("{} {} {}", tiploc_ref, lat, long);
                if let Err(err) = sqlx::query!(r#"
                    INSERT INTO location_long_lat (tpl, lat, long) VALUES ( $1, $2, $3 )
                "#, tiploc_ref, lat, long).execute(conn).await {
                    println!("{}", err);
                }
            }
        }
    }

    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), sqlx::Error> {
    dotenv().ok();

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

    // parse_naptan_locations(&conn).await?;

    // return Ok(());

    // let heap = parse(&doc).collect::<BinaryHeap<_>>();
    let date = NaiveDate::from_ymd_opt(2025, 6, 29).unwrap();
    let time  = NaiveTime::from_hms_opt(8, 0, 0).unwrap();
    let start_date = London.from_local_datetime(&NaiveDateTime::new(date, time)).unwrap();

    // parse(&conn, &doc).await?;
    shortest_route(&conn, "LMNGTNS", "LEWES", start_date).await?.iter().for_each(|(rid, leg)| println!("{:?}", (rid,leg)));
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
