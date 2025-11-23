use chrono::{DateTime, NaiveDate};
use chrono_tz::Tz;

pub struct JourneyLeg {
    pub rid: (String, NaiveDate),
    pub departure: Departure,
    pub arrival: Arrival,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Leg(pub Departure, pub Arrival);

#[derive(Debug, Clone, PartialEq)]
pub struct Arrival {
    pub id: String,
    pub time: DateTime<Tz>,
    pub position: (f64, f64),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Departure {
    pub id: String,
    pub time: DateTime<Tz>,
    pub position: (f64, f64),
}

pub mod darwin_timetable;
