use roxmltree::Node;
use sqlx::PgPool;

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

fn get_children_of_name<'a, 'input>(node: Node<'a, 'input>, name: &'_ str) -> impl Iterator<Item = Node<'a, 'input>> {
    node.children().filter(move |x| x.has_tag_name(name))
}

pub async fn parse_naptan_locations(conn: &PgPool) -> Result<(), sqlx::Error> {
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