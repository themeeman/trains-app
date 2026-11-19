use chrono::{DateTime, NaiveDateTime, Utc};
use chrono_tz::Tz;
use dotenvy::dotenv;
use juniper::{AnyExt, EmptyMutation, EmptySubscription, GraphQLObject, Variables, graphql_object};
use sqlx::{PgPool, postgres::PgPoolOptions};
use trains::route::{self, Arrival, Departure, Journey, shortest_route};


struct Context {
    db: PgPool,
}

impl juniper::Context for Context {}

struct Query;

#[graphql_object]
#[graphql(context = Context)]
impl Query {
    async fn journey<'db>(
        ctx: &'db Context,
        from: String, 
        to: String,  
        #[graphql(default = Utc::now().date_naive())] start_time: NaiveDateTime,
    ) -> Journey {
        let r = shortest_route(&ctx.db, &from, &to, start_time).await.unwrap();

        return r
    }
}
type Schema = juniper::RootNode<Query, EmptyMutation<Context>, EmptySubscription<Context>>;

#[tokio::main]
async fn main() -> Result<(), sqlx::Error> {
    dotenv().unwrap();
    let conn = PgPoolOptions::new()
        .max_connections(5)
        .connect(&std::env::var("DATABASE_URL").unwrap())
        .await?;

    let ctx = Context { db: conn };

    match juniper::execute(
        r#"
        query { 
            journey(from: "LMNGTNS", to: "WARWPWY", startTime: "2026-01-03T10:00:00") { 
                trains { 
                    trainId, 
                    from, 
                    to, 
                    departs,
                    arrives 
                }  
            } 
        }"#,
        None,
        &Schema::new(Query, EmptyMutation::new(), EmptySubscription::new()),
        &Variables::new(),
        &ctx,
    ).await {
        Ok((res, _errs)) => {
            let res = res.as_object_value().unwrap().get_field_value("journey").unwrap().as_object_value().unwrap().get_field_value("trains").unwrap().as_list_value().unwrap();
            for obj in res {
                println!("{obj}");
            }
        },
        Err(err) => {
            eprintln!("{err}");
        },
    }

    Ok(())
}
