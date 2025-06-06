use sqlx::{Connection, PgConnection};


#[tokio::main]
async fn main() -> Result<(), sqlx::Error> {
    let mut conn = PgConnection::connect(&std::env::var("DATABASE_URL").unwrap()).await?;

    sqlx::migrate!()
        .run(&mut conn)
        .await?;

    Ok(())
}
