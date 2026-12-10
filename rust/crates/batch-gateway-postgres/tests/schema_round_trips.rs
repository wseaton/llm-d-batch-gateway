//! Round trips of a warm start against a real Postgres: with the tables
//! migrated, a gateway running the api and worker roles checks the schema
//! version and opens its catalogs in a fixed number of client requests,
//! counted by a [`Relay`] in front of the server.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use batch_gateway_postgres::{
    files::PostgresFileCatalog,
    migrations::{self, SchemaTables},
    pool::Database,
};
use common::{Postgres, relay::Relay, test_store};

/// Client requests of a warm start of the api and worker roles, apart from
/// the pings of connections returning to the pool.
const WARM_START_ROUND_TRIPS: u64 = 3;

/// Check the schema version and open the file catalog over `db` as a
/// gateway with the api and worker roles does at startup; the batch and
/// worker catalogs open without a request.
async fn open_catalogs(db: &Database, tables: &SchemaTables) {
    migrations::check(db, tables).await.unwrap();
    PostgresFileCatalog::new(
        db.clone(),
        tables.files.clone(),
        u64::MAX >> 1,
        &test_store(),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_warm_start_takes_a_fixed_number_of_round_trips() {
    let postgres = Postgres::start().await;
    let tables = postgres.migrated("warm").await;
    open_catalogs(&postgres.db, &tables).await;

    let relay = Relay::start(&postgres.url).await;
    let db = relay.connect().await;

    open_catalogs(&db, &tables).await;
    assert_eq!(relay.take(), WARM_START_ROUND_TRIPS);
}
