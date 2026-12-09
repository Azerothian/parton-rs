//! The write fence's startup DDL against a real Postgres
//! (`test-support/spicedb-stack.sh -p parton-temporalize --test fence_ddl`);
//! skipped without `DATABASE_URL` (Postgres). It makes a database of its own.
//!
//! A restart where the fence is current reads the catalog only (a fenced
//! write's transaction open on `parton_write_fences` does not hold it up)
//! and the fence still records; one changed out of band (the function's
//! grant or body, the table's grants) is put back; a changed fence whose
//! table stays locked is security DDL: the start fails after the deadline,
//! and goes through once the lock is gone. Grants made to a named role (on
//! the table, a column, the function) are revoked and an owner changed is
//! given back by the next start.

use std::time::{Duration, Instant};

use parton_sea_orm::ddl::{self, DdlOutcome};
use parton_temporalize::fence::startup_ddl;
use sea_orm::{ConnectionTrait, Database, DbBackend, Statement, TransactionTrait};

async fn text(db: &sea_orm::DatabaseConnection, q: &str) -> String {
    db.query_one_raw(Statement::from_string(DbBackend::Postgres, q.to_string()))
        .await
        .unwrap()
        .unwrap()
        .try_get::<String>("", "v")
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_fence_ddl_restarts_without_a_lock_and_fails_closed() {
    let url = match std::env::var("DATABASE_URL") {
        Ok(u) if u.starts_with("postgres") => u,
        _ => {
            eprintln!("skipped: set DATABASE_URL (Postgres) to run");
            return;
        }
    };
    let admin = Database::connect(&url).await.unwrap();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let name = format!("fence_ddl_{:x}_{}", nanos, std::process::id());
    admin
        .execute_unprepared(&format!("CREATE DATABASE {name}"))
        .await
        .unwrap();
    let (base, _) = url.rsplit_once('/').unwrap();
    let db = Database::connect(format!("{base}/{name}")).await.unwrap();

    // the first start installs it; it records a fenced write
    assert_eq!(
        startup_ddl().ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Applied
    );
    let record = |id: &'static str| {
        let db = db.clone();
        async move {
            db.execute_unprepared(&format!(
                "SELECT parton_write_committed('parton-write-{id}', '{{}}'::jsonb)"
            ))
            .await
        }
    };
    record("a").await.unwrap();

    // a fenced write's transaction, open on the table
    let write = db.begin().await.unwrap();
    write
        .execute_unprepared("SELECT parton_write_committed('parton-write-held', '{}'::jsonb)")
        .await
        .unwrap();
    // the restart: nothing to do, at once, and it still records
    let t = Instant::now();
    assert_eq!(
        startup_ddl().ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Current
    );
    assert!(t.elapsed() < Duration::from_secs(1), "{:?}", t.elapsed());
    record("b").await.unwrap();

    // another build's fence, the table still locked: a security DDL, so the
    // start is refused after the deadline (the installed one kept)
    let current = startup_ddl();
    let changed = current
        .clone()
        .with_sql(format!("{};\n-- another build", current.sql()))
        .lock_timeout(Duration::from_millis(300))
        .attempts(1)
        .deadline(Duration::from_millis(1500))
        .allow_stale(false);
    let t = Instant::now();
    let e = changed.ensure_at_start(&db).await.unwrap_err().to_string();
    assert!(e.contains("start refused"), "{e}");
    assert!(t.elapsed() < Duration::from_secs(10), "{:?}", t.elapsed());
    assert!(!ddl::deferred().iter().any(|d| d.name == changed.name()));
    assert!(
        current.state(&db).await.unwrap().0,
        "the installed fence changed"
    );
    // the write ends: the next start applies it
    write.commit().await.unwrap();
    assert_eq!(
        changed.ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Applied
    );
    assert_eq!(
        current.ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Applied
    );

    // changed out of band: the function made unexecutable, the table opened
    // to everyone; the next start puts both back
    db.execute_unprepared(
        "REVOKE EXECUTE ON FUNCTION parton_write_committed(text, jsonb) FROM PUBLIC; \
         GRANT SELECT ON parton_write_fences TO PUBLIC",
    )
    .await
    .unwrap();
    assert!(!current.state(&db).await.unwrap().0);
    assert_eq!(
        current.ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Applied
    );
    assert_eq!(
        text(
            &db,
            "SELECT has_function_privilege('public', 'parton_write_committed(text, jsonb)', 'EXECUTE')::text AS v"
        )
        .await,
        "true"
    );
    assert_eq!(
        text(
            &db,
            "SELECT has_table_privilege('public', 'parton_write_fences', 'SELECT')::text AS v"
        )
        .await,
        "false"
    );
    record("c").await.unwrap();
    assert_eq!(
        text(&db, "SELECT count(*)::text AS v FROM parton_write_fences").await,
        "4"
    );
    // and a function body replaced out of band
    db.execute_unprepared(
        "CREATE OR REPLACE FUNCTION parton_write_committed(p_workflow text, p_result jsonb) \
         RETURNS void LANGUAGE plpgsql SECURITY DEFINER AS $fn$ BEGIN END $fn$",
    )
    .await
    .unwrap();
    assert_eq!(
        current.ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Applied
    );
    assert!(text(
        &db,
        "SELECT prosrc AS v FROM pg_proc WHERE proname = 'parton_write_committed'"
    )
    .await
    .contains("not a fenced write"));
    assert_eq!(
        current.ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Current
    );

    // a named role (the request role, say) granted the table, one of its
    // columns and the function by hand, and the table given to it: the
    // next start revokes the grants and gives the table back
    let role = format!("fence_ddl_probe_{}", std::process::id());
    admin
        .execute_unprepared(&format!(
            "DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{role}') THEN \
             CREATE ROLE \"{role}\" NOLOGIN; END IF; END $$"
        ))
        .await
        .unwrap();
    let me = text(&db, "SELECT current_user::text AS v").await;
    let checks = [
        format!("SELECT has_table_privilege('{role}', 'parton_write_fences', 'SELECT')::text AS v"),
        format!(
            "SELECT has_column_privilege('{role}', 'parton_write_fences', 'state', 'UPDATE')::text AS v"
        ),
        format!(
            "SELECT has_table_privilege('{role}', 'parton_write_fences', 'DELETE')::text AS v"
        ),
    ];
    let owner = "SELECT pg_get_userbyid(relowner)::text AS v FROM pg_class WHERE relname = 'parton_write_fences'";
    db.execute_unprepared(&format!(
        "GRANT SELECT ON parton_write_fences TO \"{role}\"; \
         GRANT UPDATE (state) ON parton_write_fences TO \"{role}\"; \
         GRANT EXECUTE ON FUNCTION parton_write_committed(text, jsonb) TO \"{role}\" WITH GRANT OPTION"
    ))
    .await
    .unwrap();
    for q in &checks[..2] {
        assert_eq!(text(&db, q).await, "true", "{q}");
    }
    assert!(
        !current.state(&db).await.unwrap().0,
        "a grant to a role is current"
    );
    assert_eq!(
        current.ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Applied
    );
    for q in &checks {
        assert_eq!(text(&db, q).await, "false", "{q}");
    }
    assert_eq!(
        text(
            &db,
            &format!(
                "SELECT count(*)::text AS v FROM pg_proc p, aclexplode(p.proacl) a \
                 WHERE p.proname = 'parton_write_committed' AND a.grantee = '{role}'::regrole"
            )
        )
        .await,
        "0",
        "the role's grant on the function is left"
    );
    // the table given away: the owner (as the new owner) holds every
    // privilege on it, so it is the owner the start must take back
    db.execute_unprepared(&format!(
        "ALTER TABLE parton_write_fences OWNER TO \"{role}\""
    ))
    .await
    .unwrap();
    assert_eq!(text(&db, owner).await, role);
    assert!(
        !current.state(&db).await.unwrap().0,
        "a changed owner is current"
    );
    assert_eq!(
        current.ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Applied
    );
    assert_eq!(text(&db, owner).await, me);
    for q in &checks {
        assert_eq!(text(&db, q).await, "false", "{q}");
    }
    assert_eq!(
        current.ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Current
    );
    record("d").await.unwrap();

    db.close().await.ok();
    admin
        .execute_unprepared(&format!("DROP DATABASE {name} WITH (FORCE)"))
        .await
        .unwrap();
    admin
        .execute_unprepared(&format!("DROP ROLE IF EXISTS \"{role}\""))
        .await
        .unwrap();
}
