#![forbid(unsafe_code)]

//! Hierarchical actor naming & registry lookup (`ActorRef` vs `ActorPid`).
//!
//! Demonstrates:
//! - Registering named actors via `sys.spawn_named(...)` and child hierarchy paths (`"services/auth"`)
//! - Looking up typed logical handles (`sys.actor_ref::<T>(path)`) and live physical handles (`resolve_ref` / `resolve_pid`)
//! - Strict `parse_ref` validation rejecting malformed paths (`""`, `"a//b"`, `"../escape"`)

use std::time::Duration;

use taozi::prelude::*;

#[derive(Actor)]
struct AuthService {
    issuer: String,
}

#[messages]
impl AuthService {
    fn verify(&self, token: String) -> bool {
        token.starts_with(&self.issuer)
    }
}

#[derive(Actor)]
struct ServicesRoot;

#[messages]
impl ServicesRoot {
    fn start_auth(&mut self, issuer: String, ctx: &mut ActorCtx<'_, Self>) -> ActorPid<AuthService> {
        ctx.spawn_child(
            move || AuthService {
                issuer: issuer.clone(),
            },
            SpawnOptions::new().with_name("auth"),
        )
        .expect("spawn services/auth")
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sys = ActorSystem::try_new("registry_node")?;

    // Top-level actor `"services"` spawns child `"auth"` -> automatic hierarchical path `"services/auth"`.
    let root = sys.spawn_named("services", ServicesRoot).await?;
    let auth_pid = root
        .call(StartAuth {
            issuer: String::from("taozi_"),
        })
        .await?;

    // Look up by logical path anywhere in the system.
    let auth_ref = sys.actor_ref::<AuthService>("services/auth")?;
    let resolved = auth_ref.resolve().expect("services/auth must be live");
    assert_eq!(resolved.pid(), auth_pid.pid());

    // Also resolve directly by physical `Pid` (type-checked via `TypeId`).
    let resolved_by_pid = sys
        .resolve_pid::<AuthService>(auth_pid.pid())
        .expect("resolve_pid matches exact type");
    assert_eq!(resolved_by_pid.pid(), auth_pid.pid());

    assert!(
        auth_ref
            .call(Verify {
                token: String::from("taozi_token_123"),
            })
            .await?
    );
    assert!(
        !auth_ref
            .call(Verify {
                token: String::from("invalid_token"),
            })
            .await?
    );

    // Malformed logical paths are rejected strictly.
    assert!(parse_ref("services//auth").is_err());
    assert!(parse_ref("../escape").is_err());
    println!(
        "Resolved logical ref `{}` -> physical pid `{}`",
        auth_ref.addr(),
        resolved.pid()
    );

    sys.shutdown(Duration::from_secs(2)).await?;
    Ok(())
}
