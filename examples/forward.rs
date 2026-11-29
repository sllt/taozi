#![forbid(unsafe_code)]

//! Zero-allocation request forwarding with `ctx.try_forward(&target, msg)`.
//!
//! `PlayersRouter` transfers the caller's `RawReplyHandle` directly to the target `Player`
//! actor so `Player` replies straight back to the original caller with 0 extra channels
//! and 0 intermediate task spawns.

use std::collections::HashMap;
use std::time::Duration;

use taozi::prelude::*;

#[derive(Actor)]
struct Player {
    health: f32,
}

#[messages]
impl Player {
    fn damage(&mut self, amount: f32) -> Result<f32, &'static str> {
        if amount < 0.0 {
            return Err("negative_damage");
        }
        self.health = (self.health - amount).max(0.0);
        Ok(self.health)
    }
}

#[derive(Actor)]
struct PlayersRouter {
    players: HashMap<u64, ActorPid<Player>>,
}

#[derive(Debug)]
struct ForwardDamage {
    player_id: u64,
    amount: f32,
}

impl Message<ForwardDamage> for PlayersRouter {
    type Ok = f32;
    type Reject = &'static str;

    fn handle(
        &mut self,
        msg: ForwardDamage,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        let Some(player) = self.players.get(&msg.player_id) else {
            return ReplyOutcome::Ready(Err("unknown_player"));
        };
        // Transfers the caller's reply ticket straight into `player`'s mailbox (0 allocations!).
        match ctx.try_forward(player, Damage { amount: msg.amount }) {
            Ok(delegated) => delegated,
            Err(_) => ReplyOutcome::Ready(Err("player_unavailable")),
        }
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sys = ActorSystem::local();
    let hero = sys.spawn_actor(Player { health: 100.0 }).await?;

    let mut players = HashMap::new();
    players.insert(0, hero);
    let router = sys.spawn_actor(PlayersRouter { players }).await?;

    let remaining = router
        .call(ForwardDamage {
            player_id: 0,
            amount: 38.2,
        })
        .await?;
    println!("Player 0 health after forwarded damage: {remaining:.1}");
    assert!((remaining - 61.8).abs() < 0.01);

    let missing = router
        .call(ForwardDamage {
            player_id: 99,
            amount: 10.0,
        })
        .await;
    assert!(matches!(missing, Err(CallError::Rejected("unknown_player"))));

    sys.shutdown(Duration::from_secs(2)).await?;
    Ok(())
}
