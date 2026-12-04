mod common;
use common::*;
use serde_json::json;
use std::time::Duration;
use straight_rs::model::{GuildId, Track};
use straight_rs_queue::{LoopMode, QueueDriver, QueueManager};

fn track(encoded: &str) -> Track {
    serde_json::from_value(track_json(encoded)).unwrap()
}

#[tokio::test]
async fn queue_driver_auto_advances_on_track_end() {
    let mock = Mock::start().await;
    let c = client(&[&mock]).await;
    let queues = QueueManager::new();
    let _driver = QueueDriver::spawn(c.clone(), queues.clone());

    let guild = GuildId(42);
    queues.set_current(guild, Some(track("playing")));
    queues.enqueue(guild, track("next")).unwrap();

    mock.push_text(
        json!({
            "op": "event",
            "type": "TrackEndEvent",
            "guildId": "42",
            "track": track_json("playing"),
            "reason": "finished"
        })
        .to_string(),
    );

    // Wait for driver to PATCH the next track.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let patches = mock.requests_matching("PATCH", "/v4/sessions/");
        let advanced = patches
            .iter()
            .any(|r| r.body.pointer("/track/encoded").and_then(|v| v.as_str()) == Some("next"));
        if advanced {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            panic!(
                "driver did not play next track; requests={:?}",
                mock.requests()
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    assert_eq!(queues.len(guild), 0);
    assert_eq!(queues.loop_mode(guild), LoopMode::Off);
}
