mod common;
use common::*;
use std::time::Duration;
use straight_rs::model::{
    FadeCurve, FadeSetting, Fading, LyricsLoadResult, UpdatePlayer, UpdateSponsorBlock, UpdateTrack,
};
use straight_rs::{Event, GuildId, VoiceReceiveFormat, VoiceReceiveOp, encode_frame};

#[tokio::test]
async fn lyrics_chapters_mix_and_sponsorblock_rest() {
    let mock = Mock::start().await;
    let c = client(&[&mock]).await;
    c.wait_ready(Duration::from_secs(2)).await.unwrap();

    match c.load_lyrics("QAAA", Some("en")).await.unwrap() {
        LyricsLoadResult::Lyrics(l) => assert_eq!(l.lines[0].text, "hi"),
        other => panic!("{other:?}"),
    }
    let chapters = c.load_chapters("QAAA").await.unwrap();
    assert_eq!(chapters[0].title, "Intro");

    let p = c.player(GuildId(7));
    // Touch the node so session_rest can resolve (play empty update via fetch path).
    let layer = p.add_mix("MIX", Some(0.9)).await.unwrap();
    assert_eq!(layer.volume, 0.9);
    assert_eq!(p.mixes().await.unwrap().len(), 1);
    p.set_mix_volume(&layer.mix_id, 0.5).await.unwrap();
    p.remove_mix(&layer.mix_id).await.unwrap();

    let sb = p
        .update_sponsorblock(UpdateSponsorBlock {
            enabled: Some(true),
            categories: Some(vec!["sponsor".into()]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(sb.enabled);
    p.clear_sponsorblock().await.unwrap();
}

#[tokio::test]
async fn connection_meaning_trackstream_loadstream() {
    let mock = Mock::start().await;
    let c = client(&[&mock]).await;

    let conn = c.connection().await.unwrap();
    assert_eq!(conn.status, "good");
    assert!(conn.metrics.speed.bps > 0.0);

    match c.meaning("QAAA", Some("en")).await.unwrap() {
        straight_rs::model::MeaningLoadResult::Meaning(m) => {
            assert_eq!(m.title, "Song");
            assert_eq!(m.provider.as_deref(), Some("wikipedia"));
        }
        other => panic!("{other:?}"),
    }

    let stream = c.trackstream("QAAA", Some(251)).await.unwrap();
    assert!(stream.url.starts_with("https://"));
    assert!(!stream.formats.is_empty());

    let pcm = c.nodes()[0]
        .rest()
        .loadstream("QAAA", Some(0), Some(100))
        .await
        .unwrap();
    assert_eq!(&pcm[..], b"PCM");

    // nextTrack + fading serialize on UpdatePlayer
    let body = serde_json::to_value(UpdatePlayer {
        next_track: Some(UpdateTrack {
            encoded: Some(Some("NEXT".into())),
            ..Default::default()
        }),
        fading: Some(Fading {
            enabled: Some(true),
            track_start: Some(FadeSetting {
                duration: 1000,
                curve: Some(FadeCurve::Linear),
            }),
            ..Default::default()
        }),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(body["nextTrack"]["encoded"], "NEXT");
    assert_eq!(body["fading"]["enabled"], true);
}

#[tokio::test]
async fn mix_and_sponsorblock_events_surface() {
    let mock = Mock::start().await;
    let c = client(&[&mock]).await;
    let mut rx = c.events();
    let track = r#"{"encoded":"E","info":{"identifier":"i","isSeekable":true,"author":"a","length":1,"isStream":false,"position":0,"title":"t","uri":null,"artworkUrl":null,"isrc":null,"sourceName":"s"},"pluginInfo":{},"userData":{}}"#;
    mock.push_text(format!(
        r#"{{"op":"event","type":"MixStartedEvent","guildId":"7","mixId":"m1","volume":0.8,"track":{track}}}"#
    ));
    let e = next_event(&mut rx, |e| matches!(e, Event::MixStarted { .. })).await;
    assert!(matches!(
        e,
        Event::MixStarted {
            guild: GuildId(7),
            ..
        }
    ));

    mock.push_text(
        r#"{"op":"event","type":"SponsorBlockSegmentSkippedEvent","guildId":"7","segment":{"uuid":"u","start":1.0,"end":2.0,"category":"sponsor","actionType":"skip","votes":0,"locked":false,"videoDuration":10.0,"description":""}}"#,
    );
    let e = next_event(&mut rx, |e| {
        matches!(e, Event::SponsorBlockSegmentSkipped { .. })
    })
    .await;
    assert_eq!(e.guild(), Some(GuildId(7)));
}

#[tokio::test]
async fn voice_receive_binary_frames() {
    let mock = Mock::start().await;
    let c = client(&[&mock]).await;
    c.wait_ready(Duration::from_secs(2)).await.unwrap();
    let p = c.player(GuildId(7));
    // Ensure the player is routed to the mock node.
    let _ = p.add_mix("MIX", None).await;
    let mut vr = p.voice_receive().await.unwrap();
    // Give the mock voice WebSocket time to subscribe before we push.
    tokio::time::sleep(Duration::from_millis(50)).await;
    mock.push_binary(encode_frame(
        VoiceReceiveOp::Data,
        VoiceReceiveFormat::Opus,
        "7",
        "9",
        1,
        2,
        b"frame",
    ));
    let frame = tokio::time::timeout(Duration::from_secs(2), vr.recv())
        .await
        .expect("timeout")
        .expect("closed")
        .unwrap();
    assert_eq!(frame.op, VoiceReceiveOp::Data);
    assert_eq!(&frame.payload[..], b"frame");
    assert_eq!(frame.user_id.0, 9);
}
