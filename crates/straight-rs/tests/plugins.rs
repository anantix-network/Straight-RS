mod common;
use common::*;
use std::time::Duration;
use straight_rs::Event;
use straight_rs::model::GuildId;

#[tokio::test]
async fn lavalyrics_and_sponsorblock_plugin_rest() {
    let mock = Mock::start().await;
    let c = client(&[&mock]).await;
    let p = c.player(GuildId(7));
    // Route the player.
    let _ = p.add_mix("MIX", None).await;

    let lyrics = p.current_lyrics().await.unwrap();
    assert_eq!(lyrics.provider.as_deref(), Some("lavalyrics"));
    assert!(!lyrics.lines.is_empty());

    let encoded = mock.state.session_id.clone(); // unused; call via rest on node
    let _ = encoded;
    let from_encoded = c.nodes()[0]
        .rest()
        .lyrics_for_encoded("QAAA")
        .await
        .unwrap();
    assert_eq!(from_encoded.text.as_deref(), Some("plain"));

    p.subscribe_lyrics().await.unwrap();
    p.unsubscribe_lyrics().await.unwrap();

    p.set_sponsorblock_categories(&["sponsor".into(), "intro".into()])
        .await
        .unwrap();
    let cats = p.sponsorblock_categories().await.unwrap();
    assert!(cats.contains(&"sponsor".into()));
    p.clear_sponsorblock_categories().await.unwrap();
}

#[tokio::test]
async fn plugin_events_surface() {
    let mock = Mock::start().await;
    let c = client(&[&mock]).await;
    let mut rx = c.events();

    mock.push_text(
        r#"{"op":"event","type":"LyricsFoundEvent","guildId":"7","lyrics":{"sourceName":"yt","provider":"ll","text":null,"lines":[],"plugin":{}}}"#,
    );
    let e = next_event(&mut rx, |e| matches!(e, Event::LyricsFound { .. })).await;
    assert_eq!(e.guild(), Some(GuildId(7)));

    mock.push_text(r#"{"op":"event","type":"LineUpdateEvent","guildId":"7","line":{"timestamp":1,"duration":2,"line":"x"}}"#);
    let e = next_event(&mut rx, |e| matches!(e, Event::LyricsLine { .. })).await;
    assert_eq!(e.guild(), Some(GuildId(7)));

    mock.push_text(
        r#"{"op":"event","type":"SegmentsLoaded","guildId":"7","segments":[{"category":"sponsor","start":0,"end":1}]}"#,
    );
    let _ = next_event(&mut rx, |e| matches!(e, Event::SegmentsLoaded { .. })).await;

    mock.push_text(
        r#"{"op":"event","type":"ChaptersLoaded","guildId":"7","chapters":[{"name":"Intro","start":0,"end":10,"private":false}]}"#,
    );
    let _ = next_event(&mut rx, |e| matches!(e, Event::ChaptersLoaded { .. })).await;

    // ensure SEARCH_PREFIXES is linked
    assert!(straight_rs::lavasrc::SEARCH_PREFIXES.contains(&"spsearch"));
    let _ = Duration::from_secs(1);
}
