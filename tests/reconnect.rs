mod proto_fixture;
use proto_fixture::{Cmd, Resp, TestProto};

use wstunnel::testing::TestHarness;

#[tokio::test]
async fn agent_reconnects_after_relay_drop() {
    let (harness, relay) = TestHarness::<TestProto>::new().await;

    harness.agent.on_call(|cmd: Cmd| {
        Box::pin(async move { Resp(cmd.0 + 1) })
    });

    // Verify baseline works
    tokio::task::yield_now().await;
    let resp = relay.call(Cmd(5)).await.expect("first call");
    assert_eq!(resp, Resp(6));

    // Drop the relay — this closes the server side of the WS
    drop(relay);

    // Give the agent a moment to detect the disconnect
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Accept the reconnected agent with a fresh relay
    let new_relay = harness.accept_relay().await;

    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    tokio::task::yield_now().await;

    let resp = new_relay.call(Cmd(10)).await.expect("call after reconnect");
    assert_eq!(resp, Resp(11));
}
