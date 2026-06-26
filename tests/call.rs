mod proto_fixture;
use proto_fixture::{Cmd, Resp, TestProto};

use wstunnel::{TunnelError, testing::TestHarness};

#[tokio::test]
async fn call_happy_path() {
    let (harness, relay) = TestHarness::<TestProto>::new().await;

    harness.agent.on_call(|cmd: Cmd| {
        Box::pin(async move { Resp(cmd.0 + 1) })
    });

    // Let the handler registration propagate
    tokio::task::yield_now().await;

    let resp = relay.call(Cmd(10)).await.expect("call should succeed");
    assert_eq!(resp, Resp(11));
}

#[tokio::test]
async fn call_multiple_concurrent() {
    let (harness, relay) = TestHarness::<TestProto>::new().await;

    harness.agent.on_call(|cmd: Cmd| {
        Box::pin(async move {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            Resp(cmd.0)
        })
    });

    tokio::task::yield_now().await;

    let relay = std::sync::Arc::new(relay);
    let mut tasks = Vec::new();
    for i in 0u8..8 {
        let relay = relay.clone();
        tasks.push(tokio::spawn(async move {
            relay.call(Cmd(i)).await
        }));
    }

    for (i, task) in tasks.into_iter().enumerate() {
        let resp = task.await.expect("join").expect("call");
        assert_eq!(resp.0, i as u8);
    }
}

#[tokio::test]
async fn call_disconnected_when_no_handler() {
    let (harness, relay) = TestHarness::<TestProto>::new().await;
    // No handler registered — agent sends CLOSE(error)
    tokio::task::yield_now().await;

    let result = relay.call(Cmd(0)).await;
    assert!(
        matches!(result, Err(TunnelError::StreamReset | TunnelError::Disconnected)),
        "expected error, got {:?}",
        result
    );
    drop(harness);
}
