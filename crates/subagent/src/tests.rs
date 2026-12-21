use std::time::Duration;

use crate::tools::clamp_wait_timeout;

#[test]
fn wait_agent_clamps_timeout_bounds_and_defaults() {
    assert_eq!(clamp_wait_timeout(None), Duration::from_secs(30));
    assert_eq!(clamp_wait_timeout(Some(1)), Duration::from_millis(10));
    assert_eq!(
        clamp_wait_timeout(Some(9_999_999)),
        Duration::from_secs(300)
    );
    assert_eq!(
        clamp_wait_timeout(Some(1_500)),
        Duration::from_millis(1_500)
    );
}
