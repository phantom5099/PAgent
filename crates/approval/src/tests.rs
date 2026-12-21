use std::path::Path;

use sandbox::{NetworkAccess, SandboxMode};

use crate::{ApprovalDecision, ExecutionGrant, Operation};

#[test]
fn process_consent_and_escalation_have_distinct_effective_boundaries() {
    let grant = ExecutionGrant::read_only(Path::new("workspace"));
    let process = |requested| Operation {
        mutates: true,
        network: true,
        process: true,
        requested,
    };
    for (requested, expected, network) in [
        (None, SandboxMode::ReadOnly, NetworkAccess::Disabled),
        (
            Some(SandboxMode::WorkspaceWrite),
            SandboxMode::WorkspaceWrite,
            NetworkAccess::Disabled,
        ),
        (
            Some(SandboxMode::FullAccess),
            SandboxMode::FullAccess,
            NetworkAccess::Enabled,
        ),
    ] {
        let ApprovalDecision::NeedsApproval(policy) = grant.evaluate(&process(requested)) else {
            panic!("restricted process bypassed approval");
        };
        assert_eq!(policy.mode(), expected);
        assert_eq!(policy.network(), network);
    }
    let full = ExecutionGrant::full_access(Path::new("workspace"));
    let ApprovalDecision::Allowed = full.evaluate(&process(Some(SandboxMode::WorkspaceWrite)))
    else {
        panic!("unrestricted process requested approval");
    };
    assert_eq!(full.policy().mode(), SandboxMode::FullAccess);
}

#[test]
fn network_and_external_changes_do_not_expand_file_access() {
    let grant = ExecutionGrant::read_only(Path::new("workspace"));
    for network in [true, false] {
        let operation = Operation {
            mutates: !network,
            network,
            process: false,
            requested: None,
        };
        let ApprovalDecision::NeedsApproval(policy) = grant.evaluate(&operation) else {
            panic!("restricted operation bypassed approval");
        };
        assert_eq!(policy.mode(), SandboxMode::ReadOnly);
        assert_eq!(policy.network() == NetworkAccess::Enabled, network);
    }
}
