use std::process::Command;

use alloy_primitives::B256;
use mm_core::EventTimings;
use mm_defi_core::{ChainId, DefiEvent, DefiPayload, Wei};
use mm_defi_replay::{DefiArchiveHeader, DefiTickWriter};

fn mm_bin() -> &'static str {
    env!("CARGO_BIN_EXE_mm")
}

#[test]
fn defi_cli_list_replay_shadow_and_live_opt_in_gate_end_to_end() {
    // 1. `mm defi list` lists registered strategies including noop_smoke
    let list_out = Command::new(mm_bin())
        .args(["defi", "list"])
        .output()
        .expect("spawn mm defi list");
    assert!(list_out.status.success(), "stderr: {}", String::from_utf8_lossy(&list_out.stderr));
    let list_stdout = String::from_utf8_lossy(&list_out.stdout);
    assert!(list_stdout.contains("noop_smoke"));

    // 2. `mm defi replay` runs end-to-end on a real `.defitick.zst` fixture + strategy YAML
    let tmp = std::env::temp_dir().join(format!("mm_defi_cli_test_{}", std::process::id()));
    std::fs::create_dir_all(&tmp).unwrap();
    let fixture = tmp.join("smoke.defitick.zst");
    let cfg_path = tmp.join("smoke.yaml");
    std::fs::write(
        &cfg_path,
        "chain: HyperEvm\nemit_smoke_intent: true\nmax_valid_blocks_ahead: 1\n",
    )
    .unwrap();

    let header = DefiArchiveHeader::new(vec![999], "cli e2e test");
    let mut writer = DefiTickWriter::create(&fixture, &header, 3).unwrap();
    for bn in 100u64..106 {
        let mono = (bn - 99) * 1_000_000_000;
        writer
            .write_event(&DefiEvent {
                chain: ChainId::HyperEvm,
                block_number: bn,
                block_hash: B256::repeat_byte(bn as u8),
                block_timestamp_s: 1_700_000_000 + bn,
                base_fee_wei: Wei::from_gwei(2),
                timings: EventTimings::from_wire(mono, (1_700_000_000 + bn) as i64 * 1_000_000_000, 0),
                payload: DefiPayload::NewHead {
                    parent_hash: B256::repeat_byte((bn - 1) as u8),
                    gas_used: 500_000,
                    gas_limit: 2_000_000,
                },
            })
            .unwrap();
    }
    writer.finish().unwrap();

    let replay_out = Command::new(mm_bin())
        .args([
            "defi",
            "replay",
            "--strategy",
            "noop_smoke",
            "--config",
            cfg_path.to_str().unwrap(),
            "--input",
            fixture.to_str().unwrap(),
            "--delays",
            "0,1,2,5",
            "--gas-mult-bps",
            "20000",
        ])
        .output()
        .expect("spawn mm defi replay");
    assert!(
        replay_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&replay_out.stderr)
    );
    let replay_stdout = String::from_utf8_lossy(&replay_out.stdout);
    assert!(replay_stdout.contains("strategy=noop_smoke"));
    assert!(replay_stdout.contains("+0"));
    assert!(replay_stdout.contains("+5"));
    assert!(replay_stdout.contains("gate2_block_expired"));

    // 3. `mm defi shadow` dry-run succeeds with zero private keys
    let shadow_out = Command::new(mm_bin())
        .args(["defi", "shadow", "--strategy", "noop_smoke", "--seconds", "1"])
        .output()
        .expect("spawn mm defi shadow");
    assert!(
        shadow_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&shadow_out.stderr)
    );

    // 4. `mm defi run` without `--i-accept-live-risk` MUST exit non-zero loudly
    let run_out = Command::new(mm_bin())
        .args([
            "defi",
            "run",
            "--strategy",
            "noop_smoke",
            "--config",
            cfg_path.to_str().unwrap(),
        ])
        .output()
        .expect("spawn mm defi run");
    assert!(!run_out.status.success());
    let run_stderr = String::from_utf8_lossy(&run_out.stderr);
    assert!(
        run_stderr.contains("--i-accept-live-risk"),
        "expected opt-in refusal message in stderr, got: {run_stderr}"
    );

    let _ = std::fs::remove_dir_all(&tmp);
}
