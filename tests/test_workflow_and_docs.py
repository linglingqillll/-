from pathlib import Path
import yaml


WORKFLOW_PATH = Path(".github/workflows/news-radar.yml")
README_PATH = Path("README.md")


def test_github_workflow_meets_schedule_state_and_keepalive_contract():
    wf = yaml.safe_load(WORKFLOW_PATH.read_text(encoding="utf-8"))
    on_block = wf.get("on") or wf.get(True)  # PyYAML parses unquoted `on:` as True
    assert any(c.get("cron") == "*/10 * * * *" for c in on_block["schedule"])
    assert "dry_run" in on_block["workflow_dispatch"]["inputs"]
    assert wf["concurrency"]["cancel-in-progress"] is False
    assert wf["permissions"]["contents"] == "write"
    steps = wf["jobs"]["radar"]["steps"]
    save_steps = [
        s
        for s in steps
        if "state" in s.get("name", "").lower() and "always()" in str(s.get("if", ""))
    ]
    assert len(save_steps) >= 1
    full_text = WORKFLOW_PATH.read_text(encoding="utf-8")
    assert "git push --force origin state" in full_text
    assert "[skip ci]" in full_text
    assert "45" in full_text


def test_github_workflow_inputs_env_state_keepalive_and_exit_order():
    raw_text = WORKFLOW_PATH.read_text(encoding="utf-8")
    wf = yaml.safe_load(raw_text)
    on_block = wf.get("on") or wf.get(True)

    dry_run_input = on_block["workflow_dispatch"]["inputs"]["dry_run"]
    assert dry_run_input["type"] == "boolean"
    assert dry_run_input["default"] is False

    assert wf["concurrency"]["group"] == "market-news-radar"
    assert wf["concurrency"]["cancel-in-progress"] is False
    assert wf["jobs"]["radar"]["runs-on"] == "ubuntu-latest"

    steps = wf["jobs"]["radar"]["steps"]

    fetch_idx = next(
        i for i, s in enumerate(steps) if "git fetch origin state || true" in s.get("run", "")
    )
    run_idx = next(
        i
        for i, s in enumerate(steps)
        if "python -m market_news_radar run --state-file data/radar_state.json" in s.get("run", "")
    )
    save_idx = next(
        i
        for i, s in enumerate(steps)
        if "state" in s.get("name", "").lower()
        and "always()" in str(s.get("if", ""))
        and "inputs.dry_run != 'true'" in str(s.get("if", ""))
    )
    keepalive_idx = next(
        i
        for i, s in enumerate(steps)
        if "always()" in str(s.get("if", ""))
        and "inputs.dry_run != 'true'" in str(s.get("if", ""))
        and "!cancelled()" in str(s.get("if", ""))
        and ".github/keepalive.txt" in s.get("run", "")
    )
    assert "!cancelled()" in str(steps[save_idx].get("if", ""))
    final_idx = len(steps) - 1

    assert fetch_idx < run_idx < save_idx < keepalive_idx < final_idx

    # Run step captures RADAR_EXIT without aborting state persistence and wires secrets/vars
    run_step = steps[run_idx]
    run_script = run_step["run"]
    assert "RADAR_EXIT" in run_script
    assert "--dry-run" in run_script
    assert "GITHUB_ENV" in run_script
    run_env = run_step.get("env", {})
    for secret_name in (
        "LLM_API_KEY",
        "FEISHU_WEBHOOK_URL",
        "FEISHU_WEBHOOK_SECRET",
        "FINNHUB_API_KEY",
    ):
        assert f"secrets.{secret_name}" in str(run_env.get(secret_name, ""))

    # Save state step uses single-commit orphan state branch and skips push when unchanged
    save_script = steps[save_idx]["run"]
    assert "--orphan state" in save_script
    assert "radar_state.json" in save_script
    assert "git push --force origin state" in save_script
    assert "STATE_BEFORE_HASH" in save_script

    # Keepalive step enforces 45-day (3888000s) threshold and [skip ci] commit to main
    keepalive_script = steps[keepalive_idx]["run"]
    assert "3888000" in keepalive_script
    assert "git log -1 --format=%ct" in keepalive_script
    assert "[skip ci]" in keepalive_script
    assert ".github/keepalive.txt" in keepalive_script

    # Final step propagates $RADAR_EXIT after state persistence
    final_step = steps[final_idx]
    assert "always()" in str(final_step.get("if", ""))
    assert "RADAR_EXIT" in final_step.get("run", "")
    assert "exit" in final_step.get("run", "")


def test_readme_contains_deepseek_feishu_and_github_public_setup_steps():
    text = README_PATH.read_text(encoding="utf-8")
    for token in [
        "DeepSeek",
        "FEISHU_WEBHOOK_URL",
        "FEISHU_WEBHOOK_SECRET",
        "LLM_API_KEY",
        "签名校验",
        "Public",
        "--dry-run",
    ]:
        assert token in text


def test_readme_covers_commands_onboarding_and_customization():
    text = README_PATH.read_text(encoding="utf-8")
    required_tokens = [
        "check-sources",
        "test-feishu",
        "--init-state",
        "config/sources.yaml",
        "MIN_PUSH_GRADE",
        "MAX_AGE_MINUTES",
        "LLM_BASE_URL",
        "LLM_MODEL",
        "deepseek-flash",
        "FINNHUB_API_KEY",
        ".env.example",
        "Run workflow",
        "state",
        "45",
        "60",
    ]
    for token in required_tokens:
        assert token in text, f"Missing expected documentation token: {token}"
