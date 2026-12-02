"""Anti-repeat for Langfuse prompts (D14): what release-watch starts, and what a failed agent job withdraws."""

from scripts.llm import sync_agent_prompts as sync
from scripts.shared.release_watch import prompt_jobs

OLD, NEW = "old prompt", "new prompt"


def test_watch_starts_the_job_of_each_agent_whose_production_text_is_not_deployed():
    running = {"data-agent": OLD, "model-agent": OLD, "coordinator": OLD}
    assert prompt_jobs(dict(running), running) == set()
    assert prompt_jobs({**running, "model-agent": NEW}, running) == {"feature-api-agents"}
    assert prompt_jobs({**running, "coordinator": NEW, "data-agent": NEW}, running) == {
        "coordinator",
        "feature-api-agents",
    }
    assert prompt_jobs(running, {}) == {
        "coordinator",
        "feature-api-agents",
    }  # before the first sync


def test_revert_only_withdraws_a_prompt_this_run_deployed():
    agents = ["data-agent", "model-agent"]
    saved = {"data-agent": OLD, "model-agent": OLD}
    # This run deployed NEW for data-agent and Langfuse still serves it ⇒ withdraw; model-agent unchanged.
    assert sync.to_revert(
        saved,
        {"data-agent": NEW, "model-agent": OLD},
        {"data-agent": NEW, "model-agent": OLD},
        agents,
    ) == ["data-agent"]
    # Someone published a newer prompt since ⇒ leave it (release-watch starts a new run for it).
    assert sync.to_revert(saved, {"data-agent": NEW}, {"data-agent": "newer"}, agents) == []
    # Nothing synced yet (ConfigMap unchanged), or an agent this job does not own.
    assert sync.to_revert(saved, saved, {"data-agent": NEW}, agents) == []
    assert sync.to_revert(saved, {"coordinator": NEW}, {"coordinator": NEW}, agents) == []


def test_revert_without_saved_file_touches_nothing(tmp_path, monkeypatch, capsys):
    """The job failed before its sync stage: no Langfuse call at all."""
    monkeypatch.setattr(sync, "langfuse", None)  # would raise if called
    sync.revert(tmp_path / "missing.json", ["coordinator"])
    assert "nothing to revert" in capsys.readouterr().out
