"""pytest wrapper: run the two-state serve-view control under BOTH flag states.
Each state runs in its own process because store reads PQ_CLASSIFIER_V2 at import."""
import json, os, pathlib, subprocess, sys
import pytest

HERE = pathlib.Path(__file__).resolve().parent
SCRIPT = HERE / "serve_view_two_state.py"


@pytest.mark.parametrize("flag", ["0", "1"])
def test_people_withheld_and_businesses_shown_in_the_served_view(flag):
    env = {**os.environ, "PQ_CLASSIFIER_V2": flag}
    proc = subprocess.run([sys.executable, str(SCRIPT)], env=env, capture_output=True, text=True, timeout=600)
    assert proc.returncode in (0, 1), proc.stderr[-800:]
    report = json.loads(proc.stdout.strip().splitlines()[-1])
    assert report["classifier"] == ("v2" if flag == "1" else "v1")
    assert report["leaks"] == [], f"served view shows a person under {report['classifier']}: {report['leaks']}"
    assert report["hidden_business"] == [], report["hidden_business"]
    assert report["title_entity_inconsistent"] == [], report["title_entity_inconsistent"]
    # the control: the narrowed clause (the reverted 08-25 form) MUST leak, or this test proves nothing
    assert len(report["control_narrowed_leaks"]) >= 10, report["control_narrowed_leaks"]
    assert report["ok"]
