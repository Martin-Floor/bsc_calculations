"""Generated MN5 job scripts stop at the first failing command (fail_fast=True, default)."""
import os
import subprocess

from bsc_calculations import mn5

FAIL = "false\ntouch after_failure\n"
OK = "true\ntouch done\n"
PIPE = "false | cat\ntouch after_pipe\n"


def _run(script, task=None):
    env = dict(os.environ)
    if task is not None:
        env["SLURM_ARRAY_TASK_ID"] = str(task)
    return subprocess.run(["bash", script], env=env, stdin=subprocess.DEVNULL).returncode


def test_singlejob_stops_on_failure(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mn5.singleJob(FAIL, script_name="f.sh", job_name="t", partition="gp_debug", time=(0, 5))
    assert _run("f.sh") != 0 and not os.path.exists("after_failure")


def test_singlejob_pipefail(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mn5.singleJob(PIPE, script_name="p.sh", job_name="t", partition="gp_debug", time=(0, 5))
    assert _run("p.sh") != 0 and not os.path.exists("after_pipe")


def test_singlejob_success_exits_zero(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mn5.singleJob(OK, script_name="o.sh", job_name="t", partition="gp_debug", time=(0, 5))
    assert _run("o.sh") == 0 and os.path.exists("done")


def test_singlejob_opt_out_keeps_old_behaviour(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mn5.singleJob(FAIL, script_name="n.sh", job_name="t", partition="gp_debug", time=(0, 5),
                  fail_fast=False)
    assert _run("n.sh") == 0 and os.path.exists("after_failure")
    assert "set -e" not in open("n.sh").read()


def test_jobarrays_stop_only_the_failing_task(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mn5.jobArrays([FAIL, OK], script_name="a.sh", job_name="t", partition="gp_debug",
                  time=(0, 5), cpus_per_task=1)
    assert _run("a.sh", 1) != 0 and not os.path.exists("after_failure")
    assert _run("a.sh", 2) == 0 and os.path.exists("done")


def test_errexit_set_after_environment_setup(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mn5.singleJob(OK, script_name="e.sh", job_name="t", partition="gp_debug", time=(0, 5),
                  modules=["anaconda"], conda_env="/x/env", conda_eval_bash=True)
    lines = open("e.sh").read().splitlines()
    on, off = lines.index("set -eo pipefail"), lines.index("set +eo pipefail")
    assert max(i for i, l in enumerate(lines) if l.startswith(("module load", "source activate", "eval "))) < on
    assert off < lines.index("conda deactivate ")


# --- review RV-FAILFAST-T1 follow-ups -------------------------------------------------------

def _stub_bin(tmp_path, name, body):
    d = tmp_path / "stubbin"
    d.mkdir(exist_ok=True)
    f = d / name
    f.write_text("#!/bin/bash\n" + body + "\n")
    f.chmod(0o755)
    return str(d)


def _run_with_path(script, bindir, task=None):
    env = dict(os.environ)
    env["PATH"] = bindir + os.pathsep + env["PATH"]
    if task is not None:
        env["SLURM_ARRAY_TASK_ID"] = str(task)
    # timeout: an orphaned background process (e.g. a watcher left running) holds the
    # output pipe open; fail rather than hang.
    return subprocess.run(["bash", script], env=env, capture_output=True, stdin=subprocess.DEVNULL, timeout=30).returncode


def test_mps_failure_of_one_packed_process_fails_task(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    b = _stub_bin(tmp_path, "nvidia-cuda-mps-control", 'cat >/dev/null; echo called >> "$PWD/mps_calls"')
    mn5.jobArrays(["sleep 0.2; exit 4", "touch second_ran"], script_name="m.sh", job_name="t",
                  partition="gp_debug", time=(0, 5), cpus_per_task=2, mps=2)
    assert _run_with_path("m.sh", b, 1) == 4
    assert os.path.exists("second_ran")                      # every packed process still ran
    assert open("mps_calls").read().count("called") == 2      # daemon started and stopped


def test_mps_all_success_and_failing_quit_does_not_fail(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    b = _stub_bin(tmp_path, "nvidia-cuda-mps-control", "cat >/dev/null; [ \"$1\" = -d ] || exit 1")
    mn5.jobArrays(["touch a", "touch b"], script_name="s.sh", job_name="t",
                  partition="gp_debug", time=(0, 5), cpus_per_task=2, mps=2)
    assert _run_with_path("s.sh", b, 1) == 0 and os.path.exists("a") and os.path.exists("b")


def test_openmm_command_failed_cd_fails_job(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    cmd = mn5.openmmSimulationCommand("x.prmtop", "x.rst7", 1, work_dir="does_not_exist")
    mn5.singleJob(cmd + "\ntouch after\n", script_name="c.sh", job_name="t", partition="gp_debug",
                  time=(0, 5))
    assert _run("c.sh") != 0 and not os.path.exists("after")


def test_chemshell_helper_returns_status(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    b = _stub_bin(tmp_path, "chemsh", "exit 3")
    job = "chemshell_run d.py || echo \"rc=$?\" > rc.txt\nchemshell_run d.py\ntouch after\n"
    mn5.jobArrays([job], script_name="h.sh", job_name="t", partition="gp_debug", time=(0, 5),
                  cpus_per_task=1, program="chemshell")
    assert _run_with_path("h.sh", b, 1) == 3
    assert open("rc.txt").read().strip() == "rc=3"           # helper returned normally
    assert not os.path.exists("after")


def test_jobarrays_opt_out_keeps_old_behaviour(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mn5.jobArrays([FAIL], script_name="o.sh", job_name="t", partition="gp_debug", time=(0, 5),
                  cpus_per_task=1, fail_fast=False)
    assert "set -e" not in open("o.sh").read()
    assert _run("o.sh", 1) == 0 and os.path.exists("after_failure")


def test_errexit_after_all_environment_lines(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for name, fn in [("s", mn5.singleJob), ("a", mn5.jobArrays)]:
        kw = dict(script_name=f"{name}.sh", job_name="t", partition="gp_debug", time=(0, 5),
                  modules=["anaconda"], conda_env="/x/env", conda_eval_bash=True,
                  exports=["A=1"], pythonpath=["/pp"], pathMN=["/bin2"])
        if fn is mn5.jobArrays:
            fn([OK], cpus_per_task=1, sources=["/x/src.sh"], **kw)
        else:
            fn(OK, **kw)
        lines = open(f"{name}.sh").read().splitlines()
        on, off = lines.index("set -eo pipefail"), lines.index("set +eo pipefail")
        setup = [i for i, l in enumerate(lines) if l.startswith(
            ("module load", "source ", "eval ", "export A=", "export PYTHONPATH", "export PATH"))]
        assert setup and max(setup) < on, (name, lines)
        assert off < lines.index("conda deactivate ")


def test_mps_multi_part_job_is_backgrounded_whole(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    b = _stub_bin(tmp_path, "nvidia-cuda-mps-control", 'cat >/dev/null; echo called >> "$PWD/mps_calls"')
    mn5.jobArrays(["false; touch skipped", "touch b\ntouch c"], script_name="w.sh", job_name="t",
                  partition="gp_debug", time=(0, 5), cpus_per_task=2, mps=2)
    assert _run_with_path("w.sh", b, 1) == 1
    assert not os.path.exists("skipped")                     # errexit inside the group
    assert os.path.exists("b") and os.path.exists("c")
    assert open("mps_calls").read().count("called") == 2      # wait loop and quit still ran


def test_mps_opt_out_backgrounds_each_job_without_status(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    b = _stub_bin(tmp_path, "nvidia-cuda-mps-control", "cat >/dev/null")
    mn5.jobArrays(["exit 4", "touch b"], script_name="x.sh", job_name="t", partition="gp_debug",
                  time=(0, 5), cpus_per_task=2, mps=2, fail_fast=False)
    text = open("x.sh").read()
    assert "mps_pids" not in text and "{\nexit 4\n} &\n" in text
    assert _run_with_path("x.sh", b, 1) == 0


def test_openmm_work_dir_persists_on_success(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    os.mkdir("wd")
    b = _stub_bin(tmp_path, "python", 'touch ran_in_"$(basename "$PWD")"')   # succeeding stub
    cmd = mn5.openmmSimulationCommand("x.prmtop", "x.rst7", 1, work_dir="wd")
    mn5.singleJob(cmd + "\ntouch here\n", script_name="p.sh", job_name="t", partition="gp_debug",
                  time=(0, 5))                                           # fail_fast on
    assert _run_with_path("p.sh", b) == 0
    assert os.path.exists("wd/ran_in_wd") and os.path.exists("wd/here")


def test_mps_opt_out_openmm_work_dir_stays_in_its_job(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    os.mkdir("wd")
    b = _stub_bin(tmp_path, "nvidia-cuda-mps-control", 'cat >/dev/null; echo called >> "$OLDPWD_MARK"')
    _stub_bin(tmp_path, "python", "exit 0")
    monkeypatch.setenv("OLDPWD_MARK", str(tmp_path / "mps_calls"))
    om = mn5.openmmSimulationCommand("x.prmtop", "x.rst7", 1, work_dir="wd")
    mn5.jobArrays([om, "touch top_level"], script_name="y.sh", job_name="t", partition="gp_debug",
                  time=(0, 5), cpus_per_task=2, mps=2, fail_fast=False)
    assert _run_with_path("y.sh", b, 1) == 0
    assert os.path.exists("top_level") and not os.path.exists("wd/top_level")   # no cwd leak
    assert open("mps_calls").read().count("called") == 2                         # daemon start and quit both ran (no early exit)


def test_chemshell_watcher_survives_failed_copy(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    # chemsh: create an unreadable _dl_poly.inp so the watcher's cp fails, then wait for the
    # watcher to copy a readable one; exits 0 only if the watcher is still alive.
    b = _stub_bin(tmp_path, "chemsh", "\n".join([
        "echo x > _dl_poly.inp; chmod 000 _dl_poly.inp; sleep 2.5",
        "chmod 644 _dl_poly.inp",
        "for i in 1 2 3 4 5 6; do [ -f CONTROL ] && exit 0; sleep 0.5; done; exit 7"]))
    mn5.jobArrays(["chemshell_run d.py\ntouch after\n"], script_name="w2.sh", job_name="t",
                  partition="gp_debug", time=(0, 5), cpus_per_task=1, program="chemshell")
    _run_with_path("w2.sh", b, 1)        # final rc is `conda deactivate`'s (no conda locally)
    assert os.path.exists("CONTROL")      # watcher still alive after its failed cp
    assert os.path.exists("after")        # chemsh returned 0, so the job continued
