"""Regression tests: PELE presets must not duplicate or mutate caller modules, and
mn5.singleJob must load caller modules without a program preset (as jobArrays does)."""
import re

from bsc_calculations import marenostrum, mn5, nord3, nord4

JOBS = [f"cd pele/{x}-G3P\npython -m pele_platform.main input.yaml\ncd ../..\n" for x in "abc"]


def _loads(path):
    return re.findall(r"^module load (\S+)", open(path).read(), re.M)


def test_mn5_pele_preset_reused_list_not_mutated_or_duplicated(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mods = ["foo/1.0"]
    mn5.setUpPELEForMarenostrum(JOBS, general_script="l.sh", scripts_folder="s",
                                modules=mods, time=(1, 0))
    assert mods == ["foo/1.0"]
    for i, x in enumerate("abc", 1):
        loads = _loads(f"s/{i}_{x}-G3P.sh")
        assert loads.count("foo/1.0") == 1
        assert loads == ["foo/1.0", "intel", "impi", "mkl", "cmake", "boost", "anaconda", "bsc", "transfer"]


def test_presets_accept_a_single_string_module(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for name, mod, part in [("mn5", mn5, "gp_bscls"), ("nord3", nord3, "bsc_ls"),
                            ("nord4", nord4, "bsc_ls"), ("mare", marenostrum, "bsc_ls")]:
        mod.singleJob(JOBS[0], script_name=f"{name}.sh", job_name="t", program="pele",
                      modules="foo/1.0", partition=part)
        loads = _loads(f"{name}.sh")
        assert loads[0] == "foo/1.0" and loads.count("foo/1.0") == 1, (name, loads)


def test_mn5_singlejob_loads_caller_modules_without_preset(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mn5.singleJob("echo hi\n", script_name="a.sh", job_name="t", partition="gp_debug",
                  time=(0, 5), modules=["anaconda"])
    mn5.singleJob("echo hi\n", script_name="b.sh", job_name="t", partition="gp_debug", time=(0, 5))
    assert _loads("a.sh") == ["anaconda"]
    assert _loads("b.sh") == []


def test_mn5_singlejob_string_module_without_preset(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mn5.singleJob("echo hi\n", script_name="c.sh", job_name="t", partition="gp_debug",
                  time=(0, 5), modules="anaconda")
    assert _loads("c.sh") == ["anaconda"]
