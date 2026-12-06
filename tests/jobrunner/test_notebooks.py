"""The shared notebook folder: tree, create, copy, seed."""

import json

import nbformat
import pytest

from jobrunner import notebooks as nbs

EXAMPLE = nbs.EXAMPLE_NOTEBOOK


def write_nb(path, title="x"):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(nbs.new_notebook_json(title)), encoding="utf-8")


def test_tree_lists_nested_and_skips_checkpoints(tmp_path):
    write_nb(tmp_path / "b.ipynb")
    write_nb(tmp_path / "A.ipynb")
    write_nb(tmp_path / "sub" / "deeper" / "c.ipynb")
    write_nb(tmp_path / ".ipynb_checkpoints" / "b-checkpoint.ipynb")
    write_nb(tmp_path / ".hidden" / "d.ipynb")
    (tmp_path / "notes.txt").write_text("x", encoding="utf-8")
    (tmp_path / "Empty").mkdir()
    root = nbs.tree(tmp_path)
    assert [f.name for f in root.folders] == ["Empty", "sub"]
    assert [(n.rel, n.name) for n in root.notebooks] == [("A.ipynb", "A.ipynb"), ("b.ipynb", "b.ipynb")]
    deeper = root.folders[1].folders[0]
    assert (deeper.rel, [n.rel for n in deeper.notebooks]) == ("sub/deeper", ["sub/deeper/c.ipynb"])
    assert root.notebooks[0].size > 0 and root.notebooks[0].modified_utc.endswith("+00:00")
    assert nbs.all_folders(tmp_path) == ["", "Empty", "sub", "sub/deeper"]


def test_tree_of_a_missing_folder_is_empty(tmp_path):
    root = nbs.tree(tmp_path / "nope")
    assert (root.folders, root.notebooks) == ([], [])


def test_create_notebook_is_valid_nbformat(tmp_path):
    (tmp_path / "My work").mkdir()
    rel = nbs.create_notebook(tmp_path, "My work", "Ölpreis analyse")
    assert rel == "My work/Ölpreis analyse.ipynb"
    nb = nbformat.read(tmp_path / "My work" / "Ölpreis analyse.ipynb", as_version=4)
    nbformat.validate(nb)
    assert nb.metadata.kernelspec.name == "python3"
    sources = "\n".join(c.source for c in nb.cells)
    assert "spark" in sources and "%%sql" in sources
    assert nbs.create_notebook(tmp_path, "", "second.ipynb") == "second.ipynb"  # ".ipynb" is optional
    with pytest.raises(ValueError, match="already exists"):
        nbs.create_notebook(tmp_path, "", "second")


@pytest.mark.parametrize("name", ["../x", "a/b", "", ".hidden", "a\\b", "x" * 82, "a:b"])
def test_create_notebook_rejects_bad_names(tmp_path, name):
    with pytest.raises(ValueError):
        nbs.create_notebook(tmp_path, "", name)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("folder", ["../", "missing", "/etc", ".ipynb_checkpoints"])
def test_create_notebook_rejects_bad_folders(tmp_path, folder):
    (tmp_path / ".ipynb_checkpoints").mkdir()
    with pytest.raises(ValueError):
        nbs.create_notebook(tmp_path, folder, "x")


def test_create_folder(tmp_path):
    assert nbs.create_folder(tmp_path, "", "Research (2026)") == "Research (2026)"
    assert nbs.create_folder(tmp_path, "Research (2026)", "inner") == "Research (2026)/inner"
    assert (tmp_path / "Research (2026)" / "inner").is_dir()
    with pytest.raises(ValueError, match="already exists"):
        nbs.create_folder(tmp_path, "", "Research (2026)")
    with pytest.raises(ValueError):
        nbs.create_folder(tmp_path, "", "../up")


def test_copy_into_adds_suffix(tmp_path):
    nb = nbs.new_notebook_json("copy")
    assert [nbs.copy_into(tmp_path, "Jobs (copies)", "a.ipynb", nb) for _ in range(3)] == \
        ["Jobs (copies)/a.ipynb", "Jobs (copies)/a-2.ipynb", "Jobs (copies)/a-3.ipynb"]
    nbformat.validate(nbformat.read(tmp_path / "Jobs (copies)" / "a-3.ipynb", as_version=4))
    with pytest.raises(ValueError):
        nbs.copy_into(tmp_path, "../out", "a.ipynb", nb)


def test_seed_only_into_empty_folder(tmp_path):
    assert nbs.seed(tmp_path, EXAMPLE) is True
    assert (tmp_path / EXAMPLE.name).is_file()
    assert nbs.seed(tmp_path, EXAMPLE) is False
    other = tmp_path / "other"
    other.mkdir()
    write_nb(other / "sub" / "mine.ipynb")
    assert nbs.seed(other, EXAMPLE) is False
    assert nbs.seed(tmp_path / "missing", EXAMPLE) is False and not (tmp_path / "missing").exists()


def test_example_notebook_covers_spark_sql_and_parameters():
    nb = nbformat.read(EXAMPLE, as_version=4)
    nbformat.validate(nb)
    sources = [c.source for c in nb.cells]
    assert any("%%sql" in s and "SHOW TABLES IN gold" in s for s in sources)
    assert any("spark" in s and "%%sql" not in s for s in sources if s)
    assert any("parameters" in c.metadata.get("tags", []) for c in nb.cells)
