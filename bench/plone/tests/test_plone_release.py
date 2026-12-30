"""The harness finds the eggs of the release of Plone that `plone/` pins,
and runs no fixture whose site another release built.

    just bench plone test bench/plone/tests/test_plone_release.py
"""

import json

import pytest

from plonebench import corpus, environment, fixture, runner, stack


def egg(plone, name, *layout):
    path = plone.joinpath("eggs", *layout, name)
    startup = path / "Zope2" / "Startup"
    startup.mkdir(parents=True)
    (startup / "serve.py").write_text("")
    return path


@pytest.fixture
def plone(tmp_path, monkeypatch):
    """The eggs of Plone 6.2 beside those of an older build."""
    for module in (stack, stack.config):
        monkeypatch.setattr(module, "PLONE", tmp_path)
        monkeypatch.setattr(module, "WORK", tmp_path / "work", raising=False)
    egg(tmp_path, "Products.CMFPlone-6.1.5-py3.13.egg", "cp313")
    egg(tmp_path, "Zope-5.14.2-py3.13.egg", "cp313")
    new = "py3.13-linux-x86_64.egg"
    egg(tmp_path, f"Products.CMFPlone-6.2.4-{new}", "v5", "cp313")
    egg(tmp_path, f"Zope-6.4-{new}", "v5", "cp313")
    return tmp_path


def built(plone, **record):
    target = fixture.fixture_dir("small")
    target.mkdir(parents=True)
    record = {"equivalent": True, **record}
    (target / "equivalence.json").write_text(json.dumps(record))
    return target


def test_the_eggs_of_the_newest_layout_win(plone):
    assert environment.eggs() == {"Products.CMFPlone": "6.2.4", "Zope": "6.4"}
    assert "Zope-6.4-" in str(stack.zope_serve_script())
    assert fixture.plone_release() == "6.2"


def test_a_fixture_of_the_release_of_the_eggs_runs(plone):
    assert fixture.release_refusal(built(plone, plone_release="6.2")) is None


@pytest.mark.parametrize("record", [{"converted_at": "0"}, {"plone_release": "6.1"}])
def test_a_fixture_of_another_release_is_refused(plone, record):
    built(plone, **record)
    options = runner.RunOptions("zeo", "edit", "small", steps=[(1, 1.0)])
    with pytest.raises(SystemExit, match="of Plone 6.1.*of Plone 6.2.*--force"):
        runner.run(options)
    with pytest.raises(SystemExit, match="of Plone 6.1.*of Plone 6.2.*--force"):
        fixture.prepare(corpus.PRESETS["small"], "small", stack.Settings())
