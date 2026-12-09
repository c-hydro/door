"""Tests for release metadata and optional dependency boundaries."""

import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _project_metadata():
    return tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]


def test_distribution_metadata_targets_the_replacement_release():
    project = _project_metadata()

    assert project["name"] == "cima-door"
    assert project["version"].startswith("3.0.0a")
    assert project["requires-python"] == ">=3.12"
    assert project["license"] == "EUPL-1.2"
    assert "cima-d3tools>=3.0,<4.0" in project["dependencies"]


def test_provider_dependencies_are_not_mandatory():
    project = _project_metadata()
    dependencies = "\n".join(project["dependencies"])

    for package in ("boto3", "cdsapi", "cfgrib", "ecmwf-opendata", "paramiko", "pyhdf"):
        assert package not in dependencies


def test_every_registry_extra_is_declared():
    from door.data_sources import registry

    declared_extras = set(_project_metadata()["optional-dependencies"])
    registry_extras = {spec.extra for spec in registry._SOURCE_SPECS.values()}

    assert registry_extras <= declared_extras


def test_readme_declared_by_metadata_exists():
    readme = _project_metadata()["readme"]

    assert (ROOT / readme).is_file()


def test_transport_exports_are_compatibility_aliases():
    import door.transport
    import door.utils

    assert door.transport.HTTPTransport is door.utils.HTTPTransport
    assert door.transport.CredentialResolver is door.utils.CredentialResolver


def test_release_workflow_uses_one_validated_artifact_path():
    workflow = (ROOT / ".github" / "workflows" / "publish.yml").read_text()

    assert 'tags:\n      - "v*"' in workflow
    assert "workflow_dispatch:" in workflow
    assert 'python tools/prepare_release.py "${GITHUB_REF_NAME}"' in workflow
    assert "needs: build" in workflow
    assert "needs: publish" in workflow
    assert "if-no-files-found: error" in workflow
    assert not (ROOT / ".github" / "workflows" / "release_changelog.yml").exists()
