"""Guard for the container build commands in ``../compile.sh``.

The ``build`` group (PyInstaller) must be installed inside the cross-build
containers. The client currently asks for it by exclusion —
``poetry install --no-root --without dev`` — which keeps it (``--without`` only
drops the listed groups), so this module is a **regression guard**, not a fix.
It exists because the switch to an ``--only`` list is a silent trap under
Poetry 2.x (2.3.2, pinned in ``packaging/deb/Dockerfile.builder``): ``--only``
prunes every group not named in its list and ignores a co-present ``--with``, so
``poetry install --only main --with build`` exits 0 while installing no
PyInstaller. That exact form silently broke ``rpi``/``deb-all`` in
hsync-rendezvous, hsync-server and hsync-desktop; the equivalent guard lives there
too. A white-box guard on the script text is used because exercising the real
cross-build needs Docker, qemu and network access.

Consumers: hsync-client maintainers (regression guard).
"""

from __future__ import annotations

import importlib.util
import re
import warnings
from pathlib import Path

COMPILE_SH = Path(__file__).resolve().parents[1] / "compile.sh"

# The historical regression: Poetry 2.x ignores `--with` next to `--only`.
_BROKEN = "poetry install --only main --with build"
_FIXED = "poetry install --only main,build"


def _script() -> str:
    return COMPILE_SH.read_text(encoding="utf-8")


def _poetry_install_lines() -> list[str]:
    return [line.strip() for line in _script().splitlines() if "poetry install" in line]


def _build_group_requested(line: str) -> bool:
    """True when ``line`` installs the ``build`` group under Poetry 2.x rules."""
    only = re.search(r"--only\s+([^\s;]+)", line)
    if only:
        # Inside --only the group list is exhaustive: --with cannot re-add it.
        return "build" in only.group(1).split(",")
    return "--without build" not in line and "--without=build" not in line


def test_guard_rejects_the_pruned_build_group() -> None:
    """The guard must fail on the pre-fix form and pass on the fixed one."""
    assert not _build_group_requested(_BROKEN)
    assert _build_group_requested(_FIXED)
    # The `;`-terminated form used inside the container retry loop.
    assert not _build_group_requested("if poetry install --only main --with build; then :; fi")
    assert _build_group_requested("if poetry install --only main,build; then :; fi")


def test_every_container_build_installs_the_build_group() -> None:
    lines = _poetry_install_lines()
    assert lines, "no 'poetry install' invocation found in compile.sh"
    for line in lines:
        assert _build_group_requested(line), f"build group not installed: {line}"


def test_container_workdir_is_the_poetry_project_root() -> None:
    """The relative artifact paths need the project to sit at the repo root.

    hsync-rendezvous hit the opposite case: its Poetry project lives in ``python/``,
    so the container workdir was one level below the repository root and the
    relative ``build/deb-all/...`` distpath landed in ``python/build/``. If this
    project ever moves into a subdirectory, the container workdir must be
    remounted and the artifact paths made absolute.
    """
    assert "-w /repo/hsync-client" in _script()
    assert (COMPILE_SH.parent / "pyproject.toml").is_file()


def test_rpm_version_mapping_is_registered() -> None:
    """The RPM targets must carry the SemVer -> RPM Version: mapping.

    RPM >= 4.10 uses ``~`` for "sorts before everything", so the mapping is the
    same as the Debian one (first ``-`` becomes ``~``). ``_semver_to_rpm`` must
    therefore exist and delegate to ``_semver_to_debian`` rather than re-encode
    the rule.
    """
    script = _script()
    assert "_semver_to_rpm()" in script
    assert '_semver_to_debian "$1"' in script


def test_rpm_arch_mapping_is_64_bit_only() -> None:
    """RHEL/Rocky is 64-bit only, so only x86_64 and aarch64 are mapped."""
    script = _script()
    assert 'x86_64|amd64)   echo "x86_64"' in script
    assert 'aarch64|arm64)  echo "aarch64"' in script


def test_rpm_targets_are_registered_in_dispatch() -> None:
    """``rpm`` and ``rpm-all`` must be wired into the main() dispatch and help."""
    script = _script()
    assert "rpm)" in script
    assert "rpm-all)" in script
    assert "Supported targets:" in script
    assert "rpm-all" in script


def test_windows_installer_is_wired() -> None:
    """The Inno Setup installer must exist and be built by the release workflow."""
    repo = COMPILE_SH.parent
    assert (repo / "packaging" / "windows" / "hsync-client.iss").is_file()
    workflow = (repo / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")
    assert "hsync-client.iss" in workflow
    assert "innosetup" in workflow


def test_docs_latest_download_names_are_created_by_the_release() -> None:
    """Every fixed-name asset the docs download from releases/latest/download must
    be created as an alias by the release workflow, so the link cannot 404. Names
    with the VERSION/ARCH placeholders are pinned examples, not aliases."""
    repo = COMPILE_SH.parent
    workflow = (repo / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")
    names: set[str] = set()
    for md in (repo / "docs").rglob("*.md"):
        for name in re.findall(
            r"releases/latest/download/([A-Za-z0-9._-]+)", md.read_text(encoding="utf-8")
        ):
            if name.startswith(repo.name) and "VERSION" not in name and "ARCH" not in name:
                names.add(name)
    names -= {"install.sh", "SHA256SUMS"}
    assert names, "expected at least one fixed latest/download asset in the docs"
    # The fixed-name targets are the `dst` half of the `src|dst` alias specs.
    aliases = set(re.findall(r'\|([A-Za-z0-9._-]+)"', workflow))
    missing = sorted(n for n in names if n not in aliases)
    assert not missing, f"docs reference latest aliases the workflow does not create: {missing}"


def test_pyinstaller_lookup_is_windows_aware() -> None:
    """Windows venvs put console scripts under ``Scripts/`` (with a ``.exe``
    suffix), not ``bin/``. A hardcoded ``bin/`` path made the native Windows
    release build abort with "PyInstaller not found" although Poetry had
    installed it: ``release.yml`` runs ``poetry install`` then ``./compile.sh``
    without activating the venv, so the PATH fallback misses too.
    """
    script = _script()
    assert 'if [[ "${OS_NAME}" == "windows" ]]; then' in script
    assert 'PYINSTALLER="${VENV_DIR}/Scripts/pyinstaller.exe"' in script
    assert 'PYINSTALLER="${VENV_DIR}/bin/pyinstaller"' in script


def _required_bundle_modules() -> list[str]:
    """The modules ``compile.sh`` requires a frozen bundle to carry."""
    match = re.search(
        r"^readonly BUNDLE_REQUIRED_MODULES=\(\n(.*?)^\)",
        _script(),
        re.MULTILINE | re.DOTALL,
    )
    assert match is not None, "BUNDLE_REQUIRED_MODULES is missing from compile.sh"
    return re.findall(r'"([^"]+)"', match.group(1))


def test_the_frozen_bundle_check_is_wired_into_every_build() -> None:
    """A lazily- or platform-imported module must be verified in the artifact.

    ``--version`` never reaches the p2p path that imports it, so a bundle that
    lost such a module only fails once a user runs a real sync.
    """
    script = _script()

    assert "verify_frozen_bundle() {" in script
    # One host-native onefile build (also smoke-run) plus the two onedir builds
    # used by deb and rpm.
    assert script.count('verify_frozen_bundle "${bin_path}" run') == 1
    assert script.count('verify_frozen_bundle "${built_dir}/${APP_NAME}${BIN_EXT}"') == 2


def test_the_required_bundle_modules_exist_in_the_build_environment() -> None:
    """The declared list cannot rot: a renamed upstream module must fail here."""
    modules = _required_bundle_modules()

    # The motivating case: ifaddr selects its backend from ``os.name`` at import.
    assert "ifaddr._posix" in modules
    assert "ifaddr._win32" in modules
    with warnings.catch_warnings():
        # Resolving a submodule imports its parent, and ``websockets.legacy``
        # announces its own deprecation: expected here, not part of the assertion.
        warnings.simplefilter("ignore", DeprecationWarning)
        for module in modules:
            assert importlib.util.find_spec(module) is not None, module


def test_releases_build_against_the_sibling_repositories_at_the_same_tag() -> None:
    """A tag push must build against the matching siblings, never a moving ``main``."""
    workflows = COMPILE_SH.parent / ".github" / "workflows"
    for name in ("release.yml", "publish-pypi.yml"):
        workflow = (workflows / name).read_text(encoding="utf-8")
        assert (
            "SIBLING_REF: ${{ github.event_name == 'push' && github.ref_name || 'main' }}"
            in workflow
        ), name
        refs = re.findall(r"repository: albertsdk/hsync-common\n\s+ref: (.+)", workflow)
        assert refs, name
        assert set(refs) == {"${{ env.SIBLING_REF }}"}, name


def test_deb_all_summary_names_the_packages_it_built() -> None:
    """The .deb files carry the Debian version (``~`` before a prerelease): a
    summary built from the SemVer string lists nothing for ``1.2.0-beta.1``."""
    body = _script().split("\nbuild_deb_all() {\n", 1)[1].split("\n}\n", 1)[0]
    assert "${DEB_PKG_NAME}_${version}_" not in body
    assert "dpkg -i ${out_abs}/${DEB_PKG_NAME}_${deb_version}_<arch>.deb" in body


def test_rpm_all_hint_names_the_packages_it_built() -> None:
    """The .rpm files carry the RPM version (``~`` before a prerelease), so a
    ``dnf install`` hint built from the SemVer string names a missing file."""
    body = _script().split("\nbuild_rpm_all() {\n", 1)[1].split("\n}\n", 1)[0]
    assert "${RPM_PKG_NAME}-${version}-" not in body
    assert "dnf install ${out_abs}/${RPM_PKG_NAME}-${rpm_version}-1.el9." in body
