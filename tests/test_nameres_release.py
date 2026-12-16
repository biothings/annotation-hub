import ast
import asyncio
import gzip
import importlib.util
import inspect
import logging
import os
import sys
import types
from copy import deepcopy
from datetime import datetime
from functools import partial
from importlib.metadata import distribution
from pathlib import Path

import pytest
import requests


class Response:
    def __init__(
        self, text="Babel 2026jul22\nhttps://example.test/release-notes\n", status=200
    ):
        self.text = text
        self.status_code = status
        self.reason = "test response"
        self.closed = False

    def close(self):
        self.closed = True


class Client:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


@pytest.fixture
def modules(monkeypatch, tmp_path):
    config = types.SimpleNamespace(
        DATA_ARCHIVE_ROOT=str(tmp_path), logger=logging.getLogger("test_nameres")
    )
    biothings = types.ModuleType("biothings")
    biothings.config = config
    sdk = types.ModuleType("biothings.hub.dataload.dumper")
    sdk.DumperException = type("DumperException", (Exception,), {})

    class Base:
        @property
        def current_release(self):
            return self.src_doc.get("download", {}).get("release")

        @property
        def current_data_folder(self):
            return (
                self.src_doc.get("download", {}).get("data_folder")
                or self.new_data_folder
            )

    sdk.LastModifiedHTTPDumper = Base
    manager = types.ModuleType("biothings.utils.manager")
    manager.JobManager = type("JobManager", (), {})
    for name, module in {
        "biothings": biothings,
        "biothings.hub": types.ModuleType("biothings.hub"),
        "biothings.hub.dataload": types.ModuleType("biothings.hub.dataload"),
        "biothings.hub.dataload.dumper": sdk,
        "biothings.utils": types.ModuleType("biothings.utils"),
        "biothings.utils.manager": manager,
    }.items():
        monkeypatch.setitem(sys.modules, name, module)
    module_dir = Path(__file__).parents[1] / "plugins" / "nameres"
    package_name = f"_test_nameres_{id(tmp_path)}"
    package = types.ModuleType(package_name)
    package.__path__ = [str(module_dir)]
    monkeypatch.setitem(sys.modules, package_name, package)
    loaded = {}
    for name in ("static", "release", "dumper"):
        spec = importlib.util.spec_from_file_location(
            f"{package_name}.{name}", module_dir / f"{name}.py"
        )
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, spec.name, module)
        spec.loader.exec_module(module)
        loaded[name] = module
    sleeps = []
    monkeypatch.setattr(loaded["dumper"].time, "sleep", sleeps.append)
    return types.SimpleNamespace(**loaded, base=Base, sleeps=sleeps)


def make_dumper(modules, tmp_path, release="2025sep1", status="success"):
    dumper = object.__new__(modules.dumper.NameResDumper)
    dumper.release = None
    dumper.src_name = "nameres"
    dumper.src_doc = {
        "_id": "nameres",
        "download": {"release": release, "status": status},
    }
    dumper.new_data_folder = str(tmp_path / "latest")
    dumper.logger = logging.getLogger("test_nameres.instance")
    dumper.to_dump = []
    dumper.to_dump_large = []
    dumper.client = Client(Response())
    return dumper


def write_text_files(modules, folder):
    folder.mkdir(parents=True, exist_ok=True)
    for filename in modules.static.NAMERES_UPLOAD_CHUNKS:
        (folder / filename).write_bytes(
            b"" if filename == "Publication.txt" else b"{}\n"
        )


def record_completed(dumper):
    dumper.src_doc["completed_download"] = {
        "release": dumper.current_release,
        "data_folder": dumper.current_data_folder,
        "files": dumper._local_inventory(Path(dumper.current_data_folder)),
        "complete": True,
    }


def test_marker_selects_one_dated_release_for_every_download(modules, tmp_path):
    dumper = make_dumper(modules, tmp_path)
    response = dumper.client.responses[0]
    dumper.create_todump_list()

    urls = [item["remote"] for item in dumper.to_dump]
    urls += [item["remoteurl"] for item in dumper.to_dump_large]
    assert len(urls) == len(set(urls)) == 17
    assert all(
        url.startswith("https://stars.renci.org/var/babel_outputs/2026jul22/synonyms/")
        for url in urls
    )
    assert dumper.release == "2026jul22"
    assert dumper.client.calls == [(modules.static.VERSION_URL, {"timeout": 30})]
    assert response.closed


def test_current_successful_release_skips_both_download_queues(modules, tmp_path):
    dumper = make_dumper(modules, tmp_path, release="2026jul22")
    write_text_files(modules, Path(dumper.current_data_folder))
    record_completed(dumper)
    dumper.to_dump = [{"remote": "stale queue"}]
    dumper.to_dump_large = [{"remoteurl": "stale queue"}]

    dumper.create_todump_list()

    assert not dumper.to_dump
    assert not dumper.to_dump_large


@pytest.mark.parametrize("status", ["canceled", "failed", "downloading", None])
def test_incomplete_attempt_is_downloaded_even_with_old_text_files(
    modules, tmp_path, status
):
    dumper = make_dumper(modules, tmp_path, release="2026jul22", status=status)
    write_text_files(modules, Path(dumper.current_data_folder))

    dumper.create_todump_list()

    assert len(dumper.to_dump) + len(dumper.to_dump_large) == 17


@pytest.mark.parametrize("damage", ["missing", "empty", "changed_size"])
def test_success_with_missing_or_empty_file_is_repaired(modules, tmp_path, damage):
    dumper = make_dumper(modules, tmp_path, release="2026jul22")
    folder = Path(dumper.current_data_folder)
    write_text_files(modules, folder)
    record_completed(dumper)
    target = folder / "GeneProteinConflated.txt"
    if damage == "missing":
        target.unlink()
    elif damage == "empty":
        target.write_bytes(b"")
    else:
        target.write_bytes(b"{}\n{}\n")

    dumper.create_todump_list()

    assert len(dumper.to_dump) + len(dumper.to_dump_large) == 17


def test_force_redownloads_current_successful_release(modules, tmp_path):
    dumper = make_dumper(modules, tmp_path, release="2026jul22")
    write_text_files(modules, Path(dumper.current_data_folder))
    record_completed(dumper)

    dumper.create_todump_list(force=True)

    assert len(dumper.to_dump) + len(dumper.to_dump_large) == 17


@pytest.mark.parametrize(
    "marker", ["", "2026jul22", "Babel 2026feb30", "Babel ../../other", "Babel latest"]
)
def test_bad_marker_fails_without_queuing_downloads(modules, tmp_path, marker):
    dumper = make_dumper(modules, tmp_path)
    response = Response(marker)
    dumper.client = Client(response)
    dumper.to_dump = [{"remote": "stale queue"}]
    dumper.to_dump_large = [{"remoteurl": "stale queue"}]

    with pytest.raises(modules.dumper.DumperException, match="release marker"):
        dumper.create_todump_list()

    assert not dumper.to_dump
    assert not dumper.to_dump_large
    assert response.closed
    assert modules.sleeps == []


@pytest.mark.parametrize(
    "failure",
    [
        requests.Timeout("timeout"),
        requests.ConnectionError("reset"),
        Response(status=429),
        Response(status=503),
    ],
)
def test_transient_marker_failures_are_retried(modules, tmp_path, failure):
    dumper = make_dumper(modules, tmp_path)
    dumper.client = Client(failure, Response())

    assert dumper.get_release() == "2026jul22"
    assert len(dumper.client.calls) == 2
    assert modules.sleeps == [2]
    if isinstance(failure, Response):
        assert failure.closed


def test_marker_retry_limit_and_terminal_errors(modules, tmp_path):
    dumper = make_dumper(modules, tmp_path)
    dumper.client = Client(*[requests.Timeout("timeout") for _ in range(4)])
    with pytest.raises(modules.dumper.DumperException, match="after 4 attempts"):
        dumper.get_release()
    assert modules.sleeps == [2, 4, 8]

    for failure in (Response(status=404), requests.exceptions.SSLError("certificate")):
        dumper.client = Client(failure)
        with pytest.raises(modules.dumper.DumperException, match="release marker"):
            dumper.get_release()
        assert len(dumper.client.calls) == 1


def test_post_only_keeps_recorded_release_and_propagates_bad_gzip(modules, tmp_path):
    dumper = make_dumper(modules, tmp_path)
    folder = Path(dumper.new_data_folder)
    write_text_files(modules, folder)
    bad_archive = folder / "GeneProteinConflated.txt.gz"
    bad_archive.write_bytes(b"broken gzip")

    with pytest.raises(gzip.BadGzipFile):
        dumper.post_dump()

    assert dumper.release == "2025sep1"
    assert not dumper.client.calls
    assert bad_archive.exists()


@pytest.fixture
def sdk_flow(modules, monkeypatch):
    """Run the pinned BioThings lifecycle and status writes with an in-memory DB."""
    sdk = distribution("biothings")
    assert sdk.version == "1.0.2"
    path = sdk.locate_file("biothings/hub/dataload/dumper.py")
    tree = ast.parse(path.read_text())
    base = next(
        node
        for node in tree.body
        if isinstance(node, ast.ClassDef) and node.name == "BaseDumper"
    )
    methods = [
        node
        for node in base.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name in {"dump", "register_status"}
    ]
    pending = []
    namespace = dict(
        inspect=inspect,
        partial=partial,
        os=os,
        datetime=datetime,
        deepcopy=deepcopy,
        timesofar=lambda _: 0,
        set_pending_to_upload=pending.append,
    )
    exec(
        compile(ast.Module(body=methods, type_ignores=[]), str(path), "exec"), namespace
    )
    for name in ("dump", "register_status"):
        monkeypatch.setattr(modules.base, name, namespace[name], raising=False)
    for name, method in {
        "get_pinfo": lambda self: {},
        "unprepare": lambda self: {},
        "prepare": lambda self, state: None,
        "release_client": lambda self: None,
    }.items():
        monkeypatch.setattr(modules.base, name, method, raising=False)

    class JobManager:
        async def defer_to_process(self, pinfo, callback):
            return await self.defer_to_thread(pinfo, callback)

        async def defer_to_thread(self, pinfo, callback):
            future = asyncio.get_running_loop().create_future()
            try:
                future.set_result(callback())
            except Exception as exc:
                future.set_exception(exc)
            return future

    return JobManager(), pending


def prepare_sdk_dumper(modules, tmp_path):
    dumper = make_dumper(modules, tmp_path)
    dumper.steps = ["dump", "post"]
    dumper.logfile = "test.log"
    dumper.t0 = 0
    saved = []
    dumper.src_dump = types.SimpleNamespace(
        save=lambda doc: saved.append(deepcopy(doc))
    )
    dumper.saved = saved
    return dumper


def test_sdk_download_then_same_version_noop_and_force(modules, tmp_path, sdk_flow):
    manager, pending = sdk_flow
    dumper = prepare_sdk_dumper(modules, tmp_path)
    transfers = []

    def download(remoteurl, localfile, **kwargs):
        assert dumper.saved[-1]["completed_download"]["complete"] is False
        transfers.append(remoteurl)
        target = Path(localfile)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(
            gzip.compress(b"" if target.name == "Publication.txt.gz" else b"{}\n")
        )

    dumper.download = download
    dumper.large_download = download
    asyncio.run(dumper.dump(job_manager=manager))
    assert len(transfers) == 17
    assert dumper.current_release == "2026jul22"
    assert dumper.src_doc["download"]["status"] == "success"
    assert len(dumper.client.calls) == 1  # Post processing never re-reads latest.
    assert pending == ["nameres"]
    assert not list(Path(dumper.new_data_folder).glob("*.gz"))
    completed = dumper.saved[-1]["completed_download"]
    assert completed["complete"] is True
    assert completed["release"] == "2026jul22"
    assert len(completed["files"]) == 17
    assert {"name": "Publication.txt", "size": 0} in completed["files"]

    # A new dumper can compare using only the persisted Mongo document and .txt files.
    stored_doc = deepcopy(dumper.saved[-1])
    dumper = prepare_sdk_dumper(modules, tmp_path)
    dumper.src_doc = stored_doc
    dumper.download = download
    dumper.large_download = download
    dumper.client = Client(Response())
    assert asyncio.run(dumper.dump(job_manager=manager)) == "Nothing to dump"
    assert len(transfers) == 17
    assert pending == ["nameres"]

    dumper.client = Client(Response())
    asyncio.run(dumper.dump(job_manager=manager, force=True))
    assert len(transfers) == 34
    assert pending == ["nameres", "nameres"]


def test_sdk_check_only_does_not_transfer_or_upload(modules, tmp_path, sdk_flow):
    manager, pending = sdk_flow
    dumper = prepare_sdk_dumper(modules, tmp_path)

    assert asyncio.run(dumper.dump(job_manager=manager, check_only=True)) == "2026jul22"
    assert not Path(dumper.new_data_folder).exists()
    assert pending == []
    assert dumper.src_doc["download"]["release"] == "2025sep1"
    assert dumper.saved == []


def test_sdk_bad_gzip_marks_failed_and_never_queues_upload(modules, tmp_path, sdk_flow):
    manager, pending = sdk_flow
    dumper = prepare_sdk_dumper(modules, tmp_path)

    def download(remoteurl, localfile, **kwargs):
        target = Path(localfile)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(
            b"bad gzip"
            if target.name == "GeneProteinConflated.txt.gz"
            else gzip.compress(b"{}\n")
        )

    dumper.download = download
    dumper.large_download = download
    with pytest.raises(gzip.BadGzipFile):
        asyncio.run(dumper.dump(job_manager=manager))

    assert dumper.src_doc["download"]["status"] == "failed"
    assert pending == []
    assert dumper.saved[-1]["completed_download"]["complete"] is False


def test_sdk_post_only_keeps_recorded_release_without_discovery(
    modules, tmp_path, sdk_flow
):
    manager, pending = sdk_flow
    dumper = prepare_sdk_dumper(modules, tmp_path)
    folder = Path(dumper.current_data_folder)
    write_text_files(modules, folder)

    asyncio.run(dumper.dump(steps="post", job_manager=manager))

    assert not dumper.client.calls
    assert dumper.release == "2025sep1"
    assert dumper.src_doc["download"]["status"] == "success"
    assert pending == ["nameres"]


def test_legacy_success_without_completed_record_is_downloaded_once(modules, tmp_path):
    dumper = make_dumper(modules, tmp_path, release="2026jul22")
    write_text_files(modules, Path(dumper.current_data_folder))

    dumper.create_todump_list()

    assert len(dumper.to_dump) + len(dumper.to_dump_large) == 17


def test_invalidation_of_completed_record_prevents_same_version_skip(modules, tmp_path):
    dumper = make_dumper(modules, tmp_path, release="2026jul22")
    write_text_files(modules, Path(dumper.current_data_folder))
    record_completed(dumper)
    dumper.src_doc["completed_download"]["complete"] = False

    dumper.create_todump_list()

    assert len(dumper.to_dump) + len(dumper.to_dump_large) == 17


def test_completed_record_is_tied_to_the_local_folder(modules, tmp_path):
    dumper = make_dumper(modules, tmp_path, release="2026jul22")
    write_text_files(modules, Path(dumper.current_data_folder))
    record_completed(dumper)
    dumper.src_doc["completed_download"]["data_folder"] = str(tmp_path / "other")

    dumper.create_todump_list()

    assert len(dumper.to_dump) + len(dumper.to_dump_large) == 17


@pytest.mark.parametrize("force", [False, True])
def test_old_upstream_marker_does_not_downgrade_completed_release(
    modules, tmp_path, force
):
    dumper = make_dumper(modules, tmp_path, release="2026jul22")
    write_text_files(modules, Path(dumper.current_data_folder))
    record_completed(dumper)
    dumper.client = Client(Response("Babel 2025sep1\n"))

    with pytest.raises(modules.dumper.DumperException, match="older release"):
        dumper.create_todump_list(force=force)

    assert not dumper.to_dump
    assert not dumper.to_dump_large


def test_sdk_lookup_failure_preserves_completed_copy_and_recovers_without_transfer(
    modules, tmp_path, sdk_flow
):
    manager, pending = sdk_flow
    dumper = prepare_sdk_dumper(modules, tmp_path)
    dumper.src_doc["download"]["release"] = "2026jul22"
    write_text_files(modules, Path(dumper.current_data_folder))
    record_completed(dumper)
    completed = deepcopy(dumper.src_doc["completed_download"])
    dumper.client = Client(Response(status=404))

    with pytest.raises(modules.dumper.DumperException, match="release marker"):
        asyncio.run(dumper.dump(job_manager=manager))

    assert dumper.src_doc["download"]["status"] == "failed"
    assert dumper.src_doc["completed_download"] == completed
    stored_doc = deepcopy(dumper.saved[-1])
    dumper = prepare_sdk_dumper(modules, tmp_path)
    dumper.src_doc = stored_doc

    assert asyncio.run(dumper.dump(job_manager=manager)) == "Nothing to dump"
    assert not dumper.to_dump
    assert not dumper.to_dump_large
    assert dumper.src_doc["download"]["status"] == "success"
    assert dumper.src_doc["completed_download"] == completed
    assert pending == []


def test_sdk_failed_transfer_invalidates_previous_completed_copy(
    modules, tmp_path, sdk_flow
):
    manager, pending = sdk_flow
    dumper = prepare_sdk_dumper(modules, tmp_path)
    dumper.src_doc["download"]["release"] = "2026jul22"
    write_text_files(modules, Path(dumper.current_data_folder))
    record_completed(dumper)

    def fail_transfer(*args, **kwargs):
        assert dumper.saved[-1]["completed_download"]["complete"] is False
        raise RuntimeError("interrupted transfer")

    dumper.download = fail_transfer
    with pytest.raises(RuntimeError, match="interrupted transfer"):
        asyncio.run(dumper.dump(job_manager=manager, force=True))

    assert dumper.src_doc["completed_download"]["complete"] is False
    assert pending == []
    stored_doc = deepcopy(dumper.saved[-1])
    dumper = prepare_sdk_dumper(modules, tmp_path)
    dumper.src_doc = stored_doc
    assert asyncio.run(dumper.dump(job_manager=manager, check_only=True)) == "2026jul22"
    assert len(dumper.to_dump) + len(dumper.to_dump_large) == 17
    assert dumper.saved == []


def test_sdk_missing_outputs_cannot_be_marked_complete(modules, tmp_path, sdk_flow):
    manager, pending = sdk_flow
    dumper = prepare_sdk_dumper(modules, tmp_path)

    with pytest.raises(
        modules.dumper.DumperException, match="Incomplete NameRes output"
    ):
        asyncio.run(dumper.dump(steps="post", job_manager=manager))

    assert dumper.src_doc["download"]["status"] == "failed"
    assert not dumper.src_doc.get("completed_download", {}).get("complete")
    assert pending == []


@pytest.mark.parametrize("release", ["2025sep1", "2026jul22"])
def test_uploader_metadata_keeps_the_downloaded_release_url(
    modules, monkeypatch, release
):
    """Keep the source URL compatible with NameResolutionAPI's status parser."""
    path = distribution("biothings").locate_file("biothings/hub/dataload/uploader.py")
    tree = ast.parse(path.read_text())
    base = next(
        node
        for node in tree.body
        if isinstance(node, ast.ClassDef) and node.name == "BaseSourceUploader"
    )
    method = next(
        node
        for node in base.body
        if isinstance(node, ast.FunctionDef) and node.name == "generate_doc_src_master"
    )
    import datetime as datetime_module

    namespace = dict(
        datetime=datetime_module,
        inspect=inspect,
        AssistedUploader=type("AssistedUploader", (), {}),
        get_source_code_info=lambda path: None,
    )
    exec(
        compile(ast.Module(body=[method], type_ignores=[]), str(path), "exec"),
        namespace,
    )
    dependency = types.ModuleType("biothings.hub.dataload.uploader")
    dependency.BaseSourceUploader = type(
        "BaseSourceUploader",
        (),
        {
            "generate_doc_src_master": namespace["generate_doc_src_master"],
        },
    )
    monkeypatch.setitem(sys.modules, dependency.__name__, dependency)
    package_name = modules.dumper.__package__
    worker = types.ModuleType(f"{package_name}.worker")
    worker.upload_process = lambda *args: 0
    monkeypatch.setitem(sys.modules, worker.__name__, worker)
    spec = importlib.util.spec_from_file_location(
        f"{package_name}.uploader",
        Path(modules.dumper.__file__).with_name("uploader.py"),
    )
    uploader_module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, uploader_module)
    spec.loader.exec_module(uploader_module)
    uploader = uploader_module.NameResUploader()
    uploader.regex_name = None
    uploader.src_doc = {"download": {"release": release}}

    doc = uploader.generate_doc_src_master()

    assert (
        doc["src_meta"]["url"]
        == f"https://stars.renci.org/var/babel_outputs/{release}/"
    )
    assert doc["src_meta"]["url"].split("/")[-2] == release
    assert "names" in doc["mapping"]
    assert uploader.__metadata__["src_meta"]["url"] == modules.static.VERSION_URL
