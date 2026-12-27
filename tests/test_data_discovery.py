import logging
import os

import pytest
import yaml

from lightbeam.api import EdFiAPI
from lightbeam.lightbeam import Lightbeam


@pytest.mark.parametrize("suffix", ["", os.sep])
def test_endpoint_folder_with_or_without_trailing_separator(tmp_path, monkeypatch, suffix):
    data_dir = tmp_path / "data"
    schools = data_dir / "schools"
    schools.mkdir(parents=True)
    source = schools / "01.jsonl"
    source.write_text("{}\n", encoding="utf-8")
    (schools / "notes.txt").write_text("ignored", encoding="utf-8")

    config = tmp_path / "lightbeam.yaml"
    config.write_text(yaml.safe_dump({
        "data_dir": str(data_dir) + suffix,
        "edfi_api": {"base_url": "https://example.invalid/api"},
    }), encoding="utf-8")
    monkeypatch.setattr(EdFiAPI, "prepare", lambda self: None)
    client = Lightbeam(config_file=str(config), logger=logging.getLogger(__name__))

    assert client.get_data_files_for_endpoint("schools") == [str(source)]
