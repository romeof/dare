"""Characterisation pins: the two task keys of the shipped workflow under every format overlay, over one constant
synthetic fingerprint, and the bytes the two stages store for it. A pinned value changes only when existing targets
would be named or filled differently, so such a change is deliberate and updates the literal with it. The keys of the
real example files are not pinned: they hash each input's absolute path and modification time, which differ per
checkout."""

import hashlib
from pathlib import Path

import pytest
from helpers import FORMATS, LoadExample

from dare import keys
from dare.constants import REPORT_FILE
from dare.stages import run_preprocessing, run_reading
from dare.storage import DATA_DIR

FINGERPRINT = (keys.InputStat("/synthetic/input", 1, 1),)
KEYS = {  # format: (reading key over FINGERPRINT, preprocessing key built on it)
    "arrow": ("4be2d09d5eb1fc7e", "dd198711d49ef56d"),
    "csv": ("2bf71591efbe179d", "a8810645df454e20"),
    "hdf5": ("c55d0784ce69602a", "b6a53b36da82f5c5"),
    "jsonl": ("c16ea9073ff17b41", "42bd357905404416"),
    "npy": ("68572217b22f1975", "3d419af004cbac65"),
    "parquet": ("bfbdb4be73f1bf10", "66ccb2f13f4a8311"),
    "root": ("a9113372f43081e6", "487b4d726b0f6e91"),
}
# Every format stores the same values, so one set of digests serves all of them. Taken from a Linux x86-64 build of the
# locked environment; the suite's runs on the other platforms are what shows the bytes equal there.
READING_PARTS = {"part-000000.parquet": "12e49e4ae71510c1618aa3cc1233b46452e9f3446cab26afbe7ba880b7605942"}
PREPROCESSING_PARTS = {"part-000000.parquet": "59cf8c6ca544f47cb206e22d690374355f382708a2c61dc320e54686bd4d7ec0"}
REPORT = "d5da681da6682fa4bc209192504b82034577d6ad6e4a45306f973ac7112a4e49"


def test_every_format_has_its_pins() -> None:
    assert sorted(KEYS) == sorted(FORMATS)


@pytest.mark.parametrize("fmt", FORMATS)
def test_keys_over_the_constant_fingerprint(fmt: str, load_example: LoadExample) -> None:
    workflow = load_example(fmt)
    reading = keys.reading_key(workflow.dataset, workflow.reading, FINGERPRINT)
    assert (reading, keys.preprocessing_key(reading, workflow.preprocessing)) == KEYS[fmt]


@pytest.mark.parametrize("fmt", FORMATS)
def test_stored_bytes(fmt: str, load_example: LoadExample, tmp_path: Path) -> None:
    workflow = load_example(fmt)
    reading_dir, preprocessing_dir = tmp_path / "reading", tmp_path / "preprocessing"
    fingerprint = keys.input_fingerprint(workflow.dataset, workflow.reading)
    run_reading(workflow.dataset, workflow.reading, reading_dir, fingerprint)
    run_preprocessing(reading_dir, workflow.dataset.columns, workflow.preprocessing, preprocessing_dir)
    assert part_digests(reading_dir) == READING_PARTS
    assert part_digests(preprocessing_dir) == PREPROCESSING_PARTS
    assert sha256(preprocessing_dir / REPORT_FILE) == REPORT


def part_digests(directory: Path) -> dict[str, str]:
    return {part.name: sha256(part) for part in sorted((directory / DATA_DIR).iterdir())}


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()
