"""Readers: one module per format. Importing a module registers its reader, so each format is one import line."""

from dare.readers import arrow as arrow
from dare.readers import delimited as delimited
from dare.readers import hdf5 as hdf5
from dare.readers import jsonl as jsonl
from dare.readers import npy as npy
from dare.readers import parquet as parquet
from dare.readers import root as root
from dare.readers.base import Reader as Reader
from dare.readers.registry import REGISTRY as REGISTRY
from dare.readers.registry import build_reader as build_reader
from dare.readers.registry import register_reader as register_reader
