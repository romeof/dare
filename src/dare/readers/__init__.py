"""Readers: one module per format. The registry imports a built-in reader's module when a workflow first names it, so
importing this package loads no format library; a new built-in reader is registered by one `BUILTIN_MODULES` line in
`registry.py` naming its module, and a plugin registers itself by importing its module."""

from dare.readers.base import Reader as Reader
from dare.readers.registry import REGISTRY as REGISTRY
from dare.readers.registry import build_reader as build_reader
from dare.readers.registry import reader_names as reader_names
from dare.readers.registry import register_reader as register_reader
