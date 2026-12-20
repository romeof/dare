"""Named constants shared by the package: file names, task and section names, the flat partition's label, rule-id
parts, limits and log settings."""

MANIFEST_FILE = "manifest.json"
REPORT_FILE = "report.json"
INDEX_FILE = "index.json"
INDEX_PARTITIONS = "partitions"
INDEX_LABEL = "label"
INDEX_ROWS = "rows"

TASK_READING = "reading"
TASK_PREPROCESSING = "preprocessing"
TASK_NAMES_REFUSED = ("", ".", "..")  # a task names one directory under the outputs root
TASK_NAME_REFUSED_CHARACTERS = ("/", "\\", ":")

SECTION_DATASET = "dataset"
SECTION_READING = "reading"
SECTION_PREPROCESSING = "preprocessing"
SECTION_STREAM = "stream"

FLAT_PARTITION = ""  # a source without partitions is one partition, which no name labels

RULE_MISSING = "missing"
RULE_RANGE = "range"
RULE_ORDERING = "ordering"
ORDERING_DUPLICATE = "duplicate"
ORDERING_OUT_OF_ORDER = "out_of_order"
RULE_ID_SEPARATOR = "."

KEY_HEX_CHARS = 16
BLOCK_BYTES = 1 << 16  # text parser block; larger blocks let the parsers' read-ahead hold far more memory (measured)
MAX_BLOCK_BYTES = (1 << 31) - 1  # block sizes are 32-bit signed integers in the text parsers
REPORT_FIRST_ROWS = 10
LOOKUP_BATCH_ROWS = 1  # the reader built to check a configuration reads no row

PRODUCER_JOIN_TIMEOUT_S = 30.0
PRODUCER_POLL_S = 0.1

TEMP_SUFFIX = ".tmp-"

GIT_NOT_A_REPOSITORY = 128  # git's fatal error: no repository, or one git refuses
GIT_NO_SUCH_REVISION = 1  # `rev-parse --verify --quiet HEAD` in a repository without a commit
GIT_TIMEOUT_S = 60

SET_SOURCE = "--set"
MERGED_SOURCE = "merged config"

LUIGI_LOGGERS = ("luigi", "luigi-interface")
LOG_TEXT_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"
