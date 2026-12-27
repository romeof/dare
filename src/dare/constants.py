"""Named constants shared by the package: file names, task, section and resource names, the flat partition's label,
rule-id parts, report, manifest and link keys, limits and log settings."""

MANIFEST_FILE = "manifest.json"
REPORT_FILE = "report.json"
INDEX_FILE = "index.json"
INDEX_PARTITIONS = "partitions"
INDEX_LABEL = "label"
INDEX_ROWS = "rows"
REPORT_PARTITIONS = "partitions"
MANIFEST_RESOURCES = "resources"
MANIFEST_UPSTREAM_KEYS = "upstream_keys"
MANIFEST_PROJECT = "project"
MANIFEST_BUILT = "built"  # says what one call did, so never written
MANIFEST_UPSTREAM_TASKS = "upstream_tasks"
MANIFEST_CONVERTED = "converted"
MANIFEST_ADDED = (  # left out while empty
    MANIFEST_RESOURCES,
    MANIFEST_UPSTREAM_KEYS,
    MANIFEST_PROJECT,
    MANIFEST_UPSTREAM_TASKS,
    MANIFEST_CONVERTED,
)
PROJECT_GIT = "git"
PROJECT_VERSIONS = "versions"
LINK_FINGERPRINT = "fingerprint"
LINK_UPSTREAMS = "upstreams"
RESOURCE_ACCESS = "access"
RESOURCE_INPUTS = "inputs"
RESOURCE_WIDENED = "widened"
RESOURCE_CONVERTED = "converted"

TASK_READING = "reading"
TASK_PREPROCESSING = "preprocessing"
TASK_NAMES_REFUSED = ("", ".", "..")  # a task names one directory under the outputs root
TASK_NAME_REFUSED_CHARACTERS = ("/", "\\", ":")

SECTION_DATASET = "dataset"
SECTION_READING = "reading"
SECTION_PREPROCESSING = "preprocessing"
SECTION_STREAM = "stream"
SECTION_INPUTS = "inputs"
LOGGING_FORMAT = "format"  # the field of a logging section that names its log format
RESOURCE_NAME_REFUSED_CHARACTERS = (".",)  # a resource name is one segment of a dotted path

FLAT_PARTITION = ""  # a flat source is one partition, which no name labels

RULE_MISSING = "missing"
RULE_RANGE = "range"
RULE_ORDERING = "ordering"
ORDERING_DUPLICATE = "duplicate"
ORDERING_OUT_OF_ORDER = "out_of_order"
RULE_ID_SEPARATOR = "."
RULE_COLUMNS_SEPARATOR = "+"  # joins the columns of a rule over several in its report ids
RULE_FAMILY_KEY = "family"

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
TASK_SUMMARY_FORMAT = "%s %s: %.3f s, %d -> %d rows, %s"  # one form for a workflow's and a graph's lines
