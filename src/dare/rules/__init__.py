"""The cleaning rules: registered families, each applied batch by batch through boolean masks.

A rule set applies its rules in order: dare's preprocessing section family by family (missing, range, ordering), rules
in config order within a family; a project's rules in the order it lists them. Each rule sees only the rows that
survived every earlier rule: a row is attributed to the first rule that drops it, a fill acts (and counts) only on
surviving rows, and later rules see the filled value. A rule's verdict on a row depends on that row and the rows
before it only (the keyed ordering rule keeps one running time maximum per key across batches and partitions, the
keyless one per partition), so the output is the same for any batch size. Importing this package registers the three
built-in families.
"""

from dare.rules import bounds as bounds
from dare.rules import missing as missing
from dare.rules import ordering as ordering
from dare.rules.base import BatchCounts as BatchCounts
from dare.rules.base import Mask as Mask
from dare.rules.base import RuleFamily as RuleFamily
from dare.rules.base import RuleReport as RuleReport
from dare.rules.base import Tally as Tally
from dare.rules.base import rule_id as rule_id
from dare.rules.registry import REGISTRY as REGISTRY
from dare.rules.registry import RuleSet as RuleSet
from dare.rules.registry import build_rules as build_rules
from dare.rules.registry import family_names as family_names
from dare.rules.registry import register_rule_family as register_rule_family
