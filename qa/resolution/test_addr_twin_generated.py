"""DRIFT GUARD for the address twin (replaces the retired scratchpad addr_parity harness).

The address normalizer has two twins that MUST stay byte-identical: Python entity_resolve.norm_addr (via _ADDR_OPS)
and the SQL base() macro (the ADDR_MACROS literal in modal_resolution_lake.py). base() is a literal, not a live
import, because the Modal image does not bake entity_resolve.py -- so nothing STRUCTURALLY forces them equal. This
test is the enforcement: it asserts the committed ADDR_MACROS equals addr_base_macro() rendered from _ADDR_OPS,
byte-for-byte. Edit _ADDR_OPS and forget to regenerate the SQL, and this fails instead of the twins parting
silently. Run before any deploy. (Modal is stubbed so the module imports without the modal package.)
"""
import os, re, sys, importlib.util
from unittest.mock import MagicMock

_ROOT = os.path.join(os.path.dirname(__file__), "..", "..")

def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, os.path.join(_ROOT, rel))
    mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
    return mod

def test_base_macro_matches_generated():
    er = _load("entity_resolve", "ingest/entity_resolve.py")
    sys.modules.setdefault("modal", MagicMock())
    mrl = _load("modal_resolution_lake", "ingest/modal_resolution_lake.py")
    # extract the committed base() literal from the runtime MACROS
    m = re.search(r"CREATE OR REPLACE MACRO base\(x\) AS .*?;", mrl.MACROS, re.DOTALL)
    assert m, "no base() macro found in modal_resolution_lake.MACROS"
    committed = m.group(0)
    generated = er.addr_base_macro()
    assert committed == generated, (
        "ADDR TWIN DRIFT: the committed SQL base() no longer equals addr_base_macro() rendered from _ADDR_OPS.\n"
        "You edited _ADDR_OPS without regenerating ADDR_MACROS (or vice versa). Regenerate:\n"
        "  python -c \"import importlib.util as u; s=u.spec_from_file_location('er','ingest/entity_resolve.py');\n"
        "  er=u.module_from_spec(s); s.loader.exec_module(er); print(er.addr_base_macro())\"\n"
        f"committed:\n{committed}\n\ngenerated:\n{generated}")

if __name__ == "__main__":
    test_base_macro_matches_generated()
    print("PASS: SQL base() == addr_base_macro() rendered from _ADDR_OPS (twins cannot drift undetected)")
