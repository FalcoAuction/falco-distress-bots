"""The provenance writer: one row per observation, before and after the
database function and the unique rule exist. Invented ids and values only."""
import unittest

from src.bots import _provenance
from src.bots._provenance import record_field, record_fields

LEAD = "00000000-0000-4000-8000-000000000001"


class _Error(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code, self.message = code, message


class _Call:
    def __init__(self, run):
        self.run = run

    def execute(self):
        return self.run()


class _Table:
    def __init__(self, db):
        self.db = db

    def insert(self, payload):
        return _Call(lambda: self.db.plain_insert(payload))


class _Db:
    """Stands in for the database in one of its three states."""

    def __init__(self, function=False, rule=False, rpc_error=None, insert_error=None):
        self.function, self.rule = function, rule
        self.rpc_error, self.insert_error = rpc_error, insert_error
        self.rows, self.calls = [], []

    def table(self, name):
        assert name == "lead_field_provenance"
        return _Table(self)

    def rpc(self, name, params):
        return _Call(lambda: self.call_function(name, params))

    @staticmethod
    def _key(row):
        return tuple(repr(row.get(k)) for k in ("lead_id", "field_name", "value", "source", "confidence", "metadata"))

    def call_function(self, name, params):
        self.calls.append(("rpc", name))
        if self.rpc_error:
            raise self.rpc_error
        if not self.function:
            raise _Error("PGRST202", "Could not find the function public.record_lead_field in the schema cache")
        assert name == "record_lead_field" and all(k.startswith("p_") for k in params)
        row = {k[2:]: v for k, v in params.items()}
        if self._key(row) not in [self._key(r) for r in self.rows]:
            self.rows.append(row)

    def plain_insert(self, payload):
        self.calls.append(("insert", payload["field_name"]))
        if self.insert_error:
            raise self.insert_error
        if self.rule and self._key(payload) in [self._key(r) for r in self.rows]:
            raise _Error("23505", 'duplicate key value violates unique constraint "lead_field_provenance_observation_key"')
        self.rows.append(dict(payload))


class ProvenanceWriterTest(unittest.TestCase):
    def setUp(self):
        _provenance._RPC_MISSING = False
        self.addCleanup(setattr, _provenance, "_RPC_MISSING", False)

    def write(self, db, value="250000", **kw):
        return record_field(db, LEAD, "property_value", value, "sample_assessor", confidence=1.0,
                            metadata=kw.get("metadata", {"parcel": "T-001"}))

    def test_before_the_migration_it_inserts_as_it_always_did(self):
        db = _Db(function=False)
        self.assertTrue(self.write(db))
        self.assertTrue(self.write(db))
        self.assertEqual(len(db.rows), 2)  # today's behaviour, unchanged
        self.assertEqual(db.rows[0], {"lead_id": LEAD, "field_name": "property_value", "value": "250000",
                                      "source": "sample_assessor", "confidence": 1.0, "metadata": {"parcel": "T-001"}})
        # The missing function is asked for once, not on every write.
        self.assertEqual([c[0] for c in db.calls], ["rpc", "insert", "insert"])

    def test_with_the_function_a_repeat_adds_no_row(self):
        for rule in (False, True):
            db = _Db(function=True, rule=rule)
            self.assertTrue(self.write(db))
            self.assertTrue(self.write(db))
            self.assertTrue(self.write(db, value="251000"))
            self.assertTrue(self.write(db, metadata={"parcel": "T-002"}))
            self.assertEqual(len(db.rows), 3)
            self.assertEqual({c[0] for c in db.calls}, {"rpc"})

    def test_function_arguments(self):
        seen = {}
        db = _Db(function=True)
        db.call_function = lambda name, params: seen.update(name=name, params=params)
        record_field(db, LEAD, "phone_valid", True, "sample_lookup", confidence=7)
        self.assertEqual(seen, {"name": "record_lead_field", "params": {
            "p_lead_id": LEAD, "p_field_name": "phone_valid", "p_value": "true", "p_source": "sample_lookup", "p_confidence": 1.0}})

    def test_the_rule_without_the_function_is_not_an_error(self):
        db = _Db(function=False, rule=True)
        self.assertTrue(self.write(db))
        self.assertTrue(self.write(db))  # refused by the rule: already on file
        self.assertTrue(self.write(db, value="251000"))
        self.assertEqual(len(db.rows), 2)

    def test_a_real_failure_is_reported_once_and_never_raised(self):
        db = _Db(function=True, rpc_error=_Error("23503", "violates foreign key constraint"))
        self.assertFalse(self.write(db))
        self.assertEqual([c[0] for c in db.calls], ["rpc"])  # no second attempt by insert
        self.assertFalse(_provenance._RPC_MISSING)
        db = _Db(function=False, insert_error=_Error("42P01", 'relation "lead_field_provenance" does not exist'))
        self.assertFalse(self.write(db))

    def test_guards_and_many_fields(self):
        self.assertFalse(record_field(None, LEAD, "a", "b", "c"))
        self.assertFalse(record_field(_Db(), "", "a", "b", "c"))
        db = _Db(function=True)
        self.assertEqual(record_fields(db, LEAD, {"a": 1, "b": None, "c": "x"}, "sample"), 2)
        self.assertEqual(record_fields(db, LEAD, {"a": 1, "b": None, "c": "x"}, "sample"), 2)
        self.assertEqual(len(db.rows), 2)


if __name__ == "__main__":
    unittest.main()
