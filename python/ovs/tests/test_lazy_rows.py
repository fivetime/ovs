import copy
import random
import re
import uuid

import ovs.db.data
import ovs.db.error
import ovs.db.idl
import pytest

# Every test here gives the same updates to an Idl that makes a Datum of each
# column as it arrives and to one with lazy_rows, and wants them to agree.

SCHEMA = {
    "name": "lazy", "version": "1.0.0",
    "tables": {
        "T": {"isRoot": True, "columns": {
            "name": {"type": "string"},
            "n": {"type": "integer"},
            "r": {"type": "real"},
            "b": {"type": "boolean"},
            "u": {"type": "uuid"},
            "small": {"type": {"key": {"type": "integer",
                                       "minInteger": 0, "maxInteger": 9}}},
            "kind": {"type": {"key": {"type": "string",
                                      "enum": ["set", ["a", "b", "c"]]}}},
            "opt_s": {"type": {"key": "string", "min": 0, "max": 1}},
            "opt_i": {"type": {"key": "integer", "min": 0, "max": 1}},
            "opt_b": {"type": {"key": "boolean", "min": 0, "max": 1}},
            "set_s": {"type": {"key": "string",
                               "min": 0, "max": "unlimited"}},
            "set_i": {"type": {"key": "integer",
                               "min": 0, "max": "unlimited"}},
            "few": {"type": {"key": "string", "min": 0, "max": 2}},
            "word": {"type": {"key": {"type": "string",
                                      "minLength": 1, "maxLength": 3}}},
            "least": {"type": {"key": {"type": "integer", "minInteger": 2},
                               "min": 0, "max": "unlimited"}},
            "most": {"type": {"key": {"type": "integer", "maxInteger": 2},
                              "min": 0, "max": 1}},
            "kinds": {"type": {"key": {"type": "string",
                                       "enum": ["set", ["a", "b", "c"]]},
                               "value": {"type": "integer",
                                         "minInteger": 0, "maxInteger": 9},
                               "min": 0, "max": "unlimited"}},
            "smap": {"type": {"key": "string", "value": "string",
                              "min": 0, "max": "unlimited"}},
            "imap": {"type": {"key": "string", "value": "integer",
                              "min": 0, "max": "unlimited"}},
            "kmap": {"type": {"key": "integer", "value": "boolean",
                              "min": 0, "max": "unlimited"}},
            "ref": {"type": {"key": {"type": "uuid", "refTable": "P",
                                     "refType": "weak"},
                             "min": 0, "max": 1}},
            "refs": {"type": {"key": {"type": "uuid", "refTable": "P"},
                              "min": 0, "max": "unlimited"}},
            "rmap": {"type": {"key": "string",
                              "value": {"type": "uuid", "refTable": "P"},
                              "min": 0, "max": "unlimited"}}}},
        "P": {"isRoot": True, "columns": {"name": {"type": "string"}}}}}

NAMES = ["", "a", "b", "c", "d", "e", "f", "long name", "\u00e9"]
SETS = ("opt_s", "opt_i", "opt_b", "set_s", "set_i", "few", "ref", "refs",
        "least", "most")
MAPS = ("smap", "imap", "kmap", "rmap", "kinds")

# What a database would not send, and what the two must still agree about.
BAD = {
    "name": [5, True, ["set", []]],
    "n": ["x", 2.5, True, 3.0],
    "r": [3, "x"],
    "b": [1, "true"],
    "u": ["not a uuid", ["uuid", "zzz"]],
    "small": [99, -1, "x"],
    "kind": ["zzz", 1],
    "opt_s": [["set", ["a", "b"]], 7],
    "opt_i": [["set", [1, 2]], "x", 4.0],
    "opt_b": [0],
    "set_s": [["set", ["a", "a"]], ["set", ["a", 1]], ["map", []], ["set"]],
    "set_i": [["set", [1, 1.0]], ["set", [1, "x"]], ["set", [2.0, 3]]],
    "few": [["set", ["a", "b", "c"]]],
    "word": ["", "long", 1],
    "least": [1, ["set", [2, 1]], ["set", [3, "x"]]],
    "most": [3, "x"],
    "kinds": [["map", [["z", 1]]], ["map", [["a", 10]]], ["map", [["a", -1]]],
              ["map", [[1, 1]]], ["map", [["a", "b"]]]],
    "smap": [["map", [["a", "x"], ["a", "y"]]], ["map", [["a", 1]]],
             ["map", [["a"]]], ["set", []], "a"],
    "imap": [["map", [["a", "x"]]], ["map", [["a", 1.0]]]],
    "kmap": [["map", [[1, 1]]], ["map", [[1, True], [1.0, False]]]],
    "ref": [["uuid", "zzz"], "x"],
    "refs": [["set", ["x"]]],
    "rmap": [["map", [["a", "x"]]], ["set", ["a"]], "a"],
    "nope": [1],
}


def stable(json):
    # A scalar that did not parse is an Atom of an Atom, with or without
    # lazy_rows, and its JSON shows where in memory that is.
    return re.sub(r"<ovs\.db\.data\.Atom object at 0x[0-9a-f]+>", "<Atom>",
                  repr(json))


def atom(value):
    return ["uuid", str(value)] if isinstance(value, uuid.UUID) else value


def to_json(column, value):
    if column in MAPS:
        return ["map", [[atom(k), atom(v)] for k, v in value.items()]]
    if column in SETS:
        if len(value) == 1:
            return atom(next(iter(value)))
        return ["set", [atom(v) for v in value]]
    return atom(value)


class Updates(object):
    """Makes what a database sends, and remembers the rows as it goes."""

    def __init__(self, seed):
        self.random = random.Random(seed)
        self.rows = {"T": {}, "P": {}}
        self.first = True

    def some(self, values, most=3):
        r = self.random
        return set(r.sample(values, r.randint(0, min(most, len(values)))))

    def value(self, column):
        r = self.random
        parents = sorted(self.rows["P"]) + [uuid.UUID(int=r.getrandbits(128))]
        if column == "name":
            return r.choice(NAMES)
        elif column == "n":
            return r.choice([0, 1, -5, 2 ** 40])
        elif column == "r":
            return r.choice([0.0, 0.5, -2.25, 4.0])
        elif column == "b":
            return r.choice([True, False])
        elif column == "u":
            return uuid.UUID(int=r.getrandbits(128))
        elif column == "small":
            return r.randint(0, 9)
        elif column == "kind":
            return r.choice(["a", "b", "c"])
        elif column == "opt_s":
            return self.some(NAMES, 1)
        elif column == "opt_i":
            return self.some([0, 1, 7], 1)
        elif column == "opt_b":
            return self.some([True, False], 1)
        elif column == "set_s":
            return self.some(NAMES, 4)
        elif column == "set_i":
            return self.some([0, 1, 2, 3, 1000], 4)
        elif column == "few":
            return self.some(NAMES, 2)
        elif column == "word":
            return r.choice(["a", "ab", "abc"])
        elif column == "least":
            return self.some([2, 3, 100], 3)
        elif column == "most":
            return self.some([2, 0, -100], 1)
        elif column == "kinds":
            return {k: r.randint(0, 9) for k in self.some(["a", "b", "c"])}
        elif column == "smap":
            return {k: r.choice(NAMES) for k in self.some(NAMES)}
        elif column == "imap":
            return {k: r.randint(0, 3) for k in self.some(NAMES)}
        elif column == "kmap":
            return {k: r.choice([True, False]) for k in self.some([0, 1, 2])}
        elif column == "ref":
            return self.some(parents, 1)
        elif column == "refs":
            return self.some(parents, 3)
        elif column == "rmap":
            return {k: r.choice(parents) for k in self.some(NAMES, 2)}

    @staticmethod
    def may_be_bad(table, column):
        # Without lazy_rows too, a scalar that does not parse reads as an
        # Atom, which an index cannot put in order.
        if table == "T":
            return column not in ("name", "n", "b")
        return column in ("name", "nope")

    def insert(self, table):
        r = self.random
        row = {}
        for column in SCHEMA["tables"][table]["columns"]:
            # A database leaves no column out, but the Idl copes with it.
            if r.random() < 0.85:
                row[column] = self.value(column)
        json = {c: to_json(c, v) for c, v in row.items()}
        if r.random() < 0.15:
            column = r.choice(sorted(BAD))
            if self.may_be_bad(table, column):
                json[column] = copy.deepcopy(r.choice(BAD[column]))
                row.pop(column, None)
        row_uuid = uuid.UUID(int=r.getrandbits(128))
        self.rows[table][row_uuid] = row
        return str(row_uuid), {"initial" if self.first else "insert": json}

    def modify(self, table, row_uuid):
        r = self.random
        row = self.rows[table][row_uuid]
        columns = sorted(SCHEMA["tables"][table]["columns"])
        diff = {}
        for column in r.sample(columns, r.randint(1, min(4, len(columns)))):
            new = self.value(column)
            old = row.get(column)
            if column in MAPS:
                old = old or {}
                pairs = {k: v for k, v in new.items() if old.get(k) != v}
                pairs.update({k: v for k, v in old.items() if k not in new})
                diff[column] = to_json(column, pairs)
            elif column in SETS:
                diff[column] = to_json(column, new ^ (old or set()))
            else:
                diff[column] = to_json(column, new)
            row[column] = new
        if r.random() < 0.1:
            column = r.choice(sorted(BAD))
            if self.may_be_bad(table, column):
                diff[column] = copy.deepcopy(r.choice(BAD[column]))
        return str(row_uuid), {"modify": diff}

    def batch(self, size):
        r = self.random
        update = {"T": {}, "P": {}}
        for _ in range(size):
            table = "T" if r.random() < 0.7 else "P"
            rows = [u for u in sorted(self.rows[table])
                    if str(u) not in update[table]]
            what = r.random()
            if self.first or what < 0.45 or not rows:
                key, row_update = self.insert(table)
            elif what < 0.85:
                key, row_update = self.modify(table, r.choice(rows))
            else:
                row_uuid = r.choice(rows)
                del self.rows[table][row_uuid]
                key, row_update = str(row_uuid), {"delete": None}
            update[table][key] = row_update
        self.first = False
        return update


class Idl(ovs.db.idl.Idl):
    def __init__(self, lazy):
        self.lazy_rows = lazy
        self.notices = []
        helper = ovs.db.idl.SchemaHelper(schema_json=copy.deepcopy(SCHEMA))
        helper.register_all()
        super().__init__("unix:/nonexistent", helper)
        rows = self.tables["T"].rows
        rows.index_create("name").add_column("name")
        rows.index_create("name_b").add_columns("name", "b")
        rows.index_create("down").add_column(
            "n", ovs.db.custom_index.OVSDB_INDEX_DESC)
        rows.index_create("set").add_column("set_s")

    def notify(self, event, row, updates=None):
        old = updates and stable({c: d.to_json()
                                  for c, d in updates._data.items()})
        self.notices.append((event, row._table.name, row.uuid, old))

    def take(self, update):
        update = copy.deepcopy(update)
        self._Idl__do_parse_update(update, ovs.db.idl.OVSDB_UPDATE2,
                                   self.tables)


def plain(value):
    if isinstance(value, ovs.db.idl.Row):
        return ("row", value._table.name, value.uuid)
    elif isinstance(value, list):
        return [plain(v) for v in value]
    elif isinstance(value, dict):
        return {plain(k): plain(v) for k, v in value.items()}
    elif isinstance(value, ovs.db.data.Atom):
        return ("Atom", plain(value.value))
    return (type(value).__name__, value)


def read(row, column):
    try:
        return plain(getattr(row, column))
    except AttributeError as e:
        return ("no attribute", str(e))
    except ovs.db.error.Error as e:
        # What a diff left in a column may be more than its type allows.
        return ("error", str(e))


def view(idl, as_data=False, committed=False):
    result = {}
    for name, table in idl.tables.items():
        for row_uuid, row in table.rows.items():
            for column in table.columns:
                if committed:
                    try:
                        value = plain(row.committed(column))
                    except ovs.db.error.Error as e:
                        value = ("error", str(e))
                elif as_data:
                    value = stable(row._data[column].to_json())
                else:
                    value = read(row, column)
                result[name, row_uuid, column] = value
    return result


def kept(idl, what):
    return {(name, row_uuid): what(row._data)
            for name, table in idl.tables.items()
            for row_uuid, row in table.rows.items()}


def check_indexes(eager, lazy, rng):
    for idl in eager, lazy:
        table = idl.tables["T"]
        rows = list(table.rows.values())
        entry = table.rows.IndexEntry
        for name in NAMES:
            found = idl.index_equal("T", "name", entry(name=name))
            assert (sorted(r.uuid for r in found)
                    == sorted(r.uuid for r in rows if r.name == name))
            for b in True, False:
                found = idl.index_equal("T", "name_b", entry(name=name, b=b))
                assert (sorted(r.uuid for r in found)
                        == sorted(r.uuid for r in rows
                                  if r.name == name and r.b is b))
        for n in 0, 1, -5, 2 ** 40, 3:
            found = idl.index_equal("T", "down", entry(n=n))
            assert (sorted(r.uuid for r in found)
                    == sorted(r.uuid for r in rows if r.n == n))
        value = rng.choice(rows).set_s if rows else []
        found = idl.index_equal("T", "set", entry(set_s=value))
        assert (sorted(r.uuid for r in found)
                == sorted(r.uuid for r in rows if r.set_s == value))


def check_order(eager, lazy):
    for idl in eager, lazy:
        table = idl.tables["T"]
        rows = list(table.rows.values())
        entry = table.rows.IndexEntry
        assert ([r.name for r in table.rows.indexes["name"]]
                == sorted(r.name for r in rows))
        assert ([(r.name, r.b) for r in table.rows.indexes["name_b"]]
                == sorted((r.name, r.b) for r in rows))
        assert ([r.n for r in table.rows.indexes["down"]]
                == sorted((r.n for r in rows), reverse=True))
        found = idl.index_irange("T", "name", entry(name="b"),
                                 entry(name="e"))
        assert ([r.name for r in found]
                == sorted(r.name for r in rows if "b" <= r.name <= "e"))
    assert ([r.uuid for r in eager.tables["T"].rows.indexes["set"]]
            == [r.uuid for r in lazy.tables["T"].rows.indexes["set"]])


@pytest.mark.parametrize("seed", range(40))
@pytest.mark.parametrize("reads", ["none", "some", "all"])
def test_same_rows(seed, reads):
    updates = Updates(seed)
    rng = random.Random(seed + 1000)
    eager, lazy = Idl(False), Idl(True)
    for step in range(12):
        update = updates.batch(rng.choice([1, 5, 40]))
        eager.take(update)
        lazy.take(update)
        assert eager.change_seqno == lazy.change_seqno
        assert eager.notices == lazy.notices
        assert ({t: sorted(table.rows) for t, table in eager.tables.items()}
                == {t: sorted(table.rows) for t, table in lazy.tables.items()})
        if reads == "all":
            assert view(eager) == view(lazy)
        elif reads == "some":
            for name, table in lazy.tables.items():
                for row_uuid, row in table.rows.items():
                    for column in table.columns:
                        if rng.random() < 0.2:
                            other = eager.tables[name].rows[row_uuid]
                            assert read(row, column) == read(other, column)
            check_indexes(eager, lazy, rng)
        if reads == "all" and step == 6:
            check_order(eager, lazy)
    check_indexes(eager, lazy, rng)
    assert kept(eager, bool) == kept(lazy, bool)
    if seed % 2:
        assert view(eager, committed=True) == view(lazy, committed=True)
    assert view(eager) == view(lazy)
    assert view(eager, committed=True) == view(lazy, committed=True)
    assert view(eager, as_data=True) == view(lazy, as_data=True)
    # With every column read, the two hold the very same.
    assert kept(eager, dict.keys) == kept(lazy, dict.keys)
    assert kept(eager, bool) == kept(lazy, bool)
    check_order(eager, lazy)
    check_indexes(eager, lazy, rng)


class Session(object):
    def __init__(self):
        self.sent = []

    def is_connected(self):
        return True

    def send(self, msg):
        self.sent.append(msg)
        return 0


def change(idl, seed):
    """Does in one transaction a bit of everything a client can."""
    rng = random.Random(seed)
    values = Updates(seed)
    values.rows = {"T": {}, "P": dict.fromkeys(idl.tables["P"].rows, {})}
    idl._session = Session()
    idl.state = idl.IDL_S_MONITORING
    txn = ovs.db.idl.Transaction(idl)
    seen = []
    rows = idl.tables["T"].rows
    for row_uuid in rng.sample(sorted(rows), min(12, len(rows))):
        row = rows[row_uuid]
        what = rng.randrange(9)
        if what == 0:
            row.delete()
            continue
        elif what == 1:
            for column in "name", "n", "b", "kind", "small", "u", "r":
                if rng.random() < 0.5:
                    setattr(row, column, values.value(column))
        elif what == 2:
            for column in SETS + MAPS:
                if rng.random() < 0.3:
                    value = values.value(column)
                    if column in SETS:
                        value = sorted(value)
                    setattr(row, column, value)
        elif what == 3:
            row.addvalue("set_s", rng.choice(NAMES))
            row.addvalue("set_i", rng.choice([0, 1, 9]))
            row.delvalue("set_s", rng.choice(NAMES))
        elif what == 4:
            row.setkey("smap", rng.choice(NAMES), rng.choice(NAMES))
            row.setkey("imap", rng.choice(NAMES), rng.randint(0, 3))
            row.delkey("smap", rng.choice(NAMES))
            row.delkey("imap", rng.choice(NAMES), rng.randint(0, 3))
        elif what == 5:
            for column in rng.sample(sorted(idl.tables["T"].columns), 4):
                row.verify(column)
        elif what == 6:
            # Writing what is there already.
            for column in "name", "n", "set_s", "smap", "refs", "opt_i":
                setattr(row, column, getattr(row, column))
        elif what == 7:
            row.verify("smap")
            row.setkey("smap", "new", "value")
            row.name = "changed"
        seen.append((row_uuid,
                     {c: read(row, c) for c in idl.tables["T"].columns}))
    seen.append(view(idl, committed=True))
    new = txn.insert(idl.tables["T"], new_uuid=uuid.UUID(int=seed + 1))
    assert new.committed("name") is None
    # A row put in without the columns of an index cannot be taken out.
    new.name = "inserted"
    new.set_s = ["x", "y"]
    new.b = True
    new.n = 4
    seen.append({c: read(new, c) for c in ("name", "set_s", "n")})
    status = txn.commit()
    assert status == ovs.db.idl.Transaction.INCOMPLETE
    sent = [stable(m.params) for m in idl._session.sent]
    return seen, status, sent


@pytest.mark.parametrize("seed", range(40))
@pytest.mark.parametrize("read_first", [False, True])
def test_same_transaction(seed, read_first):
    updates = Updates(seed)
    eager, lazy = Idl(False), Idl(True)
    for size in 60, 30:
        update = updates.batch(size)
        eager.take(update)
        lazy.take(update)
    if read_first:
        assert view(eager) == view(lazy)
    assert change(eager, seed) == change(lazy, seed)
    assert view(eager) == view(lazy)


def test_columns_stay_as_they_came():
    lazy = Idl(True)
    parent = uuid.UUID(int=1)
    child = uuid.UUID(int=2)
    lazy.take({"P": {str(parent): {"initial": {"name": "p"}}},
               "T": {str(child): {"initial": {
                   "name": "t", "n": 3, "set_s": ["set", ["b", "a"]],
                   "smap": ["map", [["k", "v"]]], "kind": "b", "opt_i": 7,
                   "ref": ["uuid", str(parent)]}}}})
    row = lazy.tables["T"].rows[child]
    assert not dict.keys(row._data)

    assert row.name == "t"
    assert row.n == 3
    assert row.b is False
    assert row.set_s == ["a", "b"]
    assert row.smap == {"k": "v"}
    assert row.opt_s == []
    assert not dict.keys(row._data)

    assert row.committed("set_s") == ["a", "b"]
    assert row.committed("ref") == [parent]
    with pytest.raises(AttributeError):
        row.committed("nope")
    # A value of its own each time, as from a Datum.
    row.smap["other"] = "x"
    row.set_s.append("c")
    assert row.smap == {"k": "v"}
    assert row.set_s == ["a", "b"]

    assert row.kind == "b"
    assert sorted(dict.keys(row._data)) == ["ref"]
    assert row.r == 0.0
    assert row.ref == [lazy.tables["P"].rows[parent]]
    assert sorted(dict.keys(row._data)) == ["r", "ref"]
    assert "ref" not in row._data._raw

    # What a transaction fetched is put in without having been read.
    row._data["opt_i"] = ovs.db.data.Datum.from_python(
        lazy.tables["T"].columns["opt_i"].type, [8], lambda value: value)
    assert row.opt_i == [8]

    lazy.take({"T": {str(child): {"modify": {"smap": ["map", [["k", "w"]]],
                                             "name": "u"}}}})
    assert row.smap == {"k": "w"}
    assert row.name == "u"
    assert lazy.notices[-1] == (
        ovs.db.idl.ROW_UPDATE, "T", child,
        stable({"smap": ["map", [["k", "v"]]], "name": "t"}))

    lazy.state = lazy.IDL_S_MONITORING
    txn = ovs.db.idl.Transaction(lazy)
    row.name = "other"
    row.addvalue("set_s", "z")
    assert (row.name, row.set_s) == ("other", ["a", "b", "z"])
    assert row.committed("name") == "u"
    assert row.committed("set_s") == ["a", "b"]
    txn.abort()
    assert (row.name, row.set_s) == ("u", ["a", "b"])


def test_writing_what_is_there_where_nobody_looks():
    sent = []
    for lazy in False, True:
        idl = Idl(lazy)
        for column in "n", "set_s", "smap":
            idl.tables["T"].columns[column].alert = False
        idl.take({"T": {str(uuid.UUID(int=i)): {"initial": {
            "name": "t", "n": 3, "set_s": ["set", ["b", "a"]],
            "smap": ["map", [["k", "v"]]]}} for i in (1, 2)}})
        row = idl.tables["T"].rows[uuid.UUID(int=1)]
        idl._session = Session()
        idl.state = idl.IDL_S_MONITORING
        txn = ovs.db.idl.Transaction(idl)
        row.n = 3
        row.set_s = ["a", "b"]
        row.smap = {"k": "v"}
        assert txn.commit() == ovs.db.idl.Transaction.UNCHANGED
        assert idl._session.sent == []

        # First on a row of which nothing was read yet: it has no part in
        # what is sent.
        other = idl.tables["T"].rows[uuid.UUID(int=2)]
        txn = ovs.db.idl.Transaction(idl)
        other.n = 3
        other.smap = {"k": "v"}
        assert other._changes == {}
        row.n = 4
        row.smap = {"k": "v"}
        assert txn.commit() == ovs.db.idl.Transaction.INCOMPLETE
        sent.append(stable(idl._session.sent[0].params))
    assert sent[0] == sent[1]


def test_a_column_the_schema_does_not_have():
    for lazy in False, True:
        idl = Idl(lazy)
        idl.take({"P": {str(uuid.UUID(int=1)): {"insert": {
            "name": 5, "nope": 1}}}})
        row = idl.tables["P"].rows[uuid.UUID(int=1)]
        assert not row._data
        assert row._data.get("nope") is None
        assert not hasattr(row, "nope")


def test_which_rows_are_news():
    for lazy in False, True:
        idl = Idl(lazy)
        idl.tables["P"].columns["name"].alert = False
        idl.take({"P": {str(uuid.UUID(int=1)): {"insert": {"name": "x"}}}})
        assert idl.notices == []
        for column in idl.tables["T"].columns.values():
            column.alert = column.name in ("set_s", "refs", "smap", "set_i")
        idl.take({"T": {str(uuid.UUID(int=2)): {"insert": {
            "set_s": ["set", []], "refs": ["set", []], "smap": ["map", []],
            "set_i": ["set", [1, "x"]], "name": "not looked at"}}}})
        assert idl.notices == []
        assert len(idl.tables["P"].rows) == len(idl.tables["T"].rows) == 1
        idl.take({"T": {str(uuid.UUID(int=3)): {"insert": {"set_s": "a"}}}})
        idl.take({"T": {str(uuid.UUID(int=4)): {"insert": {
            "refs": ["uuid", str(uuid.UUID(int=9))]}}}})
        idl.take({"T": {str(uuid.UUID(int=5)): {"insert": {
            "set_i": ["set", [1.0, 2]]}}}})
        assert [n[2].int for n in idl.notices] == [3, 4, 5]


def test_an_index_is_put_in_order_only_when_asked():
    lazy = Idl(True)
    lazy.take(Updates(1).batch(50))
    index = lazy.tables["T"].rows.indexes["name"]
    entry = lazy.tables["T"].rows.IndexEntry
    list(lazy.index_equal("T", "name", entry(name="a")))
    assert index._sorted is None
    list(lazy.index_irange("T", "name", entry(name="a"), entry(name="b")))
    assert index._sorted is not None
    lazy.take(Updates(2).batch(50))
    check_order(lazy, lazy)
