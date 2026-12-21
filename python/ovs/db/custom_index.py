import collections
import functools
import operator
try:
    from UserDict import IterableUserDict as DictBase
except ImportError:
    from collections import UserDict as DictBase

try:
    import sortedcontainers
except ImportError:
    from ovs.compat import sortedcontainers

from ovs.db import data

OVSDB_INDEX_ASC = "ASC"
OVSDB_INDEX_DESC = "DESC"
ColumnIndex = collections.namedtuple('ColumnIndex',
                                     ['column', 'direction', 'key'])


class MultiColumnIndex(object):
    def __init__(self, name):
        self.name = name
        self.columns = []
        self.clear()

    def __repr__(self):
        return "{}(name={})".format(self.__class__.__name__, self.name)

    def __str__(self):
        return repr(self) + " columns={} values={}".format(
            self.columns, [str(v) for v in self.values])

    def add_column(self, column, direction=OVSDB_INDEX_ASC, key=None):
        self.columns.append(ColumnIndex(column, direction,
                             key or operator.attrgetter(column)))

    def add_columns(self, *columns):
        self.columns.extend(ColumnIndex(col, OVSDB_INDEX_ASC,
                                        operator.attrgetter(col))
                            for col in columns)

    def _cmp(self, a, b):
        for col, direction, key in self.columns:
            aval, bval = key(a), key(b)
            if aval == bval:
                continue
            result = (aval > bval) - (aval < bval)
            return result if direction == OVSDB_INDEX_ASC else -result
        return 0

    def index_entry_from_row(self, row):
        return row._table.rows.IndexEntry(
            uuid=row.uuid,
            **{c.column: getattr(row, c.column) for c in self.columns})

    def _hash_key(self, entry):
        """Returns what the entries that compare equal to 'entry' share, or
        None if the values of its columns cannot tell."""
        try:
            key = tuple([c.key(entry) for c in self.columns])
            hash(key)
        except Exception:
            return None
        return key

    @property
    def values(self):
        """The entries in the order of the index.

        The order costs a comparison in Python for every step of every
        search, so it is made when something first asks for it, which looking
        entries up by equal values does not."""
        if self._sorted is None:
            self._sorted = sortedcontainers.SortedListWithKey(
                (e for entries in self._by_key.values() for e in entries),
                key=functools.cmp_to_key(self._cmp))
            self._by_key = None
        return self._sorted

    def add(self, row):
        if not all(hasattr(row, col.column) for col in self.columns):
            # This is a new row, but it hasn't had the necessary columns set
            # We'll add it later
            return
        entry = self.index_entry_from_row(row)
        if self._sorted is None:
            key = self._hash_key(entry)
            if key is not None:
                self._by_key.setdefault(key, []).append(entry)
                return
        self.values.add(entry)

    def remove(self, row):
        entry = self.index_entry_from_row(row)
        if self._sorted is None:
            key = self._hash_key(entry)
            entries = self._by_key.get(key) if key is not None else None
            if not entries or entry not in entries:
                raise ValueError("{!r} not in list".format(entry))
            entries.remove(entry)
            if not entries:
                del self._by_key[key]
            return
        self._sorted.remove(entry)

    def clear(self):
        self._by_key = {}
        self._sorted = None

    def irange(self, start, end):
        if self._sorted is None:
            key = self._hash_key(start)
            if key is not None and key == self._hash_key(end):
                return iter([r._table.rows[r.uuid]
                             for r in self._by_key.get(key, ())])
        return iter(r._table.rows[r.uuid]
                    for r in self.values.irange(start, end))

    def __iter__(self):
        return iter(r._table.rows[r.uuid] for r in self.values)


class IndexedRows(DictBase, object):
    def __init__(self, table, *args, **kwargs):
        super(IndexedRows, self).__init__(*args, **kwargs)
        self.table = table
        self.indexes = {}
        self.IndexEntry = IndexEntryClass(table)

    def index_create(self, name):
        if name in self.indexes:
            raise ValueError("An index named {} already exists".format(name))
        index = self.indexes[name] = MultiColumnIndex(name)
        return index

    def __getitem__(self, key):
        return self.data[key][-1]

    def __setitem__(self, key, item):
        try:
            self.data[key].append(item)
        except KeyError:
            self.data[key] = [item]
        for index in self.indexes.values():
            index.add(item)

    def __delitem__(self, key):
        val = self.data[key].pop()
        if len(self.data[key]) == 0:
            del self.data[key]
        for index in self.indexes.values():
            index.remove(val)

    def clear(self):
        self.data.clear()
        for index in self.indexes.values():
            index.clear()

    # Nothing uses the methods below, though they'd be easy to implement
    def update(self, dict=None, **kwargs):
        raise NotImplementedError()

    def setdefault(self, key, failobj=None):
        raise NotImplementedError()

    def pop(self, key, *args):
        raise NotImplementedError()

    def popitem(self):
        raise NotImplementedError()

    @classmethod
    def fromkeys(cls, iterable, value=None):
        raise NotImplementedError()


def IndexEntryClass(table):
    """Create a class used represent Rows in indexes

    ovs.db.idl.Row, being inherently tied to transaction processing and being
    initialized with dicts of Datums, is not really useable as an object to
    pass to and store in indexes. This method will create a class named after
    the table's name that is initialized with that Table Row's default values.
    For example:

    Port = IndexEntryClass(idl.tables['Port'])

    will create a Port class. This class can then be used to search custom
    indexes. For example:

    for port in idx.iranage(Port(name="test1"), Port(name="test9")):
       ...
    """

    def defaults_uuid_to_row(atom, base):
        return atom.value

    columns = ['uuid'] + list(table.columns.keys())
    cls = collections.namedtuple(table.name, columns)
    cls._table = table
    cls.__new__.__defaults__ = (None,) + tuple(
        data.Datum.default(c.type).to_python(defaults_uuid_to_row)
        for c in table.columns.values())
    return cls
