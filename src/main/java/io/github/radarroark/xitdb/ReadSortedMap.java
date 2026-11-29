package io.github.radarroark.xitdb;

import java.io.IOException;

public class ReadSortedMap implements Slotted, Iterable<ReadCursor> {
    public ReadCursor cursor;

    protected ReadSortedMap() {
    }

    public ReadSortedMap(ReadCursor cursor) throws IOException {
        switch (cursor.resolved().slot().tag()) {
            case NONE, SORTED_MAP, SORTED_SET -> {
                this.cursor = cursor;
            }
            default -> throw new Database.UnexpectedTagException();
        }
    }

    @Override
    public Slot slot() {
        return cursor.slot();
    }

    public long count() throws IOException {
        return this.cursor.count();
    }

    @Override
    public ReadCursor.Iterator iterator() {
        return this.cursor.iterator();
    }

    // iterate in key order starting at the first entry with key >= startKey
    public ReadCursor.Iterator iteratorFrom(String startKey) throws Exception {
        return iteratorFrom(startKey.getBytes("UTF-8"));
    }

    public ReadCursor.Iterator iteratorFrom(byte[] startKey) throws IOException {
        return ReadCursor.Iterator.initSortedFromKey(this.cursor, startKey);
    }

    // iterate in key order starting at the entry with rank startIndex
    public ReadCursor.Iterator iteratorFromIndex(long startIndex) throws IOException {
        return ReadCursor.Iterator.initSortedFromIndex(this.cursor, startIndex);
    }

    // methods that take a string key (encoded as UTF-8 bytes)

    public ReadCursor getCursor(String key) throws Exception {
        return getCursor(key.getBytes("UTF-8"));
    }

    public Slot getSlot(String key) throws Exception {
        return getSlot(key.getBytes("UTF-8"));
    }

    public ReadCursor.KeyValuePairCursor getKeyValuePair(String key) throws Exception {
        return getKeyValuePair(key.getBytes("UTF-8"));
    }

    public long rank(String key) throws Exception {
        return rank(key.getBytes("UTF-8"));
    }

    // methods that take a byte-array key directly

    public ReadCursor getCursor(byte[] key) throws Exception {
        return this.cursor.readPath(new Database.PathPart[]{
            new Database.SortedMapGet(new Database.SortedMapGetValue(key))
        });
    }

    public Slot getSlot(byte[] key) throws Exception {
        return this.cursor.readPathSlot(new Database.PathPart[]{
            new Database.SortedMapGet(new Database.SortedMapGetValue(key))
        });
    }

    public ReadCursor.KeyValuePairCursor getKeyValuePair(byte[] key) throws Exception {
        var cursor = this.cursor.readPath(new Database.PathPart[]{
            new Database.SortedMapGet(new Database.SortedMapGetKVPair(key))
        });
        if (cursor == null) {
            return null;
        } else {
            return cursor.readKeyValuePair();
        }
    }

    // the key/value pair at the given rank (negative counts from the end)
    public ReadCursor.KeyValuePairCursor getIndexKeyValuePair(long index) throws Exception {
        var cursor = this.cursor.readPath(new Database.PathPart[]{
            new Database.SortedMapGetIndex(index)
        });
        if (cursor == null) {
            return null;
        } else {
            return cursor.readKeyValuePair();
        }
    }

    // number of keys strictly less than key (the inverse of getIndexKeyValuePair)
    public long rank(byte[] key) throws IOException {
        var slotPtr = this.cursor.resolved();
        switch (slotPtr.slot().tag()) {
            case NONE -> { return 0; }
            case SORTED_MAP, SORTED_SET -> {}
            default -> throw new Database.UnexpectedTagException();
        }
        this.cursor.db.core.seek(slotPtr.slot().value());
        var reader = this.cursor.db.core.reader();
        var headerBytes = new byte[Database.BTreeHeader.length];
        reader.readFully(headerBytes);
        var header = Database.BTreeHeader.fromBytes(headerBytes);
        return this.cursor.db.sortedRank(header.rootPtr(), key);
    }
}
