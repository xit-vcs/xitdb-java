package io.github.radarroark.xitdb;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Stack;

public class ReadCursor implements Slotted, Iterable<ReadCursor> {
    public SlotPointer slotPtr;
    public Database db;

    public ReadCursor(SlotPointer slotPtr, Database db) {
        this.slotPtr = slotPtr;
        this.db = db;
    }

    // for a root cursor, this reads the root again (see resolved).
    // Slotted.slot can't throw checked exceptions, so a failed read is unchecked.
    @Override
    public Slot slot() {
        try {
            return resolved().slot();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // a root cursor only has a snapshot of the root slot,
    // which goes stale after the next transaction, so read it again.
    // the result points at the copy of the root slot in the newest
    // trailer, not the root header, so it is a fixed snapshot: the
    // trailer never changes, so everything read through it comes from
    // one commit, even if more are made.
    // every method that reads slotPtr must go through this.
    SlotPointer resolved() throws IOException {
        if (Database.isRoot(this.slotPtr)) {
            var header = this.db.readRootHeader();
            // the root slot is the first thing in the trailer
            return new SlotPointer(header.fileSize() - Database.RootTrailer.length, header.root());
        }
        return this.slotPtr;
    }

    ReadCursor resolvedCursor() throws IOException {
        var slotPtr = resolved();
        return slotPtr == this.slotPtr ? this : new ReadCursor(slotPtr, this.db);
    }

    // returns null for a missing value; explicitly stored none values have a cursor
    public ReadCursor readPath(Database.PathPart[] path) throws Exception {
        try {
            var slotPtr = this.db.readSlotPointer(Database.WriteMode.READ_ONLY, path, 0, resolved(), 0);
            return new ReadCursor(slotPtr, this.db);
        } catch (Database.KeyNotFoundException e) {
            return null;
        }
    }

    // returns null for a missing value; explicitly stored none values have a full slot
    public Slot readPathSlot(Database.PathPart[] path) throws Exception {
        try {
            var slotPtr = this.db.readSlotPointer(Database.WriteMode.READ_ONLY, path, 0, resolved(), 0);
            if (!slotPtr.slot().empty()) {
                return slotPtr.slot();
            } else {
                return null;
            }
        } catch (Database.KeyNotFoundException e) {
            return null;
        }
    }

    public long readUint() throws IOException {
        var slotPtr = resolved();
        if (slotPtr.slot().tag() != Tag.UINT) {
            throw new Database.UnexpectedTagException();
        }
        if (slotPtr.slot().value() < 0) throw new Database.ExpectedUnsignedLongException();
        return slotPtr.slot().value();
    }

    public long readInt() throws IOException {
        var slotPtr = resolved();
        if (slotPtr.slot().tag() != Tag.INT) {
            throw new Database.UnexpectedTagException();
        }
        return slotPtr.slot().value();
    }

    public double readFloat() throws IOException {
        var slotPtr = resolved();
        if (slotPtr.slot().tag() != Tag.FLOAT) {
            throw new Database.UnexpectedTagException();
        }
        var buffer = ByteBuffer.allocate(8);
        buffer.putLong(slotPtr.slot().value());
        buffer.position(0);
        return buffer.getDouble();
    }

    public byte[] readBytes(Long maxSizeMaybe) throws IOException {
        return readBytesObject(maxSizeMaybe).value();
    }

    public Database.Bytes readBytesObject(Long maxSizeMaybe) throws IOException {
        var slotPtr = resolved();
        var reader = this.db.core.reader();

        switch (slotPtr.slot().tag()) {
            case NONE -> {
                return new Database.Bytes(new byte[0]);
            }
            case BYTES -> {
                this.db.core.seek(slotPtr.slot().value());
                var valueSize = reader.readLong();

                if (maxSizeMaybe != null && valueSize > maxSizeMaybe) {
                    throw new Database.StreamTooLongException();
                }

                var startPosition = this.db.core.position();

                var value = new byte[(int)valueSize];
                reader.readFully(value);

                byte[] formatTag = null;
                if (slotPtr.slot().full()) {
                    this.db.core.seek(startPosition + valueSize);
                    formatTag = new byte[2];
                    reader.readFully(formatTag);
                }

                return new Database.Bytes(value, formatTag);
            }
            case SHORT_BYTES -> {
                var buffer = ByteBuffer.allocate(8);
                buffer.putLong(slotPtr.slot().value());
                var bytes = buffer.array();

                var totalSize = slotPtr.slot().full() ? bytes.length - 2 : bytes.length;

                var valueSize = 0;
                for (byte b : bytes) {
                    if (b == 0 || valueSize == totalSize) break;
                    valueSize += 1;
                }

                if (maxSizeMaybe != null && valueSize > maxSizeMaybe) {
                    throw new Database.StreamTooLongException();
                }

                byte[] formatTag = null;
                if (slotPtr.slot().full()) {
                    formatTag = Arrays.copyOfRange(bytes, totalSize, bytes.length);
                }

                return new Database.Bytes(Arrays.copyOfRange(bytes, 0, valueSize), formatTag);
            }
            default -> throw new Database.UnexpectedTagException();
        }
    }

    public static class KeyValuePairCursor {
        public ReadCursor valueCursor;
        public ReadCursor keyCursor;
        public byte[] hash;

        public KeyValuePairCursor(ReadCursor valueCursor, ReadCursor keyCursor, byte[] hash) {
            this.valueCursor = valueCursor;
            this.keyCursor = keyCursor;
            this.hash = hash;
        }
    }

    public KeyValuePairCursor readKeyValuePair() throws IOException {
        var slotPtr = resolved();
        var kvPair = this.db.readKvPair(slotPtr.slot());
        // a key-only entry is its own key slot, so its key is where the entry is
        var keyPosition = this.db.kvKeyPosition(slotPtr.slot());
        if (keyPosition == null) keyPosition = slotPtr.position();

        return new KeyValuePairCursor(
            new ReadCursor(new SlotPointer(this.db.kvValuePosition(slotPtr.slot()), kvPair.valueSlot()), this.db),
            new ReadCursor(new SlotPointer(keyPosition, kvPair.keySlot()), this.db),
            kvPair.hash()
        );
    }

    public Reader reader() throws IOException {
        var slotPtr = resolved();
        var reader = this.db.core.reader();

        switch (slotPtr.slot().tag()) {
            case BYTES -> {
                this.db.core.seek(slotPtr.slot().value());
                var size = reader.readLong();
                var startPosition = this.db.core.position();
                return new Reader(this, size, startPosition, 0);
            }
            case SHORT_BYTES -> {
                var buffer = ByteBuffer.allocate(8);
                buffer.putLong(slotPtr.slot().value());
                var bytes = buffer.array();

                var totalSize = slotPtr.slot().full() ? bytes.length - 2 : bytes.length;

                var valueSize = 0;
                for (byte b : bytes) {
                    if (b == 0 || valueSize == totalSize) break;
                    valueSize += 1;
                }

                return new Reader(this, valueSize, 0, 0, bytes);
            }
            default -> throw new Database.UnexpectedTagException();
        }
    }

    public long count() throws IOException {
        var slotPtr = resolved();
        var reader = this.db.core.reader();
        switch (slotPtr.slot().tag()) {
            case NONE -> {
                return 0;
            }
            case ARRAY_LIST -> {
                this.db.core.seek(slotPtr.slot().value());
                var headerBytes = new byte[Database.ArrayListHeader.length];
                reader.readFully(headerBytes);
                var header = Database.ArrayListHeader.fromBytes(headerBytes);
                return header.size();
            }
            case LINKED_ARRAY_LIST, SORTED_MAP, SORTED_SET -> {
                this.db.core.seek(slotPtr.slot().value());
                var headerBytes = new byte[Database.BTreeHeader.length];
                reader.readFully(headerBytes);
                var header = Database.BTreeHeader.fromBytes(headerBytes);
                return header.size();
            }
            case BYTES -> {
                this.db.core.seek(slotPtr.slot().value());
                return reader.readLong();
            }
            case SHORT_BYTES -> {
                var buffer = ByteBuffer.allocate(8);
                buffer.putLong(slotPtr.slot().value());
                var bytes = buffer.array();

                var totalSize = slotPtr.slot().full() ? bytes.length - 2 : bytes.length;

                var size = 0;
                for (byte b : bytes) {
                    if (b == 0 || size == totalSize) break;
                    size += 1;
                }
                return size;
            }
            case COUNTED_HASH_MAP, COUNTED_HASH_SET -> {
                this.db.core.seek(slotPtr.slot().value());
                return reader.readLong();
            }
            default -> throw new Database.UnexpectedTagException();
        }
    }

    public static class Reader extends java.io.InputStream {
        ReadCursor parent;
        long size;
        long startPosition;
        long relativePosition;
        byte[] shortBytes;

        public Reader(ReadCursor parent, long size, long startPosition, long relativePosition) {
            this(parent, size, startPosition, relativePosition, null);
        }

        Reader(ReadCursor parent, long size, long startPosition, long relativePosition, byte[] shortBytes) {
            this.parent = parent;
            this.size = size;
            this.startPosition = startPosition;
            this.relativePosition = relativePosition;
            this.shortBytes = shortBytes;
        }

        @Override
        public int read() throws IOException {
            try {
                return this.readByte();
            } catch (Database.EndOfStreamException e) {
                return -1;
            }
        }

        @Override
        public int read(byte[] buffer) throws IOException {
            if (this.size < this.relativePosition) throw new Database.EndOfStreamException();
            var readSize = (int) Math.min((long) buffer.length, this.size - this.relativePosition);
            if (readSize == 0) return -1;
            if (this.shortBytes != null) {
                System.arraycopy(this.shortBytes, (int) this.relativePosition, buffer, 0, readSize);
            } else {
                this.parent.db.core.seek(this.startPosition + this.relativePosition);
                var reader = this.parent.db.core.reader();
                reader.readFully(buffer, 0, readSize);
            }
            this.relativePosition += readSize;
            return readSize;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (b.length == len) {
                return this.read(b);
            } else {
                var buffer = new byte[len];
                var readSize = this.read(buffer);
                if (readSize == -1) return -1;
                System.arraycopy(buffer, 0, b, off, readSize);
                return readSize;
            }
        }

        public void readFully(byte[] buffer) throws IOException {
            if (this.size < this.relativePosition || this.size - this.relativePosition < buffer.length) throw new Database.EndOfStreamException();
            if (this.shortBytes != null) {
                System.arraycopy(this.shortBytes, (int) this.relativePosition, buffer, 0, buffer.length);
            } else {
                this.parent.db.core.seek(this.startPosition + this.relativePosition);
                var reader = this.parent.db.core.reader();
                reader.readFully(buffer);
            }
            this.relativePosition += buffer.length;
        }

        public byte readByte() throws IOException {
            var bytes = new byte[1];
            this.readFully(bytes);
            return bytes[0];
        }

        public short readShort() throws IOException {
            var readSize = 2;
            var bytes = new byte[readSize];
            this.readFully(bytes);
            var buffer = ByteBuffer.allocate(readSize);
            buffer.put(bytes);
            buffer.position(0);
            return buffer.getShort();
        }

        public int readInt() throws IOException {
            var readSize = 4;
            var bytes = new byte[readSize];
            this.readFully(bytes);
            var buffer = ByteBuffer.allocate(readSize);
            buffer.put(bytes);
            buffer.position(0);
            return buffer.getInt();
        }

        public long readLong() throws IOException {
            var readSize = 8;
            var bytes = new byte[readSize];
            this.readFully(bytes);
            var buffer = ByteBuffer.allocate(readSize);
            buffer.put(bytes);
            buffer.position(0);
            return buffer.getLong();
        }

        public void seek(long position) {
            if (position > this.size) {
                throw new Database.InvalidOffsetException();
            }
            this.relativePosition = position;
        }
    }

    public static class Iterator implements java.util.Iterator<ReadCursor> {
        ReadCursor cursor;
        long size;
        long index;
        Stack<Level> stack;
        private ReadCursor nextCursorMaybe = null; // only used when iterating over hash maps

        public static class Level {
            long position;
            Slot[] block;
            byte index;

            public Level(long position, Slot[] block, byte index) {
                this.position = position;
                this.block = block;
                this.index = index;
            }
        }

        Iterator(ReadCursor cursor, long size, long index, Stack<Level> stack) {
            this.cursor = cursor;
            this.size = size;
            this.index = index;
            this.stack = stack;
        }

        // resolve a possibly-negative start index against `size` to a 0-based
        // rank. negatives count from the end (-1 is the last entry); anything
        // out of range returns -1 (yield nothing).
        private static long resolveStartIndex(long index, long size) {
            var resolvedIndex = index < 0 ? index + size : index;
            if (resolvedIndex < 0 || resolvedIndex >= size) return -1;
            return resolvedIndex;
        }

        // start a sorted-map iterator at the entry with rank startIndex (the count
        // descent), iterating in key order from there
        public static Iterator initSortedFromIndex(ReadCursor unresolvedCursor, long startIndex) throws IOException {
            var cursor = unresolvedCursor.resolvedCursor();
            switch (cursor.slotPtr.slot().tag()) {
                // an unwritten map is NONE (like iterator()): yield nothing
                case NONE -> { return new Iterator(cursor, 0, 0, new Stack<Level>()); }
                case SORTED_MAP, SORTED_SET -> {}
                default -> throw new Database.UnexpectedTagException();
            }
            var total = cursor.count();
            var idx = resolveStartIndex(startIndex, total);
            if (idx < 0) {
                return new Iterator(cursor, 0, 0, new Stack<Level>());
            }
            var rootPtr = sortedRootPtr(cursor);
            return new Iterator(cursor, total, idx, sortedStackFromIndex(cursor, rootPtr, idx));
        }

        // start an array-list iterator at startIndex, descending the radix trie
        // straight to that index. negatives count from the end; out of range
        // (or an unwritten list) yields nothing.
        public static Iterator initArrayListFromIndex(ReadCursor unresolvedCursor, long startIndex) throws IOException {
            var cursor = unresolvedCursor.resolvedCursor();
            switch (cursor.slotPtr.slot().tag()) {
                // an unwritten list is NONE (like iterator()): yield nothing
                case NONE -> { return new Iterator(cursor, 0, 0, new Stack<Level>()); }
                case ARRAY_LIST -> {}
                default -> throw new Database.UnexpectedTagException();
            }
            cursor.db.core.seek(cursor.slotPtr.slot().value());
            var reader = cursor.db.core.reader();
            var headerBytes = new byte[Database.ArrayListHeader.length];
            reader.readFully(headerBytes);
            var header = Database.ArrayListHeader.fromBytes(headerBytes);
            var idx = resolveStartIndex(startIndex, header.size());
            if (idx < 0) {
                return new Iterator(cursor, 0, 0, new Stack<Level>());
            }
            var lastKey = header.size() - 1;
            var shift = (byte) (lastKey < Database.SLOT_COUNT ? 0 : Math.log(lastKey) / Math.log(Database.SLOT_COUNT));
            return new Iterator(cursor, header.size(), idx, arrayListStackFromIndex(cursor, header.ptr(), idx, shift));
        }

        // start a linked-array-list iterator at startIndex, descending the
        // count-augmented b-tree straight to that index. negatives count from the end.
        public static Iterator initLinkedArrayListFromIndex(ReadCursor unresolvedCursor, long startIndex) throws IOException {
            var cursor = unresolvedCursor.resolvedCursor();
            switch (cursor.slotPtr.slot().tag()) {
                // an unwritten list is NONE (like iterator()): yield nothing
                case NONE -> { return new Iterator(cursor, 0, 0, new Stack<Level>()); }
                case LINKED_ARRAY_LIST -> {}
                default -> throw new Database.UnexpectedTagException();
            }
            cursor.db.core.seek(cursor.slotPtr.slot().value());
            var reader = cursor.db.core.reader();
            var headerBytes = new byte[Database.BTreeHeader.length];
            reader.readFully(headerBytes);
            var header = Database.BTreeHeader.fromBytes(headerBytes);
            var idx = resolveStartIndex(startIndex, header.size());
            if (idx < 0) {
                return new Iterator(cursor, 0, 0, new Stack<Level>());
            }
            return new Iterator(cursor, header.size(), idx, btreeStackFromIndex(cursor, header.rootPtr(), idx));
        }

        // start a sorted-map iterator at the first entry with key >= startKey
        public static Iterator initSortedFromKey(ReadCursor unresolvedCursor, byte[] startKey) throws IOException {
            var cursor = unresolvedCursor.resolvedCursor();
            switch (cursor.slotPtr.slot().tag()) {
                // an unwritten map is NONE (like iterator()): yield nothing
                case NONE -> { return new Iterator(cursor, 0, 0, new Stack<Level>()); }
                case SORTED_MAP, SORTED_SET -> {}
                default -> throw new Database.UnexpectedTagException();
            }
            var total = cursor.count();
            var rootPtr = sortedRootPtr(cursor);
            var built = sortedStackFromKey(cursor, rootPtr, startKey);
            return new Iterator(cursor, total, built.before(), built.stack());
        }

        private static long sortedRootPtr(ReadCursor cursor) throws IOException {
            switch (cursor.slotPtr.slot().tag()) {
                case SORTED_MAP, SORTED_SET -> {}
                default -> throw new Database.UnexpectedTagException();
            }
            cursor.db.core.seek(cursor.slotPtr.slot().value());
            var reader = cursor.db.core.reader();
            var headerBytes = new byte[Database.BTreeHeader.length];
            reader.readFully(headerBytes);
            var header = Database.BTreeHeader.fromBytes(headerBytes);
            return header.rootPtr();
        }

        private static Stack<Level> sortedStackFromIndex(ReadCursor cursor, long rootPtr, long startIndex) throws IOException {
            var stack = new Stack<Level>();
            var nodePtr = rootPtr;
            var rem = startIndex;
            for (int depth = 0; depth < Database.MAX_BTREE_DEPTH; depth++) {
                var node = cursor.db.readSortedNode(nodePtr);
                var position = nodePtr + Database.BTREE_NODE_HEADER_SIZE;
                switch (node.kind) {
                    case LEAF -> {
                        if (rem >= node.num) throw new Database.InvalidBTreeNodeException();
                        stack.add(new Level(position, node.entries, (byte) rem));
                        return stack;
                    }
                    case BRANCH -> {
                        int i = 0;
                        while (i + 1 < node.num && rem >= node.counts[i]) { rem -= node.counts[i]; i++; }
                        stack.add(new Level(position, node.children, (byte) i));
                        nodePtr = node.children[i].value();
                    }
                }
            }
            throw new Database.InvalidBTreeNodeException();
        }

        // descend the array-list radix trie to startIndex, pushing one Level per
        // tier with its index set to that tier's child slot. nextInternal then
        // walks forward from there.
        private static Stack<Level> arrayListStackFromIndex(ReadCursor cursor, long rootPtr, long startIndex, byte shift) throws IOException {
            var stack = new Stack<Level>();
            var pos = rootPtr;
            var sh = shift;
            while (true) {
                var block = readSlotBlock(cursor, pos);
                int i = (int) ((startIndex >> (sh * Database.BIT_COUNT)) & Database.MASK);
                stack.add(new Level(pos, block, (byte) i));
                if (sh == 0) return stack;
                // every tier above the leaf is a populated INDEX slot for any
                // startIndex < size, so this child always exists
                pos = block[i].value();
                sh -= 1;
            }
        }

        // descend the linked-array-list count b-tree to startIndex; the positional
        // analog of sortedStackFromIndex (no separator keys).
        private static Stack<Level> btreeStackFromIndex(ReadCursor cursor, long rootPtr, long startIndex) throws IOException {
            var stack = new Stack<Level>();
            var nodePtr = rootPtr;
            var rem = startIndex;
            for (int depth = 0; depth < Database.MAX_BTREE_DEPTH; depth++) {
                var node = cursor.db.readBTreeNode(nodePtr);
                var position = nodePtr + Database.BTREE_NODE_HEADER_SIZE;
                switch (node.kind) {
                    case LEAF -> {
                        if (rem >= node.num) throw new Database.InvalidBTreeNodeException();
                        stack.add(new Level(position, node.values, (byte) rem));
                        return stack;
                    }
                    case BRANCH -> {
                        int i = 0;
                        while (i + 1 < node.num && rem >= node.counts[i]) { rem -= node.counts[i]; i++; }
                        stack.add(new Level(position, node.children, (byte) i));
                        nodePtr = node.children[i].value();
                    }
                }
            }
            throw new Database.InvalidBTreeNodeException();
        }

        private static record SortedStackResult(Stack<Level> stack, long before) {}

        private static SortedStackResult sortedStackFromKey(ReadCursor cursor, long rootPtr, byte[] key) throws IOException {
            var stack = new Stack<Level>();
            var nodePtr = rootPtr;
            long before = 0;
            for (int depth = 0; depth < Database.MAX_BTREE_DEPTH; depth++) {
                var node = cursor.db.readSortedNode(nodePtr);
                var position = nodePtr + Database.BTREE_NODE_HEADER_SIZE;
                switch (node.kind) {
                    case LEAF -> {
                        int li = cursor.db.sortedLeafSearch(node, key).index();
                        before += li;
                        stack.add(new Level(position, node.entries, (byte) li));
                        return new SortedStackResult(stack, before);
                    }
                    case BRANCH -> {
                        int i = cursor.db.sortedBranchSearch(node, key);
                        for (int k = 0; k < i; k++) before += node.counts[k];
                        stack.add(new Level(position, node.children, (byte) i));
                        nodePtr = node.children[i].value();
                    }
                }
            }
            throw new Database.InvalidBTreeNodeException();
        }

        public Iterator(ReadCursor unresolvedCursor) throws IOException {
            var cursor = unresolvedCursor.resolvedCursor();
            this.cursor = cursor;
            switch (cursor.slotPtr.slot().tag()) {
                case NONE -> {
                    this.size = 0;
                    this.index = 0;
                    this.stack = new Stack<Level>();
                }
                case ARRAY_LIST -> {
                    var position = cursor.slotPtr.slot().value();
                    cursor.db.core.seek(position);
                    var reader = cursor.db.core.reader();
                    var headerBytes = new byte[Database.ArrayListHeader.length];
                    reader.readFully(headerBytes);
                    var header = Database.ArrayListHeader.fromBytes(headerBytes);
                    this.size = cursor.count();
                    this.index = 0;
                    this.stack = initStack(cursor, header.ptr());
                }
                case LINKED_ARRAY_LIST, SORTED_MAP, SORTED_SET -> {
                    // backed by a b-tree: read the header, then walk from the root
                    // node's value/child slots (skipping its kind+num header)
                    var position = cursor.slotPtr.slot().value();
                    cursor.db.core.seek(position);
                    var reader = cursor.db.core.reader();
                    var headerBytes = new byte[Database.BTreeHeader.length];
                    reader.readFully(headerBytes);
                    var header = Database.BTreeHeader.fromBytes(headerBytes);
                    this.size = cursor.count();
                    this.index = 0;
                    this.stack = initStack(cursor, header.rootPtr() + Database.BTREE_NODE_HEADER_SIZE);
                }
                case HASH_MAP, HASH_SET -> {
                    this.size = 0;
                    this.index = 0;
                    this.stack = initStack(cursor, cursor.slotPtr.slot().value());
                }
                case COUNTED_HASH_MAP, COUNTED_HASH_SET -> {
                    this.size = 0;
                    this.index = 0;
                    this.stack = initStack(cursor, cursor.slotPtr.slot().value() + 8);
                }
                default -> throw new Database.UnexpectedTagException();
            }
        }

        @Override
        public boolean hasNext() {
            return switch (this.cursor.slotPtr.slot().tag()) {
                case NONE -> false;
                case ARRAY_LIST -> this.index < this.size;
                case LINKED_ARRAY_LIST, SORTED_MAP, SORTED_SET -> this.index < this.size;
                case HASH_MAP, HASH_SET, COUNTED_HASH_MAP, COUNTED_HASH_SET -> {
                    // the only way to determine if there's another value in the
                    // hash map is to try to retrieve it, so we store it in a
                    // field and then read from that field when next() is called.
                    if (this.nextCursorMaybe == null) {
                        try {
                            this.nextCursorMaybe = nextInternal(0);
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    }
                    yield this.nextCursorMaybe != null;
                }
                default -> false;
            };
        }

        @Override
        public ReadCursor next() {
            try {
                switch (this.cursor.slotPtr.slot().tag()) {
                    case NONE -> {
                        return null;
                    }
                    case ARRAY_LIST -> {
                        if (!hasNext()) return null;
                        var nextCursor = nextInternal(0);
                        this.index += 1;
                        return nextCursor;
                    }
                    case LINKED_ARRAY_LIST, SORTED_MAP, SORTED_SET -> {
                        if (!hasNext()) return null;
                        // b-tree nodes have a kind+num header before their slots,
                        // so child pointers are offset by BTREE_NODE_HEADER_SIZE
                        var nextCursor = nextInternal(Database.BTREE_NODE_HEADER_SIZE);
                        this.index += 1;
                        return nextCursor;
                    }
                    case HASH_MAP, HASH_SET, COUNTED_HASH_MAP, COUNTED_HASH_SET -> {
                        if (this.nextCursorMaybe != null) {
                            var nextCursor = this.nextCursorMaybe;
                            this.nextCursorMaybe = null;
                            return nextCursor;
                        } else {
                            return nextInternal(0);
                        }
                    }
                    default -> throw new Database.UnexpectedTagException();
                }
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }

        // read a 16-slot index block (the iterable structures all use 9-byte slots
        // in their index/node blocks)
        private static Slot[] readSlotBlock(ReadCursor cursor, long position) throws IOException {
            cursor.db.core.seek(position);
            var reader = cursor.db.core.reader();
            var indexBlockBytes = new byte[Database.INDEX_BLOCK_SIZE];
            reader.readFully(indexBlockBytes);
            var indexBlock = new Slot[Database.SLOT_COUNT];
            var buffer = ByteBuffer.wrap(indexBlockBytes);
            for (int i = 0; i < indexBlock.length; i++) {
                var slotBytes = new byte[Slot.length];
                buffer.get(slotBytes);
                indexBlock[i] = Slot.fromBytes(slotBytes);
            }
            return indexBlock;
        }

        private static Stack<Level> initStack(ReadCursor cursor, long position) throws IOException {
            var stack = new Stack<Level>();
            stack.add(new Level(position, readSlotBlock(cursor, position), (byte)0));
            return stack;
        }

        private ReadCursor nextInternal(long nodeOffset) throws IOException {
            while (!this.stack.empty()) {
                var level = this.stack.peek();
                if (level.index == level.block.length) {
                    this.stack.pop();
                    if (!this.stack.empty()) {
                        this.stack.peek().index += 1;
                    }
                    continue;
                } else {
                    var nextSlot = level.block[level.index];
                    if (nextSlot.tag() == Tag.INDEX) {
                        // the iterator pushes one stack level per tree level. the deepest
                        // iterable structure is the hash trie (hashSize*8/BIT_COUNT levels)
                        // or a b-tree; the array list's radix trie is shallower than both.
                        if (this.stack.size() >= Math.max(this.cursor.db.header.hashSize() * 8 / Database.BIT_COUNT, Database.MAX_BTREE_DEPTH)) {
                            throw new Database.IteratorStackOverflowException();
                        }
                        // nodeOffset skips a b-tree node's kind+num header
                        var nextPos = nextSlot.value() + nodeOffset;
                        stack.add(new Level(nextPos, readSlotBlock(this.cursor, nextPos), (byte)0));
                        continue;
                    } else {
                        // level is the top of the stack, so take the position
                        // before advancing its index
                        var position = level.position + (level.index * Slot.length);
                        level.index += 1;
                        // normally a slot that is .none should be skipped because it doesn't
                        // have a value, but if it's set to full, then it is actually a valid
                        // item that should be returned.
                        if (!nextSlot.empty()) {
                            return new ReadCursor(new SlotPointer(position, nextSlot), this.cursor.db);
                        } else {
                            continue;
                        }
                    }
                }
            }
            return null;
        }
    }

    @Override
    public Iterator iterator() {
        try {
            return new Iterator(this);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
