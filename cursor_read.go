package xitdb

import (
	"encoding/binary"
	"errors"
	"io"
	"iter"
	"math"
)

type ReadCursor struct {
	SlotPtr SlotPointer
	DB      *Database
}

// Slot returns the slot this cursor points to. for a root cursor, it
// reads the root again (see resolved).
func (c *ReadCursor) Slot() (Slot, error) {
	slotPtr, err := c.resolved()
	if err != nil {
		return Slot{}, err
	}
	return slotPtr.Slot, nil
}

// a root cursor only has a snapshot of the root slot,
// which goes stale after the next transaction, so read it again.
// the result points at the copy of the root slot in the newest
// trailer, not the root header, so it is a fixed snapshot: the
// trailer never changes, so everything read through it comes from
// one commit, even if more are made.
// every method that reads SlotPtr must go through this.
func (c *ReadCursor) resolved() (SlotPointer, error) {
	if isRoot(c.SlotPtr) {
		header, err := c.DB.readRootHeader()
		if err != nil {
			return SlotPointer{}, err
		}
		// the root slot is the first thing in the trailer
		position := header.FileSize - RootTrailerLength
		return SlotPointer{Position: &position, Slot: header.Root}, nil
	}
	return c.SlotPtr, nil
}

func (c *ReadCursor) resolvedCursor() (*ReadCursor, error) {
	slotPtr, err := c.resolved()
	if err != nil {
		return nil, err
	}
	return &ReadCursor{SlotPtr: slotPtr, DB: c.DB}, nil
}

func (c *ReadCursor) ReadPath(path []PathPart) (*ReadCursor, error) {
	start, err := c.resolved()
	if err != nil {
		return nil, err
	}
	// reads never copy, so they need no freeze point
	slotPtr, err := c.DB.readSlotPointer(ReadOnly, path, 0, start, 0)
	if err != nil {
		if errors.Is(err, ErrKeyNotFound) {
			return nil, nil
		}
		return nil, err
	}
	return &ReadCursor{SlotPtr: slotPtr, DB: c.DB}, nil
}

func (c *ReadCursor) ReadPathSlot(path []PathPart) (Slot, error) {
	start, err := c.resolved()
	if err != nil {
		return Slot{}, err
	}
	// reads never copy, so they need no freeze point
	slotPtr, err := c.DB.readSlotPointer(ReadOnly, path, 0, start, 0)
	if err != nil {
		if errors.Is(err, ErrKeyNotFound) {
			return Slot{}, nil
		}
		return Slot{}, err
	}
	return slotPtr.Slot, nil
}

func (c *ReadCursor) ReadUint() (uint64, error) {
	slotPtr, err := c.resolved()
	if err != nil {
		return 0, err
	}
	if slotPtr.Slot.Tag != TagUint {
		return 0, ErrUnexpectedTag
	}
	if slotPtr.Slot.Value < 0 {
		return 0, ErrExpectedUnsignedLong
	}
	return uint64(slotPtr.Slot.Value), nil
}

func (c *ReadCursor) ReadInt() (int64, error) {
	slotPtr, err := c.resolved()
	if err != nil {
		return 0, err
	}
	if slotPtr.Slot.Tag != TagInt {
		return 0, ErrUnexpectedTag
	}
	return slotPtr.Slot.Value, nil
}

func (c *ReadCursor) ReadFloat() (float64, error) {
	slotPtr, err := c.resolved()
	if err != nil {
		return 0, err
	}
	if slotPtr.Slot.Tag != TagFloat {
		return 0, ErrUnexpectedTag
	}
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(slotPtr.Slot.Value))
	return math.Float64frombits(binary.BigEndian.Uint64(buf[:])), nil
}

func (c *ReadCursor) ReadBytes(maxSize int64) ([]byte, error) {
	obj, err := c.ReadBytesObject(maxSize)
	if err != nil {
		return nil, err
	}
	return obj.Value, nil
}

func (c *ReadCursor) ReadBytesObject(maxSize int64) (Bytes, error) {
	slotPtr, err := c.resolved()
	if err != nil {
		return Bytes{}, err
	}
	switch slotPtr.Slot.Tag {
	case TagNone:
		return Bytes{Value: []byte{}}, nil
	case TagBytes:
		if err := c.DB.Core.SeekTo(slotPtr.Slot.Value); err != nil {
			return Bytes{}, err
		}
		valueSize, err := readLong(c.DB.Core)
		if err != nil {
			return Bytes{}, err
		}
		if maxSize > 0 && valueSize > maxSize {
			return Bytes{}, ErrStreamTooLong
		}
		startPosition, err := c.DB.Core.Position()
		if err != nil {
			return Bytes{}, err
		}
		value := make([]byte, valueSize)
		if err := c.DB.Core.Read(value); err != nil {
			return Bytes{}, err
		}
		var formatTag []byte
		if slotPtr.Slot.Full {
			if err := c.DB.Core.SeekTo(startPosition + valueSize); err != nil {
				return Bytes{}, err
			}
			formatTag = make([]byte, 2)
			if err := c.DB.Core.Read(formatTag); err != nil {
				return Bytes{}, err
			}
		}
		return Bytes{Value: value, FormatTag: formatTag}, nil
	case TagShortBytes:
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], uint64(slotPtr.Slot.Value))

		var totalSize int64 = 8
		if slotPtr.Slot.Full {
			totalSize = 6
		}

		var valueSize int64
		for _, b := range buf {
			if b == 0 || valueSize == totalSize {
				break
			}
			valueSize++
		}

		if maxSize > 0 && valueSize > maxSize {
			return Bytes{}, ErrStreamTooLong
		}

		var formatTag []byte
		if slotPtr.Slot.Full {
			formatTag = make([]byte, 2)
			copy(formatTag, buf[totalSize:totalSize+2])
		}

		value := make([]byte, valueSize)
		copy(value, buf[:valueSize])
		return Bytes{Value: value, FormatTag: formatTag}, nil
	default:
		return Bytes{}, ErrUnexpectedTag
	}
}

// ReadKVPairCursor

type ReadKVPairCursor struct {
	ValueCursor *ReadCursor
	KeyCursor   *ReadCursor
	Hash        []byte
}

func (c *ReadCursor) ReadKeyValuePair() (*ReadKVPairCursor, error) {
	slotPtr, err := c.resolved()
	if err != nil {
		return nil, err
	}
	kvPair, err := c.DB.readKvPair(slotPtr.Slot)
	if err != nil {
		return nil, err
	}

	// a key-only entry is its own key slot, so its key is where the entry is
	keyPosition := c.DB.kvKeyPosition(slotPtr.Slot)
	if keyPosition == nil {
		keyPosition = slotPtr.Position
	}

	return &ReadKVPairCursor{
		ValueCursor: &ReadCursor{SlotPtr: SlotPointer{Position: c.DB.kvValuePosition(slotPtr.Slot), Slot: kvPair.ValueSlot}, DB: c.DB},
		KeyCursor:   &ReadCursor{SlotPtr: SlotPointer{Position: keyPosition, Slot: kvPair.KeySlot}, DB: c.DB},
		Hash:        kvPair.Hash,
	}, nil
}

// CursorReader - implements io.Reader

type CursorReader struct {
	parent           *ReadCursor
	size             int64
	startPosition    int64
	relativePosition int64
	shortBytes       []byte
}

func (c *ReadCursor) Reader() (*CursorReader, error) {
	slotPtr, err := c.resolved()
	if err != nil {
		return nil, err
	}
	switch slotPtr.Slot.Tag {
	case TagBytes:
		if err := c.DB.Core.SeekTo(slotPtr.Slot.Value); err != nil {
			return nil, err
		}
		size, err := readLong(c.DB.Core)
		if err != nil {
			return nil, err
		}
		startPosition, err := c.DB.Core.Position()
		if err != nil {
			return nil, err
		}
		return &CursorReader{parent: c, size: size, startPosition: startPosition, relativePosition: 0}, nil
	case TagShortBytes:
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], uint64(slotPtr.Slot.Value))

		totalSize := 8
		if slotPtr.Slot.Full {
			totalSize = 6
		}

		valueSize := 0
		for _, b := range buf {
			if b == 0 || valueSize == totalSize {
				break
			}
			valueSize++
		}

		return &CursorReader{parent: c, size: int64(valueSize), shortBytes: buf[:valueSize]}, nil
	default:
		return nil, ErrUnexpectedTag
	}
}

func (r *CursorReader) Read(p []byte) (int, error) {
	if r.size < r.relativePosition {
		return 0, ErrEndOfStream
	}
	readSize := min(int64(len(p)), r.size-r.relativePosition)
	if readSize == 0 {
		return 0, io.EOF
	}
	if r.shortBytes != nil {
		copy(p[:readSize], r.shortBytes[r.relativePosition:r.relativePosition+readSize])
	} else {
		if err := r.parent.DB.Core.SeekTo(r.startPosition + r.relativePosition); err != nil {
			return 0, err
		}
		if err := r.parent.DB.Core.Read(p[:readSize]); err != nil {
			return 0, err
		}
	}
	r.relativePosition += readSize
	return int(readSize), nil
}

func (r *CursorReader) ReadFully(buf []byte) error {
	if r.size < r.relativePosition || r.size-r.relativePosition < int64(len(buf)) {
		return ErrEndOfStream
	}
	if r.shortBytes != nil {
		copy(buf, r.shortBytes[r.relativePosition:r.relativePosition+int64(len(buf))])
	} else {
		if err := r.parent.DB.Core.SeekTo(r.startPosition + r.relativePosition); err != nil {
			return err
		}
		if err := r.parent.DB.Core.Read(buf); err != nil {
			return err
		}
	}
	r.relativePosition += int64(len(buf))
	return nil
}

func (r *CursorReader) ReadByte() (byte, error) {
	var buf [1]byte
	if err := r.ReadFully(buf[:]); err != nil {
		return 0, err
	}
	return buf[0], nil
}

func (r *CursorReader) ReadShort() (int16, error) {
	var buf [2]byte
	if err := r.ReadFully(buf[:]); err != nil {
		return 0, err
	}
	return int16(binary.BigEndian.Uint16(buf[:])), nil
}

func (r *CursorReader) ReadInt32() (int32, error) {
	var buf [4]byte
	if err := r.ReadFully(buf[:]); err != nil {
		return 0, err
	}
	return int32(binary.BigEndian.Uint32(buf[:])), nil
}

func (r *CursorReader) ReadLong() (int64, error) {
	var buf [8]byte
	if err := r.ReadFully(buf[:]); err != nil {
		return 0, err
	}
	return int64(binary.BigEndian.Uint64(buf[:])), nil
}

func (r *CursorReader) SeekTo(position int64) error {
	if position > r.size {
		return ErrInvalidOffset
	}
	r.relativePosition = position
	return nil
}

func (r *CursorReader) ReadAll() ([]byte, error) {
	remaining := r.size - r.relativePosition
	buf := make([]byte, remaining)
	if err := r.ReadFully(buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// Count

func (c *ReadCursor) Count() (int64, error) {
	slotPtr, err := c.resolved()
	if err != nil {
		return 0, err
	}
	switch slotPtr.Slot.Tag {
	case TagNone:
		return 0, nil
	case TagArrayList:
		if err := c.DB.Core.SeekTo(slotPtr.Slot.Value); err != nil {
			return 0, err
		}
		var headerBytes [ArrayListHeaderLength]byte
		if err := c.DB.Core.Read(headerBytes[:]); err != nil {
			return 0, err
		}
		header, err := ArrayListHeaderFromBytes(headerBytes[:])
		if err != nil {
			return 0, err
		}
		return header.Size, nil
	case TagLinkedArrayList, TagSortedMap, TagSortedSet:
		if err := c.DB.Core.SeekTo(slotPtr.Slot.Value); err != nil {
			return 0, err
		}
		var headerBytes [BTreeHeaderLength]byte
		if err := c.DB.Core.Read(headerBytes[:]); err != nil {
			return 0, err
		}
		header, err := BTreeHeaderFromBytes(headerBytes[:])
		if err != nil {
			return 0, err
		}
		return header.Size, nil
	case TagBytes:
		if err := c.DB.Core.SeekTo(slotPtr.Slot.Value); err != nil {
			return 0, err
		}
		return readLong(c.DB.Core)
	case TagShortBytes:
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], uint64(slotPtr.Slot.Value))

		totalSize := 8
		if slotPtr.Slot.Full {
			totalSize = 6
		}

		size := 0
		for _, b := range buf {
			if b == 0 || size == totalSize {
				break
			}
			size++
		}
		return int64(size), nil
	case TagCountedHashMap, TagCountedHashSet:
		if err := c.DB.Core.SeekTo(slotPtr.Slot.Value); err != nil {
			return 0, err
		}
		return readLong(c.DB.Core)
	default:
		return 0, ErrUnexpectedTag
	}
}

// CursorIterator - stack-based tree traversal

type iterLevel struct {
	position int64
	block    [SlotCount]Slot
	index    byte
}

type CursorIterator struct {
	cursor          *ReadCursor
	size            int64
	index           int64
	stack           []iterLevel
	nextCursorMaybe *ReadCursor // only used when iterating over hash maps
}

func newCursorIterator(unresolvedCursor *ReadCursor) (*CursorIterator, error) {
	cursor, err := unresolvedCursor.resolvedCursor()
	if err != nil {
		return nil, err
	}
	it := &CursorIterator{cursor: cursor}

	switch cursor.SlotPtr.Slot.Tag {
	case TagNone:
		it.size = 0
		it.index = 0
	case TagArrayList:
		position := cursor.SlotPtr.Slot.Value
		if err := cursor.DB.Core.SeekTo(position); err != nil {
			return nil, err
		}
		var headerBytes [ArrayListHeaderLength]byte
		if err := cursor.DB.Core.Read(headerBytes[:]); err != nil {
			return nil, err
		}
		header, err := ArrayListHeaderFromBytes(headerBytes[:])
		if err != nil {
			return nil, err
		}
		count, err := cursor.Count()
		if err != nil {
			return nil, err
		}
		it.size = count
		it.index = 0
		level, err := initIterStack(cursor, header.Ptr)
		if err != nil {
			return nil, err
		}
		it.stack = []iterLevel{level}
	case TagLinkedArrayList, TagSortedMap, TagSortedSet:
		// backed by a b-tree: read the header, then walk from the root node's
		// value/child slots (skipping its kind+num header)
		position := cursor.SlotPtr.Slot.Value
		if err := cursor.DB.Core.SeekTo(position); err != nil {
			return nil, err
		}
		var headerBytes [BTreeHeaderLength]byte
		if err := cursor.DB.Core.Read(headerBytes[:]); err != nil {
			return nil, err
		}
		header, err := BTreeHeaderFromBytes(headerBytes[:])
		if err != nil {
			return nil, err
		}
		count, err := cursor.Count()
		if err != nil {
			return nil, err
		}
		it.size = count
		it.index = 0
		level, err := initIterStack(cursor, header.RootPtr+BTreeNodeHeaderSize)
		if err != nil {
			return nil, err
		}
		it.stack = []iterLevel{level}
	case TagHashMap, TagHashSet:
		it.size = 0
		it.index = 0
		level, err := initIterStack(cursor, cursor.SlotPtr.Slot.Value)
		if err != nil {
			return nil, err
		}
		it.stack = []iterLevel{level}
	case TagCountedHashMap, TagCountedHashSet:
		it.size = 0
		it.index = 0
		level, err := initIterStack(cursor, cursor.SlotPtr.Slot.Value+8)
		if err != nil {
			return nil, err
		}
		it.stack = []iterLevel{level}
	default:
		return nil, ErrUnexpectedTag
	}

	return it, nil
}

// read a 16-slot index block (the iterable structures all use 9-byte slots in their
// index/node blocks)
func readSlotBlock(cursor *ReadCursor, position int64) ([SlotCount]Slot, error) {
	var block [SlotCount]Slot
	if err := cursor.DB.Core.SeekTo(position); err != nil {
		return block, err
	}
	indexBlockBytes := make([]byte, IndexBlockSize)
	if err := cursor.DB.Core.Read(indexBlockBytes); err != nil {
		return block, err
	}
	for i := 0; i < SlotCount; i++ {
		var sb [SlotLength]byte
		copy(sb[:], indexBlockBytes[i*SlotLength:i*SlotLength+SlotLength])
		block[i] = SlotFromBytes(sb)
	}
	return block, nil
}

func initIterStack(cursor *ReadCursor, position int64) (iterLevel, error) {
	block, err := readSlotBlock(cursor, position)
	if err != nil {
		return iterLevel{}, err
	}
	return iterLevel{position: position, block: block, index: 0}, nil
}

func (it *CursorIterator) nextInternal(nodeOffset int64) (*ReadCursor, error) {
	for len(it.stack) > 0 {
		level := &it.stack[len(it.stack)-1]
		if int(level.index) == len(level.block) {
			it.stack = it.stack[:len(it.stack)-1]
			if len(it.stack) > 0 {
				it.stack[len(it.stack)-1].index++
			}
			continue
		}

		nextSlot := level.block[level.index]
		if nextSlot.Tag == TagIndex {
			// the iterator pushes one stack level per tree level. the deepest
			// iterable structure is the hash trie (HashSize*8/BitCount levels) or
			// a b-tree; the array list's radix trie is shallower than both.
			if len(it.stack) >= max(int(it.cursor.DB.Header.HashSize)*8/BitCount, MaxBTreeDepth) {
				return nil, ErrIteratorStackOverflow
			}
			// nodeOffset skips a b-tree node's kind+num header
			nextPos := nextSlot.Value + nodeOffset
			block, err := readSlotBlock(it.cursor, nextPos)
			if err != nil {
				return nil, err
			}
			it.stack = append(it.stack, iterLevel{position: nextPos, block: block, index: 0})
			continue
		}

		level.index++
		if !nextSlot.Empty() {
			position := level.position + int64(level.index-1)*int64(SlotLength)
			return &ReadCursor{
				SlotPtr: SlotPointer{Position: &position, Slot: nextSlot},
				DB:      it.cursor.DB,
			}, nil
		}
	}
	return nil, nil
}

// All returns an iterator for range-over-func (Go 1.23+)

// iterators don't copy shared nodes, so their cursors must
// be read-only. this also prevents changes to sorted keys.
func (c *ReadCursor) All() iter.Seq2[*ReadCursor, error] {
	return func(yield func(*ReadCursor, error) bool) {
		it, err := newCursorIterator(c)
		if err != nil {
			yield(nil, err)
			return
		}

		switch it.cursor.SlotPtr.Slot.Tag {
		case TagNone:
			return
		case TagArrayList:
			for it.index < it.size {
				cursor, err := it.nextInternal(0)
				if err != nil {
					if !yield(nil, err) {
						return
					}
					return
				}
				it.index++
				if cursor != nil {
					if !yield(cursor, nil) {
						return
					}
				}
			}
		case TagLinkedArrayList, TagSortedMap, TagSortedSet:
			for it.index < it.size {
				// b-tree nodes have a kind+num header before their slots, so child
				// pointers are offset by BTreeNodeHeaderSize
				cursor, err := it.nextInternal(BTreeNodeHeaderSize)
				if err != nil {
					if !yield(nil, err) {
						return
					}
					return
				}
				it.index++
				if cursor != nil {
					if !yield(cursor, nil) {
						return
					}
				}
			}
		case TagHashMap, TagHashSet, TagCountedHashMap, TagCountedHashSet:
			for {
				cursor, err := it.nextInternal(0)
				if err != nil {
					if !yield(nil, err) {
						return
					}
					return
				}
				if cursor == nil {
					return
				}
				if !yield(cursor, nil) {
					return
				}
			}
		}
	}
}

// Sorted-map ranged iteration

func sortedRootPtr(cursor *ReadCursor) (int64, error) {
	switch cursor.SlotPtr.Slot.Tag {
	case TagSortedMap, TagSortedSet:
	default:
		return 0, ErrUnexpectedTag
	}
	if err := cursor.DB.Core.SeekTo(cursor.SlotPtr.Slot.Value); err != nil {
		return 0, err
	}
	var headerBytes [BTreeHeaderLength]byte
	if err := cursor.DB.Core.Read(headerBytes[:]); err != nil {
		return 0, err
	}
	header, err := BTreeHeaderFromBytes(headerBytes[:])
	if err != nil {
		return 0, err
	}
	return header.RootPtr, nil
}

func sortedStackFromIndex(cursor *ReadCursor, rootPtr int64, startIndex int64) ([]iterLevel, error) {
	var stack []iterLevel
	nodePtr := rootPtr
	rem := startIndex
	for range MaxBTreeDepth {
		node, err := cursor.DB.readSortedNode(nodePtr)
		if err != nil {
			return nil, err
		}
		position := nodePtr + BTreeNodeHeaderSize
		if node.Kind == BTreeKindLeaf {
			if rem >= int64(node.Num) {
				return nil, ErrInvalidBTreeNode
			}
			stack = append(stack, iterLevel{position: position, block: node.Entries, index: byte(rem)})
			return stack, nil
		}
		i := 0
		for i+1 < node.Num && rem >= node.Counts[i] {
			rem -= node.Counts[i]
			i++
		}
		stack = append(stack, iterLevel{position: position, block: node.Children, index: byte(i)})
		nodePtr = node.Children[i].Value
	}
	return nil, ErrInvalidBTreeNode
}

// descend the array-list radix trie to startIndex, pushing one iterLevel per
// tier with its index set to that tier's child slot. nextInternal then walks
// forward from there.
func arrayListStackFromIndex(cursor *ReadCursor, rootPtr int64, startIndex int64, shift byte) ([]iterLevel, error) {
	var stack []iterLevel
	pos := rootPtr
	sh := shift
	for {
		block, err := readSlotBlock(cursor, pos)
		if err != nil {
			return nil, err
		}
		i := (startIndex >> (int64(sh) * BitCount)) & Mask
		stack = append(stack, iterLevel{position: pos, block: block, index: byte(i)})
		if sh == 0 {
			return stack, nil
		}
		// every tier above the leaf is a populated index slot for any
		// startIndex < size, so this child always exists
		pos = block[i].Value
		sh--
	}
}

// descend the linked-array-list count b-tree to startIndex; the positional
// analog of sortedStackFromIndex (no separator keys).
func btreeStackFromIndex(cursor *ReadCursor, rootPtr int64, startIndex int64) ([]iterLevel, error) {
	var stack []iterLevel
	nodePtr := rootPtr
	rem := startIndex
	for range MaxBTreeDepth {
		node, err := cursor.DB.readBTreeNode(nodePtr)
		if err != nil {
			return nil, err
		}
		position := nodePtr + BTreeNodeHeaderSize
		if node.Kind == BTreeKindLeaf {
			if rem >= int64(node.Num) {
				return nil, ErrInvalidBTreeNode
			}
			stack = append(stack, iterLevel{position: position, block: node.Values, index: byte(rem)})
			return stack, nil
		}
		i := 0
		for i+1 < node.Num && rem >= node.Counts[i] {
			rem -= node.Counts[i]
			i++
		}
		stack = append(stack, iterLevel{position: position, block: node.Children, index: byte(i)})
		nodePtr = node.Children[i].Value
	}
	return nil, ErrInvalidBTreeNode
}

func sortedStackFromKey(cursor *ReadCursor, rootPtr int64, key []byte) ([]iterLevel, int64, error) {
	var stack []iterLevel
	nodePtr := rootPtr
	var before int64
	for range MaxBTreeDepth {
		node, err := cursor.DB.readSortedNode(nodePtr)
		if err != nil {
			return nil, 0, err
		}
		position := nodePtr + BTreeNodeHeaderSize
		if node.Kind == BTreeKindLeaf {
			li, _, err := cursor.DB.sortedLeafSearch(&node, key)
			if err != nil {
				return nil, 0, err
			}
			before += int64(li)
			stack = append(stack, iterLevel{position: position, block: node.Entries, index: byte(li)})
			return stack, before, nil
		}
		i, err := cursor.DB.sortedBranchSearch(&node, key)
		if err != nil {
			return nil, 0, err
		}
		for _, c := range node.Counts[:i] {
			before += c
		}
		stack = append(stack, iterLevel{position: position, block: node.Children, index: byte(i)})
		nodePtr = node.Children[i].Value
	}
	return nil, 0, ErrInvalidBTreeNode
}

// start a sorted-map iterator at the entry with rank startIndex (the count descent),
// iterating in key order from there. negative indexes count from the end.
func newSortedIterFromIndex(unresolvedCursor *ReadCursor, startIndex int64) (*CursorIterator, error) {
	cursor, err := unresolvedCursor.resolvedCursor()
	if err != nil {
		return nil, err
	}
	it := &CursorIterator{cursor: cursor}
	switch cursor.SlotPtr.Slot.Tag {
	case TagNone:
		// an unwritten map is none (like All()): yield nothing
		return it, nil
	case TagSortedMap, TagSortedSet:
	default:
		return nil, ErrUnexpectedTag
	}
	total, err := cursor.Count()
	if err != nil {
		return nil, err
	}
	idx, ok := resolveStartIndex(startIndex, total)
	if !ok {
		return it, nil
	}
	rootPtr, err := sortedRootPtr(cursor)
	if err != nil {
		return nil, err
	}
	stack, err := sortedStackFromIndex(cursor, rootPtr, idx)
	if err != nil {
		return nil, err
	}
	it.size = total
	it.index = idx
	it.stack = stack
	return it, nil
}

// resolveStartIndex resolves a possibly-negative start index against size to a
// 0-based rank. negatives count from the end (-1 is the last entry); anything
// out of range returns ok=false (yield nothing).
func resolveStartIndex(index int64, size int64) (int64, bool) {
	resolved := index
	if index < 0 {
		resolved = index + size
	}
	if resolved < 0 || resolved >= size {
		return 0, false
	}
	return resolved, true
}

// start an array-list iterator at startIndex, descending the radix trie straight
// to that index. negatives count from the end; out of range (or an unwritten
// list) yields nothing.
func newArrayListIterFromIndex(unresolvedCursor *ReadCursor, startIndex int64) (*CursorIterator, error) {
	cursor, err := unresolvedCursor.resolvedCursor()
	if err != nil {
		return nil, err
	}
	it := &CursorIterator{cursor: cursor}
	switch cursor.SlotPtr.Slot.Tag {
	case TagNone:
		// an unwritten list yields nothing
		return it, nil
	case TagArrayList:
	default:
		return nil, ErrUnexpectedTag
	}
	if err := cursor.DB.Core.SeekTo(cursor.SlotPtr.Slot.Value); err != nil {
		return nil, err
	}
	var headerBytes [ArrayListHeaderLength]byte
	if err := cursor.DB.Core.Read(headerBytes[:]); err != nil {
		return nil, err
	}
	header, err := ArrayListHeaderFromBytes(headerBytes[:])
	if err != nil {
		return nil, err
	}
	idx, ok := resolveStartIndex(startIndex, header.Size)
	if !ok {
		return it, nil
	}
	lastKey := header.Size - 1
	var shift byte
	if lastKey >= SlotCount {
		shift = byte(math.Log(float64(lastKey)) / math.Log(float64(SlotCount)))
	}
	stack, err := arrayListStackFromIndex(cursor, header.Ptr, idx, shift)
	if err != nil {
		return nil, err
	}
	it.size = header.Size
	it.index = idx
	it.stack = stack
	return it, nil
}

// start a linked-array-list iterator at startIndex, descending the
// count-augmented b-tree straight to that index. negatives count from the end.
func newLinkedArrayListIterFromIndex(unresolvedCursor *ReadCursor, startIndex int64) (*CursorIterator, error) {
	cursor, err := unresolvedCursor.resolvedCursor()
	if err != nil {
		return nil, err
	}
	it := &CursorIterator{cursor: cursor}
	switch cursor.SlotPtr.Slot.Tag {
	case TagNone:
		// an unwritten list yields nothing
		return it, nil
	case TagLinkedArrayList:
	default:
		return nil, ErrUnexpectedTag
	}
	if err := cursor.DB.Core.SeekTo(cursor.SlotPtr.Slot.Value); err != nil {
		return nil, err
	}
	var headerBytes [BTreeHeaderLength]byte
	if err := cursor.DB.Core.Read(headerBytes[:]); err != nil {
		return nil, err
	}
	header, err := BTreeHeaderFromBytes(headerBytes[:])
	if err != nil {
		return nil, err
	}
	idx, ok := resolveStartIndex(startIndex, header.Size)
	if !ok {
		return it, nil
	}
	stack, err := btreeStackFromIndex(cursor, header.RootPtr, idx)
	if err != nil {
		return nil, err
	}
	it.size = header.Size
	it.index = idx
	it.stack = stack
	return it, nil
}

// start a sorted-map iterator at the first entry with key >= startKey
func newSortedIterFromKey(unresolvedCursor *ReadCursor, startKey []byte) (*CursorIterator, error) {
	cursor, err := unresolvedCursor.resolvedCursor()
	if err != nil {
		return nil, err
	}
	it := &CursorIterator{cursor: cursor}
	switch cursor.SlotPtr.Slot.Tag {
	case TagNone:
		// an unwritten map yields nothing
		return it, nil
	case TagSortedMap, TagSortedSet:
	default:
		return nil, ErrUnexpectedTag
	}
	total, err := cursor.Count()
	if err != nil {
		return nil, err
	}
	rootPtr, err := sortedRootPtr(cursor)
	if err != nil {
		return nil, err
	}
	stack, before, err := sortedStackFromKey(cursor, rootPtr, startKey)
	if err != nil {
		return nil, err
	}
	it.size = total
	it.index = before
	it.stack = stack
	return it, nil
}

// iterSeqFrom drives a seeked iterator forward, using nodeOffset to skip a
// b-tree node's kind+num header (BTreeNodeHeaderSize) or 0 for the radix trie.
func iterSeqFrom(newIt func() (*CursorIterator, error), nodeOffset int64) iter.Seq2[*ReadCursor, error] {
	return func(yield func(*ReadCursor, error) bool) {
		it, err := newIt()
		if err != nil {
			yield(nil, err)
			return
		}
		for it.index < it.size {
			cursor, err := it.nextInternal(nodeOffset)
			if err != nil {
				yield(nil, err)
				return
			}
			it.index++
			if cursor != nil {
				if !yield(cursor, nil) {
					return
				}
			}
		}
	}
}

func sortedIterSeq(newIt func() (*CursorIterator, error)) iter.Seq2[*ReadCursor, error] {
	return iterSeqFrom(newIt, BTreeNodeHeaderSize)
}
