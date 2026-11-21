// Package storage keeps a broker's copy of the log on disk: one
// append-only file of checksummed records, plus in-memory indexes that are
// rebuilt from the file every time it is opened. Next to the log it keeps
// the broker's saved epoch in a small file of its own.
//
// Each record is stored as one frame:
//
//	length (4 B, big-endian) | CRC-32 IEEE of body (4 B) | body = JSON(timber.Record)
//
// A crash in the middle of a write leaves at most one half-written frame at
// the end of the file. Open detects it (cut short, or bad checksum) and
// truncates it away. Any other damage is reported as an error, because the
// failure model does not tolerate it and silently dropping records after it
// could lose committed data.
package storage

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	"p3/timber"
)

const (
	logName    = "log"   // the log file inside a broker's data directory
	epochName  = "epoch" // the saved epoch file, next to the log
	headerSize = 8       // length + checksum
)

// Log is a broker's durable copy of the records. It is safe for concurrent
// use.
//
// Only the records themselves are on disk. The two indexes, offsets and
// topics, live in memory, and Open rebuilds them by reading the file.
type Log struct {
	// mu protects every field below. Get and the length queries share it;
	// Append holds it exclusively, through fsync, so a Get may wait for
	// one fsync.
	mu sync.RWMutex

	// dir is the data directory holding the log and epoch files.
	dir string

	// fileHandle is the log file. Records are added at its end, and only
	// TruncateFrom removes them.
	fileHandle *os.File

	// epoch is the saved epoch, as last written by SaveEpoch.
	epoch uint64

	// size is the byte offset just past the last complete record. Append
	// writes the next record there, and Get uses it as the end of the last
	// record.
	size int64

	// offsets finds a record in the file by its global position: record
	// pos starts at byte offsets[pos] and ends where the next record
	// starts. len(offsets) is the number of records, so it is also the
	// next global position.
	offsets []int64

	// topics maps a topic number to a global position: topics["orders"][7]
	// is the global position of orders#7. Readers ask by topic number, so
	// this lets the broker find a record without scanning the file.
	// len(topics[t]) is the next number for topic t.
	topics map[string][]uint64

	// err records a failed write or fsync. After one, the file's contents
	// are uncertain, so every later Append returns err instead of writing.
	err error
}

// Open opens the log in dir, creating dir and the log if needed. It reads
// every record to rebuild the indexes and truncates a half-written last
// record. It also loads the saved epoch, which is 0 if none was saved.
func Open(dir string) (*Log, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	epoch, err := loadEpoch(dir)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, logName), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	l := &Log{dir: dir, fileHandle: f, epoch: epoch, topics: map[string][]uint64{}}
	if err := l.recover(dir); err != nil {
		f.Close()
		return nil, err
	}
	return l, nil
}

// recover brings a freshly opened log back to the state it was in before
// the broker stopped. It reads the file from the start, rebuilds offsets
// and topics from the complete records, and cuts off a half-written last
// record left by a crash. It returns an error if a record is damaged
// anywhere but the end, or is numbered out of order.
func (l *Log) recover(dir string) error {
	// Read every complete record in order. Each one must carry the next
	// global position and the next number in its topic, exactly as Append
	// requires; a mismatch means the file is not one this package wrote.
	var err error
	l.size, err = scan(l.fileHandle, func(rec timber.Record, off int64) error {
		if err := l.check(rec, 0, 0); err != nil {
			return fmt.Errorf("storage: record at offset %d: %w", off, err)
		}
		l.index(rec, off)
		return nil
	})
	if err != nil {
		return err
	}

	// scan stopped at the end of the last complete record. Any bytes past
	// that are a record the crash cut short. Remove them, and fsync so the
	// removal itself survives another crash, before the next Append writes
	// at l.size.
	st, err := l.fileHandle.Stat()
	if err != nil {
		return err
	}
	if st.Size() > l.size {
		if err := l.fileHandle.Truncate(l.size); err != nil {
			return err
		}
		if err := l.fileHandle.Sync(); err != nil {
			return err
		}
	}

	// fsync on the file does not save its name in the directory. If Open
	// just created the file, a crash could lose the whole log, so fsync
	// the directory too. On an existing log there is nothing new to save,
	// so it returns quickly.
	return syncDir(dir)
}

// Append stores recs at the end of the log and returns once they are on
// disk. Each record must carry the next global position and the next
// number in its topic; otherwise Append stores nothing and returns an
// error.
//
// After a failed write or fsync the file's contents are unknown (a failed
// fsync may drop the written pages), so every later Append fails too. The
// broker must restart and recover from disk.
func (l *Log) Append(recs []timber.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return l.err
	}
	if len(recs) == 0 {
		return nil
	}

	var buf []byte
	offs := make([]int64, len(recs))
	inBatch := map[string]uint64{} // records per topic earlier in recs
	for i, rec := range recs {
		if err := l.check(rec, uint64(i), inBatch[rec.Topic]); err != nil {
			return fmt.Errorf("storage: append: %w", err)
		}
		inBatch[rec.Topic]++
		offs[i] = l.size + int64(len(buf))
		var err error
		if buf, err = appendFrame(buf, rec); err != nil {
			return err
		}
	}

	if _, err := l.fileHandle.WriteAt(buf, l.size); err != nil {
		l.err = fmt.Errorf("storage: write failed, log unusable until restart: %w", err)
		return l.err
	}
	if err := l.fileHandle.Sync(); err != nil {
		l.err = fmt.Errorf("storage: fsync failed, log unusable until restart: %w", err)
		return l.err
	}
	for i, rec := range recs {
		l.index(rec, offs[i])
	}
	l.size += int64(len(buf))
	return nil
}

// TruncateFrom removes the records at global position pos and after, and
// returns once the shorter log is on disk. Repair uses it to drop a tail
// that differs from the leader's. A pos at or past the end removes
// nothing. A failed truncate or fsync makes the log unusable, as in
// Append.
func (l *Log) TruncateFrom(pos uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return l.err
	}
	if pos >= uint64(len(l.offsets)) {
		return nil
	}
	size := l.offsets[pos]
	if err := l.fileHandle.Truncate(size); err != nil {
		l.err = fmt.Errorf("storage: truncate failed, log unusable until restart: %w", err)
		return l.err
	}
	if err := l.fileHandle.Sync(); err != nil {
		l.err = fmt.Errorf("storage: fsync failed, log unusable until restart: %w", err)
		return l.err
	}
	l.size = size
	l.offsets = l.offsets[:pos]
	for topic, positions := range l.topics {
		// positions is sorted, so everything from the first one at or past
		// pos goes.
		keep, _ := slices.BinarySearch(positions, pos)
		l.topics[topic] = positions[:keep]
	}
	return nil
}

// Epoch returns the saved epoch.
func (l *Log) Epoch() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.epoch
}

// SaveEpoch replaces the saved epoch with e and returns once it is on
// disk. If it fails, Epoch still returns the old value, but the file may
// hold either one.
func (l *Log) SaveEpoch(e uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := WriteFileAtomic(l.dir, epochName, []byte(fmt.Sprintln(e))); err != nil {
		return err
	}
	l.epoch = e
	return nil
}

// WriteFileAtomic replaces the file name in dir with data and returns once
// it is on disk. The new file is written beside the old one and renamed
// over it, so a crash leaves either the old contents or the new ones,
// never a mix.
func WriteFileAtomic(dir, name string, data []byte) error {
	tmp := filepath.Join(dir, name+".tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, name)); err != nil {
		return err
	}
	// Like a new file's name, the rename is only durable once the
	// directory is fsynced.
	return syncDir(dir)
}

// loadEpoch reads the epoch file in dir. A missing file means no epoch was
// ever saved, which reads as 0.
func loadEpoch(dir string) (uint64, error) {
	b, err := os.ReadFile(filepath.Join(dir, epochName))
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	e, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("storage: bad epoch file: %w", err)
	}
	return e, nil
}

// Get returns the record at global position pos.
func (l *Log) Get(pos uint64) (timber.Record, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if pos >= uint64(len(l.offsets)) {
		return timber.Record{}, fmt.Errorf("storage: position %d out of range (log has %d)", pos, len(l.offsets))
	}
	start, end := l.offsets[pos], l.size
	if pos+1 < uint64(len(l.offsets)) {
		end = l.offsets[pos+1]
	}
	frame := make([]byte, end-start)
	if _, err := l.fileHandle.ReadAt(frame, start); err != nil {
		return timber.Record{}, err
	}
	return decode(frame)
}

// Len returns the number of records, which is also the next global
// position.
func (l *Log) Len() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return uint64(len(l.offsets))
}

// TopicLen returns the number of records in topic, which is also its next
// topic number. An unknown topic has none.
func (l *Log) TopicLen(topic string) uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return uint64(len(l.topics[topic]))
}

// TopicPos returns the global position of topic record #n, and false if
// there is no such record yet.
func (l *Log) TopicPos(topic string, n uint64) (uint64, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	positions := l.topics[topic]
	if n >= uint64(len(positions)) {
		return 0, false
	}
	return positions[n], true
}

// Close closes the log file.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.fileHandle.Close()
}

// ReadAll returns the records in dir's log without changing the file, for
// tools and tests that inspect a broker's data, even while it runs. Like
// Open, it stops before a half-written last record. A missing log reads
// as empty.
func ReadAll(dir string) ([]timber.Record, error) {
	f, err := os.Open(filepath.Join(dir, logName))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var recs []timber.Record
	_, err = scan(f, func(rec timber.Record, _ int64) error {
		recs = append(recs, rec)
		return nil
	})
	return recs, err
}

// check returns an error unless rec comes next: its global position
// follows the log plus the i records before it in the batch, and its topic
// number follows the topic plus the inBatch records of the same topic
// before it in the batch.
func (l *Log) check(rec timber.Record, i, inBatch uint64) error {
	if want := uint64(len(l.offsets)) + i; rec.GlobalPos != want {
		return fmt.Errorf("global position %d, want %d", rec.GlobalPos, want)
	}
	if want := uint64(len(l.topics[rec.Topic])) + inBatch; rec.TopicNum != want {
		return fmt.Errorf("%s#%d, want %s#%d", rec.Topic, rec.TopicNum, rec.Topic, want)
	}
	return nil
}

// index adds rec, which starts at byte off in the file, to offsets and
// topics so Get and TopicPos can find it. The caller must have checked
// that rec comes next and, in Append, that it is already on disk.
func (l *Log) index(rec timber.Record, off int64) {
	l.offsets = append(l.offsets, off)
	l.topics[rec.Topic] = append(l.topics[rec.Topic], rec.GlobalPos)
}

// scan reads the frames of f in order, calling fn for each valid one, and
// returns the offset just past the last valid frame.
//
// It stops without error at a half-written last record: a frame cut short
// by the end of the file, or a complete frame with a bad checksum that
// ends exactly at the end of the file. A bad frame with more data after it
// is damage in the middle of the file, and scan returns an error.
func scan(f *os.File, fn func(rec timber.Record, off int64) error) (int64, error) {
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	size := st.Size()
	r := bufio.NewReader(io.NewSectionReader(f, 0, size))
	var off int64
	for {
		var hdr [headerSize]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return off, nil // clean end, or a header cut short
			}
			return 0, err
		}
		end := off + headerSize + int64(binary.BigEndian.Uint32(hdr[:4]))
		if end > size {
			return off, nil // body cut short
		}
		frame := make([]byte, end-off)
		copy(frame, hdr[:])
		if _, err := io.ReadFull(r, frame[headerSize:]); err != nil {
			return 0, err
		}
		rec, err := decode(frame)
		if err != nil {
			if end == size {
				return off, nil // half-written last record
			}
			return 0, fmt.Errorf("storage: corrupt record at offset %d: %w", off, err)
		}
		if err := fn(rec, off); err != nil {
			return 0, err
		}
		off = end
	}
}

// appendFrame encodes rec as one frame (length, checksum, JSON body) and
// adds it to the end of buf. Append uses it to build a whole batch in
// memory, so the batch reaches the file in a single write.
func appendFrame(buf []byte, rec timber.Record) ([]byte, error) {
	body, err := json.Marshal(rec)
	if err != nil {
		return nil, fmt.Errorf("storage: marshal record: %w", err)
	}
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(body)))
	buf = binary.BigEndian.AppendUint32(buf, crc32.ChecksumIEEE(body))
	return append(buf, body...), nil
}

// decode checks a whole frame's checksum and decodes its record.
func decode(frame []byte) (timber.Record, error) {
	var rec timber.Record
	body := frame[headerSize:]
	if len(body) == 0 || binary.BigEndian.Uint32(frame[4:headerSize]) != crc32.ChecksumIEEE(body) {
		return rec, errors.New("bad checksum")
	}
	if err := json.Unmarshal(body, &rec); err != nil {
		return rec, fmt.Errorf("bad record: %w", err)
	}
	return rec, nil
}

// syncDir fsyncs the directory dir, which makes the names of files created
// in it survive a crash. Fsyncing a file saves its contents, not its name.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
