package diskqueue

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"sync"
	"time"
)

// logging stuff copied from github.com/nsqio/nsq/internal/lg

type LogLevel int

const (
	DEBUG = LogLevel(1)
	INFO  = LogLevel(2)
	WARN  = LogLevel(3)
	ERROR = LogLevel(4)
	FATAL = LogLevel(5)
)

type AppLogFunc func(lvl LogLevel, f string, args ...interface{})

func (l LogLevel) String() string {
	switch l {
	case 1:
		return "DEBUG"
	case 2:
		return "INFO"
	case 3:
		return "WARNING"
	case 4:
		return "ERROR"
	case 5:
		return "FATAL"
	}
	panic("invalid LogLevel")
}

type Interface interface {
	Put([]byte) error
	ReadChan() <-chan []byte // this is expected to be an *unbuffered* channel
	PeekChan() <-chan []byte // this is expected to be an *unbuffered* channel
	Close() error
	Delete() error
	Depth() int64
	Empty() error
}

// we retry every retryInterval when we can't open something, and give up
// on a data file after maxOpenRetries
var (
	retryInterval  = time.Second
	maxOpenRetries = 60
)

// diskQueue implements a filesystem backed FIFO queue
//
// a few rules keep us from losing messages:
//
//   - on restart we continue after the last data file, because the metadata is
//     often older than that
//   - only the reader decides where a file ends, by reading until EOF
//   - we persist metadata before removing the files it used to refer to
//   - after a failed write or fsync we never write to that file again
type diskQueue struct {
	// 64bit atomic vars need to be first for proper alignment on 32bit platforms

	// run-time state (also persisted to disk)
	readPos      int64
	writePos     int64
	readFileNum  int64
	writeFileNum int64
	depth        int64

	sync.RWMutex

	// instantiation time metadata
	name            string
	dataPath        string
	maxBytesPerFile int64 // cannot change once created
	minMsgSize      int32
	maxMsgSize      int32
	syncEvery       int64         // number of writes per fsync
	syncTimeout     time.Duration // duration of time per fsync
	exitFlag        int32
	needSync        bool
	loadErr         error // non-nil until we can load our state from disk

	// keeps track of the position where we have read
	// (but not yet sent over readChan)
	nextReadPos int64

	// the oldest data file we haven't removed yet
	removeFileNum int64

	readFile  *os.File
	writeFile *os.File
	reader    *bufio.Reader
	writeBuf  bytes.Buffer

	// exposed via ReadChan()
	readChan chan []byte

	// exposed via PeekChan()
	peekChan chan []byte

	// internal channels
	depthChan         chan int64
	writeChan         chan []byte
	writeResponseChan chan error
	emptyChan         chan int
	emptyResponseChan chan error
	exitChan          chan int
	exitSyncChan      chan int

	logf AppLogFunc
}

// New instantiates an instance of diskQueue, retrieving metadata
// from the filesystem and starting the read ahead goroutine
//
// A nil logf logs to slog.Default()
func New(name string, dataPath string, maxBytesPerFile int64,
	minMsgSize int32, maxMsgSize int32,
	syncEvery int64, syncTimeout time.Duration, logf AppLogFunc) Interface {
	if logf == nil {
		logf = defaultLogFunc
	}

	d := diskQueue{
		name:              name,
		dataPath:          dataPath,
		maxBytesPerFile:   maxBytesPerFile,
		minMsgSize:        minMsgSize,
		maxMsgSize:        maxMsgSize,
		readChan:          make(chan []byte),
		peekChan:          make(chan []byte),
		depthChan:         make(chan int64),
		writeChan:         make(chan []byte),
		writeResponseChan: make(chan error),
		emptyChan:         make(chan int),
		emptyResponseChan: make(chan error),
		exitChan:          make(chan int),
		exitSyncChan:      make(chan int),
		syncEvery:         syncEvery,
		syncTimeout:       syncTimeout,
		logf:              logf,
	}

	// no need to lock here, nothing else could possibly be touching this instance
	d.load()

	go d.ioLoop()
	return &d
}

// Depth returns the depth of the queue
func (d *diskQueue) Depth() int64 {
	depth, ok := <-d.depthChan
	if !ok {
		// ioLoop exited
		depth = d.depth
	}
	return depth
}

// ReadChan returns the receive-only []byte channel for reading data
func (d *diskQueue) ReadChan() <-chan []byte {
	return d.readChan
}

func (d *diskQueue) PeekChan() <-chan []byte {
	return d.peekChan
}

// Put writes a []byte to the queue
func (d *diskQueue) Put(data []byte) error {
	d.RLock()
	defer d.RUnlock()

	if d.exitFlag == 1 {
		return errors.New("exiting")
	}

	d.writeChan <- data
	return <-d.writeResponseChan
}

// Close cleans up the queue and persists metadata
func (d *diskQueue) Close() error {
	return d.exit(false)
}

// Delete closes the queue and removes its files
func (d *diskQueue) Delete() error {
	return d.exit(true)
}

func (d *diskQueue) exit(deleted bool) error {
	d.Lock()
	defer d.Unlock()

	d.exitFlag = 1

	if deleted {
		d.logf(INFO, "DISKQUEUE(%s): deleting", d.name)
	} else {
		d.logf(INFO, "DISKQUEUE(%s): closing", d.name)
	}

	close(d.exitChan)
	// ensure that ioLoop has exited
	<-d.exitSyncChan

	close(d.depthChan)

	var err error
	if !deleted {
		err = d.sync()
	}
	d.closeReadFile()
	d.closeWriteFile()
	if deleted {
		err = d.deleteAllFiles()
	}
	return err
}

// Empty destructively clears out any pending data in the queue
// by fast forwarding read positions and removing intermediate files
func (d *diskQueue) Empty() error {
	d.RLock()
	defer d.RUnlock()

	if d.exitFlag == 1 {
		return errors.New("exiting")
	}

	d.logf(INFO, "DISKQUEUE(%s): emptying", d.name)

	d.emptyChan <- 1
	return <-d.emptyResponseChan
}

// empty skips past everything we've written, sync then removes the files
func (d *diskQueue) empty() error {
	if d.loadErr != nil {
		return d.loadErr
	}

	d.closeReadFile()
	d.endWriteFile()
	if d.removeFileNum == d.writeFileNum {
		return nil
	}

	d.readFileNum = d.writeFileNum
	d.readPos = 0
	d.nextReadPos = 0
	d.depth = 0

	d.needSync = true
	err := d.sync()
	if err == nil && d.removeFileNum < d.readFileNum {
		err = errors.New("failed to remove data files")
	}
	return err
}

func (d *diskQueue) deleteAllFiles() error {
	if d.loadErr != nil {
		return d.loadErr
	}

	// metadata goes last, so that we know where we were if this fails
	for ; d.removeFileNum <= d.writeFileNum; d.removeFileNum++ {
		err := os.Remove(d.fileName(d.removeFileNum))
		if err != nil && !os.IsNotExist(err) {
			d.logf(ERROR, "DISKQUEUE(%s) failed to remove data file - %s", d.name, err)
			return err
		}
	}

	err := os.Remove(d.metaDataFileName())
	if err != nil && !os.IsNotExist(err) {
		d.logf(ERROR, "DISKQUEUE(%s) failed to remove metadata file - %s", d.name, err)
		return err
	}
	return nil
}

func (d *diskQueue) closeReadFile() {
	if d.readFile != nil {
		d.readFile.Close()
		d.readFile = nil
	}
}

func (d *diskQueue) closeWriteFile() {
	if d.writeFile != nil {
		d.writeFile.Close()
		d.writeFile = nil
	}
}

// endWriteFile closes writeFile so that the next write goes to a new file
func (d *diskQueue) endWriteFile() {
	d.closeWriteFile()
	if d.writePos > 0 {
		d.writeFileNum++
		d.writePos = 0
	}
}

// openError means we couldn't open a file, which doesn't mean it's corrupt
type openError struct{ error }

// readOne performs a low level filesystem read for a single []byte,
// it returns io.EOF when there's nothing left in the file
func (d *diskQueue) readOne() ([]byte, error) {
	if d.readFile == nil {
		curFileName := d.fileName(d.readFileNum)
		f, err := os.OpenFile(curFileName, os.O_RDONLY, 0600)
		if err != nil {
			if os.IsNotExist(err) {
				return nil, err
			}
			return nil, openError{err}
		}

		d.logf(INFO, "DISKQUEUE(%s): readOne() opened %s", d.name, curFileName)

		if d.readPos > 0 {
			_, err = f.Seek(d.readPos, 0)
			if err != nil {
				f.Close()
				return nil, openError{err}
			}
		}

		d.readFile = f
		d.reader = bufio.NewReader(f)
	}

	readBuf, err := d.readMessage(d.reader)
	if err != nil {
		d.closeReadFile()
		return nil, err
	}

	// we only advance nextReadPos because we have not yet sent this to consumers
	// (where readPos will actually be advanced)
	d.nextReadPos = d.readPos + int64(4+len(readBuf))
	return readBuf, nil
}

func (d *diskQueue) readMessage(r io.Reader) ([]byte, error) {
	var msgSize int32
	err := binary.Read(r, binary.BigEndian, &msgSize)
	if err != nil {
		return nil, err
	}

	if msgSize < d.minMsgSize || msgSize > d.maxMsgSize {
		// this file is corrupt and we have no reasonable guarantee on
		// where a new message should begin
		return nil, fmt.Errorf("invalid message read size (%d)", msgSize)
	}

	readBuf := make([]byte, msgSize)
	_, err = io.ReadFull(r, readBuf)
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return readBuf, err
}

// writeOne performs a low level filesystem write for a single []byte
// while advancing write positions and rolling files, if necessary
func (d *diskQueue) writeOne(data []byte) error {
	var err error

	if d.loadErr != nil {
		return d.loadErr
	}

	dataLen := int32(len(data))
	totalBytes := int64(4 + dataLen)

	if dataLen < d.minMsgSize || dataLen > d.maxMsgSize {
		return fmt.Errorf("invalid message write size (%d) minMsgSize=%d maxMsgSize=%d", dataLen, d.minMsgSize, d.maxMsgSize)
	}

	// will not wrap-around if maxBytesPerFile + maxMsgSize < Int64Max
	if d.writePos > 0 && d.writePos+totalBytes > d.maxBytesPerFile {
		// sync every time we start writing to a new file
		d.trySync()
		d.endWriteFile()
	}

	if d.writeFile == nil {
		// never write over an existing file, it might have messages that the
		// metadata doesn't know about
		for d.writePos == 0 && fileSize(d.fileName(d.writeFileNum)) > 0 {
			d.recoverFile(d.writeFileNum, 0)
			d.writeFileNum++
		}

		curFileName := d.fileName(d.writeFileNum)
		f, err := os.OpenFile(curFileName, os.O_RDWR|os.O_CREATE, 0600)
		if err != nil {
			d.endWriteFile()
			return err
		}

		d.logf(INFO, "DISKQUEUE(%s): writeOne() opened %s", d.name, curFileName)

		if d.writePos > 0 {
			_, err = f.Seek(d.writePos, 0)
			if err != nil {
				f.Close()
				d.endWriteFile()
				return err
			}
		}
		d.writeFile = f
	}

	d.writeBuf.Reset()
	err = binary.Write(&d.writeBuf, binary.BigEndian, dataLen)
	if err != nil {
		return err
	}

	_, err = d.writeBuf.Write(data)
	if err != nil {
		return err
	}

	// only write to the file once
	_, err = d.writeFile.Write(d.writeBuf.Bytes())
	if err != nil {
		// don't leave part of a message behind
		d.writeFile.Truncate(d.writePos)
		d.trySync()
		d.endWriteFile()
		return err
	}

	d.writePos += totalBytes
	d.depth += 1

	return err
}

// trySync logs a failed sync and leaves it pending for ioLoop to retry
func (d *diskQueue) trySync() {
	d.needSync = true
	err := d.sync()
	if err != nil {
		d.logf(ERROR, "DISKQUEUE(%s) failed to sync - %s", d.name, err)
	}
}

// sync fsyncs the current writeFile, persists metadata, and removes
// consumed files
func (d *diskQueue) sync() error {
	if d.loadErr != nil {
		return d.loadErr
	}

	if d.writeFile != nil {
		err := d.writeFile.Sync()
		if err != nil {
			// retrying can succeed without having written the data, so don't
			// use this file again
			d.endWriteFile()
			return err
		}
	}

	err := d.persistMetaData()
	if err != nil && d.removeFileNum < d.readFileNum {
		// the disk might be full, and we can't remove consumed files before
		// persisting metadata, but we can free up their space
		for i := d.removeFileNum; i < d.readFileNum; i++ {
			os.Truncate(d.fileName(i), 0)
		}
		err = d.persistMetaData()
	}
	if err != nil {
		return err
	}

	for ; d.removeFileNum < d.readFileNum; d.removeFileNum++ {
		err = os.Remove(d.fileName(d.removeFileNum))
		if err != nil && !os.IsNotExist(err) {
			// we'll try again on the next sync
			d.logf(ERROR, "DISKQUEUE(%s) failed to remove data file - %s", d.name, err)
			break
		}
	}

	d.needSync = false
	return nil
}

func (d *diskQueue) load() {
	d.loadErr = d.retrieveMetaData()
	if d.loadErr != nil {
		d.logf(ERROR, "DISKQUEUE(%s) failed to retrieveMetaData - %s", d.name, d.loadErr)
	}
}

// retrieveMetaData initializes state from the filesystem
func (d *diskQueue) retrieveMetaData() error {
	last := int64(-1)
	metaErr := d.readMetaData()
	if metaErr != nil {
		first, l, err := d.findFiles()
		if err != nil {
			return err
		}
		last = l
		d.depth = 0
		d.readFileNum, d.readPos = first, 0
		d.writeFileNum, d.writePos = first, 0
	}
	d.recoverFiles(last)

	if metaErr != nil && !os.IsNotExist(metaErr) {
		d.logf(ERROR, "DISKQUEUE(%s) failed to read metadata, rebuilt from the data files - %s", d.name, metaErr)
		// otherwise we might be able to read the old metadata next time
		return d.persistMetaData()
	}
	return nil
}

func (d *diskQueue) readMetaData() error {
	f, err := os.OpenFile(d.metaDataFileName(), os.O_RDONLY, 0600)
	if err != nil {
		return err
	}
	defer f.Close()

	// a truncated file must not leave a partial position behind
	var depth, readFileNum, readPos, writeFileNum, writePos int64
	_, err = fmt.Fscanf(f, "%d\n%d,%d\n%d,%d\n",
		&depth,
		&readFileNum, &readPos,
		&writeFileNum, &writePos)
	if err != nil {
		return err
	}
	d.depth = depth
	d.readFileNum, d.readPos = readFileNum, readPos
	d.writeFileNum, d.writePos = writeFileNum, writePos
	return nil
}

// findFiles returns the first data file and the last number in use, for when
// we have no metadata (without data files, first is the next unused number)
func (d *diskQueue) findFiles() (first int64, last int64, err error) {
	dir, metaName := path.Split(d.metaDataFileName())
	prefix := strings.TrimSuffix(metaName, "meta.dat")

	first, last = -1, -1
	f, err := os.OpenFile(path.Clean(dir), os.O_RDONLY, 0600)
	if os.IsNotExist(err) {
		return 0, -1, nil
	}
	if err != nil {
		return first, last, err
	}
	defer f.Close()
	names, err := f.Readdirnames(-1)
	if err != nil {
		return first, last, err
	}

	for _, name := range names {
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		var n int64
		fmt.Sscanf(name[len(prefix):], "%d", &n)
		dataName := path.Base(d.fileName(n))
		if name != dataName && name != dataName+".bad" {
			continue // metadata, or another queue with a similar name
		}
		if n > last {
			last = n
		}
		if name == dataName && (first < 0 || n < first) {
			first = n
		}
	}
	if first < 0 {
		first = last + 1
	}
	return first, last, nil
}

// recoverFiles catches up with the data files, which are newer than the
// metadata if we didn't exit cleanly
func (d *diskQueue) recoverFiles(last int64) {
	// we might not have gotten to removing these
	d.removeFileNum = d.readFileNum
	for d.removeFileNum > 0 && d.fileNumUsed(d.removeFileNum-1) {
		d.removeFileNum--
	}

	// older versions can leave the reader one file ahead of the writer
	if d.readFileNum > d.writeFileNum {
		d.writeFileNum = d.readFileNum
		d.writePos = 0
	}

	size := fileSize(d.fileName(d.writeFileNum))
	if size < 0 {
		size = 0
	}
	if last < d.writeFileNum {
		last = d.writeFileNum
	}
	for d.fileNumUsed(last + 1) {
		last++
	}

	if last > d.writeFileNum || size != d.writePos ||
		(d.readFileNum == d.writeFileNum && d.readPos > d.writePos) {
		d.logf(WARN, "DISKQUEUE(%s) metadata is behind the data files, continuing in a new file", d.name)
		for ; d.writeFileNum <= last; d.writeFileNum++ {
			d.recoverFile(d.writeFileNum, d.writePos)
			d.writePos = 0
		}
		d.needSync = true
	}
	d.nextReadPos = d.readPos
}

// recoverFile adds messages that the metadata doesn't know about to depth
func (d *diskQueue) recoverFile(fileNum int64, pos int64) {
	f, err := os.OpenFile(d.fileName(fileNum), os.O_RDWR, 0600)
	if err != nil {
		if !os.IsNotExist(err) {
			d.logf(ERROR, "DISKQUEUE(%s) failed to recover data file - %s", d.name, err)
		}
		return
	}
	defer f.Close()

	// we might have been killed before we could
	err = f.Sync()
	if err != nil {
		d.logf(ERROR, "DISKQUEUE(%s) failed to sync - %s", d.name, err)
	}

	_, err = f.Seek(pos, 0)
	if err != nil {
		return
	}
	r := bufio.NewReader(f)
	for {
		_, err = d.readMessage(r)
		if err != nil {
			return
		}
		d.depth++
	}
}

// fileNumUsed includes .bad files, we don't want to reuse their number
func (d *diskQueue) fileNumUsed(fileNum int64) bool {
	fn := d.fileName(fileNum)
	return fileSize(fn) >= 0 || fileSize(fn+".bad") >= 0
}

func fileSize(fileName string) int64 {
	fi, err := os.Stat(fileName)
	if err != nil {
		return -1
	}
	return fi.Size()
}

// persistMetaData atomically writes state to the filesystem
func (d *diskQueue) persistMetaData() error {
	var f *os.File
	var err error

	fileName := d.metaDataFileName()
	tmpFileName := fileName + ".tmp"

	// write to tmp file
	f, err = os.OpenFile(tmpFileName, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}

	_, err = fmt.Fprintf(f, "%d\n%d,%d\n%d,%d\n",
		d.depth,
		d.readFileNum, d.readPos,
		d.writeFileNum, d.writePos)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		// atomically rename
		err = os.Rename(tmpFileName, fileName)
	}
	if err != nil {
		os.Remove(tmpFileName)
	}
	return err
}

func (d *diskQueue) metaDataFileName() string {
	return fmt.Sprintf(path.Join(d.dataPath, "%s.diskqueue.meta.dat"), d.name)
}

func (d *diskQueue) fileName(fileNum int64) string {
	return fmt.Sprintf(path.Join(d.dataPath, "%s.diskqueue.%06d.dat"), d.name, fileNum)
}

// nextReadFile moves on to the next file after readOne returned err, or
// returns false if we should retry the current one
func (d *diskQueue) nextReadFile(err error, retries int) bool {
	// the writer has moved on and we've read everything
	consumed := err == io.EOF && d.readFileNum < d.writeFileNum

	if !consumed {
		d.logf(ERROR, "DISKQUEUE(%s) reading at %d of %s - %s",
			d.name, d.readPos, d.fileName(d.readFileNum), err)

		if _, ok := err.(openError); ok {
			// if we can't persist metadata either then it's not just this file,
			// and we wouldn't be able to open the next one
			if retries < maxOpenRetries || d.sync() != nil {
				return false
			}
		}

		if d.readFileNum == d.writeFileNum {
			// if you can't properly read from the current write file it's safe to
			// assume that something is fucked and we should skip the current file too
			d.endWriteFile()
		}

		badFn := d.fileName(d.readFileNum)
		badRenameFn := badFn + ".bad"

		d.logf(WARN,
			"DISKQUEUE(%s) jump to next file and saving bad file as %s",
			d.name, badRenameFn)

		err = os.Rename(badFn, badRenameFn)
		if err != nil {
			d.logf(ERROR,
				"DISKQUEUE(%s) failed to rename bad diskqueue file %s to %s - %s",
				d.name, badFn, badRenameFn, err)
			if !os.IsNotExist(err) {
				return false
			}
		}
	}

	d.readFileNum++
	d.readPos = 0
	d.nextReadPos = 0

	// sync every time we start reading from a new file
	d.needSync = true
	return true
}

// ioLoop provides the backend for exposing a go channel (via ReadChan())
// in support of multiple concurrent queue consumers
//
// it works by looping and branching based on whether or not the queue has data
// to read and blocking until data is either read or written over the appropriate
// go channels
//
// conveniently this also means that we're asynchronously reading from the filesystem
func (d *diskQueue) ioLoop() {
	var dataRead []byte
	var err error
	var count int64
	var r chan []byte
	var p chan []byte
	var retries int
	var retryChan <-chan time.Time // non-nil while we're waiting to retry

	syncTicker := time.NewTicker(d.syncTimeout)

	for {
		if d.loadErr != nil && retryChan == nil {
			d.load()
			if d.loadErr != nil {
				retryChan = time.After(retryInterval)
			}
		}

		// dont sync all the time :)
		if count == d.syncEvery {
			d.needSync = true
		}

		if d.needSync {
			err = d.sync()
			if err != nil {
				d.logf(ERROR, "DISKQUEUE(%s) failed to sync - %s", d.name, err)
			}
			count = 0
		}

		r = nil
		p = nil
		if d.readFileNum < d.writeFileNum || d.readPos < d.writePos {
			if d.nextReadPos == d.readPos && retryChan == nil {
				dataRead, err = d.readOne()
				if err != nil {
					if d.nextReadFile(err, retries) {
						retries = 0
					} else {
						retries++
						retryChan = time.After(retryInterval)
					}
					continue
				}
				retries = 0
			}
			if d.nextReadPos > d.readPos {
				r = d.readChan
				p = d.peekChan
			}
		} else if d.depth != 0 {
			d.logf(ERROR, "DISKQUEUE(%s) depth is %d at the tail, resetting to 0", d.name, d.depth)
			d.depth = 0
			d.needSync = true
			continue
		}

		select {
		// the Go channel spec dictates that nil channel operations (read or write)
		// in a select are skipped, we set r to d.readChan only when there is data to read
		case p <- dataRead:
		case r <- dataRead:
			count++
			d.readPos = d.nextReadPos
			d.depth--
		case d.depthChan <- d.depth:
		case <-d.emptyChan:
			d.emptyResponseChan <- d.empty()
			count = 0
			retries = 0
			retryChan = nil
		case dataWrite := <-d.writeChan:
			count++
			d.writeResponseChan <- d.writeOne(dataWrite)
		case <-retryChan:
			retryChan = nil
		case <-syncTicker.C:
			if count == 0 {
				// avoid sync when there's no activity
				continue
			}
			d.needSync = true
		case <-d.exitChan:
			goto exit
		}
	}

exit:
	d.logf(INFO, "DISKQUEUE(%s): closing ... ioLoop", d.name)
	syncTicker.Stop()
	d.exitSyncChan <- 1
}
