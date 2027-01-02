package diskqueue

import (
	"bufio"
	"bytes"
	"fmt"
	"io/fs"
	"io/ioutil"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func Equal(t *testing.T, expected, actual interface{}) {
	if !reflect.DeepEqual(expected, actual) {
		_, file, line, _ := runtime.Caller(1)
		t.Logf("\033[31m%s:%d:\n\n\t   %#v (expected)\n\n\t!= %#v (actual)\033[39m\n\n",
			filepath.Base(file), line, expected, actual)
		t.FailNow()
	}
}

func NotEqual(t *testing.T, expected, actual interface{}) {
	if reflect.DeepEqual(expected, actual) {
		_, file, line, _ := runtime.Caller(1)
		t.Logf("\033[31m%s:%d:\n\n\tnexp: %#v\n\n\tgot:  %#v\033[39m\n\n",
			filepath.Base(file), line, expected, actual)
		t.FailNow()
	}
}

func Nil(t *testing.T, object interface{}) {
	if !isNil(object) {
		_, file, line, _ := runtime.Caller(1)
		t.Logf("\033[31m%s:%d:\n\n\t   <nil> (expected)\n\n\t!= %#v (actual)\033[39m\n\n",
			filepath.Base(file), line, object)
		t.FailNow()
	}
}

func NotNil(t *testing.T, object interface{}) {
	if isNil(object) {
		_, file, line, _ := runtime.Caller(1)
		t.Logf("\033[31m%s:%d:\n\n\tExpected value not to be <nil>\033[39m\n\n",
			filepath.Base(file), line)
		t.FailNow()
	}
}

func isNil(object interface{}) bool {
	if object == nil {
		return true
	}

	value := reflect.ValueOf(object)
	kind := value.Kind()
	if kind >= reflect.Chan && kind <= reflect.Slice && value.IsNil() {
		return true
	}

	return false
}

type tbLog interface {
	Log(...interface{})
}

func NewTestLogger(tbl tbLog) AppLogFunc {
	return func(lvl LogLevel, f string, args ...interface{}) {
		tbl.Log(fmt.Sprintf(lvl.String()+": "+f, args...))
	}
}

func TestDiskQueue(t *testing.T) {
	l := NewTestLogger(t)

	dqName := "test_disk_queue" + strconv.Itoa(int(time.Now().Unix()))
	tmpDir, err := ioutil.TempDir("", fmt.Sprintf("nsq-test-%d", time.Now().UnixNano()))
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(tmpDir)
	dq := New(dqName, tmpDir, 1024, 4, 1<<10, 2500, 2*time.Second, l)
	defer dq.Close()
	NotNil(t, dq)
	Equal(t, int64(0), dq.Depth())

	msg := []byte("test")
	err = dq.Put(msg)
	Nil(t, err)
	Equal(t, int64(1), dq.Depth())

	msgOut := <-dq.ReadChan()
	Equal(t, msg, msgOut)
}

func TestDiskQueueRoll(t *testing.T) {
	l := NewTestLogger(t)
	dqName := "test_disk_queue_roll" + strconv.Itoa(int(time.Now().Unix()))
	tmpDir, err := ioutil.TempDir("", fmt.Sprintf("nsq-test-%d", time.Now().UnixNano()))
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(tmpDir)
	msg := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 0}
	ml := int64(len(msg))
	dq := New(dqName, tmpDir, 10*(ml+4), int32(ml), 1<<10, 2500, 2*time.Second, l)
	defer dq.Close()
	NotNil(t, dq)
	Equal(t, int64(0), dq.Depth())

	for i := 0; i < 11; i++ {
		err := dq.Put(msg)
		Nil(t, err)
		Equal(t, int64(i+1), dq.Depth())
	}

	Equal(t, int64(1), dq.(*diskQueue).writeFileNum)
	Equal(t, int64(ml+4), dq.(*diskQueue).writePos)

	for i := 11; i > 0; i-- {
		Equal(t, msg, <-dq.ReadChan())
		Equal(t, int64(i-1), dq.Depth())
	}
}

func TestDiskQueuePeek(t *testing.T) {
	l := NewTestLogger(t)
	dqName := "test_disk_queue_peek" + strconv.Itoa(int(time.Now().Unix()))
	tmpDir, err := ioutil.TempDir("", fmt.Sprintf("nsq-test-%d", time.Now().UnixNano()))
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(tmpDir)
	msg := bytes.Repeat([]byte{0}, 10)
	ml := int64(len(msg))
	dq := New(dqName, tmpDir, 10*(ml+4), int32(ml), 1<<10, 2500, 2*time.Second, l)
	defer dq.Close()
	NotNil(t, dq)
	Equal(t, int64(0), dq.Depth())

	t.Run("roll", func(t *testing.T) {
		for i := 0; i < 10; i++ {
			err := dq.Put(msg)
			Nil(t, err)
			Equal(t, int64(i+1), dq.Depth())
		}

		for i := 10; i > 0; i-- {
			Equal(t, msg, <-dq.PeekChan())
			Equal(t, int64(i), dq.Depth())

			Equal(t, msg, <-dq.ReadChan())
			Equal(t, int64(i-1), dq.Depth())
		}

		Nil(t, dq.Empty())
	})

	t.Run("peek-read", func(t *testing.T) {
		for i := 0; i < 10; i++ {
			err := dq.Put(msg)
			Nil(t, err)
			Equal(t, int64(i+1), dq.Depth())
		}

		for i := 10; i > 0; i-- {
			Equal(t, msg, <-dq.PeekChan())
			Equal(t, int64(i), dq.Depth())

			Equal(t, msg, <-dq.PeekChan())
			Equal(t, int64(i), dq.Depth())

			Equal(t, msg, <-dq.ReadChan())
			Equal(t, int64(i-1), dq.Depth())
		}

		Nil(t, dq.Empty())
	})

	t.Run("read-peek", func(t *testing.T) {
		for i := 0; i < 10; i++ {
			err := dq.Put(msg)
			Nil(t, err)
			Equal(t, int64(i+1), dq.Depth())
		}

		for i := 10; i > 1; i-- {
			Equal(t, msg, <-dq.PeekChan())
			Equal(t, int64(i), dq.Depth())

			Equal(t, msg, <-dq.ReadChan())
			Equal(t, int64(i-1), dq.Depth())

			Equal(t, msg, <-dq.PeekChan())
			Equal(t, int64(i-1), dq.Depth())
		}

		Nil(t, dq.Empty())
	})

}

func assertFileNotExist(t *testing.T, fn string) {
	f, err := os.OpenFile(fn, os.O_RDONLY, 0600)
	Equal(t, (*os.File)(nil), f)
	Equal(t, true, os.IsNotExist(err))
}

func TestDiskQueueEmpty(t *testing.T) {
	l := NewTestLogger(t)
	dqName := "test_disk_queue_empty" + strconv.Itoa(int(time.Now().Unix()))
	tmpDir, err := ioutil.TempDir("", fmt.Sprintf("nsq-test-%d", time.Now().UnixNano()))
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(tmpDir)
	msg := bytes.Repeat([]byte{0}, 10)
	dq := New(dqName, tmpDir, 100, 0, 1<<10, 2500, 2*time.Second, l)
	defer dq.Close()
	NotNil(t, dq)
	Equal(t, int64(0), dq.Depth())

	for i := 0; i < 100; i++ {
		err := dq.Put(msg)
		Nil(t, err)
		Equal(t, int64(i+1), dq.Depth())
	}

	for i := 0; i < 3; i++ {
		<-dq.ReadChan()
	}

	for {
		if dq.Depth() == 97 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	Equal(t, int64(97), dq.Depth())

	numFiles := dq.(*diskQueue).writeFileNum
	dq.Empty()

	for i := int64(0); i <= numFiles; i++ {
		assertFileNotExist(t, dq.(*diskQueue).fileName(i))
	}
	Equal(t, int64(0), dq.Depth())
	Equal(t, dq.(*diskQueue).writeFileNum, dq.(*diskQueue).readFileNum)
	Equal(t, dq.(*diskQueue).writePos, dq.(*diskQueue).readPos)
	Equal(t, dq.(*diskQueue).readPos, dq.(*diskQueue).nextReadPos)

	for i := 0; i < 100; i++ {
		err := dq.Put(msg)
		Nil(t, err)
		Equal(t, int64(i+1), dq.Depth())
	}

	for i := 0; i < 100; i++ {
		<-dq.ReadChan()
	}

	for {
		if dq.Depth() == 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	Equal(t, int64(0), dq.Depth())
	Equal(t, dq.(*diskQueue).writeFileNum, dq.(*diskQueue).readFileNum)
	Equal(t, dq.(*diskQueue).writePos, dq.(*diskQueue).readPos)
	Equal(t, dq.(*diskQueue).readPos, dq.(*diskQueue).nextReadPos)
}

// Empty should fail if we can't persist metadata, and work once we can
func TestDiskQueueEmptyAfterFailedSync(t *testing.T) {
	tmpDir := t.TempDir()
	dq := New("test_empty_failed_sync", tmpDir, 1024, 4, 1<<10, 1, time.Hour, NewTestLogger(t))
	Nil(t, dq.Put([]byte("test")))
	dq.Depth() // wait for ioLoop to sync

	// a directory in place of the metadata file makes sync fail
	metaData := dq.(*diskQueue).metaDataFileName()
	Nil(t, os.Remove(metaData))
	Nil(t, os.Mkdir(metaData, 0700))
	Nil(t, dq.Put([]byte("test")))
	NotNil(t, dq.Empty())
	Nil(t, os.Remove(metaData))

	Nil(t, dq.Empty())
	Equal(t, int64(0), dq.Depth())
	Nil(t, dq.Delete())
	Equal(t, 0, len(listFiles(t, tmpDir)))
}

func TestDiskQueueCorruption(t *testing.T) {
	l := NewTestLogger(t)
	dqName := "test_disk_queue_corruption" + strconv.Itoa(int(time.Now().Unix()))
	tmpDir, err := ioutil.TempDir("", fmt.Sprintf("nsq-test-%d", time.Now().UnixNano()))
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(tmpDir)
	// require a non-zero message length for the corrupt (len 0) test below
	dq := New(dqName, tmpDir, 1000, 10, 1<<10, 5, 2*time.Second, l)
	defer dq.Close()

	msg := make([]byte, 120) // 124 bytes per message, 8 messages (992 bytes) per file
	msg[0] = 91
	msg[62] = 4
	msg[119] = 211

	for i := 0; i < 25; i++ {
		dq.Put(msg)
	}

	Equal(t, int64(25), dq.Depth())

	// corrupt the 2nd file
	dqFn := dq.(*diskQueue).fileName(1)
	os.Truncate(dqFn, 400) // 3 valid messages, 5 corrupted

	// corrupt the 4th (current) file
	dqFn = dq.(*diskQueue).fileName(3)
	os.Truncate(dqFn, 100)

	for i := 0; i < 18; i++ {
		Equal(t, msg, <-dq.ReadChan())
	}
	Equal(t, int64(7), dq.Depth())

	Equal(t, msg, <-dq.ReadChan())
	Equal(t, int64(0), dq.Depth())

	dq.Put(msg) // in 5th file

	Equal(t, msg, <-dq.ReadChan())
	Equal(t, int64(0), dq.Depth())

	// write a corrupt (len 0) message at the 5th (current) file
	dq.(*diskQueue).writeFile.Write([]byte{0, 0, 0, 0})

	// force a new 6th file - put into 5th, then readOne errors, then put into 6th
	dq.Put(msg)
	dq.Put(msg)

	Equal(t, msg, <-dq.ReadChan())

	dq.Put(msg)
	dq.Put(msg)

	// corrupt the last file
	dqFn = dq.(*diskQueue).fileName(5)
	os.Truncate(dqFn, 100)

	Equal(t, int64(2), dq.Depth())

	// return one message and try reading again from corrupted file
	Equal(t, msg, <-dq.ReadChan())

	// give diskqueue time to handle read error
	time.Sleep(50 * time.Millisecond)

	// the last log file is now considered corrupted leaving no more log messages
	Equal(t, int64(0), dq.Depth())
}

type md struct {
	depth        int64
	readFileNum  int64
	writeFileNum int64
	readPos      int64
	writePos     int64
}

func readMetaDataFile(fileName string, retried int) md {
	f, err := os.OpenFile(fileName, os.O_RDONLY, 0600)
	if err != nil {
		// provide a simple retry that results in up to
		// another 500ms for the file to be written.
		if retried < 9 {
			retried++
			time.Sleep(50 * time.Millisecond)
			return readMetaDataFile(fileName, retried)
		}
		panic(err)
	}
	defer f.Close()

	var ret md
	_, err = fmt.Fscanf(f, "%d\n%d,%d\n%d,%d\n",
		&ret.depth,
		&ret.readFileNum, &ret.readPos,
		&ret.writeFileNum, &ret.writePos)
	if err != nil {
		panic(err)
	}
	return ret
}

func TestDiskQueueSyncAfterRead(t *testing.T) {
	l := NewTestLogger(t)
	dqName := "test_disk_queue_read_after_sync" + strconv.Itoa(int(time.Now().Unix()))
	tmpDir, err := ioutil.TempDir("", fmt.Sprintf("nsq-test-%d", time.Now().UnixNano()))
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(tmpDir)
	dq := New(dqName, tmpDir, 1<<11, 0, 1<<10, 2500, 50*time.Millisecond, l)
	defer dq.Close()

	msg := make([]byte, 1000)
	dq.Put(msg)

	for i := 0; i < 10; i++ {
		d := readMetaDataFile(dq.(*diskQueue).metaDataFileName(), 0)
		if d.depth == 1 &&
			d.readFileNum == 0 &&
			d.writeFileNum == 0 &&
			d.readPos == 0 &&
			d.writePos == 1004 {
			// success
			goto next
		}
		time.Sleep(100 * time.Millisecond)
	}
	panic("fail")

next:
	dq.Put(msg)
	<-dq.ReadChan()

	for i := 0; i < 10; i++ {
		d := readMetaDataFile(dq.(*diskQueue).metaDataFileName(), 0)
		if d.depth == 1 &&
			d.readFileNum == 0 &&
			d.writeFileNum == 0 &&
			d.readPos == 1004 &&
			d.writePos == 2008 {
			// success
			goto done
		}
		time.Sleep(100 * time.Millisecond)
	}
	panic("fail")

done:
}

// a queue that is killed before its first sync must not lose messages
func TestDiskQueueKilledBeforeFirstSync(t *testing.T) {
	for _, emptied := range []bool{false, true} {
		t.Run(fmt.Sprintf("emptied=%t", emptied), func(t *testing.T) {
			l := NewTestLogger(t)
			dqName := "test_disk_queue_killed" + strconv.Itoa(int(time.Now().Unix()))
			tmpDir, err := ioutil.TempDir("", fmt.Sprintf("nsq-test-%d", time.Now().UnixNano()))
			if err != nil {
				panic(err)
			}
			defer os.RemoveAll(tmpDir)

			// never syncs on its own, and is not closed before the restart
			killed := New(dqName, tmpDir, 1<<20, 0, 1<<10, 2500, time.Hour, l)
			defer killed.Close()
			if emptied {
				Nil(t, killed.Put([]byte("removed")))
				Nil(t, killed.Empty())
			}
			for i := 0; i < 10; i++ {
				Nil(t, killed.Put([]byte(strconv.Itoa(i))))
			}

			dq := New(dqName, tmpDir, 1<<20, 0, 1<<10, 2500, time.Hour, l)
			defer dq.Close()
			Nil(t, dq.Put([]byte("10")))
			for i := 0; i <= 10; i++ {
				select {
				case msg := <-dq.ReadChan():
					Equal(t, strconv.Itoa(i), string(msg))
				case <-time.After(5 * time.Second):
					t.Fatalf("message %d is lost", i)
				}
			}
		})
	}
}

// a queue that is killed again after a restart must not overwrite messages
func TestDiskQueueKilledTwice(t *testing.T) {
	l := NewTestLogger(t)
	tmpDir := t.TempDir()
	name := "test_disk_queue_killed_twice"

	// neither queue syncs on its own, or is closed before the next one opens
	for i := 0; i < 2; i++ {
		killed := New(name, tmpDir, 1<<20, 0, 1<<10, 2500, time.Hour, l)
		defer killed.Close()
		Nil(t, killed.Put([]byte(strconv.Itoa(i))))
	}

	dq := New(name, tmpDir, 1<<20, 0, 1<<10, 2500, time.Hour, l)
	defer dq.Close()
	for i := 0; i < 2; i++ {
		select {
		case msg := <-dq.ReadChan():
			Equal(t, strconv.Itoa(i), string(msg))
		case <-time.After(5 * time.Second):
			t.Fatalf("message %d is lost", i)
		}
	}
}

// we should find messages after a kill even if we never persisted metadata
func TestDiskQueueKilledWithoutMetaData(t *testing.T) {
	tmpDir := t.TempDir()
	killed := newSmallDiskQueue(t, tmpDir)

	// a directory in place of the metadata file makes persisting it fail
	metaData := killed.metaDataFileName()
	Nil(t, os.Mkdir(metaData, 0700))
	putN(t, killed, 1, 8) // files 0 to 2
	NotNil(t, killed.Close())
	tmpFiles, err := filepath.Glob(metaData + "*.tmp")
	Nil(t, err)
	Equal(t, 0, len(tmpFiles))
	Nil(t, os.Remove(metaData))

	dq := newSmallDiskQueue(t, tmpDir)
	defer dq.Close()
	Equal(t, int64(8), dq.Depth())
	readN(t, dq, 1, 8)
}

// metadata which cannot be read is replaced before the first write
func TestDiskQueueKilledWithUnreadableMetaData(t *testing.T) {
	for _, content := range []string{"", "garbage", "0\n1,0\n"} {
		t.Run(fmt.Sprintf("content=%q", content), func(t *testing.T) {
			tmpDir := t.TempDir()
			name := "test_unreadable_metadata"
			d := &diskQueue{name: name, dataPath: tmpDir}
			Nil(t, os.WriteFile(d.metaDataFileName(), []byte(content), 0600))

			killed := New(name, tmpDir, 1<<20, 0, 1<<10, 2500, time.Hour, NewTestLogger(t))
			defer killed.Close()
			Nil(t, killed.Put([]byte("kept")))

			dq := New(name, tmpDir, 1<<20, 0, 1<<10, 2500, time.Hour, NewTestLogger(t))
			defer dq.Close()
			select {
			case msg := <-dq.ReadChan():
				Equal(t, "kept", string(msg))
			case <-time.After(5 * time.Second):
				t.Fatal("message is lost")
			}
		})
	}
}

func TestDiskQueueTorture(t *testing.T) {
	var wg sync.WaitGroup

	l := NewTestLogger(t)
	dqName := "test_disk_queue_torture" + strconv.Itoa(int(time.Now().Unix()))
	tmpDir, err := ioutil.TempDir("", fmt.Sprintf("nsq-test-%d", time.Now().UnixNano()))
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(tmpDir)
	dq := New(dqName, tmpDir, 262144, 0, 1<<10, 2500, 2*time.Second, l)
	NotNil(t, dq)
	Equal(t, int64(0), dq.Depth())

	msg := []byte("aaaaaaaaaabbbbbbbbbbccccccccccddddddddddeeeeeeeeeeffffffffff")

	numWriters := 4
	numReaders := 4
	readExitChan := make(chan int)
	writeExitChan := make(chan int)

	var depth int64
	for i := 0; i < numWriters; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				time.Sleep(100000 * time.Nanosecond)
				select {
				case <-writeExitChan:
					return
				default:
					err := dq.Put(msg)
					if err == nil {
						atomic.AddInt64(&depth, 1)
					}
				}
			}
		}()
	}

	time.Sleep(1 * time.Second)

	dq.Close()

	t.Logf("closing writeExitChan")
	close(writeExitChan)
	wg.Wait()

	t.Logf("restarting diskqueue")

	dq = New(dqName, tmpDir, 262144, 0, 1<<10, 2500, 2*time.Second, l)
	defer dq.Close()
	NotNil(t, dq)
	Equal(t, depth, dq.Depth())

	var read int64
	for i := 0; i < numReaders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				time.Sleep(100000 * time.Nanosecond)
				select {
				case m := <-dq.ReadChan():
					Equal(t, m, msg)
					atomic.AddInt64(&read, 1)
				case <-readExitChan:
					return
				}
			}
		}()
	}

	t.Logf("waiting for depth 0")
	for {
		if dq.Depth() == 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	t.Logf("closing readExitChan")
	close(readExitChan)
	wg.Wait()

	Equal(t, depth, read)
}

func TestDiskQueueResize(t *testing.T) {
	l := NewTestLogger(t)
	dqName := "test_disk_queue_resize" + strconv.Itoa(int(time.Now().Unix()))
	tmpDir, err := ioutil.TempDir("", fmt.Sprintf("nsq-test-%d", time.Now().UnixNano()))
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(tmpDir)
	msg := []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}
	ml := int64(len(msg))
	dq := New(dqName, tmpDir, 8*(ml+4), int32(ml), 1<<10, 2500, time.Second, l)
	NotNil(t, dq)
	Equal(t, int64(0), dq.Depth())

	for i := 0; i < 9; i++ {
		msg[0] = byte(i)
		err := dq.Put(msg)
		Nil(t, err)
	}
	Equal(t, int64(1), dq.(*diskQueue).writeFileNum)
	Equal(t, int64(ml+4), dq.(*diskQueue).writePos)
	Equal(t, int64(9), dq.Depth())

	dq.Close()
	dq = New(dqName, tmpDir, 10*(ml+4), int32(ml), 1<<10, 2500, time.Second, l)

	for i := 0; i < 10; i++ {
		msg[0] = byte(20 + i)
		err := dq.Put(msg)
		Nil(t, err)
	}
	Equal(t, int64(2), dq.(*diskQueue).writeFileNum)
	Equal(t, int64(ml+4), dq.(*diskQueue).writePos)
	Equal(t, int64(19), dq.Depth())

	for i := 0; i < 9; i++ {
		msg[0] = byte(i)
		Equal(t, msg, <-dq.ReadChan())
	}
	for i := 0; i < 10; i++ {
		msg[0] = byte(20 + i)
		Equal(t, msg, <-dq.ReadChan())
	}
	Equal(t, int64(0), dq.Depth())
	dq.Close()

	// make sure there aren't "bad" files due to read logic errors
	files, err := filepath.Glob(filepath.Join(tmpDir, dqName+"*.bad"))
	Nil(t, err)
	// empty files slice is actually nil, length check is less confusing
	if len(files) > 0 {
		Equal(t, []string{}, files)
	}
}

func BenchmarkDiskQueuePut16(b *testing.B) {
	benchmarkDiskQueuePut(16, b)
}
func BenchmarkDiskQueuePut64(b *testing.B) {
	benchmarkDiskQueuePut(64, b)
}
func BenchmarkDiskQueuePut256(b *testing.B) {
	benchmarkDiskQueuePut(256, b)
}
func BenchmarkDiskQueuePut1024(b *testing.B) {
	benchmarkDiskQueuePut(1024, b)
}
func BenchmarkDiskQueuePut4096(b *testing.B) {
	benchmarkDiskQueuePut(4096, b)
}
func BenchmarkDiskQueuePut16384(b *testing.B) {
	benchmarkDiskQueuePut(16384, b)
}
func BenchmarkDiskQueuePut65536(b *testing.B) {
	benchmarkDiskQueuePut(65536, b)
}
func BenchmarkDiskQueuePut262144(b *testing.B) {
	benchmarkDiskQueuePut(262144, b)
}
func BenchmarkDiskQueuePut1048576(b *testing.B) {
	benchmarkDiskQueuePut(1048576, b)
}
func benchmarkDiskQueuePut(size int64, b *testing.B) {
	b.StopTimer()
	l := NewTestLogger(b)
	dqName := "bench_disk_queue_put" + strconv.Itoa(b.N) + strconv.Itoa(int(time.Now().Unix()))
	tmpDir, err := ioutil.TempDir("", fmt.Sprintf("nsq-test-%d", time.Now().UnixNano()))
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(tmpDir)
	dq := New(dqName, tmpDir, 1024768*100, 0, 1<<20, 2500, 2*time.Second, l)
	defer dq.Close()
	b.SetBytes(size)
	data := make([]byte, size)
	b.StartTimer()

	for i := 0; i < b.N; i++ {
		err := dq.Put(data)
		if err != nil {
			panic(err)
		}
	}
}

func BenchmarkDiskWrite16(b *testing.B) {
	benchmarkDiskWrite(16, b)
}
func BenchmarkDiskWrite64(b *testing.B) {
	benchmarkDiskWrite(64, b)
}
func BenchmarkDiskWrite256(b *testing.B) {
	benchmarkDiskWrite(256, b)
}
func BenchmarkDiskWrite1024(b *testing.B) {
	benchmarkDiskWrite(1024, b)
}
func BenchmarkDiskWrite4096(b *testing.B) {
	benchmarkDiskWrite(4096, b)
}
func BenchmarkDiskWrite16384(b *testing.B) {
	benchmarkDiskWrite(16384, b)
}
func BenchmarkDiskWrite65536(b *testing.B) {
	benchmarkDiskWrite(65536, b)
}
func BenchmarkDiskWrite262144(b *testing.B) {
	benchmarkDiskWrite(262144, b)
}
func BenchmarkDiskWrite1048576(b *testing.B) {
	benchmarkDiskWrite(1048576, b)
}
func benchmarkDiskWrite(size int64, b *testing.B) {
	b.StopTimer()
	fileName := "bench_disk_queue_put" + strconv.Itoa(b.N) + strconv.Itoa(int(time.Now().Unix()))
	tmpDir, err := ioutil.TempDir("", fmt.Sprintf("nsq-test-%d", time.Now().UnixNano()))
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(tmpDir)
	f, _ := os.OpenFile(path.Join(tmpDir, fileName), os.O_RDWR|os.O_CREATE, 0600)
	b.SetBytes(size)
	data := make([]byte, size)
	b.StartTimer()

	for i := 0; i < b.N; i++ {
		f.Write(data)
	}
	f.Sync()
}

func BenchmarkDiskWriteBuffered16(b *testing.B) {
	benchmarkDiskWriteBuffered(16, b)
}
func BenchmarkDiskWriteBuffered64(b *testing.B) {
	benchmarkDiskWriteBuffered(64, b)
}
func BenchmarkDiskWriteBuffered256(b *testing.B) {
	benchmarkDiskWriteBuffered(256, b)
}
func BenchmarkDiskWriteBuffered1024(b *testing.B) {
	benchmarkDiskWriteBuffered(1024, b)
}
func BenchmarkDiskWriteBuffered4096(b *testing.B) {
	benchmarkDiskWriteBuffered(4096, b)
}
func BenchmarkDiskWriteBuffered16384(b *testing.B) {
	benchmarkDiskWriteBuffered(16384, b)
}
func BenchmarkDiskWriteBuffered65536(b *testing.B) {
	benchmarkDiskWriteBuffered(65536, b)
}
func BenchmarkDiskWriteBuffered262144(b *testing.B) {
	benchmarkDiskWriteBuffered(262144, b)
}
func BenchmarkDiskWriteBuffered1048576(b *testing.B) {
	benchmarkDiskWriteBuffered(1048576, b)
}
func benchmarkDiskWriteBuffered(size int64, b *testing.B) {
	b.StopTimer()
	fileName := "bench_disk_queue_put" + strconv.Itoa(b.N) + strconv.Itoa(int(time.Now().Unix()))
	tmpDir, err := ioutil.TempDir("", fmt.Sprintf("nsq-test-%d", time.Now().UnixNano()))
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(tmpDir)
	f, _ := os.OpenFile(path.Join(tmpDir, fileName), os.O_RDWR|os.O_CREATE, 0600)
	b.SetBytes(size)
	data := make([]byte, size)
	w := bufio.NewWriterSize(f, 1024*4)
	b.StartTimer()

	for i := 0; i < b.N; i++ {
		w.Write(data)
		if i%1024 == 0 {
			w.Flush()
		}
	}
	w.Flush()
	f.Sync()
}

// you might want to run this like
// $ go test -bench=DiskQueueGet -benchtime 0.1s
// too avoid doing too many iterations.
func BenchmarkDiskQueueGet16(b *testing.B) {
	benchmarkDiskQueueGet(16, b)
}
func BenchmarkDiskQueueGet64(b *testing.B) {
	benchmarkDiskQueueGet(64, b)
}
func BenchmarkDiskQueueGet256(b *testing.B) {
	benchmarkDiskQueueGet(256, b)
}
func BenchmarkDiskQueueGet1024(b *testing.B) {
	benchmarkDiskQueueGet(1024, b)
}
func BenchmarkDiskQueueGet4096(b *testing.B) {
	benchmarkDiskQueueGet(4096, b)
}
func BenchmarkDiskQueueGet16384(b *testing.B) {
	benchmarkDiskQueueGet(16384, b)
}
func BenchmarkDiskQueueGet65536(b *testing.B) {
	benchmarkDiskQueueGet(65536, b)
}
func BenchmarkDiskQueueGet262144(b *testing.B) {
	benchmarkDiskQueueGet(262144, b)
}
func BenchmarkDiskQueueGet1048576(b *testing.B) {
	benchmarkDiskQueueGet(1048576, b)
}

func benchmarkDiskQueueGet(size int64, b *testing.B) {
	b.StopTimer()
	l := NewTestLogger(b)
	dqName := "bench_disk_queue_get" + strconv.Itoa(b.N) + strconv.Itoa(int(time.Now().Unix()))
	tmpDir, err := ioutil.TempDir("", fmt.Sprintf("nsq-test-%d", time.Now().UnixNano()))
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(tmpDir)
	dq := New(dqName, tmpDir, 1024768, 0, 1<<30, 2500, 2*time.Second, l)
	defer dq.Close()
	b.SetBytes(size)
	data := make([]byte, size)
	for i := 0; i < b.N; i++ {
		dq.Put(data)
	}
	b.StartTimer()

	for i := 0; i < b.N; i++ {
		<-dq.ReadChan()
	}
}

func TestDiskQueueRollAsync(t *testing.T) {
	l := NewTestLogger(t)
	dqName := "test_disk_queue_roll" + strconv.Itoa(int(time.Now().Unix()))
	tmpDir, err := ioutil.TempDir("", fmt.Sprintf("nsq-test-%d", time.Now().UnixNano()))
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(tmpDir)
	msg := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 0}
	ml := int64(len(msg))
	dq := New(dqName, tmpDir, 10*(ml+4), int32(ml), 1<<10, 2500, 2*time.Second, l)
	defer dq.Close()
	NotNil(t, dq)
	Equal(t, int64(0), dq.Depth())

	for i := 0; i < 11; i++ {
		err := dq.Put(msg)
		Nil(t, err)
		Equal(t, int64(1), dq.Depth())

		Equal(t, msg, <-dq.ReadChan())
		Equal(t, int64(0), dq.Depth())
	}

	Equal(t, int64(1), dq.(*diskQueue).writeFileNum)
	Equal(t, int64(ml+4), dq.(*diskQueue).writePos)

	filepath.Walk(tmpDir, func(path string, info fs.FileInfo, err error) error {
		if strings.HasSuffix(path, ".bad") {
			t.FailNow()
		}

		return err
	})
}

func TestWriteRollReadEOF(t *testing.T) {
	l := NewTestLogger(t)
	dqName := "test_disk_queue_roll_readEOF" + strconv.Itoa(int(time.Now().Unix()))
	tmpDir, err := ioutil.TempDir("", fmt.Sprintf("nsq-test-%d", time.Now().UnixNano()))
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(tmpDir)
	dq := New(dqName, tmpDir, 1024, 4, 1<<10, 2500, 2*time.Second, l)
	defer dq.Close()
	NotNil(t, dq)
	Equal(t, int64(0), dq.Depth())

	for i := 0; i < 205; i++ { // 204 messages fit, but message 205 will be too big
		msg := []byte(fmt.Sprintf("%05d", i)) // 5 bytes
		err = dq.Put(msg)

		msgOut := <-dq.ReadChan()
		Equal(t, msg, msgOut)
	}

	filepath.Walk(tmpDir, func(path string, info fs.FileInfo, err error) error {
		if strings.HasSuffix(path, ".bad") {
			t.FailNow()
		}

		return err
	})
}

// the writer rolls after the reader has consumed (or read ahead) the last
// message of a file: https://github.com/nsqio/go-diskqueue/issues/42
func TestDiskQueueRollBehindReader(t *testing.T) {
	for _, lag := range []int{0, 1} {
		t.Run(fmt.Sprintf("lag=%d", lag), func(t *testing.T) {
			tmpDir := t.TempDir()
			// 14 bytes per record, 3 records per file
			dq := New("test_roll_behind", tmpDir, 50, 10, 10, 2500, time.Hour, NewTestLogger(t))
			defer dq.Close()
			msg := func(i int) []byte { return []byte(fmt.Sprintf("%010d", i)) }

			for i := 0; i < 10; i++ {
				Nil(t, dq.Put(msg(i)))
				if i >= lag {
					Equal(t, msg(i-lag), <-dq.ReadChan())
				}
			}
			for i := 10 - lag; i < 10; i++ {
				Equal(t, msg(i), <-dq.ReadChan())
			}
			Equal(t, int64(0), dq.Depth())

			assertOnlyCurrentFile(t, tmpDir, dq)
		})
	}
}

// metadata can be persisted with the reader at the end of a completed file
func TestDiskQueueRestartAtEndOfFile(t *testing.T) {
	tmpDir := t.TempDir()
	name := "test_restart_eof"
	record := append([]byte{0, 0, 0, 10}, "0123456789"...)
	d := &diskQueue{name: name, dataPath: tmpDir}
	Nil(t, os.WriteFile(d.fileName(0), record, 0600))
	Nil(t, os.WriteFile(d.fileName(1), record, 0600))
	Nil(t, os.WriteFile(d.metaDataFileName(), []byte("1\n0,14\n1,14\n"), 0600))

	dq := New(name, tmpDir, 50, 10, 10, 2500, time.Hour, NewTestLogger(t))
	defer dq.Close()
	Equal(t, []byte("0123456789"), <-dq.ReadChan())
	Equal(t, int64(0), dq.Depth())

	assertOnlyCurrentFile(t, tmpDir, dq)
}

// the roll is persisted before the first write to the new file, so a crash or a
// failed write can leave it missing or empty
func TestDiskQueueRestartAfterRollWithoutWrite(t *testing.T) {
	for _, empty := range []bool{false, true} {
		t.Run(fmt.Sprintf("empty=%t", empty), func(t *testing.T) {
			tmpDir := t.TempDir()
			name := "test_restart_no_write"
			d := &diskQueue{name: name, dataPath: tmpDir}
			Nil(t, os.WriteFile(d.fileName(0), append([]byte{0, 0, 0, 10}, "0123456789"...), 0600))
			if empty {
				Nil(t, os.WriteFile(d.fileName(1), nil, 0600))
			}
			Nil(t, os.WriteFile(d.metaDataFileName(), []byte("0\n0,14\n1,0\n"), 0600))

			fatalLog := func(lvl LogLevel, f string, args ...interface{}) {
				if lvl >= WARN {
					t.Errorf(lvl.String()+": "+f, args...)
				}
			}
			dq := New(name, tmpDir, 50, 10, 10, 2500, time.Hour, fatalLog)
			defer dq.Close()

			Equal(t, int64(0), dq.Depth())
			Nil(t, dq.Put([]byte("abcdefghij")))
			Equal(t, []byte("abcdefghij"), <-dq.ReadChan())
			Equal(t, int64(0), dq.Depth())
			assertOnlyCurrentFile(t, tmpDir, dq)
		})
	}
}

// a sync left pending by the reader must not recreate metadata after Delete
func TestDiskQueueDeleteAfterRoll(t *testing.T) {
	tmpDir := t.TempDir()
	// 14 bytes per record, 3 records per file
	dq := New("test_empty_after_roll", tmpDir, 50, 10, 10, 2500, time.Hour, NewTestLogger(t))
	msg := []byte("0123456789")

	for i := 0; i < 3; i++ {
		Nil(t, dq.Put(msg))
		<-dq.ReadChan()
	}
	Nil(t, dq.Put(msg)) // rolls
	Nil(t, dq.Empty())
	Nil(t, dq.Delete())
	Equal(t, 0, len(listFiles(t, tmpDir)))
}

// consumed files must be removed, and never renamed to .bad
func assertOnlyCurrentFile(t *testing.T, dir string, dq Interface) {
	files, err := filepath.Glob(filepath.Join(dir, "*.diskqueue.[0-9]*"))
	Nil(t, err)
	d := dq.(*diskQueue)
	Equal(t, []string{d.fileName(d.writeFileNum)}, files)
}

// Close should fail if it can't fsync the data file
func TestDiskQueueCloseSyncsData(t *testing.T) {
	dq := New("test_close_syncs", t.TempDir(), 1024, 4, 1<<10, 2500, time.Hour, NewTestLogger(t))
	Nil(t, dq.Put([]byte("test")))
	dq.Depth() // wait for ioLoop
	dq.(*diskQueue).writeFile.Close()
	NotNil(t, dq.Close())
}

func listFiles(t *testing.T, dir string) []string {
	files, err := filepath.Glob(filepath.Join(dir, "*"))
	Nil(t, err)
	return files
}

// 14 bytes per record, 3 records per file
func newSmallDiskQueue(t *testing.T, dir string) *diskQueue {
	return New("test", dir, 50, 10, 10, 2500, time.Hour, NewTestLogger(t)).(*diskQueue)
}

// putN and readN use messages numbered from first to last
func putN(t *testing.T, dq Interface, first int, last int) {
	for i := first; i <= last; i++ {
		Nil(t, dq.Put([]byte(fmt.Sprintf("%010d", i))))
	}
}

func readN(t *testing.T, dq Interface, first int, last int) {
	for i := first; i <= last; i++ {
		select {
		case msg := <-dq.ReadChan():
			Equal(t, fmt.Sprintf("%010d", i), string(msg))
		case <-time.After(5 * time.Second):
			t.Fatalf("message %d is lost", i)
		}
	}
}

func setRetries(t *testing.T, interval time.Duration, max int) {
	oldInterval, oldMax := retryInterval, maxOpenRetries
	retryInterval, maxOpenRetries = interval, max
	t.Cleanup(func() { retryInterval, maxOpenRetries = oldInterval, oldMax })
}

// breakFile makes opening fn fail, even for root, but not because it's missing
func breakFile(t *testing.T, fn string) (repair func()) {
	Nil(t, os.Rename(fn, fn+".moved"))
	err := os.Symlink(fn, fn)
	if err != nil {
		t.Skip(err)
	}
	return func() {
		Nil(t, os.Rename(fn+".moved", fn))
	}
}

func TestDiskQueueRestartWithSmallerFiles(t *testing.T) {
	tmpDir := t.TempDir()
	dq := New("test", tmpDir, 1000, 10, 10, 2500, time.Hour, NewTestLogger(t))
	putN(t, dq, 1, 20)
	Nil(t, dq.Close())

	dq = newSmallDiskQueue(t, tmpDir)
	defer dq.Close()
	readN(t, dq, 1, 20)
	Equal(t, int64(0), dq.Depth())
}

// we shouldn't lose messages, or the right depth, no matter how often we're killed
func TestDiskQueueKilled(t *testing.T) {
	for _, emptied := range []bool{false, true} {
		t.Run(fmt.Sprintf("emptied=%t", emptied), func(t *testing.T) {
			tmpDir := t.TempDir()
			dq := newSmallDiskQueue(t, tmpDir)
			defer dq.Close()
			if emptied {
				putN(t, dq, 101, 108)
				Nil(t, dq.Empty())
			}
			for i := 0; i < 4; i++ {
				putN(t, dq, i*5+1, i*5+5)
				// not closing the old one first is the "kill"
				dq = newSmallDiskQueue(t, tmpDir)
				defer dq.Close()
				Equal(t, int64(i*5+5), dq.Depth())
			}
			readN(t, dq, 1, 20)
			Equal(t, int64(0), dq.Depth())
			assertFileNotExist(t, dq.fileName(dq.writeFileNum-1))
		})
	}
}

func TestDiskQueueFailedWrite(t *testing.T) {
	dq := newSmallDiskQueue(t, t.TempDir())
	defer dq.Close()
	putN(t, dq, 1, 2)
	dq.Depth() // wait for ioLoop

	// write part of a message, then fail
	dq.writeFile.Write([]byte{0, 0, 0, 10, 'x'})
	dq.writeFile.Close()
	NotNil(t, dq.Put([]byte("not stored")))

	readN(t, dq, 1, 2)
	putN(t, dq, 3, 4)
	readN(t, dq, 3, 4)
	Equal(t, int64(0), dq.Depth())
}

func TestDiskQueueOpenFails(t *testing.T) {
	setRetries(t, time.Millisecond, 1<<30)
	dq := newSmallDiskQueue(t, t.TempDir())
	defer dq.Close()
	putN(t, dq, 1, 9)
	repair := breakFile(t, dq.fileName(1))
	readN(t, dq, 1, 3)
	time.Sleep(10 * time.Millisecond)
	Equal(t, int64(6), dq.Depth())
	repair()
	readN(t, dq, 4, 9)
}

func TestDiskQueueOpenAlwaysFails(t *testing.T) {
	setRetries(t, time.Millisecond, 3)
	dq := newSmallDiskQueue(t, t.TempDir())
	defer dq.Close()
	putN(t, dq, 1, 9)
	breakFile(t, dq.fileName(1))
	readN(t, dq, 1, 3)
	readN(t, dq, 7, 9)
	_, err := os.Lstat(dq.fileName(1) + ".bad")
	Nil(t, err)
	Equal(t, int64(0), dq.Depth())
}

// don't accept anything until we know what's in the queue
func TestDiskQueueDirectoryUnreadable(t *testing.T) {
	setRetries(t, time.Millisecond, 3)
	tmpDir := filepath.Join(t.TempDir(), "data")
	err := os.Symlink(t.TempDir(), tmpDir) // so that we can replace it atomically
	if err != nil {
		t.Skip(err)
	}
	dq := newSmallDiskQueue(t, tmpDir)
	putN(t, dq, 1, 8)
	Nil(t, dq.Close())

	repair := breakFile(t, tmpDir)
	dq = newSmallDiskQueue(t, tmpDir)
	defer dq.Close()
	NotNil(t, dq.Put([]byte("not stored")))
	NotNil(t, dq.Empty())
	repair()
	readN(t, dq, 1, 8)
	putN(t, dq, 9, 9)
	readN(t, dq, 9, 9)
}

// we should be able to rebuild metadata from the data files
func TestDiskQueueRebuildMetaData(t *testing.T) {
	for _, content := range []string{"missing", "", "1\n2,", "garbage"} {
		t.Run(content, func(t *testing.T) {
			tmpDir := t.TempDir()
			dq := newSmallDiskQueue(t, tmpDir)
			putN(t, dq, 1, 16) // files 0 to 5
			readN(t, dq, 1, 7)
			Nil(t, dq.Close())

			Nil(t, os.Remove(dq.fileName(3))) // messages 10 to 12
			Nil(t, os.WriteFile(dq.fileName(9)+".bad", nil, 0600))
			// other queues
			for _, name := range []string{"test.diskqueue", "tes", "test2", "test:ch", "test.diskqueue.000000.dat"} {
				other := &diskQueue{name: name, dataPath: tmpDir}
				Nil(t, os.WriteFile(other.fileName(0), []byte("other"), 0600))
				Nil(t, os.WriteFile(other.fileName(20), []byte("other"), 0600))
			}
			if content == "missing" {
				Nil(t, os.Remove(dq.metaDataFileName()))
			} else {
				Nil(t, os.WriteFile(dq.metaDataFileName(), []byte(content), 0600))
			}

			dq = newSmallDiskQueue(t, tmpDir)
			defer dq.Close()
			Equal(t, int64(10), dq.writeFileNum)
			Equal(t, int64(7), dq.Depth())
			readN(t, dq, 7, 9)
			readN(t, dq, 13, 16)
			putN(t, dq, 17, 17)
			readN(t, dq, 17, 17)
		})
	}
}

// never write over files the metadata doesn't know about, even after a gap
func TestDiskQueueKeepsFilesAfterGap(t *testing.T) {
	tmpDir := t.TempDir()
	dq := newSmallDiskQueue(t, tmpDir)
	putN(t, dq, 1, 12) // files 0 to 3
	Nil(t, dq.Close())
	Nil(t, os.Remove(dq.fileName(2)))
	Nil(t, os.WriteFile(dq.metaDataFileName(), []byte("6\n0,0\n1,42\n"), 0600))

	dq = newSmallDiskQueue(t, tmpDir)
	defer dq.Close()
	putN(t, dq, 21, 26) // files 2 and 4
	readN(t, dq, 1, 6)
	readN(t, dq, 21, 23)
	readN(t, dq, 10, 12)
	readN(t, dq, 24, 26)
	Equal(t, int64(0), dq.Depth())
}
