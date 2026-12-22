package codexhistory

import (
	"context"
	"encoding/binary"
	"errors"
	"io/fs"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

// Directory notifications only decide when to reconcile. The filesystem scan
// remains the authority for changes, removals, and recovery after missed events.
type summaryWatch struct {
	fd   int
	root int
	dirs map[int]string
}

func watchSummaryChanges(ctx context.Context, root string) *summaryWatch {
	fd, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	if err != nil {
		return nil
	}
	watch := &summaryWatch{fd: fd, dirs: make(map[int]string)}
	const mask = unix.IN_MODIFY | unix.IN_CLOSE_WRITE | unix.IN_ATTRIB | unix.IN_CREATE |
		unix.IN_DELETE | unix.IN_MOVED_FROM | unix.IN_MOVED_TO | unix.IN_DELETE_SELF | unix.IN_MOVE_SELF
	watch.root, err = unix.InotifyAddWatch(fd, root, mask|unix.IN_ONLYDIR)
	if err == nil {
		watch.dirs[watch.root] = root
		err = filepath.WalkDir(filepath.Join(root, "sessions"), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if entry.IsDir() {
				var wd int
				wd, err = unix.InotifyAddWatch(fd, path, mask|unix.IN_ONLYDIR|unix.IN_DONT_FOLLOW)
				if err == nil {
					watch.dirs[wd] = path
				}
			}
			return err
		})
	}
	if err != nil {
		watch.close()
		return nil
	}
	return watch
}

func (watch *summaryWatch) close() { _ = unix.Close(watch.fd) }

func (watch *summaryWatch) poll() (changed map[string]struct{}, rebuild bool) {
	var buf [32 * 1024]byte
	count, err := unix.Read(watch.fd, buf[:])
	if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EINTR) {
		return nil, false
	}
	if err != nil || count > len(buf)-unix.SizeofInotifyEvent-unix.NAME_MAX-1 {
		// A full chunk may leave older notifications queued. Reconcile once
		// instead of slowly replaying a large backlog.
		return nil, true
	}
	for data := buf[:count]; len(data) >= unix.SizeofInotifyEvent; {
		wd := int(int32(binary.NativeEndian.Uint32(data[0:4])))
		mask := binary.NativeEndian.Uint32(data[4:8])
		size := int(binary.NativeEndian.Uint32(data[12:16]))
		if size > len(data)-unix.SizeofInotifyEvent {
			return nil, true
		}
		name := strings.TrimRight(string(data[unix.SizeofInotifyEvent:unix.SizeofInotifyEvent+size]), "\x00")
		data = data[unix.SizeofInotifyEvent+size:]
		if mask&(unix.IN_Q_OVERFLOW|unix.IN_IGNORED|unix.IN_MOVE_SELF|unix.IN_DELETE_SELF) != 0 {
			return nil, true
		}
		if wd == watch.root {
			if name == "sessions" {
				return nil, true
			}
			if name == "history.jsonl" || name == threadNameIndexFile {
				if changed == nil {
					changed = make(map[string]struct{})
				}
				changed[filepath.Join(watch.dirs[wd], name)] = struct{}{}
			}
			continue
		}
		if mask&unix.IN_ISDIR != 0 && mask&(unix.IN_CREATE|unix.IN_DELETE|unix.IN_MOVED_FROM|unix.IN_MOVED_TO) != 0 {
			return nil, true
		}
		if dir := watch.dirs[wd]; dir != "" && strings.HasSuffix(name, ".jsonl") {
			if changed == nil {
				changed = make(map[string]struct{})
			}
			changed[filepath.Join(dir, name)] = struct{}{}
		}
	}
	return changed, false
}
