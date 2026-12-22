package codexhistory

import (
	"os"

	"golang.org/x/sys/unix"
)

var cacheStatfs = unix.Statfs

func populatePlatformFileCacheKey(path string, _ os.FileInfo, key *fileCacheKey) {
	if key == nil || !key.HasFileID {
		return
	}
	var fs unix.Statfs_t
	if err := cacheStatfs(path, &fs); err != nil {
		return
	}
	var kind string
	switch fs.Type {
	case unix.EXT4_SUPER_MAGIC:
		kind = "ext4-fsid"
	case unix.BTRFS_SUPER_MAGIC:
		// Btrfs includes the subvolume root object ID in f_fsid.
		kind = "btrfs-fsid"
	default:
		return
	}
	id := uint64(uint32(fs.Fsid.Val[0]))<<32 | uint64(uint32(fs.Fsid.Val[1]))
	if id == 0 {
		return
	}
	key.DevKind, key.Dev = kind, id
}
