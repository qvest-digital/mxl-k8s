package placeholder

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/qvest-digital/mxl-k8s/api/mxlfs"
	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
)

// A placeholder and a mirror's copy go to a producer that comes to this
// node, which is recognised by the lock its libmxl takes on the flow.
// libmxl creates a flow's files writable by their owner alone, so the
// gateway gives its copy to the uid that owns the flow on its origin
// node: a producer of that uid can take it over, and no other uid can
// write into it. Without CAP_DAC_OVERRIDE the gateway cannot write or
// empty a copy it gave away either, so it takes the copy back first.

// errLocalWriter is why a copy is not taken back.
var errLocalWriter = errors.New("a process on this node writes the flow")

// NotKnown is the owner of a flow without an Origin, and of one whose
// origin node's agent has not published it. No uid has this value.
const NotKnown = -1

// OwnerOf returns the uid that owns flow on its origin node, or NotKnown.
func OwnerOf(flow *mxlv1alpha1.MxlFlow) int {
	for _, loc := range flow.Status.Locations {
		if loc.Phase != mxlv1alpha1.MxlFlowLocationOrigin ||
			flow.Status.OriginNode != "" && loc.NodeName != flow.Status.OriginNode {
			continue
		}
		if loc.OwnerUID != nil {
			return int(*loc.OwnerUID)
		}
		break
	}
	return NotKnown
}

// Foreign reports whether what flow id's name in domain leads to is no
// copy of the gateway's: no directory, or one of neither this process nor
// owner. It is replaced and never adopted, as its owner may keep files of
// it open for writing. While owner is NotKnown, any directory may be a
// copy given away before.
// One another process here writes is a producer's: errLocalWriter.
func Foreign(domain, id string, owner int) (bool, error) {
	dir, was, err := openFlow(domain, id)
	if errors.Is(err, errNoDirectory) {
		return true, nil
	}
	if dir == nil || err != nil {
		return false, err
	}
	defer func() { _ = dir.Close() }()
	if !foreign(was, owner) {
		return false, nil
	}
	// One closed to this process serves nobody, so no error is reported.
	if n, _ := foreignWriters(filepath.Join(fdPath(dir), "data")); n > 0 {
		return false, errLocalWriter
	}
	return true, nil
}

func foreign(was, owner int) bool {
	self := os.Geteuid()
	return owner != NotKnown && owner != self && was != self && was != owner
}

// GiveTo makes uid the owner of flow id in domain. Only a flow this
// process's uid owns is given, and to NotKnown none.
func GiveTo(domain, id string, uid int) error {
	self := os.Geteuid()
	if uid == self || uid == NotKnown {
		return nil
	}
	dir, was, err := openFlow(domain, id)
	if dir == nil || err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	if was != self {
		return nil
	}
	root, err := os.OpenRoot(fdPath(dir))
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	if err := chownDir(root, ".", uid, false, maxDepth); err != nil {
		return fmt.Errorf("give flow to uid %d: %w", uid, err)
	}
	return nil
}

// TakeBack makes this process's uid the owner of flow id in domain again
// and returns the uid that was. A flow that is Foreign, and one another
// process here writes, is refused.
func TakeBack(domain, id string, owner int) (was int, err error) {
	self := os.Geteuid()
	dir, was, err := openFlow(domain, id)
	if dir == nil || err != nil {
		return self, err
	}
	defer func() { _ = dir.Close() }()
	if was == self {
		return self, nil
	}
	if foreign(was, owner) {
		return was, fmt.Errorf("take flow back: it belongs to uid %d", was)
	}
	if n, err := foreignWriters(filepath.Join(fdPath(dir), "data")); err != nil {
		return was, fmt.Errorf("take flow back: %w", err)
	} else if n > 0 {
		return was, fmt.Errorf("take flow back: %w", errLocalWriter)
	}
	if err := takeDir(dir, maxDepth); err != nil {
		// Left as it was, so that the next attempt checks the content
		// again.
		return was, fmt.Errorf("take flow back: %w", errors.Join(err, chownFile(dir, was)))
	}
	return was, nil
}

// takeDir makes this process's uid the owner of dir and of all in it.
func takeDir(dir *os.File, depth int) error {
	// Before its content, which its owner could swap until then.
	if err := chownFile(dir, os.Geteuid()); err != nil {
		return err
	}
	if err := os.Chmod(fdPath(dir), 0o755); err != nil {
		return err
	}
	root, err := os.OpenRoot(fdPath(dir))
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	return chownDir(root, ".", os.Geteuid(), true, depth)
}

// maxDepth is above the depth of a flow directory, which is one.
const maxDepth = 4

// chownDir makes uid the owner of dir and of all in it: of dir first when
// it is taken, and last when it is given, as the owner of a directory can
// swap what is in it. fs.WalkDir does not do: it refuses names that are
// not UTF-8, which an owner can create. It fails on directories nested
// deeper than depth, which would hold the gateway up.
func chownDir(root *os.Root, dir string, uid int, take bool, depth int) error {
	if depth < 0 {
		return errors.New("directories nested too deep")
	}
	if take {
		if err := root.Lchown(dir, uid, -1); err != nil {
			return err
		}
		if err := root.Chmod(dir, 0o755); err != nil {
			return err
		}
	}
	f, err := root.Open(dir)
	if err != nil {
		return err
	}
	names, err := f.Readdirnames(-1)
	_ = f.Close()
	if err != nil {
		return err
	}
	for _, name := range names {
		path := filepath.Join(dir, name)
		info, err := root.Lstat(path)
		if err != nil {
			return err
		}
		// libmxl creates neither links nor special files. A hard link may
		// be another producer's file, and opening a FIFO blocks.
		st, ok := info.Sys().(*syscall.Stat_t)
		switch {
		case info.IsDir():
			err = chownDir(root, path, uid, take, depth-1)
		case !ok || !info.Mode().IsRegular() || st.Nlink != 1:
			err = root.Remove(path)
		default:
			err = root.Lchown(path, uid, -1)
			if err == nil && take {
				err = root.Chmod(path, 0o644)
			}
		}
		if err != nil {
			return err
		}
	}
	if take {
		return nil
	}
	return root.Lchown(dir, uid, -1)
}

// asidePrefix is the one of libmxl's own temporary directories, which
// domaingc sweeps, so one a gateway did not get to remove goes there.
const asidePrefix = ".mxl-tmp-"

// SetAside removes whatever flow id's name in domain leads to. The name
// is free at once. The content, which can be another uid's and of any
// depth, is removed in the background.
func SetAside(domain, id string) error {
	aside := filepath.Join(domain, asidePrefix+"aside-"+rand.Text())
	if err := os.Rename(filepath.Join(domain, id+".mxl-flow"), aside); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	go func() {
		if err := RemoveTree(aside); err != nil {
			log.Log.WithName("placeholder").Error(err, "remove a flow directory set aside", "path", aside)
		}
	}()
	return nil
}

// RemoveTree removes path, whichever uid owns it and what is in it.
func RemoveTree(path string) error {
	dir, _, err := openDir(path)
	if err == nil {
		err = takeDir(dir, math.MaxInt)
		_ = dir.Close()
	}
	if errors.Is(err, errNoDirectory) {
		err = nil
	}
	return errors.Join(err, os.RemoveAll(path))
}

// maxDefinition is far above any flow definition.
const maxDefinition = 1 << 20

// ReadDefinition returns the definition the flow directory dir was built
// from. The directory's owner can replace the file, so it is neither
// followed as a link nor waited for as a FIFO, nor read without end.
func ReadDefinition(dir string) ([]byte, error) {
	f, err := os.OpenFile(filepath.Join(dir, "flow_def.json"), os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > maxDefinition {
		return nil, fmt.Errorf("%s is not a flow definition", f.Name())
	}
	return io.ReadAll(io.LimitReader(f, maxDefinition))
}

// Close closes w, a writer on flow id in domain. libmxl removes the flow
// with its last writer, which takes its ownership; a flow another writer
// here keeps goes back to its owner.
func Close(w interface{ Close() error }, domain, id string) error {
	was, _ := TakeBack(domain, id, os.Geteuid())
	err := w.Close()
	return errors.Join(err, GiveTo(domain, id, was))
}

// errNoDirectory is what a flow's name leads to when it is no directory.
var errNoDirectory = errors.New("not a directory")

// openFlow opens the directory of flow id in domain, see openDir. The
// file is nil for a flow the domain does not list: on mxlfs a lookup of
// one waits for it to appear.
func openFlow(domain, id string) (*os.File, int, error) {
	listed, err := mxlfs.Listed(domain, id+".mxl-flow")
	if err != nil || !listed {
		return nil, 0, err
	}
	dir, uid, err := openDir(filepath.Join(domain, id+".mxl-flow"))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, 0, nil
	}
	return dir, uid, err
}

// openDir returns a handle on the directory path, which works without
// access to it, and its owner. Any process can put anything at the path,
// so it is neither followed as a link nor waited for as a FIFO.
func openDir(path string) (*os.File, int, error) {
	fd, err := unix.Open(path, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, 0, &fs.PathError{Op: "open", Path: path, Err: err}
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return nil, 0, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR {
		_ = unix.Close(fd)
		return nil, 0, fmt.Errorf("%s: %w", path, errNoDirectory)
	}
	return os.NewFile(uintptr(fd), path), int(st.Uid), nil
}

// fdPath leads to the file f has open, whatever its name is by now.
func fdPath(f *os.File) string { return fmt.Sprintf("/proc/self/fd/%d", f.Fd()) }

func chownFile(f *os.File, uid int) error {
	return unix.Fchownat(int(f.Fd()), "", uid, -1, unix.AT_EMPTY_PATH)
}
