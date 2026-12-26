package placeholder

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"syscall"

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

// OwnerOf returns the uid that owns flow on its origin node, and this
// process's own while no agent has published one.
func OwnerOf(flow *mxlv1alpha1.MxlFlow) int {
	uid, found := os.Geteuid(), false
	for _, loc := range flow.Status.Locations {
		if loc.Phase != mxlv1alpha1.MxlFlowLocationOrigin || loc.OwnerUID == nil {
			continue
		}
		if !found || loc.NodeName == flow.Status.OriginNode {
			uid, found = int(*loc.OwnerUID), true
		}
	}
	return uid
}

// GiveTo makes uid the owner of flow id in domain. Only a flow this
// process's uid owns is given.
func GiveTo(domain, id string, uid int) error {
	if uid == os.Geteuid() {
		return nil
	}
	root, owner, err := openFlow(domain, id)
	if root == nil || err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	if owner != os.Geteuid() {
		return nil
	}
	// A directory goes after its content: from then on uid can replace
	// what is in it, and this process would follow.
	var dirs []string
	err = fs.WalkDir(root.FS(), ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			dirs = append(dirs, path)
			return nil
		}
		return root.Lchown(path, uid, -1)
	})
	if err != nil {
		return fmt.Errorf("give flow to uid %d: %w", uid, err)
	}
	for _, dir := range slices.Backward(dirs) {
		if err := root.Lchown(dir, uid, -1); err != nil {
			return fmt.Errorf("give flow to uid %d: %w", uid, err)
		}
	}
	return nil
}

// TakeBack makes this process's uid the owner of flow id in domain again
// and returns the uid that was. A flow another process here writes is
// left alone.
func TakeBack(domain, id string) (was int, err error) {
	self := os.Geteuid()
	root, was, err := openFlow(domain, id)
	if root == nil || err != nil {
		return self, err
	}
	defer func() { _ = root.Close() }()
	if was == self {
		return self, nil
	}
	if n, err := foreignWriters(filepath.Join(domain, id+".mxl-flow", "data")); err != nil {
		return was, fmt.Errorf("take flow back: %w", err)
	} else if n > 0 {
		return was, fmt.Errorf("take flow back: %w", errLocalWriter)
	}
	// A directory goes before its content, which its owner could swap
	// under this process until then.
	err = fs.WalkDir(root.FS(), ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if err := root.Lchown(path, self, -1); err != nil {
				return err
			}
			return root.Chmod(path, 0o755)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		// libmxl creates neither links nor special files. A hard link may
		// be another producer's file, and opening a FIFO blocks.
		if st, ok := info.Sys().(*syscall.Stat_t); !ok || !info.Mode().IsRegular() || st.Nlink != 1 {
			return root.Remove(path)
		}
		if err := root.Lchown(path, self, -1); err != nil {
			return err
		}
		return root.Chmod(path, 0o644)
	})
	if err != nil {
		return was, fmt.Errorf("take flow back: %w", err)
	}
	return was, nil
}

// Close closes w, a writer on flow id in domain. libmxl removes the flow
// with its last writer, which takes its ownership; a flow another writer
// here keeps goes back to its owner.
func Close(w interface{ Close() error }, domain, id string) error {
	was, _ := TakeBack(domain, id)
	err := w.Close()
	return errors.Join(err, GiveTo(domain, id, was))
}

// openFlow opens the directory of flow id in domain and returns its
// owner. The root is nil for a flow the domain does not list: on mxlfs a
// lookup of one waits for it to appear.
func openFlow(domain, id string) (*os.Root, int, error) {
	listed, err := mxlfs.Listed(domain, id+".mxl-flow")
	if err != nil || !listed {
		return nil, 0, err
	}
	dir := filepath.Join(domain, id+".mxl-flow")
	root, err := os.OpenRoot(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	// A Root follows a symlink at its own name, which may lead to another
	// producer's flow or out of the domain.
	info, err := root.Stat(".")
	if err == nil {
		var named fs.FileInfo
		if named, err = os.Lstat(dir); err == nil && !os.SameFile(named, info) {
			err = fmt.Errorf("%s is not the flow's own directory", dir)
		}
	}
	if err != nil {
		_ = root.Close()
		return nil, 0, err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		_ = root.Close()
		return nil, 0, fmt.Errorf("%s: no owner", dir)
	}
	return root, int(st.Uid), nil
}
