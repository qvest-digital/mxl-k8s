package placeholder

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
)

// ShareFlow lets a process of any uid write and remove flow id in domain.
//
// A placeholder and a mirror's copy go to a producer that comes to this
// node, which is recognised by the lock its libmxl takes on the flow. libmxl creates a flow's files writable by their owner
// alone, so without this a producer of another uid cannot open the flow,
// takes no lock and is refused for as long as the gateway holds it. The
// directories are opened too, since the producer's libmxl removes the
// flow's content when it closes the last writer. flow_def.json keeps its
// mode: nothing writes it after the flow is created.
//
// Only a flow this process's uid created is changed. One another uid
// created is that uid's own.
func ShareFlow(domain, id string) error {
	// Through a Root: once shared, any process may put a symlink there.
	dir := filepath.Join(domain, id+".mxl-flow")
	root, err := os.OpenRoot(dir)
	if err != nil {
		return fmt.Errorf("share flow: %w", err)
	}
	defer func() { _ = root.Close() }()
	info, err := root.Stat(".")
	if err != nil {
		return fmt.Errorf("share flow: %w", err)
	}
	// A Root follows a symlink at its own name, which may lead to another
	// producer's flow or out of the domain.
	named, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("share flow: %w", err)
	}
	if !os.SameFile(named, info) {
		return fmt.Errorf("share flow: %s is not the flow's own directory", dir)
	}
	if st, ok := info.Sys().(*syscall.Stat_t); !ok || int(st.Uid) != os.Geteuid() {
		return nil
	}
	var errs []error
	err = fs.WalkDir(root.FS(), ".", func(path string, d fs.DirEntry, err error) error {
		switch {
		case err != nil:
			errs = append(errs, err)
		case d.IsDir():
			errs = append(errs, root.Chmod(path, 0o777))
		case d.Type().IsRegular() && path != "flow_def.json":
			errs = append(errs, root.Chmod(path, 0o666))
		}
		return nil
	})
	if err := errors.Join(append(errs, err)...); err != nil {
		return fmt.Errorf("share flow: %w", err)
	}
	return nil
}
