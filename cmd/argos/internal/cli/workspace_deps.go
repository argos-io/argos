package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// Standalone projects retain the source checks. In a Go workspace, also
// check the resolved package graph, excluding only the interop test peer.
func checkWorkspaceDeps(ctx context.Context, root string) error {
	work, err := filepath.Abs(filepath.Join(root, "go.work"))
	if err != nil {
		return err
	}
	if _, err = os.Stat(work); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, "go", "work", "edit", "-json", work)
	cmd.Dir = root
	data, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("inspect go.work: %w", err)
	}
	var ws struct{ Use []struct{ DiskPath string } }
	if err = json.Unmarshal(data, &ws); err != nil {
		return err
	}
	checked := false
	for _, use := range ws.Use {
		dir := filepath.Clean(use.DiskPath)
		if filepath.IsAbs(dir) {
			dir, err = filepath.Rel(filepath.Dir(work), dir)
			if err != nil {
				return err
			}
		}
		if !filepath.IsLocal(dir) {
			return fmt.Errorf("workspace module outside doctor root: %s", dir)
		}
		if filepath.ToSlash(dir) == "test/interop" {
			continue
		}
		// Run from each module so this works both in workspace mode
		// and under the standalone GOWORK=off gate.
		checked = true
		cmd = exec.CommandContext(ctx, "go", "list", "-deps", "-test", "-mod=readonly", "./...")
		cmd.Dir = filepath.Join(root, dir)
		data, err = cmd.Output()
		if err != nil {
			return fmt.Errorf("resolve dependencies in %s: %w", dir, err)
		}
		for _, pkg := range strings.Fields(string(data)) {
			if isForbiddenRPCWrapper(pkg) {
				return fmt.Errorf("forbidden dependency in %s: %s", dir, pkg)
			}
		}
	}
	if !checked {
		return fmt.Errorf("workspace contains no runtime modules")
	}
	return nil
}
