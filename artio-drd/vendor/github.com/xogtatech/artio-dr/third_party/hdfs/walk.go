package hdfs

import (
	"os"
	"path"
	"path/filepath"
	"sort"
)

// Walk walks the file tree rooted at root, calling walkFn for each file or
// directory in the tree, including root. All errors that arise visiting files
// and directories are filtered by walkFn. The files are walked in lexical
// order, which makes the output deterministic but means that for very large
// directories Walk can be inefficient. Walk does not follow symbolic links.
func (c *Client) Walk(root string, walkFn filepath.WalkFunc) error {
	info, err := c.Stat(root)
	if err != nil {
		err = walkFn(root, nil, err)
	} else {
		err = c.walk(root, info, walkFn)
	}
	if err == filepath.SkipDir {
		return nil
	}
	return err
}

func (c *Client) walk(p string, info os.FileInfo, walkFn filepath.WalkFunc) error {
	if !info.IsDir() {
		return walkFn(p, info, nil)
	}

	err := walkFn(p, info, nil)
	if err != nil {
		if err == filepath.SkipDir {
			return nil
		}
		return err
	}

	// List the directory via getListing directly instead of calling c.Open on
	// every child: this avoids N+1 getFileInfo RPCs, avoids unnecessary KMS
	// HTTP round-trips in encryption zones, and lets Walk traverse erasure-
	// coded files without failing with ErrErasureCoded.
	entries, err := c.readDirEntries(p, info)
	if err != nil {
		err = walkFn(p, info, err)
		if err == filepath.SkipDir {
			return nil
		}
		return err
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name() < entries[j].Name()
	})

	for _, entry := range entries {
		childPath := path.Join(p, entry.Name())
		err = c.walk(childPath, entry, walkFn)
		if err != nil {
			if !entry.IsDir() && err == filepath.SkipDir {
				return nil
			}
			return err
		}
	}

	return nil
}

func (c *Client) readDirEntries(dir string, info os.FileInfo) ([]os.FileInfo, error) {
	f := &FileReader{
		client: c,
		name:   dir,
		info:   info,
	}
	return f.Readdir(0)
}
