//go:build windows

package storage

// syncDir is a no-op on Windows: directories cannot be opened for fsync
// there, and NTFS journals metadata changes such as creates and renames.
func syncDir(string, bool) error { return nil }
