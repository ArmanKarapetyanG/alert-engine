// Package buildinfo carries the version stamped in at build time.
package buildinfo

// Version is set with -ldflags "-X <module>/internal/buildinfo.Version=<tag>".
var Version = "development" //nolint:gochecknoglobals // Stamped by the linker.
