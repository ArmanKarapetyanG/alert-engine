// Package buildinfo carries the version stamped in at build time.
package buildinfo

// Version is set with -ldflags "-X <module>/internal/buildinfo.Version=<tag>".
// The deploy script stamps the git commit, so /api/health shows what runs.
var Version = "development" //nolint:gochecknoglobals // Stamped by the linker.
