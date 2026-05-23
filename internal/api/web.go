package api

import (
	"embed"
	"io/fs"
)

//go:embed web/*
var webFS embed.FS

// WebFS returns the embedded static dashboard rooted at `web/`. Returns
// (nil, error) only if the embed somehow failed at build time.
func WebFS() (fs.FS, error) {
	return fs.Sub(webFS, "web")
}
