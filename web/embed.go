// Package web embeds the UI: plain HTML, CSS and JavaScript, no build step.
package web

import "embed"

// Files is served at the site root.
//
//go:embed index.html app.js style.css
var Files embed.FS
