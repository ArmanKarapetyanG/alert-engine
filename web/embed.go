// Package web embeds the UI: plain HTML, CSS and JavaScript, no build step.
package web

import "embed"

// Files is served at the site root.
//
//go:embed index.html style.css app.js api.js alerts.js builder.js describe.js dom.js market.js notify.js rules.js templates.js
var Files embed.FS
