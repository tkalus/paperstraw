package main

import "errors"

var (
	errAutoHTTPSUnimplemented = errors.New("--auto-https is not yet implemented")
	errServerFlagsRequired    = errors.New("--public-url, and --auth-seed or PAPERSTRAW_AUTH_SEED are required")
	errClientFlagsRequired    = errors.New(
		"--server, --port or --upstream-url, and --auth-seed or PAPERSTRAW_AUTH_SEED are required",
	)
)
