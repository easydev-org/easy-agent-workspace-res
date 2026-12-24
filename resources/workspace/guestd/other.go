//go:build !linux

// guestd only builds for Linux guests (it is PID 1 inside the workspace VM).
package main

func main() {}
