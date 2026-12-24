build:
	CGO_ENABLED=0 go build -o bin/workspace-res ./cmd/workspace-res
test:
	CGO_ENABLED=0 go test ./...
guest:
	scripts/build-guest.sh /usr/bin/busybox /tmp/initrd.gz amd64
