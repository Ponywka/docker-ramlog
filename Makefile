PLUGIN ?= ramlog

.PHONY: plugin test clean
plugin:
	docker build -t $(PLUGIN)-rootfs .
	rm -rf plugin && mkdir -p plugin/rootfs
	docker create --name $(PLUGIN)-tmp $(PLUGIN)-rootfs /ramlog
	docker export $(PLUGIN)-tmp | tar -x -C plugin/rootfs
	docker rm $(PLUGIN)-tmp
	cp config.json plugin/
	-docker plugin disable -f $(PLUGIN)
	-docker plugin rm -f $(PLUGIN)
	docker plugin create $(PLUGIN) plugin
	docker plugin enable $(PLUGIN)

test:
	go test -race ./...

clean:
	rm -rf plugin
